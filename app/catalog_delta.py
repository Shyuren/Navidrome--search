"""私有 v5 目录的保守小轮增量同步（delta）与可见性探针。

每次增量只读取带 5 分钟回看重叠窗口的变更集合，受闭包容积（max_closure）与总时限保护；
一旦检测到来源清单漂移、超闭包上限、距上次全量盘点超 72 小时或上游 403/分页抖动，
立刻返回 complete=False 并置 full_rebuild_required=True，退回全量重建，绝不带着脏水位往前滚。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
import sqlite3
import time
from collections import defaultdict
from contextlib import aclosing
from dataclasses import asdict, dataclass
from dataclasses import field as dataclass_field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

from app.catalog_models import (
    AlbumProjection,
    ArtistEdge,
    ArtistProjection,
    EntityRef,
    SearchRequest,
    SongProjection,
    SourceIdentity,
)
from app.navidrome_db_source import InvalidNavidromeDatabaseError, NavidromeDbSyncSource
from app.sync_sources import NavidromeApiSyncSource, SyncBatch

Checkpoint = dict
Projection = SongProjection | AlbumProjection | ArtistProjection
_KINDS = {"song": SongProjection, "album": AlbumProjection, "artist": ArtistProjection}
_RECORD_KINDS = {record: kind for kind, record in _KINDS.items()}
_MANIFEST_FIELDS = (
    "instance_uuid", "canonical_url", "db_file", "source_key", "libraries",
    "schema", "id_generation", "normalizer",
)
DEFAULT_MAX_CLOSURE = 10_000


class GenerationConflict(RuntimeError):
    """准备发布增量时，线上代次或修订号已发生变化（并发切代冲突）。"""


class ClosureLimit(ValueError):
    """受本次变更波及的关联实体闭包超过单轮增量上限，需退回独立全量遍历。"""


class ScanRefused(ValueError):
    """数据源无法给出有界且稳定的扫描边界，本轮增量拒绝落库。"""


@dataclass(frozen=True)
class Delta:
    source_identity: SourceIdentity | None
    generation: str | None
    library: tuple[int, ...]
    kind: str
    upserts: tuple[Projection, ...]
    edges: tuple[ArtistEdge, ...]
    tombstones: tuple[EntityRef, ...]
    watermark: Checkpoint
    boundary_digest: str
    complete: bool


@dataclass(frozen=True)
class ManifestDecision:
    compatible: bool
    full_rebuild_required: bool
    reuse_old_generation: bool
    old_generation_usable: bool
    reason: str | None = None


def manifest_difference(previous, observed, *, partial=False):
    """比对新旧来源身份清单（实例 UUID、URL、库文件、曲库范围、schema 等），返回首个差异字段。"""
    for field in _MANIFEST_FIELDS:
        if partial and field not in previous:
            continue
        if field == "libraries":
            if sorted(previous.get(field) or ()) != sorted(observed.get(field) or ()):
                return field
        elif previous.get(field) != observed.get(field):
            return field
    return None


def validate_manifest(writer, previous, observed):
    """来源身份不兼容时立刻禁用当前代次的增量续跑，防止旧代次被异源数据污染。"""
    mismatch = manifest_difference(previous, observed)
    if mismatch is not None:
        writer.disable_delta_generation(reason=mismatch)
    return ManifestDecision(mismatch is None, mismatch is not None,
                            mismatch is None, mismatch is None, mismatch)


_STAMP = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2})"
    r"(?:\.([0-9]{1,9}))?(Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])?"
)


@dataclass(frozen=True, order=True, slots=True)
class _Stamp:
    second: datetime
    nanos: int
    raw: str = dataclass_field(compare=False)

    def __sub__(self, overlap: timedelta):
        # API 和 SQLite 增量回看重叠窗口均按整分钟回退，保留纳秒小数位不变
        return _Stamp(self.second - overlap, self.nanos, "")

    def strftime(self, fmt):
        return self.second.strftime(fmt)


def stamp_time(value):
    """解析 ISO/SQLite 时间戳到 UTC 整秒 + 纳秒，避免 Python datetime 截断 9 位小数引发边界误判。"""
    match = _STAMP.fullmatch(value) if isinstance(value, str) else None
    if not match:
        raise ScanRefused("invalid_timestamp")
    second, fraction, zone = match.groups()
    try:
        # SQLite 的无时区时间按 Navidrome 约定视作 UTC；只把整秒交给 fromisoformat，小数单独存纳秒
        utc = datetime.fromisoformat(second + (zone or "Z")).astimezone(UTC)
    except (ValueError, OverflowError) as exc:
        raise ScanRefused("invalid_timestamp") from exc
    return _Stamp(utc, int((fraction or "").ljust(9, "0")), value)


def canonical_stamp(value):
    return value.raw


def newest_delta_stamp(previous, values):
    high = stamp_time(previous) if previous else None
    for value in values:
        if value is None or value == "":
            continue
        stamp = stamp_time(value)
        high = stamp if high is None else max(high, stamp)
    return canonical_stamp(high) if high is not None else ""


def record_ref(record):
    kind = _RECORD_KINDS[type(record)]
    return EntityRef(kind, getattr(record, kind + "_id"))


def _hash(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def projection_signatures(records, edges):
    """为每条投影记录及其关联边生成确定性签名，用于比较本轮增量是否真的发生了内容变更。"""
    grouped = defaultdict(list)
    for edge in edges:
        grouped[EntityRef(edge.entity_kind, edge.entity_id)].append(edge)
    for record in records:
        ref = record_ref(record)
        relations = sorted((e.artist_id, e.role, e.library_id if e.library_id is not None else -1)
                           for e in grouped[ref])
        library = record.library_id if ref.kind == "artist" and record.library_id is not None else -1
        yield (ref.kind, ref.upstream_id, library, _hash((asdict(record), relations)))


def batch_records(batch):
    return (*batch.songs, *batch.albums, *batch.artists)


def delta_batch(delta):
    records = defaultdict(list)
    for record in delta.upserts:
        records[record_ref(record).kind + "s"].append(record)
    return SyncBatch(**{kind: tuple(rows) for kind, rows in records.items()},
                     artist_edges=delta.edges)


def rebuild_checkpoint(checkpoint, reason, **fields):
    return {**checkpoint, "full_rebuild_required": True, "reason": reason, **fields}


async def scan_delta(source, checkpoint, deadline, *, clock=time.monotonic, sleep=asyncio.sleep,
                     on_batch=None, max_closure=DEFAULT_MAX_CLOSURE):
    """在限定时间和闭包上限内扫描一次增量重叠窗口，并产出待提交的 Delta 提案。

    任何异常或边界漂移都会被收敛成 complete=False 的重建指示，不会让半截增量直接入库。
    """
    checkpoint = dict(checkpoint or {})
    db = isinstance(source, NavidromeDbSyncSource)
    kind = "db" if db else "api"
    writer = getattr(source, "_delta_backend", None)
    old_proof = checkpoint.get("proof") or {}
    proof = old_proof
    identity = None
    records, edges = [], []
    orphans = ()
    try:
        if checkpoint.get("disabled"):
            raise ScanRefused("forbidden")
        if max_closure <= 0:
            raise ScanRefused("closure_limit")
        if db:
            identity, proof = await asyncio.to_thread(source.delta_identity)
            before = proof["scan"]
            batches = source.iter_delta_batches(checkpoint, deadline, clock=clock, marker=before)
        elif isinstance(source, NavidromeApiSyncSource):
            deadline = min(deadline, clock() + 60)
            batches = source.iter_delta_batches(checkpoint, deadline, clock=clock, sleep=sleep)
        else:
            raise TypeError("Unknown catalog delta source")
        cutoff = checkpoint.get("updated_at")
        bound = stamp_time(cutoff) if cutoff else None
        max_time = bound
        if db:
            difference = manifest_difference(old_proof, proof, partial=True)
            if difference:
                raise ScanRefused("manifest_" + difference)
        inventory_time = checkpoint.get("last_full_inventory_at")
        if inventory_time is not None:
            # 持久化的构建时间戳是 Unix 秒，进程内测试 checkpoint 允许注入单调时钟
            now = time.time() if inventory_time >= 1_000_000_000 else clock()
            if now - inventory_time >= 72 * 3600:
                raise ScanRefused("inventory_due")
        async with aclosing(batches):
            async for batch in batches:
                if on_batch is not None:
                    on_batch(batch)
                records.extend(batch_records(batch))
                edges.extend(batch.artist_edges)
                if high := batch.checkpoint.get("updated_at"):
                    value = stamp_time(high)
                    max_time = value if max_time is None else max(max_time, value)
                if len(records) > max(20_000, max_closure):
                    raise ScanRefused("closure_limit")
        if not db:
            identity, proof = source.delta_identity()
        difference = manifest_difference(old_proof, proof, partial=True)
        if difference:
            raise ScanRefused("manifest_" + difference)
        libraries = tuple(proof.get("libraries", ()))
        # 全量构建允许未知曲库（library_id=None）置空入库，但增量绝不接受超出授权曲库清单的显式 library_id
        if any(r.library_id is not None and r.library_id not in libraries for r in records):
            raise ScanRefused("library_evidence")
        if writer is not None:
            records, edges, orphans = writer.delta_changes(checkpoint, records, edges, max_closure)
            identity = writer.source_identity
        if len({record_ref(record) for record in records}) > max_closure:
            raise ScanRefused("closure_limit")
        if clock() >= deadline:
            raise ScanRefused("deadline")
        watermark = {**checkpoint, "proof": {**old_proof, **proof}, "max_closure": max_closure}
        watermark.pop("_source_orphan_edges", None)
        if orphans:
            watermark["_source_orphan_edges"] = [edge.to_dict() for edge in orphans]
        if max_time is not None and (bound is None or max_time > bound):
            watermark["updated_at"] = canonical_stamp(max_time)
        watermark.pop("full_rebuild_required", None)
        watermark.pop("reason", None)
        rows = sorted(projection_signatures(records, edges))
        digest = _hash((kind, libraries, rows, watermark.get("updated_at")))
        return Delta(identity, checkpoint.get("generation"), libraries, kind, tuple(records),
                     tuple(edges), (), watermark, digest, True)
    except (ScanRefused, InvalidNavidromeDatabaseError, ClosureLimit, GenerationConflict,
            httpx.HTTPError, OSError, sqlite3.DatabaseError, RuntimeError, ValueError,
            TypeError, KeyError, TimeoutError) as exc:
        reason = str(exc) if isinstance(exc, ScanRefused) else type(exc).__name__
        if isinstance(exc, ClosureLimit):
            reason = "closure_limit"
        if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code == 403:
            reason = "forbidden"
        mismatch = reason.removeprefix("manifest_") if reason.startswith("manifest_") else None
        if mismatch and writer is not None:
            writer.disable_delta_generation(checkpoint.get("generation"), reason=mismatch)
        return Delta(writer.source_identity if writer is not None else identity,
                     checkpoint.get("generation"), tuple(old_proof.get("libraries", ())),
                     kind, (), (), (), rebuild_checkpoint(
                         checkpoint, reason, **({"disabled": True} if reason == "forbidden" else {})
                     ), "", False)


def confirmed_inventory(delta, current):
    """校验删除墓碑是否附带了前后一致的全量盘点证明，防止局部漏读误把存活曲目打成墓碑。"""
    inventory = delta.watermark.get("inventory") or {}
    before, after = inventory.get("before"), inventory.get("after")
    expected = current["proof"]
    ids = inventory.get("ids")
    if (inventory.get("complete") is not True or inventory.get("stable") is not True
            or list(delta.library) != expected.get("libraries")
            or inventory.get("libraries") != expected.get("libraries")
            or inventory.get("source_key") != expected.get("source_key")
            or not isinstance(before, dict) or before != after or not before.get("scan")
            or manifest_difference(expected, before)
            or not isinstance(ids, dict) or set(ids) != _KINDS.keys()):
        return False
    if any(not isinstance(values, list) or any(not isinstance(value, str) for value in values)
           or len(set(values)) != len(values) for values in ids.values()):
        return False
    counts = before.get("counts")
    if not isinstance(counts, dict) or any(counts.get(k) != len(v) for k, v in ids.items()):
        return False
    return all(isinstance(ref, EntityRef) and ref.kind in ids and ref.upstream_id not in ids[ref.kind]
               for ref in delta.tombstones)


def apply_delta(writer, delta, expected_generation, *, on_phase=None) -> Checkpoint:
    """将本轮投影、关系证据与新水位作为单一修订号原子落库。"""
    return writer.apply_catalog_delta(delta, expected_generation, on_phase=on_phase)


def recover_delta(writer) -> Checkpoint:
    """清理上次崩溃遗留的影子阶段，返回最近一次已发布的增量水位。"""
    writer.recover_catalog_deltas()
    return writer.delta_checkpoint()


def probe_visible(reader, keys, revision, *, absent=()) -> bool:
    """在指定 revision 的读租约上，用当前索引名实际反查确认应可见与应消失的实体状态。"""
    from app.query_work import QueryBudget
    from app.search_recall import RecallControl, SearchStopped, recall_ids

    if revision is None:
        return False
    try:
        with reader.read_lease() as lease:
            if lease.revision != revision or lease.connection is None:
                return False
            expected = {ref: True for ref in keys}
            expected.update((ref, False) for ref in absent)
            for ref, visible in expected.items():
                row = lease.connection.execute(
                    "SELECT name FROM catalog_entity WHERE kind=? AND upstream_id=?",
                    (ref.kind, ref.upstream_id),
                ).fetchone()
                if row is None:
                    if visible:
                        return False
                    continue
                result = recall_ids(lease, SearchRequest(
                    row[0], kind=ref.kind, limit=1, restrict_ids=frozenset((ref.upstream_id,)),
                ), RecallControl(QueryBudget()))
                found = any(hit.kind == ref.kind and hit.entity_id == ref.upstream_id
                            for hit in result.hits)
                if found != visible or not visible and result.stop_reason == "hard":
                    return False
            return True
    except (SearchStopped, OSError, RuntimeError, sqlite3.DatabaseError):
        return False


def evaluate_delta_latency(source, samples):
    """验收门禁统计：校核至少 30 轮增量样本的 P95 延迟（DB<=10s，API<=60s）与可见性。"""
    limits = {"db": (1000, 10), "api": (100, 60)}
    size_limit, seconds = limits[source]
    samples = tuple(samples)
    elapsed = sorted(sample["elapsed_s"] for sample in samples)
    if any(not math.isfinite(value) or value < 0 for value in elapsed):
        raise ValueError("Invalid elapsed duration")
    p95 = elapsed[math.ceil(.95 * len(elapsed)) - 1] if elapsed else None
    timeouts = sum(sample["outcome"] == "timeout" for sample in samples)
    reconciliations = sum(sample["outcome"] == "reconciliation" for sample in samples)
    return {
        "rounds": len(samples), "p95_s": p95, "timeouts": timeouts,
        "reconciliations": reconciliations,
        "poll_wait_s": sum(sample.get("poll_wait_s", 0) for sample in samples),
        "passed": (len(samples) >= 30 and p95 <= seconds and
                   (source != "api" or elapsed[-1] <= seconds) and
                   all(sample["outcome"] == "visible" and 0 < sample["size"] <= size_limit
                       for sample in samples)),
    }


def canonical_source_url(url):
    from urllib.parse import urlsplit, urlunsplit

    parsed = urlsplit(url)
    host = parsed.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    if parsed.port is not None and (parsed.scheme, parsed.port) not in {
        ("http", 80), ("https", 443),
    }:
        host += f":{parsed.port}"
    return urlunsplit((parsed.scheme, host, parsed.path.rstrip("/"), "", ""))


def alias_fingerprint(path):
    paths = [Path(__file__).with_name(name) for name in ("aliases.json", "work_aliases.json")]
    if path:
        paths.append(Path(path))
    return _hash([hashlib.sha256(file.read_bytes()).hexdigest() for file in paths])
