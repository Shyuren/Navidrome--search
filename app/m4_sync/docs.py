"""DB 与 API 两条同步来源共用的规范化文档投影、分片打包与断边预检。

负责把源记录转成顺序确定、无凭据无控制字符的 Doc JSON，按最多 2048 行 / 8 MiB
切分带 SHA-256 校验的上传分片；全量拉取时经临时 SQLite 外排序并检查悬空边占比，
确保管理面 I/O 期间不长期占着源库分页或 WAL 快照。
"""

import json
import logging
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from hashlib import sha256

import httpx

from app.catalog_delta import batch_records, record_ref
from app.catalog_models import ArtistProjection
from app.m4_edge.wire import has_credentials
from app.navidrome_db_source import NavidromeDbSyncSource
from app.sync_sources import CatalogDigest, Inventory, NavidromeApiSyncSource, SyncCapabilities, batch_digest

PROPERTY_ORDER = (
    "key",
    "library",
    "instance",
    "name",
    "aliases",
    "genres",
    "year",
    "duration_ms",
    "version",
    "mbid",
    "isrc",
    "edges",
)
KINDS = ("song", "album", "artist")
MAX_PART_ROWS = 2048
MAX_PART_BYTES = 8 * 1024 * 1024
MAX_DOC_EDGES = 512
VERSIONS = ("live", "instrumental", "remix", "cover")
ROLES = {
    "main": "primary",
    "album-artist": "album_artist",
    "featured": "featured",
    "writer": "artist",
    "artist": "artist",
    "": "artist",
}


class ProjectionRefused(ValueError):
    def __init__(self, reason):
        self.reason = reason
        logging.getLogger(__name__).error("Catalog projection refused (%s)", reason)
        super().__init__(reason)


def encode(value):
    if isinstance(value, dict) and "edges" in value:
        value = canonical_doc(value)
    elif isinstance(value, list) and value and isinstance(value[0], dict) and "edges" in value[0]:
        value = [canonical_doc(row) for row in value]
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def part_sha256(rows):
    return sha256(encode(list(rows))).hexdigest()


def chain_digest(hashes):
    digest = sha256()
    for item in hashes:
        if not re.fullmatch("[a-f0-9]{64}", item):
            raise ProjectionRefused("hash")
        digest.update(bytes.fromhex(item))
    return digest.hexdigest()


def valid_text(value, identifier=True):
    return (
        isinstance(value, str)
        and (not identifier or bool(value))
        and len(value.encode()) <= (256 if identifier else 4096)
        and not has_credentials(value)
        and not re.search(r"[\x00-\x1f\x7f-\x9f]", value)
    )


def unsigned(value):
    return type(value) is int and 0 <= value < 2**63


def valid_key(key):
    return (
        isinstance(key, dict)
        and tuple(key) == ("kind", "id")
        and key["kind"] in KINDS
        and valid_text(key["id"])
    )


def canonical_doc(doc):
    if type(doc) is not dict:
        raise ProjectionRefused("schema")
    if tuple(doc) == PROPERTY_ORDER:
        return doc
    from app.m4_edge.wire import DEFS, canonical
    from app.m4_edge.wire import validate as validate_wire

    try:
        validate_wire(doc, DEFS["Doc"])
    except ValueError as exc:
        raise ProjectionRefused("schema") from exc
    return canonical(doc, DEFS["Doc"])


def validate(doc):
    doc = canonical_doc(doc)
    if not valid_key(doc["key"]):
        raise ProjectionRefused("schema")
    for field in ("library", "instance", "mbid", "isrc"):
        if field in ("mbid", "isrc") and doc[field] is None:
            continue
        if not valid_text(doc[field]):
            raise ProjectionRefused(field)
    if not valid_text(doc["name"], False):
        raise ProjectionRefused("name")
    for field in ("aliases", "genres"):
        if (
            not isinstance(doc[field], list)
            or len(doc[field]) > 64
            or not all(valid_text(v, False) for v in doc[field])
        ):
            raise ProjectionRefused(field)
    for field in ("year", "duration_ms"):
        if doc[field] is not None and not unsigned(doc[field]):
            raise ProjectionRefused(field)
    if doc["version"] not in (*VERSIONS, "studio", "unknown"):
        raise ProjectionRefused("version")
    if not isinstance(doc["edges"], list) or len(doc["edges"]) > MAX_DOC_EDGES:
        raise ProjectionRefused("edges")
    for e in doc["edges"]:
        if (
            tuple(e) != ("to", "role", "relation")
            or not valid_key(e["to"])
            or not valid_text(e["relation"])
            or e["role"] not in ("album", "primary", "artist", "featured", "album_artist")
        ):
            raise ProjectionRefused("edges")


def project(rows, enrich):
    """在允许外部 enrich 挂载扩展字段（如 works/credits）的同时，强校验基础 12 字段字节不变。"""
    if enrich is None:
        return rows
    expected = encode(rows)
    result = [canonical_doc(row) for row in enrich(rows)]
    if encode([{k: row[k] for k in PROPERTY_ORDER} for row in result]) != expected:
        raise ProjectionRefused("projection")
    return result


def _public_name(title):
    """折叠标题中的合法换行符为空格，并在拆分前后复核不夹带任何凭据特征。"""
    if not isinstance(title, str) or ("\r" not in title and "\n" not in title):
        return title
    if len(title.encode()) > 4096 or title.isspace() or has_credentials(title):
        raise ProjectionRefused("name")
    lines = re.split(r"[\r\n]+", title.strip("\r\n"))
    if any(has_credentials(line) for line in lines):
        raise ProjectionRefused("name")
    return " ".join(lines)


def _genre_name(value):
    if not isinstance(value, str) or "\r\n" not in value:
        return value
    if len(value) > 255 or has_credentials(value):
        raise ProjectionRefused("genres")
    lines = re.split(r"(?:\r\n)+", value)
    if (
        not lines[0].strip()
        or not lines[-1].strip()
        or any(has_credentials(line) for line in lines)
    ):
        raise ProjectionRefused("genres")
    return " ".join(lines)


def docs(records, edges=(), *, enrich=None):
    grouped = defaultdict(set)
    for edge in edges:
        if edge.role not in ROLES:
            raise ProjectionRefused("role")
        grouped[edge.entity_kind, edge.entity_id, edge.library_id].add(
            ("artist", edge.artist_id, ROLES[edge.role])
        )
    result = {}
    for r in records:
        if r.missing:
            continue
        ref = record_ref(r)
        kind, ident = ref.kind, ref.upstream_id
        if not unsigned(r.library_id):
            raise ProjectionRefused("library")
        links = grouped.get((kind, ident, r.library_id), set()).copy()
        if kind == "song" and r.album_id:
            links.add(("album", r.album_id, "album"))
        tags = getattr(r, "version_tags", ())
        row = {
            "key": {"kind": kind, "id": ident},
            "library": str(r.library_id),
            "instance": ident,
            "name": _public_name(r.title if kind == "song" else r.name),
            "aliases": [],
            "genres": [_genre_name(value) for value in getattr(r, "genres", ())],
            "year": getattr(r, "year", None),
            "duration_ms": getattr(r, "duration_ms", None),
            "version": next((tag for tag in VERSIONS if tag in tags), "unknown"),
            "mbid": getattr(
                r, {"song": "recording_mbid", "album": "release_group_mbid", "artist": "mbid"}[kind]
            ),
            "isrc": getattr(r, "isrc", None),
            "edges": [
                {"to": {"kind": k, "id": i}, "role": role, "relation": i}
                for k, i, role in sorted(links)
            ],
        }
        validate(row)
        key = KINDS.index(kind), row["library"], ident
        if result.setdefault(key, row) != row:
            raise ProjectionRefused("duplicate")
    return project([result[key] for key in sorted(result)], enrich)


@dataclass(frozen=True)
class Part:
    part: int
    rows: list
    sha256: str


def invalid_field(row):
    from app.m4_edge.wire import DEFS, validate

    if isinstance(row, dict):
        for field, rule in DEFS["Doc"]["properties"].items():
            if field not in row and field not in PROPERTY_ORDER:
                continue
            try:
                validate(row[field], rule)
            except (KeyError, ValueError, TypeError, RecursionError):
                return field
    return "row"


def iter_parts(rows, *, reject=None):
    block = []
    size = 2
    index = 0
    for row in rows:
        try:
            row = canonical_doc(row)
            validate(row)
            n = len(encode(row))
        except (ValueError, TypeError, KeyError, RecursionError):
            if reject is None:
                raise
            raise reject(len(block), invalid_field(row)) from None
        # 预留 32 KiB 帧开销给外层 batch 信封字段（v/rid/tx/part/sha256），防整包超 8 MiB 上限
        if n + 2 > MAX_PART_BYTES - 32768:
            raise ProjectionRefused("size")
        if size + n + bool(block) > MAX_PART_BYTES - 32768:
            yield Part(index, block, part_sha256(block))
            block = []
            index += 1
            size = 2
        size += n + bool(block)
        block.append(row)
        if len(block) == MAX_PART_ROWS:
            yield Part(index, block, part_sha256(block))
            block = []
            index += 1
            size = 2
    if block:
        yield Part(index, block, part_sha256(block))


def parts(rows):
    return list(iter_parts(rows))


def api_scope(metadata):
    libraries = metadata.get("libraries")
    key = metadata.get("source_key")
    if (
        not valid_text(key)
        or not isinstance(libraries, (list, tuple))
        or not libraries
        or not all(type(item) is int and 1 <= item <= 2147483647 for item in libraries)
    ):
        raise ProjectionRefused("scope")
    return key, frozenset(libraries)


async def probe_scope(source):
    try:
        identity, capabilities = await source.probe_identity()
    except (httpx.HTTPError, OSError, RuntimeError, ValueError, TypeError, KeyError):
        raise ProjectionRefused("scope") from None
    _, metadata = source.delta_identity()
    key, libraries = api_scope(metadata)
    if (
        identity.source_key != key
        or not isinstance(capabilities, SyncCapabilities)
        or type(capabilities.library_artist) is not bool
    ):
        raise ProjectionRefused("scope")
    return identity, libraries, capabilities


def edge_budget(value):
    if type(value) is not int or not 0 <= value <= 50:
        raise ValueError("max_dangling_edge_bps")
    return value


def preflight_edges(db, bps, hidden=()):
    """全量外排序后核对所有关系边：严禁跨曲库边，悬空边超 bps（万分比）预算则整轮拒发。"""
    totals = Counter()
    missing = Counter()
    by_kind = Counter()
    affected = 0
    cross_library = 0
    db.execute("CREATE TABLE filtered(k,l,i,raw,PRIMARY KEY(k,l,i)) WITHOUT ROWID")
    for kind, library, ident, raw in db.execute("SELECT k,l,i,raw FROM spool ORDER BY k,l,i"):
        row = json.loads(raw)
        group = kind, library
        totals[group] += len(row["edges"])
        kept = []
        for edge in row["edges"]:
            target = edge["to"]
            if (int(library), target["kind"], target["id"]) in hidden:
                continue
            key = KINDS.index(target["kind"]), target["id"]
            if db.execute(
                "SELECT 1 FROM spool WHERE k=? AND i=? AND l=?", (*key, library)
            ).fetchone():
                kept.append(edge)
            elif db.execute("SELECT 1 FROM spool WHERE k=? AND i=?", key).fetchone():
                cross_library += 1
                kept.append(edge)
            else:
                missing[group] += 1
                by_kind[f"{KINDS[kind]}->{target['kind']}"] += 1
        if len(kept) != len(row["edges"]):
            affected += 1
            row["edges"] = kept
            db.execute("INSERT INTO filtered VALUES(?,?,?,?)", (kind, library, ident, encode(row)))

    accepted = (
        not cross_library
        and missing.total() * 10000 <= totals.total() * bps
        and all(missing[group] * 10000 <= count * bps for group, count in totals.items())
    )
    summary = {
        "max_dangling_edge_bps": bps,
        "total_edges": totals.total(),
        "missing_edges": missing.total(),
        "dropped_edges": missing.total() if accepted else 0,
        "affected_rows": affected,
        "missing_by_kind": dict(by_kind),
        "cross_library_edges": cross_library,
        "decision": "accept" if accepted else "reject",
    }
    logging.getLogger(__name__).info("Catalog relations %s", json.dumps(summary), extra=summary)
    if not accepted:
        raise ProjectionRefused("relation")


async def source_parts(source, *, enrich=None, check_owner=None, max_dangling_edge_bps=50,
                       save_manifest=None):
    """拉取全量源数据到临时 SQLite 外排序并分片吐出，避免发送 admin RPC 时拖住源库快照。"""
    import sqlite3
    from contextlib import ExitStack, aclosing, closing

    from .isolation import Projection, evidence

    edge_budget(max_dangling_edge_bps)
    with ExitStack() as stack:
        db = stack.enter_context(closing(sqlite3.connect("")))
        db.execute(
            "CREATE TABLE spool(k INTEGER,l TEXT,i TEXT,raw BLOB, PRIMARY KEY(k,l,i)) WITHOUT ROWID"
        )
        db.execute("CREATE TABLE artists(i TEXT PRIMARY KEY)")
        watcher = None
        approvals = evidence(source)
        digest = CatalogDigest()
        edges = set()
        physical = Counter()
        inferred = None
        if isinstance(source, NavidromeDbSyncSource):
            identity = source.delta_identity()[0]
            if check_owner:
                check_owner(source.delta_identity()[0])
            watcher = stack.enter_context(source._connect())

            def version():
                return watcher.execute("PRAGMA data_version").fetchone(), source._scan_marker()

            before = version()
            stream = source.iter_catalog_batches()
        elif isinstance(source, NavidromeApiSyncSource):
            identity, libraries, capabilities = await probe_scope(source)
            if check_owner:
                check_owner(identity)
            proof = await source.refresh_proof()
            inventory = Inventory(db)
            if api_scope(proof) != (identity.source_key, libraries):
                raise ProjectionRefused("scope")
            if capabilities.library_artist is False and len(libraries) == 1:
                inferred = next(iter(libraries))
            stream = source.iter_full_batches(expected_totals=proof["counts"])
        else:
            raise TypeError("unknown source")
        projection = Projection(identity.source_key, approvals)
        complete = False
        async with aclosing(stream):
            async for batch in stream:
                if complete:
                    raise ProjectionRefused("snapshot")
                complete = batch.complete
                batch_digest(batch, digest)
                origins = {("song", song.song_id, song.library_id) for song in batch.songs}
                origins.update(("album", album.album_id, album.library_id) for album in batch.albums)
                for edge in batch.artist_edges:
                    if (
                        not valid_text(edge.artist_id)
                        or not edge.artist_id.strip()
                        or not valid_text(edge.entity_id)
                        or not unsigned(edge.library_id)
                        or (edge.entity_kind, edge.entity_id, edge.library_id) not in origins
                    ):
                        raise ProjectionRefused("edges")
                    edges.add((edge.library_id, edge.entity_kind, edge.entity_id, edge.role,
                               "artist", edge.artist_id))
                page = []
                for record in batch_records(batch):
                    ref = record_ref(record)
                    if watcher is None:
                        inventory.add(ref.kind, ref.upstream_id, record.library_id)
                    physical[ref.kind] += 1
                    if record.missing:
                        physical["missing"] += 1
                        continue
                    if getattr(record, "album_id", None) is not None and (
                        not valid_text(record.album_id) or not record.album_id.strip()
                    ):
                        raise ProjectionRefused("edges")
                    if record.library_id is None and isinstance(record, ArtistProjection):
                        if inferred is None:
                            physical["unscoped"] += 1
                            db.execute("INSERT OR IGNORE INTO artists VALUES(?)", (record.artist_id,))
                            continue
                        record = replace(record, library_id=inferred)
                    if watcher is None and (
                        not unsigned(record.library_id) or record.library_id not in libraries
                    ):
                        raise ProjectionRefused("scope")
                    if ref.kind == "song" and record.album_id:
                        edges.add((record.library_id, "song", ref.upstream_id, "album",
                                   "album", record.album_id))
                    public = projection.record(ref.kind, record)
                    if public is not None:
                        page.append(public)
                page_docs = docs(page, batch.artist_edges)
                for doc in page_docs:
                    key = doc["key"]
                    doc["aliases"] = projection.aliases.get(
                        (int(doc["library"]), key["kind"], key["id"]), [])
                    validate(doc)
                quarantine = getattr(source, "quarantine_gate", None)
                if quarantine is not None:
                    for doc in page_docs:
                        doc["edges"] = [edge for edge in doc["edges"]
                                        if (1, edge["to"]["kind"], edge["to"]["id"])
                                        not in quarantine.hidden_keys]
                    quarantine.check_public_rows(page_docs)
                for doc in project(page_docs, enrich):
                    key = doc["key"]
                    params = KINDS.index(key["kind"]), doc["library"], key["id"], encode(doc)
                    if not db.execute(
                        """INSERT INTO spool VALUES(?,?,?,?) ON CONFLICT(k,l,i)
                        DO UPDATE SET raw=excluded.raw WHERE raw=excluded.raw""",
                        params,
                    ).rowcount:
                        raise ProjectionRefused("duplicate")
        if watcher is None:
            final, authorized, current = await probe_scope(source)
            if (final.source_key, authorized, current) != (identity.source_key, libraries, capabilities):
                raise ProjectionRefused("scope")
            if (digest.hexdigest() != proof["scan"]
                    or inventory.summary(identity.source_key, libraries)
                    != (proof["counts"], proof.get("inventory_digest"))):
                raise ProjectionRefused("snapshot")
        if not complete or (watcher and before != version()) or approvals != evidence(source):
            raise ProjectionRefused("snapshot")
        db.execute("CREATE INDEX by_entity ON spool(k,i,l)")
        if db.execute(
            "SELECT 1 FROM artists a WHERE NOT EXISTS(SELECT 1 FROM spool WHERE k=2 AND i=a.i)"
        ).fetchone():
            raise ProjectionRefused("membership")

        preflight_edges(db, max_dangling_edge_bps, projection.hidden)
        if save_manifest:
            save_manifest({"policy": 1, "source_key": identity.source_key,
                           "proof": proof if watcher is None else source.source_proof(),
                           "scan": digest.hexdigest(), "physical": dict(physical),
                           "states": sorted((*key, state) for key, state in projection.states.items()),
                           "edges": sorted(edges)})
        rows = db.execute("""SELECT coalesce(filtered.raw, spool.raw)
            FROM spool LEFT JOIN filtered USING(k,l,i) ORDER BY spool.k,spool.l,spool.i""")
        for part in iter_parts(json.loads(raw) for (raw,) in rows):
            yield part


def validate_projection(base_doc, aliases, work_refs):
    """独立校验 M6 作品增强提案（别名与 WorkRef），确保不改写底层已挂载基础文档的字节内容。"""
    from app.m4_edge.wire import DEFS
    from app.m4_edge.wire import validate as wire_validate
    from app.m5_kb.m6_contract import (
        RUST_MAX_WORKS,
        WORK_ALIAS_MAX,
        ValidatedProjection,
        ensure_public_name,
    )

    wire_validate(base_doc, DEFS["Doc"])
    base = canonical_doc(base_doc)
    validate(base)
    if (set(base) != set(PROPERTY_ORDER) or base["library"] != "1"
            or base["key"]["kind"] != "song"
            or not isinstance(aliases, (list, tuple)) or len(aliases) > WORK_ALIAS_MAX
            or not isinstance(work_refs, (list, tuple)) or len(work_refs) > RUST_MAX_WORKS):
        raise ProjectionRefused("projection")
    names = tuple(ensure_public_name(name) for name in aliases)
    if len(set(names)) != len(names):
        raise ProjectionRefused("duplicate")
    for ref in work_refs:
        wire_validate(ref, DEFS["WorkRef"])
        for name in (ref["title"], *ref["aliases"]):
            ensure_public_name(name)
    return ValidatedProjection(sha256(encode(base)).hexdigest(), names, tuple(work_refs))
