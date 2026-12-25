"""绑定来源指纹与请求级读租约的 Rust Tantivy sidecar 检索后端适配器。

负责管理 query.sock / admin.sock 调用、8 槽有界线程池、带半开探针的指数退避熔断器，
以及从 search -> rank -> commit_guard 全程钉住的 sidecar 租约快照（Snapshot）。
"""

import asyncio
import contextvars
import hashlib
import json
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path

from app.catalog_models import (
    CandidateHit,
    CandidateSet,
    EntityRef,
    MatchEvidence,
    RankedSet,
    SourceIdentity,
)
from app.query_work import query_deadline
from app.m4_sync.isolation import evidence

from .catalog import KINDS, Catalog
from .wire import DEFS, Busy, Pool, remaining, require, validate


@dataclass
class Snapshot:
    result: CandidateSet
    lease: str
    end: float
    indices: tuple
    epoch: int
    source: SourceIdentity
    route: tuple
    approvals: list
    sequence: int
    term: str
    ranked: bool = False
    cut: frozenset[str] = frozenset()


class Breaker:
    """按路由统计连续失败的熔断器：累计 5 次失败熔断（10s~60s 退避），到期仅放行 1 个半开探针。"""
    def __init__(self, clock):
        self.lock = threading.Lock()
        self.clock = clock
        self.until = self.delay = 0
        self.failures = {}

    def enter(self):
        with self.lock:
            if self.clock() < self.until:
                raise Busy
            if self.until:
                self.until = float("inf")
                return True
            return False

    def finish(self, probe, failed, route="search"):
        with self.lock:
            if self.until and not probe:
                return
            if not failed:
                self.failures.pop(route, None)
                if probe:
                    self.failures.clear()
                    self.until = self.delay = 0
            else:
                self.failures[route] = self.failures.get(route, 0) + 1
                if probe or self.failures[route] >= 5:
                    self.delay = min(60, self.delay * 2 or 10)
                    self.until = self.clock() + self.delay


def decode_hit(item, q):
    """把 sidecar 返回的 Hit JSON 校验并转为 CandidateHit，校验 span 越界与关系角色合法性。"""
    key = item["key"]
    library = int(item["library"])
    require(0 < library <= 2147483647 and str(library) == item["library"])
    proofs = []
    for e in item["evidence"]:
        start, end = e["start"], e["end"]
        related = e["related"]
        role = e["role"]
        require(start < end <= len(q) and (related is None) == (e["relation"] is None))
        field = role
        if related:
            field = related["kind"]
            require(
                related["id"] == e["relation"]
                and (
                    (field == "album" and role == "album" and key["kind"] == "song")
                    or (
                        field == "artist"
                        and role in {"main", "featured", "album-artist", "writer", "artist"}
                        and key["kind"] != "artist"
                    )
                )
            )
        proofs.append(
            MatchEvidence(
                (start, end),
                q[start:end],
                e["lane"],
                "exact",
                field,
                None if field == "album" else role,
                e["relation"],
                library,
                cost=3 - e["confidence"],
            )
        )
    return CandidateHit(key["kind"], key["id"], "", library, tuple(proofs))


class TantivySidecarBackend(Catalog):
    """Tantivy sidecar 检索引擎实现：读路径走 query.sock 租约，写/发布路径继承自 Catalog。"""
    def __init__(self, settings, *, clock=time.monotonic, select_entry=None, kb_version=None):
        local = (
            str(Path(settings.navidrome_db_path).resolve()) if settings.navidrome_db_path else ""
        )
        source = settings.navidrome_url.rstrip("/"), settings.navidrome_user, local
        self.source_identity = SourceIdentity(
            hashlib.sha256(json.dumps(source).encode()).hexdigest()
        )
        path = settings.search_sidecar_socket
        self.query = Pool(select_entry(path) if select_entry else path)
        self.kb_version = kb_version
        self.admin = Pool(settings.search_sidecar_socket, True)
        self.directory = Path(self.query.path).parent
        self.journal = Path(str(settings.index_db_path) + ".m4")
        self.breaker = Breaker(clock)
        self.lock = threading.Lock()
        self.pending = {}
        self.epoch = lambda: None
        self.pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="m4-edge")
        self.slots = threading.BoundedSemaphore(8)

    async def run(self, fn, *args, **kwargs):
        if not self.slots.acquire(False):
            raise Busy
        try:
            future = self.pool.submit(contextvars.copy_context().run, fn, *args, **kwargs)
        except BaseException:
            self.slots.release()
            raise
        future.add_done_callback(lambda _: self.slots.release())
        work = asyncio.wrap_future(future)
        try:
            return await asyncio.shield(work)
        except asyncio.CancelledError:
            # 正在跑的阻塞 socket 调用退出后才会释放信号量；这里仅负责把遗留快照从 pending 清掉
            def cleanup(done):
                if (
                    not done.cancelled()
                    and done.exception() is None
                    and isinstance(done.result(), CandidateSet)
                ):
                    with self.lock:
                        self.pending.pop(id(done.result()), None)

            work.add_done_callback(cleanup)
            raise

    async def discard(self, result):
        try:
            await self.run(self.release, result)
        except Busy:
            # 线程池打满时不排队等 release，直接丢掉本地快照并交由服务端租约 TTL 自动过期回收
            with self.lock:
                self.pending.pop(id(result), None)

    def close(self):
        self.pool.shutdown(wait=True, cancel_futures=True)
        self.query.close()
        self.admin.close()
        self.pending.clear()

    def verify_ready(self, ready):
        if self.kb_version is not None:
            validate(self.kb_version, DEFS["Hex"])
            require(ready["ready"] and ready.get("kb_version") == self.kb_version)

    def status(self):
        try:
            ready = self.query.call("readyz")
            self.verify_ready(ready)
            gen, seq = self.route()
            if gen != "active":
                from .schema import SCHEMA

                require(ready["gen"] == gen and ready["schema"] == SCHEMA and ready["seq"] >= seq)
            return {"ready": ready["ready"]}
        except (ValueError, OSError, RecursionError, sqlite3.Error, KeyError, TypeError):
            return {"ready": False}

    def search_ids(self, request, *, budget=None):
        result = self.search_candidates(request, budget=budget)
        self.release(result)
        return result

    def search_candidates(self, request, *, budget=None, kinds=None):
        # Subsonic 会注入整次搜索的 deadline；底层 _search 仍会把上限进一步收紧到服务端租约 TTL
        deadline = query_deadline.get()
        ceiling = 5.0 if kinds and deadline is not None else 0.8
        end = min(deadline or float("inf"), time.monotonic() + ceiling) - 0.1
        try:
            remaining(end)
            if budget and (budget.cancelled() or budget.stop()):
                raise TimeoutError
            require(
                request.library_ids
                and all(type(n) is int and 0 < n <= 2147483647 for n in request.library_ids)
            )
            libraries = sorted(set(map(str, request.library_ids)))
            validate(request.query, DEFS["Query"])
            require(request.restrict_ids is None or request.restrict_ids)
            validate(request.limit, DEFS["Limit"])
            if request.kind is not None:
                validate(request.kind, DEFS["Kind"])
            for ident in request.restrict_ids or ():
                validate(ident, DEFS["Id"])
            filters = request.static_filters
            require(filters.album_ids is None and request.limit_per_kind is None)
            years = sorted(set(filters.years or ()))
            require(filters.years is None or (years and years[-1] - years[0] + 1 == len(years)))
            params = {
                "libraries": libraries,
                "kinds": list(kinds or ([request.kind] if request.kind else KINDS)),
                "q": request.query,
                "limit": request.limit,
                "filters": {
                    "ids": sorted(request.restrict_ids or ()),
                    "year_min": years[0] if years else None,
                    "year_max": years[-1] if years else None,
                    "genres": [],
                },
            }
            probe = self.breaker.enter()
            failed = True
            try:
                gen, seq = self.route()
                if probe:
                    ready = self.query.call("readyz", end=end)
                    require(ready["ready"])
                    require(gen == "active" or gen == ready["gen"])
                    synthetic = dict(
                        params,
                        q="health",
                        limit=1,
                        kinds=["song"],
                        filters={"ids": [], "genres": [], "year_min": None, "year_max": None},
                    )
                    self.release(self._search(gen, seq, synthetic, end, expected=ready["gen"]))
                result = self._search(gen, seq, params, end)
                if budget and (budget.cancelled() or budget.stop()):
                    self.release(result)
                    raise TimeoutError
                failed = False
                return result
            except (Busy, ValueError):
                failed = probe
                raise
            finally:
                self.breaker.finish(probe, failed)
        except (ValueError, OSError, RecursionError, TypeError, sqlite3.Error, KeyError):
            return CandidateSet(stop_reason="unavailable")

    def _search(self, gen, seq, params, end, *, expected=None):
        epoch = self.epoch()
        approvals = evidence(self)
        start = time.monotonic()
        a = self.query.call("acquire", gen=gen, end=end, tagged=gen == "active")
        lease = a["lease"]
        end = min(end, start + a["ttl_ms"] / 1000)
        try:
            if self.kb_version is not None:
                ready = self.query.call("readyz", end=end)
                self.verify_ready(ready)
                require(ready["gen"] == a["gen"] and ready["seq"] == a["seq"])
            require(expected is None or expected == a["gen"])
            require((gen == "active" or gen == a["gen"]) and a["seq"] >= seq)
            found = self.query.call(
                "search",
                lease=lease,
                gen=a["gen"],
                min_seq=a["seq"],
                end=end,
                tagged=gen == "active",
                **params,
            )
            require(
                all(found[k] == a[k] for k in ("gen", "rev", "seq"))
                and len(found["hits"]) <= params["limit"]
            )
            hits = []
            indices = []
            seen = set()
            for i, item in enumerate(found["hits"]):
                hit = decode_hit(item, params["q"])
                require(hit.kind in params["kinds"])
                if item["library"] not in params["libraries"]:
                    continue
                ids = params["filters"]["ids"]
                require(not ids or hit.entity_id in ids)
                key = (hit.kind, hit.entity_id)
                require(key not in seen)
                seen.add(key)
                hits.append(hit)
                indices.append(i)
            cut = found["cut"]
            require("hard" not in cut)
            result = CandidateSet(
                tuple(hits), a["gen"], str(a["rev"]), bool(cut), "cap" if cut else "complete"
            )
            snap = Snapshot(
                result, lease, end, tuple(indices), epoch, self.source_identity, (gen, seq),
                approvals, a["seq"], params["q"], cut=frozenset(cut)
            )
            remaining(end)
            with self.lock:
                now = time.monotonic()
                self.pending = {k: v for k, v in self.pending.items() if v.end > now}
                require(len(self.pending) < 256)
                self.pending[id(result)] = snap
            return result
        except BaseException:
            self._release(lease, end)
            raise

    def _release(self, lease, end):
        with suppress(ValueError, OSError, RecursionError):
            self.query.call("release", lease=lease, end=end)

    def release(self, result):
        with self.lock:
            snapshot = self.pending.pop(id(result), None)
        if snapshot:
            self._release(snapshot.lease, snapshot.end)

    def approvals_changed(self, result):
        with self.lock:
            snap = self.pending.get(id(result))
            return not snap or snap.approvals != evidence(self)

    def snapshot(self, result, *, rank=False):
        with self.lock:
            snap = self.pending.get(id(result))
            require(snap and snap.result is result and snap.source == self.source_identity)
            require(snap.approvals == evidence(self))
            remaining(snap.end)
            if rank:
                require(not snap.ranked)
                snap.ranked = True
            return snap

    def guarded_rpc(self, route, **params):
        try:
            result = self.query.call(route, **params)
        except OSError:
            self.breaker.finish(False, True, route)
            raise
        self.breaker.finish(False, False, route)
        return result

    def rank(self, candidates, accepted):
        """把经调用者水合核验的证据下标交给 sidecar 执行重排与同录音折叠，严核折叠对归属合法集合。"""
        snap = self.snapshot(candidates, rank=True)
        entries = []
        authorized = {}
        complete = set()
        for i, proof, primary in accepted:
            require(type(i) is int and 0 <= i < len(candidates.hits))
            index = snap.indices[i]
            hit = candidates.hits[i]
            require(
                index not in authorized
                and type(primary) is bool
                and all(type(p) is int and 0 <= p < len(hit.evidence) for p in proof)
                and len(set(proof)) == len(proof)
            )
            authorized[index] = EntityRef(hit.kind, hit.entity_id)
            entries.append({"hit": index, "proof": list(proof), "primary_complete": primary})
            if primary and hit.kind == "song":
                complete.add(index)
        reply = self.guarded_rpc("rank", end=snap.end, lease=snap.lease, accepted=entries)
        order = reply["order"]
        require(len(order) == len(set(order)) and set(order) <= authorized.keys())
        dropped = set()
        for pair in reply["folded"]:
            k, d = pair["kept"], pair["dropped"]
            require(k in order and d not in order and d not in dropped and {k, d} <= complete)
            dropped.add(d)
        return RankedSet(tuple(authorized[i] for i in order), len(dropped))

    @contextmanager
    def commit_guard(self, snapshot, refs):
        """序列化响应前的最终一致性围栏：持共享发布锁、核对本地删除与 sidecar check 回执。"""
        with self.publication():
            snap = self.snapshot(snapshot)
            require(
                type(snap.epoch) is int
                and self.epoch() == snap.epoch
                and (not snapshot.hits or snap.ranked)
            )
            refs = sorted(set(refs))
            require(self.route() == snap.route)
            self.check_local(snapshot, refs)
            reply = self.guarded_rpc(
                "check",
                end=snap.end,
                lease=snap.lease,
                rev=int(snapshot.revision),
                refs=[{"kind": k, "id": v} for k, v in refs],
            )
            require(reply["valid"] and reply["epoch"] == snap.epoch)
            require(snap.approvals == evidence(self))
            yield
            require(self.epoch() == snap.epoch and snap.approvals == evidence(self))
            remaining(snap.end + 0.1)
