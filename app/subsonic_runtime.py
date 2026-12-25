"""Production T09 adapters. No legacy expansion, cached ACL or cached payload."""

import asyncio
import json
import os
import threading
import time
from contextlib import ExitStack, asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import replace
from urllib.parse import urlsplit

from app.access_log import install_m3_access_log_redaction
from app.m3_alias_worker import MAX_REFS, PUBLIC_TOKENS, AliasEvent, create_worker
from app.m3_metrics import Event, build_observe_app, create_metrics
from app.native_hydrate import wait_for_cleanup
from app.query_work import QueryBudget, query_deadline, query_worker
from app.search_recall import RecallControl
from app.subsonic_batch import BatchClient
from app.subsonic_candidates import recall as build_recall
from app.subsonic_candidates import weak_recall_enabled
from app.subsonic_codec import decode_budget, fail, render, visible_groups
from app.subsonic_contract import Result, Services, Wire
from app.subsonic_hydrate import batch_auth_equivalent, build_hydrate

DEGRADE_ORDER = ("stop_ai", "stop_weak_recall", "stop_build", "bypass")
_deadline = ContextVar("m3_transport_deadline", default=None)
_request = ContextVar("m3_request_state", default=None)


# 生产侧 Subsonic 增强运行时：串联召回、回填、并发降级、审批终态与回环管理面
class Runtime:
    def __init__(self, settings, online_pool, reader):
        if reader is None or not callable(online_pool):
            raise ValueError("M3 requires an online pool and a catalog reader")
        self.settings, self.reader = settings, reader
        self.metrics = create_metrics()
        self.worker = create_worker(settings)
        self._lock = threading.Lock()
        self._active = 0
        self._loop = None
        self._alias_task = None
        self._retry = None
        self._closed = False
        self._last_failure = None
        # Immutable deployment snapshot. This is a rollout assertion, never a
        # synthetic test result. Empty keeps ordinary ID reads gated off.
        self.stock_version = os.environ.get("M3_STOCK_VERIFIED_VERSION", "")
        atomic_acl = os.environ.get("M3_REQUIRE_ATOMIC_ACL", "false").lower()
        if atomic_acl not in {"true", "false"}:
            raise ValueError("Invalid atomic ACL requirement")
        self.atomic_acl = atomic_acl == "true"
        self.batch = None
        if settings.subsonic_batch_enabled:
            try:
                identity = json.loads(os.environ["BATCH_SOURCE_IDENTITY"])
                if reader.source_identity.to_dict() != identity:
                    raise ValueError("Batch source mismatch")
                cert = os.environ["BATCH_CLIENT_CERT"]
                key = os.environ.get("BATCH_CLIENT_KEY")
                self.batch = BatchClient(origin=os.environ["BATCH_ORIGIN"],
                                         client_cert=(cert, key) if key else cert,
                                         ca_bundle=os.environ["BATCH_CA_BUNDLE"], enabled=True)
            except (KeyError, AttributeError, TypeError, ValueError):
                raise ValueError("M3 batch requires verified source and mTLS configuration") from None
        self._recall = build_recall(reader, batch_enabled=bool(self.batch))

        # sidecar 模式下拦截含 U+0010 的 XML 做核验，401/403 记为 terminal 阻断普通回退
        async def transport(outbound):
            wire = await online_pool(outbound, budget=decode_budget.get(), deadline=_deadline.get())
            if self.sidecar and b'\x10' in wire.body and wire.body.lstrip().startswith(b'<'):
                from app.m4_edge.entries import verified_xml

                state = _request.get()
                songs = state.get("parts", [state["snapshot"]])[0]
                wire = replace(wire, body=verified_xml(reader, songs, wire.body))
            if self.sidecar and wire.status in {401, 403} and _request.get() is not None:
                _request.get().setdefault("terminal", wire)
            return wire

        self.sidecar = settings.search_backend == "tantivy_sidecar"

        # 按同代分片逐组清洗并排序；若排序期间审批清单已变则直接置 503 终态
        async def rank(rows):
            from app.m4_edge.entries import rank_rows

            state = _request.get()
            try:
                verified = []
                for index, catalog in enumerate(state.get("parts", [state["snapshot"]])):
                    group = rows
                    if "parts" in state:
                        group = [row for row in rows if (row.kind == "song") == (index == 0)]
                    ranked, refs = await reader.run(rank_rows, reader, catalog, group)
                    verified.extend(ranked)
                    state["refs"].update(refs)
            except ValueError:
                if reader.approvals_changed(state["snapshot"]):
                    state["terminal"] = Wire(503, (), b"")
                    return None
                raise
            # A capped source cannot prove that a short group is exhausted.
            for kind, end in state.get("required", {}).items():
                if sum(row.kind == kind for row in verified) < end:
                    return None
            return tuple(verified)

        self._transport = transport
        profile = os.environ.get("M3_DEPLOYMENT_PROFILE", "wan")
        if profile not in {"local", "wan", "batch"}:
            raise ValueError("Invalid M3 deployment profile")
        if profile == "batch" and self.batch is None:
            raise ValueError("Batch profile requires the batch capability")
        wan = self.sidecar and profile == "wan" and self.batch is None
        self.ceiling = min(settings.search_enhancement_timeout_seconds,
                           {"local": .4, "wan": 5.0 if wan else 1.5, "batch": .8}[profile])
        if self.sidecar and not wan:
            self.ceiling = min(self.ceiling, .8)
        self.wide = wan and self.ceiling > .8
        self._hydrate = build_hydrate(transport, batch=self.batch,
                                      stock_verified=bool(self.stock_version),
                                      edge_rank=rank if self.sidecar else None, wide=self.wide,
                                      configured=settings.m3_library_ids if self.sidecar else None)
        self.worker.paused = lambda: "stop_ai" in self.degradation
        self._sync_observation = None
        self.management_app = build_observe_app(metrics=self.metrics, readiness=self.readiness,
                                                bind=settings.m3_observe_bind)

    # 并发超过 1 时按 DEGRADE_ORDER 逐级关掉 AI、弱召回、构建直至旁路，保护尾部延迟
    @property
    def degradation(self):
        with self._lock:
            return DEGRADE_ORDER[:min(max(0, self._active - 1), len(DEGRADE_ORDER))]

    def _enter(self):
        with self._lock:
            if self._closed or self._active >= 4:
                return False
            self._active += 1
            self.metrics.set_inflight(self._active)
            return True

    def _leave(self):
        with self._lock:
            self._active -= 1
            self.metrics.set_inflight(self._active)

    def available_for(self, req, *, managed=True):
        return (managed and not self._closed and bool(self.batch or self.stock_version)
                and (not self.sidecar or type(self.reader.epoch()) is int)
                and (not self.atomic_acl or self.batch is not None)
                and (self.batch is None or batch_auth_equivalent(req)))

    def entry_failure(self, path, outcome, start):
        op = path.rsplit("/", 1)[-1].removesuffix(".view")
        self.metrics.record_request(op, outcome)
        if outcome == "timeout":
            self.metrics.record_timeout()
        else:
            self.metrics.record_rejection()
        self.metrics.observe(Event("subsonic", op, "total", outcome, "unavailable",
                                   max(0, (time.monotonic() - start) * 1000), "0"))

    # 单请求统一准入与截止时间；退出时无论成败都释放槽位并回收全部 Rust 快照租约
    @asynccontextmanager
    async def request(self, req, deadline, *, entered=None):
        """One admission and one absolute deadline for the entire enhancement."""
        self._loop = asyncio.get_running_loop()
        state = {"enhanced": False, "outcome": "fallback", "alias": None}
        token = _request.set(state)
        timer = _deadline.set(deadline)
        query = query_deadline.set(deadline)
        start = time.monotonic() if entered is None else entered
        admitted = self._enter()
        self.metrics.record_request(req.op, "ok")
        try:
            yield admitted
        except TimeoutError:
            state["outcome"] = "timeout"
            raise
        except (asyncio.CancelledError, Exception):
            state.update(enhanced=False, alias=None, outcome="error")
            raise
        finally:
            outcome = "ok" if state["enhanced"] else state["outcome"]
            if state["enhanced"]:
                self.metrics.record_enhancement()
                if state["alias"] is not None:
                    self.enqueue(state["alias"])
            elif outcome == "timeout" or time.monotonic() >= deadline:
                outcome = "timeout"
                self.metrics.record_timeout()
            elif outcome == "rejected":
                self.metrics.record_rejection()
            else:
                self.metrics.record_bypass()
            self._event(req, "total", start, outcome,
                        "complete" if state["enhanced"] else "unavailable")
            if admitted:
                self._leave()
            query_deadline.reset(query)
            _deadline.reset(timer)
            _request.reset(token)
            for part in state.get("parts", ()):
                await self.reader.discard(part)
            if "snapshot" in state:
                await self.reader.discard(state["snapshot"])

    def _event(self, req, stage, start, outcome="ok", reason="complete", size=0):
        self.metrics.observe(Event("subsonic", req.op, stage, outcome, reason,
                                   max(0, (time.monotonic() - start) * 1000),
                                   "0" if not size else "1-20" if size <= 20
                                   else "21-100" if size <= 100 else "101-300"))

    async def recall(self, req, scope, deadline):
        start = time.monotonic()
        if not scope.target <= scope.allowed or req.scope != scope:
            return None
        if not self.batch and (not self.stock_version
                               or scope.envelope.server_version != self.stock_version):
            return None
        token = weak_recall_enabled.set("stop_weak_recall" not in self.degradation)
        try:
            if self.sidecar:
                from app.m4_edge.entries import recall
                candidates = await recall(self.reader, req, scope, self.batch, _request.get(),
                                          wide=self.wide)
            else:
                candidates = await self._recall(req, scope, deadline)
            reason = "complete" if candidates is not None else "unavailable"
            if self.sidecar and getattr(_request.get().get("snapshot"), "truncated", False):
                reason = "cap"
            self._event(req, "recall", start, "ok" if candidates is not None else "fallback",
                        reason, len(candidates or ()))
            return candidates
        except TimeoutError:
            self._last_failure = time.monotonic()
            if _request.get() is not None:
                _request.get()["outcome"] = "timeout"
            self._event(req, "recall", start, "timeout", "unavailable")
            return None
        finally:
            weak_recall_enabled.reset(token)

    # 在提交围栏内完成最终渲染与校验，确保输出字节与校验时刻的代次及审批一致
    def _commit(self, req, scope, candidates, result, deadline):
        """Commit immutable bytes under the same fence as final validation."""
        def encode():
            if time.monotonic() >= deadline:
                raise TimeoutError
            wire = render(req, scope.envelope, result, standard_xml=self.sidecar)
            groups = visible_groups(req, result)
            if time.monotonic() >= deadline:
                raise TimeoutError
            return wire, groups

        if self.sidecar:
            state = _request.get()
            with ExitStack() as guards:
                for catalog in state.get("parts", [state["snapshot"]]):
                    guards.enter_context(self.reader.commit_guard(catalog, state["refs"]))
                return encode()
        from app.search_backend import sqlite_commit_guard

        with sqlite_commit_guard(self.reader, candidates):
            return encode()

    async def hydrate(self, req, scope, candidates, deadline):
        start = time.monotonic()
        if req.scope != scope or not scope.target <= scope.allowed:
            return Result({}, False, "unavailable")
        token = _deadline.set(deadline)
        try:
            candidates = tuple(candidates)
            result = await self._hydrate(req, scope, candidates, deadline)
            self._event(req, "hydrate", start, "ok" if isinstance(result, Result)
                        and result.complete else "fallback")
            if self.sidecar and "terminal" in _request.get():
                return _request.get()["terminal"]
            if not isinstance(result, Result) or not result.complete:
                return result
            start = time.monotonic()
            # 回填完成后二次鉴权，防执行期间目录权限收缩或信封漂移；不符立刻返 70 拒绝
            try:
                from app.subsonic_auth import authorize

                current = await authorize(req, self._transport, deadline)
                if self.sidecar and "terminal" in _request.get():
                    return _request.get()["terminal"]
                if (not hasattr(current, "allowed") or current.allowed != scope.allowed
                        or (self.sidecar and current.envelope != scope.envelope)
                        or current.target != scope.target):
                    if _request.get() is not None:
                        _request.get()["outcome"] = "rejected"
                    return fail(scope.envelope, 70, "Library not accessible", req.format)
                if self.sidecar:
                    wire, groups = await self.reader.run(
                        self._commit, req, scope, candidates, result, deadline)
                else:
                    wire, groups = await query_worker(
                        self._commit, req, scope, candidates, result, deadline,
                        timeout=max(0, deadline - time.monotonic()))
            except (ValueError, OSError):
                if self.sidecar and self.reader.approvals_changed(_request.get()["snapshot"]):
                    return Wire(503, (), b"")
                return fail(scope.envelope, 0, "Search unavailable", req.format)
            self._event(req, "render", start)
            visible = {(('song' if kind == 'match' else kind), row['id'])
                       for kind, rows in groups.items() if isinstance(rows, list) for row in rows}
            strong_refs = {(c.kind, c.id) for c in candidates
                           if c.confidence >= .8 and (c.kind, c.id) in visible}
            strong = len(strong_refs)
            tokens = tuple(dict.fromkeys(word for word in (req.query or "").casefold().split()
                                        if word in PUBLIC_TOKENS))[:MAX_REFS]
            event = None
            if all(page.offset == 0 for page in req.groups.values()) and tokens and 0 < strong < 3:
                event = AliasEvent(tokens, tuple(f"{k}:{v}" for k, v in sorted(strong_refs)[:MAX_REFS]),
                                   min((c.confidence for c in candidates), default=0))
            state = _request.get()
            if state is not None:
                state.update(enhanced=True, alias=event)
            return wire
        finally:
            _deadline.reset(token)

    def enqueue(self, event):
        if "stop_ai" in self.degradation:
            return False
        dropped = self.worker.dropped
        accepted = self.worker._enqueue(event, expires_at=self.worker.clock() + 5)
        if self.worker.dropped > dropped:
            self.metrics.record_queue_drop()
        if accepted and self._loop and not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._kick)
        return accepted

    def _kick(self):
        if self._retry:
            self._retry.cancel()
            self._retry = None
        if self._closed or (self._alias_task and not self._alias_task.done()):
            return
        self._alias_task = self._loop.create_task(self.worker.drain())

        def finished(task):
            if not task.cancelled():
                task.exception()
            if not self._closed and self.worker.qsize():
                if self._retry:
                    self._retry.cancel()
                self._retry = self._loop.call_later(5, self._kick)

        self._alias_task.add_done_callback(finished)

    def observe(self, event):
        # Dispatch's legacy anonymous notification is accepted without expanding
        # its label vocabulary; free-form payloads cannot become metric labels.
        if isinstance(event, Event):
            self.metrics.observe(event)
        # Anonymous legacy dispatch notifications have no measured duration.

    def observe_sync(self, *, source, revision, libraries, lag, successful):
        """Trusted in-process collector contract; no fabricated initial observation."""
        if (type(successful) is not bool or not isinstance(libraries, frozenset)
                or any(type(v) is not int or v <= 0 for v in libraries)):
            raise ValueError("Invalid sync observation")
        self.metrics.set_sync_lag(lag)
        self._sync_observation = (source, revision, libraries, successful)

    # 综合近故障窗口、同步延迟与持久化覆库证明判断就绪，杜绝测试夹具伪造在线状态
    async def readiness(self):
        def check():
            if self.sidecar:
                return self.reader.observed_ready(self._sync_observation, self.settings.m3_library_ids)
            with self.reader.read_lease(control=RecallControl(QueryBudget())) as lease:
                manifest = lease.manifest
                if not (manifest and manifest.verified and lease.generation_id
                        and lease.revision and manifest.source_identity == self.reader.source_identity):
                    return False
                # Only persisted source observations prove coverage. A manual
                # projection fixture is never evidence that a live source is ready.
                connection = getattr(lease, "connection", None)
                if connection is None:
                    return False
                proof = connection.execute(
                    "SELECT source_kind,library_ids FROM ingest_checkpoint WHERE singleton=1"
                ).fetchone()
                if proof is None or proof[0] not in {"db", "api"}:
                    return False
                coverage = json.loads(proof[1])
                if (not isinstance(coverage, list)
                        or any(type(v) is not int or v <= 0 for v in coverage)):
                    return False
                required = self.settings.m3_library_ids
                observation = self._sync_observation
                if observation is None:
                    return False
                source, revision, libraries, successful = observation
                return (successful and source == manifest.source_identity
                        and revision == lease.revision and libraries == frozenset(coverage)
                        and (required is None or required <= libraries))

        try:
            recent_failure = (self._last_failure is not None
                              and time.monotonic() - self._last_failure < 30)
            ready = (not self._closed and not recent_failure and bool(self.batch or self.stock_version)
                     and (not self.atomic_acl or self.batch is not None)
                     and self.metrics.sync_healthy(
                         max_lag=self.settings.index_refresh_seconds,
                         max_age=max(1., self.settings.index_refresh_seconds * 2))
                     and await query_worker(check, timeout=.1))
            return bool(ready), "ready" if ready else "not_ready"
        except Exception:  # noqa: BLE001 -- do not disclose source or exception chain
            return False, "unavailable"

    async def close(self):
        self._closed = True
        if self._retry:
            self._retry.cancel()
        if self._alias_task:
            self._alias_task.cancel()
            await asyncio.gather(self._alias_task, return_exceptions=True)
        await self.worker.close()


def build_services(settings, online_pool, reader):
    runtime = Runtime(settings, online_pool, reader)
    return Services(runtime.recall, runtime.hydrate, runtime.enqueue, runtime.observe,
                    time.monotonic, settings=settings)


def create_app(settings=None, **kwargs):
    """Deployment ASGI factory with a separate loopback observation listener.

    The baseline proxy factory remains usable for legacy deployments. M3 uses
    this factory so shutdown drains the optional worker before closing pools.
    """
    import uvicorn

    from app.config import Settings
    from app.proxy import create_app as proxy_factory

    settings = settings or Settings.from_env()
    app = proxy_factory(settings, **kwargs)
    app.state.m3_managed = True
    original = app.router.lifespan_context

    class ManagementServer(uvicorn.Server):
        @contextmanager
        def capture_signals(self):
            # The main server owns process signals, not this optional listener.
            yield

    @asynccontextmanager
    async def lifespan(application):
        async with original(application):
            services = application.state.subsonic_services
            runtime = getattr(getattr(services, "recall", None), "__self__", None)
            if not isinstance(runtime, Runtime):
                yield
                return
            install_m3_access_log_redaction()
            bind = urlsplit("http://" + settings.m3_observe_bind)
            server = ManagementServer(uvicorn.Config(
                runtime.management_app, host=bind.hostname, port=bind.port,
                log_config=None, access_log=False, lifespan="off", timeout_graceful_shutdown=1))
            task = asyncio.create_task(server.serve())
            try:
                async with asyncio.timeout(3):
                    while not server.started:
                        if task.done():
                            await task
                            raise RuntimeError("Management listener unavailable")
                        await asyncio.sleep(.01)
                application.state.m3_runtime = runtime
                yield
            finally:
                server.should_exit = True
                try:
                    try:
                        async with asyncio.timeout(3):
                            await asyncio.shield(task)
                    finally:
                        if not task.done():
                            task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
                finally:
                    await wait_for_cleanup(asyncio.create_task(runtime.close()))

    app.router.lifespan_context = lifespan

    # 屏蔽公网端口上的 /readyz 与 /metrics，仅允许通过独立回环管理面访问
    @app.middleware("http")
    async def private_management(request, call_next):
        from starlette.responses import Response

        if request.url.path.rstrip("/") in {"/readyz", "/metrics"}:
            return Response(status_code=404)
        return await call_next(request)

    return app
