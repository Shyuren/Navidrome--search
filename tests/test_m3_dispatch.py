"""Locked acceptance tests for M3 T-08 dispatch, configuration and Native scope.

The T-08 modules do not exist yet, so every import of ``app.subsonic_*`` happens
inside a test or helper. Collection stays green while each test fails with a
clear ``ImportError`` / ``AttributeError`` until T-08 lands.

Frozen public contract (see also ``tests/test_m3_auth.py``)::

    Settings.subsonic_search_mode: "legacy" | "ids" | "passthrough" = "legacy"
    Settings.subsonic_methods: tuple[str, ...] = ("search", "search2", "search3")
    Settings.m3_library_ids: frozenset[int] | None = None   # None means "*"
        env: SUBSONIC_SEARCH_MODE, SUBSONIC_METHODS, M3_LIBRARY_IDS

    Services(recall, hydrate, enqueue=None, observe=None, clock=None,
             settings=None)
    recall(req, scope, deadline) -> tuple[Candidate, ...] | None
    hydrate(req, scope, candidates, deadline) -> Result | Wire
    dispatch(req, services, deadline) -> Wire | Bypass

``dispatch`` is reached only after ``authorize`` attached a request-local
``Scope`` to the immutable ``Request`` (``req.scope``). It never falls back to
legacy query expansion: an unavailable dependency, a disabled method, a library
outside ``M3_LIBRARY_IDS`` or an empty/unsupported call is an unchanged
``Bypass``. In ``passthrough`` mode every Subsonic search is an upstream
passthrough, including the stock 410 for the old ``/rest/search`` endpoint.
"""

import dataclasses
import json
import time
from urllib.parse import urlencode

import httpx
import pytest

from app.config import Settings

CREDS = (("u", "listener"), ("t", "token"), ("s", "salt"),
         ("p", "enc:value"), ("c", "client"), ("v", "1.16.1"))
NAMESPACE = "http://subsonic.org/restapi"


def deadline():
    return time.monotonic() + 5


def raw(params):
    return urlencode(list(params)).encode()


def meta():
    from app.subsonic_contract import Meta

    return Meta(status="ok", version="1.16.1", type="navidrome",
                server_version="0.64.2", open_subsonic=True,
                namespace=NAMESPACE)


def request_for(path="/rest/search3", params=(), form=None, method="GET"):
    from app.subsonic_codec import parse
    from app.subsonic_contract import Request

    hs = ()
    body = b""
    if form is not None:
        body = raw(form)
        hs = ((b"content-type", b"application/x-www-form-urlencoded"),)
    parsed = parse(method, path, raw(params), hs, body)
    assert isinstance(parsed, Request), parsed
    return parsed


def scoped(req, allowed=(1, 2), target=None, explicit=False):
    from app.subsonic_contract import Scope

    if target is None:
        target = allowed
    return dataclasses.replace(
        req, scope=Scope(frozenset(allowed), frozenset(target), explicit, meta()))


def verified(kind, ident, payload):
    from app.subsonic_contract import Verified

    return Verified(kind, ident, payload, {"kind": kind, "id": ident})


def result(groups, *, complete=True, reason="complete"):
    from app.subsonic_contract import Result

    return Result(groups, complete=complete, reason=reason)


def song_result():
    return result({"artist": (), "album": (),
                   "song": (verified("song", "s1", {
                       "id": "s1", "title": "晴天", "artist": "周杰伦",
                       "album": "叶惠美", "created": "2024-01-02T00:00:00Z"}),)})


def services_for(recorder, settings):
    from app.subsonic_contract import Services

    return Services(recorder.recall, recorder.hydrate, recorder.enqueue,
                    recorder.observe, recorder.clock, settings=settings)


def make_services(*, recall="default", hydrate="default", settings=None):
    recorder = Recorder(recall=recall, hydrate=hydrate)
    return recorder, services_for(recorder, settings)


class Recorder:
    def __init__(self, *, recall="default", hydrate="default"):
        self.recall_mode = recall
        self.hydrate_mode = hydrate
        self.recall_calls = []
        self.hydrate_calls = []
        self.enqueue_calls = []
        self.observe_calls = []
        self.candidates = ()

    async def recall(self, req, scope, deadline):
        self.recall_calls.append((req, scope))
        if self.recall_mode == "none":
            return None
        if self.recall_mode == "error":
            raise RuntimeError("recall failed")
        if self.recall_mode == "timeout":
            raise TimeoutError
        self.candidates = (object(),)
        return self.candidates

    async def hydrate(self, req, scope, candidates, deadline):
        self.hydrate_calls.append((req, scope, tuple(candidates)))
        if self.hydrate_mode == "wire":
            from app.subsonic_contract import Wire

            return Wire(401, (), b"denied")
        if self.hydrate_mode == "error":
            raise RuntimeError("hydrate failed")
        return self.hydrate_mode if self.hydrate_mode != "default" else song_result()

    def enqueue(self, event):
        self.enqueue_calls.append(event)
        return True

    def observe(self, event):
        self.observe_calls.append(event)

    def clock(self):
        return 0.0


async def run(req, recorder, *, settings=None):
    from app.subsonic_search import dispatch

    if isinstance(recorder, tuple):
        recorder, services = recorder
    else:
        services = services_for(recorder, settings)
    return await dispatch(req, services, deadline())


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

async def test_default_mode_is_legacy_and_ids_are_fully_declared():
    settings = Settings()
    assert settings.subsonic_search_mode == "legacy"
    assert settings.subsonic_methods == ("search", "search2", "search3")
    assert settings.m3_library_ids is None


async def test_environment_declares_modes_methods_and_libraries(monkeypatch):
    monkeypatch.setenv("SUBSONIC_SEARCH_MODE", "ids")
    monkeypatch.setenv("SUBSONIC_METHODS", "search3,search2")
    monkeypatch.setenv("M3_LIBRARY_IDS", "*")
    settings = Settings.from_env()
    assert settings.subsonic_search_mode == "ids"
    assert settings.subsonic_methods == ("search3", "search2")
    assert settings.m3_library_ids is None

    monkeypatch.setenv("M3_LIBRARY_IDS", "1,2")
    assert Settings.from_env().m3_library_ids == frozenset({1, 2})


@pytest.mark.parametrize("overrides", [
    {"subsonic_search_mode": "bogus"},
    {"subsonic_methods": ("search4",)},
    {"subsonic_methods": ("search", "search")},
    {"m3_library_ids": frozenset({0})},
    {"m3_library_ids": frozenset({-1})},
])
async def test_invalid_configuration_is_rejected_at_startup(overrides):
    with pytest.raises(ValueError):
        Settings(**overrides)


@pytest.mark.parametrize("name,value", [
    ("SUBSONIC_SEARCH_MODE", "bogus"),
    ("SUBSONIC_METHODS", "search4"),
])
async def test_invalid_environment_modes_and_methods_are_rejected(monkeypatch,
                                                                 name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError):
        Settings.from_env()


@pytest.mark.parametrize("raw_ids", ["abc", "0", "-1", "1,,2"])
async def test_invalid_environment_libraries_are_rejected(monkeypatch, raw_ids):
    monkeypatch.setenv("M3_LIBRARY_IDS", raw_ids)
    with pytest.raises(ValueError):
        Settings.from_env()


# ---------------------------------------------------------------------------
# Dispatch policy
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("mode", ["legacy", "passthrough"])
async def test_non_ids_modes_bypass_without_optional_work(mode):
    from app.subsonic_contract import Bypass

    req = scoped(request_for(params=CREDS + (("query", "晴天"),)))
    recorder, _services = make_services(settings=Settings(subsonic_search_mode=mode))

    wire = await run(req, recorder, settings=Settings(subsonic_search_mode=mode))

    assert isinstance(wire, Bypass)
    assert recorder.recall_calls == [] and recorder.hydrate_calls == []


@pytest.mark.parametrize("missing", ["recall", "hydrate"])
async def test_missing_dependency_bypasses_instead_of_legacy_expansion(missing):
    from app.subsonic_contract import Bypass, Services

    req = scoped(request_for(params=CREDS + (("query", "晴天"),)))
    recorder = Recorder()
    kwargs = {"recall": recorder.recall, "hydrate": recorder.hydrate}
    kwargs[missing] = None
    services = Services(**kwargs, settings=Settings(subsonic_search_mode="ids"))

    wire = await run(req, (recorder, services))

    assert isinstance(wire, Bypass)
    assert recorder.recall_calls == [] and recorder.hydrate_calls == []


@pytest.mark.parametrize("failure", ["none", "error", "timeout"])
async def test_unavailable_recall_bypasses_without_hydrate_ai_or_candidates(failure):
    from app.subsonic_contract import Bypass

    req = scoped(request_for(params=CREDS + (("query", "晴天"),)))
    recorder = Recorder(recall=failure)
    settings = Settings(subsonic_search_mode="ids")

    wire = await run(req, recorder, settings=settings)

    assert isinstance(wire, Bypass)
    assert recorder.hydrate_calls == []
    assert recorder.enqueue_calls == []


async def test_recall_success_hands_candidates_to_hydrate_and_renders():
    req = scoped(request_for(params=CREDS + (("query", "晴天"), ("f", "json"))))
    recorder = Recorder()
    settings = Settings(subsonic_search_mode="ids")

    wire = await run(req, recorder, settings=settings)

    assert len(recorder.recall_calls) == 1
    assert len(recorder.hydrate_calls) == 1
    assert recorder.hydrate_calls[0][2] == recorder.candidates
    root = json.loads(wire.body)["subsonic-response"]
    assert root["status"] == "ok"
    assert root["searchResult3"]["song"][0]["id"] == "s1"


async def test_hydrate_wire_is_returned_verbatim():
    req = scoped(request_for(params=CREDS + (("query", "晴天"),)))
    recorder = Recorder(hydrate="wire")
    settings = Settings(subsonic_search_mode="ids")

    wire = await run(req, recorder, settings=settings)

    assert wire.status == 401
    assert wire.body == b"denied"


@pytest.mark.parametrize("allowed,target,expected_bypass", [
    ((1, 2), (1, 2), True),
    ((1, 2), (1,), False),
])
async def test_library_gate_bypasses_the_whole_request(allowed, target,
                                                      expected_bypass):
    from app.subsonic_contract import Bypass

    req = scoped(request_for(params=CREDS + (("query", "晴天"),)),
                 allowed=allowed, target=target)
    recorder = Recorder()
    settings = Settings(subsonic_search_mode="ids", m3_library_ids=frozenset({1}))

    wire = await run(req, recorder, settings=settings)

    assert isinstance(wire, Bypass) is expected_bypass
    assert (recorder.recall_calls == []) is expected_bypass


async def test_methods_gate_is_per_operation():
    from app.subsonic_contract import Bypass

    recorder = Recorder()
    settings = Settings(subsonic_search_mode="ids",
                        subsonic_methods=("search3",))
    disabled = scoped(request_for(path="/rest/search2",
                                  params=CREDS + (("query", "晴天"),)))
    assert isinstance(await run(disabled, recorder, settings=settings), Bypass)
    assert recorder.recall_calls == []

    enabled = scoped(request_for(path="/rest/search3",
                                 params=CREDS + (("query", "晴天"),)))
    wire = await run(enabled, recorder, settings=settings)
    assert not isinstance(wire, Bypass)
    assert len(recorder.recall_calls) == 1


@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_legacy_search_is_rendered_when_ids_take_it_over(fmt):
    req = scoped(request_for(path="/rest/search",
                             params=CREDS + (("query", "晴天"), ("f", fmt))))
    recorder = Recorder(hydrate=result({"match": (
        verified("song", "s1", {"id": "s1", "title": "晴天"}),)}))
    settings = Settings(subsonic_search_mode="ids")

    wire = await run(req, recorder, settings=settings)

    assert wire.status == 200
    if fmt == "json":
        group = json.loads(wire.body)["subsonic-response"]["searchResult"]
        assert [item["id"] for item in group["match"]] == ["s1"]
    else:
        assert b"searchResult" in wire.body and b'id="s1"' in wire.body


async def test_old_search_controlled_failure_when_ids_did_not_claim_it():
    req = scoped(request_for(path="/rest/search",
                             params=CREDS + (("query", "晴天"), ("f", "json"))))
    recorder = Recorder()
    settings = Settings(subsonic_search_mode="ids",
                        subsonic_methods=("search2", "search3"))

    wire = await run(req, recorder, settings=settings)

    root = json.loads(wire.body)["subsonic-response"]
    assert wire.status == 200
    assert root["status"] == "failed"
    assert root["error"]["code"] == 0
    assert recorder.recall_calls == []


@pytest.mark.parametrize("case", ["empty", "quoted-empty", "callback", "jsonp",
                                  "non-target"])
@pytest.mark.parametrize("path", ["/rest/ping", "/rest/search3"])
async def test_empty_or_unsupported_requests_bypass_without_service_calls(case, path):
    from app.subsonic_contract import Bypass

    query, extra = "晴天", ()
    if case == "empty":
        query = "  "
    elif case == "quoted-empty":
        query = '"   "'
    elif case == "callback":
        extra = (("callback", "cb"),)
    elif case == "jsonp":
        extra = (("jsonp", "cb"),)
    elif case == "non-target":
        path = "/rest/ping"
    params = CREDS + (("query", query),) + extra
    form = params if case == "jsonp" else None
    # Bypass cases are not Requests: parse directly instead of request_for,
    # which asserts a Request on every call.
    from app.subsonic_codec import parse

    headers = ((b"content-type", b"application/x-www-form-urlencoded"),) if form else ()
    parsed = parse("POST" if form else "GET", path,
                   raw(() if form else params), headers,
                   raw(form) if form else b"")
    if isinstance(parsed, Bypass):
        req = parsed
    else:
        req = scoped(parsed)
    recorder = Recorder()
    settings = Settings(subsonic_search_mode="ids")

    wire = await run(req, recorder, settings=settings)

    assert isinstance(wire, Bypass)
    assert recorder.recall_calls == [] and recorder.hydrate_calls == []


async def test_incomplete_deep_page_fails_instead_of_truncating():
    req = scoped(request_for(params=CREDS + (
        ("query", "晴天"), ("songOffset", "5"), ("songCount", "20"),
        ("f", "json"))))
    recorder = Recorder(hydrate=result({
        "artist": (), "album": (),
        "song": (verified("song", "s1", {"id": "s1", "title": "晴天"}),)},
        complete=False, reason="cap"))
    settings = Settings(subsonic_search_mode="ids")

    wire = await run(req, recorder, settings=settings)

    root = json.loads(wire.body)["subsonic-response"]
    assert root["status"] == "failed"
    assert root["error"]["code"] == 0


async def test_zero_count_disables_only_that_group():
    req = scoped(request_for(params=CREDS + (
        ("query", "晴天"), ("songCount", "0"), ("f", "json"))))
    recorder = Recorder()
    settings = Settings(subsonic_search_mode="ids")

    wire = await run(req, recorder, settings=settings)

    group = json.loads(wire.body)["subsonic-response"]["searchResult3"]
    assert group["song"] == []


async def test_valid_empty_library_scope_returns_zero_groups_without_recall():
    req = scoped(request_for(params=CREDS + (("query", "晴天"), ("f", "json"))),
                 allowed=(), target=())
    recorder = Recorder()
    settings = Settings(subsonic_search_mode="ids")

    wire = await run(req, recorder, settings=settings)

    group = json.loads(wire.body)["subsonic-response"]["searchResult3"]
    assert group == {"artist": [], "album": [], "song": []}
    assert recorder.recall_calls == []


async def test_time_only_legacy_query_fails_without_a_bounded_new_song_read():
    base = request_for(path="/rest/search",
                       params=CREDS + (("newerThan", "1704067200000"),
                                       ("f", "json")))
    req = scoped(dataclasses.replace(
        base, query=None, filters={**base.filters, "newer_than": 1704067200000}))
    recorder = Recorder(hydrate=result({"match": ()}, complete=False,
                                       reason="unavailable"))
    settings = Settings(subsonic_search_mode="ids")

    wire = await run(req, recorder, settings=settings)

    root = json.loads(wire.body)["subsonic-response"]
    assert root["status"] == "failed"
    assert root["error"]["code"] == 0


# ---------------------------------------------------------------------------
# Proxy wiring: passthrough 410 and Native explicit library_id
# ---------------------------------------------------------------------------

async def test_passthrough_mode_forwards_stock_410_unchanged():
    from tests.test_proxy import Index, client_for

    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(410, content=b"gone")

    async with client_for(handler, indexer=Index(),
                          subsonic_search_mode="passthrough") as client:
        response = await client.get("/rest/search3", params={
            "u": "listener", "t": "token", "s": "salt", "p": "enc:value",
            "c": "client", "v": "1.16.1", "query": "晴天"})

    assert response.status_code == 410
    assert response.content == b"gone"
    assert len(calls) == 1


class FakeNative:
    def __init__(self):
        self.requests = []

    def status(self):
        return {"ready": True}

    def search_ids(self, request, budget=None):
        from app.catalog_models import CandidateSet

        self.requests.append(request)
        return CandidateSet(hits=(), generation_id="generation", stop_reason="complete")


async def native_response(settings, path):
    from tests.test_proxy import reply

    backend = FakeNative()
    calls = []

    def handler(request):
        calls.append(request)
        return reply([], 200, [("x-refresh", "keep")])

    from app.proxy import create_app

    app = create_app(settings, indexer=backend,
                     transport=httpx.MockTransport(handler))
    async with (app.router.lifespan_context(app),
                httpx.AsyncClient(transport=httpx.ASGITransport(app),
                                  base_url="http://proxy") as client):
        response = await client.get(path)
    return response, backend, calls


async def test_native_explicit_library_id_is_a_single_element():
    from app import subsonic_search  # noqa: F401 -- T-08 wiring must exist

    response, backend, calls = await native_response(
        Settings(native_search_mode="ids",
                 native_search_entity_allowlist=("song", "album", "artist")),
        "/api/song?title=晴天&library_id=2")

    assert response.status_code == 200
    assert backend.requests
    assert backend.requests[0].library_ids == (2,)
    assert all(request.library_ids == (2,) for request in backend.requests)
    # A proven-empty explicit library still falls back to the same scoped call.
    assert calls[0].url.params.get("library_id") == "2"
    assert len(calls) == 1


async def test_native_implicit_scope_stays_upstream_defined_and_probes_keepalive():
    from app import subsonic_search  # noqa: F401 -- T-08 wiring must exist

    response, backend, calls = await native_response(
        Settings(native_search_mode="ids",
                 native_search_entity_allowlist=("song", "album", "artist")),
        "/api/song?title=晴天")

    assert response.status_code == 200
    assert backend.requests[0].library_ids is None
    assert [request.url.path for request in calls] == ["/api/keepalive/"]


async def test_native_two_libraries_same_name_do_not_merge():
    from app import subsonic_search  # noqa: F401 -- T-08 wiring must exist

    response, backend, _calls = await native_response(
        Settings(native_search_mode="ids",
                 native_search_entity_allowlist=("song", "album", "artist")),
        "/api/song?title=晴天&library_id=2")

    assert response.status_code == 200
    assert [request.library_ids for request in backend.requests] == [(2,)]
    assert (1,) not in [request.library_ids for request in backend.requests]
    assert None not in [request.library_ids for request in backend.requests]


async def test_r1_legacy_search_missing_dependency_fails_controlled():
    """R1 boundary: ids mode owns the legacy search even without its wiring.

    When ``SUBSONIC_SEARCH_MODE=ids`` takes over ``/rest/search`` but the
    request services are missing, the answer is a controlled Subsonic failure
    envelope. It must never silently expand the old query upstream and must
    never forward a stock 410 passthrough.
    """
    from app.proxy import create_app
    from tests.test_proxy import Index, reply

    calls = []

    def handler(request):
        calls.append(request)
        return reply({"subsonic-response": {
            "status": "ok", "version": "1.16.1",
            "searchResult": {"match": [{"id": "up1", "title": "qt"}]}}})

    app = create_app(Settings(subsonic_search_mode="ids"), indexer=Index(),
                     transport=httpx.MockTransport(handler))
    async with (app.router.lifespan_context(app),
                httpx.AsyncClient(transport=httpx.ASGITransport(app),
                                  base_url="http://proxy") as client):
        response = await client.get("/rest/search", params={
            "u": "listener", "t": "token", "s": "salt", "p": "enc:value",
            "c": "client", "v": "1.16.1", "query": "qt", "f": "json"})

    assert response.status_code == 200
    root = json.loads(response.content)["subsonic-response"]
    assert root["status"] == "failed"
    assert root["error"]["code"] == 0
    assert calls == []


async def test_r2_blocked_observers_drop_overflow_without_starving_queries():
    import asyncio
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from app.proxy import create_app
    from tests.test_proxy import reply

    capacity = 4
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(max_workers=capacity))
    saturated = asyncio.Event()
    recovered = asyncio.Event()
    release = threading.Event()
    workers = []
    workers_lock = threading.Lock()

    def observe(_event):
        with workers_lock:
            workers.append(threading.current_thread())
            if len(workers) == capacity:
                loop.call_soon_threadsafe(saturated.set)
            elif release.is_set():
                loop.call_soon_threadsafe(recovered.set)
        release.wait(10)

    def upstream(request):
        if request.url.path == "/rest/getMusicFolders.view":
            return reply({"subsonic-response": {
                "status": "ok", "version": "1.16.1",
                "musicFolders": {"musicFolder": [{"id": 2}]},
            }})
        assert request.url.path == "/api/song"
        return reply([])

    settings = Settings(subsonic_search_mode="ids", native_search_mode="ids",
                        native_search_entity_allowlist=("song",))
    backend = FakeNative()
    app = create_app(settings, indexer=backend, transport=httpx.MockTransport(upstream))
    recorder = Recorder()
    params = (*CREDS, ("query", "晴天"), ("f", "json"))

    async with (app.router.lifespan_context(app),
                httpx.AsyncClient(transport=httpx.ASGITransport(app),
                                  base_url="http://proxy") as client):
        app.state.subsonic_services = dataclasses.replace(
            services_for(recorder, settings), observe=observe)

        async def search():
            response = await client.get("/rest/search3", params=params)
            assert response.status_code == 200
            assert response.json()["subsonic-response"]["searchResult3"]["song"][0]["id"] == "s1"

        checks = []
        try:
            start = loop.time()
            for _ in range(capacity):
                await search()
            assert loop.time() - start < 2
            await asyncio.wait_for(saturated.wait(), 2)
            with workers_lock:
                blocked = tuple(workers)
            assert len(set(blocked)) == capacity

            overflow = [asyncio.create_task(search()) for _ in range(72)]
            heartbeat = asyncio.create_task(asyncio.to_thread(threading.current_thread))
            ready = asyncio.create_task(client.get("/readyz"))
            native = asyncio.create_task(client.get("/api/song?title=晴天&library_id=2"))
            checks = [*overflow, heartbeat, ready, native]
            # Release the observers before joining timed-out requests. Query workers
            # wait for their real threads even when the request task is cancelled.
            _, pending = await asyncio.wait(checks, timeout=2)
            assert not pending, "a blocked observer delayed a request or the default pool"
            for task in overflow:
                task.result()
            assert heartbeat.result() not in blocked
            assert ready.result().status_code == 200
            assert ready.result().json() == {"status": "ready"}
            assert native.result().status_code == 200
            assert [request.library_ids for request in backend.requests] == [(2,)]
            with workers_lock:
                assert tuple(workers) == blocked
        finally:
            release.set()
            await asyncio.gather(*checks, return_exceptions=True)

        for worker in blocked:
            await asyncio.to_thread(worker.join, 2)
            assert not worker.is_alive()
        await search()
        await asyncio.wait_for(recovered.wait(), 2)
        with workers_lock:
            assert len(workers) == capacity + 1
            last_worker = workers[-1]
        await asyncio.to_thread(last_worker.join, 2)
        assert not last_worker.is_alive()
