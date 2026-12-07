"""Empty queries and overloaded enhancements remain transparent to callers."""

import asyncio
import json
from collections import Counter
from urllib.parse import parse_qsl

import httpx
import pytest

from app.config import Settings
from tests.test_proxy import client_for, reply, subsonic


class RecordingIndex:
    def __init__(self):
        self.calls = []

    def resolve_query(self, term, *, kind=None):
        self.calls.append((term, kind))
        return [term, "晴天"]


@pytest.mark.parametrize("query", ["", "  \t\n", "　", '""', '"  \t　"', '  ""  '])
@pytest.mark.parametrize("path", ["/rest/search", "/rest/search2.view", "/rest/search3"])
@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_empty_subsonic_search_never_uses_resolver(path, method, query):
    index = RecordingIndex()
    calls = []

    async def handler(request):
        calls.append(request)
        return reply(b"original", headers=[("etag", '"unchanged"')])

    async with client_for(handler, indexer=index) as client:
        if method == "GET":
            response = await client.get(path, params={"query": query})
        else:
            # Empty form values must take precedence over a stale URL query.
            response = await client.post(path, params={"query": "qt"}, data={"query": query})
    assert response.content == b"original"
    assert response.headers["etag"] == '"unchanged"'
    assert len(calls) == 1
    if method == "GET":
        assert calls[0].url.params["query"] == query
    else:
        from urllib.parse import parse_qs
        assert parse_qs(calls[0].content.decode(), keep_blank_values=True)["query"] == [query]
        assert calls[0].url.params["query"] == "qt"
    assert index.calls == []


@pytest.mark.parametrize(("entity", "field"), [("song", "title"), ("artist", "name"),
                                                ("album", "name")])
@pytest.mark.parametrize(("container", "term"), [
    (None, ""), (None, " \t\n　"), (None, '""'), (None, ' " \t　" '),
    *[(container, term) for container in ("filter", "_filter")
      for term in ("", " \t\n　", '""', '" \t　"', None, False, 42, [])],
])
async def test_empty_or_invalid_native_term_never_uses_resolver(entity, field, container, term):
    index = RecordingIndex()
    calls = []

    def handler(request):
        calls.append(request)
        return reply([])

    data = {field: term, "q": "qt"}
    params = {container: json.dumps(data)} if container else data
    async with client_for(handler, indexer=index) as client:
        response = await client.get(f"/api/{entity}", params=params)
    assert response.json() == []
    assert len(calls) == 1
    assert index.calls == []


async def test_oversized_query_passes_through_without_resolution():
    index = RecordingIndex()
    async with client_for(lambda request: reply(b"unchanged"), indexer=index) as client:
        response = await client.get("/rest/search3", params={"query": "晴" * 257})
    assert response.content == b"unchanged"
    assert index.calls == []


@pytest.mark.parametrize("limit", [1, 2])
async def test_global_concurrency_bounds_body_reads_and_overload_passes_through(limit):
    gate = asyncio.Event()
    saturated = asyncio.Event()
    active = peak = 0
    expanded = Counter()
    original_body = json.dumps(subsonic([{"id": "original"}])).encode()

    class BlockedResponse(httpx.AsyncByteStream):
        def __init__(self, term):
            self.term = term

        async def __aiter__(self):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            if active == limit:
                saturated.set()
            try:
                await gate.wait()
                yield json.dumps(subsonic([{"id": self.term}])).encode()
            finally:
                active -= 1

    def handler(request):
        if request.url.path == "/rest/stream":
            return reply(b"audio", 206)
        if "songCount" not in request.url.params:
            return reply(original_body, headers=[("etag", '"original"')])
        expanded[request.headers["x-request-id"]] += 1
        return httpx.Response(200, stream=BlockedResponse(request.url.params["query"]))

    async with client_for(handler, max_concurrent_searches=limit) as client:
        tasks = [asyncio.create_task(client.get("/rest/search3?query=qt", headers={
            "x-request-id": str(i),
        })) for i in range(limit)]
        try:
            await asyncio.wait_for(saturated.wait(), 2)
            # Overload returns the original immediately, without joining a queue.
            overflow = await asyncio.wait_for(client.get("/rest/search3?query=qt", headers={
                "x-request-id": "overflow",
            }), 2)
            assert overflow.content == original_body
            assert overflow.headers["etag"] == '"original"'
            assert expanded["overflow"] == 0
            audio = await asyncio.wait_for(client.get("/rest/stream"), 2)
            assert audio.status_code == 206 and audio.content == b"audio"
            gate.set()
            responses = await asyncio.wait_for(asyncio.gather(*tasks), 2)
            assert all(len(r.json()["subsonic-response"]["searchResult3"]["song"]) == 3
                       for r in responses)
            assert peak == limit and active == 0
            assert all(expanded[str(i)] == 2 for i in range(limit))
            retry = await client.get("/rest/search3?query=qt", headers={"x-request-id": "retry"})
            assert retry.status_code == 200 and expanded["retry"] == 2
        finally:
            gate.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.parametrize("phase", ["original", "expanded"])
async def test_cancelled_search_releases_capacity_and_closes_upstream(phase):
    entered = asyncio.Event()
    gate = asyncio.Event()
    closed = asyncio.Event()
    block = True
    expanded = 0

    class BlockedResponse(httpx.AsyncByteStream):
        async def __aiter__(self):
            entered.set()
            await gate.wait()
            yield b"unused"

        async def aclose(self):
            closed.set()

    def handler(request):
        nonlocal expanded
        is_expanded = "songCount" in request.url.params
        expanded += is_expanded
        if block and is_expanded == (phase == "expanded"):
            return httpx.Response(200, stream=BlockedResponse())
        return reply(subsonic([{"id": request.url.params["query"]}]))

    async with client_for(handler, max_concurrent_searches=1) as client:
        task = asyncio.create_task(client.get("/rest/search3?query=qt"))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert closed.is_set()
            # Cancellation propagates before the owned task finishes cleanup.
            for _ in range(5):
                await asyncio.sleep(0)
            block = False
            before = expanded
            response = await asyncio.wait_for(client.get("/rest/search3?query=qt"), 2)
            assert len(response.json()["subsonic-response"]["searchResult3"]["song"]) == 3
            assert expanded - before == 2
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("phase", ["original", "expanded"])
async def test_upstream_failure_releases_search_capacity(phase):
    fail = True
    expanded = 0

    def handler(request):
        nonlocal expanded
        is_expanded = "songCount" in request.url.params
        expanded += is_expanded
        if fail and is_expanded == (phase == "expanded"):
            raise httpx.ConnectError("unavailable")
        return reply(subsonic([{"id": request.url.params["query"]}]))

    async with client_for(handler, max_concurrent_searches=1) as client:
        response = await client.get("/rest/search3?query=qt")
        assert response.status_code == (502 if phase == "original" else 200)
        fail = False
        before = expanded
        response = await client.get("/rest/search3?query=qt")
        assert len(response.json()["subsonic-response"]["searchResult3"]["song"]) == 3
        assert expanded - before == 2


@pytest.mark.parametrize("phase", ["headers", "body"])
async def test_slow_original_can_still_use_enhancement_budget(phase):
    class SlowOriginal(httpx.AsyncByteStream):
        async def __aiter__(self):
            await asyncio.sleep(.6)
            yield json.dumps(subsonic([])).encode()

    async def handler(request):
        term = request.url.params["query"]
        if term != "qt":
            return reply(subsonic([{"id": term}]))
        if phase == "body":
            return httpx.Response(200, stream=SlowOriginal())
        await asyncio.sleep(.6)
        return reply(subsonic([]))

    async with client_for(handler, request_timeout_seconds=2,
                          search_enhancement_timeout_seconds=.5) as client:
        response = await client.get("/rest/search3", params={"query": "qt"})

    assert response.status_code == 200
    songs = response.json()["subsonic-response"]["searchResult3"]["song"]
    assert {song["id"] for song in songs} == {"晴天", "紅豆"}


@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_search_retries_broken_original_connection_with_caller_credentials(method):
    calls = []

    def handler(request):
        params = dict(request.url.params)
        if method == "POST":
            params.update(parse_qsl(request.content.decode()))
        assert params["u"] == "caller"
        assert params["t"] == "test-token"
        assert params["s"] == "test-salt"
        calls.append(params["query"])
        if len(calls) == 1:
            raise httpx.RemoteProtocolError("Disconnected before response")
        return reply(subsonic([{"id": params["query"]}]))

    params = {"query": "qt", "u": "caller", "t": "test-token", "s": "test-salt"}
    async with client_for(handler) as client:
        response = await client.request(method, "/rest/search3",
                                        **{"params" if method == "GET" else "data": params})
    assert response.status_code == 200
    assert calls[:2] == ["qt", "qt"]
    songs = response.json()["subsonic-response"]["searchResult3"]["song"]
    assert {song["id"] for song in songs} == {"qt", "晴天", "紅豆"}


@pytest.mark.parametrize("value", [0, -1])
def test_invalid_concurrency_limit_fails_early(value):
    with pytest.raises(ValueError, match="Search limits"):
        Settings(max_concurrent_searches=value)


def test_alias_and_concurrency_environment_configuration(monkeypatch, tmp_path):
    path = str(tmp_path / "aliases.json")
    monkeypatch.setenv("CUSTOM_ALIASES_PATH", path)
    monkeypatch.setenv("MAX_CONCURRENT_SEARCHES", "2")
    settings = Settings.from_env()
    assert settings.custom_aliases_path == path
    assert settings.max_concurrent_searches == 2
