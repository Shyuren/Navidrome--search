"""Client protocol and streaming regression coverage for either deployment mode."""

import asyncio
import json
from urllib.parse import parse_qs
from xml.etree import ElementTree as ET

import httpx
import pytest

from app import proxy
from tests.test_proxy import Chunks, client_for, reply

REST_PATHS = [f"/rest/{name}{suffix}" for name in ("search", "search2", "search3")
              for suffix in ("", ".view")]


@pytest.mark.parametrize("path", REST_PATHS)
@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_all_subsonic_routes_preserve_auth_format_and_pagination(path, method, fmt):
    legacy = path.removesuffix(".view") == "/rest/search"
    result_key = "searchResult" if legacy else (
        "searchResult2" if "search2" in path else "searchResult3")
    group = "match" if legacy else "song"
    calls = []
    credentials = {"u": "listener", "t": "token", "s": "salt", "p": "enc:1234",
                   "v": "1.16.1", "c": "client", "f": fmt, "musicFolderId": "private"}

    async def handler(request):
        assert request.url.path == path
        assert request.method == method
        assert request.headers["authorization"] == "Bearer caller"
        params = dict(request.url.params)
        form = parse_qs((await request.aread()).decode()) if method == "POST" else {}
        combined = {**params, **{key: values[-1] for key, values in form.items()}}
        calls.append(combined)
        for key, value in credentials.items():
            assert combined[key] == value
        if method == "POST":
            assert form["query"] == [combined["query"]]
            if len(calls) > 1:
                assert "query" not in params  # stale URL term must also be removed
            assert params["u"] == "listener"  # auth stays in its original location
        term = combined["query"]
        ident = {"qt": "one", "晴天": "two", "紅豆": "three"}[term]
        if fmt == "json":
            return reply({"subsonic-response": {"status": "ok", result_key: {
                group: [{"id": ident, "title": term}], "totalHits": 99, "offset": 0}}})
        return reply((f'<subsonic-response xmlns="http://subsonic.org/restapi" status="ok">'
                      f'<{result_key} totalHits="99" offset="0">'
                      f'<{group} id="{ident}" title="{term}"/>'
                      f'</{result_key}></subsonic-response>').encode(),
                     headers=[("content-type", "application/xml")])

    page = {"offset": "1", "count": "1"} if legacy else {"songOffset": "1", "songCount": "1"}
    async with client_for(handler) as client:
        if method == "GET":
            response = await client.get(path, params={**credentials, **page, "query": "qt"},
                                        headers={"authorization": "Bearer caller"})
        else:
            response = await client.post(path, params={"u": "listener", "query": "qt", **page},
                                         data={**{k: v for k, v in credentials.items() if k != "u"},
                                               **page, "query": "qt"},
                                         headers={"authorization": "Bearer caller"})
    assert response.status_code == 200
    if fmt == "json":
        result = response.json()["subsonic-response"][result_key]
        assert [item["id"] for item in result[group]] == ["two"]
        if legacy:
            assert result["totalHits"] == 3
            assert result["offset"] == 1
    else:
        root = ET.fromstring(response.content)
        assert [node.get("id") for node in root.iter() if node.tag.endswith(group)] == ["two"]
        if legacy:
            assert root[0].get("totalHits") == "3"
            assert root[0].get("offset") == "1"
    assert len(calls) == 4
    offset_key = "offset" if legacy else "songOffset"
    assert all(call[offset_key] == "0" for call in calls[1:])


@pytest.mark.parametrize("path", ["/rest/stream", "/rest/stream.view", "/rest/download",
                                 "/rest/download.view", "/rest/getCoverArt"])
async def test_audio_and_cover_ranges_are_forwarded_without_buffering(path):
    stream = Chunks([b"ab", b"cd"])

    async def handler(request):
        assert request.headers["range"] == "bytes=2-5"
        assert request.headers["if-range"] == '"track"'
        assert request.url.params["id"] == "track"
        return httpx.Response(206, stream=stream, headers={
            "content-range": "bytes 2-5/100", "accept-ranges": "bytes",
            "content-length": "4", "content-type": "audio/mpeg", "etag": '"track"'})

    async with client_for(handler) as client:
        response = await client.get(path + "?id=track", headers={
            "range": "bytes=2-5", "if-range": '"track"'})
    assert response.status_code == 206
    assert response.content == b"abcd"
    assert response.headers["content-range"] == "bytes 2-5/100"
    assert response.headers["accept-ranges"] == "bytes"
    assert response.headers["content-length"] == "4"
    assert stream.closed


async def test_first_audio_chunk_reaches_asgi_before_upstream_finishes():
    """A buffered implementation deadlocks: source waits for downstream's first chunk."""
    first_sent = asyncio.Event()
    closed = asyncio.Event()

    class SlowStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"first"
            await asyncio.wait_for(first_sent.wait(), 2)
            yield b"last"

        async def aclose(self):
            closed.set()

    app = proxy.create_app(transport=httpx.MockTransport(
        lambda request: httpx.Response(206, stream=SlowStream(),
                                      headers={"content-range": "bytes 0-8/9"})))
    messages = []
    never = asyncio.Event()

    async def receive():
        await never.wait()

    async def send(message):
        messages.append(message)
        if message["type"] == "http.response.body" and message.get("body") == b"first":
            first_sent.set()

    scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"},
             "http_version": "1.1", "scheme": "http", "method": "GET", "path": "/rest/stream",
             "raw_path": b"/rest/stream", "query_string": b"id=one", "headers": [],
             "server": ("proxy", 80), "client": ("127.0.0.1", 1234)}
    async with app.router.lifespan_context(app):
        await asyncio.wait_for(app(scope, receive, send), 3)
    assert first_sent.is_set() and closed.is_set()
    assert b"".join(message.get("body", b"") for message in messages) == b"firstlast"


async def test_resolver_failure_preserves_original_search(monkeypatch):
    from tests.test_proxy import Index

    def broken(self, term):
        raise RuntimeError("index unavailable")

    monkeypatch.setattr(Index, "resolve_query", broken)
    calls = []

    def handler(request):
        calls.append(request)
        return reply(b"original")

    async with client_for(handler) as client:
        assert (await client.get("/rest/search3?query=qt")).content == b"original"
    assert len(calls) == 1


async def test_oversized_original_search_streams_unchanged(monkeypatch):
    monkeypatch.setattr(proxy, "MAX_SEARCH_BYTES", 8)
    chunks = [b"12345", b"67890", b"last"]
    stream = Chunks(chunks)
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, stream=stream, headers={"content-length": "14"})

    async with client_for(handler) as client:
        response = await client.get("/rest/search3?query=qt")
    assert response.content == b"".join(chunks)
    assert response.status_code == 200
    assert len(calls) == 1 and stream.closed


async def test_large_post_form_passes_through_once(monkeypatch):
    monkeypatch.setattr(proxy, "MAX_FORM_BYTES", 8)
    bodies = []

    async def handler(request):
        bodies.append(await request.aread())
        return reply(b"original")

    async with client_for(handler) as client:
        response = await client.post("/rest/search3?query=qt", content=b"query=qt&extra=large",
                                     headers={"content-type": "application/x-www-form-urlencoded"})
    assert response.content == b"original"
    assert bodies == [b"query=qt&extra=large"]



async def test_native_json_filter_remains_supported():
    from tests.test_t06_native_ids import ids_client, response

    calls = []

    def handler(request):
        calls.append(request)
        assert json.loads(request.url.params["_filter"]) == {"starred": True}
        assert request.url.params.get_list("id") == ["a", "b", "c"]
        return response([{"id": value, "title": "晴天"} for value in ("a", "b", "c")])

    async with ids_client(handler) as (client, catalog, _):
        result = await client.get("/api/song", params={
            "_filter": '{"title":"qt","starred":true}',
        })
    assert catalog.calls[0].query == "qt"
    assert {song["id"] for song in result.json()} == {"a", "b", "c"}
    assert len(calls) == 1
