import gzip
import json
from contextlib import asynccontextmanager
from xml.etree import ElementTree as ET

import httpx
import pytest

from app.config import Settings
from app.proxy import clean_headers, create_app


class Index:
    def resolve_query(self, term, *, kind=None):
        return [term, "晴天", "紅豆"] if term == "qt" else [term]


class Chunks(httpx.AsyncByteStream):
    def __init__(self, chunks):
        self.chunks = chunks
        self.closed = False

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk

    async def aclose(self):
        self.closed = True


def reply(body=b"", status=200, headers=None):
    if isinstance(body, (dict, list)):
        body = json.dumps(body, ensure_ascii=False).encode()
        headers = [("content-type", "application/json")] + list(headers or [])
    return httpx.Response(status, headers=headers, stream=Chunks([body]))


@asynccontextmanager
async def client_for(handler, *, indexer=None, **kwargs):
    app = create_app(Settings(**kwargs), indexer=indexer or Index(),
                     transport=httpx.MockTransport(handler))
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://proxy") as client,
    ):
        yield client


def subsonic(songs):
    return {"subsonic-response": {"status": "ok", "version": "1.16.1",
                                   "searchResult3": {"song": songs}}}


async def test_streaming_range_headers_and_cookies():
    stream = Chunks([b"ab", b"cd"])

    async def handler(request):
        assert request.headers["range"] == "bytes=0-3"
        assert request.headers["authorization"] == "Bearer user-token"
        assert request.url.path == "/rest/stream.view"
        assert request.url.params.get_list("id") == ["1", "2"]
        assert "x-remove" not in request.headers
        assert request.headers["host"] == "127.0.0.1:14533"
        return httpx.Response(206, headers=[
            ("content-type", "audio/mpeg"), ("content-length", "4"),
            ("content-range", "bytes 0-3/100"), ("accept-ranges", "bytes"),
            ("set-cookie", "a=1"), ("set-cookie", "b=2"),
            ("connection", "x-hidden"), ("x-hidden", "remove"), ("etag", '"abc"'),
        ], stream=stream)

    async with client_for(handler) as client:
        response = await client.get("/rest/stream.view?id=1&id=2", headers={
            "Range": "bytes=0-3", "Authorization": "Bearer user-token",
            "Connection": "x-remove", "x-remove": "remove",
        })
    assert response.status_code == 206
    assert response.content == b"abcd"
    assert response.headers["content-range"] == "bytes 0-3/100"
    assert response.headers.get_list("set-cookie") == ["a=1", "b=2"]
    assert response.headers["etag"] == '"abc"'
    assert "x-hidden" not in response.headers
    assert stream.closed


async def test_upload_and_encoded_path_are_preserved():
    async def handler(request):
        assert request.method == "PUT"
        assert request.url.raw_path == b"/base/api/playlist/a%2Fb?x=%2F&x=2"
        assert await request.aread() == b"payload"
        return reply(b"ok", 201)

    async with client_for(handler, navidrome_url="http://upstream/base") as client:
        response = await client.put("/api/playlist/a%2Fb?x=%2F&x=2", content=b"payload")
    assert response.status_code == 201


async def test_subsonic_json_merge_dedupe_and_pagination():
    seen = []

    def handler(request):
        params = request.url.params
        seen.append(dict(params))
        assert params["u"] == "caller"
        assert params["t"] == "caller-token"
        term = params["query"]
        songs = {"qt": [{"id": "1", "title": "Original"}],
                 "晴天": [{"id": "1", "title": "Original"}, {"id": "2", "title": "晴天"}],
                 "紅豆": [{"id": "3", "title": "紅豆"}]}[term]
        return reply(subsonic(songs), headers=[("etag", '"stale"')])

    async with client_for(handler) as client:
        response = await client.get("/rest/search3.view", params={
            "query": "qt", "u": "caller", "t": "caller-token", "f": "json",
            "songOffset": "1", "songCount": "1",
        })
    assert response.status_code == 200
    result = response.json()["subsonic-response"]["searchResult3"]
    assert result["song"] == [{"id": "2", "title": "晴天"}]
    assert "etag" not in response.headers
    assert len(seen) == 4
    assert all(item["songOffset"] == "0" for item in seen[1:])


async def test_default_xml_and_post_form_expansion():
    from urllib.parse import parse_qs
    calls = []

    async def handler(request):
        form = parse_qs((await request.aread()).decode())
        calls.append(form)
        assert form["u"] == ["caller"]
        assert form["p"] == ["caller-password"]
        assert request.method == "POST"
        term = form["query"][0]
        ident = {"qt": "1", "晴天": "2", "紅豆": "3"}[term]
        return reply((f'<subsonic-response xmlns="http://subsonic.org/restapi" status="ok">'
                      f'<searchResult2><song id="{ident}" title="{term}"/></searchResult2>'
                      '</subsonic-response>').encode(), headers=[("content-type", "text/xml")])

    async with client_for(handler) as client:
        response = await client.post("/rest/search2", data={
            "query": "qt", "u": "caller", "p": "caller-password", "songCount": "2",
        })
    root = ET.fromstring(response.content)
    assert [node.get("id") for node in root.iter() if node.tag.endswith("song")] == ["1", "2"]
    assert response.headers["content-type"] == "text/xml"
    assert len(calls) == 3
    assert all(form["songOffset"] == ["0"] for form in calls[1:])


@pytest.mark.parametrize("use_filter", [False, True])
async def test_native_search_preserves_filters_and_repaginates(use_filter):
    seen = []

    def handler(request):
        params = request.url.params
        assert request.headers["x-nd-authorization"] == "Bearer jwt"
        assert params["starred"] == "true"
        term = json.loads(params["filter"])["title"] if use_filter else params["title"]
        if use_filter:
            assert json.loads(params["filter"])["album_id"] == "album-1"
        seen.append(dict(params))
        songs = {"qt": [{"id": "1", "title": "Zed"}],
                 "晴天": [{"id": "2", "title": "Alpha"}],
                 "紅豆": [{"id": "3", "title": "Beta"}]}[term]
        return reply(songs, headers=[("x-total-count", "99")])

    params = {"_start": "1", "_end": "2", "_sort": "title", "_order": "ASC", "starred": "true"}
    params.update({"filter": json.dumps({"title": "qt", "album_id": "album-1"})}
                  if use_filter else {"title": "qt"})
    async with client_for(handler) as client:
        response = await client.get("/api/song", params=params,
                                    headers={"x-nd-authorization": "Bearer jwt"})
    assert response.json() == [{"id": "3", "title": "Beta"}]
    assert response.headers["x-total-count"] == "3"
    assert all(params["_start"] == "0" for params in seen[1:])


@pytest.mark.parametrize("failure", ["http", "protocol", "malformed", "timeout"])
async def test_search_expansion_failure_returns_original(failure):
    body = json.dumps(subsonic([{"id": "original"}])).encode()

    def handler(request):
        if request.url.params["query"] == "qt":
            return reply(body, headers=[("content-type", "application/json")])
        if failure == "http":
            return reply(b"denied", 403)
        if failure == "protocol":
            return reply({"subsonic-response": {"status": "failed"}})
        if failure == "malformed":
            return reply(b"not json")
        raise httpx.ReadTimeout("test timeout")

    async with client_for(handler) as client:
        response = await client.get("/rest/search3?query=qt&f=json")
    assert response.content == body
    assert response.status_code == 200


async def test_authentication_error_is_forwarded_without_expansion():
    calls = []

    def handler(request):
        calls.append(request)
        return reply(b"unauthorized", 401, [("www-authenticate", "Bearer")])

    async with client_for(handler) as client:
        response = await client.get("/api/song?title=qt")
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"
    assert len(calls) == 1


async def test_compressed_ordinary_response_is_not_decoded_or_corrupted():
    compressed = gzip.compress(b"cover bytes")

    def handler(request):
        return reply(compressed, headers=[("content-encoding", "gzip"),
                                          ("content-length", str(len(compressed)))])

    async with client_for(handler) as client:
        response = await client.get("/rest/getCoverArt?id=1")
    assert response.content == b"cover bytes"
    assert response.headers["content-length"] == str(len(compressed))


async def test_upstream_unavailable_is_502():
    def handler(request):
        raise httpx.ConnectError("unavailable")

    async with client_for(handler) as client:
        response = await client.get("/ping")
    assert response.status_code == 502


async def test_empty_and_unknown_query_pass_through():
    calls = []

    def handler(request):
        calls.append(request)
        return reply(b"unchanged")

    async with client_for(handler) as client:
        for url in ["/rest/search3?query=", "/rest/search3?query=unknown", "/api/song?_start=0"]:
            assert (await client.get(url)).content == b"unchanged"
    assert len(calls) == 3


async def test_jsonp_passes_through():
    calls = []
    body = b'callback({"subsonic-response": {"status": "ok"}})'

    def handler(request):
        calls.append(request)
        return reply(body, headers=[("content-type", "application/javascript")])

    async with client_for(handler) as client:
        response = await client.get("/rest/search3?query=qt&f=jsonp&callback=callback")
    assert response.content == body
    assert len(calls) == 1


def test_hop_by_hop_header_names_are_case_insensitive():
    assert clean_headers([(b"Connection", b"X-Secret"), (b"X-Secret", b"1"),
                          (b"Set-Cookie", b"a=1")]) == [(b"Set-Cookie", b"a=1")]


@pytest.mark.parametrize("kwargs", [
    {"navidrome_url": "file:///tmp/test"}, {"navidrome_url": "http://user:pass@host"},
    {"index_refresh_seconds": 0}, {"max_query_variants": 0},
])
def test_invalid_settings_fail_early(kwargs):
    with pytest.raises(ValueError):
        Settings(**kwargs)
