"""Native searches use entity-specific candidates and retain caller filters."""

import json
import re
from pathlib import Path

import pytest

from app.indexer import SearchIndexer
from tests.test_proxy import client_for, reply


@pytest.fixture
def native_index():
    index = SearchIndexer("http://upstream")
    index._snapshot = index._build_snapshot([
        ("晴天", "青田", "秋天"),
        ("紅豆", "秋田", "气体"),
    ], [])
    return index


@pytest.mark.parametrize(("kind", "expected"), [
    ("songs", {"晴天", "紅豆"}),
    ("artists", {"青田", "秋田"}),
    ("albums", {"秋天", "气体"}),
])
def test_query_candidates_stay_in_entity_scope(native_index, kind, expected):
    assert set(native_index.resolve_query("qt", kind=kind)) == {"qt", *expected}
    with pytest.raises(TypeError):
        native_index._snapshot.scoped_postings[kind]["qt"] = ("bad",)


@pytest.mark.parametrize(("entity", "terms"), [
    ("song", ["晴天", "紅豆"]),
    ("artist", ["青田", "秋田"]),
    ("album", ["秋天", "气体"]),
])
@pytest.mark.parametrize("query_format", ["field", "q", "query", "filter", "_filter"])
@pytest.mark.parametrize("suffix", ["", "/"])
async def test_native_entities_preserve_auth_filters_sort_and_pagination(
    native_index, entity, terms, query_format, suffix
):
    field = "title" if entity == "song" else "name"
    labels = dict(zip(["qt", *terms], ["Zed", "Alpha", "Beta"], strict=True))
    calls = []

    def handler(request):
        params = request.url.params
        assert request.headers["x-nd-authorization"] == "Bearer caller"
        assert request.headers["cookie"] == "session=caller"
        assert params["starred"] == "true"
        assert params.get_list("genre_id") == ["one", "two"]
        if query_format in {"filter", "_filter"}:
            filters = json.loads(params[query_format])
            assert filters["artist_id"] == "private-artist"
            term = filters[field]
        else:
            term = params[field if query_format == "field" else query_format]
        calls.append(term)
        if len(calls) > 1:
            assert params["_start"] == "0"
            assert params["_end"] == "5000"
        # Duplicate IDs across candidates must not inflate the count.
        return reply([{"id": "original", field: "Zed"},
                      {"id": term, field: labels[term]}] if term != "qt" else
                     [{"id": "original", field: "Zed"}],
                     headers=[("x-total-count", "99"), ("content-range", "0-1/99")])

    params = [("_start", "1"), ("_end", "2"), ("starred", "true"),
              ("genre_id", "one"), ("genre_id", "two")]
    if query_format in {"filter", "_filter"}:
        params.append((query_format, json.dumps({field: "qt", "artist_id": "private-artist"})))
    else:
        params.append((field if query_format == "field" else query_format, "qt"))
    async with client_for(handler, indexer=native_index) as client:
        response = await client.get(f"/api/{entity}{suffix}", params=params, headers={
            "x-nd-authorization": "Bearer caller", "cookie": "session=caller",
        })
    assert response.status_code == 200
    assert response.json() == [{"id": terms[1], field: "Beta"}]
    assert response.headers["x-total-count"] == "3"
    assert "content-range" not in response.headers
    assert calls[0] == "qt"
    assert set(calls[1:]) == {"qt", *terms}
    assert len(calls) == 4


async def test_native_filter_rewrites_only_the_detected_filter_parameter():
    def handler(request):
        params = request.url.params
        assert params["filter"] == '{"starred":true}'
        return reply([{"id": params["_filter"], "name": "item"}])

    async with client_for(handler) as client:
        response = await client.get("/api/artist", params={
            "filter": '{"starred":true}', "_filter": '{"name":"qt"}',
        })
    assert response.headers["x-total-count"] == "3"


@pytest.mark.parametrize("path", ["/api/artist", "/api/album", "/api/artist/id", "/api/album/id"])
async def test_native_writes_and_detail_requests_pass_through(path):
    calls = []

    async def handler(request):
        calls.append((request.method, request.url.path, await request.aread()))
        return reply(b"unchanged")

    async with client_for(handler) as client:
        response = await client.post(path + "?name=qt", data={"name": "qt"})
        assert response.content == b"unchanged"
        if path.endswith("/id"):
            assert (await client.get(path + "?name=qt")).content == b"unchanged"
    assert calls[0] == ("POST", path, b"name=qt")
    assert len(calls) == (2 if path.endswith("/id") else 1)


@pytest.mark.parametrize("template", ["nginx.conf.example", "Caddyfile.example"])
def test_gateway_search_matchers_cover_exact_search_routes(template):
    content = (Path(__file__).resolve().parents[1] / "deploy" / template).read_text()
    pattern = re.search(r"\^/\S+\$", content)[0]
    for path in ["/rest/search", "/rest/search2", "/rest/search3",
                 "/rest/search.view", "/rest/search2.view", "/rest/search3.view",
                 "/api/song", "/api/artist", "/api/album", "/healthz"]:
        assert re.fullmatch(pattern, path)
        assert re.fullmatch(pattern, path + "/")
    for path in ["/", "/api/artist/id", "/api/album/id", "/api/songs", "/api/album-list",
                 "/api/login", "/rest/stream", "/rest/getCoverArt", "/rest/search4"]:
        assert re.fullmatch(pattern, path) is None
