"""Native searches use entity-specific candidates and retain caller filters."""

import json
import re
from pathlib import Path

import pytest

from app.indexer import SearchIndexer
from tests.index_helpers import seed_index
from tests.test_proxy import client_for, reply


@pytest.fixture
def native_index(tmp_path):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    seed_index(index, [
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



@pytest.mark.parametrize("entity", ["song", "artist", "album"])
@pytest.mark.parametrize("query_format", ["field", "q", "query", "filter", "_filter", "_filters"])
@pytest.mark.parametrize("suffix", ["", "/"])
async def test_native_entities_preserve_auth_filters_sort_and_pagination(
    native_index, entity, query_format, suffix,
):
    from tests.test_t06_native_ids import Catalog, ids_client, response, rows

    field = "title" if entity == "song" else "name"
    calls = []

    def handler(request):
        calls.append(request)
        params = request.url.params
        assert request.headers["x-nd-authorization"] == "Bearer caller"
        assert request.headers["cookie"] == "session=caller"
        assert params["starred"] == "true"
        assert params.get_list("genre_id") == ["one", "two"]
        assert params.get_list("id") == ["a", "b", "c"]
        assert params["_start"] == "0" and params["_end"] == "3"
        assert field not in params and "q" not in params and "query" not in params
        if query_format in {"filter", "_filter", "_filters"}:
            assert json.loads(params[query_format]) == {"artist_id": "private-artist"}
        return response([rows(entity)[1], rows(entity)[2], rows(entity)[0], rows(entity)[0]])

    params = [("_start", "1"), ("_end", "2"), ("starred", "true"),
              ("genre_id", "one"), ("genre_id", "two"), ("_sort", field), ("_order", "ASC")]
    if query_format in {"filter", "_filter", "_filters"}:
        params.append((query_format, json.dumps({field: "qt", "artist_id": "private-artist"})))
    else:
        params.append((field if query_format == "field" else query_format, "qt"))
    async with ids_client(handler, catalog=Catalog()) as (client, _, _):
        result = await client.get(f"/api/{entity}{suffix}", params=params, headers={
            "x-nd-authorization": "Bearer caller", "cookie": "session=caller",
        })
    assert result.status_code == 200
    assert result.json() == [rows(entity)[2]]
    assert result.headers["x-total-count"] == "3"
    assert "content-range" not in result.headers
    assert len(calls) == 1



async def test_native_filter_rewrites_only_the_detected_filter_parameter():
    from tests.test_t06_native_ids import ids_client, response

    calls = []

    def handler(request):
        calls.append(request)
        params = request.url.params
        assert json.loads(params["filter"]) == {"starred": True}
        assert json.loads(params["_filter"]) == {}
        assert params.get_list("id") == ["a", "b", "c"]
        return response([{"id": "a", "name": "item"}])

    async with ids_client(handler) as (client, _, _):
        result = await client.get("/api/artist", params={
            "filter": '{"starred":true}', "_filter": '{"name":"qt"}',
        })
    assert result.json() == [{"id": "a", "name": "item"}]
    assert result.headers["x-total-count"] == "1"
    assert len(calls) == 1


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
