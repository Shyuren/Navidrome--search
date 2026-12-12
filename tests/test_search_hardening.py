"""Real metadata candidates, quoted client queries and bounded upstream pages."""

import asyncio
import json
from urllib.parse import parse_qs
from xml.etree import ElementTree as ET

import pytest

from app.indexer import SearchIndexer
from app.proxy import detect_search
from tests.index_helpers import seed_index
from tests.test_proxy import client_for, reply, subsonic
from tests.test_search_limits import RecordingIndex


@pytest.mark.parametrize(("query", "group", "name"), [
    ("zhoujielun", "artist", "周杰倫"), ("zjl", "artist", "周杰倫"),
    ("Jay Chou", "artist", "周杰倫"), ("jay chou", "artist", "周杰倫"),
    ("yehuimei", "album", "葉惠美"),
])
@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_subsonic_preserves_artist_and_album_candidates_in_large_discography(
    tmp_path, query, group, name, fmt,
):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    titles = [f"Track {i}" for i in range(16)]
    seed_index(index, [(title, "周杰倫", "葉惠美") for title in titles])
    candidates = index.resolve_query(query)
    assert name in candidates
    assert not set(candidates).intersection(titles)
    calls = []

    def handler(request):
        term = request.url.params["query"]
        calls.append(term)
        assert request.url.params["u"] == "caller"
        assert request.url.params["t"] == "caller-token"
        items = [{"id": "metadata-id", "name": name}] if term == name else []
        if fmt == "json":
            return reply({"subsonic-response": {"status": "ok", "searchResult3": {group: items}}})
        node = f'<{group} id="metadata-id" name="{name}"/>' if items else ""
        return reply((f'<subsonic-response status="ok"><searchResult3>{node}'
                      '</searchResult3></subsonic-response>').encode())

    async with client_for(handler, indexer=index) as client:
        response = await client.get("/rest/search3", params={
            "query": query, "f": fmt, "u": "caller", "t": "caller-token",
        })
    assert name in calls
    assert not set(calls).intersection(titles)
    if fmt == "json":
        assert response.json()["subsonic-response"]["searchResult3"][group] == [
            {"id": "metadata-id", "name": name},
        ]
    else:
        assert ET.fromstring(response.content).find(f"searchResult3/{group}").get("name") == name


@pytest.mark.parametrize("path", ["/rest/search2", "/rest/search3.view"])
@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_upstream_group_counts_match_pagination_window(path, method, fmt):
    result_key = "searchResult2" if "search2" in path else "searchResult3"
    calls = []
    pages = {"artistOffset": "2", "artistCount": "2", "albumOffset": "0", "albumCount": "0",
             "songOffset": "5", "songCount": "4"}

    async def handler(request):
        query = parse_qs(request.url.query.decode(), keep_blank_values=True)
        form = parse_qs((await request.aread()).decode(), keep_blank_values=True)
        values = {**query, **form}
        calls.append(values)
        if len(calls) > 1:
            # Replacements must remove duplicate values from both locations.
            for group, count in (("artist", 4), ("album", 0), ("song", 6)):
                for suffix, expected in (("Offset", 0), ("Count", count)):
                    key = group + suffix
                    assert values[key] == [str(expected)]
                    assert not (key in query and key in form)
        items = {}
        for group in ("artist", "album", "song"):
            offset = int(values.get(group + "Offset", ["0"])[-1])
            count = int(values.get(group + "Count", ["20"])[-1])
            items[group] = [{"id": f"{group}-{i}"} for i in range(10)][offset:offset + count]
        if fmt == "json":
            return reply({"subsonic-response": {"status": "ok", result_key: items}})
        nodes = "".join(f'<{group} id="{item["id"]}"/>'
                        for group, entries in items.items() for item in entries)
        return reply((f'<subsonic-response status="ok"><{result_key}>{nodes}'
                      f'</{result_key}></subsonic-response>').encode())

    async with client_for(handler, max_search_results=6) as client:
        if method == "GET":
            response = await client.get(path, params={"query": "qt", "f": fmt, **pages})
        else:
            response = await client.post(path, params={"query": "stale", **pages},
                                         data={"query": "qt", "f": fmt, **pages})
    assert len(calls) == 4
    if fmt == "json":
        result = response.json()["subsonic-response"][result_key]
    else:
        node = ET.fromstring(response.content).find(result_key)
        result = {group: [child.attrib for child in node.findall(group)]
                  for group in ("artist", "album", "song")}
    assert result["artist"] == [{"id": "artist-2"}, {"id": "artist-3"}]
    assert result["album"] == []
    assert result["song"] == [{"id": "song-5"}]


@pytest.mark.parametrize(("values", "expected"), [
    ({}, {"artistCount": "20", "albumCount": "20", "songCount": "20"}),
    ({"songOffset": "invalid", "songCount": "invalid"},
     {"artistCount": "20", "albumCount": "20", "songCount": "20"}),
    ({"songOffset": "-1", "songCount": "-2"},
     {"artistCount": "20", "albumCount": "20", "songCount": "0"}),
])
def test_upstream_count_defaults_and_invalid_pagination(values, expected):
    spec = detect_search("/rest/search3", "GET", [("query", "qt"), *values.items()], None)
    query, form = spec.params("晴天", 5000)
    assert form is None
    assert {key: value for key, value in query if key.endswith("Count")} == expected


@pytest.mark.parametrize(("path", "field", "container", "method"), [
    ("/rest/search3", "query", None, "GET"),
    ("/rest/search2.view", "query", None, "POST"),
    ("/api/song", "title", None, "GET"),
    ("/api/artist", "name", "filter", "GET"),
    ("/api/album", "name", "_filter", "GET"),
])
async def test_quoted_queries_resolve_unquoted_but_preserve_original_request(
    path, field, container, method,
):
    calls = []
    index = RecordingIndex()
    raw_query = '  " qt "  '

    if path.startswith("/api/"):
        from tests.test_t06_native_ids import ids_client
        from tests.test_t06_native_ids import response as native_response

        def native_handler(request):
            calls.append(request)
            assert not {field, "q", "query"}.intersection(request.url.params)
            if container:
                assert field not in json.loads(request.url.params[container])
            assert request.url.params.get_list("id") == ["a", "b", "c"]
            return native_response([{"id": "a", field: "晴天"}])

        data = {container: json.dumps({field: raw_query})} if container else {field: raw_query}
        async with ids_client(native_handler) as (client, catalog, _):
            result = await client.get(path, params=data)
        assert result.status_code == 200
        assert catalog.calls[0].query == "qt"
        assert len(calls) == 1
        return

    async def handler(request):
        values = dict(request.url.params)
        values.update({key: value[-1] for key, value in
                       parse_qs((await request.aread()).decode()).items()})
        term = json.loads(values[container])[field] if container else values[field]
        calls.append(term)
        return reply([{"id": term}] if path.startswith("/api/") else subsonic([{"id": term}]))

    data = {container: json.dumps({field: raw_query})} if container else {field: raw_query}
    async with client_for(handler, indexer=index) as client:
        if method == "POST":
            response = await client.post(path, data=data)
        else:
            response = await client.get(path, params=data)
    assert response.status_code == 200
    assert calls == [raw_query, "qt", "晴天"]
    assert index.calls == [("qt", {"/api/song": "songs", "/api/artist": "artists",
                                   "/api/album": "albums"}.get(path))]


@pytest.mark.parametrize("query", ['""', ' " \t　" ', '"q"', ' "a" '])
async def test_empty_or_single_letter_quoted_query_never_acquires_capacity(monkeypatch, query):
    async def unexpected_acquire(self):
        pytest.fail("Empty/single-letter searches must not acquire enhancement capacity")

    monkeypatch.setattr(asyncio.Semaphore, "acquire", unexpected_acquire)
    index = RecordingIndex()
    async with client_for(lambda request: reply(b"original"), indexer=index) as client:
        response = await client.get("/rest/search3", params={"query": query})
    assert response.content == b"original"
    assert index.calls == []


@pytest.mark.parametrize("query", ['""', '  " \t　"  ', '"a"', '"' + "x" * 255 + '"'])
def test_empty_single_letter_or_oversized_quoted_resolver_never_opens_database(tmp_path, monkeypatch,
                                                                            query):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")

    def unexpected(*args, **kwargs):
        pytest.fail("Ineligible queries must not query SQLite")

    monkeypatch.setattr(index._database, "resolve", unexpected)
    assert index.resolve_query(query) == [query]


@pytest.mark.parametrize("query", ['"qt"', ' "qingtian" ', '" 晴天 "'])
def test_quoted_resolver_uses_unquoted_forms_and_keeps_original_first(tmp_path, query):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    try:
        seed_index(index, [("晴天", "周杰倫", "葉惠美")])
        assert index.resolve_query(query) == [query, "晴天"]
    finally:
        index.close()


@pytest.mark.parametrize("query", ['"', "*", "'"])
def test_single_ascii_punctuation_only_matches_exact_metadata(tmp_path, query):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    try:
        seed_index(index, [(f"Song {query} end", "Artist", "Album")])
        assert index.resolve_query(query) == [query]
        seed_index(index, [(query, "Artist", "Album"), ("Other", "Artist", "Album")])
        assert index.resolve_query(query) == [query]
    finally:
        index.close()
