"""Query aliases work against unchanged metadata and reload without sync."""

import json
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import parse_qs

import pytest

from app.index_db import IndexWriter
from app.indexer import SearchIndexer
from app.query_aliases import QueryAliases
from app.search_text import _variants
from tests.index_helpers import seed_index
from tests.test_proxy import client_for, reply, subsonic


@pytest.fixture
def world_index(tmp_path):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    seed_index(index, [
        ("We Are the World", "USA for Africa", "World"),
        ("We Are the World (Live)", "USA for Africa", "Concert"),
        ("We Are the World (Remastered)", "USA for Africa", "Collection"),
    ], aliases={})
    yield index
    index.close()


@pytest.mark.parametrize("query", ["四海一家", "天下一家", "shyj", "SHYJ", "sihaiyijia", ' "四海一家" '])
def test_query_aliases_match_versions_without_reindexing(world_index, query):
    before = world_index.status()
    assert set(world_index.resolve_query(query, kind="songs")) == {
        query, "We Are the World", "We Are the World (Live)", "We Are the World (Remastered)",
    }
    assert world_index.status() == before
    with world_index._database._reader() as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 3
        assert not connection.execute(
            "SELECT 1 FROM entity_forms WHERE form='四海一家'").fetchall()


@pytest.mark.parametrize("query", ["四海一家", "shyj"])
async def test_post_form_returns_original_and_live_with_caller_auth(world_index, query):
    titles = ["We Are the World", "We Are the World (Live)"]
    calls = []

    async def handler(request):
        form = parse_qs((await request.aread()).decode())
        assert form["u"] == ["caller"]
        assert form["t"] == ["caller-token"]
        term = form["query"][0]
        calls.append(term)
        return reply(subsonic([{"id": str(i), "title": title}
                               for i, title in enumerate(titles) if term in title]))

    async with client_for(handler, indexer=world_index) as client:
        response = await client.post("/rest/search3.view", data={
            "query": query, "u": "caller", "t": "caller-token", "f": "json",
        })
    assert response.status_code == 200
    assert {song["title"] for song in response.json()["subsonic-response"]["searchResult3"]["song"]} == set(titles)
    assert "We Are the World" in calls


@pytest.mark.parametrize("query", ["新译名", "新譯名", "xinyiming", "xym"])
def test_custom_alias_mtime_reload_is_immediate_and_bidirectional(world_index, tmp_path, query):
    path = tmp_path / "aliases.json"
    path.write_text("{}")
    world_index.custom_aliases_path = path
    assert world_index.resolve_query(query) == [query]
    before = world_index.status()
    replacement = tmp_path / "replacement.json"
    replacement.write_text(json.dumps({"songs": {"We Are the World": ["新译名"]}}))
    replacement.replace(path)
    assert "We Are the World" in world_index.resolve_query(query)
    assert world_index.status() == before
    # Reverse direction: Chinese metadata is searchable using the original title.
    seed_index(world_index, [("新译名", "Artist", "Album")], aliases={})
    assert "新译名" in world_index.resolve_query("We Are the World")
    path.write_text("{}")
    assert "We Are the World" not in world_index.resolve_query(query)


def test_builtin_alias_file_is_also_hot_reloaded(tmp_path):
    path = tmp_path / "builtin.json"
    path.write_text('{"songs":{"Original":["旧译名"]}}')
    aliases = QueryAliases(builtin_path=path)
    assert "Original" in aliases.expand("旧译名")
    replacement = tmp_path / "replacement.json"
    replacement.write_text('{"songs":{"Original":["新译名"]}}')
    replacement.replace(path)
    assert aliases.expand("旧译名") == []
    assert "Original" in aliases.expand("xym")
    path.write_text("broken")
    assert "Original" in aliases.expand("新译名")


def test_concurrent_queries_observe_complete_alias_snapshots(world_index, tmp_path):
    path = tmp_path / "aliases.json"
    path.write_text('{"songs":{"We Are the World":["共同别名"]}}')
    world_index.custom_aliases_path = path
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(world_index.resolve_query, ["共同别名"] * 40))
    assert all("We Are the World" in result for result in results)


def test_legacy_alias_hash_does_not_invalidate_resume(world_index):
    options = {"backend": "navidrome", "scan": {"lastScan": "same", "count": 3},
               "aliases_hash": "legacy", "page_size": 500, "full": True, "watermarks": {}}
    writer = IndexWriter(world_index._database, lambda kind, value: _variants(value))
    writer.begin(options)
    writer.progress["cursor"]["songs"] = {"offset": 123}
    writer.commit_batch()
    generation = writer.progress["generation"]
    writer.close()
    options["aliases_hash"] = "changed"
    writer = IndexWriter(world_index._database, lambda kind, value: _variants(value))
    try:
        writer.begin(options)
        assert writer.progress["cursor"]["songs"] == {"offset": 123}
        assert writer.progress["generation"] == generation
    finally:
        writer.close()
