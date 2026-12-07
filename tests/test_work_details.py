"""Directed works hydrate real IDs beyond the broad-query budget."""
import json
from urllib.parse import parse_qs
from xml.etree import ElementTree as ET

import pytest

from app.indexer import SearchIndexer
from tests.index_helpers import seed_index
from tests.test_proxy import client_for, reply, subsonic


@pytest.mark.parametrize("fmt", ["json", "xml"])
@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_many_work_targets_use_authenticated_ids(tmp_path, fmt, method):
    rules = tmp_path / "aliases.json"
    titles = [f"Theme {i}" for i in range(14)] + ["trust you"]
    rules.write_text(json.dumps({"song_queries": {"作品": [
        {"title": title, "artist": "Singer"} for title in titles + ["Absent"]
    ]}}))
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db",
                          custom_aliases_path=rules)
    seed_index(index, [(title, "Singer", "Album") for title in titles]
               + [("trust you", "Wrong singer", "Other")], aliases={})
    calls = []

    async def handler(request):
        params = dict(request.url.params)
        params.update({k: v[-1] for k, v in parse_qs((await request.aread()).decode()).items()})
        assert params["u"] == "caller"
        assert params["t"] == "test-token"
        calls.append((request.url.path, params))
        song = None
        if "getSong" in request.url.path:
            id_ = params["id"]
            song = {"id": id_, "title": titles[int(id_)], "artist": "Singer"}
        if fmt == "json":
            return reply({"subsonic-response": {"status": "ok", "song": song}}
                         if song else subsonic([]))
        root = ET.Element("subsonic-response", status="ok")
        if song:
            ET.SubElement(root, "song", song)
        else:
            ET.SubElement(root, "searchResult3")
        return reply(ET.tostring(root))

    try:
        async with client_for(handler, indexer=index) as client:
            response = await client.request(method, "/rest/search3.view",
                                            **{"params" if method == "GET" else "data": {
                                                "query": "作品", "u": "caller", "t": "test-token",
                                                "f": fmt, "songCount": "20"}})
        if fmt == "json":
            songs = response.json()["subsonic-response"]["searchResult3"]["song"]
        else:
            songs = [node.attrib for node in ET.fromstring(response.content).find("searchResult3")]
        assert [song["title"] for song in songs] == titles
        assert all(song["artist"] == "Singer" for song in songs)
        details = [p for path, p in calls if "getSong" in path]
        assert len(details) == 15
        assert {p["id"] for p in details} == {str(i) for i in range(15)}
        assert all(p.get("query") == "作品" for path, p in calls if "getSong" not in path)
    finally:
        index.close()


async def test_unconstrained_target_keeps_alternate_recordings(tmp_path):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    songs = [
        {"id": "0", "title": "Secret Base", "artist": "Game composer"},
        {"id": "1", "title": "secret base ～君がくれたもの～", "artist": "ZONE"},
    ]
    seed_index(index, [(s["title"], s["artist"], "Album") for s in songs], aliases={})

    def handler(request):
        if "getSong" in request.url.path:
            return reply({"subsonic-response": {"status": "ok", "song": songs[0]}})
        return reply(subsonic([] if request.url.params["query"] == "未闻花名" else songs))

    try:
        async with client_for(handler, indexer=index) as client:
            response = await client.get("/rest/search3", params={"query": "未闻花名", "f": "json"})
        result = response.json()["subsonic-response"]["searchResult3"]["song"]
        assert {song["id"] for song in result} == {"0", "1"}
    finally:
        index.close()
