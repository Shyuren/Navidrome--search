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


@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_work_album_expansion_keeps_ost_after_themes_and_filters_noise(tmp_path, fmt):
    rules = tmp_path / "rules.json"
    rules.write_text(json.dumps({
        "albums": {"作品": ["Official Saga"]},
        "song_queries": {"作品": [
            {"title": "Justiφ's", "artist": "RIDER CHIPS feat. m.c.A・T"},
            {"title": "bL∞dy f8", "artist": "SawanoHiroyuki[nZk]:Aimer"},
            {"title": "Into the Sky", "artist": "Hiroyuki Sawano"},
            {"title": "閃光", "artist": "Alexandros"},
            {"title": "PRIDE", "artist": "Performer"},
        ]},
    }), encoding="utf-8")
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db", custom_aliases_path=rules)
    album = "Official Saga Original Soundtrack"
    soundtrack = [f"Orchestral suite {i:02}" for i in range(50)]
    music = [
        ("ＪｕｓｔｉΦ’s", "RIDER CHIPS", "Single"),
        ("bL∞dy～f8", "澤野弘之 / Aimer (エメ)", "Single"),
        ("Into the Sky", "澤野弘之", "Single"),
        ("閃光", "[Alexandros]", "Single"),
        ("因爱闪光", "Other", "闪光的乐队"),
        ("閃光", "Other", "闪光的乐队"),
        ("PRIDE", "Other", "Covers"),
        ("bL dy f8", "Other", "Covers"),
        ("Official Saga Medley", "Composer", "Best Of"),
        *[(name, "Composer", album) for name in soundtrack],
    ]
    seed_index(index, music, aliases={})
    records = [{"id": str(i), "title": t, "artist": a, "album": b} for i, (t, a, b) in enumerate(music)]
    details = []

    def handler(request):
        assert request.url.params["u"] == "caller"
        assert request.url.params["t"] == "test-token"
        kind = request.url.path.split("/")[-1].split(".")[0]
        id_ = request.url.params.get("id")
        if kind == "getAlbum":
            assert id_ == album
            details.append(kind)
            # The last ID came from outside the intersection.
            found = [*records[9:], {"id": "new", "title": "Unindexed", "artist": "Composer", "album": album}]
        elif kind == "getSong":
            details.append(kind)
            found = [records[int(id_)]]
        else:
            found = records[4:8]
        if fmt == "json":
            if kind == "getAlbum":
                result = {"album": {"id": id_, "song": found}}
            elif kind == "getSong":
                result = {"song": found[0]}
            else:
                return reply(subsonic(found))
            return reply({"subsonic-response": {"status": "ok", **result}})
        root = ET.Element("subsonic-response", status="ok")
        parent = (ET.SubElement(root, "album", id=id_) if kind == "getAlbum"
                  else root if kind == "getSong" else ET.SubElement(root, "searchResult3"))
        for song in found:
            ET.SubElement(parent, "song", song)
        return reply(ET.tostring(root))

    params = {"query": "Official Saga", "f": fmt, "u": "caller", "t": "test-token", "songCount": 80}
    try:
        async with client_for(handler, indexer=index) as client:
            response = await client.get("/rest/search3.view", params=params)
            first_page = await client.get("/rest/search3.view", params={**params, "songCount": 2})
            second_page = await client.get(
                "/rest/search3.view", params={**params, "songCount": 2, "songOffset": 2})
        def result(response):
            if fmt == "json":
                return response.json()["subsonic-response"]["searchResult3"]["song"]
            return [node.attrib for node in ET.fromstring(response.content).find("searchResult3")]
        songs = result(response)
        assert [song["title"] for song in songs[:4]] == [song["title"] for song in records[:4]]
        assert {song["title"] for song in songs[4:]} == {*soundtrack, "Official Saga Medley"}
        assert result(first_page) == songs[:2]
        assert result(second_page) == songs[2:4]
        assert details.count("getAlbum") == 3
        assert details.count("getSong") == 15
    finally:
        index.close()
