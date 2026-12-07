"""Regression checks through authenticated public search endpoints."""

import json
from urllib.parse import parse_qs
from xml.etree import ElementTree as ET

import pytest

from app.indexer import SearchIndexer
from app.query_aliases import QueryAliases
from app.search_ranking import WorkTarget, rank_songs
from tests.index_helpers import seed_index
from tests.test_proxy import client_for, reply, subsonic


@pytest.fixture
def ranking_index(tmp_path):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    seed_index(index, [
        ("We Are the World", "USA for Africa", "Single"),
        ("閃光", "[Alexandros]", "Single"),
        ("DAYBREAK'S BELL", "L'Arc～en～Ciel", "Single"),
        ("RE:I AM", "Aimer", "Single"),
        ("INVOKE", "T.M.Revolution", "Single"),
        ("Gundam Theme", "Composer", "Gundam"),
        ("ガンダム Theme", "Composer", "ガンダム"),
    ], aliases={})
    yield index
    index.close()


@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_oversampling_finds_exact_title_before_paging(ranking_index, method, fmt):
    calls = []
    noises = [{"id": str(i), "title": title} for i, title in enumerate(
        ["...What Are We?", "Shine We Are!", "We Are One", "Gladiator"] * 8)]
    original = {"id": "original", "title": "We Are the World"}
    live = {"id": "live", "title": "We Are the World (Live)"}

    async def handler(request):
        params = dict(request.url.params)
        if method == "POST":
            params.update({key: value[-1] for key, value in
                           parse_qs((await request.aread()).decode()).items()})
        assert params["u"] == "caller"
        calls.append(params)
        songs = [] if params["query"] == "四海一家" else (
            noises + [live, original])[:int(params.get("songCount", 20))]
        if fmt == "json":
            return reply(subsonic(songs))
        root = ET.Element("subsonic-response", status="ok")
        result = ET.SubElement(root, "searchResult3")
        for song in songs:
            ET.SubElement(result, "song", song)
        return reply(ET.tostring(root))

    params = {"query": "四海一家", "u": "caller", "songCount": "1", "f": fmt}
    async with client_for(handler, indexer=ranking_index) as client:
        response = await client.request(method, "/rest/search3.view",
                                        **({"params": params} if method == "GET" else {"data": params}))
    if fmt == "json":
        songs = response.json()["subsonic-response"]["searchResult3"]["song"]
    else:
        songs = [item.attrib for item in ET.fromstring(response.content).find("searchResult3")]
    assert songs == [original]
    assert any(p["query"] == "We Are the World" and p["songCount"] == "50" for p in calls)
    assert len(calls) <= 8


@pytest.mark.parametrize("native", [False, True])
async def test_directed_title_and_artist_filter(ranking_index, native):
    songs = [
        {"id": "valid", "title": "閃光", "artist": "[Alexandros]"},
        {"id": "album1", "title": "下山", "artist": "Other", "album": "闪光的乐队"},
        {"id": "album2", "title": "漠河舞厅", "artist": "Other", "album": "闪光的乐队"},
        {"id": "wrong1", "title": "因爱闪光", "artist": "徐佳莹"},
        {"id": "wrong2", "title": "披风", "artist": "时代少年团"},
        {"id": "wrong3", "title": "淫蕩の閃光", "artist": "渡邊崇"},
        {"id": "missing", "title": "閃光"},
    ]

    def handler(request):
        term = request.url.params.get("title" if native else "query")
        result = [] if term == "闪光的哈萨维" else songs
        return reply(result if native else subsonic(result))

    async with client_for(handler, indexer=ranking_index) as client:
        response = await client.get("/api/song" if native else "/rest/search3",
                                    params={"title" if native else "query": "闪光的哈萨维"})
    result = response.json() if native else response.json()["subsonic-response"]["searchResult3"]["song"]
    assert [song["id"] for song in result] == ["valid"]


@pytest.mark.parametrize(("query", "title"), [
    ("高达", "DAYBREAK'S BELL"), ("高達00", "DAYBREAK'S BELL"),
    ("高达独角兽", "RE:I AM"), ("高达UC", "RE:I AM"), ("高达SEED", "INVOKE"),
])
async def test_gundam_queries_rank_themes_above_literal_noise(ranking_index, query, title):
    terms = ranking_index.resolve_query(query)
    assert title in terms
    assert len(terms) <= 8
    noise = [{"id": str(i), "title": "世界高達骨牌拳 " + str(i)} for i in range(20)]
    artists = {"DAYBREAK'S BELL": "L'Arc～en～Ciel", "RE:I AM": "Aimer", "INVOKE": "T.M.Revolution"}
    calls = []

    def handler(request):
        term = request.url.params["query"]
        calls.append(term)
        rows = noise if term == query else [{"id": term, "title": term,
                                             "artist": artists.get(term, "Composer")}]
        return reply(subsonic(rows))

    async with client_for(handler, indexer=ranking_index) as client:
        response = await client.get("/rest/search3", params={"query": query, "songCount": 3})
    songs = response.json()["subsonic-response"]["searchResult3"]["song"]
    assert title in [song["title"] for song in songs]
    assert songs[0]["title"] in artists
    assert len(calls) <= 8


def test_mixed_rules_reload_artist_constraints_atomically(tmp_path):
    path = tmp_path / "aliases.json"

    def save(artist):
        replacement = path.with_suffix(".new")
        replacement.write_text(json.dumps({"song_queries": {"作品": ["Theme", {
            "title": "閃光", "artist": artist}]}}))
        replacement.replace(path)

    save("Alexandros")
    aliases = QueryAliases(builtin_path=path)
    old = aliases.expand_by_kind("作品")["songs"]
    assert old == ["Theme", "閃光"]
    assert old[1].matches({"title": "闪光", "artist": "［ALEXANDROS］"})
    save("Other")
    new = aliases.expand_by_kind("作品")["songs"]
    assert new[1].matches({"title": "閃光", "artist": "Other"})
    assert not new[1].matches({"title": "閃光", "artist": "Alexandros"})
    assert old[1].artist == "Alexandros"
    path.write_text('{"song_queries":{"作品":[{"title":"閃光","artist":null}]}}')
    assert aliases.expand_by_kind("作品")["songs"][1].artist == "Other"


@pytest.mark.parametrize("version", ["Live", "Remix", "Piano", "Off Vocal", "Backing Tracks", "Instrumental"])
def test_vocal_original_precedes_versions(version):
    items = [{"title": f"We Are the World ({version})"}, {"title": "We Are the World"}]
    assert rank_songs(items, "四海一家", ["We Are the World"])[0] == items[1]


def test_artist_punctuation_and_title_boundaries():
    target = WorkTarget("Time", "Hans Zimmer")
    assert target.matches({"title": "TIME (Live)", "artist": "[Hans Zimmer]"})
    assert not target.matches({"title": "Sometimes", "artist": "Hans Zimmer"})
    assert not target.matches({"title": "Other", "artist": "Hans Zimmer", "album": "Time"})


@pytest.mark.parametrize(("count", "offset", "limit", "expected"), [
    (1, 0, 5000, 50), (60, 0, 5000, 100), (20, 120, 5000, 140),
    (1, 0, 12, 12), (0, 0, 5000, 0),
])
def test_sampling_respects_window_and_safety_limits(count, offset, limit, expected):
    from app.proxy import detect_search
    spec = detect_search("/rest/search3", "GET", [
        ("query", "作品"), ("songCount", str(count)), ("songOffset", str(offset)),
        ("artistCount", "0"), ("albumCount", "0"),
    ], None)
    params, _ = spec.params("Theme", limit, oversample=True)
    values = dict(params)
    assert int(values["songCount"]) == expected
    assert values["songOffset"] == "0"
    assert values["artistCount"] == values["albumCount"] == "0"


def test_xml_directed_filter_and_native_explicit_sort():
    from app.proxy import detect_search, filter_work_payload, merge_payloads
    root = ET.fromstring('<subsonic-response status="ok"><searchResult3>'
                         '<song id="bad" title="下山" artist="Other" album="闪光的乐队"/>'
                         '<song id="good" title="閃光" artist="[Alexandros]"/>'
                         '</searchResult3></subsonic-response>')
    _, filtered = filter_work_payload(("xml", root), [WorkTarget("閃光", "Alexandros")])
    assert [song.get("id") for song in filtered.find("searchResult3")] == ["good"]
    assert len(root.find("searchResult3")) == 2
    spec = detect_search("/api/song", "GET", [("title", "四海一家"), ("_sort", "title")], None)
    payload, total = merge_payloads([("native", [
        {"id": "1", "title": "We Are the World"}, {"id": "2", "title": "A Song"},
    ])], spec, 100, titles=["We Are the World"])
    assert [song["id"] for song in json.loads(payload)] == ["2", "1"]
    assert total == 2


def test_wrong_artist_does_not_consume_directed_query_slot(tmp_path):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    try:
        seed_index(index, [("閃光", "Other", "Noise")], aliases={})
        assert index.resolve_query("闪光的哈萨维") == ["闪光的哈萨维"]
    finally:
        index.close()


def test_native_cross_language_album_is_resolved_to_song_title(tmp_path):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    try:
        seed_index(index, [("Related Theme", "Composer", "Gundam Soundtrack")], aliases={})
        terms = index.resolve_query("高达", kind="songs")
        assert "Related Theme" in terms
        assert "Gundam" in terms.entities
    finally:
        index.close()


def test_string_work_target_also_requires_title():
    from app.proxy import filter_work_payload
    _, result = filter_work_payload(("json", subsonic([
        {"id": "good", "title": "secret base ～君がくれたもの～"},
        {"id": "bad", "title": "Other", "album": "secret base"},
    ])), [WorkTarget("secret base")])
    assert [song["id"] for song in result["subsonic-response"]["searchResult3"]["song"]] == ["good"]
