"""Pure offline replay from source-shaped public fixtures through sealed KB publication."""

import json
import shutil
from contextlib import closing
from pathlib import Path

import httpx
import pytest

from app.m5_kb.build import build, offline, open_kb
from app.m5_kb.m6_album import validate_publish
from app.m5_kb.m6_series import POKEMON, ULTRAMAN, add_reviewed_series
from app.m5_kb.match import Song, match_batch
from app.m5_kb.sources import anisongdb, cache, wikidata
from scripts.m5 import rebuild_m7_kb as cli
from tests.m5.t21 import conftest as fixtures

CROWN = "tmdb:tv:43125"
SEED = "tmdb:tv:20111"
ARTIST = "mb:artist:00000000-0000-4000-8000-000000000001"
OVERRIDES = Path(cli.__file__).with_name("curated_overrides.yaml")
INDEX = {
    "13001": {"animeENName": "Guilty Crown", "linked_ids": {"myanimelist": 10793}},
    "883": {
        "animeENName": "Mobile Suit Gundam SEED",
        "linked_ids": {"myanimelist": 93, "anidb": 252, "anilist": 93, "bangumi": 123},
    },
    "8": {"animeENName": "Extra", "linked_ids": {}},
}
NAMES = {
    1: ("EGOIST", "EGOIST"),
    2: ("supercell", "supercell"),
    3: ("T.M.Revolution", "T.M.Revolution"),
    4: ("See-Saw", "See-Saw"),
    5: ("FictionJunction YUUKA", "FictionJunction YUUKA"),
    6: ("Rie Tanaka", "田中理恵"),
    7: ("Nami Tamaki", "玉置成実"),
    8: ("Mika Nakashima", "中島美嘉"),
    9: ("Hiroyuki Sawano", "澤野弘之"),
}
TRACKS = [
    (
        13001,
        "Ending 1",
        "Departures ~Anata ni Okuru Ai no Uta~",
        1,
        "Departures ～あなたにおくるアイの歌～",
    ),
    (13001, "Opening 2", "My Dearest", 2, "My Dearest"),
    (13001, "Opening 3", "The Everlasting Guilty Crown", 1, "The Everlasting Guilty Crown"),
    (13001, "Ending 2", "Kokuhaku", 2, "告白"),
    (13001, "Opening 1", "Euterpe", 1, "Euterpe"),
    (883, "Opening 1", "INVOKE", 3, "INVOKE"),
    (883, "Ending 1", "Anna ni Issho Datta no ni", 4, "あんなに一緒だったのに"),
    (883, "Insert Song", "Akatsuki no Kuruma", 5, "暁の車"),
    (883, "Insert Song", "Mizu no Akashi", 6, "水の証"),
    (883, "Opening 3", "Believe", 7, "Believe"),
    (883, "Ending 3", "FIND THE WAY", 8, "FIND THE WAY"),
]


def artist(number):
    return {"id": number, "names": [NAMES[number][0]]}


def songs():
    return [
        dict(
            annId=ann,
            annSongId=i,
            songName=title,
            songType=kind,
            artists=[artist(pid)],
            composers=[artist(9)] if title == "Euterpe" else [],
            arrangers=[artist(9)] if title == "Euterpe" else [],
            songLength=89.5,
            animeType="TV",
            animeVintage="Fall 2011" if ann == 13001 else "Fall 2002",
        )
        for i, (ann, kind, title, pid, _) in enumerate(
            TRACKS
            + [
                (8, "Opening 1", "Other", 1, ""),
                (13001, "Insert Song", "Euterpe ~Silence~", 1, ""),
            ],
            1,
        )
    ]


def binding(qid, lang, name, **values):
    return dict(
        item={"value": f"http://www.wikidata.org/entity/Q{qid}"},
        name={"value": name, "xml:lang": lang},
        **{key: {"value": value} for key, value in values.items()},
    )


def api(request):
    if request.url.path.endswith("annid_linked_ids"):
        assert request.method == "GET"
        return httpx.Response(200, json=INDEX)
    if request.url.path.endswith("ann_ids_request"):
        assert request.method == "POST"
        assert json.loads(request.content) == {"ann_ids": [8, 883, 13001]}
        return httpx.Response(200, json=songs())
    assert request.url.host == "query.wikidata.org"
    query = request.url.params["query"]
    assert "VALUES" in query and "skos:altLabel" in query
    if "?prop" in query:
        assert all(prop in query for prop in (*wikidata.PROPERTIES.values(), "P4983", "P4947"))
        rows = [
            binding(494610, "ja", "ギルティクラウン", prop="P1985", external="13001", tv="43125")
        ]
        rows.extend(
            binding(696206, lang, name, prop="P4086", external="93", tv="20111")
            for lang, name in [
                ("ja", "機動戦士ガンダムSEED"),
                ("zh-tw", "機動戰士高達SEED"),
                ("en", "Mobile Suit Gundam SEED"),
            ]
        )
    else:
        assert "P106" in query and "P31" in query
        rows = [binding(i, "ja", ja, lookup=en) for i, (en, ja) in NAMES.items() if en != ja]
    return httpx.Response(200, json={"results": {"bindings": rows}})


def old_snapshot(tmp_path):
    base = tmp_path / "base"
    fixtures.cache(
        base,
        [
            dict(kind="work", id=POKEMON, name="宝可梦", media="anime"),
            dict(kind="work", id=ULTRAMAN, name="奥特曼", media="tv"),
            dict(kind="work", id=CROWN, name="罪恶王冠", media="tv", year=2011),
            dict(kind="person", id=ARTIST, name="supercell"),
            dict(kind="recording", id=fixtures.RID, name="My Dearest"),
            dict(kind="performer", rid=fixtures.RID, pid=ARTIST),
            dict(kind="person", id="vgmdb:artist:7", name="Tamaki Nami"),
            dict(kind="recording", id="vgmdb:track:7", name="Believe"),
            dict(kind="performer", rid="vgmdb:track:7", pid="vgmdb:artist:7"),
        ],
    )
    stage = tmp_path / "previous"
    shutil.copytree(base, stage)
    seed = dict(
        source="tmdb",
        route="dump",
        id="43125",
        revision="m6-r4",
        locale="und",
        page=1,
        pages=1,
        fields=["work", "alias"],
        license="approved",
    )
    fact = dict(kind="alias", id=CROWN, name="罪惡王冠", verified=True, locale="zh")
    cli.append_pages(stage, [(seed, {"facts": [fact]})])
    add_reviewed_series(stage)
    build(stage, tmp_path / "old", OVERRIDES, strict=True)
    return next((tmp_path / "old").glob("*/work_kb.db"))


def inputs(tmp_path):
    source, parts = tmp_path / "source", tmp_path / "parts"
    with httpx.Client(transport=httpx.MockTransport(api)) as client:
        result = anisongdb.load(cache.PublicRequests(source, client, sleep=lambda _: None))
        assert len(result.anime) == 3
    parts.mkdir()
    (parts / "1.json").write_bytes(
        cache.canonical(
            {
                "rows": [
                    {
                        "key": {"kind": "song"},
                        "name": "水の証",
                        "duration_ms": 260000,
                        "edges": [{"to": {"kind": "artist", "id": "a"}, "role": "primary"}],
                    },
                    {"title": "Other", "artist": "Someone else"},
                ]
            }
        )
    )
    (parts / "2.json").write_bytes(
        cache.canonical([{"key": {"kind": "artist", "id": "a"}, "name": "田中理恵"}])
    )
    return source, tmp_path / "base", old_snapshot(tmp_path), parts, tmp_path / "output", OVERRIDES


def test_offline_rebuild_and_match_all(tmp_path, capsys):
    source, base, old, parts, output, overrides = inputs(tmp_path)
    manifest = (base / "manifest.json").read_bytes()
    with offline():
        cli.main(
            [
                "build-kb",
                "--cache",
                str(source),
                "--base-cache",
                str(base),
                "--old-db",
                str(old),
                "--parts",
                str(parts),
                "--output",
                str(output),
                "--overrides",
                str(overrides),
            ]
        )
    report = json.loads(capsys.readouterr().out)
    assert report["missing"] == report["ambiguous"] == 0
    assert report["alternate_cuts_skipped"] == 1
    assert report["reused_recordings"] == 2 and report["new_recordings"] == 9
    assert report["included_anime"] == 2 and report["new_works"] == 1
    assert (base / "manifest.json").read_bytes() == manifest
    with closing(open_kb(output)) as db:
        assert validate_publish(db)[1].total == 0
        assert db.execute("SELECT count(*) FROM proof WHERE revision='m6-r4'").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM recording").fetchone()[0] == 11
        assert not db.execute("SELECT 1 FROM recording WHERE duration_ms IS NOT NULL").fetchone()
        names = {r[0] for r in db.execute("SELECT raw FROM alias WHERE entity_id=?", (SEED,))}
        assert {"机动战士高达SEED", "機動戦士ガンダムSEED", "Mobile Suit Gundam SEED"} <= names
        assert (
            db.execute("SELECT title FROM work WHERE wid=?", (CROWN,)).fetchone()[0] == "罪恶王冠"
        )
        results = match_batch(
            db, [Song(local, NAMES[pid][1], duration_ms=260000) for _, _, _, pid, local in TRACKS]
        )
        for (ann, kind, _, _, local), hit in zip(TRACKS, results, strict=True):
            wid = CROWN if ann == 13001 else SEED
            assert hit.rid and hit.works == ((wid, anisongdb.relation(kind), 850, "kb"),), (
                local,
                hit,
            )
        assert results[1].rid == fixtures.RID
        assert results[9].rid == "vgmdb:track:7"
        assert {c[1] for c in results[4].credits} == {"composer", "arranger"}
        assert db.execute("SELECT 1 FROM alias WHERE raw='澤野弘之'").fetchone()
    assert (
        report["kb_version"]
        == cli.build_kb(source, base, old, parts, output, overrides)["kb_version"]
    )


def test_missing_proof_blocks_publication(tmp_path):
    args = inputs(tmp_path)
    base, output = args[1], args[4]
    output.mkdir()
    (output / "CURRENT").write_bytes(b"unchanged")
    manifest = cache.decode((base / "manifest.json").read_bytes())
    key = cache.seed_key(manifest["seeds"][0])
    page = cache.read_page(base, manifest["objects"][key])
    page["facts"][0]["name"] = "changed"
    manifest["objects"][key] = cache.store_page(base, cache.canonical(page))
    (base / "manifest.json").write_bytes(cache.canonical(manifest))
    with pytest.raises(ValueError, match="missing proofs"):
        cli.build_kb(*args)
    assert (output / "CURRENT").read_bytes() == b"unchanged"


def test_retry_resume_and_integrity(tmp_path):
    sleeps, calls = [], []

    def transport(request):
        calls.append(request.url)
        if len(calls) == 1:
            return httpx.Response(429, headers={"Retry-After": "7"})
        if len(calls) == 2:
            raise httpx.ReadTimeout("slow")
        return api(request)

    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        pages = cache.PublicRequests(tmp_path, client, sleep=sleeps.append)
        first = anisongdb.load(pages)
        assert first == anisongdb.load(pages)
    assert len(calls) == 6 and 7 in sleeps
    page = next(tmp_path.glob("*.json"))
    data = cache.decode(page.read_bytes())
    data["data"] = {}
    page.write_bytes(cache.canonical(data))
    with pytest.raises(ValueError):
        anisongdb.load(cache.PublicRequests(tmp_path))
    page.unlink()
    with pytest.raises(FileNotFoundError):
        anisongdb.load(cache.PublicRequests(tmp_path))


def test_ann_batch_bound_and_partial_response(tmp_path):
    sizes = []

    def respond(request):
        if request.method == "GET":
            return httpx.Response(200, json={str(i): {"linked_ids": {}} for i in range(1, 502)})
        batch = json.loads(request.content)["ann_ids"]
        sizes.append(len(batch))
        return httpx.Response(
            200, json=[dict(annId=i, annSongId=i, songName="A", songType="Ending 1") for i in batch]
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        pages = cache.PublicRequests(tmp_path, client, sleep=lambda _: None)
        index = pages.get_json(anisongdb.API + "annid_linked_ids", anisongdb._index)
        assert len(index) == 501
        with pytest.raises(ValueError):
            anisongdb._batch(songs(), {8, 883, 13001, 13002})

        # Check the split without relying on a live SPARQL endpoint.
        def route(request):
            if request.url.host == "query.wikidata.org":
                return httpx.Response(200, json={"results": {"bindings": []}})
            return respond(request)

        with httpx.Client(transport=httpx.MockTransport(route)) as routed:
            catalog = anisongdb.load(cache.PublicRequests(tmp_path, routed, sleep=lambda _: None))
            assert len(catalog.anime) == 501 and sizes == [500, 1]


def test_unique_work_and_recording_fallbacks(tmp_path):
    old = old_snapshot(tmp_path)
    with closing(cli.immutable(old)) as db:
        works = anisongdb.WorkIndex(db)
        anime = anisongdb.Anime(["罪惡王冠"], 2012, "tv")
        assert works.resolve(1, anime, None) == CROWN
        anime.year = 2013
        assert works.resolve(1, anime, None) == "anisongdb:anime:1"
        anime.year = 2011
        anime.media = "movie"
        assert works.resolve(1, anime, None) == "anisongdb:anime:1"
        movie = wikidata.Bridge(3, {"tmdb:movie:42"})
        assert works.resolve(1, anime, movie) == "tmdb:movie:42"
        movie.ids.add("tmdb:movie:43")
        assert works.resolve(1, anime, movie) == "anisongdb:anime:1"
        anime.media = "tv"
        bridge = wikidata.Bridge(3, {CROWN, ULTRAMAN})
        assert works.resolve(1, anime, bridge) is None


def test_ambiguous_recordings_do_not_create_third_candidate(tmp_path):
    rows = [
        {"kind": "person", "id": ARTIST, "name": "田中理恵"},
        {"kind": "recording", "id": fixtures.RID, "name": "水の証"},
        {"kind": "performer", "rid": fixtures.RID, "pid": ARTIST},
    ]
    track = anisongdb.Track(1, "Mizu no Akashi", "insert", {"performer": [6]})
    for n in (1, 2):
        fixtures.cache(tmp_path, rows)
        build(tmp_path, tmp_path)
        with closing(open_kb(tmp_path)) as db:
            recordings = anisongdb.Recordings(db)
            assert recordings.resolve(track, {ARTIST}) == (fixtures.RID if n == 1 else None)
            assert not recordings.added
        rows.extend([rows[1] | {"id": "vgmdb:track:2"}, rows[2] | {"rid": "vgmdb:track:2"}])


def sparql_form(request):
    from urllib.parse import parse_qs

    assert request.method == "POST" and str(request.url) == wikidata.URL
    assert request.headers["Content-Type"] == "application/x-www-form-urlencoded"
    assert request.headers["Accept"] == "application/sparql-results+json"
    assert request.headers["User-Agent"]
    form = parse_qs(request.content.decode(), strict_parsing=True)
    assert set(form) == {"query"}
    (query,) = form["query"]
    assert len(query.encode()) <= 16 * 1024
    return query


@pytest.fixture(autouse=True)
def adapt_fixture_api(monkeypatch):
    original = api

    def respond(request):
        if request.url.host == "query.wikidata.org":
            query = sparql_form(request)
            request = httpx.Request(request.method, request.url, params={"query": query})
        return original(request)

    monkeypatch.setitem(globals(), "api", respond)


def test_conflicting_work_id_overrides_same_year_title(tmp_path):
    with closing(cli.immutable(old_snapshot(tmp_path))) as db:
        works = anisongdb.WorkIndex(db)
        anime = anisongdb.Anime(["罪恶王冠"], 2011, "tv")
        assert works.resolve(1, anime, None) == CROWN
        bridge = wikidata.Bridge(3, {"tmdb:tv:99999"})
        assert works.resolve(1, anime, bridge) == "tmdb:tv:99999"


def test_new_recording_across_scripts(tmp_path):
    tracks = [
        anisongdb.Track(41, "告白", "ed", {"performer": [2]}),
        anisongdb.Track(42, "Kokuhaku", "insert", {"performer": [3]}),
    ]
    anime = {
        1: anisongdb.Anime(["罪恶王冠"], 2011, "tv", tracks[:1]),
        2: anisongdb.Anime(["奥特曼"], 1966, "tv", tracks[1:]),
    }
    works = {2: wikidata.Bridge(2, {ULTRAMAN})}
    catalog = anisongdb.Catalog(anime, {2: ["supercell"], 3: ["Supercell"]}, works, {})
    with closing(cli.immutable(old_snapshot(tmp_path))) as db:
        importer = anisongdb.Importer(db, catalog)
        assert importer.ingest({})["new_recordings"] == 1
        cli.append_pages(tmp_path / "base", importer.pages())
    build(tmp_path / "base", tmp_path / "new")
    with closing(open_kb(tmp_path / "new")) as db:
        rows = db.execute("SELECT rid FROM recording WHERE rid LIKE 'anisongdb:%'")
        (rid,) = [row[0] for row in rows]
        names = {row[0] for row in db.execute("SELECT raw FROM alias WHERE entity_id=?", (rid,))}
        assert {"告白", "Kokuhaku"} <= names
        hits = match_batch(db, [Song(track.name, "supercell") for track in tracks])
        assert len(hits) == 2
        for hit in hits:
            assert hit.rid == rid and hit.confidence >= 850
            assert {edge[:2] for edge in hit.works} == {(CROWN, "ed"), (ULTRAMAN, "insert")}


def test_long_musician_form_batches(tmp_path):
    people = {number: [f"A{number:03d}" + "歌" * 250] for number in range(45)}
    batches = []

    def respond(request):
        query = sparql_form(request)
        assert request.headers["User-Agent"] == "KB-Test/1.0"
        batch = [
            pid for pid, (name,) in people.items()
            if json.dumps(name, ensure_ascii=False) + "@en" in query
        ]
        assert 0 < len(batch) <= 40
        batches.append(batch)
        rows = [binding(pid + 1, "ja", "歌手", lookup=people[pid][0]) for pid in batch]
        return httpx.Response(200, json={"results": {"bindings": rows}})

    with httpx.Client(
        transport=httpx.MockTransport(respond), headers={"User-Agent": "KB-Test/1.0"}
    ) as client:
        pages = cache.PublicRequests(tmp_path, client, sleep=lambda _: None)
        result = wikidata.musicians(pages, people)
    assert len(batches) >= 3 and sum(batches, []) == list(people)
    assert result.keys() == people.keys()
    assert wikidata.musicians(cache.PublicRequests(tmp_path), people) == result


def test_bangumi_match_rejects_conflicting_tmdb_id(tmp_path):
    import sqlite3

    bangumi = "bangumi:subject:123"
    with closing(cli.immutable(old_snapshot(tmp_path))) as source, closing(
        sqlite3.connect(":memory:")
    ) as db:
        source.backup(db)
        db.execute("INSERT INTO identity(public_id, id) VALUES (?, ?)", (bangumi, CROWN))
        works = anisongdb.WorkIndex(db)
    anime = anisongdb.Anime(["罪恶王冠"], 2011, "tv")
    assert works.resolve(1, anime, wikidata.Bridge(3, {bangumi, CROWN})) == CROWN
    assert works.resolve(1, anime, wikidata.Bridge(3, {bangumi, "tmdb:tv:99999"})) is None
