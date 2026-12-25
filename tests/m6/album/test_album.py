"""Offline synthetic fixtures only. Compare exact association sets, not result counts."""

import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from hashlib import sha256

import pytest

from app.m5_kb import m6_album as album
from app.m5_kb.bindings import Bindings
from app.m5_kb.build import build, open_kb
from app.m5_kb.match import Song
from app.m5_kb.sources.cache import canonical, digest, inventory, store_page
from tests.m6.fixtures.golden_v1 import (
    ALBUM_VETO_REASONS_GOLDEN,
    GOLDEN_FACTSET as FACT,
    GOLDEN_SEED as SEED,
    L1_NEGATIVE_ALBUMS_GOLDEN,
)

NAMES = {
    1: ("假面骑士", "仮面ライダー", "Kamen Rider"),
    2: ("假面骑士时王", "仮面ライダージオウ", "Kamen Rider Zi-O"),
    3: ("假面骑士合成支线",),
    4: ("奥特曼", "ウルトラマン", "Ultraman"),
}
RID = "mb:recording:00000000-0000-4000-8000-000000000001"
PID = "vgmdb:artist:1"


def wid(i):
    return f"bangumi:subject:{i}"


def facts(i):
    return replace(
        FACT, canonical_name=NAMES[i][0], verified_names=NAMES[i], public_ids={"bangumi": str(i)}
    )


def snapshot(path, *, edge=True, credit=True, action=None, extras=()):
    rows = []
    for i, names in NAMES.items():
        work = {"kind": "work", "id": wid(i), "name": names[0], "media": "tv"}
        if i in (2, 3):
            work["parent"] = wid(1)
        rows.append(work)
        for name, locale in zip(names[1:], ("ja", "en")):
            rows.append(
                {"kind": "alias", "id": wid(i), "name": name, "locale": locale, "verified": True}
            )
    rows.extend(
        [
            {"kind": "person", "id": PID, "name": "合成作者"},
            {"kind": "recording", "id": RID, "name": "Star"},
        ]
    )
    if credit:
        rows.append({"kind": "credit", "rid": RID, "pid": PID, "role": "composer"})
    if edge:
        rows.append({"kind": "edge", "rid": RID, "wid": wid(2), "relation": "ost"})
    rows.extend(extras)
    seeds = [
        dict(
            source="bangumi",
            route="dump",
            id="1",
            revision="1",
            locale="zh",
            page=1,
            pages=1,
            license="synthetic",
            fields=sorted({r["kind"] for r in rows}),
        )
    ]
    keys = inventory(seeds)
    objects = {k: store_page(path, canonical({"facts": rows}), fetched=0) for k in keys}
    (path / "manifest.json").write_bytes(
        canonical(dict(seeds=seeds, inventory=digest(sorted(keys)), objects=objects))
    )
    rules = []
    if action:
        rules.append(
            dict(
                selector=RID,
                target=wid(2),
                version="studio",
                action=action,
                relation="ost",
                reason="review",
                citation="vgmdb:album:2",
            )
        )
    curated = path / "rules.yaml"
    curated.write_bytes(canonical({"rules": rules}))
    build(path, path, curated, strict=True)


def decide(fact=FACT, seed=SEED, **kwargs):
    return album.resolve_album(fact, seed, [Song("Track")], **kwargs)


def test_scores():
    assert decide().score == 900 and decide().wid
    full = replace(FACT, evidence=FACT.evidence + ("reviewed-catalog:1",))
    assert decide(full).score == 1000
    assert not decide(replace(full, evidence=("reviewed-catalog:1",))).wid
    assert not decide(replace(full, canonical_name="Other", verified_names=())).wid
    assert not decide(full, replace(SEED, public_title="奥特曼")).wid
    assert not decide(full, alternatives=[FACT]).wid
    assert not decide(work_year=1997).wid
    assert decide(seed=replace(SEED, public_title="Ultraman Original Soundtrack")).wid


@pytest.mark.parametrize("reason", ALBUM_VETO_REASONS_GOLDEN)
def test_veto(reason):
    assert not decide(replace(FACT, evidence=FACT.evidence + (reason,))).wid
    assert not decide(seed=replace(SEED, flags={reason})).wid


@pytest.mark.parametrize(
    "raw",
    [x["raw"] for x in L1_NEGATIVE_ALBUMS_GOLDEN]
    + ["奥特曼 CD-BOX", "奥特曼 TVアニメ", "奥特曼 卷盘包装", "奥特曼 合辑 OST", "奥特曼 翻唱 OST"],
)
def test_negatives(raw):
    assert not decide(seed=replace(SEED, public_title=raw)).wid


def test_cache_isolation(tmp_path):
    path = tmp_path / "cache"
    with album.AlbumDecisionCache(path) as cache:
        expected = decide(cache=cache)
        assert expected.wid
    with album.AlbumDecisionCache(path) as cache:
        assert cache.get(SEED) == expected
        for field, value in dict(
            instance="other", library=2, album_id="other", member_digest="b" * 64
        ).items():
            assert cache.get(replace(SEED, **{field: value})) is None
        for field in ("fact_version", "policy_version"):
            assert cache.get(SEED, **{field: "other"}) is None
        assert not decide(cache=cache, seed=replace(SEED, public_title="奥特曼 CD-BOX")).wid
        for member in (
            album.AlbumMember(Song(), library=2),
            Song(authorized=False),
            Song(deleted=True),
        ):
            assert not album.resolve_album(FACT, SEED, [member], cache=cache).wid
        assert cache.count() == 1


def test_graph():
    graph = [("root", None)] + [(str(i), "root") for i in range(23)]
    assert album.require_series_graph(graph + graph).max_closure == 24
    for bad in (
        graph + [("extra", "root")],
        [("a", "b"), ("b", "a")],
        [("a", "a")],
        [("a", "b")],
        graph + [("0", "1")],
    ):
        with pytest.raises(album.SeriesError):
            album.require_series_graph(bad)


@pytest.mark.parametrize("kind", ["work", "person"])
@pytest.mark.parametrize("form", album.ALIAS_FORMS)
def test_ambiguity(kind, form):
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE work(wid,parent_wid)")
        db.execute("CREATE TABLE alias(kind,entity_id,locale,raw,norm,form,ambiguous)")
        for uid, key, variant in [("a", "abc", "norm"), ("b", "a bc", form)]:
            db.execute(
                "INSERT INTO alias VALUES(?,?,?,?,?,?,0)", (kind, uid, "zh", key, key, variant)
            )
        with pytest.raises(album.SeriesError, match="ambiguous"):
            album.validate_publish(db)


def member_doc(song, sid="track", seed=SEED):
    return album.make_member_doc(seed.instance, seed.library, sid, song, album_id=seed.album_id)


@pytest.mark.parametrize(
    "edge,credit,action",
    [
        (True, True, None),
        (True, True, "pin"),
        (True, True, "deny"),
        (True, False, "deny"),
        (False, True, None),
    ],
)
def test_e1(tmp_path, edge, credit, action):
    snapshot(tmp_path, edge=edge, credit=credit, action=action)
    song = Song("Star", recording_id=RID)
    doc = member_doc(song)
    with closing(open_kb(tmp_path)) as kb, closing(Bindings(tmp_path / "private", kb)) as store:
        decision = decide(facts(4), kb=kb)
        assert decision.wid == wid(4)
        store.update(SEED.instance, [(doc, song)])
        key = store.key(SEED.instance, doc)
        before = store.lookup([key])[0]
        store.update_with_album(SEED.instance, [(doc, song, decision)])
        after = store.lookup([key])[0]
        assert before.credits == after.credits and before.slots == after.slots
        assert bool(after.credits) == credit
        if edge:
            assert after == before
            assert bool(after.works) == (action != "deny")
            if action == "pin":
                assert after.works[0]["confidence"] == 1000
        else:
            assert after.works[0]["work_id"] == wid(4)


def test_song_guards(tmp_path):
    snapshot(tmp_path)
    with closing(open_kb(tmp_path)) as kb, closing(Bindings(tmp_path / "private", kb)) as store:
        decision = decide(facts(4), kb=kb)
        for song in [
            Song("Test", version="live"),
            Song("Track Remix"),
            Song("Test", deleted=True),
            Song("Test", authorized=False),
            Song("Test", recording_id="unknown"),
        ]:
            doc = member_doc(song)
            store.update_with_album(SEED.instance, [(doc, song, decision)])
            assert not store.work_refs_for_doc(SEED.instance, doc)
        song = Song("Test")
        doc = member_doc(song)
        for invalid in (doc | {"library": "2"}, doc | {"edges": []}):
            with pytest.raises(ValueError):
                store.update_with_album(SEED.instance, [(invalid, song, decision)])
        with pytest.raises(ValueError):
            store.update_with_album(SEED.instance, [(doc, song, replace(decision, score=850))])
        assert not decide(replace(facts(4), public_ids={"bangumi": "4", "wid": wid(2)}), kb=kb).wid


def test_backfill_trilingual_exact_sets(tmp_path):
    snapshot(tmp_path)
    entries = []
    expected = {2: set(), 3: set(), 4: set()}
    docs = {}
    for group, sizes in [(2, [6] * 5), (3, [1] * 78), (4, [12, 12, 12, 11, 11])]:
        for i, size in enumerate(sizes):
            aid = f"a-{group}-{i}"
            seed = replace(
                SEED, album_id=aid, public_title=NAMES[group][0] + " OST", member_digest=""
            )
            members = []
            for j in range(size):
                sid = f"s-{group}-{i}-{j}"
                song = Song("Track")
                doc = member_doc(song, sid, seed)
                members.append(album.AlbumMember(song, sid, 1, doc))
                expected[group].add((aid, sid))
                docs[aid, sid] = doc
            entries.append(album.AlbumBackfillEntry(seed, facts(group), members))
    path = tmp_path / "bindings"
    manifest = tmp_path / "result.json"

    def start(rows):
        return album.ChunkedAlbumBackfill(
            tmp_path, path, tmp_path / "state", manifest, rows, chunk_size=5
        )

    with start(entries) as job:
        assert job.run(max_chunks=1)["cursor"] == 5
        assert not manifest.exists()
    with pytest.raises(album.AlbumBindingError, match="manifest-changed"):
        start(entries[::-1])
    with start(entries) as job:
        assert job.cursor == 5 and job.run()["processed"] == 83
        assert job.read_manifest()["bindings_digest"] == sha256(path.read_bytes()).hexdigest()
        assert job.read_manifest()["albums_bound"] == 88
    with start(entries) as job:
        assert job.run()["processed"] == 0
    with closing(open_kb(tmp_path)) as kb, closing(Bindings(path, kb, readonly=True)) as store:
        assert album.validate_publish(kb)[1].total == 0
        actual = {}
        for pair, doc in docs.items():
            key = store.key(SEED.instance, doc)
            refs = store.work_refs(*key.values())
            row = store.db.execute(
                "SELECT refs,slots,rid FROM binding WHERE instance=? AND library=? AND song=? AND projection=? AND kb_version=?",
                key.values(),
            ).fetchone()
            assert json.loads(row[0]) == {"works": list(refs)}
            assert json.loads(row[1]) == [] and row[2] is None
            assert len(refs) == 1
            actual[pair] = refs[0]["work_id"]
        assert not store.work_refs_for_doc(SEED.instance, doc | {"aliases": ["changed"]})
        expected[1] = expected[2] | expected[3]
        for group, names in NAMES.items():
            for name in names:
                closure = album.expand_work_query(kb, name)
                assert {pair for pair, target in actual.items() if target in closure} == expected[
                    group
                ]
        assert len({a for a, _ in expected[1]}) == 83
        assert (len(expected[2]), len(expected[4])) == (30, 58)


def test_cache_reuses_only_identical_evidence(tmp_path, monkeypatch):
    with album.AlbumDecisionCache(tmp_path / "cached") as cache:
        first = decide(cache=cache)
        assert first.wid

        def unexpected(*args, **kwargs):
            pytest.fail("identical evidence rescored")

        monkeypatch.setattr(album, "score_album_fact", unexpected)
        assert decide(cache=cache) == first
        assert not album.resolve_album(FACT, SEED, [Song(authorized=False)], cache=cache).wid


def test_strict_publish_is_atomic(tmp_path):
    children = [
        dict(kind="work", id=wid(i), name=f"Fixture {i}", media="tv", parent=wid(1))
        for i in range(5, 27)
    ]
    snapshot(tmp_path, extras=children[:-1])
    pointer = (tmp_path / "CURRENT").read_bytes()
    with closing(open_kb(tmp_path)) as kb:
        assert album.validate_publish(kb)[0].max_closure == 24
    for extra, reason in [
        ([dict(kind="work", id=wid(5), name=NAMES[4][0], media="tv")], "ambiguous"),
    ]:
        with pytest.raises(album.SeriesError, match=reason):
            snapshot(tmp_path, extras=extra)
        assert (tmp_path / "CURRENT").read_bytes() == pointer


def test_e1_minimum_and_bound_album_revocation(tmp_path):
    snapshot(tmp_path)
    with closing(open_kb(tmp_path)) as public, closing(sqlite3.connect(":memory:")) as kb:
        public.backup(kb)
        kb.row_factory = sqlite3.Row
        kb.execute("UPDATE work_recording SET confidence=850")
        with closing(Bindings(tmp_path / "test.db", kb)) as store:
            song = Song("Star", recording_id=RID)
            doc = member_doc(song)
            decision = decide(facts(4), kb=kb)
            store.update_with_album(SEED.instance, [(doc, song, decision)])
            (ref,) = store.work_refs_for_doc(SEED.instance, doc)
            assert (ref["work_id"], ref["confidence"]) == (wid(2), 850)
            song = Song("New")
            doc = member_doc(song)
            store.update_with_album(SEED.instance, [(doc, song, decision)])
            assert store.work_refs_for_doc(SEED.instance, doc)
            store.update_with_album(
                SEED.instance, [(doc, replace(song, authorized=False), decision)]
            )
            assert not store.work_refs_for_doc(SEED.instance, doc)
            assert store.db.execute("SELECT count(*) FROM album_work").fetchone()[0] == 0


def test_rust_binding_lookup_on_sealed_backfill(tmp_path):
    import subprocess
    from app.m4_sync import docs

    snapshot(tmp_path, edge=False)
    source = tmp_path / "source.db"
    with closing(sqlite3.connect(source)) as db:
        db.executescript("""
            CREATE TABLE library(id,name);
            INSERT INTO library VALUES(1,'L');
            CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,artist,album,
                                    updated_at,duration,album_id);
            CREATE TABLE album(id,name,library_id,artist);
            CREATE TABLE artist(id,name,library_id);
            INSERT INTO album VALUES('a','Fixture',1,'');
            INSERT INTO media_file VALUES('s','Track',1,'','Fixture','',182000,'a'),
                                        ('t','Star',1,'','Fixture','',182000,'a');
        """)
    members = []
    base = []
    seed = replace(SEED, album_id="a", member_digest="")
    for sid, title, rid in [("s", "Track", ""), ("t", "Star", RID)]:
        song = Song(title, recording_id=rid, duration_ms=182000)
        doc = member_doc(song, sid, seed)
        base.append(doc)
        members.append(album.AlbumMember(song, sid, 1, doc))
    entry = album.AlbumBackfillEntry(seed, facts(4), members)
    path = tmp_path / "bindings"
    with album.ChunkedAlbumBackfill(
        tmp_path, path, tmp_path / "state", tmp_path / "result", [entry]
    ) as job:
        job.run()
        expected = job.bindings.enrich(seed.instance, base)
        version = job.kb_version
    assert "credits" not in expected[0] and expected[1]["credits"]
    assert all(row["works"][0]["work_id"] == wid(4) for row in expected)
    result = subprocess.run(
        ["/root/.cache/m4-cargo-target/debug/importer", source, "tx", seed.instance, "32"],
        env=dict(
            WORK_KB_ENABLED="true",
            WORK_KB_SNAPSHOT_DIR=str(tmp_path),
            WORK_KB_BINDINGS=str(path),
            WORK_KB_SOURCE_INSTANCE=seed.instance,
            WORK_KB_VERSION=version,
            WORK_KB_BASE_SOCKET=str(tmp_path / "base"),
            WORK_KB_ENHANCED_SOCKET=str(tmp_path / "enhanced"),
        ),
        capture_output=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    frames = [json.loads(line) for line in result.stdout.splitlines()[:-1]]
    rows = [row for frame in frames for row in frame["rows"] if row["key"]["kind"] == "song"]
    assert rows == expected
    assert docs.encode(rows) == docs.encode(expected)


def test_python_sync_base_key_and_manifest_drift(tmp_path):
    snapshot(tmp_path)
    song = Song("Track")
    doc = member_doc(song)
    doc["edges"][0]["relation"] = SEED.album_id
    member = album.AlbumMember(song, "track", 1, doc)
    entry = album.AlbumBackfillEntry(SEED, facts(4), [member])
    path = tmp_path / "private"
    args = (tmp_path, path, tmp_path / "progress", tmp_path / "final.json", [entry])
    with album.ChunkedAlbumBackfill(*args) as job:
        assert job.run(max_chunks=0)["cursor"] == 0
    doc["aliases"].append("change")
    with pytest.raises(album.AlbumBindingError, match="manifest-changed"):
        album.ChunkedAlbumBackfill(*args)
    doc["aliases"].clear()
    with album.ChunkedAlbumBackfill(*args) as job:
        assert job.run()["complete"]
        assert job.bindings.work_refs_for_doc(SEED.instance, doc)
        assert not job.bindings.work_refs_for_doc(SEED.instance, member_doc(song))
    doc["edges"][0]["to"]["id"] = "other"
    assert not album.resolve_album(FACT, SEED, [member]).wid


@pytest.mark.parametrize(
    ("raw", "core"),
    [
        ("仮面ライダージオウ 主題歌&挿入歌 ベスト", "仮面ライダージオウ"),
        ("ウルトラマン テーマソング コレクション", "ウルトラマン"),
        ("庆余年 电视剧原声带", "庆余年"),
        ("New World Original Score", "New World"),
        ("假面骑士电王 SONG BEST", "假面骑士电王"),
        ("TVアニメ「新作」 Vocal Album", "新作"),
    ],
)
def test_open_recall(raw, core):
    from app.m5_kb.m6_discovery import discover, LocalPublicFactStore, PublicWork

    seed = replace(SEED, public_title=raw)
    local = LocalPublicFactStore(
        [PublicWork(provider="tmdb", names=(core,), media="tv", public_ids={"tmdb": "456"})]
    )
    result = discover(seed, local_facts=local, environ={})
    assert result.canonical_name == core
    decision = decide(result, seed)
    assert decision.wid and decision.score == 900


@pytest.mark.parametrize(
    "raw",
    [
        "New World BEST",
        "New World Greatest Hits",
        "New World CD-BOX",
        "New World Song Collection",
        "New World Vocal Album",
        "主題歌",
    ],
)
def test_pop_no_release(raw):
    core = album.classify_album_title(raw)[0]
    assert not decide(replace(FACT, canonical_name=core), replace(SEED, public_title=raw)).wid


def test_strict_build_disambiguates_and_groups(tmp_path):
    children = [
        dict(kind="work", id=wid(i), name=f"仮面ライダー{i}", media="tv", year=1990 + i)
        for i in range(5, 36)
    ]
    other = "vgmdb:artist:2"
    snapshot(
        tmp_path,
        extras=children
        + [
            dict(kind="person", id=other, name="合成作者"),
            dict(kind="alias", id=other, name="共同名", locale="zh", verified=True),
            dict(kind="alias", id=PID, name="共同名", locale="zh", verified=True),
        ],
    )
    with closing(open_kb(tmp_path)) as kb:
        series, aliases = album.validate_publish(kb)
        assert aliases.total == aliases.ambiguous_rows == 0
        assert series.max_closure <= 24
        assert kb.execute("SELECT count(DISTINCT name) FROM person").fetchone()[0] == 2
        assert (
            kb.execute(
                "SELECT count(*) FROM alias JOIN person ON entity_id=pid "
                "WHERE form='norm' AND raw=name AND ambiguous=0"
            ).fetchone()[0]
            == 2
        )
        assert not kb.execute("SELECT 1 FROM alias WHERE raw='共同名'").fetchone()
        parents = album.series_parents_from_db(kb)
        for child in children:
            parent = parents[child["id"]]
            assert parent and child["id"] in album.series_closure_ids(kb, parent)


def test_duplicate_primary_credits_publish_in_rust(tmp_path):
    from tests.m4.e2e import e2e_support as rust

    other = "vgmdb:artist:2"
    snapshot(
        tmp_path,
        extras=[
            dict(kind="person", id=other, name="合成作者"),
            dict(kind="credit", rid=RID, pid=other, role="composer"),
        ],
    )
    song = Song("Star", recording_id=RID)
    docs = [album.make_member_doc("local", 1, str(i), song) for i in range(6)]
    path = tmp_path / "bindings.db"
    with closing(open_kb(tmp_path)) as kb, closing(Bindings(path, kb)) as store:
        store.update("local", [(doc, song) for doc in docs])
        enriched = store.enrich("local", docs)
        assert all(len({c["name"] for c in row["credits"]}) == 2 for row in enriched)
        version = store.version
    server = rust.Sidecar(rust.require_sidecar(), tmp_path)
    server.extra_env.update(
        WORK_KB_ENABLED="true",
        WORK_KB_SOURCE_INSTANCE="local",
        WORK_KB_VERSION=version,
        WORK_KB_SNAPSHOT_DIR=str(tmp_path),
        WORK_KB_BINDINGS=str(path),
        WORK_KB_BASE_SOCKET=str(server.query_path),
        WORK_KB_ENHANCED_SOCKET=str(server.run_dir / "kb.sock"),
    )
    with server:
        rust.build_generation(server, enriched)
