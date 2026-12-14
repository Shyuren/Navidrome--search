from dataclasses import replace

from conftest import FACTS, PID, PIN, RID, WID

from app.m5_kb.match import Song, match

SONG = Song("Star", "作者", "Stars OST", duration_ms=182000)


def test_score(snapshot):
    db = snapshot()
    assert match(db, SONG).scores == (300, 230, 220, 100, 0)
    assert match(db, SONG).works == ((WID, "op", 850, "kb"),)
    assert match(
        db, replace(SONG, artist_id=PID, catalog="V-1", disc=1, track=1, year=2020)
    ).scores == (300, 260, 260, 100, 80)
    assert match(db, replace(SONG, duration_ms=185000, year=2019)).scores == (300, 230, 220, 50, 40)
    assert not match(db, replace(SONG, duration_ms=185001, year=2019)).rid
    assert not match(db, replace(SONG, album="OST", year=2020)).rid
    assert match(db, Song("Star", recording_id=RID)).confidence == 980
    assert not match(db, Song(recording_id=RID)).rid


def test_conflicts_and_pin(snapshot):
    db = snapshot(rules=[PIN])
    assert match(db, Song(recording_id=RID)).works == ((WID, "op", 1000, "curated"),)
    for change in [
        {"artist": "流行歌手"},
        {"artist_id": "mb:artist:98"},
        {"recording_id": "mb:recording:99"},
        {"duration_ms": 190001},
        {"title": "Star (TV size)"},
        {"title": "Star Live"},
        {"title": "Star 翻唱"},
        {"version": "cover"},
        {"authorized": False},
        {"deleted": True},
    ]:
        assert not match(db, replace(SONG, **({"recording_id": RID} | change))).rid
    db = snapshot(rules=[PIN, PIN | {"action": "deny"}])
    for song in (SONG, replace(SONG, recording_id=RID), Song(recording_id=RID)):
        assert not match(db, song).works
    assert not match(snapshot(FACTS[:5]), SONG).rid


def test_ambiguity(snapshot):
    rows = FACTS.copy()
    for i in range(65):
        rid = f"vgmdb:track:{i}"
        rows.extend(
            [
                FACTS[2] | {"id": rid},
                FACTS[3] | {"rid": rid},
                FACTS[4] | {"rid": rid, "catalog": "V-2", "release": f"vgmdb:album:{100 + i}"},
            ]
        )
    assert not match(snapshot(rows[:11]), SONG).rid
    db = snapshot(rows)
    assert match(db, SONG).reason == "overflow"
    assert match(db, replace(SONG, catalog="V-1", disc=1, track=1)).rid == RID


def test_edge_evidence(snapshot):
    song = replace(SONG, recording_id=RID)
    assert match(snapshot(), song).works[0][2] == 950
    assert match(snapshot(FACTS + [FACTS[5] | {"origin": "mb"}]), song).works[0][2] == 980
    assert not match(snapshot(FACTS + [FACTS[5] | {"relation": "ed"}]), song).works
    rows = FACTS.copy()
    rows[5] = rows[5] | {"weak": True}
    assert not match(snapshot(rows), song).works


def test_catalog_contradicts_pin(snapshot):
    other = "vgmdb:track:2"
    rows = FACTS[:4] + FACTS[5:] + [FACTS[2] | {"id": other}, FACTS[4] | {"rid": other}]
    db = snapshot(rows, [PIN])
    assert (
        match(db, replace(SONG, recording_id=RID, catalog="V-1", disc=1, track=1)).reason
        == "catalog"
    )


def test_transliterations_and_verified_alias(snapshot):
    rows = FACTS + [FACTS[7] | {"id": RID, "name": "原神", "locale": "zh"}]
    db = snapshot(rows)
    assert match(db, replace(SONG, title="原神", year=2020)).scores == (270, 230, 220, 100, 80)
    weak = match(db, replace(SONG, title="yuanshen", artist="zuozhe", year=2020))
    assert weak.scores == (120, 80, 220, 100, 80) and not weak.rid


def test_r1_trusted_recording_rejects_version_conflicts(snapshot):
    db = snapshot(rules=[PIN])
    for marker in (
        "TVサイズ", "TV size", "ショート", "Short Ver.", "短版", "ライブ", "Live", "现场",
        "カバー", "Cover", "翻唱", "インスト", "Off Vocal", "伴奏",
    ):
        result = match(db, replace(SONG, title=f"Star ({marker})", recording_id=RID))
        assert result.reason == "version" and not result.rid, (marker, result)


def test_r1_cross_form_artist_collision(snapshot):
    rows = FACTS.copy()
    rows[1] = rows[1] | {"name": "台湾"}
    rows.append(rows[1] | {"id": "vgmdb:artist:2", "name": "臺灣"})
    db = snapshot(rows)
    for name in ("台湾", "臺灣"):
        result = match(db, replace(SONG, artist=name))
        assert not result.rid and result.scores[1] < 230, result
        flags = db.execute(
            "SELECT entity_id, ambiguous FROM alias WHERE kind='person' AND norm=?", (name,)
        )
        assert {tuple(row) for row in flags} == {(PID, 1), ("vgmdb:artist:2", 1)}
    assert match(db, replace(SONG, artist="台湾", artist_id=PID)).scores[1] == 260


def test_r1_hepburn_apostrophe_lookup(snapshot):
    db = snapshot(FACTS + [FACTS[7] | {"id": RID, "name": "シンイチ", "locale": "ja"}])
    for title in ("シンイチ", "shin'ichi", "shin’ichi", "shinichi"):
        result = match(db, replace(SONG, title=title, year=2020))
        assert result.scores == (270 if title == "シンイチ" else 120, 230, 220, 100, 80), title
        assert bool(result.rid) == (title == "シンイチ")


def test_r2_attached_version_conflicts_on_both_paths(snapshot):
    db = snapshot(rules=[PIN])
    for marker in ("TVサイズ", "ライブ", "カバー", "ショート", "インスト"):
        for with_id in (True, False):
            song = replace(
                SONG, title="Star" + marker, recording_id=RID if with_id else "",
                catalog="V-1", disc=1, track=1, year=2020,
            )
            result = match(db, song)
            assert result.reason == "version" and not result.rid, (marker, with_id, result)
    for title in ("Star", "Starlight", "Livewire", "Coverdale", "Shortcake", "Instinct"):
        result = match(db, replace(SONG, title=title, recording_id=RID))
        assert result.reason != "version", (title, result)
