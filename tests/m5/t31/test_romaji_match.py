"""端到端构建公开快照，用合成的录音和歌手关系验证识别与拒收。"""

from dataclasses import replace

import pytest

from app.m5_kb.match import Song, match, match_batch
from app.m5_kb.normalize import keys, romaji_keys
from tests.m5.t21 import conftest as facts

snapshot = facts.snapshot
RID, PID, WID = facts.RID, facts.PID, facts.WID
DEPARTURES = "Departures ～あなたにおくるアイの歌～"
ROMAN = "Departures ~Anata ni Okuru Ai no Uta~"


def single(title, artist="EGOIST", *, duration=None, album=False, alias=None):
    rows = [
        facts.FACTS[0],
        {"kind": "person", "id": PID, "name": artist, "locale": "ja"},
        {"kind": "recording", "id": RID, "name": title, "locale": "ja", "duration": duration},
        facts.FACTS[3],
        facts.FACTS[5],
    ]
    if album:
        rows.append(facts.FACTS[4])
    if alias:
        rows.append(facts.FACTS[7] | {"id": PID, "name": alias})
    return rows


@pytest.mark.parametrize(
    "title,roman,artist",
    [
        (DEPARTURES, ROMAN, "EGOIST"),
        ("あんなに一緒だったのに", "Anna ni Issho Datta no ni", "See-Saw"),
        ("暁の車", "Akatsuki no Kuruma", "FictionJunction YUUKA"),
        ("水の証", "Mizu no Akashi", "田中理恵"),
        ("君は僕に似ている", "Kimi wa Boku ni Niteiru", "See-Saw"),
        ("告白", "Kokuhaku", "supercell"),
    ],
)
def test_japanese_titles_in_both_directions(snapshot, title, roman, artist):
    assert romaji_keys(title)[1] == romaji_keys(roman)[1]
    assert "hepburn" in keys(title, "ja")
    for stored, local in [(title, roman), (roman, title)]:
        result = match(snapshot(single(stored, artist)), Song(local, artist, duration_ms=240000))
        assert result.rid == RID and result.confidence >= 850
        assert result.works == ((WID, "op", 850, "kb"),)


@pytest.mark.parametrize("variants", [("ō", "ou", "oo"), ("ū", "uu"), ("ē", "ee")])
def test_vowel_keys(variants):
    assert len({romaji_keys("K" + v) for v in variants}) == 1
    assert "hepburn" not in keys("告白")
    assert keys("原神", "zh")["pinyin"] == "yuanshen"


@pytest.mark.parametrize(
    "artist,alias,local",
    [
        ("玉置成実", "Nami Tamaki", "Nami Tamaki"),
        ("中島美嘉", "Mika Nakashima", "Nakashima Mika"),
        ("中島美嘉", None, "Mika Nakashima"),
        ("Mika Nakashima", None, "Nakajima Mika"),
        ("Hiroyuki Sawano", None, "Sawano Hiroyuki"),
        ("澤野弘之", None, "Hiroyuki Sawano"),
        ("Tielle", None, "SawanoHiroyuki[nZk]:Tielle"),
        ("田中理恵", None, "ラクス・クライン (CV. 田中理恵)"),
        ("EGOIST", None, "EGOIST feat. Guest"),
        ("EGOIST", None, "EGOIST×Guest"),
        ("EGOIST", None, "EGOIST & Guest"),
        ("EGOIST", None, "EGOIST, Guest"),
    ],
)
def test_strict_performer(snapshot, artist, alias, local):
    db = snapshot(single("Believe", artist, alias=alias))
    assert match(db, Song("Believe", local)).rid == RID


@pytest.mark.parametrize("title", ["告白", "Believe", "Distance", "Realize"])
def test_same_title_and_album_cannot_replace_lead(snapshot, title):
    db = snapshot(single(title, album=True))
    song = Song(title, "EGOIST", "Stars OST", duration_ms=250000)
    assert match(db, song).rid == RID
    for other in ("", "Other", "Other feat. EGOIST", "Other & EGOIST", "Other[nZk]:Guest"):
        assert not match(db, replace(song, artist=other)).rid
    assert not match(db, Song(title)).rid


@pytest.mark.parametrize("title", ["ABC", "愛", "Opening", "Theme", "主題歌", "OST", "Song"])
def test_unsafe_main_title(snapshot, title):
    assert not match(snapshot(single(title + " ~Another~")), Song(title, "EGOIST")).rid


def test_subtitles_require_lead_and_cannot_conflict(snapshot):
    db = snapshot(single(DEPARTURES))
    assert match(db, Song("Departures", "EGOIST")).rid == RID
    for song in (
        Song("Departures"), Song("Departures", "Other"),
        Song("Departures ~different~", "EGOIST"), Song("Departures ~live~", "EGOIST"),
        Song("Departures ~off vocal~", "EGOIST"), Song("Departures ~Instrumental~", "EGOIST"),
    ):
        assert not match(db, song).rid
    assert match(snapshot(single("Departures")), Song(ROMAN, "EGOIST")).rid == RID
    assert match(snapshot(single("告白 ～新曲～")), Song("告白", "EGOIST")).rid == RID


def test_no_duration_or_no_track(snapshot):
    song = Song("Kokuhaku", "EGOIST", "Stars OST", duration_ms=250000)
    for duration in (None, 0):
        db = snapshot(single("告白", album=True, duration=duration))
        hit = match(db, song)
        assert hit.rid == RID and hit.scores[3] == 0
        assert not match(db, replace(song, album="OST")).rid
    db = snapshot(single("告白", duration=250000))
    assert match(db, song).rid == RID
    assert not match(db, replace(song, duration_ms=100000)).rid
    assert not match(db, replace(song, version="off vocal")).rid


def test_weak_relation_or_ambiguous_name_cannot_rescue_single(snapshot):
    rows = single("Realize", "玉置成実", alias="Nami Tamaki")
    rows[-1]["verified"] = False
    assert not match(snapshot(rows), Song("Realize", "Nami Tamaki")).rid
    rows[-1]["verified"] = True
    db = snapshot(rows + [rows[1] | {"id": "vgmdb:artist:2", "name": "Tamaki Nami"}])
    assert not match(db, Song("Realize", "Nami Tamaki")).rid
    rows[4] = rows[4] | {"weak": True}
    assert not match(snapshot(rows), Song("Realize", "Nami Tamaki")).rid


def test_exact_and_transliterated_candidates_compete(snapshot):
    rows = single("告白")
    other = "vgmdb:track:2"
    rows.extend([
        rows[2] | {"id": other, "name": "Kokuhaku"},
        rows[3] | {"rid": other},
        rows[4] | {"rid": other},
    ])
    results = match_batch(snapshot(rows), [Song(name, "EGOIST") for name in ("告白", "Kokuhaku")])
    assert all(not hit.rid and hit.reason == "review" for hit in results)


@pytest.mark.parametrize(("title", "artist"), [("Believe", "Nami Tamaki"), ("My Dearest", "supercell")])
def test_edgeless_recording_competes_before_work_check(snapshot, title, artist):
    rows = single(title, artist)
    other = "vgmdb:track:2"
    song = Song(title, artist)
    db = snapshot(rows + [rows[2] | {"id": other}, rows[3] | {"rid": other}])
    assert match(db, song).reason == "review"
    credit = facts.FACTS[6]
    assert not match(snapshot(rows[:-1] + [credit]), song).rid
    assert not match(snapshot(rows + [credit], [facts.PIN | {"action": "deny"}]), song).rid


@pytest.mark.parametrize("narrow", [False, True])
def test_indexed_candidate_paths(snapshot, narrow):
    from app.m5_kb.match import prepare

    rows = single("Believe", album=True)
    other = "vgmdb:track:2"
    rows.extend([
        rows[2] | {"id": other},
        rows[5] | {"rid": other, "album": "Another", "track": 2},
    ])
    if narrow:
        for number in range(3, 68):
            extra = f"vgmdb:track:{number}"
            rows.extend([rows[2] | {"id": extra}, rows[3] | {"rid": extra}])
    db = snapshot(rows)
    statements = []
    db.set_trace_callback(statements.append)
    try:
        song = Song("Believe", "EGOIST", "Another")
        assert prepare(db, song)[2] == ([] if narrow else sorted([RID, other]))
        assert prepare(db, replace(song, artist=""))[2] == [other]
        if not narrow:
            assert prepare(db, replace(song, album=""))[2] == [RID]
        assert match(db, replace(song, album="Stars OST")).rid == RID
        assert not match(db, replace(song, artist="Other")).rid
    finally:
        db.set_trace_callback(None)

    plans = [
        row[3] for sql in statements if sql.lstrip().upper().startswith("SELECT")
        for row in db.execute("EXPLAIN QUERY PLAN " + sql)
    ]
    for index, prefix in (
        ("lookup", "form=? AND norm=? AND kind=?"),
        ("artists", "pid=? AND rid=?"),
        ("albums", "album_norm=? AND rid=?"),
    ):
        assert any(f"COVERING INDEX {index} ({prefix})" in plan for plan in plans), plans
    assert not any(
        "sqlite_autoindex_alias_1 (kind=?)" in plan or plan.startswith("SCAN ")
        for plan in plans
    ), plans


WAVE_TITLE = "Departures 〜あなたにおくるアイの歌〜"
SOURCE_NOTE = " (from BEST AL“ALTER EGO”)"
RIE = "田中理恵 (たなか りえ)"
TMR = "T.M.Revolution (ティー・エム・レボリューション)"


@pytest.mark.parametrize(
    "stored,artist,title,local_artist",
    [
        (ROMAN, "EGOIST", WAVE_TITLE, "EGOIST"),
        (ROMAN, "EGOIST", WAVE_TITLE.replace("〜", "∼"), "EGOIST"),
        (WAVE_TITLE, "EGOIST", ROMAN, "EGOIST"),
        (ROMAN, "EGOIST", WAVE_TITLE + SOURCE_NOTE, "EGOIST"),
        ("Mizu no Akashi", "田中理恵", "水の証 (水之证)", RIE),
        ("ignited -ignited-", "T.M.Revolution", "ignited -イグナイテッド-（燃烧）", TMR),
        ("Believe -Kokuhaku-", "EGOIST", "Believe -告白-", "EGOIST"),
    ],
)
def test_annotated_tags(snapshot, stored, artist, title, local_artist):
    db = snapshot(single(stored, artist))
    hit = match(db, Song(title, local_artist))
    assert hit.rid == RID and hit.confidence >= 850
    assert hit.works == ((WID, "op", 850, "kb"),)
    assert not match(db, Song(title, "Other (たなか りえ)")).rid


@pytest.mark.parametrize(
    "stored,artist,title,local_artist",
    [
        (ROMAN, "EGOIST", WAVE_TITLE + " -Instrumental-", "EGOIST"),
        (ROMAN, "EGOIST", WAVE_TITLE + "(Acoustic Ver.)" + SOURCE_NOTE, "EGOIST"),
        (ROMAN, "EGOIST", WAVE_TITLE + " -BOOM BOOM SATELLITES Remix-", "EGOIST"),
        ("Mizu no Akashi", "田中理恵", "水の証 (水之证) (オリジナル・カラオケ)", RIE),
    ],
)
def test_annotated_versions_rejected(snapshot, stored, artist, title, local_artist):
    db = snapshot(single(stored, artist))
    song = Song(title, local_artist)
    assert not match(db, song).rid
    assert match(db, replace(song, recording_id=RID)).reason == "version"


@pytest.mark.parametrize("version", ["off vocal", "伴奏", "TV Edit", "Live", "Piano", "Acoustic"])
def test_version_inside_source_note(snapshot, version):
    db = snapshot(single(ROMAN))
    song = Song(f"{WAVE_TITLE} (from {version})", "EGOIST", recording_id=RID)
    assert match(db, song).reason == "version"


def test_annotation_collisions(snapshot):
    rows = single("Mizu no Akashi", "田中理恵")
    song = Song("水の証 (水之证)", RIE)
    assert match(snapshot(single("Mizu no Akashi", RIE)), song).rid == RID
    assert not match(snapshot(rows + [rows[1] | {"id": "vgmdb:artist:2", "name": RIE}]), song).rid
    other = "vgmdb:track:2"
    db = snapshot(rows + [rows[2] | {"id": other, "name": "水の証"}, rows[3] | {"rid": other}])
    assert match(db, song).reason == "review"
    db = snapshot(single("ignited -ignited-", "T.M.Revolution"))
    assert not match(db, Song("ignited -アナザー-（燃烧）", TMR)).rid


@pytest.mark.parametrize(
    "note",
    [
        "(器乐版)", "(不插电版)", "(重录版)", "(伴奏)", "(翻唱版)",
        "（器樂）", "(不插电)", "(重录)", "(管弦)", "(交响)", "(水之证)（重录版）",
        "(from アレンジ)", "(from テレビ)", "(from Club Mix)", "(from Ver.)",
        "(from Radio Edit)", "(from Album Version)", "(器乐版)" + SOURCE_NOTE,
    ],
)
def test_variant_note_cannot_bind_original(snapshot, note):
    db = snapshot(single("Mizu no Akashi", "田中理恵"))
    assert match(db, Song(f"水の証 {note}", RIE)).rid is None


@pytest.mark.parametrize(
    "stored,title",
    [
        ("Mizu no Akashi", "水の証 (水之证)"),
        ("ignited -ignited-", "ignited -イグナイテッド-（燃烧）"),
        (ROMAN, WAVE_TITLE + SOURCE_NOTE),
        (ROMAN, WAVE_TITLE),
    ],
)
def test_safe_notes_and_wave_subtitle_keep_high_confidence(snapshot, stored, title):
    hit = match(snapshot(single(stored)), Song(title, "EGOIST"))
    assert hit.rid == RID and hit.confidence >= 850
