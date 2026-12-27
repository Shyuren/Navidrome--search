"""Exercise T33 through the snapshot, artist-scoped resolver and runtime."""
import json
from contextlib import closing
from threading import Condition
from types import SimpleNamespace

import pytest

from app.m5_kb.build import build, open_kb
from app.m5_kb.m6_album import validate_kb_series, verify_immutable_snapshot
from app.m5_kb.match import Song, match
from app.m5_kb.normalize import japanese_form, romaji_keys
from app.m5_kb.runtime import Runtime, Ticket
from app.m5_kb.sources import anisongdb
from tests.m5.t21 import conftest as facts
from tests.m5.t31 import test_anisong_ingest as ingest
from tests.m5.t31.test_romaji_match import RID, single

snapshot = facts.snapshot


@pytest.mark.parametrize("title,local", [
    ("Meteor", "Meteor -ミーティア- (流星)"),
    ("ignited", "ignited -イグナイテッド-（燃烧）"),
    ("INVOKE", "INVOKE -インヴォーク-"),
    ("Stars", "Stars -スター・ ズ-"),
    ("焔の扉", "焰之扉"), ("Honoo no Tobira", "焰之扉"),
    ("暁の車", "晓之车"), ("Akatsuki no Kuruma", "晓之车"),
    *(("FREEDOM", f"FREEDOM {suffix}") for suffix in (
        "(with 小室哲哉)", "（with Guest）", "(feat. Guest)", "(ft. Guest)",
        "[with Guest]", "[feat. Guest]",
    )),
])
def test_guarded_titles(snapshot, title, local):
    db = snapshot(single(title, "See-Saw"))
    for artist in ("See-Saw (跷跷板)", "See-Saw (See Saw)", "See-Saw (シーソー)"):
        hit = match(db, Song(local, artist))
        assert hit.rid == RID and hit.confidence >= 850
    for artist in ("", "Other", "(跷跷板)", "See-Saw (CV. Other)", "See-Saw (feat. Other)",
                   "See-Saw (cover Other)"):
        assert not match(db, Song(local, artist)).rid
    assert anisongdb.title_key(title) == anisongdb.title_key(local)


def test_equivalents():
    assert japanese_form("焰晓樱泽实惠龙剑乐梦聲遙绘风飞归终爱泪苍蓝红莲华车证战机动响愿绝对无远边乡") == (
        "焔暁桜沢実恵竜剣楽夢声遥絵風飛帰終愛涙蒼藍紅蓮華車証戦機動響願絶対無遠辺郷"
    )
    assert romaji_keys("焰之扉") == romaji_keys("Honoo no Tobira")


def test_versions_and_subtitles(snapshot):
    db = snapshot(single("FREEDOM"))
    for marker in ("Instrumental", "カラオケ", "器乐版", "不插电版", "重录版", "Remix",
                   "Live", "Acoustic", "Cover", "2023 rearrange ver.", "TV edit",
                   "TV opening", "TV mix", "Album Mix"):
        for title in (f"FREEDOM (with 小室哲哉) [{marker}]", f"FREEDOM (with Guest {marker})",
                      f"FREEDOM ({marker})"):
            assert not match(db, Song(title, "EGOIST")).rid
    for suffix in ("-Live ver.-", "-Acoustic-", "-Radio Edit-", "-Side D-", "-中文-",
                   "- From THE FIRST TAKE", "-ミックス-"):
        assert not match(db, Song(f"FREEDOM {suffix}", "EGOIST")).rid


def test_competing_cut_and_lookup(snapshot):
    rows = single("Meteor")
    db = snapshot(rows + [rows[2] | dict(id="vgmdb:track:2", name="Meteor -ミーティア-"),
                          rows[3] | dict(rid="vgmdb:track:2")])
    sql = []
    db.set_trace_callback(sql.append)
    assert match(db, Song("Meteor -ミーティア-", "EGOIST")).reason == "review"
    db.set_trace_callback(None)
    plans = [row[3] for stmt in sql if "INDEXED BY lookup" in stmt
             for row in db.execute("EXPLAIN QUERY PLAN " + stmt)]
    assert any("COVERING INDEX lookup (form=? AND norm=? AND kind=?)" in p for p in plans)
    assert not any(p.startswith("SCAN ") for p in plans)


def test_solo_members(monkeypatch):
    member = {"names": ["Yuuka Nanri"]}
    group = dict(id=1, names=["Solo"], type="group", members=[member])
    for invalid in (dict(member_count=2), dict(member_count=True), dict(type="person"),
                    dict(members=[member, member]), dict(members=[])):
        assert not anisongdb.solo_names(group | invalid)
    assert anisongdb.solo_names(group | dict(member_count=1)) == member["names"]
    rows = [dict(annId=1, annSongId=1, songType="Opening", songName="Theme",
                 artists=[group])]
    cache = SimpleNamespace(get_json=lambda url, *a, **kw: rows if kw else {"1": {}})
    monkeypatch.setattr(anisongdb.wikidata, "works", lambda *_: {})
    monkeypatch.setattr(anisongdb.wikidata, "musicians", lambda _, people: dict(people))
    catalog = anisongdb.load(cache)
    assert catalog.people[1] == catalog.musicians[1] == ["Solo", "Yuuka Nanri"]


def test_safe_foreign_proofs(tmp_path):
    rows = single("Title", "CHEMISTRY") + [
        dict(kind="person", id="vgmdb:artist:2", name="Other"),
        dict(kind="alias", id="vgmdb:artist:2", name="Alternate", verified=True),
    ]
    facts.cache(tmp_path, rows)
    path = tmp_path / "aliases.json"
    path.write_text(json.dumps({"artists": {
        "化学超男子": ["chemistry"], "Alternate": ["另一位"], "歧义": ["CHEMISTRY", "Other"],
        "缺失": ["Missing"], "冲突": ["Other"], "衝突": ["CHEMISTRY"],
    }}))
    build(tmp_path, tmp_path, strict=True, foreign_aliases=path)
    assert verify_immutable_snapshot(tmp_path)["kb_version"]
    with closing(open_kb(tmp_path)) as db:
        assert match(db, Song("Title", "化学超男子")).rid == RID
        proof = [json.loads(row[0]) for row in db.execute(
            "SELECT fact FROM proof WHERE source='foreign_aliases'"
        )]
        assert {p["row"]["name"] for p in proof} == {"化学超男子", "另一位"}
        assert all(p["locale"] == "zh" for p in proof)


def test_series_runtime_and_closure(tmp_path):
    root = "Mobile Suit Gundam SEED"
    names = [root, *(root + " " + suffix for suffix in (
        "Destiny", "Freedom", "Special Edition", "Destiny Final Plus", "Destiny Special Edition",
    )), "Mobile Suit Gundam", "Code Geass", "Code Geass: Rebellion", "Code GeassX",
        "Attack on Titan", "Attack on Titan Season 2", "Sword Art Online",
        "Sword Art Online II", "Gundam 00", "Gundam 00 Movie", "Gundam Unicorn",
        "Gundam Unicorn OVA", "Code Geass Special"]
    names.extend(f"Mobile Suit Gundam Season {i}" for i in range(1, 36))
    ids = [f"anisongdb:anime:{i+1}" for i in range(len(names))]
    rows = [dict(kind="work", id=uid, name=name, media="anime", year=2000+i)
            for i, (uid, name) in enumerate(zip(ids, names))]
    rows[18]["parent"] = ids[8]
    rows += [dict(kind="alias", id=ids[0], name="高达SEED", verified=True)]
    rows += single("Star")[1:-1] + [facts.FACTS[5] | dict(wid=ids[1])]
    facts.cache(tmp_path, rows)
    build(tmp_path, tmp_path, strict=True, aggregate_series=True)
    with closing(open_kb(tmp_path)) as db:
        graph = validate_kb_series(db)
        assert graph.ok and graph.max_closure == 6
        parents = dict(db.execute("SELECT wid,parent_wid FROM work"))
        for i in (1, 2, 3, 4, 5):
            assert parents[ids[i]] == ids[0]
        for i in (8, 11, 13, 15, 17):
            assert parents[ids[i]] == ids[i-1]
        assert parents[ids[18]] == ids[8] and not parents[ids[9]]
        runtime = SimpleNamespace(_condition=Condition(), _fail_closed=False, epoch=1,
                                  _slots={"g": SimpleNamespace(kb=db)})
        ticket = Ticket(1, 1, "entry", True, "g")
        wid = match(db, Song("Star", "EGOIST")).works[0][0]
        for query in (root, "高达SEED"):
            works = Runtime.work_ids_for_query(runtime, query, ticket=ticket)
            assert wid in works and set(works) == set(ids[:6])
        assert Runtime.work_ids_for_query(runtime, names[1], ticket=ticket) == (ids[1],)


@pytest.mark.parametrize("count", [20, 21])
def test_exact_series_cap(tmp_path, count):
    rows = [dict(kind="work", id=f"anisongdb:anime:{n+1}", media="anime",
                 name="Cloud Journey" + (f" OVA {n}" if n else "")) for n in range(count)]
    facts.cache(tmp_path, rows)
    build(tmp_path, tmp_path, strict=True, aggregate_series=True)
    with closing(open_kb(tmp_path)) as db:
        assert validate_kb_series(db).max_closure == (20 if count == 20 else 1)


adapt_fixture_api = ingest.adapt_fixture_api


def test_foreign_rebuild_cli(tmp_path, monkeypatch):
    from scripts.m5 import rebuild_m7_kb as cli

    original = ingest.artist

    def artist(number):
        if number == 5:
            return dict(id=5, names=["FictionJunction YUUKA"], type="group", member_count=1,
                        members=[{"names": ["Yuuka Nanri"]}])
        return original(number)

    monkeypatch.setattr(ingest, "artist", artist)
    monkeypatch.setitem(ingest.NAMES, 5, ("Yuuka Nanri", "南里侑香"))
    args = ingest.inputs(tmp_path)
    path = tmp_path / "foreign_aliases.json"
    path.write_text(json.dumps({"artists": {"超级细胞": ["supercell"]}}))
    flags = ["cache", "base-cache", "old-db", "parts", "output", "overrides"]
    options = [part for key, value in zip(flags, args) for part in ("--" + key, str(value))]
    cli.main(["build-kb", *options, "--foreign-aliases", str(path)])
    assert verify_immutable_snapshot(args[4])["kb_version"]
    with closing(open_kb(args[4])) as db:
        assert match(db, Song("My Dearest", "超级细胞")).rid == RID
        rids = {match(db, Song("晓之车", name)).rid
                for name in ("南里侑香", "Yuuka Nanri", "FictionJunction YUUKA")}
        assert len(rids) == 1 and None not in rids


def test_katakana_editions_are_not_readings(snapshot):
    db = snapshot(single("Meteor"))
    for marker in (
        "デモ", "リメイク", "リミックス", "アコースティック", "インスト", "インストゥルメンタル",
        "カラオケ", "ライブ", "ライヴ", "カバー", "カヴァー", "リアレンジ", "アレンジ",
        "バージョン", "ヴァージョン", "エディット", "ショート", "ロング", "ピアノ", "オルゴール",
        "オーケストラ", "アンプラグド", "メドレー", "オフボーカル", "ヴォーカル", "ボーカル",
    ):
        assert not match(db, Song(f"Meteor -{marker}-", "EGOIST")).rid, marker


@pytest.mark.parametrize("artist,local,expected", [
    ("王", "王 (王小明)", False),
    ("A", "A. (Alice)", False),
    ("王 (王小明)", "王 (王小明)", True),
    ("田中理恵", "田中理恵 (たなか りえ)", True),
    ("玉置成实", "玉置成实 (たまき なみ)", True),
])
def test_artist_reading_minimum_length(snapshot, artist, local, expected):
    db = snapshot(single("Meteor", artist))
    assert bool(match(db, Song("Meteor", local)).rid) is expected


@pytest.mark.parametrize("title,annotated", [
    ("Meteor", "Meteor -ミーティア- (流星)"),
    ("ignited", "ignited -イグナイテッド-（燃烧）"),
    ("INVOKE", "INVOKE -インヴォーク-"),
    ("vestige", "vestige -ヴェスティージ-"),
    ("Believe", "Believe -ビリーヴ-"),
    ("Realize", "Realize -リアライズ-"),
    ("桜", "桜 -サクラ-"),
])
def test_kana_reading_on_catalog_side(snapshot, title, annotated):
    db = snapshot(single(annotated))
    assert match(db, Song(title, "EGOIST")).rid == RID
    assert anisongdb.title_key(annotated) == anisongdb.title_key(title)


@pytest.mark.parametrize("title,kana", [
    ("Meteor", "アカペラ"), ("Meteor", "ア・カペラ"), ("Meteor", "リプライズ"),
    ("Meteor", "ランダム"), ("Meteor", "ミラクル"), ("Acapella", "ア・カペラ"),
    ("Ambient", "アンビエント"), ("Dub", "ダブ"),
])
def test_unrelated_or_version_kana_preserved(snapshot, title, kana):
    annotated = f"{title} -{kana}-"
    db = snapshot(single(title))
    assert not match(db, Song(annotated, "EGOIST")).rid
    assert anisongdb.title_key(annotated) != anisongdb.title_key(title)


def test_meteor_rejects_short_or_malformed_readings(snapshot):
    db = snapshot(single("Meteor", "See-Saw"))
    for subtitle in ("ミート", "メイト", "モーター", "ランダム!", "デ・モ!", "ミーティア?",
                     "ミーティアA", "ミーティア2", "ミーティア字"):
        title = f"Meteor -{subtitle}-"
        assert match(db, Song(title, "See-Saw")).rid is None, title
        assert anisongdb.title_key(title) != anisongdb.title_key("Meteor")


@pytest.mark.parametrize("title,annotated", [
    ("Meteor", "Meteor -ミーティア- (流星)"),
    ("ignited", "ignited -イグナイテッド-（燃烧）"),
    ("INVOKE", "INVOKE -インヴォーク-"),
    ("vestige", "vestige -ヴェスティージ-"),
    ("Believe", "Believe -ビリーヴ-"),
    ("Realize", "Realize -リアライズ-"),
    ("Reason", "Reason -リーズン-"),
])
def test_complete_kana_readings(snapshot, title, annotated):
    db = snapshot(single(title, "See-Saw"))
    assert match(db, Song(annotated, "See-Saw")).rid == RID


def test_punctuation_only_subtitle_does_not_collapse(snapshot):
    db = snapshot(single("Meteor", "See-Saw"))
    assert match(db, Song("Meteor -!?-", "See-Saw")).rid is None


@pytest.mark.parametrize("title", [
    "Meteor -!-ミーティア-", "Meteor --ミーティア-", "Meteor -? -ミーティア-",
])
def test_rejects_extra_punctuation_before_kana(snapshot, title):
    db = snapshot(single("Meteor", "See-Saw"))
    assert match(db, Song(title, "See-Saw")).rid is None
    assert anisongdb.title_key(title) != anisongdb.title_key("Meteor")


def test_hyphenated_initials_with_kana(snapshot):
    db = snapshot(single("X-Y", "See-Saw"))
    assert match(db, Song("X-Y -エックスワイ-", "See-Saw")).rid == RID
    assert match(db, Song("X-Y -エックスゼット-", "See-Saw")).rid is None
