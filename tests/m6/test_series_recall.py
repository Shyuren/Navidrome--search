"""Offline catalogue -> strict build -> local discovery -> projection."""

from contextlib import closing
from dataclasses import replace

import httpx
import pytest

from app.m5_kb.bindings import Bindings, export_aliases
from app.m5_kb.build import build, open_kb
from app.m5_kb.m6_album import (
    AlbumMember,
    expand_work_query,
    make_member_doc,
    resolve_album,
    validate_publish,
)
from app.m5_kb.m6_contract import AlbumSeed
from app.m5_kb.m6_discovery.l2 import PublicWork, ProviderResult, verify_l2
from app.m5_kb.m6_discovery.recall import MediaBangumiClient, recall, snapshot_facts
from app.m5_kb.m6_series import (
    GAIA,
    HORIZONS,
    HORIZONS_OST,
    POKEMON,
    SHIN,
    ULTRAMAN,
    add_reviewed_series,
)
from app.m5_kb.match import Song
from app.m5_kb.sources import cache


@pytest.fixture
def kb(tmp_path):
    rows = [
        dict(kind="work", id=POKEMON, name="宝可梦", media="other"),
        dict(kind="work", id=ULTRAMAN, name="奥特曼", media="tv", year=1966),
        dict(kind="work", id="tmdb:tv:1281", name="奈克赛斯奥特曼", media="tv", parent=ULTRAMAN),
    ]
    chain = [*range(3022, 3034), 10542, 19561, 28203, 56842, 90368, 108820]
    for i, number in enumerate(chain):
        row = dict(
            kind="work",
            id=f"bangumi:subject:{number}",
            media="anime",
            year=1998 + i,
            name=f"剧场版合成 {i}" if i else "剧场版宝可梦: 超梦的逆袭",
        )
        if i:
            row["parent"] = f"bangumi:subject:{chain[i - 1]}"
        rows.append(row)
    seed = dict(
        source="bangumi",
        route="dump",
        id="1",
        revision="1",
        locale="zh",
        page=1,
        pages=1,
        license="synthetic",
        fields=["work"],
    )
    key = cache.seed_key(seed)
    page = cache.store_page(tmp_path, cache.canonical({"facts": rows}))
    path = tmp_path / "manifest.json"
    path.write_bytes(
        cache.canonical(dict(seeds=[seed], objects={key: page}, inventory=cache.digest([key])))
    )
    add_reviewed_series(tmp_path)
    before = path.read_bytes()
    add_reviewed_series(tmp_path)
    assert before == path.read_bytes()
    build(tmp_path, tmp_path, strict=True)
    with closing(open_kb(tmp_path)) as db:
        yield db


def test_series(kb):
    graph, report = validate_publish(kb)
    assert graph.max_closure == 20 and not report.total
    aliases = {r["raw"] for r in export_aliases(kb) if r["entity_id"] == POKEMON}
    for name in ("pokemon", "ポケモン", "口袋妖怪"):
        assert name in aliases
        assert set(expand_work_query(kb, name)) == set(graph.closures[POKEMON])
    assert len(expand_work_query(kb, "剧场版宝可梦: 超梦的逆袭")) == 18
    assert expand_work_query(kb, "剧场版合成 17") == ("bangumi:subject:108820",)
    assert expand_work_query(kb, "Pokémon Horizons") == (HORIZONS,)
    assert expand_work_query(kb, "Shin Ultraman") == (SHIN,)
    assert expand_work_query(kb, "奈克赛斯奥特曼") == ("tmdb:tv:1281",)
    assert expand_work_query(kb, "盖亚奥特曼") == (GAIA,)
    assert not expand_work_query(kb, "超人佳亚")
    assert set(expand_work_query(kb, "奥特曼")) == {SHIN, GAIA, ULTRAMAN, "tmdb:tv:1281"}


@pytest.mark.parametrize(
    "title,count,artist,wid",
    [
        (HORIZONS_OST, 42, "コーニッシュ", HORIZONS),
        ("シン・ウルトラマン音楽集 DISC1", 35, "鷺巣詩郎", SHIN),
        ("シン・ウルトラマン音楽集 DISC2", 13, "宮内國郎", SHIN),
    ],
)
def test_releases(kb, tmp_path, title, count, artist, wid):
    seed = AlbumSeed("instance", "1", "release", public_title=title)
    facts, rows = recall(
        seed, local_facts=snapshot_facts(kb), cache=None, bangumi_client=None, tmdb_client=None
    )
    assert not rows and "l2:local" in facts.evidence
    members = []
    for i in range(count):
        song = Song(f"Track {i}", artist, title)
        doc = make_member_doc(seed.instance, "1", str(i), song, album_id=seed.album_id)
        members.append(AlbumMember(song, str(i), "1", doc))

    def decide(ms=members, album=seed, f=facts):
        return resolve_album(f, album, ms, kb=kb)

    decision = decide()
    assert decision.wid == wid
    assert not decide(members[:-1]).wid
    assert not decide([members[1], *members[1:]]).wid
    assert not decide(
        [replace(members[0], song=replace(members[0].song, artist="Other")), *members[1:]]
    ).wid
    assert not decide(f=replace(facts, public_ids={"bangumi": "3019"})).wid
    assert not decide(f=replace(facts, reason="cross-source-conflict")).wid
    for flag in ("private", "quarantine", "ordinary-pop"):
        assert not decide(album=replace(seed, flags={flag})).wid
    with closing(Bindings(tmp_path / "bindings.db", kb)) as b:
        b.update_with_album(seed.instance, [(m.doc, m.song, decision) for m in members])
        docs = b.enrich(seed.instance, [m.doc for m in members])
        assert [d["works"][0]["work_id"] for d in docs] == [wid] * count


@pytest.mark.parametrize(
    "change,accepted",
    [
        ({}, True),
        ({"platform": "TV"}, False),
        ({"id": 123}, False),
        ({"date": "2022-05-14"}, False),
        ({"name_cn": "别作"}, False),
    ],
)
def test_live_action_requires_reviewed_film(change, accepted):
    row = (
        dict(id=283379, type=6, date="2022-05-13", name="シン・ウルトラマン", name_cn="新·奥特曼")
        | change
    )
    transport = httpx.MockTransport(lambda req: httpx.Response(200, json={"data": [row]}))
    with closing(MediaBangumiClient(transport=transport)) as client:
        b = ProviderResult("bangumi", client.search("シン・ウルトラマン"))
    t = ProviderResult(
        "tmdb", (PublicWork("tmdb", ("シン・ウルトラマン",), "movie", {"tmdb": "634429"}, 2022),)
    )
    outcome = verify_l2(["シン・ウルトラマン"], [b, t])
    assert (outcome.status == "candidate") == accepted
    if not accepted:
        assert outcome.reason == "cross-source-conflict"


@pytest.mark.parametrize(
    "title",
    [
        "超人佳亚 主题曲",
        "盖亚奥特曼 盖亚再现 OST",
        "迪迦奥特曼·戴拿奥特曼&盖亚奥特曼 超时空大决战 OST",
        "テレビアニメ「ポケットモンスター」 オリジナル・サウンドトラック",
        "めざせポケモンマスター -20th Anniversary- - Single",
        "Only Wanna Be With You (Pokémon 25 Version) - Single",
        "シン・ウルトラマン音楽集 DISC3",
    ],
)
def test_unverified_releases(kb, title):
    seed = AlbumSeed("instance", "1", "release", public_title=title)
    facts, rows = recall(
        seed, local_facts=snapshot_facts(kb), cache=None, bangumi_client=None, tmdb_client=None
    )
    assert not rows
    assert not resolve_album(facts, seed, kb=kb).wid


def test_gaia_year_and_media_are_distinct(kb):
    local = snapshot_facts(kb)
    (tv,) = local.lookup("ウルトラマンガイア")
    assert (tv.year, tv.media, tv.public_ids["tmdb"]) == (1998, "tv", GAIA)
    assert not local.lookup("超人佳亚")
    assert not local.lookup("ウルトラマンガイア ガイアよ再び")
    assert not local.lookup("盖亚奥特曼 盖亚再现")
