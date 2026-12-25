"""Offline synthetic media fusion and publication."""

from contextlib import closing
from dataclasses import replace

import httpx
import pytest

from app.m5_kb import m6_album as album
from app.m5_kb.bindings import Bindings
from app.m5_kb.build import open_kb
from app.m5_kb.m6_discovery import (
    DiscoveryCache,
    LocalPublicFactStore,
    PublicWork,
    TmdbClient,
    analyze_l1,
)
from app.m5_kb.m6_discovery.l2 import ProviderResult, verify_l2
from app.m5_kb.m6_discovery.recall import MediaBangumiClient, recall
from app.m5_kb.match import Song
from tests.m4.e2e import e2e_support as rust
from tests.m6.album import test_album
from tests.m6.discovery._helpers import StubClient, make_seed


def work(provider, number, *names, media="tv", year=2000):
    return PublicWork(provider, names, media, {provider: str(number)}, year)


@pytest.mark.parametrize(
    "kind,platform,media",
    [(6, "TV", "tv"), (6, "映画", "movie"), (2, "劇場版", "movie"), (2, "", "tv")],
)
def test_source_fusion(kind, platform, media):
    def response(request):
        return httpx.Response(
            200,
            json={
                "data": [
                    dict(
                        type=kind,
                        platform=platform,
                        id=9,
                        name="宇 宙-Ｘ",
                        name_cn="星河",
                        date="2001",
                    )
                ]
            },
        )

    with closing(MediaBangumiClient(transport=httpx.MockTransport(response))) as client:
        b = ProviderResult("bangumi", client.search("星河"))
    t = ProviderResult("tmdb", (work("tmdb", 3, "宇宙X", "Cosmos", media=media),))
    for pair in [(b, t), (t, b)]:
        out = verify_l2(["宇宙X"], pair)
        assert out.status == "candidate" and out.media == media and out.year == 2000
        assert {"星河", "Cosmos"} <= set(out.verified_names)
        assert "l2:second-source" in out.evidence


def test_true_conflicts():
    b = work("bangumi", 9, "蓝星")
    t = work("tmdb", 3, "蓝星")
    for other in [replace(t, year=2002), replace(t, media="movie"), replace(t, names=("Blue",))]:
        assert (
            verify_l2(
                ["蓝星", "Blue"],
                [ProviderResult("bangumi", (b,)), ProviderResult("tmdb", (other,))],
            ).reason
            == "cross-source-conflict"
        )


@pytest.mark.parametrize(
    "title,year,expected",
    [
        ("TV 蓝星 OST", None, "tv"),
        ("劇場版 蓝星 OST", None, "movie"),
        ("蓝星 Movie OST", None, "movie"),
        ("蓝星 OST", 2001, "movie"),
        ("蓝星 OST", None, "ambiguous"),
        ("蓝星 OST", 2005, "ambiguous"),
    ],
)
def test_media_and_date(title, year, expected):
    from app.m5_kb.m6_discovery import discover

    client = StubClient(
        (work("tmdb", 1, "蓝 星"), work("tmdb", 1, "蓝-星", year=2001, media="movie"))
    )
    facts = discover(make_seed(title, year=year), tmdb_client=client, environ={}, l2_only=True)
    assert (facts.media or facts.reason) == expected
    assert len(client.calls) == 1


@pytest.mark.parametrize(
    "title",
    [
        "Kamen Rider Zi-O「合成篇」特CDコレクション (Disc 2)",
        "光 (TV「仮面ライダージオウ」主題歌) - Single",
        "仮面ライダージオウ 主題歌 & 挿入歌 Best Song Collection (Disc 1)",
        "假 面 骑 士 时 王 - Deluxe Edition OST",
    ],
)
def test_known_child(title):
    result = analyze_l1(title)
    assert result.soundtrack_evidence and result.root_key == "zi_o"
    assert "假面骑士时王" in result.verified_names and "假面骑士" not in result.verified_names


@pytest.mark.parametrize(
    "unsafe",
    [
        "目录/文件",
        "私人目录",
        "demo.flac",
        "a@b.org",
        "https://example.org",
        "555-123-4567",
        "uid:456",
        "隔离区",
        "555 1999-2010",
    ],
)
def test_no_egress(unsafe):
    client = StubClient()
    for seed in [
        make_seed(unsafe + " 奥特曼主題歌大全集 1970-2020"),
        make_seed("奥特曼 OST", flags={"quarantine"}),
        make_seed("蓝星 Single"),
        make_seed("Ultraman Single"),
        make_seed("Blue - Limited Edition"),
    ]:
        facts, rows = recall(
            seed,
            local_facts=LocalPublicFactStore(),
            cache=None,
            bangumi_client=client,
            tmdb_client=None,
        )
        assert not client.calls and not rows and not facts.public_ids


def test_bounded_fallback(tmp_path):
    client = StubClient()
    for _ in range(2):
        with closing(DiscoveryCache(tmp_path / "saved.db")) as cache:
            facts, rows = recall(
                make_seed("假面骑士时王 OST"),
                local_facts=LocalPublicFactStore(),
                cache=cache,
                bangumi_client=client,
                tmdb_client=None,
            )
            assert facts.reason == "no-match" and not rows
    assert client.calls == ["假面骑士时王", "仮面ライダージオウ", "Kamen Rider Zi-O"]


def test_assembly(tmp_path, monkeypatch):
    monkeypatch.delitem(test_album.NAMES, 4)
    monkeypatch.setattr(
        "app.m5_kb.m6_discovery.pipeline.L3Adapter", lambda *a, **kw: pytest.fail("AI")
    )

    def handle(request):
        if request.url.path.endswith("/multi"):
            if request.url.params["query"] == "奥特曼":
                return httpx.Response(200, json={"results": []})
            return httpx.Response(
                200,
                json={
                    "results": [
                        dict(id=71, media_type="tv", name="ウルトラマン", first_air_date="2000"),
                        dict(id=72, media_type="movie", title="ウルトラマン", release_date="2000"),
                    ]
                },
            )
        assert request.url.path.endswith("/tv/71")
        return httpx.Response(200, json={"id": 71})

    b = StubClient(
        lambda name: () if name == "奥特曼" else (work("bangumi", 5, "ウルトラマン", year=2001),)
    )
    seed = make_seed("奥特曼主題歌大全集 1970-2020", year=2001, instance="local", member_digest="")
    with closing(TmdbClient("demo", transport=httpx.MockTransport(handle), min_interval=0)) as t:
        facts, rows = recall(
            seed, local_facts=LocalPublicFactStore(), cache=None, bangumi_client=b, tmdb_client=t
        )
    assert facts.reason == "candidate" and b.calls == ["奥特曼", "ウルトラマン"]
    rows.append(dict(kind="work", id=test_album.wid(77), name="Ultraman Dawn", media="tv"))
    test_album.snapshot(tmp_path, extras=rows)
    path = tmp_path / "bindings.db"
    with closing(open_kb(tmp_path)) as db, closing(Bindings(path, db)) as store:
        graph, report = album.validate_publish(db)
        assert graph.ok and graph.max_closure <= 24 and report.total == 0
        assert album.expand_work_query(db, "Ultraman Dawn") == (test_album.wid(77),)
        song = Song("Demo")
        decision = album.resolve_album(facts, seed, [song], kb=db)
        assert decision.wid == "tmdb:tv:71"
        assert decision.wid in album.expand_work_query(db, "奥特曼")
        doc = album.make_member_doc("local", 1, "song", song, album_id=seed.album_id)
        store.update_with_album("local", [(doc, song, decision, 1)])
        enriched = store.enrich("local", [doc])
        assert enriched[0]["works"][0]["work_id"] == decision.wid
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
        rust.build_generation(server, [rust.doc("album", seed.album_id, name="Demo"), *enriched])


def test_unique_corroboration_and_tie():
    first = work("bangumi", 1, "星 空", year=1990)
    other = work("bangumi", 2, "星-空", year=2010)
    peer = work("tmdb", 3, "星空", year=2011)
    for year, expected in [(1990, "candidate"), (2012, "ambiguous")]:
        out = verify_l2(
            ["星空"],
            [
                ProviderResult("bangumi", (other, replace(first, year=year))),
                ProviderResult("tmdb", (peer,)),
            ],
        )
        assert out.reason == expected
        if expected == "candidate":
            assert out.public_ids["bangumi"] == "2"


def test_unique_literal_among_dictionary_aliases():
    first = work("bangumi", 1, "星 空")
    other = work("bangumi", 2, "Star Sky")
    out = verify_l2(
        ["星空", "Star Sky"],
        [ProviderResult("bangumi", (other, first))],
        canonical_name="星-空",
    )
    assert out.public_ids["bangumi"] == "1"
