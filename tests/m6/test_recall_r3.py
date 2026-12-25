"""Public synthetic recall and offline publication checks."""

from contextlib import closing
from dataclasses import replace

import httpx
import pytest

from app.m5_kb import m6_album as album
from app.m5_kb.build import open_kb
from app.m5_kb.m6_discovery import DiscoveryCache, LocalPublicFactStore, TmdbClient, analyze_l1
from app.m5_kb.m6_discovery.recall import MediaBangumiClient, recall
from app.m5_kb.match import Song
from tests.m6.album.test_album import snapshot, wid
from tests.m6.discovery._helpers import make_seed, StubClient


@pytest.mark.parametrize(
    ("raw", "core"),
    [
        ("TVドラマ「仮面ライダージオウ」主題歌「星」", "仮面ライダージオウ"),
        ("假面骑士时王主题曲合集 第2卷", "假面骑士时王"),
        ("映画『ウルトラマンミライ』劇伴音楽集 Vol.2 Disc 1", "ウルトラマンミライ"),
        ("オリジナル・サントラ 仮面ライダー電王", "仮面ライダー電王"),
        ("游戏《月之岛》原声音乐专辑", "月之岛"),
        ("星光 (电视剧《星之城》主题曲)", "星之城"),
        ("TV Anime Sky Garden (Special Edition) Original Television Soundtrack", "Sky Garden"),
        ("劇場版「夜の森」全曲集", "夜の森"),
        ("アニメ「夜の森」BGM集", "夜の森"),
    ],
)
def test_structural_title(raw, core):
    result = analyze_l1(raw)
    assert result.ok and result.cleaned_name == core and result.soundtrack_evidence
    assert album.classify_album_title(raw) == (core, result.shells_removed, None)


@pytest.mark.parametrize(
    "raw",
    [
        "unknown OST",
        "X OST",
        "Sky Garden BEST",
        "Sky Garden Single",
        "Sky Garden",
        "Sky Garden CD-BOX",
        "私人目录 新作 OST",
        "fixture.flac OST",
        "id:123 OST",
        "a@b.test OST",
        "555-123-4567 OST",
        "folder/file OST",
        "https://example.org OST",
    ],
)
def test_no_private_or_pop_search(raw):
    client = StubClient(error=AssertionError("unexpected request"))
    facts, rows = recall(
        make_seed(raw),
        local_facts=LocalPublicFactStore(),
        cache=None,
        bangumi_client=client,
        tmdb_client=client,
    )
    assert not rows and not facts.public_ids and not client.calls


@pytest.mark.parametrize("tmdb", [True, False])
def test_public_lookup_to_strict_snapshot(tmp_path, tmdb, monkeypatch):
    calls = []

    def handle(request):
        calls.append(request.url.path)
        if request.url.path == "/v0/search/subjects":
            return httpx.Response(
                200,
                json={
                    "data": []
                    if tmdb
                    else [dict(id=77, name="ソラノニワ", name_cn="天空花园", type=4, date="1996")]
                },
            )
        if request.url.path == "/3/search/multi":
            assert request.url.params["query"] == "天空花园"
            return httpx.Response(
                200,
                json={
                    "results": [
                        dict(
                            media_type="movie",
                            id=77,
                            title="天空花园",
                            original_title="ソラノニワ",
                            release_date="1996",
                        )
                    ]
                    if tmdb
                    else []
                },
            )
        if request.url.path == "/3/movie/77":
            return httpx.Response(
                200,
                json=dict(
                    id=77,
                    belongs_to_collection=dict(id=88, name="合成花园"),
                    translations={
                        "translations": [dict(iso_639_1="en", data=dict(title="Sky Garden"))]
                    },
                ),
            )
        assert request.url.path == "/v0/subjects/77/subjects"
        return httpx.Response(200, json=[dict(id=88, name="合成花园", type=4, relation="主线故事")])

    monkeypatch.setattr(
        "app.m5_kb.m6_discovery.pipeline.L3Adapter", lambda *a, **kw: pytest.fail("AI")
    )
    options = dict(transport=httpx.MockTransport(handle), min_interval=0)
    seed = make_seed("天空花园 主题曲合集", member_digest="")
    with (
        closing(DiscoveryCache(tmp_path / "cache.db")) as cache,
        closing(MediaBangumiClient(**options)) as b,
        closing(TmdbClient("fixture", **options)) as t,
    ):
        kwargs = dict(
            local_facts=LocalPublicFactStore(), cache=cache, bangumi_client=b, tmdb_client=t
        )
        facts, rows = recall(seed, **kwargs)
        assert recall(seed, **kwargs) == (facts, rows)
        assert len(calls) == 3 and facts.parent and rows[0]["year"] == 1996
    snapshot(tmp_path, extras=rows)
    with closing(open_kb(tmp_path)) as db:
        decision = album.resolve_album(facts, seed, [Song("Demo")], kb=db)
        assert decision.wid == rows[0]["id"]
        assert not album.resolve_album(
            facts, replace(seed, public_title="天空花园"), [Song("Demo")], kb=db
        ).wid
        for query in (
            "天空花園",
            "tiankonghuayuan",
            "soranoniwa",
            *(["Sky Garden"] if tmdb else []),
        ):
            assert album.expand_work_query(db, query) == (decision.wid,)
        assert decision.wid in album.expand_work_query(db, "合成花园")
        assert album.validate_publish(db)[1].total == 0


def test_inferred_decade_volumes_and_child_isolation(tmp_path):
    snapshot(
        tmp_path,
        extras=[
            dict(kind="work", id=wid(i), media="tv", name=f"Ultraman Sky {i}", year=1980 + i)
            for i in range(10, 31)
        ],
    )
    with closing(open_kb(tmp_path)) as db:
        graph, report = album.validate_publish(db)
        assert graph.ok and graph.max_closure <= 24 and not report.total
        assert len(album.expand_work_query(db, "奥特曼")) > 1
        assert album.expand_work_query(db, "Ultraman Sky 12") == (wid(12),)
        assert album.series_parents_from_db(db)[wid(12)].startswith("series:")


def test_missing_root_and_real_batch(tmp_path, monkeypatch):
    from app.m5_kb.bindings import Bindings
    from tests.m4.e2e import e2e_support as rust
    from tests.m6.album import test_album

    monkeypatch.delitem(test_album.NAMES, 4)
    snapshot(
        tmp_path,
        extras=[
            dict(kind="work", id=wid(71), media="tv", name="ウルトラマンミライ"),
            dict(kind="alias", id=wid(71), name="奥特曼未来", verified=True),
        ],
    )
    path = tmp_path / "bindings.db"
    with closing(open_kb(tmp_path)) as db, closing(Bindings(path, db)) as store:
        for root in ("奥特曼", "Ultraman", "ウルトラマン", "aoteman", "urutoraman"):
            assert wid(71) in album.expand_work_query(db, root)
        assert album.expand_work_query(db, "urutoramanmirai") == (wid(71),)
        song = Song("Demo")
        seed = make_seed("奥特曼未来 OST", instance="local", member_digest="")
        facts = replace(
            test_album.facts(2),
            canonical_name="奥特曼未来",
            verified_names=("奥特曼未来",),
            public_ids={"bangumi": "71"},
        )
        decision = album.resolve_album(facts, seed, [song], kb=db)
        assert decision.wid == wid(71)
        doc = album.make_member_doc("local", 1, "song", song, album_id=seed.album_id)
        store.update_with_album("local", [(doc, song, decision, 1)])
        enriched = store.enrich("local", [doc])
        assert enriched[0]["works"][0]["work_id"] == wid(71)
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


def test_no_ai_after_cached_miss(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unexpected AI fallback")

    monkeypatch.setattr("app.m5_kb.m6_discovery.pipeline.L3Adapter", forbidden)
    client = StubClient()
    with closing(DiscoveryCache(tmp_path / "negative.db")) as cache:
        for _ in range(2):
            facts, rows = recall(
                make_seed("TVドラマ『星の庭』オリジナル・サウンドトラック 2"),
                cache=cache,
                bangumi_client=client,
                tmdb_client=None,
                local_facts=LocalPublicFactStore(),
            )
            assert facts.reason == "no-match" and not rows
        assert client.calls == ["星の庭"]
        assert [row["layer"] for row in cache.rows()] == ["l2"]
