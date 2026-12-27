"""Alias planning and catalog integration without a running Rust service."""

import json
import time
from contextlib import closing

import pytest
from edge_uds import FakeSidecar
from edge_world import CREDS, Upstream, World, edge_client, make_settings, song_row

from app.catalog_models import SearchRequest, SongProjection, StaticFilters
from app.m4_edge import TantivySidecarBackend
from app.m4_edge.catalog import Session
from app.query_aliases import WorkIndex, short_names
from app.query_work import QueryBudget, query_deadline
from tests.m5.t21 import conftest as kb_fixtures

snapshot = kb_fixtures.snapshot


@pytest.mark.parametrize(("title", "alias", "count"), [
    ("We Are the World", "四海一家", 11),
    ("The Sound of Silence", "寂静之声", 5),
    ("一生所爱", "大话西游", 5),
    ("My Heart Will Go On", "泰坦尼克号", 5),
])
def test_catalog_binds_each_version(tmp_path, title, alias, count):
    backend = TantivySidecarBackend(make_settings(tmp_path, FakeSidecar(tmp_path)))
    try:
        session = Session(backend, "stage", "tx")
        session.upsert_songs([SongProjection(f"s{i}", title, album_id=f"a{i}", library_id=1)
                              for i in range(count)])
        session.reconcile()
        with backend.db() as db:
            rows = [json.loads(row[0]) for row in db.execute("SELECT data FROM docs")]
        assert len(rows) == count
        assert all(alias in row["aliases"] for row in rows)
    finally:
        backend.close()


@pytest.mark.parametrize(("query", "target"), [
    ("高达00", "机动战士高达00"), ("高达独角兽", "机动战士高达UC"),
    ("闪光的哈萨维", "机动战士高达 闪光的哈萨维"),
    ("高达seed", "机动战士高达SEED"), ("FF10", "FINAL FANTASY X"),
    ("最终幻想16", "FINAL FANTASY XVI"), ("真女神转生3", "真・女神転生III"),
    ("P5", "ペルソナ5"), ("闪之轨迹", "英雄传说 闪之轨迹"),
    ("八方旅人", "OCTOPATH TRAVELER"), ("ゼノブレイド", "异度之刃"),
    ("神奇宝贝", "宝可梦"), ("钢炼", "钢之炼金术师"), ("鬼灭", "鬼灭之刃"),
])
def test_rules_without_snapshot(query, target):
    from app.query_aliases import work_queries

    assert target in work_queries(query)


def test_kind_scoped_plan_and_hot_reload(tmp_path):
    path = tmp_path / "custom.json"
    path.write_text("{}")
    backend = TantivySidecarBackend(make_settings(tmp_path, FakeSidecar(tmp_path),
                                                  custom_aliases_path=str(path)))
    try:
        def plan(term, *kinds):
            return backend.expander.plan(term, kinds or ("artist", "album", "song"))

        assert ("We Are the World", "song") in plan("四海一家")
        assert ("四海一家", "song") in plan("We Are the World")
        assert ("The Sound of Silence", "song") in plan("寂静之声")
        assert ("机动战士高达00", "song") in plan("高达00")
        seed = plan("高达seed")
        assert ("机动战士高达SEED", "song") in seed
        assert ("INVOKE", "song") not in seed
        assert ("Realize", "song") not in seed
        assert ("一生所爱", "song") in plan("大话西游")
        assert not plan("高达seed", "artist", "album")
        assert not plan("INVOKE")
        assert not plan("高达")
        assert not plan("新译名")
        path.write_text(json.dumps({"artists": {"Singer": ["新译名"]},
                                    "albums": {"Album": ["新译名"]},
                                    "song_queries": {"新译名": ["One", "Two", "Three"]}}))
        assert len(plan("新译名")) == 4
        assert ("新译名", "artist") in plan("Singer")
        assert ("Album", "album") in plan("新译名", "album")
        assert plan("新译名", "song") == [("One", "song"), ("Two", "song"), ("Three", "song")]
        path.write_text("broken")
        assert ("新译名", "album") in plan("Album")
    finally:
        backend.close()


@pytest.mark.parametrize(("name", "short"), [
    ("机动战士高达00", "高达00"),
    ("机动战士高达UC", "高达UC"),
    ("機動戦士ガンダムSEED", "高达SEED"),
    ("幸运☆星", "幸运星"),
    ("摇曳露营△", "摇曳露营"),
    ("暗喻幻想：ReFantazio", "暗喻幻想"),
    ("七大罪：默示录的四骑士", "默示录的四骑士"),
    ("英雄传说 零之轨迹 Evolution", "零之轨迹"),
    ("真・女神転生V", "真女神转生5"),
    ("FINAL FANTASY XVI", "最终幻想16"),
    ("山海奇谭 第三季", "山海奇谭"),
    ("星辰物语 オリジナル・サウンドトラック", "星辰物语"),
])
def test_work_aliases(name, short):
    assert short in short_names(name)
    assert not {"高达", "轨迹", "星", "FINAL"}.intersection(short_names(name))


def test_no_short_or_ambiguous_subtitle(tmp_path, snapshot):
    titles = ["机动战士高达", "英雄传说 星", "银河故事：共同的篇章", "深海物语：共同的篇章"]
    snapshot([{"kind": "work", "id": f"tmdb:tv:{i}", "name": name, "media": "tv"}
              for i, name in enumerate(titles, 1)])
    index = WorkIndex(tmp_path)
    assert not any(index.lookup(q) for q in ("高达", "星", "共同的篇章"))


def test_snapshot_index_reload_and_collision(tmp_path, snapshot):
    index = WorkIndex(tmp_path)
    assert not index.lookup("星海远征")
    work = dict(kind="work", id="tmdb:tv:1", name="远方之歌：银河尽头", media="anime")
    alias = dict(kind="alias", id=work["id"], name="星☆海远征", locale="zh")
    snapshot([work, alias])
    assert index.lookup("星海远征") == work["name"]
    assert index.lookup("银河尽头") == work["name"]
    (tmp_path / "CURRENT").write_text("invalid")
    assert not index.lookup("银河尽头")
    snapshot([work, alias, work | dict(id="tmdb:tv:2", name="星球之夜：银河尽头")])
    assert not index.lookup("银河尽头")
    assert index.lookup("星球之夜") == "星球之夜：银河尽头"


def test_custom_ambiguous_targets_and_builtin_cap(tmp_path):
    backend = TantivySidecarBackend(make_settings(tmp_path, FakeSidecar(tmp_path)))
    try:
        session = Session(backend, "stage", "tx")
        session.upsert_songs([SongProjection(f"s{i:02}", "We Are the World", library_id=1)
                              for i in reversed(range(66))])
        custom = tmp_path / "custom.json"
        custom.write_text(json.dumps({
            "songs": {"We Are the World": ["自定义译名"]},
            "song_queries": {"自定义作品": ["We Are the World"]},
        }))
        session.reconcile(custom)
        with backend.db() as db:
            rows = {key: json.loads(data)["aliases"]
                    for key, data in db.execute("SELECT id,data FROM docs")}
        assert sorted(k for k, v in rows.items() if "四海一家" in v) == [
            f"s{i:02}" for i in range(64)
        ]
        assert all(not {"自定义译名", "自定义作品"}.intersection(v) for v in rows.values())
    finally:
        backend.close()


class StrictSidecar(FakeSidecar):
    """The UDS peer rejects overlapping leases, repeated search and foreign rank indices."""

    def __init__(self, root, primary, fault=None):
        super().__init__(root)
        self.primary = primary
        self.fault = fault
        self.results = {}
        self.current = None
        self.used = {}
        self.conflicts = []
        self.ranked = set()
        self.serial = 0
        self.primary_cut = []

    def add(self, q, *ids, lane="literal", kind="song", library=1, **kwargs):
        for ident in ids:
            self.hit(kind, ident, library, lane=lane, **kwargs)
            item = self.hits.pop()
            item["mask"] = {"work_kb": 32, "typo": 8}.get(lane, 1)
            self.results.setdefault(q, []).append(item)

    def _reply(self, frame):
        route, body = frame.target, frame.search
        lease = body.get("lease")
        base = {"rid": frame.rid, "v": 1}

        def reject():
            self.conflicts.append(route)
            return 409, dict(base, error="conflict"), None

        if route == "/v1/acquire":
            if self.current:
                return reject()
            self.serial += 1
            self.current = f"lease-{self.serial}"
            self.identity = dict(gen="gen-1", rev=1, seq=1)
            if self.serial == 1 and self.fault in self.identity:
                self.identity[self.fault] = "gen-2" if self.fault == "gen" else 2
            return 200, dict(base, lease=self.current, ttl_ms=2000, **self.identity), None
        if lease and lease != self.current:
            return reject()
        if route == "/v1/search":
            if lease in self.used:
                return reject()
            q = self.used[lease] = body["q"]
            hits = self.results.get(q, [])[:body["limit"]]
            cut = self.primary_cut if q == self.primary else []
            if q != self.primary:
                if self.fault == "error":
                    return 503, dict(base, error="unready"), None
                if self.fault == "slow":
                    time.sleep(0.13)
                if self.fault == "soft":
                    cut = ["soft"]
            return 200, dict(base, hits=hits, cut=cut, **self.identity), None
        if route == "/v1/rank":
            order = [row["hit"] for row in body["accepted"]]
            if (self.used.get(lease) != self.primary or lease in self.ranked
                    or any(i >= len(self.results.get(self.primary, ())) for i in order)):
                return reject()
            self.ranked.add(lease)
            return 200, dict(base, order=order, folded=[]), None
        if route == "/v1/release":
            self.current = None
        return super()._reply(frame)

    def assert_closed(self):
        assert not self.conflicts and self.current is None
        assert 1 <= len(self.used) == self.serial <= 5
        assert len(self.frames_for("/v1/release")) == self.serial
        assert len(self.frames_for("/v1/search")) == self.serial


def test_double_search_really_conflicts(tmp_path):
    with StrictSidecar(tmp_path, "普通查询") as peer, closing(
        TantivySidecarBackend(make_settings(tmp_path, peer))
    ) as backend:
        result = backend.search_candidates(SearchRequest(peer.primary, (1,)))
        body = peer.frames_for("/v1/search")[0].json
        with pytest.raises(ValueError, match="Sidecar rejected"):
            backend.query.call("search", **{k: v for k, v in body.items()
                                            if k not in ("v", "rid", "budget_ms")})
        assert peer.conflicts == ["/v1/search"]
        backend.release(result)


@pytest.mark.parametrize(("term", "expanded", "count"), [
    ("四海一家", "We Are the World", 11),
    ("寂静之声", "The Sound of Silence", 5),
    ("高达00", "机动战士高达00", 9),
    ("八方旅人", "OCTOPATH TRAVELER", 2),
    ("最终幻想10", "FINAL FANTASY X", 2),
    ("摇曳露营", "ゆるキャン△", 2),
    ("暗喻幻想", "暗喻幻想：ReFantazio", 2),
    ("零之轨迹", "英雄传说 零之轨迹", 2),
])
def test_real_search_with_strict_leases(tmp_path, term, expanded, count):
    with StrictSidecar(tmp_path, term) as peer, closing(
        TantivySidecarBackend(make_settings(tmp_path, peer))
    ) as backend:
        ids = [f"s{i}" for i in range(count)]
        peer.add(expanded, *ids, lane="literal" if count in (5, 11) else "work_kb")
        peer.add(expanded, "denied", library=2)
        peer.add(expanded, "noise", lane="typo")
        request = SearchRequest(term, (1,), restrict_ids=frozenset([*ids, "noise"]),
                                static_filters=StaticFilters(years=(2020, 2021)))
        result = backend.search_candidates(request)
        assert [hit.entity_id for hit in result.hits] == ids
        ranked = backend.rank(result, [(i, (0,), False) for i in reversed(range(count))])
        assert [ref.upstream_id for ref in ranked.ids] == ids
        assert peer.frames_for("/v1/rank")[0].json["accepted"] == []
        for frame in peer.frames_for("/v1/search"):
            assert frame.json["libraries"] == ["1"]
            assert frame.json["filters"] == dict(ids=sorted(request.restrict_ids), genres=[],
                                                  year_min=2020, year_max=2021)
            if frame.json["q"] != term:
                assert frame.json["kinds"] == ["song"]
        backend.release(result)
        peer.assert_closed()


@pytest.mark.parametrize("fault", ["gen", "rev", "seq", "soft", "error", "slow"])
def test_isolated_failure_keeps_primary(tmp_path, fault):
    with StrictSidecar(tmp_path, "高达00", fault) as peer, closing(
        TantivySidecarBackend(make_settings(tmp_path, peer))
    ) as backend:
        peer.add("机动战士高达00", "discard")
        peer.add(peer.primary, "keep")
        peer.primary_cut = ["forms"]
        result = backend.search_candidates(SearchRequest(peer.primary, (1,)))
        assert [h.entity_id for h in result.hits] == ["keep"]
        assert backend.snapshot(result).cut == {"forms"} and result.truncated
        assert backend.rank(result, [(0, (0,), False)]).ids[0].upstream_id == "keep"
        assert "机动战士高达00" in peer.used.values()
        assert not backend.breaker.failures
        backend.release(result)
        peer.assert_closed()


@pytest.mark.parametrize("case", ["ordinary", "budget", "deadline"])
def test_unexpanded_request_has_no_extra_rpc(tmp_path, case):
    term = "普通查询" if case == "ordinary" else "高达00"
    with StrictSidecar(tmp_path, term) as peer, closing(
        TantivySidecarBackend(make_settings(tmp_path, peer))
    ) as backend:
        peer.add(term, "keep")
        budget = QueryBudget(soft_ms=0) if case == "budget" else None
        token = query_deadline.set(time.monotonic() + 0.20 if case == "deadline" else None)
        try:
            result = backend.search_ids(SearchRequest(term, (1,)), budget=budget)
        finally:
            query_deadline.reset(token)
        assert [h.entity_id for h in result.hits] == ["keep"]
        assert [frame.target for frame in peer.frames] == [
            "/v1/acquire", "/v1/search", "/v1/release",
        ]
        peer.assert_closed()


@pytest.mark.parametrize("native", [True, False])
async def test_seed_authorized_hydration_and_rank(tmp_path, monkeypatch, native):
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    titles = ["高达seed", "INVOKE", "あんなに一緒だったのに", "Realize", "random seed"]
    rows = [song_row(f"s{i}", title=title) for i, title in enumerate(titles)]
    upstream = Upstream(World(rows={"song": rows}))
    with StrictSidecar(tmp_path, "高达seed") as peer:
        peer.add(peer.primary, "s4", lane="typo")
        peer.add(peer.primary, "s0")
        peer.add("INVOKE", "s1", "s0")
        peer.add("あんなに一緒だったのに", "s2", "s1")
        peer.add("Realize", "s3")
        peer.add("机动战士高达SEED", "s2", lane="work_kb")
        peer.add("INVOKE", "s9", library=2)
        async with edge_client(tmp_path, peer, upstream) as (client, _):
            if native:
                response = await client.get("/api/song", params={
                    "title": peer.primary, "_start": 0, "_end": 10, "library_id": "1",
                })
                rendered = response.json()
            else:
                response = await client.get("/rest/search3.view", params={
                    **CREDS, "query": peer.primary, "f": "json", "songCount": 10,
                })
                rendered = response.json()["subsonic-response"]["searchResult3"]["song"]
        assert [row["title"] for row in rendered] == titles
        assert all(row["playCount"] == 7 for row in rendered)
        assert len(peer.frames_for("/v1/check")) == 1
        assert peer.serial == 5
        assert sorted(row["hit"] for row in peer.frames_for("/v1/rank")[0].json["accepted"]) == [0, 1]
        peer.assert_closed()


def test_environment_snapshot_and_version_pin(tmp_path, snapshot, monkeypatch):
    work = dict(kind="work", id="tmdb:tv:1", name="星海远征：银河尽头", media="anime")
    alias = dict(kind="alias", id=work["id"], name="未来物语☆", locale="zh")
    snapshot([work, alias])
    monkeypatch.setenv("WORK_KB_SNAPSHOT_DIR", str(tmp_path))
    monkeypatch.delenv("WORK_KB_VERSION", raising=False)
    with StrictSidecar(tmp_path, "未来物语") as peer, closing(
        TantivySidecarBackend(make_settings(tmp_path, peer))
    ) as backend:
        peer.add(work["name"], "dynamic", lane="work_kb")
        deadline = time.monotonic() + 3
        while not backend.expander.plan(peer.primary, ["song"]) and time.monotonic() < deadline:
            time.sleep(0.005)
        result = backend.search_ids(SearchRequest(peer.primary, (1,)))
        assert [h.entity_id for h in result.hits] == ["dynamic"]
        peer.assert_closed()
    version = json.loads((tmp_path / "CURRENT").read_text())["kb_version"]
    monkeypatch.setenv("WORK_KB_VERSION", version)
    assert WorkIndex().lookup("银河尽头") == work["name"]
    monkeypatch.setenv("WORK_KB_VERSION", "0" * 64)
    assert WorkIndex().lookup("银河尽头") is None


def test_environment_aliases_keep_kinds_and_proof_ownership(tmp_path, monkeypatch):
    path = tmp_path / "custom.json"
    path.write_text(json.dumps({
        "artists": {"Singer": ["新译名"]}, "albums": {"Album": ["新译名"]},
        "songs": {"Song": ["新译名"]}, "song_queries": {"新译名": ["Theme"]},
    }))
    monkeypatch.setenv("CUSTOM_ALIASES_PATH", str(path))
    with StrictSidecar(tmp_path, "新译名") as peer, closing(
        TantivySidecarBackend(make_settings(tmp_path, peer))
    ) as backend:
        peer.add("Singer", "same", kind="artist", role="artist")
        peer.add("Album", "same", kind="album")
        peer.add("Song", "same")
        peer.add("Theme", "other", role="album", relation="a2",
                 related={"kind": "album", "id": "a2"})
        result = backend.search_candidates(SearchRequest(peer.primary, (1,)))
        assert {(h.kind, h.entity_id) for h in result.hits} == {
            ("song", "same"), ("artist", "same"), ("album", "same"), ("song", "other"),
        }
        accepted = [(i, () if h.entity_id == "other" else (0,), False)
                    for i, h in enumerate(result.hits)]
        ranked = backend.rank(result, accepted)
        assert [r.upstream_id for r in ranked.ids] == ["same"] * 3
        backend.release(result)
        peer.assert_closed()


@pytest.mark.parametrize(("full", "short"), [
    ("剧场版「风之物语」！", "风之物语"), ("映画 星海远征 SEASON 2", "星海远征"),
    ("电影 星海远征 Original Soundtrack", "星海远征"), ("新世纪星海远征 Reload", "星海远征"),
    ("英雄伝説 星海远征 MEMORIAL EDITION", "星海远征"),
    ("名侦探星海远征 Vengeance", "星海远征"), ("星海远征 リロード", "星海远征"),
    ("星海远征XVI", "星海远征16"), ("星海远征1", "星海远征I"),
    ("DESERT: A Story", "DESERT"), ("机动战士高达NT", "高达NT"),
    ("機動戦士ガンダムAGE", "高达AGE"),
])
def test_general_title_forms(full, short):
    assert short in short_names(full)
    assert "ABC" not in short_names("ABC: 新世界")
    assert "新世界" not in short_names("星海远征：新世界")


def test_limit_never_displaces_primary_or_duplicates_an_id(tmp_path):
    with StrictSidecar(tmp_path, "四海一家") as peer, closing(
        TantivySidecarBackend(make_settings(tmp_path, peer))
    ) as backend:
        peer.add(peer.primary, "weak", "promoted", lane="typo")
        peer.add(peer.primary, "exact")
        peer.add("We Are the World", "added", "overflow", "promoted", "exact")
        result = backend.search_candidates(SearchRequest(peer.primary, (1,), limit=4))
        assert [h.entity_id for h in result.hits] == ["exact", "added", "promoted", "weak"]
        ranked = backend.rank(result, [(i, (0,), False) for i in range(4)])
        assert [ref.upstream_id for ref in ranked.ids] == ["exact", "added", "promoted", "weak"]
        assert [r["hit"] for r in peer.frames_for("/v1/rank")[0].json["accepted"]] == [2, 0]
        backend.release(result)
        peer.assert_closed()


@pytest.mark.parametrize(("spent_ms", "extra_ms", "primary_ms", "fault"), [
    (52, 25, 25, None),  # The 48 ms left cannot fund both searches.
    (20, 25, 56, None),  # The primary fits on its own.
    (20, 81, 25, "extra_timeout"),
    (20, 25, 81, "primary_budget"),
    (20, 25, 25, "primary_timeout"),
    (20, 25, 25, "cancel"),
])
def test_extension_budget_keeps_completed_primary(
    tmp_path, monkeypatch, spent_ms, extra_ms, primary_ms, fault
):
    from edge_uds import Clock, Frame

    clock = Clock()
    monkeypatch.setattr(time, "monotonic", clock)
    budget = QueryBudget(clock=clock)
    peer = StrictSidecar(tmp_path, "四海一家")
    peer.add(peer.primary, "keep")
    peer.add("We Are the World", "extra")

    def call(route, *, end, **params):
        if end <= clock():
            raise TimeoutError
        frame = Frame("POST", f"/v1/{route}", (), b"", params, "0" * 32, None, clock())
        peer.frames.append(frame)
        status, reply, _ = peer._reply(frame)
        assert status == 200
        if route == "search":
            primary = params["q"] == peer.primary
            clock.advance((primary_ms if primary else extra_ms) / 1000)
            if primary and fault == "cancel":
                budget.cancel_event.set()
            if clock() >= end or (primary and fault == "primary_timeout"):
                raise TimeoutError
        return reply

    with closing(TantivySidecarBackend(make_settings(tmp_path, peer))) as backend:
        monkeypatch.setattr(backend.query, "call", call)
        clock.advance(spent_ms / 1000)
        result = backend.search_candidates(SearchRequest(peer.primary, (1,)), budget=budget)
        if fault in ("primary_budget", "primary_timeout", "cancel"):
            assert result.stop_reason == "unavailable" and not result.hits
        else:
            assert result.stop_reason == "complete", (peer.used, result)
            assert [h.entity_id for h in result.hits] == ["keep"]
            assert backend.rank(result, [(0, (0,), False)]).ids[0].upstream_id == "keep"
            backend.release(result)
        assert peer.serial == (1 if spent_ms == 52 else 2)
        assert not backend.pending
        peer.assert_closed()


@pytest.mark.parametrize("prefix", ["高达", "高達 ", "Gundam ", "ガンダム"])
def test_t33_multiword_work_suffix(prefix):
    from app.query_aliases import QueryExpander

    plan = QueryExpander(None, None, None).plan(prefix + "seed   freedom", ("song",))
    assert all("SEEDFREEDOM" not in name for name, _ in plan)
    assert ("机动战士高达SEED FREEDOM", "song") in plan
    assert ("機動戦士ガンダムSEED FREEDOM", "song") in plan
    if prefix != "Gundam ":
        assert ("Gundam SEED FREEDOM", "song") in plan


def test_t33_authoritative_work_before_fallback(tmp_path, snapshot):
    from types import SimpleNamespace

    from app.query_aliases import QueryExpander

    title = "Mobile Suit Gundam SEED"
    snapshot([dict(kind="work", id="tmdb:tv:1", name=title, media="anime"),
              dict(kind="alias", id="tmdb:tv:1", name="高达SEED", verified=True)])
    expander = QueryExpander(SimpleNamespace(work_kb_snapshot_dir=tmp_path), None, None)
    for query in ("高达seed", "高达 seed"):
        plan = expander.plan(query, ("song",))
        assert plan[0] == (title, "song")
        assert not {"Realize", "INVOKE", "あんなに一緒だったのに"} & {n for n, _ in plan}
    for term in ("大话西游", "泰坦尼克号", "黑神话悟空", "拔剑神曲", "四海一家"):
        assert expander.plan(term, ("song",))
    assert ("Linkin Park", "artist") in expander.plan("林肯公园", ("artist",))


def test_t33_ambiguous_theme_not_bound_to_catalog(tmp_path):
    with closing(TantivySidecarBackend(make_settings(tmp_path, FakeSidecar(tmp_path)))) as backend:
        session = Session(backend, "stage", "tx")
        session.upsert_songs([SongProjection("s1", "Realize", album_id="a", library_id=1)])
        session.reconcile()
        with backend.db() as db:
            doc = json.loads(db.execute("SELECT data FROM docs").fetchone()[0])
            assert "高达SEED" not in doc["aliases"]


def test_t33_english_parent_and_derived_collision(tmp_path, snapshot):
    from types import SimpleNamespace

    from app.query_aliases import QueryExpander

    title = "Mobile Suit Gundam SEED"
    snapshot([dict(kind="work", id="tmdb:tv:1", name=title, media="anime"),
              dict(kind="work", id="tmdb:tv:2", name="Cloud Journey", media="anime"),
              dict(kind="work", id="tmdb:tv:3", name="Cloud Journey Season 2", media="anime")])
    expander = QueryExpander(SimpleNamespace(work_kb_snapshot_dir=tmp_path), None, None)
    assert expander.index.lookup("Cloud Journey") == "Cloud Journey"
    assert expander.plan("高达 seed", ("song",))[0] == (title, "song")


def test_t33_invoke_not_bound_to_seed_catalog(tmp_path):
    with closing(TantivySidecarBackend(make_settings(tmp_path, FakeSidecar(tmp_path)))) as backend:
        session = Session(backend, "stage", "tx")
        session.upsert_songs([SongProjection("s1", "INVOKE", album_id="a", library_id=1)])
        session.reconcile()
        with backend.db() as db:
            doc = json.loads(db.execute("SELECT data FROM docs").fetchone()[0])
            assert "高达SEED" not in doc["aliases"]
