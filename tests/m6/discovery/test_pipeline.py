"""End-to-end discovery pipeline: local-first L2, reviews, caching and failure handling."""

from __future__ import annotations

import json

from app.m5_kb.m6_discovery import (
    DiscoveryCache,
    DiscoveryVersions,
    LocalPublicFactStore,
    ProviderError,
    PublicWork,
    discover,
    make_cache_key,
)
from tests.m6.discovery._helpers import StubClient, make_seed, work_ultraman


def test_local_public_facts_are_used_before_any_outbound_client():
    local = LocalPublicFactStore.from_records(
        [
            {
                "provider": "bangumi",
                "id": "local-1",
                "names": ["奥特曼", "Ultraman"],
                "media": "TV",
                "year": 1996,
            }
        ]
    )
    stub = StubClient(error=AssertionError("provider must not be called"))
    facts = discover(
        make_seed("奥特曼 电视原声带", year=1996),
        local_facts=local,
        bangumi_client=stub,
        environ={},
    )
    assert facts.reason == "candidate"
    assert facts.canonical_name == "奥特曼"
    assert facts.media == "tv"
    assert dict(facts.public_ids) == {"bangumi": "local-1"}
    assert "l2:local" in facts.evidence
    assert stub.calls == []


def test_local_miss_falls_through_to_injected_providers():
    local = LocalPublicFactStore.from_records(
        [
            {
                "provider": "bangumi",
                "id": "other",
                "names": ["假面骑士"],
                "media": "TV",
                "year": 2000,
            }
        ]
    )
    stub = StubClient((work_ultraman("bangumi"),))
    facts = discover(
        make_seed("奥特曼 OST", year=1996),
        local_facts=local,
        bangumi_client=stub,
        environ={},
    )
    assert facts.reason == "candidate"
    assert dict(facts.public_ids) == {"bangumi": "fixture-1"}
    assert stub.calls == ["奥特曼"]


def test_cross_source_conflict_is_routed_to_review_not_guessed():
    bangumi = StubClient((work_ultraman("bangumi"),))
    tmdb = StubClient(
        (
            PublicWork(
                provider="tmdb",
                names=("奥特曼", "Ultraman"),
                media="tv",
                public_ids={"tmdb": "tmdb-1"},
                year=2004,
            ),
        )
    )
    facts = discover(
        make_seed("奥特曼 OST", year=1996),
        bangumi_client=bangumi,
        tmdb_client=tmdb,
        environ={},
    )
    assert facts.reason == "cross-source-conflict"
    assert facts.canonical_name == "奥特曼"
    assert dict(facts.public_ids) == {}
    assert "l2:conflict:year" in facts.evidence
    assert bangumi.calls == ["奥特曼"]
    assert tmdb.calls == ["奥特曼"]


def test_ambiguous_same_source_matches_are_routed_to_review():
    first = work_ultraman("bangumi")
    second = PublicWork(
        provider="bangumi",
        names=("奥特曼", "Ultraman"),
        media="tv",
        public_ids={"bangumi": "fixture-2"},
        year=1996,
    )
    facts = discover(
        make_seed("奥特曼 OST", year=1996),
        bangumi_client=StubClient((first, second)),
        environ={},
    )
    assert facts.reason == "ambiguous"
    assert facts.evidence[-1] == "l2:bangumi:ambiguous"
    assert dict(facts.public_ids) == {}


def test_type_conflict_between_sources_is_routed_to_review():
    bangumi = StubClient((work_ultraman("bangumi"),))
    tmdb = StubClient(
        (
            PublicWork(
                provider="tmdb",
                names=("奥特曼",),
                media="movie",
                public_ids={"tmdb": "tmdb-1"},
                year=1996,
            ),
        )
    )
    facts = discover(
        make_seed("奥特曼 OST", year=1996),
        bangumi_client=bangumi,
        tmdb_client=tmdb,
        environ={},
    )
    assert facts.reason == "cross-source-conflict"
    assert "l2:conflict:type" in facts.evidence


def test_seed_year_conflict_with_single_source_is_review():
    facts = discover(
        make_seed("奥特曼 OST", year=2004),
        bangumi_client=StubClient((work_ultraman("bangumi"),)),
        environ={},
    )
    assert facts.reason == "year-conflict"
    assert "l2:conflict:year" in facts.evidence


def test_ordinary_pop_and_packaging_only_albums_never_touch_providers():
    stub = StubClient(error=AssertionError("provider must not be called"))
    pop = discover(make_seed("扶摇 同名流行专辑"), bangumi_client=stub, environ={})
    assert pop.reason == "ambiguous-pop"
    assert stub.calls == []

    ordinary = discover(make_seed("合成夜曲"), bangumi_client=stub, environ={})
    assert ordinary.reason == "ordinary-pop"
    assert stub.calls == []

    packaging = discover(make_seed("假面骑士 CD-BOX"), bangumi_client=stub, environ={})
    assert packaging.reason == "series-root-only"
    assert stub.calls == []


def test_same_version_key_fetches_at_most_once_and_replays_cache(tmp_path):
    cache = DiscoveryCache(tmp_path / "discovery.sqlite")
    stub = StubClient((work_ultraman("bangumi"),))
    versions = DiscoveryVersions(
        rule_version="r1", dict_version="d1", source_version="s1", model="m1"
    )
    seed = make_seed("奥特曼 OST", year=1996)

    first = discover(seed, bangumi_client=stub, cache=cache, versions=versions)
    second = discover(seed, bangumi_client=stub, cache=cache, versions=versions)
    assert first.reason == "candidate"
    assert second.reason == "candidate"
    assert dict(first.public_ids) == dict(second.public_ids)
    assert stub.calls == ["奥特曼"]
    assert cache.count() == 2  # one L1 row + one L2/provider row

    # A new source version invalidates only the dependent L2 row; old rows remain.
    v2 = DiscoveryVersions(
        rule_version="r1", dict_version="d1", source_version="s2", model="m1"
    )
    third = discover(seed, bangumi_client=stub, cache=cache, versions=v2)
    assert third.reason == "candidate"
    assert stub.calls == ["奥特曼", "奥特曼"]
    assert cache.count() == 3
    old_l2 = make_cache_key("奥特曼", versions, layer="l2", provider="bangumi")
    new_l2 = make_cache_key("奥特曼", v2, layer="l2", provider="bangumi")
    assert cache.peek(old_l2)["outcome"] == "hit"
    assert cache.peek(old_l2)["source_version"] == "s1"
    assert cache.peek(new_l2)["outcome"] == "hit"
    assert cache.peek(new_l2)["source_version"] == "s2"
    old_payload = json.loads(cache.peek(old_l2)["result_json"])
    assert old_payload[0]["provider"] == "bangumi"
    cache.close()


def test_l2_miss_is_deduped_and_never_repeats_the_provider_call(tmp_path):
    cache = DiscoveryCache(tmp_path / "discovery.sqlite")
    stub = StubClient(())
    seed = make_seed("奥特曼 OST", year=1996)
    first = discover(seed, bangumi_client=stub, cache=cache, environ={})
    second = discover(seed, bangumi_client=stub, cache=cache, environ={})
    assert first.reason == second.reason == "no-match"
    assert stub.calls == ["奥特曼"]
    assert cache.count() == 2  # L1 + miss row
    cache.close()


def test_network_failure_is_cached_with_retry_at_and_retried_later(tmp_path):
    now = [100.0]
    cache = DiscoveryCache(
        tmp_path / "discovery.sqlite",
        clock=lambda: now[0],
        sleep=lambda seconds: now.__setitem__(0, now[0] + seconds),
        retry_after=5.0,
    )
    calls = []

    def works(name: str):
        calls.append(name)
        if len(calls) == 1:
            raise ProviderError("network")
        return (work_ultraman("bangumi"),)

    stub = StubClient(works)
    seed = make_seed("奥特曼 OST", year=1996)

    first = discover(seed, bangumi_client=stub, cache=cache, environ={})
    assert first.reason == "network-error"
    assert "l2:error:network" in first.evidence

    # Before retry_at the failure is served from cache and no request is made.
    second = discover(seed, bangumi_client=stub, cache=cache, environ={})
    assert second.reason == "network-error"
    assert calls == ["奥特曼"]

    # After retry_at the provider is retried and can become a permanent hit.
    now[0] += 6.0
    third = discover(seed, bangumi_client=stub, cache=cache, environ={})
    assert third.reason == "candidate"
    assert calls == ["奥特曼", "奥特曼"]
    fourth = discover(seed, bangumi_client=stub, cache=cache, environ={})
    assert fourth.reason == "candidate"
    assert calls == ["奥特曼", "奥特曼"]
    cache.close()


def test_unlisted_child_uses_exact_external_identity_and_local_parent():
    root = PublicWork(provider="tmdb", names=("假面骑士",), media="tv", public_ids={"tmdb": "1"})
    local = LocalPublicFactStore([root])
    child = PublicWork(
        provider="tmdb",
        names=("假面骑士电王", "仮面ライダー電王"),
        media="tv",
        public_ids={"tmdb": "2"},
    )
    stub = StubClient((child,))
    facts = discover(
        make_seed("假面骑士电王 主題歌"), local_facts=local, tmdb_client=stub, environ={}
    )
    assert stub.calls == ["假面骑士电王"]
    assert facts.parent_wid == "tmdb:tv:1"
    assert facts.verified_names == child.names
    for title in ("私库 新作 电视剧原声带", "New World BEST", "New World CD-BOX"):
        discover(make_seed(title), local_facts=local, tmdb_client=stub, environ={})
    assert stub.calls == ["假面骑士电王"]
