"""L2 verification: exact unique names, type/year conflicts and ambiguity review."""

from __future__ import annotations

import json

import pytest

from app.m5_kb.m6_discovery import (
    LocalPublicFactStore,
    ProviderResult,
    PublicWork,
    media_category,
    verify_l2,
)
from tests.m6.discovery._helpers import work_ultraman


def test_public_work_drops_unsafe_and_oversized_names():
    work = PublicWork(
        provider="bangumi",
        names=(
            "奥特曼",
            "http://example.invalid/album",
            "user@example.invalid",
            "A" * 300,
            "",
            "Ultraman",
            "奥特曼",
        ),
        media=" TV ",
        public_ids={"bangumi": 12, "empty": ""},
        year="1996",
        source_version="fixture",
    )
    assert work.names == ("奥特曼", "Ultraman")
    assert work.media == "tv"
    assert dict(work.public_ids) == {"bangumi": "12"}
    assert work.year == 1996
    assert work.id == "12"
    roundtrip = PublicWork.from_dict(work.to_dict())
    assert roundtrip == work


def test_exact_unique_match_yields_candidate():
    work = work_ultraman("bangumi")
    outcome = verify_l2(
        ("奥特曼",),
        [ProviderResult("bangumi", (work, work))],
        seed_year=1996,
        canonical_name="奥特曼",
        l1_verified_names=("奥特曼", "ウルトラマン", "Ultraman"),
    )
    assert outcome.status == "candidate"
    assert outcome.canonical_name == "奥特曼"
    assert outcome.media == "tv"
    assert dict(outcome.public_ids) == {"bangumi": "fixture-1"}
    assert outcome.parent is None
    assert outcome.verified_names == ("奥特曼", "ウルトラマン", "Ultraman")
    assert outcome.evidence == ("l2:bangumi",)


def test_partial_substring_names_do_not_match_exactly():
    partial = PublicWork(
        provider="bangumi",
        names=("奥特曼 剧场版", "Ultraman Movie"),
        media="movie",
        public_ids={"bangumi": "partial"},
        year=1996,
    )
    outcome = verify_l2(["奥特曼"], [ProviderResult("bangumi", (partial,))])
    assert outcome.status == "miss"
    assert outcome.reason == "no-match"
    assert outcome.verified_names == ()
    assert dict(outcome.public_ids) == {}


def test_music_albums_are_not_accepted_as_public_works():
    album = PublicWork(
        provider="bangumi",
        names=("奥特曼",),
        media="music",
        public_ids={"bangumi": "album-1"},
        year=1996,
    )
    assert media_category("music") == "music"
    assert media_category("Original Soundtrack") == "music"
    outcome = verify_l2(["奥特曼"], [ProviderResult("bangumi", (album,))])
    assert outcome.status == "miss"


def test_multiple_exact_matches_within_one_provider_require_review():
    first = work_ultraman("bangumi")
    second = PublicWork(
        provider="bangumi",
        names=("奥特曼", "Ultraman"),
        media="tv",
        public_ids={"bangumi": "fixture-2"},
        year=1996,
    )
    outcome = verify_l2(
        ["奥特曼"],
        [ProviderResult("bangumi", (first, second))],
        canonical_name="奥特曼",
    )
    assert outcome.status == "review"
    assert outcome.reason == "ambiguous"
    assert outcome.evidence == ("l2:bangumi:ambiguous",)


def test_cross_source_year_conflict_is_routed_to_review():
    bangumi = work_ultraman("bangumi")
    tmdb = PublicWork(
        provider="tmdb",
        names=("奥特曼", "Ultraman"),
        media="tv",
        public_ids={"tmdb": "222"},
        year=2004,
    )
    outcome = verify_l2(
        ["奥特曼"],
        [ProviderResult("bangumi", (bangumi,)), ProviderResult("tmdb", (tmdb,))],
    )
    assert outcome.status == "review"
    assert outcome.reason == "cross-source-conflict"
    assert outcome.evidence == ("l2:conflict:year",)


def test_cross_source_type_conflict_is_routed_to_review():
    bangumi = work_ultraman("bangumi")
    tmdb = PublicWork(
        provider="tmdb",
        names=("奥特曼", "Ultraman"),
        media="movie",
        public_ids={"tmdb": "222"},
        year=1996,
    )
    outcome = verify_l2(
        ["奥特曼"],
        [ProviderResult("bangumi", (bangumi,)), ProviderResult("tmdb", (tmdb,))],
    )
    assert outcome.status == "review"
    assert outcome.reason == "cross-source-conflict"
    assert outcome.evidence == ("l2:conflict:type",)


def test_seed_year_mismatch_is_routed_to_review():
    work = work_ultraman("bangumi")
    outcome = verify_l2(
        ["奥特曼"], [ProviderResult("bangumi", (work,))], seed_year=2004
    )
    assert outcome.status == "review"
    assert outcome.reason == "year-conflict"
    assert outcome.evidence == ("l2:conflict:year",)


def test_consistent_two_sources_merge_public_ids_and_evidence():
    bangumi = work_ultraman("bangumi")
    tmdb = PublicWork(
        provider="tmdb",
        names=("奥特曼", "Ultraman"),
        media="tv",
        public_ids={"tmdb": "222"},
        year=1996,
    )
    outcome = verify_l2(
        ["奥特曼"],
        [ProviderResult("bangumi", (bangumi,)), ProviderResult("tmdb", (tmdb,))],
        canonical_name="奥特曼",
    )
    assert outcome.status == "candidate"
    assert dict(outcome.public_ids) == {"bangumi": "fixture-1", "tmdb": "222"}
    assert outcome.evidence == ("l2:bangumi", "l2:tmdb", "l2:second-source")


def test_provider_errors_produce_network_error_when_nothing_matches():
    outcome = verify_l2(
        ["奥特曼"],
        [ProviderResult("bangumi", (), error="network"), ProviderResult("tmdb", ())],
    )
    assert outcome.status == "error"
    assert outcome.reason == "network-error"
    assert outcome.evidence == ("l2:error:network",)


def test_provider_error_with_a_valid_match_still_yields_candidate():
    outcome = verify_l2(
        ["奥特曼"],
        [
            ProviderResult("bangumi", (work_ultraman("bangumi"),)),
            ProviderResult("tmdb", (), error="http_5xx"),
        ],
    )
    assert outcome.status == "candidate"
    assert dict(outcome.public_ids) == {"bangumi": "fixture-1"}


def test_parent_conflict_between_sources_requires_review():
    first = PublicWork(
        provider="bangumi",
        names=("假面骑士时王",),
        media="tv",
        public_ids={"bangumi": "a"},
        year=2018,
        parent="kamen_rider",
    )
    second = PublicWork(
        provider="tmdb",
        names=("假面骑士时王",),
        media="tv",
        public_ids={"tmdb": "b"},
        year=2018,
        parent="other-parent",
    )
    outcome = verify_l2(
        ["假面骑士时王"],
        [ProviderResult("bangumi", (first,)), ProviderResult("tmdb", (second,))],
    )
    assert outcome.status == "review"
    assert outcome.reason == "cross-source-conflict"
    assert outcome.evidence == ("l2:conflict:parent",)


def test_local_public_fact_store_lookup_and_directory_loading(tmp_path):
    store = LocalPublicFactStore()
    work = work_ultraman("bangumi")
    store.add(work)
    assert store.facts == (work,)
    assert store.lookup("奥特曼") == (work,)
    assert store.lookup("ＵＬＴＲＡＭＡＮ") == (work,)
    assert store.lookup("unknown") == ()

    directory = tmp_path / "facts"
    directory.mkdir()
    (directory / "bangumi.json").write_text(
        json.dumps(
            {
                "facts": [
                    {
                        "provider": "bangumi",
                        "id": "x-1",
                        "names": ["扶摇", "Legend of Fuyao"],
                        "media": "TV",
                        "year": 2018,
                    }
                ]
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    loaded = LocalPublicFactStore.load_directory(directory)
    matches = loaded.lookup("扶摇")
    assert len(matches) == 1
    assert matches[0].provider == "bangumi"
    assert dict(matches[0].public_ids) == {"bangumi": "x-1"}
    assert matches[0].media == "tv"
    assert matches[0].year == 2018

    (directory / "broken.json").write_text('{"facts": [], "facts": []}', encoding="utf-8")
    with pytest.raises(ValueError, match="invalid_json"):
        LocalPublicFactStore.load_directory(directory)
