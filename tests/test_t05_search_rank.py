"""M2 T-05 locked acceptance: intent, authorized evidence, recording folding.

Uses the same real v5 builder as recall. No missing T-05 symbols at collection.
The result contract is deliberately narrow: ordered EntityRef IDs, folded_count
and elapsed_ms. Score checks use observable order rather than private weights.
"""

from dataclasses import replace
from functools import lru_cache
from pathlib import Path

import pytest


@lru_cache(maxsize=1)
def _helpers():
    import runpy

    return runpy.run_path(Path(__file__).with_name("test_t05_search_ids.py"))


@pytest.fixture
def catalog(tmp_path):
    return _helpers()["build_catalog"](tmp_path / "rank")


def recalled(backend, query="晴天", **kwargs):
    return _helpers()["search"](backend, query, kind="song", library_ids=(1,), limit=300,
                                 **kwargs)


def ranked(candidates, *, visible=None, evidence_allowed=None):
    from app.search_rank import rank_ids

    from app.catalog_models import EntityRef, RankedSet

    authorized = frozenset(EntityRef(hit.kind, hit.entity_id) for hit in candidates.hits
                           if visible is None or hit.entity_id in visible)
    result = rank_ids(candidates, authorized_ids=authorized,
                      evidence_allowed=evidence_allowed or (lambda hit, evidence: True),
                      budget=_helpers()["budget_for"]())
    assert isinstance(result, RankedSet)
    assert isinstance(result.ids, tuple) and len(result.ids) == len(set(result.ids))
    assert set(result.ids) <= authorized
    assert isinstance(result.folded_count, int) and result.folded_count >= 0
    assert 0 <= result.elapsed_ms <= 20
    return result


def ids(result):
    return tuple(ref.upstream_id for ref in result.ids)


def subset(candidates, identifiers):
    selected = replace(candidates, hits=tuple(hit for hit in candidates.hits
                                            if hit.entity_id in identifiers))
    assert {hit.entity_id for hit in selected.hits} == set(identifiers)
    return selected


def test_visible_main_version_and_recording_fold(catalog):
    from app.search_rank import rank_ids

    assert callable(rank_ids)
    candidates = recalled(catalog)
    result = ranked(candidates)
    order = ids(result)
    assert order[0] == "main"
    assert "copy" not in order and result.folded_count >= 1
    for alternative in ("instrumental", "karaoke", "cover", "live", "remix"):
        assert alternative in order and order.index("main") < order.index(alternative)
    # Strong-ID equality alone is insufficient: each negative must stay separate.
    assert {"too-long", "conflict-isrc", "conflict-mbid", "other-artist",
            "no-id-a", "no-id-b"} <= set(order)
    pair = subset(candidates, {"main", "copy"})
    assert ids(ranked(pair, visible={"copy"})) == ("copy",)
    assert ranked(pair, visible={"copy"}).folded_count == 0
    assert ids(ranked(pair, visible=set())) == ()
    assert ids(ranked(pair)) == ("main",)
    # Folding must not make a title/artist collision into a recording identity.
    for separate in ("too-long", "conflict-isrc", "conflict-mbid", "other-artist",
                     "no-id-a", "no-id-b", "live", "instrumental", "karaoke", "cover", "remix"):
        assert set(ids(ranked(subset(candidates, {"main", separate})))) == {"main", separate}
    assert set(ids(ranked(subset(candidates, {"no-id-a", "no-id-b"})))) == {
        "no-id-a", "no-id-b"}
    other_title = next(hit for hit in recalled(catalog, "夜曲").hits
                       if hit.entity_id == "other-title")
    different_titles = replace(pair, hits=(pair.hits[0], other_title))
    assert set(ids(ranked(different_titles))) == {pair.hits[0].entity_id, "other-title"}
    assert ids(ranked(replace(candidates, hits=tuple(reversed(candidates.hits))))) == order


@pytest.mark.parametrize(("query", "expected"), [
    ("晴天 现场", "live"), ("晴天 伴奏", "instrumental"),
    ("晴天 Remix", "remix"), ("晴天 演唱会", "live"),
])
def test_explicit_version_or_album_intent_wins(catalog, query, expected):
    from app.search_rank import rank_ids

    assert callable(rank_ids)
    result = ranked(recalled(catalog, query))
    assert ids(result)[0] == expected


@pytest.mark.parametrize(("query", "members", "survivors"), [
    ("孤独的旋律", {"isrc-a", "isrc-b", "isrc-too-long"}, {"isrc-a", "isrc-too-long"}),
    ("无效标识", {"invalid-a", "invalid-b"}, {"invalid-a", "invalid-b"}),
    ("未知原唱", {"a-unknown", "z-early"}, {"a-unknown", "z-early"}),
])
def test_recording_id_validation_duration_and_unknown_original(catalog, query, members, survivors):
    from app.search_rank import rank_ids

    assert callable(rank_ids)
    candidates = subset(recalled(catalog, query), members)
    result = ranked(candidates)
    assert set(ids(result)) == survivors
    if query == "未知原唱":
        assert ids(result) == ("a-unknown", "z-early")  # Year is not proof of an original.
    if query == "孤独的旋律":
        assert result.folded_count == 1
        assert ids(ranked(candidates, visible={"isrc-b"})) == ("isrc-b",)


def test_unproven_relationship_cannot_score_after_acl(catalog):
    from app.search_rank import rank_ids

    from app.catalog_models import EntityRef

    assert callable(rank_ids)
    candidates = recalled(catalog, "周杰伦 角色测试")
    selected = subset(candidates, {"role-main", "role-featured", "role-album-artist", "role-writer"})
    order = ids(ranked(selected))
    assert order.index("role-main") < order.index("role-featured")
    assert order.index("role-main") < order.index("role-album-artist")
    assert "role-writer" not in order or order.index("role-main") < order.index("role-writer")
    seen = []

    def body_only(hit, evidence):
        seen.append((hit.entity_id, evidence))
        return not evidence.relation_id and evidence.library_id == 1

    filtered = replace(selected, hits=tuple(replace(
        hit, evidence=tuple(e for e in hit.evidence if not e.relation_id and e.library_id == 1))
        for hit in selected.hits))
    assert ids(ranked(selected, evidence_allowed=body_only)) == ids(ranked(filtered))
    assert seen and any(e.relation_id for _, e in seen)
    # False means the edge is unproven; an authorized ID cannot rescue its score.
    assert ids(ranked(selected, evidence_allowed=lambda hit, evidence: False)) == ()
    artist_only = recalled(catalog, "周杰伦")
    assert artist_only.hits
    assert ids(ranked(artist_only, evidence_allowed=body_only)) == ()
    cross_library = recalled(catalog, "周杰伦 晴天")
    assert "hidden" not in ids(ranked(cross_library))
    assert ids(ranked(cross_library, visible={"main"})) == ("main",)
    # The same upstream string in a different entity kind is not authorization.
    wrong_kind = frozenset(EntityRef("album", hit.entity_id) for hit in selected.hits)
    result = rank_ids(selected, authorized_ids=wrong_kind, evidence_allowed=lambda h, e: True)
    assert result.ids == ()
    supermarket = ranked(recalled(catalog, "周杰伦 晴天"))
    assert "supermarket" not in ids(supermarket)[:3]
    assert "no-edge" not in ids(supermarket)


def test_one_span_uses_only_the_strongest_evidence_and_stable_id(catalog):
    from app.search_rank import rank_ids

    assert callable(rank_ids)
    candidates = subset(recalled(catalog), {"no-id-a", "no-id-b"})
    original = ranked(candidates)
    assert ids(original) == ("no-id-a", "no-id-b")
    a, b = sorted(candidates.hits, key=lambda hit: hit.entity_id)
    exact = b.evidence[0]
    # All these explain the SAME span: duplicated orthographies and aliases
    # must not turn an otherwise tied ID into the first result.
    extra = tuple(replace(exact, match_type=kind) for kind in
                  ("simplified", "traditional", "pinyin", "alias"))
    inflated = replace(candidates, hits=(a, replace(b, evidence=b.evidence + extra * 12)))
    assert ids(ranked(inflated)) == ids(original)
    assert ids(ranked(replace(inflated, hits=tuple(reversed(inflated.hits))))) == ids(original)


def test_missing_important_span_lowers_tier_and_popularity_cannot_beat_exact(tmp_path):
    from app.search_rank import rank_ids

    assert callable(rank_ids)
    backend = _helpers()["build_catalog"](tmp_path / "popular", crowded=True)
    # 650 main-artist edges make jay very popular; this cannot beat the exact
    # title with only one edge, nor make a writer-only title-miss into top three.
    candidates = recalled(backend, "天")
    assert ids(ranked(candidates))[0] == "exact-common"
    full = recalled(backend, "十一月的萧邦 夜曲")
    assert ids(ranked(full))[0] == "nocturne"
    assert "other-title" not in ids(ranked(full))[:3]
    assert "supermarket" not in ids(ranked(full))[:3]
