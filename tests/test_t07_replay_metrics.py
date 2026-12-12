"""T-07 replay acceptance API, imported only during execution.

evaluate_case(label, hits) returns hit_at_3, ndcg_at_10, false_top3,
positive_eligible, negative_eligible and ordering_failures. Hits have id,
route and optional spans/main_artist. summarize(labels, results) consumes
case-id keyed hit lists; validate_coverage(labels) returns {passed, errors}.
main(argv) accepts frozen snapshot/labels/config/seed and a JSON report path.
Synthetic fixtures below establish arithmetic, never real-library approval.
"""

import copy
import importlib
import json
import math
from pathlib import Path

import pytest


def label(case_id="one", bucket="pinyin", status="present"):
    return {
        "case_id": case_id, "query": "晴天", "kind": "song", "scope": [1],
        "primary_bucket": bucket, "tags": [], "target_status": status,
        "relevance": {
            "a": {"grade": 3, "group": "studio"},
            "a2": {"grade": 3, "group": "studio"},
            "b": {"grade": 2, "group": "other"},
            "c": {"grade": 1}, "bad": {"grade": 0},
        },
        "ordering_assertions": {}, "snapshot_hash": "a" * 64,
        **({"absent_reason": "not_in_caller_scope"} if status == "absent" else {}),
    }


def hits(*ids, route="pinyin"):
    return [{"id": entity_id, "route": route} for entity_id in ids]


def test_hand_calculated_hit_ndcg_and_first_recording_gain_only():
    replay = importlib.import_module("scripts.m2_replay")
    result = replay.evaluate_case(label(), hits("bad", "a", "a2", "b"))
    ideal = 7 + 3 / math.log2(3) + 1 / math.log2(4)
    expected = (7 / math.log2(3) + 3 / math.log2(5)) / ideal
    assert result["hit_at_3"] == 1
    assert result["ndcg_at_10"] == pytest.approx(expected)
    assert result["false_top3"] is True
    assert replay.evaluate_case(label(), hits("c", "bad", "c", "a"))["hit_at_3"] == 0
    assert replay.evaluate_case(label(), [])["ndcg_at_10"] == 0
    assert replay.evaluate_case(label(), hits("a", "b", "c"))["ndcg_at_10"] == 1
    # Neither repeated IDs nor repeated editions may inflate the ideal ranking.
    assert replay.evaluate_case(label(), hits("a", "a", "a2"))["ndcg_at_10"] == pytest.approx(
        7 / ideal
    )


@pytest.mark.parametrize("rank", [1, 3, 10])
def test_unjudged_top_ten_blocks_aggregation(rank):
    replay = importlib.import_module("scripts.m2_replay")
    returned = hits(*(["a"] * (rank - 1)), "unjudged")
    with pytest.raises(ValueError, match="(?i)unjudged|unlabelled|unlabeled"):
        replay.summarize([label()], {"one": returned})
    # The judgement barrier is Top-10, not the complete candidate tail.
    assert replay.evaluate_case(label(), hits(*(["a"] * 10), "unjudged"))["hit_at_3"] == 1


def test_absent_and_missing_results_use_request_denominators():
    replay = importlib.import_module("scripts.m2_replay")
    labels = [label("ok"), label("miss"), label("absent", status="absent"),
              label("negative", status="negative")]
    report = replay.summarize(labels, {"ok": hits("a"), "absent": hits("bad")})
    assert report["positive_count"] == 2
    assert report["negative_count"] == 2
    assert report["request_count"] == 4
    assert report["hit_at_3"] == .5
    assert report["false_top3_rate"] == .25
    assert report["negative_false_top3_rate"] == .5
    assert report["ndcg_at_10"] == pytest.approx(
        replay.evaluate_case(labels[0], hits("a"))["ndcg_at_10"] / 2
    )


@pytest.mark.parametrize("route", ["prefix", "substring", "pinyin", "typo",
                                  "weak_combination", "alias"])
def test_false_top3_is_per_request_for_every_enhancement_route(route):
    replay = importlib.import_module("scripts.m2_replay")
    assert replay.evaluate_case(label(), hits("a", "bad", "bad", route=route))["false_top3"]
    assert not replay.evaluate_case(label(), hits("a", "b", "c", "bad", route=route))[
        "false_top3"
    ]
    assert not replay.evaluate_case(label(), hits("a", "bad", route="literal"))["false_top3"]
    assert not replay.evaluate_case(label(), hits("a", "b", "c", route=route))["false_top3"]


def test_frozen_smoke_contains_every_required_query_kind_and_exclusion():
    assert Path("tests/fixtures/m2_smoke_replay.jsonl").is_file(), "relay fixture not merged"
    rows = [json.loads(line) for line in
            Path("tests/fixtures/m2_smoke_replay.jsonl").read_text().splitlines()]
    required = {
        ("周结伦 晴天", "song"), ("zjl qt", "song"),
        *((q, kind) for q in ("zhoujie伦", "zjl") for kind in ("song", "artist")),
        ("qingtian", "song"), ("晴天", "song"),
        *((q, kind) for q in ("十一月的萧邦 夜曲", "十一月的蕭邦 夜曲")
          for kind in ("song", "album")),
        *((q, "artist") for q in ("jay", "Jay Chou", "周杰倫", "泰勒斯威夫特")),
        *((q, "song") for q in ("宇多田光 First Love", "晴天 现场", "晴天 伴奏")),
    }
    assert required <= {(row["query"], row["kind"]) for row in rows}
    assert len({row["case_id"] for row in rows}) == len(rows)
    for row in rows:
        assert len(row["snapshot_hash"]) == 64
        assert {"scope", "tags", "relevance", "ordering_assertions"} <= row.keys()
        if row["query"] in {"qingtian", "晴天"} and row["target_status"] == "present":
            assert "24hr Supermarket" in row["ordering_assertions"]["exclude_top3"]


@pytest.mark.parametrize("assertions,returned", [
    ({"top3": ["a", "a2"]}, hits("c", "bad", "c", "a")),
    ({"exclude_top3": ["bad"]}, hits("a", "bad")),
    ({"before": [["a", "c"]]}, hits("c", "a")),
    ({"spans": ["周结伦", "晴天"]}, [{"id": "a", "route": "typo", "spans": ["晴天"]}]),
    ({"first_page": ["a"], "main_artist": "jay"},
     [{"id": "a", "route": "alias", "main_artist": "other"}]),
])
def test_fixed_order_exclusion_and_evidence_are_release_gates(assertions, returned):
    replay = importlib.import_module("scripts.m2_replay")
    case = label()
    case["ordering_assertions"] = assertions
    assert replay.evaluate_case(case, returned)["ordering_failures"]
    report = replay.summarize([case], {"one": returned})
    assert report["quality_passed"] is False


def test_fixed_assertions_accept_valid_alternative_and_matching_evidence():
    replay = importlib.import_module("scripts.m2_replay")
    case = label()
    case["ordering_assertions"] = {
        "top3": ["a", "a2"], "exclude_top3": ["bad"], "before": [["a2", "c"]],
        "spans": ["周结伦", "晴天"], "first_page": ["a2"], "main_artist": "jay",
    }
    returned = [{"id": "a2", "route": "typo", "spans": ["周结伦", "晴天"],
                 "main_artist": "jay"}]
    assert replay.evaluate_case(case, returned)["ordering_failures"] == []


def test_release_quality_boundaries_and_each_main_bucket():
    replay = importlib.import_module("scripts.m2_replay")
    baseline = {"hit_at_3": .90, "ndcg_at_10": .80, "false_top3_rate": .05,
                "negative_false_top3_rate": .05, "ordering_failures": [],
                "buckets": {b: {"hit_at_3": .85} for b in
                            ("pinyin", "initials", "typo", "mixed")}}
    assert replay.quality_passes(baseline)
    for key, value in [("hit_at_3", .899), ("ndcg_at_10", .799),
                       ("false_top3_rate", .051), ("negative_false_top3_rate", .051)]:
        failed = copy.deepcopy(baseline)
        failed[key] = value
        assert not replay.quality_passes(failed), key
    for bucket in baseline["buckets"]:
        failed = copy.deepcopy(baseline)
        failed["buckets"][bucket]["hit_at_3"] = .849
        assert not replay.quality_passes(failed), bucket


def test_smoke_cannot_claim_blind_coverage_or_real_library_approval():
    replay = importlib.import_module("scripts.m2_replay")
    smoke = replay.load_labels(Path("tests/fixtures/m2_smoke_replay.jsonl"))
    coverage = replay.validate_coverage(smoke)
    assert coverage["passed"] is False
    assert coverage["errors"]


@pytest.mark.parametrize("deficit", ["positive", "negative", "pinyin", "initials", "typo", "mixed"])
def test_coverage_requires_220_positive_40_negative_and_45_per_main_bucket(deficit):
    replay = importlib.import_module("scripts.m2_replay")
    rows = [label(str(i), bucket=("pinyin", "initials", "typo", "mixed")[i // 55])
            for i in range(220)]
    rows += [label(f"n{i}", status="negative") for i in range(40)]
    assert replay.validate_coverage(rows)["passed"]
    if deficit == "positive":
        rows.pop(0)
    elif deficit == "negative":
        rows.pop()
    else:
        for row in [r for r in rows if r["primary_bucket"] == deficit][:11]:
            row["primary_bucket"] = "literal"
    assert not replay.validate_coverage(rows)["passed"]


@pytest.mark.parametrize("reason", ["coverage", "quality"])
def test_replay_cli_nonzero_and_machine_report_on_failed_gate(tmp_path, monkeypatch, reason):
    replay = importlib.import_module("scripts.m2_replay")
    report = tmp_path / "report.json"
    snapshot = tmp_path / "snapshot.sqlite"
    snapshot.touch()
    labels = tmp_path / "labels.jsonl"
    labels.write_text(json.dumps(label()) + "\n")
    config = tmp_path / "config.json"
    config.write_text("{}")
    monkeypatch.setattr(replay, "run_replay", lambda **kwargs: {
        "coverage_passed": reason != "coverage", "quality_passed": reason != "quality",
        "release_passed": False, "failure_reasons": [reason],
    })
    assert replay.main(["--snapshot", str(snapshot), "--labels", str(labels),
                        "--config", str(config), "--seed", "7", "--report", str(report)]) != 0
    assert json.loads(report.read_text())["failure_reasons"] == [reason]


def test_real_t05_recall_and_authorized_rank_survive_replay(tmp_path):
    import runpy

    from scripts import m2_replay as replay

    helper = runpy.run_path(str(Path(__file__).with_name("test_t05_search_ids.py")))
    backend = helper["build_catalog"](tmp_path / "catalog")
    config = {"source_key": backend.source_identity.source_key}
    catalog = replay.Catalog(backend.directory, config)
    case = label()
    case.update(authorized_ids=["main"], snapshot_hash=replay.sha256(catalog.database),
                relevance={"main": {"grade": 3}})
    result = catalog(case)
    assert "main" in result["candidates"]
    assert [hit["id"] for hit in result["ranked"]] == ["main"]
    details = []
    report = replay.run_replay(backend.directory, [case], config, details=details)
    assert report["metadata"]["ranking_source"] == "catalog"
    assert report["metrics"]["hit_at_3"] == 1
    assert details[0]["hit_at_3"] == 1
    catalog.check_frozen()
