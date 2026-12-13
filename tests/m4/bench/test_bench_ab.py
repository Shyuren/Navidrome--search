"""Locked T-19 dual-backend blind A/B alignment contract.

Frozen contract
---------------
``scripts/m4/ab.py`` compares the SQLite backend and the Tantivy sidecar on the
same frozen snapshot, authorization set and human labels. The harness never
touches a live backend in the locked tests: it accepts frozen observation runs.

    validate_manifest(manifest) -> list[str]
    compare(manifest_cases, baseline, candidate, *, smoke=False) -> dict
    main(argv) -> int

Manifest: a JSON object ``{version, stage: "formal", snapshot_hash, cases}`` or
a JSON/JSONL list of label cases. Every case keeps the M2 replay shape
(``case_id``, ``query``, ``kind``, ``scope``, ``primary_bucket``, ``tags``,
``target_status``, ``relevance``, ``ordering_assertions``, ``snapshot_hash``).
``validate_manifest`` returns stable codes and never raises: ``count``,
``positive``, ``negative``, ``bucket:<pinyin|initials|typo|mixed>``,
``unfrozen``, ``snapshot_hash``, ``duplicate``. The formal blind set is at
least 260 cases: 220 positives, 40 negatives, and at least 45 positives in each
of the four main buckets. A raw JSONL list is not frozen evidence.

Run: ``{backend, snapshot_hash, results: {case_id: {"ranked": [{"id": ...}]}},
unauthorized, wrong_folds, negative_false_hits, fixed_failures}``.

``compare`` recomputes per-backend ``top10``, ``recall_at_10``, ``mrr_at_10``,
``ndcg_at_10``, ``zero_result_rate``, ``false_fold_rate``, ``refusal_accuracy``
plus per-bucket metrics and ``deltas`` keyed by ``all`` and each bucket. It
fails closed (``passed: false`` and a stable regression code) for any overall
or per-bucket Recall/MRR drop, any nDCG drop when graded labels exist, any new
unauthorized, wrong fold or negative false hit, and any fixed-input assertion
failure (``fixed:<case_id>``).

CLI: ``ab.py --manifest M --backends sqlite,tantivy_sidecar --baseline RUN
--candidate RUN --report OUT [--smoke]``. A missing, invalid, unfrozen or
too-small manifest exits non-zero with a blocked public report. ``--smoke``
runs ``tests/fixtures/m2_smoke_replay.jsonl`` but always reports
``stage: "smoke"`` and ``release_passed: false``: smoke is never a formal pass.
"""

from __future__ import annotations

import copy
import json

import pytest
from bench_support import (
    REPO,
    assert_public,
    read_json,
    read_jsonl,
    require_script,
    run_script,
    write_json,
)

HASH = "a" * 64
BUCKETS = ("pinyin", "initials", "typo", "mixed")
SMOKE = REPO / "tests/fixtures/m2_smoke_replay.jsonl"


def ab_module():
    import importlib

    return importlib.import_module("scripts.m4.ab")


def case(case_id, *, bucket="pinyin", status="present", kind="song", scope=(1,),
         relevance=None, snapshot_hash=HASH):
    if relevance is None:
        relevance = ({"hit-" + case_id: {"grade": 3}} if status == "present"
                     else {"miss-" + case_id: {"grade": 0}})
    row = {
        "case_id": case_id,
        "query": "查询 " + case_id,
        "kind": kind,
        "scope": list(scope),
        "primary_bucket": bucket,
        "tags": [],
        "target_status": status,
        "relevance": relevance,
        "ordering_assertions": {},
        "snapshot_hash": snapshot_hash,
    }
    if status == "absent":
        row["absent_reason"] = "not_in_caller_scope"
    return row


def formal_manifest(*, per_bucket=(55, 55, 55, 55), negatives=40):
    cases = []
    for bucket, count in zip(BUCKETS, per_bucket):
        cases.extend(case(f"{bucket}-{index:03d}", bucket=bucket)
                     for index in range(count))
    cases.extend(case(f"negative-{index:03d}", bucket="mixed", status="negative")
                 for index in range(negatives))
    return {"version": 1, "stage": "formal", "snapshot_hash": HASH, "cases": cases}


def ranked(*ids):
    return {"ranked": [{"id": entity_id} for entity_id in ids]}


def run_for(cases, *, backend="sqlite", snapshot_hash=HASH, **overrides):
    results = {}
    for row in cases:
        ordered = sorted(
            (key for key, label in row["relevance"].items() if label["grade"] > 0),
            key=lambda key: (-row["relevance"][key]["grade"], key),
        )
        results[row["case_id"]] = ranked(*ordered)
    payload = {
        "backend": backend,
        "snapshot_hash": snapshot_hash,
        "results": results,
        "unauthorized": 0,
        "wrong_folds": 0,
        "negative_false_hits": 0,
        "fixed_failures": [],
    }
    payload.update(overrides)
    return payload


def small_cases():
    return [
        case("pinyin-1", bucket="pinyin", relevance={
            "x": {"grade": 3}, "y": {"grade": 2}}),
        case("pinyin-2", bucket="pinyin"),
        case("typo-1", bucket="typo"),
        case("negative-1", bucket="mixed", status="negative"),
    ]


def test_validate_manifest_accepts_a_frozen_formal_set():
    manifest = formal_manifest()
    assert len(manifest["cases"]) == 260
    assert ab_module().validate_manifest(manifest) == []


def test_validate_manifest_blocks_small_or_unfrozen_sets():
    module = ab_module()

    assert "bucket:mixed" in module.validate_manifest(formal_manifest(per_bucket=(55, 55, 55, 44)))
    assert "positive" in module.validate_manifest(formal_manifest(per_bucket=(55, 55, 55, 44)))

    short = formal_manifest(negatives=39)
    errors = module.validate_manifest(short)
    assert "negative" in errors
    assert "count" in errors

    unfrozen = read_jsonl(SMOKE)
    errors = module.validate_manifest(unfrozen)
    assert "unfrozen" in errors

    duplicated = formal_manifest()
    duplicated["cases"][1] = copy.deepcopy(duplicated["cases"][0])
    assert "duplicate" in module.validate_manifest(duplicated)

    mixed = formal_manifest()
    mixed["cases"][-1]["snapshot_hash"] = "b" * 64
    assert "snapshot_hash" in module.validate_manifest(mixed)


def test_compare_reports_all_metrics_and_zero_deltas_for_a_copy():
    module = ab_module()
    cases = small_cases()
    report = module.compare(cases, run_for(cases), run_for(cases, backend="tantivy_sidecar"))

    assert report["passed"] is True
    assert report["regressions"] == []
    for backend in ("sqlite", "tantivy_sidecar"):
        metrics = report["metrics"][backend]
        for key in ("recall_at_10", "mrr_at_10", "ndcg_at_10", "zero_result_rate",
                    "false_fold_rate", "refusal_accuracy"):
            assert key in metrics, key
        assert report["top10"][backend]["pinyin-1"] == ["x", "y"]
    assert set(report["deltas"]) >= {"all", *BUCKETS}
    for bucket, values in report["deltas"].items():
        assert values["recall_at_10"] == pytest.approx(0.0), bucket
        assert values["mrr_at_10"] == pytest.approx(0.0), bucket


def test_compare_blocks_an_overall_recall_drop():
    module = ab_module()
    cases = small_cases()
    candidate = run_for(cases, backend="tantivy_sidecar")
    candidate["results"]["pinyin-1"] = ranked("y")
    candidate["results"]["pinyin-2"] = ranked()
    report = module.compare(cases, run_for(cases), candidate)
    assert report["passed"] is False
    assert "recall_at_10" in report["regressions"]


def test_compare_blocks_a_rank_only_drop():
    module = ab_module()
    cases = [case("ranked", relevance={"x": {"grade": 3}, "w": {"grade": 1}})]
    candidate = run_for(cases, backend="tantivy_sidecar")
    candidate["results"]["ranked"] = ranked("w", "x")
    report = module.compare(cases, run_for(cases), candidate)
    assert "mrr_at_10" in report["regressions"]
    assert "recall_at_10" not in report["regressions"]


def test_compare_blocks_a_single_bucket_drop():
    module = ab_module()
    cases = small_cases()
    candidate = run_for(cases, backend="tantivy_sidecar")
    candidate["results"]["typo-1"] = ranked()
    report = module.compare(cases, run_for(cases), candidate)
    assert "recall_at_10:typo" in report["regressions"]
    assert "recall_at_10" in report["regressions"]


def test_compare_blocks_authorization_fold_and_negative_errors():
    module = ab_module()
    cases = small_cases()
    candidate = run_for(cases, backend="tantivy_sidecar", unauthorized=1,
                        wrong_folds=2, negative_false_hits=1)
    baseline = run_for(cases, wrong_folds=1)
    report = module.compare(cases, baseline, candidate)
    assert "authorization" in report["regressions"]
    assert "wrong_fold" in report["regressions"]
    assert "negative_false_hit" in report["regressions"]


def test_compare_blocks_a_fixed_input_assertion_failure():
    module = ab_module()
    cases = small_cases()
    candidate = run_for(cases, backend="tantivy_sidecar", fixed_failures=["typo-1"])
    report = module.compare(cases, run_for(cases), candidate)
    assert "fixed:typo-1" in report["regressions"]


def test_ab_cli_fails_closed_without_a_frozen_manifest(tmp_path):
    require_script("scripts/m4/ab.py")
    report_path = tmp_path / "blocked.json"
    result = run_script(
        "scripts/m4/ab.py", "--manifest", tmp_path / "missing.json",
        "--backends", "sqlite,tantivy_sidecar",
        "--baseline", tmp_path / "baseline.json",
        "--candidate", tmp_path / "candidate.json",
        "--report", report_path,
    )
    assert result.returncode != 0
    report = read_json(report_path)
    assert report["passed"] is False
    assert report["blocked"] is True
    assert_public(report)
    assert_public(result.stdout)


def test_ab_cli_refuses_to_promote_the_smoke_set(tmp_path):
    require_script("scripts/m4/ab.py")
    cases = read_jsonl(SMOKE)
    baseline = run_for(cases, snapshot_hash=cases[0]["snapshot_hash"])
    candidate = run_for(cases, backend="tantivy_sidecar",
                        snapshot_hash=cases[0]["snapshot_hash"])
    baseline_path = tmp_path / "baseline.json"
    candidate_path = tmp_path / "candidate.json"
    report_path = tmp_path / "blocked.json"
    write_json(baseline_path, baseline)
    write_json(candidate_path, candidate)

    result = run_script(
        "scripts/m4/ab.py", "--manifest", SMOKE, "--backends", "sqlite,tantivy_sidecar",
        "--baseline", baseline_path, "--candidate", candidate_path,
        "--report", report_path,
    )
    assert result.returncode != 0
    report = read_json(report_path)
    assert report["passed"] is False
    assert report["release_passed"] is False
    assert "unfrozen" in report.get("manifest_errors", [])
    assert_public(report)


def test_ab_smoke_run_is_labelled_and_never_a_release(tmp_path):
    require_script("scripts/m4/ab.py")
    cases = read_jsonl(SMOKE)
    baseline = run_for(cases, snapshot_hash=cases[0]["snapshot_hash"])
    candidate = run_for(cases, backend="tantivy_sidecar",
                        snapshot_hash=cases[0]["snapshot_hash"])
    baseline_path = tmp_path / "baseline.json"
    candidate_path = tmp_path / "candidate.json"
    report_path = tmp_path / "smoke.json"
    write_json(baseline_path, baseline)
    write_json(candidate_path, candidate)

    result = run_script(
        "scripts/m4/ab.py", "--manifest", SMOKE, "--backends", "sqlite,tantivy_sidecar",
        "--baseline", baseline_path, "--candidate", candidate_path,
        "--report", report_path, "--smoke",
    )
    assert result.returncode == 0, result.stderr
    report = read_json(report_path)
    assert report["stage"] == "smoke"
    assert report["release_passed"] is False
    assert report["passed"] is True
    assert report["metrics"]["sqlite"]["recall_at_10"] == pytest.approx(1.0)
    assert_public(report)


def test_ab_formal_run_passes_on_matching_frozen_runs(tmp_path):
    require_script("scripts/m4/ab.py")
    manifest = formal_manifest()
    manifest_path = tmp_path / "frozen.json"
    baseline_path = tmp_path / "baseline.json"
    candidate_path = tmp_path / "candidate.json"
    report_path = tmp_path / "formal.json"
    write_json(manifest_path, manifest)
    write_json(baseline_path, run_for(manifest["cases"]))
    write_json(candidate_path, run_for(manifest["cases"], backend="tantivy_sidecar"))

    result = run_script(
        "scripts/m4/ab.py", "--manifest", manifest_path,
        "--backends", "sqlite,tantivy_sidecar",
        "--baseline", baseline_path, "--candidate", candidate_path,
        "--report", report_path,
    )
    assert result.returncode == 0, result.stderr
    report = read_json(report_path)
    assert report["stage"] == "formal"
    assert report["release_passed"] is True
    assert report["regressions"] == []
    assert_public(report)


@pytest.mark.parametrize("backends", ["sqlite", "tantivy_sidecar", "sqlite,mysql"])
def test_ab_requires_both_frozen_backends(tmp_path, backends):
    require_script("scripts/m4/ab.py")
    report_path = tmp_path / "backends.json"
    result = run_script(
        "scripts/m4/ab.py", "--manifest", SMOKE, "--backends", backends,
        "--baseline", tmp_path / "baseline.json",
        "--candidate", tmp_path / "candidate.json", "--report", report_path,
    )
    assert result.returncode != 0
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["passed"] is False
    assert report["blocked"] is True
