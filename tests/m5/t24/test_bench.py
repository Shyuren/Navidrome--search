import copy
import json
import subprocess
import sys

import pytest
import support


def test_nearest_rank_percentiles():
    module = support.bench()
    samples = [1.0, 2.0, 3.0, 4.0]
    assert module.percentile(samples, 0.0) == 1.0
    assert module.percentile(samples, 0.50) == 2.0
    assert module.percentile(samples, 0.95) == 4.0
    assert module.percentile(samples, 0.99) == 4.0
    assert module.percentile([], 0.5) is None


def test_summary_reports_cold_warm_and_deadline_truncation():
    module = support.bench()
    report = module.summarize([1.0, 2.0, 100.0], 50.0)
    assert report["stage"] == "local_small_scale"
    assert report["production_million_licensed"] is False
    assert report["count"] == 3
    assert report["p50_ms"] == 2.0
    assert report["p95_ms"] == 100.0
    assert report["deadline_ms"] == 50.0
    assert report["deadline_truncated"] == 1
    assert report["deadline_truncation_rate"] == pytest.approx(1 / 3)
    assert "rss_bytes" in report
    assert "pss_bytes" in report


def test_cold_warm_split():
    module = support.bench()
    cold, warm = module.cold_warm([[1.0, 2.0], [3.0], [4.0, 5.0]])
    assert cold == [1.0, 2.0]
    assert warm == [3.0, 4.0, 5.0]


def test_synthetic_bench_report_forces_small_scale_labels():
    module = support.bench()
    report = module.bench_report(support.catalog(), rounds=3, deadline_ms=50.0)
    assert report["stage"] == "local_small_scale"
    assert report["production_million_licensed"] is False
    assert report["queries"] == 20
    assert report["cold"]["count"] == 20
    assert report["warm"]["count"] == 40
    assert report["cold"]["p50_ms"] is not None
    assert report["warm"]["p99_ms"] is not None
    assert report["build_ms"] >= 0
    assert report["build_terms"] >= 1
    spoiled = copy.deepcopy(support.catalog())
    spoiled["production_million_licensed"] = True
    assert module.bench_report(spoiled)["production_million_licensed"] is False


def test_failback_drill_is_within_three_seconds():
    module = support.bench()
    report = module.failback_report(support.events())
    assert report["passed"] is True, report["regressions"]
    assert report["stage"] == "local_small_scale"
    assert report["production_million_licensed"] is False
    assert len(report["scenarios"]) == 6
    assert max(row["failback_seconds"] for row in report["scenarios"]) == 3.0


def test_failback_over_three_seconds_fails():
    module = support.bench()
    document = support.events()
    for row in document["scenarios"]:
        if row["fault"] == "restart":
            row["first_safe_ms"] = 9001
    report = module.failback_report(document)
    assert report["passed"] is False
    assert "drill:restart" in report["regressions"]


def test_failback_requires_all_six_faults():
    module = support.bench()
    document = support.events()
    document["scenarios"] = document["scenarios"][:-1]
    report = module.failback_report(document)
    assert report["passed"] is False
    assert "drill:coverage" in report["regressions"]


def test_bench_cli_run_and_drill(tmp_path):
    script = support.ROOT / "scripts/m5/bench.py"
    run_report = tmp_path / "run.json"
    run = subprocess.run(
        [
            sys.executable,
            str(script),
            "run",
            "--catalog",
            str(support.FIXTURES / "synthetic_catalog.json"),
            "--rounds",
            "2",
            "--deadline-ms",
            "50",
            "--report",
            str(run_report),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert run.returncode == 0, run.stderr
    data = json.loads(run_report.read_text(encoding="utf-8"))
    assert data["stage"] == "local_small_scale"
    assert data["production_million_licensed"] is False
    drill_report = tmp_path / "drill.json"
    drill = subprocess.run(
        [
            sys.executable,
            str(script),
            "drill",
            "--events",
            str(support.FIXTURES / "bench_events.json"),
            "--report",
            str(drill_report),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert drill.returncode == 0, drill.stderr
    assert json.loads(drill_report.read_text(encoding="utf-8"))["passed"] is True
