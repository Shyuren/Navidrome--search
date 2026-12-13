"""T-07 benchmark acceptance contract; no benchmark import during collection.

run_benchmark(snapshot, queries, config, clock, runner, resource_sampler) uses
an injected monotonic clock with now()/sleep(seconds). Runner receives the
query and absolute deadline. Open-loop arrival timestamps must survive every
outcome. This fixture is a real, tiny SQLite DB, not a production v5 claim.
The frozen-data CLI must also support running it without a patched report.
"""

import copy
import importlib
import json
import sqlite3

import pytest


class Clock:
    def __init__(self):
        self.value = 0.0

    def now(self):
        return self.value

    def sleep(self, seconds):
        self.value += max(0, seconds)


@pytest.fixture
def small_library(tmp_path):
    snapshot = tmp_path / "frozen.sqlite"
    with sqlite3.connect(snapshot) as db:
        db.executescript("""
            CREATE TABLE song(id TEXT PRIMARY KEY, title TEXT, library_id INTEGER);
            INSERT INTO song VALUES ('001', '晴天', 1), ('002', '夜曲', 1);
            CREATE VIRTUAL TABLE song_fts USING fts5(id UNINDEXED, title);
            INSERT INTO song_fts SELECT id, title FROM song;
        """)
    queries = tmp_path / "queries.jsonl"
    queries.write_text("\n".join(json.dumps({
        "case_id": str(i), "query": "晴天", "kind": kind, "scope": [1],
    }) for i, kind in enumerate(("song", "album", "artist"))) + "\n")
    return snapshot, queries


@pytest.mark.parametrize("p,expected", [(.5, 4), (.95, 100), (.99, 100), (1, 100)])
def test_nearest_rank_uses_ceil_p_times_n_without_interpolation(p, expected):
    benchmark = importlib.import_module("scripts.m2_benchmark")
    assert benchmark.nearest_rank([100, 1, 4, 2, 20, 3, 10], p) == expected
    assert benchmark.nearest_rank([7], p) == 7


@pytest.mark.parametrize("values,p", [([], .95), ([1, 2], 0), ([1], 1.01)])
def test_invalid_quantile_inputs_are_rejected(values, p):
    benchmark = importlib.import_module("scripts.m2_benchmark")
    with pytest.raises(ValueError):
        benchmark.nearest_rank(values, p)


def test_open_loop_queue_rejection_timeout_and_partial_are_never_dropped(small_library):
    benchmark = importlib.import_module("scripts.m2_benchmark")
    snapshot, queries = small_library
    clock = Clock()
    outcomes = iter([("complete", .30), ("rejected", .01), ("hard", .10),
                     ("partial", .08), ("complete", .01)])

    def runner(query, *, deadline):
        assert deadline >= clock.now()
        # Read the actual frozen fixture rather than returning an invented ID.
        with sqlite3.connect(f"file:{snapshot}?mode=ro", uri=True) as db:
            found = db.execute("SELECT id FROM song_fts WHERE song_fts MATCH ?", ("晴天",))
            ids = [row[0] for row in found]
        status, delay = next(outcomes)
        clock.sleep(delay)
        return {"status": status, "ids": ids if status in {"complete", "partial"} else [],
                "usable_high_confidence": status == "partial"}

    report = benchmark.run_benchmark(
        snapshot=snapshot, queries=queries,
        config={"scenario": "hot", "qps": 5, "concurrency": 1,
                "warmup_seconds": 0, "duration_seconds": 1, "seed": 7},
        clock=clock, runner=runner, resource_sampler=dict,
    )
    raw = report["samples"]
    assert len(raw) == report["arrival_count"] == 5
    assert [r["scheduled_at"] for r in raw] == pytest.approx([0, .2, .4, .6, .8])
    assert {r["status"] for r in raw} >= {"complete", "rejected", "hard", "partial"}
    for row in raw:
        assert row["finished_at"] >= row["started_at"] >= row["scheduled_at"]
        assert row["latency_ms"] == pytest.approx(
            (row["finished_at"] - row["scheduled_at"]) * 1000
        )
    assert any(r["started_at"] > r["scheduled_at"] for r in raw)
    assert report["complete_count"] == 2
    assert report["usable_partial_count"] == 1
    assert report["hard_deadline_count"] == 1
    assert report["rejected_count"] == 1
    assert report["availability"] == .6
    assert report["hard_deadline_rate"] == .2
    assert report["latency_ms"]["p95"] == max(r["latency_ms"] for r in raw)


def passing_report():
    return {
        "hot": {"p95_ms": 80, "p99_ms": 150, "availability": .99},
        "cold": {"p95_ms": 250},
        "build_concurrent": {"p95_ms": 120, "write_p95_increase": .20},
        "native": {"local_p95_ms": 220, "wan_p95_ms": 650,
                   "enhancement_rate": .95, "acl_errors": 0, "caller_state_errors": 0},
        "resources": {"steady_pss_bytes": 320 * 2**20, "build_peak_pss_bytes": 650 * 2**20,
                      "steady_cgroup_p95_bytes": 550 * 2**20,
                      "build_peak_cgroup_bytes": 900 * 2**20,
                      "generation_bytes": int(1.4 * 2**30), "workspace_peak_bytes": 6 * 2**30},
    }


LIMITS = [
    ("hot", "p95_ms", 80.001), ("hot", "p99_ms", 150.001),
    ("hot", "availability", .98999), ("cold", "p95_ms", 250.001),
    ("build_concurrent", "p95_ms", 120.001),
    ("build_concurrent", "write_p95_increase", .20001),
    ("native", "local_p95_ms", 220.001), ("native", "wan_p95_ms", 650.001),
    ("native", "enhancement_rate", .94999), ("native", "acl_errors", 1),
    ("native", "caller_state_errors", 1),
    *(("resources", key, value + 1) for key, value in passing_report()["resources"].items()),
]


@pytest.mark.parametrize("section,key,value", LIMITS)
def test_every_release_limit_is_inclusive_and_independently_enforced(section, key, value):
    benchmark = importlib.import_module("scripts.m2_benchmark")
    report = passing_report()
    assert benchmark.evaluate_thresholds(report)["passed"]
    report[section][key] = value
    failed = benchmark.evaluate_thresholds(report)
    assert not failed["passed"]
    assert failed["violations"]


def test_missing_resource_or_scenario_does_not_pass_as_zero():
    benchmark = importlib.import_module("scripts.m2_benchmark")
    for section in passing_report():
        report = passing_report()
        del report[section]
        assert not benchmark.evaluate_thresholds(report)["passed"]
    report = passing_report()
    del report["resources"]["steady_pss_bytes"]
    assert not benchmark.evaluate_thresholds(report)["passed"]


def test_pss_is_sum_at_same_instant_then_window_max_not_sum_of_process_peaks():
    benchmark = importlib.import_module("scripts.m2_benchmark")
    samples = [
        {"timestamp": 0, "phase": "steady", "pss_by_pid": {1: 200, 2: 100}},
        {"timestamp": 1, "phase": "steady", "pss_by_pid": {1: 100, 2: 210}},
        {"timestamp": 2, "phase": "build", "pss_by_pid": {1: 250, 2: 300}},
    ]
    report = benchmark.summarize_resources(samples)
    assert report["steady_pss_bytes"] == 310
    assert report["steady_pss_p95_bytes"] == 310
    assert report["build_peak_pss_bytes"] == 550


def test_hot_release_requires_full_open_loop_duration_and_target_environment():
    benchmark = importlib.import_module("scripts.m2_benchmark")
    config = {"scenario": "hot", "qps": 5, "concurrency": 4, "warmup_seconds": 300,
              "duration_seconds": 1800, "asgi_workers": 1, "cpu_cores": 2,
              "memory_bytes": 3 * 2**30, "seed": 7}
    result = benchmark.validate_run_config(config)
    assert result["passed"]
    assert result["expected_arrivals"] == 9000
    for key, value in [("warmup_seconds", 299), ("duration_seconds", 1799),
                       ("qps", 4), ("concurrency", 3), ("asgi_workers", 2)]:
        short = dict(config, **{key: value})
        assert not benchmark.validate_run_config(short)["passed"], key


def test_workspace_disk_includes_all_generations_stage_wal_and_validation_files(tmp_path):
    benchmark = importlib.import_module("scripts.m2_benchmark")
    areas = {}
    for name, size in [("active", 11), ("previous", 13), ("stage", 17),
                       ("rollback", 19), ("validation", 23), ("wal", 29)]:
        path = tmp_path / name
        path.mkdir()
        (path / "data").write_bytes(b"x" * size)
        areas[name] = path
    # Stable generation includes DB, vocabulary, manifest and sidecar bytes.
    for name, size in [("vocabulary", 3), ("manifest.json", 5), ("db-shm", 7)]:
        (areas["active"] / name).write_bytes(b"x" * size)
    report = benchmark.measure_disk(areas)
    assert report["generation_bytes"] == 26
    assert report["workspace_bytes"] == 127
    assert report["areas"]["wal"] == 29


@pytest.mark.parametrize("scenario", ["hot", "cold", "build_concurrent", "native"])
def test_cli_real_small_snapshot_reports_metadata_raw_samples_and_nonzero_gate(
    tmp_path, small_library, scenario,
):
    benchmark = importlib.import_module("scripts.m2_benchmark")
    snapshot, queries = small_library
    output = tmp_path / "benchmark.json"
    # Tiny smoke cannot meet duration/arrival/environment coverage for release.
    code = benchmark.main([
        "--snapshot", str(snapshot), "--queries", str(queries), "--scenario", scenario,
        "--qps", "5", "--concurrency", "4", "--warmup", "0", "--duration", "0.01",
        "--seed", "7", "--report", str(output),
    ])
    assert code != 0
    report = json.loads(output.read_text())
    assert report["release_passed"] is False
    assert report["failure_reasons"]
    assert report["samples"]
    metadata = report["metadata"]
    assert {
        "git_sha", "generation_id", "data_sha256", "source_coverage", "python_version",
        "sqlite_version", "fts5_version", "cpu", "memory", "ssd", "cgroup", "connections",
        "app_config", "page_size", "network_rtt_ms", "parallel_build", "seed",
    } <= metadata.keys()
    assert metadata["seed"] == 7
    assert len(metadata["data_sha256"]) == 64
    assert {"scheduled_at", "started_at", "finished_at", "status"} <= report["samples"][0].keys()
    if scenario == "native":
        assert {"song", "album", "artist", "total"} <= report["native"].keys()
        for kind in ("song", "album", "artist", "total"):
            assert {"local", "upstream", "assembly", "end_to_end", "enhancement_rate",
                    "window_saturation_rate", "full_page_rate", "fallback_rate", "acl_errors"
                    } <= report["native"][kind].keys()


def test_cli_threshold_failure_is_nonzero_even_when_coverage_is_complete(
    tmp_path, small_library, monkeypatch,
):
    benchmark = importlib.import_module("scripts.m2_benchmark")
    snapshot, queries = small_library
    report = copy.deepcopy(passing_report())
    report.update({"coverage_passed": True, "release_passed": False,
                   "failure_reasons": ["steady_pss_bytes"]})
    report["resources"]["steady_pss_bytes"] += 1
    monkeypatch.setattr(benchmark, "run_benchmark", lambda **kwargs: report)
    output = tmp_path / "failed.json"
    assert benchmark.main(["--snapshot", str(snapshot), "--queries", str(queries),
                           "--scenario", "hot", "--report", str(output)]) != 0
    assert json.loads(output.read_text())["failure_reasons"] == ["steady_pss_bytes"]


def test_native_all_9000_failures_block_gate_and_cli(tmp_path, small_library, monkeypatch, capsys):
    from scripts import m2_benchmark as benchmark

    snapshot, queries = small_library
    samples = [{"kind": ("song", "album", "artist")[i % 3], "status": "error",
                "latency_ms": 1, "profile": "normal" if i < 8994 else
                ("deep", "sort", "capacity", "refresh", "large", "high_rtt")[i - 8994],
                "enhanced": True, "telemetry_complete": True} for i in range(9000)]
    # Complete enhancement telemetry and fast failures must never produce a green gate.
    for scenario in benchmark.SCENARIOS:
        gate = benchmark.evaluate_benchmark(samples, scenario)
        assert gate["passed"] is False
        assert gate["release_passed"] is False
        assert "success_rate" in gate["failures"]
    monkeypatch.setattr(benchmark, "Catalog", lambda *a: type("Catalog", (), {
        "check_frozen": lambda self: None})())
    monkeypatch.setattr(benchmark, "_resource_probe", lambda *a: None)
    monkeypatch.setattr(benchmark, "_run_load", lambda *a, **k: {
        "samples": samples, "resource_samples": []})
    monkeypatch.setattr(benchmark, "_join_native", lambda *a: None)
    monkeypatch.setattr(benchmark, "resource_summary", lambda *a, **k: {"failures": []})
    monkeypatch.setattr(benchmark, "_metadata", lambda *a: {
        "fts5": True, "git_sha": "a" * 40, "dbstat": {"catalog": 1},
        "rtt_ms": 1, "generation_sha256": "b" * 64})
    config = tmp_path / "config.json"
    config.write_text(json.dumps({"native_url": "http://native.invalid", "workers": 1,
                                 "connections": 4, "ssd": True, "source_coverage": True,
                                 "target_2c3g": True}))
    assert benchmark.main(["--generation", str(snapshot), "--queries", str(queries),
                           "--config", str(config), "--scenario", "native"]) != 0
    report = json.loads(capsys.readouterr().out)
    assert report["passed"] is False and report["release_passed"] is False
    assert report["metrics"]["error"] == 9000


def test_public_stdout_and_json_exclude_private_configuration(
    tmp_path, small_library, capsys,
):
    from scripts import m2_benchmark as benchmark

    snapshot, queries = small_library
    config = tmp_path / "private-config.json"
    secrets = ["unique-private-source", "https://user:credential@private.invalid/music",
               "/private/library/path", "private-generation", "private-coverage", "private-ssd"]
    config.write_text(json.dumps(dict(zip(
        ("source_key", "native_url", "custom_path", "generation_id", "source_coverage", "ssd"),
        secrets))))
    assert benchmark.main(["--snapshot", str(snapshot), "--queries", str(queries),
                           "--config", str(config), "--warmup", "0", "--duration", ".01"]) != 0
    public = capsys.readouterr().out
    report = json.loads(public)
    assert len(report["metadata"]["app_config"]["sha256"]) == 64
    for private in ["source_key", "native_url", "custom_path", "credential", *secrets]:
        assert private not in public
    output = tmp_path / "public.json"
    assert benchmark.main(["--snapshot", str(snapshot), "--queries", str(queries),
                           "--config", str(config), "--warmup", "0", "--duration", ".01",
                           "--report", str(output)]) != 0
    for private in ["source_key", "native_url", "custom_path", *secrets]:
        assert private not in output.read_text()


def test_generation_cli_rejects_private_build_pause_evidence(tmp_path, small_library, capsys):
    import runpy
    from pathlib import Path

    from scripts import m2_benchmark as benchmark

    private_path = tmp_path / "synthetic-private-library"
    helper = runpy.run_path(str(Path(__file__).with_name("test_t05_search_ids.py")))
    backend = helper["build_catalog"](private_path / "catalog")
    _, queries = small_library
    credential = "https://synthetic-user:synthetic-token@private.invalid/music"
    private_text = "synthetic-private-description"
    cgroup = private_path / "cgroup"
    cgroup.mkdir()
    (cgroup / "cpu.max").write_text(private_text)
    config = private_path / "config.json"
    config.write_text(json.dumps({"source_key": backend.source_identity.source_key,
                                  "cgroup": str(cgroup), "ssd": credential}))
    evidence = private_path / "evidence.json"
    evidence.write_text(json.dumps({"build_pause_ms": str(private_path / "private-pause"),
                                    "build_windows": [[0, 10**12]],
                                    "write_baseline_p95_ms": 10, "write_build_p95_ms": 11}))

    code = benchmark.main(["--generation", str(backend.directory), "--queries", str(queries),
                           "--config", str(config), "--evidence", str(evidence),
                           "--scenario", "build_concurrent", "--warmup", "0", "--duration", ".01"])
    public = capsys.readouterr().out
    report = json.loads(public)
    assert code != 0
    for private in (str(private_path), private_path.name, "private-pause", credential,
                    "synthetic-user", "synthetic-token", private_text):
        assert private not in public
    assert report["release_passed"] is False
    assert "build_pause" in report["failures"]
    assert report["build_pause_ms"] is None
