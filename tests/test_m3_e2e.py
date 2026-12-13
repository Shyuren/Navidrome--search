"""Locked acceptance tests for the M3 T-11 replay and benchmark CLIs.

All ``scripts.*`` imports are function-local so collection stays green while
``scripts/m3_e2e.py`` and ``scripts/m3_benchmark.py`` are missing.  Tests run
fully offline: the mock clients/legacy fixtures never count as real hardware
evidence, so both CLIs must fail closed with an anonymous JSON report.

Frozen e2e contract::

    PROFILES = ("stock", "batch")
    NATIVE_ENDPOINTS = ("/api/song", "/api/album", "/api/artist")
    SUBSONIC_GROUPS = ("search", "search2", "search3")
    SUBSONIC_PATHS = ("/rest/{group}", "/rest/{group}.view")
    HTTP_METHODS = ("GET", "POST")
    FORMATS = ("xml", "json")
    MATRIX_SIZE = 3 + 3 * 2 * 2 * 2 == 27
    matrix_cases(profile) -> tuple[Case, ...]
    load_clients(path) -> mapping with schema "m3.clients/1"
    main(argv=None) -> int

Frozen benchmark contract::

    PROFILES = ("local", "wan", "batch")
    local P95 <= 400 ms, WAN P95 <= 1500 ms, batch WAN P95 <= 800 ms
    ENHANCEMENT_RATE_MIN = 0.95 (denominator includes timeouts/fallbacks)
    UPSTREAM_WRITE_P95_INCREASE_MAX = 0.20
    FIRST_SCREEN_LIMIT = 20, DEFAULT_DURATION_SECONDS = 1800
    QPS = 5, CONCURRENCY = 4, WORKING_SET_GIB = 6
"""

import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "m3"
ANONYMOUS_SENTINELS = ("Authorization", "Cookie", "private-user", "private-token",
                       "http://", "https://", "password")
FIXTURE_SENTINELS = ("private-user", "private-token", "private-password",
                     "secret-token", "@example.com")


def _e2e():
    from scripts import m3_e2e

    return m3_e2e


def _benchmark():
    from scripts import m3_benchmark

    return m3_benchmark


def test_matrix_covers_native_and_every_subsonic_combination():
    e2e = _e2e()
    assert e2e.PROFILES == ("stock", "batch")
    assert e2e.NATIVE_ENDPOINTS == ("/api/song", "/api/album", "/api/artist")
    assert e2e.SUBSONIC_GROUPS == ("search", "search2", "search3")
    assert len(e2e.SUBSONIC_PATHS) == 2
    assert e2e.HTTP_METHODS == ("GET", "POST")
    assert e2e.FORMATS == ("xml", "json")

    cases = e2e.matrix_cases("stock")
    assert len(cases) == e2e.MATRIX_SIZE == 27
    native = [case for case in cases if case.protocol == "native"]
    subsonic = [case for case in cases if case.protocol == "subsonic"]
    assert {case.path for case in native} == set(e2e.NATIVE_ENDPOINTS)
    assert len(native) == 3
    assert len(subsonic) == 24
    assert {(case.group, case.path, case.method, case.format)
            for case in subsonic} == {
        (group, path.format(group=group), method, fmt)
        for group in e2e.SUBSONIC_GROUPS
        for path in e2e.SUBSONIC_PATHS
        for method in e2e.HTTP_METHODS
        for fmt in e2e.FORMATS
    }
    assert len(e2e.matrix_cases("batch")) == 27


def test_sanitized_client_and_legacy_fixtures_agree():
    e2e = _e2e()
    clients = e2e.load_clients(FIXTURES / "clients.json")
    assert clients["schema"] == "m3.clients/1"
    assert clients["source"] == "mock" and clients["sanitized"] is True
    assert clients["fixtures"]["legacy_xml"] == "legacy.xml"
    assert clients["fixtures"]["legacy_json"] == "legacy.json"
    assert len(clients["clients"]) >= 2
    assert all(client["kind"] == "third_party_subsonic" for client in clients["clients"])
    assert len({client["name"] for client in clients["clients"]}) == len(clients["clients"])
    assert clients["redactions"]

    for client in clients["clients"]:
        assert client["source"] == "mock"
        assert client["platform"] and client["version"]
        assert any(request["method"] == "GET" and "f=json"
                   or request.get("format") == "json" for request in client["requests"])
        assert any(request["method"] == "POST" and request.get("format") == "xml"
                   for request in client["requests"])
        body = json.dumps(client)
        for sentinel in FIXTURE_SENTINELS:
            assert sentinel not in body
        assert client["requests"][0]["headers"]["Authorization"] == "<REDACTED>"
        assert client["requests"][0]["headers"]["Cookie"] == "<REDACTED>"

    legacy_xml = (FIXTURES / "legacy.xml").read_text(encoding="utf-8")
    legacy_json = json.loads((FIXTURES / "legacy.json").read_text(encoding="utf-8"))
    assert "subsonic.org/restapi" in legacy_xml
    assert 'totalHits="2"' in legacy_xml
    assert legacy_xml.count("<match ") == 2
    assert legacy_json["subsonic-response"]["searchResult"]["totalHits"] == 2
    matches = legacy_json["subsonic-response"]["searchResult"]["match"]
    assert {row["id"] for row in matches} == {"mock-song-1", "mock-song-2"}
    assert matches[0]["starred"] and matches[1]["playCount"] == 0


def test_e2e_help_is_available_without_network():
    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "m3_e2e.py"), "--help"],
        cwd=ROOT, capture_output=True, text=True, timeout=60, check=False)
    assert result.returncode == 0, result.stderr
    assert "--profile" in result.stdout and "--fixtures" in result.stdout


def test_e2e_mock_evidence_fails_closed_with_anonymous_json(tmp_path):
    e2e = _e2e()
    output = tmp_path / "e2e.json"
    code = e2e.main(["--profile", "stock", "--fixtures", str(FIXTURES),
                     "--output", str(output)])
    assert code != 0
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["schema"] == "m3.e2e/1"
    assert report["profile"] == "stock"
    assert report["passed"] is False
    assert report["failure_reasons"]
    assert any("hardware" in reason or "evidence" in reason or "client" in reason
               for reason in report["failure_reasons"])
    text = output.read_text(encoding="utf-8")
    for sentinel in ANONYMOUS_SENTINELS:
        assert sentinel not in text


def test_e2e_batch_profile_records_the_missing_deployment(tmp_path):
    e2e = _e2e()
    output = tmp_path / "batch.json"
    code = e2e.main(["--profile", "batch", "--fixtures", str(FIXTURES),
                     "--output", str(output)])
    assert code != 0
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["passed"] is False
    assert report.get("batch_available") is False
    assert any("batch" in reason or "deploy" in reason
               for reason in report["failure_reasons"])


def test_release_and_acceptance_docs_are_present():
    e2e = _e2e()
    assert e2e.MATRIX_SIZE == 27
    release = (ROOT / "docs" / "m3-release.md").read_text(encoding="utf-8")
    acceptance = (ROOT / "docs" / "m3-acceptance.md").read_text(encoding="utf-8")
    for term in ("环境", "匿名", "迁移", "开关", "回滚"):
        assert term in release, term
    for term in ("零越权", "灰度", "放量", "回滚", "客户端"):
        assert term in acceptance, term


def test_benchmark_threshold_constants_are_frozen():
    bench = _benchmark()
    assert bench.PROFILES == ("local", "wan", "batch")
    assert bench.LOCAL_FIRST_SCREEN_P95_MS == 400
    assert bench.WAN_FIRST_SCREEN_P95_MS == 1500
    assert bench.BATCH_WAN_P95_MS == 800
    assert bench.ENHANCEMENT_RATE_MIN == 0.95
    assert set(bench.ENHANCEMENT_DENOMINATOR) == {"ok", "timeout", "fallback"}
    assert bench.UPSTREAM_WRITE_P95_INCREASE_MAX == 0.20
    assert bench.FIRST_SCREEN_LIMIT == 20
    assert bench.DEFAULT_DURATION_SECONDS == 1800
    assert (bench.QPS, bench.CONCURRENCY) == (5, 4)
    assert bench.SAMPLE_ID_GROUPS == 3 and bench.SAMPLE_IDS_PER_GROUP == 20
    assert bench.WORKING_SET_GIB == 6


def test_benchmark_help_is_available_without_network():
    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "m3_benchmark.py"), "--help"],
        cwd=ROOT, capture_output=True, text=True, timeout=60, check=False)
    assert result.returncode == 0, result.stderr
    assert "--profile" in result.stdout and "--duration" in result.stdout


@pytest.mark.parametrize("duration", ["0", "1"])
def test_benchmark_short_run_fails_closed_fast(tmp_path, duration):
    import time

    bench = _benchmark()
    output = tmp_path / f"bench-{duration}.json"
    started = time.monotonic()
    code = bench.main(["--profile", "local", "--duration", duration,
                       "--output", str(output)])
    assert time.monotonic() - started < 10.0
    assert code != 0
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["schema"] == "m3.benchmark/1"
    assert report["profile"] == "local"
    assert report["passed"] is False
    assert report["failure_reasons"]
    text = output.read_text(encoding="utf-8")
    for sentinel in ANONYMOUS_SENTINELS:
        assert sentinel not in text


def test_benchmark_rejects_oversized_page_empty_pagination_and_run_ids(tmp_path, monkeypatch):
    import copy
    import time

    import httpx

    bench = _benchmark()
    duration = bench.DEFAULT_DURATION_SECONDS
    row = {"case": 0, "role": "UA", "scenario": 4, "run_id": "run", "eligible": True,
           "kind": "song", "injection": {"run_id": "run", "scenario": 4,
           "applied": True, "observation_id": "observation"},
           "request": {"params": [["_start", "0"], ["_end", "20"]]},
           "expected": {"status": 200, "body": [{"id": "one"}],
                        "headers": {"content-type": "application/json", "x-total-count": "1"}}}
    workload = {"schema": "m3.load/1", "source": "hardware", "profile": "local",
                "cpu_count": 2, "memory_gib": 3, "page_size": 20, "version": "version",
                "snapshot": "snapshot", "cache": "cold", "run_id": "run", "cases": [row]}
    evidence = {"schema": "m3.measurements/1", "source": "hardware", "profile": "local",
                "run_id": "run", "duration_seconds": duration,
                "samples": [{"sequence": i, "outcome": "ok", "enhanced": True,
                             "eligible": True, "full_page": True, "local_ms": 1,
                             "authorize_ms": 1, "upstream_ms": 1, "acl_errors": 0,
                             "wrong_user_state": 0} for i in range(duration * bench.QPS)],
                "write_samples": {"baseline_ms": [10] * 20, "loaded_ms": [11] * 20},
                "resources": {"workspace_peak_gib": 1, "memory_peak_gib": 1, "oom_count": 0,
                              "sustained_swap": False, "wal_blocked": False,
                              "previous_generation_retained": True,
                              "connection_samples": [3] * duration, "connection_peak": 3},
                "scattered_reads": [{"requested_ids": [f"{g}-{i}" for i in range(20)],
                                     "returned_ids": [f"{g}-{i}" for i in range(20)],
                                     "latencies_ms": [9] * 20} for g in range(3)],
                "pagination": [{"total": 1, "expected_ids": ["one"],
                                "pages": [{"ids": ["one"], "total": 1, "offset": 0}]}],
                **dict.fromkeys(("build_concurrent", "restart_resumed", "delta_two_sources_passed",
                                 "m2_quality_passed", "m2_performance_passed"), True)}
    real_client = httpx.AsyncClient
    active = None

    def response(request):
        expected = active["cases"][0]["expected"]
        return httpx.Response(200, json=expected["body"], headers=expected["headers"])

    def accelerated(cases, runner, **options):
        status = runner(cases[0], deadline=time.monotonic() + 2)["status"]
        return {"samples": [{"sequence": i, "status": status, "latency_ms": 10}
                            for i in range(duration * bench.QPS)]}

    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: real_client(
        transport=httpx.MockTransport(response), **kw))
    monkeypatch.setattr(bench, "_run_load", accelerated)
    monkeypatch.setenv("M3_E2E_ORIGIN", "http://127.0.0.1:80")
    for defect in (None, "oversized", "empty_pages", "offset", "work_run", "case_run", "telemetry_run"):
        active, observed = copy.deepcopy(workload), copy.deepcopy(evidence)
        if defect == "oversized":
            active["cases"][0]["expected"]["body"] = [{"id": str(i)} for i in range(21)]
            active["cases"][0]["expected"]["headers"]["x-total-count"] = "21"
        elif defect == "empty_pages":
            observed["pagination"] = [{"total": 0, "expected_ids": [], "pages": []}]
        elif defect == "offset":
            observed["pagination"][0]["pages"][0]["offset"] = 1
        elif defect == "work_run":
            active["run_id"] = active["cases"][0]["run_id"] = observed["run_id"] = ""
            active["cases"][0]["injection"]["run_id"] = ""
        elif defect == "case_run":
            active["cases"][0]["run_id"] = ""
        elif defect == "telemetry_run":
            observed["run_id"] = ""
        credentials = {active["run_id"]: {"4": {"UA": {"native": {"headers": {}}}}}}
        monkeypatch.setenv("M3_E2E_CREDENTIALS_JSON", json.dumps(credentials))
        work, telemetry, output = (tmp_path / name for name in ("work.json", "telemetry.json", "out.json"))
        work.write_text(json.dumps(active))
        telemetry.write_text(json.dumps(observed))
        code = bench.main(["--workload", str(work), "--evidence", str(telemetry), "--output", str(output)])
        assert (code == 0) == (defect is None), defect
        assert json.loads(output.read_text())["passed"] == (defect is None), defect


def test_benchmark_rendered_first_screen_and_pagination_types(tmp_path, monkeypatch):
    import time

    import httpx

    from app.subsonic_codec import render
    from app.subsonic_contract import Meta, Page, Request, Result, Verified

    bench = _benchmark()
    monkeypatch.setattr(bench, "DEFAULT_DURATION_SECONDS", 1)
    duration = bench.DEFAULT_DURATION_SECONDS
    row = {"case": 0, "role": "UA", "scenario": 4, "run_id": "run", "eligible": True,
           "kind": "song", "injection": {"run_id": "run", "scenario": 4,
           "applied": True, "observation_id": "observation"},
           "request": {"params": [["query", "demo"]]},
           "expected": {}}
    workload = {"schema": "m3.load/1", "source": "hardware", "profile": "local",
                "cpu_count": 2, "memory_gib": 3, "page_size": 20, "version": "version",
                "snapshot": "snapshot", "cache": "cold", "run_id": "run", "cases": [row]}
    evidence = {"schema": "m3.measurements/1", "source": "hardware", "profile": "local",
                "run_id": "run", "duration_seconds": duration,
                "samples": [{"sequence": i, "outcome": "ok", "enhanced": True,
                             "eligible": True, "full_page": True, "local_ms": 1,
                             "authorize_ms": 1, "upstream_ms": 1, "acl_errors": 0,
                             "wrong_user_state": 0} for i in range(duration * bench.QPS)],
                "write_samples": {"baseline_ms": [10] * 20, "loaded_ms": [11] * 20},
                "resources": {"workspace_peak_gib": 1, "memory_peak_gib": 1, "oom_count": 0,
                              "sustained_swap": False, "wal_blocked": False,
                              "previous_generation_retained": True,
                              "connection_samples": [3] * duration, "connection_peak": 3},
                "scattered_reads": [{"requested_ids": [f"{g}-{i}" for i in range(20)],
                                     "returned_ids": [f"{g}-{i}" for i in range(20)],
                                     "latencies_ms": [9] * 20} for g in range(3)],
                "pagination": [{"total": 1, "expected_ids": ["one"],
                                "pages": [{"ids": ["one"], "total": 1, "offset": 0}]}],
                **dict.fromkeys(("build_concurrent", "restart_resumed", "delta_two_sources_passed",
                                 "m2_quality_passed", "m2_performance_passed"), True)}
    real_client = httpx.AsyncClient

    def response(request):
        return httpx.Response(200, content=wire.body, headers=wire.headers)

    def accelerated(cases, runner, **options):
        status = runner(cases[0], deadline=time.monotonic() + 2)["status"]
        return {"samples": [{"sequence": i, "status": status, "latency_ms": 10}
                            for i in range(duration * bench.QPS)]}

    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: real_client(
        transport=httpx.MockTransport(response), **kw))
    monkeypatch.setattr(bench, "_run_load", accelerated)
    monkeypatch.setenv("M3_E2E_ORIGIN", "http://127.0.0.1:80")
    credentials = {"run": {"4": {"UA": {"subsonic": {"headers": {}}}}}}
    monkeypatch.setenv("M3_E2E_CREDENTIALS_JSON", json.dumps(credentials))
    work, telemetry, output = (tmp_path / name for name in ("work.json", "telemetry.json", "out.json"))

    def check(passed):
        work.write_text(json.dumps(workload))
        telemetry.write_text(json.dumps(evidence))
        code = bench.main(["--workload", str(work), "--evidence", str(telemetry), "--output", str(output)])
        assert (code == 0) is passed
        assert json.loads(output.read_text())["passed"] is passed

    for index, case in enumerate(_e2e().matrix_cases("stock")):
        if case.method != "GET" or case.path.endswith(".view") or case.protocol != "subsonic":
            continue
        row["case"] = index
        for size in (21, 20):
            counts = ({"match": size} if case.group == "search"
                      else {"artist": 7, "album": 7, "song": size - 14})
            groups = {}
            for key, count in counts.items():
                kind = "song" if key == "match" else key
                groups[key] = tuple(Verified(kind, str(i), {"id": str(i), "name": "demo",
                                                           "title": "demo"}, {}) for i in range(count))
            req = Request(case.group, case.method, case.path, case.format,
                          groups={key: Page(count=21) for key in groups})
            wire = render(req, Meta(), Result(groups))
            row["expected"] = {"status": 200, "body": wire.body.decode(),
                               "headers": {"content-type": "application/" + case.format}}
            assert bench.first_screen_count(row, "stock") == size
            check(size == 20)

    page = {"ids": ["a", "b"], "total": 2, "offset": 0}
    valid = {"total": 2, "expected_ids": ["a", "b"], "pages": [page]}
    for invalid in ({"ids": "ab"}, {"offset": False}, {"total": 2.0}, {"ids": ["a", ""]}):
        evidence["pagination"] = [{**valid, "pages": [{**page, **invalid}]}]
        check(False)
    evidence["pagination"] = [{"total": 1, "expected_ids": ["a"],
                               "pages": [{"ids": ["a"], "total": True, "offset": 0}]}]
    check(False)
