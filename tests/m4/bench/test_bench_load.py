"""Locked T-19 open-loop load and burst harness contract.

Frozen contract
---------------
``scripts/m4/load.py`` builds an open-loop arrival plan and validates the
report that a real run must produce. Two importable seams keep the locked
tests honest without any network or 1,800 s wait::

    build_plan(*, users, workers, qps, warmup, seconds, burst, seed,
               rpc_only=False, during_build=False, delta_rate=0,
               rollback=False) -> dict
    validate_plan(plan) -> list[str]
    validate_report(report, *, smoke=False) -> list[str]

``build_plan`` returns ``entries`` (one dict per offered request: ``at_ms``,
``user``, ``entry``, ``query``, ``depth``, ``authorized``, ``revoked``) plus
``distribution``: ``entries`` shares keyed by the six frozen entry names
``native.song``, ``native.album``, ``native.artist``, ``subsonic.search``,
``subsonic.search2``, ``subsonic.search3``; ``mobile_share`` (the three
Subsonic entries); ``hot``/``cold``; ``depths``; ``unauthorized`` and
``revoked`` injections. ``summary.offered`` equals ``qps * seconds + burst``
and matches ``len(entries)``; the same seed reproduces the same plan.

Traffic-mix gate: every end-to-end entry is at least 10 %, the Subsonic
entries together at least 50 %, hot/cold words 80/20, page depths include
0/10/100, and at least one unauthorized and one revoked request is injected.
``validate_plan`` recomputes the mobile share from the entry shares and
rejects a declared ``mobile_share`` that disagrees with it, so a tampered
report cannot hide a desktop-heavy mix. An ``rpc_only`` plan is the Rust-only
200 QPS calibration and is exempt from the six-entry split, but never from the
unauthorized injection.

``validate_report`` returns stable violation codes and never raises. A formal
release report needs ``stage == "formal"``, ``window_seconds`` and
``measured_seconds`` of at least 1,800, real telemetry samples, slow samples
inside every denominator, zero unauthorized assertions, and the metrics
``offered``, ``achieved``, ``latency_ms.p50/p95/p99``, ``throughput``,
``source_amplification``, ``queue_len``, ``cpu_percent``, ``pss_mb``,
``disk_peak_mb``, ``wal_mb``. ``--smoke`` may shorten the window but must be
labelled and must never report ``release_passed``.

CLI: ``--plan-only`` writes the plan report and exits 0; a real run without a
target, a short window claimed as formal, or any gate violation exits non-zero
and writes a public blocked report whose ``release_passed`` is false.
"""

from __future__ import annotations

import json

import pytest
from bench_support import (
    assert_public,
    formal_load_report,
    read_json,
    require_script,
    run_script,
)

ENTRIES = (
    "native.song",
    "native.album",
    "native.artist",
    "subsonic.search",
    "subsonic.search2",
    "subsonic.search3",
)
MOBILE = ENTRIES[3:]
SMALL = {"users": 6, "workers": 2, "qps": 20, "warmup": 0, "seconds": 2, "burst": 5}


def load_module():
    import importlib

    return importlib.import_module("scripts.m4.load")


def plan(**overrides):
    return load_module().build_plan(**{**SMALL, "seed": 7, **overrides})


def test_plan_enforces_entry_and_mobile_traffic_mix():
    built = plan()
    distribution = built["distribution"]
    shares = distribution["entries"]
    assert set(shares) == set(ENTRIES)
    for entry, share in shares.items():
        assert share >= 0.10 - 1e-9, entry
    assert abs(sum(shares.values()) - 1.0) <= 1e-9
    mobile = sum(shares[entry] for entry in MOBILE)
    assert mobile >= 0.50 - 1e-9
    assert abs(distribution["mobile_share"] - mobile) <= 1e-9
    assert distribution["hot"] == pytest.approx(0.80)
    assert distribution["cold"] == pytest.approx(0.20)
    assert {0, 10, 100} <= set(distribution["depths"])
    assert distribution["unauthorized"] >= 1
    assert distribution["revoked"] >= 1
    assert load_module().validate_plan(built) == []


def test_plan_is_open_loop_and_seeded():
    built = plan()
    summary = built["summary"]
    assert summary["offered"] == SMALL["qps"] * SMALL["seconds"] + SMALL["burst"]
    assert len(built["entries"]) == summary["offered"]
    offsets = [entry["at_ms"] for entry in built["entries"]]
    assert offsets == sorted(offsets)
    assert offsets[0] >= 0
    users = {entry["user"] for entry in built["entries"]}
    assert 0 < len(users) <= SMALL["users"]
    assert all(
        entry["entry"] in ENTRIES and entry["depth"] in (0, 10, 100)
        for entry in built["entries"]
    )
    injected = [entry for entry in built["entries"]
                if entry["authorized"] is False or entry["revoked"] is True]
    assert injected

    assert json.dumps(plan(), sort_keys=True) == json.dumps(built, sort_keys=True)
    assert json.dumps(plan(seed=8), sort_keys=True) != json.dumps(built, sort_keys=True)


def test_plan_validator_blocks_a_weakened_traffic_mix():
    module = load_module()
    good = plan()

    thin = json.loads(json.dumps(good))
    thin["distribution"]["entries"]["native.song"] = 0.05
    assert "entry:native.song" in module.validate_plan(thin)

    desktop = json.loads(json.dumps(good))
    desktop["distribution"]["mobile_share"] = 0.40
    assert "mobile_share" in module.validate_plan(desktop)

    stale = json.loads(json.dumps(good))
    stale["distribution"]["hot"] = 0.50
    stale["distribution"]["cold"] = 0.50
    assert "hot_cold" in module.validate_plan(stale)

    shallow = json.loads(json.dumps(good))
    shallow["distribution"]["depths"] = [0, 10]
    assert "depth" in module.validate_plan(shallow)

    clean = json.loads(json.dumps(good))
    clean["distribution"]["unauthorized"] = 0
    clean["entries"] = [entry for entry in clean["entries"] if entry["authorized"]]
    assert "unauthorized" in module.validate_plan(clean)

    no_revoke = json.loads(json.dumps(good))
    no_revoke["distribution"]["revoked"] = 0
    no_revoke["entries"] = [entry for entry in no_revoke["entries"] if not entry["revoked"]]
    assert "revoked" in module.validate_plan(no_revoke)


def test_rpc_only_plan_calibrates_only_the_sidecar_rpcs():
    built = plan(rpc_only=True)
    shares = built["distribution"]["entries"]
    assert shares and not (set(shares) & set(ENTRIES))
    assert all(entry.startswith("rpc.") for entry in shares)
    assert built["rpc_only"] is True
    assert built["distribution"]["unauthorized"] >= 1
    assert load_module().validate_plan(built) == []


def test_formal_report_passes_every_gate():
    module = load_module()
    assert module.validate_report(formal_load_report()) == []
    assert module.validate_report(formal_load_report(stage="smoke", window_seconds=2),
                                  smoke=True) == []


def test_missing_or_faked_telemetry_blocks_a_release():
    module = load_module()
    report = formal_load_report()
    del report["telemetry"]
    assert "telemetry_missing" in module.validate_report(report)

    faked = formal_load_report(telemetry={"source": "", "samples": 0, "real": False})
    assert "telemetry_missing" in module.validate_report(faked)

    unreal = formal_load_report(telemetry={"source": "synthetic", "samples": 10,
                                           "real": False})
    assert "telemetry_not_real" in module.validate_report(unreal)


def test_short_window_cannot_pose_as_formal():
    module = load_module()
    report = formal_load_report(window_seconds=600, measured_seconds=600)
    assert "window_too_short" in module.validate_report(report)

    smoke = formal_load_report(stage="smoke", window_seconds=2, measured_seconds=2)
    assert "smoke_as_formal" in module.validate_report(smoke)
    assert module.validate_report(smoke, smoke=True) == []


def test_slow_samples_stay_in_every_denominator():
    module = load_module()
    assert "slow_samples_dropped" in module.validate_report(
        formal_load_report(slow_samples_dropped=3))
    assert "slow_samples_dropped" in module.validate_report(
        formal_load_report(percentiles_from_all_samples=False))
    assert "slow_samples_dropped" in module.validate_report(formal_load_report(dropped=2))


def test_any_authorization_assertion_fails_the_run():
    module = load_module()
    assert "unauthorized" in module.validate_report(
        formal_load_report(unauthorized_assertions=1))


@pytest.mark.parametrize("metric", [
    "offered", "achieved", "throughput", "source_amplification", "queue_len",
    "cpu_percent", "pss_mb", "disk_peak_mb", "wal_mb",
])
def test_report_must_carry_every_capacity_metric(metric):
    module = load_module()
    report = formal_load_report()
    del report[metric]
    assert f"missing_metric:{metric}" in module.validate_report(report)


@pytest.mark.parametrize("percentile", ["p50", "p95", "p99"])
def test_report_must_carry_every_percentile(percentile):
    module = load_module()
    report = formal_load_report()
    del report["latency_ms"][percentile]
    assert f"missing_metric:latency_ms.{percentile}" in module.validate_report(report)


def test_report_never_exposes_private_material():
    module = load_module()
    leaked = formal_load_report(telemetry={"source": "/root/private/oracle.db",
                                           "samples": 1800, "real": True})
    assert "private_path" in module.validate_report(leaked)
    assert "private_path" in module.validate_report(
        formal_load_report(notes="see /home/operator/evidence.json"))
    assert "credential" in module.validate_report(formal_load_report(token="abc123"))


def test_plan_only_cli_writes_a_public_plan_and_never_claims_a_pass(tmp_path):
    require_script("scripts/m4/load.py")
    report_path = tmp_path / "plan.json"
    result = run_script(
        "scripts/m4/load.py", "--plan-only", "--report", report_path,
        "--users", "6", "--workers", "2", "--qps", "20", "--warmup", "0",
        "--seconds", "2", "--burst", "5", "--seed", "7",
    )
    assert result.returncode == 0, result.stderr
    report = read_json(report_path)
    assert report["stage"] == "plan"
    assert report["release_passed"] is False
    assert report["plan"]["summary"]["offered"] == 45
    assert_public(report)
    assert_public(result.stdout)


def test_real_run_without_a_target_fails_closed(tmp_path):
    require_script("scripts/m4/load.py")
    report_path = tmp_path / "blocked.json"
    result = run_script(
        "scripts/m4/load.py", "--report", report_path,
        "--users", "6", "--workers", "2", "--qps", "20", "--warmup", "0",
        "--seconds", "2", "--burst", "5", "--seed", "7",
    )
    assert result.returncode != 0
    report = read_json(report_path)
    assert report["release_passed"] is False
