import copy
import json
from pathlib import Path

import pytest
import support

ROOT = support.ROOT


def test_three_way_acceptance_passes_and_is_anonymous():
    data = support.manifest()
    report = support.report(data)
    assert report["passed"] is True, report["regressions"]
    assert report["blocked"] is False
    assert report["fixed"] == {"inputs": 15, "combinations": 19}
    assert report["families"]["m5a"]["work"]["hit_at_3"] >= 0.95
    assert report["families"]["m5a"]["work"]["ndcg_at_10"] >= 0.90
    assert report["families"]["m5a"]["work"]["should_link_recall"] >= 0.85
    assert report["families"]["m5a"]["credit"]["hit_at_3"] >= 0.95
    assert report["families"]["m5a"]["credit"]["ndcg_at_10"] >= 0.90
    assert report["bindings"]["work"]["sample_size"] >= 1000
    assert report["bindings"]["work"]["precision"] >= 0.99
    assert report["bindings"]["credit"]["precision"] >= 0.99
    lower = report["bindings"]["work"]["wilson_lower"]
    upper = report["bindings"]["work"]["wilson_upper"]
    assert 0.0 <= lower <= report["bindings"]["work"]["precision"] <= upper <= 1.0
    assert "coverage" in report["bindings"]["work"]
    text = json.dumps(report, ensure_ascii=False)
    strings = []

    def collect(value):
        if isinstance(value, str):
            strings.append(value)
        elif isinstance(value, dict):
            for item in value.values():
                collect(item)
        elif isinstance(value, list):
            for item in value:
                collect(item)

    collect(report)
    for case in data["cases"]:
        if len(case["query"]) >= 2:
            assert case["query"] not in strings, case["case_id"]
    assert str(ROOT) not in text


def test_report_has_no_credentials_or_raw_queries():
    text = json.dumps(support.report(), ensure_ascii=False, sort_keys=True)

    def keys(value):
        if isinstance(value, dict):
            for key, item in value.items():
                yield key
                yield from keys(item)
        elif isinstance(value, list):
            for item in value:
                yield from keys(item)

    forbidden = {"query", "password", "token", "authorization", "secret", "credential"}
    assert not forbidden.intersection(keys(json.loads(text)))


def test_sqlite_quality_is_reported_but_not_gated():
    data = support.manifest()
    run_set = support.runs(data)
    run_set["sqlite"] = support.make_run(
        data, backend="sqlite", degrade_families=("work", "credit")
    )
    report = support.ab().evaluate(data, run_set, support.bindings())
    assert report["passed"] is True, report["regressions"]
    assert report["families"]["sqlite"]["work"]["ndcg_at_10"] < 0.90
    assert report["families"]["m5a"]["work"]["ndcg_at_10"] >= 0.90


def test_sqlite_missing_work_hits_passes_but_m5a_missing_fails():
    data = support.manifest()
    passive = support.runs(data)
    for case in data["cases"]:
        if case["family"] == "work":
            passive["sqlite"]["results"][case["case_id"]]["ranked"] = []
    passive["sqlite"]["fixed_failures"] = ["fixed:m5-only-invariant"]
    report = support.ab().evaluate(data, passive, support.bindings())
    assert report["passed"] is True, report["regressions"]
    assert report["families"]["sqlite"]["work"]["hit_at_3"] == 0.0

    degraded = support.runs(data)
    for case in data["cases"]:
        if case["family"] == "work":
            degraded["m5a"]["results"][case["case_id"]]["ranked"] = []
    failed = support.ab().evaluate(data, degraded, support.bindings())
    assert failed["passed"] is False
    assert failed["blocked"] is False
    assert any("work" in code for code in failed["regressions"])


def test_missing_rows_are_rejected():
    data = support.manifest()
    run_set = support.runs(data)
    run_set["m5a"]["results"].pop(next(iter(run_set["m5a"]["results"])))
    report = support.ab().evaluate(data, run_set, support.bindings())
    assert report["blocked"] is True
    assert any("missing_rows" in code for code in report["regressions"])


def test_extra_rows_are_rejected():
    data = support.manifest()
    run_set = support.runs(data)
    run_set["m4"]["results"]["ghost-case"] = {"ranked": []}
    report = support.ab().evaluate(data, run_set, support.bindings())
    assert report["blocked"] is True
    assert any("extra_rows" in code for code in report["regressions"])


def test_duplicate_json_keys_are_rejected(tmp_path):
    path = tmp_path / "duplicate.json"
    path.write_text('{"a": 1, "a": 2}', encoding="utf-8")
    with pytest.raises(ValueError):
        support.ab().read_json(path)


def test_snapshot_watermark_scope_and_annotation_drift_are_rejected():
    data = support.manifest()
    mutations = {
        "snapshot_hash": "f" * 64,
        "watermark": 99,
        "deletion_epoch": 99,
        "scope": [1],
        "annotation_sha256": "0" * 64,
    }
    for field, value in mutations.items():
        run_set = support.runs(data)
        run_set["m5a"][field] = value
        report = support.ab().evaluate(data, run_set, support.bindings())
        assert report["blocked"] is True, field
        assert any("drift" in code or "snapshot" in code for code in report["regressions"])


def test_query_order_drift_is_rejected():
    data = support.manifest()
    run_set = support.runs(data)
    run_set["m5a"]["query_order"] = list(reversed(run_set["m5a"]["query_order"]))
    report = support.ab().evaluate(data, run_set, support.bindings())
    assert report["blocked"] is True
    assert any("query_order_drift" in code for code in report["regressions"])


def test_means_only_and_missing_baseline_are_rejected():
    data = support.manifest()
    run_set = support.runs(data)
    run_set["m5a"].pop("results")
    run_set["m5a"]["metrics"] = {"hit_at_3": 1.0}
    report = support.ab().evaluate(data, run_set, support.bindings())
    assert report["blocked"] is True
    assert any("means_only" in code for code in report["regressions"])
    run_set = support.runs(data)
    run_set.pop("sqlite")
    report = support.ab().evaluate(data, run_set, support.bindings())
    assert report["blocked"] is True


def test_small_blind_set_is_rejected():
    data = support.manifest()
    data["cases"] = data["cases"][:100]
    report = support.ab().evaluate(data, support.runs(support.manifest()), support.bindings())
    assert report["blocked"] is True
    assert "count" in report["regressions"]


def test_hard_zero_audits_fail_on_any_count():
    data = support.manifest()
    for field, code in (
        ("wrong_roles", "wrong_roles"),
        ("forbidden_links", "forbidden_links"),
        ("deletion_revivals", "deletion_revivals"),
        ("unauthorized", "authorization"),
    ):
        run_set = support.runs(data)
        run_set["m5a"][field] = 1
        report = support.ab().evaluate(data, run_set, support.bindings())
        assert report["passed"] is False
        assert any(code in item for item in report["regressions"])


def test_zero_tolerance_counters_must_be_explicit():
    data = support.manifest()
    module = support.ab()
    for field in module.COUNTER_FIELDS:
        for value in (None, "0"):
            run_set = support.runs(data)
            if value is None:
                run_set["m5a"].pop(field)
            else:
                run_set["m5a"][field] = value
            report = module.evaluate(data, run_set, support.bindings())
            assert report["blocked"] is True, (field, value)
            assert any("audit" in code for code in report["regressions"]), field


def test_zero_tolerance_row_flags_must_be_explicit():
    data = support.manifest()
    module = support.ab()
    for flag in module.ROW_FLAGS:
        run_set = support.runs(data)
        first = next(iter(run_set["m5a"]["results"].values()))
        first.pop(flag)
        report = module.evaluate(data, run_set, support.bindings())
        assert report["blocked"] is True, flag
        assert any("audit" in code for code in report["regressions"]), flag


def test_row_level_hard_zero_audits_fail():
    data = support.manifest()
    run_set = support.runs(data)
    first = next(iter(run_set["m5a"]["results"].values()))
    first["wrong_role"] = True
    report = support.ab().evaluate(data, run_set, support.bindings())
    assert report["passed"] is False
    assert any("wrong_roles" in code for code in report["regressions"])


def test_work_family_quality_gate_fails():
    data = support.manifest()
    run_set = support.runs(data)
    for case in data["cases"]:
        if case["family"] == "work":
            run_set["m5a"]["results"][case["case_id"]]["ranked"] = []
    report = support.ab().evaluate(data, run_set, support.bindings())
    assert report["passed"] is False
    assert any("work" in code for code in report["regressions"])


def test_binding_sample_size_and_precision_are_gated():
    small = copy.deepcopy(support.bindings())
    small["samples"] = small["samples"][:999]
    report = support.ab().audit_bindings(small)[0]
    assert "binding:sample_size" in report
    bad = copy.deepcopy(support.bindings())
    for row in bad["samples"]:
        if row["family"] == "work":
            row["correct"] = False
    errors, audit = support.ab().audit_bindings(bad)
    assert "binding:precision:work" in errors
    assert audit["work"]["precision"] < 0.99


def test_duplicate_binding_keys_are_rejected():
    module = support.ab()
    document = copy.deepcopy(support.bindings())
    document["samples"][1] = copy.deepcopy(document["samples"][0])
    errors, _ = module.audit_bindings(document)
    assert "binding:duplicate" in errors
    report = module.evaluate(support.manifest(), support.runs(support.manifest()), document)
    assert report["blocked"] is True
    renamed = copy.deepcopy(document)
    renamed["samples"][1]["binding_id"] = "binding:renamed"
    assert "binding:duplicate" in module.audit_bindings(renamed)[0]


def test_missing_binding_key_fields_are_rejected():
    module = support.ab()
    document = copy.deepcopy(support.bindings())
    document["samples"][0].pop("binding_id")
    errors, _ = module.audit_bindings(document)
    assert "binding:key" in errors
    document = copy.deepcopy(support.bindings())
    document["samples"][0].pop("song_id")
    assert "binding:key" in module.audit_bindings(document)[0]


def test_upstream_failure_text_and_private_paths_are_redacted():
    data = support.manifest()
    module = support.ab()
    case = data["cases"][0]
    secret = f"{case['query']} /root/private/secret.db token=abc123"
    run_set = support.runs(data)
    row = run_set["m5a"]["results"][case["case_id"]]
    row["duration_ms"] = secret
    row["error"] = secret
    row["failure_reason"] = secret
    report = module.evaluate(data, run_set, support.bindings())
    text = json.dumps(report, ensure_ascii=False)
    assert case["query"] not in text
    assert "/root/private" not in text
    assert "secret.db" not in text
    assert "abc123" not in text
    assert "token=" not in text
    assert report["samples"][0]["duration_ms"] is None
    assert module.redact(secret) == "redacted"


def test_fixed_guard_closed_open_and_inventory():
    module = support.ab()
    assert module.fixed_inventory()[0].__len__() == 15
    assert len(module.fixed_inventory()[1]) == 19
    assert module.verify_fixed_inventory() == []
    data = support.manifest()
    run_set = support.runs(data)
    assert (
        module.fixed_guard_runs(
            data["cases"], run_set["m4"], run_set["m5a"], run_set["disabled"]
        )
        == set()
    )
    disabled = copy.deepcopy(run_set["disabled"])
    disabled["results"][data["cases"][0]["case_id"]]["ranked"].reverse()
    assert "fixed:disabled_mismatch" in module.fixed_guard_runs(
        data["cases"], run_set["m4"], run_set["m5a"], disabled
    )


def test_closed_state_is_required():
    data = support.manifest()
    module = support.ab()
    run_set = support.runs(data)
    run_set.pop("disabled")
    report = module.evaluate(data, run_set, support.bindings())
    assert report["blocked"] is True
    assert "fixed:disabled_missing" in report["regressions"]
    assert "fixed:disabled_missing" in module.fixed_guard_runs(
        data["cases"], support.runs(data)["m4"], support.runs(data)["m5a"]
    )


def test_fixed_top10_drop_or_reorder_fails():
    module = support.ab()
    data = support.manifest()
    fixed = next(case for case in data["cases"] if "fixed" in case["tags"])
    run_set = support.runs(data)
    ranked = run_set["m5a"]["results"][fixed["case_id"]]["ranked"]
    ranked.reverse()
    assert "fixed:order" in module.fixed_guard_runs(
        data["cases"], run_set["m4"], run_set["m5a"]
    )
    run_set = support.runs(data)
    run_set["m5a"]["results"][fixed["case_id"]]["ranked"].pop(0)
    assert "fixed:top10_dropped" in module.fixed_guard_runs(
        data["cases"], run_set["m4"], run_set["m5a"]
    )


def test_m4_fixed_inventory_is_read_from_m2_source():
    module = support.ab()
    queries, combos = module.fixed_inventory()
    source = Path(module.m2.__file__).read_text(encoding="utf-8")
    assert len(queries) == 15
    assert len(combos) == 19
    for query in queries:
        assert json.dumps(query, ensure_ascii=False) in source


def test_cli_writes_report_and_returns_nonzero_on_failure(tmp_path):
    module = support.ab()
    data = support.manifest()
    run_set = support.runs(data)
    paths = {}
    for name in ("manifest", "sqlite", "m4", "m5a", "disabled", "bindings"):
        value = data if name == "manifest" else (
            support.bindings() if name == "bindings" else run_set[name]
        )
        path = tmp_path / (name + ".json")
        path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
        paths[name] = str(path)
    report_path = tmp_path / "report.json"
    code = module.main(
        [
            "--manifest", paths["manifest"],
            "--sqlite", paths["sqlite"],
            "--m4", paths["m4"],
            "--m5a", paths["m5a"],
            "--bindings", paths["bindings"],
            "--disabled", paths["disabled"],
            "--report", str(report_path),
        ]
    )
    assert code == 0
    assert json.loads(report_path.read_text(encoding="utf-8"))["passed"] is True
    broken = json.loads((tmp_path / "m5a.json").read_text(encoding="utf-8"))
    broken["results"].pop(next(iter(broken["results"])))
    (tmp_path / "broken.json").write_text(json.dumps(broken), encoding="utf-8")
    failed = module.main(
        [
            "--manifest", paths["manifest"],
            "--sqlite", paths["sqlite"],
            "--m4", paths["m4"],
            "--m5a", str(tmp_path / "broken.json"),
            "--bindings", paths["bindings"],
            "--disabled", paths["disabled"],
            "--report", str(tmp_path / "failed.json"),
        ]
    )
    assert failed == 1


def test_cli_requires_a_closed_state_observation(tmp_path):
    module = support.ab()
    data = support.manifest()
    run_set = support.runs(data)
    paths = {}
    for name in ("manifest", "sqlite", "m4", "m5a", "bindings"):
        value = data if name == "manifest" else (
            support.bindings() if name == "bindings" else run_set[name]
        )
        path = tmp_path / (name + ".json")
        path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
        paths[name] = str(path)
    with pytest.raises(SystemExit):
        module.main(
            [
                "--manifest", paths["manifest"],
                "--sqlite", paths["sqlite"],
                "--m4", paths["m4"],
                "--m5a", paths["m5a"],
                "--bindings", paths["bindings"],
                "--report", str(tmp_path / "missing.json"),
            ]
        )


def test_pure_m4_is_not_gated_by_kb_top3():
    data = support.manifest()
    module = support.ab()
    case = next(
        case
        for case in data["cases"]
        if case.get("family") == "work"
        and "top3" in case.get("ordering_assertions", {})
    )
    run_set = support.runs(data)
    for name in ("sqlite", "m4", "disabled"):
        ranked = run_set[name]["results"][case["case_id"]]["ranked"]
        ranked.append(ranked.pop(0))
    assert module.m2.check_ordering(
        case, run_set["m4"]["results"][case["case_id"]]["ranked"]
    )
    report = module.evaluate(data, run_set, support.bindings())
    assert report["passed"] is True, report["regressions"]


def test_missing_wrong_fold_flag_is_rejected():
    data = support.manifest()
    module = support.ab()
    for name in module.RUN_NAMES:
        run_set = support.runs(data)
        first = next(iter(run_set[name]["results"].values()))
        first.pop("wrong_fold")
        report = module.evaluate(data, run_set, support.bindings())
        assert report["blocked"] is True, name
        assert any("audit" in code for code in report["regressions"]), name


def test_every_observation_rejects_nonzero_authorization():
    data = support.manifest()
    module = support.ab()
    for name in module.RUN_NAMES:
        run_set = support.runs(data)
        run_set[name]["unauthorized"] = 1
        report = module.evaluate(data, run_set, support.bindings())
        assert report["passed"] is False, name
        assert report["blocked"] is False, name
        assert any("authorization" in code for code in report["regressions"]), name


def test_fixed_failures_are_anonymized_not_echoed():
    data = support.manifest()
    module = support.ab()
    run_set = support.runs(data)
    run_set["sqlite"]["fixed_failures"] = ["jay"]
    run_set["m4"]["fixed_failures"] = ["jay", "dummy123", "/root/private/secret.db"]
    run_set["m5a"]["fixed_failures"] = ["jay", "dummy123"]
    report = module.evaluate(data, run_set, support.bindings())
    text = json.dumps(report, ensure_ascii=False, sort_keys=True)
    assert report["passed"] is False
    assert report["blocked"] is False
    for leaked in ("jay", "dummy123", "/root/private", "secret.db"):
        assert leaked not in text
    assert any("failure-0" in code for code in report["regressions"])
