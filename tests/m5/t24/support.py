import importlib.util
import json
import sys
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests/fixtures/m5"


@cache
def load(name, relative):
    path = ROOT / relative
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def ab():
    return load("t24_m5_ab", "scripts/m5/ab.py")


def bench():
    return load("t24_m5_bench", "scripts/m5/bench.py")


def manifest():
    return json.loads((FIXTURES / "blind_queries.json").read_text(encoding="utf-8"))


def bindings():
    return json.loads((FIXTURES / "binding_spotcheck.json").read_text(encoding="utf-8"))


def events():
    return json.loads((FIXTURES / "bench_events.json").read_text(encoding="utf-8"))


def catalog():
    return json.loads((FIXTURES / "synthetic_catalog.json").read_text(encoding="utf-8"))


def ranking(case, order="grade"):
    relevance = case["relevance"]
    module = ab()
    if order == "degrade":
        ordered = sorted(
            relevance,
            key=lambda key: (-module.m2._grade(relevance, key), key),
        )
        rest = sorted(
            ordered[1:], key=lambda key: (module.m2._grade(relevance, key), key)
        )
        keys = rest[:2] + ordered[:1] + rest[2:]
    else:
        keys = sorted(
            relevance,
            key=lambda key: (
                -module.m2._grade(relevance, key)
                if order == "grade"
                else module.m2._grade(relevance, key),
                key,
            ),
        )
    if case["target_status"] != "present":
        return []
    hits = []
    for key in keys:
        hit = {"id": key}
        assertions = case.get("ordering_assertions", {})
        if "spans" in assertions:
            hit["spans"] = assertions["spans"]
        if "main_artist" in assertions:
            hit["main_artist"] = assertions["main_artist"]
        hits.append(hit)
    return hits


def make_run(
    data,
    *,
    backend="sqlite",
    order="grade",
    negative_results=False,
    degrade_families=(),
    **overrides,
):
    module = ab()
    results = {}
    for case in data["cases"]:
        if case.get("family") in degrade_families:
            ranked = ranking(case, "degrade")
        else:
            ranked = ranking(case, order)
        if case["target_status"] != "present" and not negative_results:
            ranked = []
        results[case["case_id"]] = {
            "ranked": ranked,
            "wrong_fold": False,
            "wrong_role": False,
            "forbidden_link": False,
            "revived_deleted": False,
            "unauthorized": False,
            "duration_ms": 0.5,
        }
    run = {
        "backend": backend,
        "snapshot_hash": data["snapshot_hash"],
        "watermark": 11,
        "deletion_epoch": 4,
        "scope": [1, 2],
        "annotation_sha256": module.annotation_digest(data["cases"]),
        "query_order": [case["case_id"] for case in data["cases"]],
        "results": results,
        "fixed_failures": [],
        "unauthorized": 0,
        "wrong_folds": 0,
        "negative_false_hits": 0,
        "wrong_roles": 0,
        "forbidden_links": 0,
        "deletion_revivals": 0,
        "ai": False,
        "warmup": 0,
    }
    run.update(overrides)
    return run


def runs(data, **options):
    run_set = {
        "sqlite": make_run(data, backend="sqlite", **options),
        "m4": make_run(data, backend="tantivy_sidecar", **options),
        "m5a": make_run(data, backend="tantivy_sidecar", **options),
    }
    run_set["disabled"] = make_run(data, backend="tantivy_sidecar", **options)
    return run_set


def report(data=None, run_set=None, binding_document=None):
    data = data or manifest()
    return ab().evaluate(
        data,
        run_set or runs(data),
        binding_document or bindings(),
    )
