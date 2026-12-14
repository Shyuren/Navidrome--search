"""Local 2C3G synthetic benchmark and failback drill for M5a.

Every report is forced to ``stage=local_small_scale`` and
``production_million_licensed=false``.  A pass here only proves that the flow
runs on the small synthetic set; it is never a licence to serve a production
million-song catalog.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
import unicodedata
from pathlib import Path
from statistics import fmean

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

STAGE = "local_small_scale"
PRODUCTION_MILLION_LICENSED = False
FAILBACK_LIMIT_SECONDS = 3.0
FAULTS = ("power_loss", "bad_digest", "revoke", "delete", "latency", "restart")


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def percentile(samples, fraction):
    """Nearest-rank percentile; an empty sample returns None."""
    if not samples:
        return None
    ordered = sorted(samples)
    if fraction <= 0:
        return ordered[0]
    index = max(0, math.ceil(fraction * len(ordered)) - 1)
    return ordered[min(index, len(ordered) - 1)]


def summarize(samples, deadline_ms):
    """Cold/warm compatible percentiles plus deadline truncation and RSS/PSS."""
    values = list(samples)
    rss, pss = rss_pss()
    report = {
        "stage": STAGE,
        "production_million_licensed": PRODUCTION_MILLION_LICENSED,
        "count": len(values),
        "p50_ms": percentile(values, 0.50),
        "p95_ms": percentile(values, 0.95),
        "p99_ms": percentile(values, 0.99),
        "max_ms": max(values) if values else None,
        "mean_ms": fmean(values) if values else None,
        "deadline_ms": deadline_ms,
        "deadline_truncated": sum(value > deadline_ms for value in values),
        "deadline_truncation_rate": (
            sum(value > deadline_ms for value in values) / len(values) if values else 0.0
        ),
        "rss_bytes": rss,
        "pss_bytes": pss,
    }
    return report


def rss_pss():
    """Read current RSS and PSS on Linux without requiring extra packages."""
    rss = pss = None
    try:
        for line in Path("/proc/self/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1]) * 1024
                break
    except (OSError, ValueError):
        rss = None
    try:
        for line in Path("/proc/self/smaps_rollup").read_text(encoding="utf-8").splitlines():
            if line.startswith("Pss:"):
                pss = int(line.split()[1]) * 1024
                break
    except (OSError, ValueError):
        pss = None
    return rss, pss


def cold_warm(samples_by_round):
    """Split per-round samples into the cold round and the warm rounds."""
    if not samples_by_round:
        return [], []
    cold = list(samples_by_round[0])
    warm = [value for round_samples in samples_by_round[1:] for value in round_samples]
    return cold, warm


def failback_report(document, limit=FAILBACK_LIMIT_SECONDS):
    """Every drill must reach the later of the last old and first safe response <= 3 s."""
    errors = set()
    try:
        if not isinstance(document, dict) or document.get("version") != 1:
            return {"passed": False, "blocked": True, "regressions": ["drill:unfrozen"]}
        scenarios = document["scenarios"]
        if not isinstance(scenarios, list) or not scenarios:
            return {"passed": False, "blocked": True, "regressions": ["drill:empty"]}
        rows = []
        seen = set()
        for scenario in scenarios:
            fault = scenario["fault"]
            if fault not in FAULTS:
                errors.add("drill:fault")
            seen.add(fault)
            command = scenario["command_at_ms"]
            last_old = scenario["last_old_ms"]
            first_safe = scenario["first_safe_ms"]
            for value in (command, last_old, first_safe):
                if type(value) is not int or value < 0:
                    errors.add("drill:timestamp")
            later = max(last_old, first_safe)
            if later < command:
                errors.add("drill:order")
            seconds = (later - command) / 1000
            if seconds > limit:
                errors.add("drill:" + fault)
            rows.append(
                {
                    "fault": fault,
                    "command_at_ms": command,
                    "last_old_ms": last_old,
                    "first_safe_ms": first_safe,
                    "failback_seconds": seconds,
                }
            )
        if seen != set(FAULTS):
            errors.add("drill:coverage")
        return {
            "stage": STAGE,
            "production_million_licensed": PRODUCTION_MILLION_LICENSED,
            "limit_seconds": limit,
            "passed": not errors,
            "regressions": sorted(errors),
            "scenarios": rows,
        }
    except (KeyError, TypeError, ValueError):
        return {"passed": False, "blocked": True, "regressions": ["drill:manifest"]}


def normalize(text):
    return unicodedata.normalize("NFKC", str(text)).casefold().strip()


def search(records, query, limit=3):
    needle = normalize(query)
    scored = []
    for record in records:
        fields = [record.get("title", "")] + list(record.get("aliases") or ())
        if any(needle and needle in normalize(field) for field in fields):
            scored.append(record["id"])
    return scored[:limit]


def run_synthetic(catalog, rounds=3):
    """Measure cold and warm in-process query latency on the synthetic catalog."""
    records = catalog["records"]
    queries = catalog["queries"]
    if rounds < 1 or not records or not queries:
        raise ValueError("Empty synthetic catalog")
    by_round = []
    for _ in range(rounds):
        samples = []
        for query in queries:
            started = time.perf_counter_ns()
            search(records, query)
            samples.append((time.perf_counter_ns() - started) / 1_000_000)
        by_round.append(samples)
    return by_round


def build_synthetic(catalog):
    """Measure a small in-process lexical build; not a full KB or Tantivy build."""
    started = time.perf_counter_ns()
    index = {}
    for record in catalog["records"]:
        for field in [record.get("title", "")] + list(record.get("aliases") or ()):
            for token in normalize(field).split():
                index.setdefault(token, []).append(record["id"])
    elapsed = (time.perf_counter_ns() - started) / 1_000_000
    return {"milliseconds": elapsed, "records": len(catalog["records"]), "terms": len(index)}


def bench_report(catalog, rounds=3, deadline_ms=50.0):
    by_round = run_synthetic(catalog, rounds=rounds)
    cold, warm = cold_warm(by_round)
    build = build_synthetic(catalog)
    report = {
        "stage": STAGE,
        "production_million_licensed": PRODUCTION_MILLION_LICENSED,
        "rounds": len(by_round),
        "queries": len(catalog["queries"]),
        "records": len(catalog["records"]),
        "deadline_ms": deadline_ms,
        "build_ms": build["milliseconds"],
        "build_terms": build["terms"],
        "cold": summarize(cold, deadline_ms),
        "warm": summarize(warm, deadline_ms),
        "all": summarize([value for row in by_round for value in row], deadline_ms),
    }
    if report["cold"]["count"] == 0 or report["warm"]["count"] == 0:
        raise ValueError("Cold and warm samples are both required")
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--catalog", type=Path, required=True)
    run.add_argument("--rounds", type=int, default=3)
    run.add_argument("--deadline-ms", type=float, default=50.0)
    run.add_argument("--report", type=Path, required=True)
    drill = commands.add_parser("drill")
    drill.add_argument("--events", type=Path, required=True)
    drill.add_argument("--report", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "run":
            report = bench_report(read_json(args.catalog), args.rounds, args.deadline_ms)
        else:
            report = failback_report(read_json(args.events))
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
        report = {
            "stage": STAGE,
            "production_million_licensed": PRODUCTION_MILLION_LICENSED,
            "passed": False,
            "blocked": True,
            "failure_reasons": [type(exc).__name__],
        }
    args.report.write_text(
        json.dumps(report, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8"
    )
    return int(not report.get("passed", True))


if __name__ == "__main__":
    raise SystemExit(main())
