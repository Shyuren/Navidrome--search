"""M3 deployment load gate, using M2 open-loop arrival and percentile timing.

Live requests are measured here. Independent private phase/resource/write
telemetry is required as well; HTTP success alone never proves enhancement.
"""

import argparse
import asyncio
import math
import os
import sys
import time
from pathlib import Path

if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.m2_benchmark import _run_load, percentiles
from scripts.m3_e2e import replay_one, strict_json, test_origin, write_report

PROFILES = ("local", "wan", "batch")
LOCAL_FIRST_SCREEN_P95_MS = 400
WAN_FIRST_SCREEN_P95_MS = 1500
BATCH_WAN_P95_MS = 800
ENHANCEMENT_RATE_MIN = .95
ENHANCEMENT_DENOMINATOR = ("ok", "timeout", "fallback")
UPSTREAM_WRITE_P95_INCREASE_MAX = .20
FIRST_SCREEN_LIMIT = 20
DEFAULT_DURATION_SECONDS = 1800
QPS, CONCURRENCY = 5, 4
WORKING_SET_GIB = 6
SAMPLE_ID_GROUPS, SAMPLE_IDS_PER_GROUP = 3, 20


def number(value):
    if type(value) not in {int, float} or not math.isfinite(value) or value < 0:
        raise ValueError("Invalid measurement")
    return value


def run_id(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Missing run linkage")
    return value


ENTITY_NAMES = {"artist", "album", "song", "match", "ArtistID3", "AlbumID3", "Artist", "Child"}
RESULT_KEYS = {"search": "searchResult", "search2": "searchResult2", "search3": "searchResult3"}


def first_screen_count(row, profile):
    # replay_one compares the entire actual tree to this oracle first. Counting
    # the matching tree therefore measures returned entities, not page_size.
    from scripts.m3_e2e import matrix_cases

    case = matrix_cases(profile)[row["case"]]
    body = row["expected"]["body"]
    if case.format == "json":
        value = strict_json(body) if isinstance(body, (str, bytes)) else body
        if case.protocol == "native":
            if not isinstance(value, list):
                raise ValueError("Invalid native page")
            return len(value)
        result = value["subsonic-response"][RESULT_KEYS[case.group]]
        groups = [rows for key, rows in result.items() if key in ENTITY_NAMES]
        if any(not isinstance(rows, list) for rows in groups):
            raise ValueError("Invalid Subsonic page")
        return sum(map(len, groups))
    from defusedxml import ElementTree

    root = ElementTree.fromstring(body)
    groups = [group for group in root if group.tag.rsplit("}", 1)[-1] == RESULT_KEYS[case.group]]
    if len(groups) != 1:
        raise ValueError("Invalid Subsonic result")
    return sum(item.tag.rsplit("}", 1)[-1] in ENTITY_NAMES for item in groups[0])


def valid_ids(ids):
    return isinstance(ids, list) and all(isinstance(key, str) and key.strip() for key in ids)


def evaluate(samples, evidence, profile, duration):
    """Telemetry is joined by arrival sequence, never by identity or query hash."""
    failures = []
    records = evidence["samples"]
    if (len(records) != len(samples) or len(samples) < math.ceil(duration * QPS)
            or {r["sequence"] for r in records} != set(range(len(samples)))):
        raise ValueError("Incomplete measurement")
    by_sequence = {r["sequence"]: r for r in records}
    phases = {key: [] for key in ("local", "authorize", "upstream", "total")}
    enhanced = eligible = eligible_enhanced = completed = full = fallback = 0
    for sample in samples:
        row = by_sequence[sample["sequence"]]
        if row["outcome"] not in ENHANCEMENT_DENOMINATOR:
            raise ValueError("Invalid outcome")
        if any(type(row[key]) is not bool for key in ("enhanced", "eligible", "full_page")):
            raise ValueError("Invalid flags")
        if row["outcome"] != "ok" and row["enhanced"]:
            raise ValueError("Invalid enhancement")
        if sample["status"] != "success":
            failures.append("telemetry_disagrees_with_live_request")
        if row["eligible"] is not True:
            failures.append("fixed_eligibility_mismatch")
        enhanced += row["enhanced"] and sample["status"] == "success"
        eligible += row["eligible"]
        eligible_enhanced += row["eligible"] and row["enhanced"] and sample["status"] == "success"
        completed += sample["status"] == "success"
        full += row["full_page"] and sample["status"] == "success"
        fallback += row["outcome"] == "fallback"
        phases["total"].append(number(sample["latency_ms"]))
        for key in ("local", "authorize", "upstream"):
            phases[key].append(number(row[key + "_ms"]))
        if number(row["acl_errors"]) or number(row["wrong_user_state"]):
            failures.append("isolation_failure")
    limit = {"local": LOCAL_FIRST_SCREEN_P95_MS, "wan": WAN_FIRST_SCREEN_P95_MS,
             "batch": BATCH_WAN_P95_MS}[profile]
    stages = {key: percentiles(values) for key, values in phases.items()}
    if stages["total"]["p95_ms"] > limit:
        failures.append("first_screen_p95_exceeded")
    rate = enhanced / len(samples)
    if rate < ENHANCEMENT_RATE_MIN:
        failures.append("enhancement_rate_below_threshold")
    if eligible == 0 or eligible_enhanced / eligible < ENHANCEMENT_RATE_MIN:
        failures.append("eligible_enhancement_rate_below_threshold")
    writes = evidence["write_samples"]
    if any(not isinstance(writes[k], list) or len(writes[k]) < 20
           for k in ("baseline_ms", "loaded_ms")):
        raise ValueError("Missing write samples")
    baseline = percentiles([number(v) for v in writes["baseline_ms"]])["p95_ms"]
    loaded = percentiles([number(v) for v in writes["loaded_ms"]])["p95_ms"]
    if baseline <= 0:
        raise ValueError("Missing write baseline")
    increase = loaded / baseline - 1
    if increase > UPSTREAM_WRITE_P95_INCREASE_MAX:
        failures.append("upstream_write_p95_exceeded")
    resources = evidence["resources"]
    if (number(resources["workspace_peak_gib"]) > WORKING_SET_GIB
            or number(resources["memory_peak_gib"]) > 3
            or number(resources["oom_count"]) or resources["sustained_swap"] is not False
            or resources["wal_blocked"] is not False or resources["previous_generation_retained"] is not True):
        failures.append("resource_gate_failed")
    for key in ("build_concurrent", "restart_resumed", "delta_two_sources_passed",
                "m2_quality_passed", "m2_performance_passed"):
        if evidence.get(key) is not True:
            failures.append("companion_evidence_missing")
    connections = resources["connection_samples"]
    if (len(connections) < duration or max(number(v) for v in connections)
            != number(resources["connection_peak"]) or max(connections) <= 0):
        raise ValueError("Connection evidence incomplete")
    scattered = evidence["scattered_reads"]
    all_ids = set()
    if len(scattered) != SAMPLE_ID_GROUPS:
        raise ValueError("Scattered groups missing")
    for row in scattered:
        ids = row["requested_ids"]
        if (len(ids) != SAMPLE_IDS_PER_GROUP or len(set(ids)) != len(ids)
                or all_ids.intersection(ids) or row["returned_ids"] != ids
                or len(row["latencies_ms"]) != len(ids)):
            raise ValueError("Scattered evidence invalid")
        all_ids.update(ids)
        row["p95_ms"] = percentiles([number(v) for v in row["latencies_ms"]])["p95_ms"]
    pages = evidence["pagination"]
    if not isinstance(pages, list) or not pages:
        raise ValueError("Pagination evidence missing")
    for page in pages:
        parts, total, expected = page["pages"], page["total"], page["expected_ids"]
        if (not isinstance(parts, list) or not parts or type(total) is not int
                or total < 0 or not valid_ids(expected)):
            raise ValueError("Invalid pagination evidence")
        for part in parts:
            if (not isinstance(part, dict) or not valid_ids(part.get("ids")) or not part["ids"]
                    or type(part.get("offset")) is not int or type(part.get("total")) is not int):
                raise ValueError("Invalid observed page")
        ids = []
        for part in parts:
            if part["offset"] != len(ids):
                raise ValueError("Invalid page position")
            ids.extend(part["ids"])
        if (len(ids) != total or len(set(ids)) != total
                or any(part["total"] != total for part in parts) or ids != expected):
            failures.append("pagination_mismatch")
    return {"stages": stages, "enhancement_rate": rate,
            "eligible_enhancement_rate": eligible_enhanced / eligible if eligible else None,
            "completion_rate": completed / len(samples), "full_page_rate": full / len(samples),
            "fallback_rate": fallback / len(samples), "write_p95_increase": increase,
            "connection_peak": number(resources["connection_peak"]),
            "scattered_read_p95_ms": [number(row["p95_ms"]) for row in scattered]}, failures


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=PROFILES, default="local")
    parser.add_argument("--duration", type=int, default=DEFAULT_DURATION_SECONDS)
    parser.add_argument("--output", type=Path, default=Path("m3-benchmark.json"))
    parser.add_argument("--workload", type=Path, help="Private m3.load/1 workload")
    parser.add_argument("--evidence", type=Path, help="Private instrumentation JSON, read after load")
    args = parser.parse_args(argv)
    failures, measurements = [], {}
    if args.duration < DEFAULT_DURATION_SECONDS:
        failures.append("duration_below_acceptance_window")
    if not args.workload or not args.evidence:
        failures.append("live_measurement_evidence_missing")
    if not failures:
        try:
            workload = strict_json(args.workload.read_text())
            if (workload["schema"] != "m3.load/1" or workload["source"] != "hardware"
                    or workload["profile"] != args.profile or workload["cpu_count"] != 2
                    or workload["memory_gib"] != 3 or workload["page_size"] != FIRST_SCREEN_LIMIT
                    or not workload["version"] or not workload["snapshot"]
                    or workload["cache"] not in {"cold", "warm"}):
                raise ValueError("Invalid environment evidence")
            workload_run = run_id(workload["run_id"])
            if any(row["eligible"] is not True or run_id(row["run_id"]) != workload_run
                   for row in workload["cases"]):
                raise ValueError("Fixed eligible workload required")
            origin = test_origin(os.environ["M3_E2E_ORIGIN"])
            credentials = strict_json(os.environ["M3_E2E_CREDENTIALS_JSON"])
            protocol_profile = "batch" if args.profile == "batch" else "stock"
            queries = workload["cases"]
            if not queries or any(row["kind"] not in {"song", "album", "artist"} for row in queries):
                raise ValueError("Invalid workload")

            def runner(query, *, deadline):
                matched = asyncio.run(replay_one(query, protocol_profile, origin, credentials,
                                                 deadline=max(.001, deadline - time.monotonic())))
                bounded = matched and first_screen_count(query, protocol_profile) <= FIRST_SCREEN_LIMIT
                return {"status": "success" if bounded else "error"}

            run = _run_load(queries, runner, qps=QPS, concurrency=CONCURRENCY, warmup=0,
                            duration=args.duration, timeout_ms=5000)
            evidence = strict_json(args.evidence.read_text())
            if (evidence["schema"] != "m3.measurements/1" or evidence["source"] != "hardware"
                    or evidence["profile"] != args.profile or evidence["duration_seconds"] != args.duration):
                raise ValueError("Invalid telemetry")
            if run_id(evidence["run_id"]) != workload_run:
                raise ValueError("Telemetry run mismatch")
            measurements, failures = evaluate(run["samples"], evidence, args.profile, args.duration)
        except Exception:  # noqa: BLE001 -- no host, credentials, ID or exception in public report
            failures.append("measurement_or_environment_invalid")
    report = {"schema": "m3.benchmark/1", "profile": args.profile, "passed": not failures,
              "failure_reasons": sorted(set(failures)), "duration_seconds": args.duration,
              "qps": QPS, "concurrency": CONCURRENCY, **measurements}
    write_report(args.output, report)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
