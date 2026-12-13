"""Open-loop M2 load driver and release gates. See docs/m2-validation.md."""

from __future__ import annotations

import argparse
import hashlib
import heapq
import itertools
import json
import math
import os
import platform
import random
import re
import sqlite3
import sys
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit

if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.m2_replay import KINDS, Catalog, git_sha, read_json, read_rows, sha256, write_json

MIB = 1024**2
GIB = 1024**3
SCENARIOS = ("hot", "cold", "build", "build_concurrent", "native")
STATUSES = ("success", "partial", "timeout", "rejected", "error", "fallback")
CONFIG_NUMBERS = ("workers", "connections", "read_cache_mib", "write_cache_mib", "mmap_bytes",
                  "qps", "concurrency", "warmup_seconds", "duration_seconds", "seed")


def _fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def _number(value):
    return value if type(value) in (int, float) and 0 <= value <= sys.float_info.max else None


def _validate_numbers(record, fields):
    if any(_number(record[key]) is None for key in fields if key in record):
        raise ValueError("Invalid numeric field")


def _safe_config(config):
    # No caller-provided keys or strings cross the public report boundary.
    legacy = config.get("legacy_index")
    return {"sha256": _fingerprint(config), "legacy_index": legacy if type(legacy) is bool else _number(legacy),
            **{k: _number(config.get(k)) for k in CONFIG_NUMBERS}}


def _public_samples(samples):
    enums = {"status": (*STATUSES, "complete", "hard"), "kind": KINDS,
             "profile": ("normal", "deep", "sort", "capacity", "refresh", "large", "high_rtt"),
             "stop_reason": ("complete", "cap", "soft", "hard", "unavailable")}
    return [{k: (v if v in enums[k] else "unknown") if k in enums else
             [_fingerprint(item) for item in v] if k == "ids" else v if type(v) is bool else _number(v)
             for k, v in sample.items()} for sample in samples]


def nearest_rank(values, p):
    """Nearest rank for a probability in (0, 1]; no interpolation."""
    if not 0 < p <= 1:
        raise ValueError("Percentile out of range")
    ordered = sorted(values)
    if not ordered or any(_number(v) is None for v in ordered):
        raise ValueError("Missing or invalid observations")
    return ordered[math.ceil(p * len(ordered)) - 1]


def percentiles(values):
    values = list(values)
    return {f"p{p}_ms": nearest_rank(values, p / 100) if values else None for p in (50, 95, 99)}


def _status(sample):
    status = sample.get("status", "success")
    if status in ("ok", "complete"):
        status = "success"
    hard = bool(status == "hard" or sample.get("hard_deadline") or sample.get("stop_reason") == "hard")
    if sample.get("rejected"):
        status = "rejected"
    elif sample.get("timeout"):
        status = "timeout"
    elif status == "high_confidence_partial" or sample.get("high_confidence_partial"):
        status = "partial"
    elif (status == "partial" and not (sample.get("high_confidence") or sample.get("usable_high_confidence"))) or (
        hard and status in ("success", "hard")
    ):
        status = "timeout"
    elif sample.get("fallback") and status == "success":
        status = "fallback"
    return (status if status in STATUSES else "error"), hard


def _latency(sample):
    if "scheduled_at" in sample and "finished_at" in sample:
        return round((sample["finished_at"] - sample["scheduled_at"]) * 1000, 6)
    if "scheduled_ms" in sample and "finished_ms" in sample:
        return sample["finished_ms"] - sample["scheduled_ms"]
    return sample["latency_ms"]


def summarize_samples(samples):
    """All arrivals participate, including queueing, empty responses and failures."""
    samples = list(samples)
    n = len(samples)
    outcomes = [_status(s) for s in samples]
    counts = Counter(status for status, _ in outcomes)
    hard = sum(h for _, h in outcomes)
    queue = [s.get("queue_ms", 0) for s in samples]
    usable = counts["success"] + counts["partial"]
    return {
        "arrivals": n, **percentiles(_latency(s) for s in samples),
        "queue": percentiles(queue), "queued": sum(q > 0 for q in queue),
        **{k: counts[k] for k in STATUSES}, "hard_deadline": hard,
        "hard_deadline_rate": hard / n if n else 0,
        "success_rate": counts["success"] / n if n else 0,
        "availability": usable / n if n else 0, "failure_rate": (n - usable) / n if n else 1,
        "fallback_rate": sum(bool(s.get("fallback")) or status == "fallback"
                             for s, (status, _) in zip(samples, outcomes)) / n if n else 0,
    }


def _native_stats(samples):
    eligible = [s for s in samples if s.get("eligible", True) and s.get("profile", "normal") == "normal"]
    stats = summarize_samples(samples)
    for key in ("local_ms", "upstream_ms", "assembly_ms"):
        values = [s[key] for s in samples if s.get(key) is not None]
        stats[key] = {**percentiles(values), "count": len(values)}
    stats["eligible"] = len(eligible)
    stats["normal"] = percentiles(_latency(s) for s in eligible)
    for field in ("enhanced", "saturated", "full_page"):
        stats[field + "_rate"] = sum(bool(s.get(field)) for s in eligible) / len(eligible) if eligible else 0
    stats["acl_errors"] = sum(s.get("acl_errors", 0) + int(bool(s.get("wrong_user_state"))) for s in samples)
    return stats


def read_pss_bytes(pid, proc_root="/proc"):
    with (Path(proc_root) / str(pid) / "smaps_rollup").open() as stream:
        for line in stream:
            if line.startswith("Pss:"):
                _, kb, unit = line.split()
                if unit == "kB" and int(kb) >= 0:
                    return int(kb) * 1024
    raise ValueError("Missing Pss")


def total_pss_bytes(pids, proc_root="/proc"):
    pids = set(pids)
    if not pids:
        raise ValueError("Empty search process set")
    return sum(read_pss_bytes(pid, proc_root) for pid in pids)


def disk_usage(generation, workspace, previous=None):
    """Actual logical bytes; a WAL belongs to its directory *and* the WAL breakdown."""
    generation, workspace = Path(generation).resolve(), Path(workspace).resolve()
    if generation.is_file():
        generation = generation.parent
    if not generation.is_dir() or not generation.is_relative_to(workspace):
        raise ValueError("Generation outside workspace")
    sizes = dict.fromkeys(("active", "previous", "stage", "other", "wal", "db", "manifest", "sidecars"), 0)
    for path in workspace.rglob("*"):
        if path.is_symlink():
            raise ValueError("Unaccounted link in workspace")
        if not path.is_file():
            continue
        n = path.stat().st_size
        if path.is_relative_to(generation):
            group = "active"
            part = {"catalog.db": "db", "manifest.json": "manifest"}.get(path.name, "sidecars")
            sizes[part] += n
        elif previous and path.is_relative_to(generation.parent / previous):
            group = "previous"
        elif any(p.startswith((".build-", "stage")) for p in path.relative_to(workspace).parts):
            group = "stage"
        else:
            group = "other"
        sizes[group] += n
        if path.name.endswith("-wal"):
            sizes["wal"] += n
    sizes["generation_bytes"] = sizes["active"]
    sizes["workspace_bytes"] = sum(sizes[k] for k in ("active", "previous", "stage", "other"))
    return sizes


def _read_optional(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def _public_cgroup(cgroup):
    formats = {"cpu.max": r"(?:max|[0-9]+) [0-9]+", "memory.max": r"max|[0-9]+",
               "cpuset.cpus.effective": r"(?:[0-9]+(?:-[0-9]+)?(?:,[0-9]+(?:-[0-9]+)?)*)?"}
    values = {key: _read_optional(cgroup / key) for key in formats}
    return {key: value if value is not None and re.fullmatch(formats[key], value) else None
            for key, value in values.items()}


def _resource_probe(catalog, config, scenario):
    cgroup = Path(config.get("cgroup", "/sys/fs/cgroup"))
    root = catalog.database.parent.parent
    workspace = config.get("workspace", root)

    def probe():
        pids = config.get("pids", [])
        if config.get("process_cgroup"):
            pids = [int(p) for p in (Path(config["process_cgroup"]) / "cgroup.procs").read_text().split()]
        if scenario != "native":
            pids = [os.getpid(), *pids]
        previous = read_json(root / "active.json")["previous"]
        memory = _number(int((cgroup / "memory.current").read_text()))
        if memory is None:
            raise ValueError("Invalid resource observation")
        return {"pss_bytes": total_pss_bytes(pids), "processes": len(set(pids)), "memory_current": memory,
                **disk_usage(catalog.database.parent, workspace, previous)}

    return probe


def resource_summary(samples, *, build=False):
    valid = [s for s in samples if "error" not in s]
    failures = []
    if not valid or len(valid) != len(samples):
        failures.append("resource_coverage")
    if not valid:
        return {"samples": 0, "failures": failures}
    peaks = {k: max(s[k] for s in valid) for k in valid[0] if k != "sample_at"}
    pss95 = nearest_rank([s["pss_bytes"] for s in valid], .95)
    memory95 = nearest_rank([s["memory_current"] for s in valid], .95)
    checks = {
        "pss_bytes": peaks["pss_bytes"] <= (650 if build else 320) * MIB,
        "memory_current": peaks["memory_current"] <= 900 * MIB if build else memory95 <= 550 * MIB,
        "generation_bytes": peaks["generation_bytes"] <= 1.4 * GIB,
        "workspace_bytes": peaks["workspace_bytes"] <= 6 * GIB,
    }
    failures.extend(k for k, passed in checks.items() if not passed)
    return {"samples": len(valid), "peaks": peaks, "pss_p95_bytes": pss95,
            "memory_current_p95": memory95, "failures": failures}


def _workload(queries, seed):
    """Round robin over (bucket, kind), shuffling only within a frozen cycle."""
    groups = defaultdict(list)
    for query in queries:
        groups[query.get("primary_bucket", "other"), query["kind"]].append(query)
    if not groups:
        raise ValueError("Empty workload")
    randomizer = random.Random(seed)
    keys = sorted(groups)
    randomizer.shuffle(keys)
    streams = []
    for key in keys:
        randomizer.shuffle(groups[key])
        streams.append(itertools.cycle(groups[key]))
    for stream in itertools.cycle(streams):
        yield next(stream)


def _measure(runner, query, sequence, scheduled, clock, timeout_ms):
    start = clock()
    wait = max(0.0, (start - scheduled) * 1000)
    try:
        if timeout_ms and wait >= timeout_ms:
            observation = {"status": "timeout"}
        else:
            observation = runner(query, deadline=start + max(0, (timeout_ms or 5000) - wait) / 1000)
    except TimeoutError:
        observation = {"status": "timeout"}
    except (BlockingIOError, ConnectionRefusedError):
        observation = {"status": "rejected"}
    except Exception:  # noqa: BLE001 - failed runner calls must still count as arrivals.
        observation = {"status": "error"}
    finish = clock()
    sample = {"sequence": sequence, "kind": query["kind"], "scheduled_at": scheduled,
              "started_at": start, "finished_at": finish, "queue_ms": round(wait, 6),
              "profile": query.get("profile", "normal"), "eligible": query.get("eligible", True)}
    sample["latency_ms"] = _latency(sample)
    for key in ("stop_reason", "high_confidence", "high_confidence_partial", "fallback", "enhanced",
                "saturated", "full_page", "acl_errors", "wrong_user_state", "local_ms", "upstream_ms",
                "assembly_ms", "missing_ranker"):
        if key in observation:
            sample[key] = observation[key]
    normalized, sample["hard_deadline"] = _status(observation)
    original = observation.get("status")
    sample["status"] = original if (original, normalized) in {
        ("complete", "success"), ("hard", "timeout")
    } else normalized
    sample.update({k: observation[k] for k in ("ids", "usable_high_confidence") if k in observation})
    if timeout_ms and sample["latency_ms"] >= timeout_ms and sample["status"] != "rejected":
        sample["status"] = "timeout"
        sample.pop("high_confidence_partial", None)
    return sample


def _run_load(queries, runner, *, qps=5, concurrency=4, warmup=300, duration=1800, seed=0,
                  clock=time.monotonic, sleep=time.sleep, sampler=None, timeout_ms=None):
    """Run a fixed schedule. Inject a monotonic clock/sleep pair for deterministic simulations."""
    if (not all(math.isfinite(v) for v in (qps, warmup, duration)) or qps <= 0 or concurrency < 1
            or duration <= 0 or warmup < 0 or (timeout_ms is not None and timeout_ms <= 0)):
        raise ValueError("Invalid load parameters")
    stream = _workload(queries, seed)
    warm_count, count = math.ceil(warmup * qps), math.ceil(duration * qps)
    resources, samples = [], []
    stopped = threading.Event()

    def sample_once():
        at = clock()
        try:
            resources.append({"sample_at": at, **sampler()})
        except (OSError, ValueError, KeyError):
            resources.append({"sample_at": at, "error": "unavailable"})

    def monitor():
        for second in itertools.count():
            if stopped.wait(max(0, origin + second - clock())):
                return
            sample_once()

    def wait_until(t):
        if (delay := t - clock()) > 0:
            sleep(delay)

    origin = clock() + warmup
    if clock is time.monotonic:
        # Waiting for a future in the submission loop would silently turn this into closed load.
        thread = threading.Thread(target=monitor, daemon=True) if sampler else None
        if thread:
            thread.start()
        try:
            with ThreadPoolExecutor(max_workers=concurrency) as workers:
                pending = []
                for i in range(-warm_count, count):
                    due = origin + i / qps
                    wait_until(due)
                    pending.append(workers.submit(_measure, runner, next(stream), i, due, clock, timeout_ms))
                wait_until(origin + duration)
                samples = [future.result() for future in pending[warm_count:]]
        finally:
            stopped.set()
            if thread:
                thread.join()
    else:
        # Virtual slots let a fake clock advance inside a synchronous runner without wall sleeps.
        slots = [origin - warmup] * concurrency
        for i in range(-warm_count, count):
            due = origin + i / qps
            start = max(due, heapq.heappop(slots))
            wait_until(start)
            offset = clock() - start
            sample = _measure(runner, next(stream), i, due, lambda offset=offset: clock() - offset, timeout_ms)
            heapq.heappush(slots, sample["finished_at"])
            if i >= 0:
                samples.append(sample)
                if sampler and (not resources or clock() - resources[-1]["sample_at"] >= 1):
                    sample_once()
    return {"samples": samples, "resource_samples": resources, "metrics": summarize_samples(samples)}


def _local_runner(catalog):
    def run(query, *, deadline=None):
        result = catalog(query)
        reason = result["stop_reason"]
        if "ranked" not in result:
            return {"status": "error", "missing_ranker": True}
        if reason == "unavailable":
            return {"status": "rejected"}
        # The T-05 contract only retains proven high-confidence evidence at hard cutoff.
        partial = reason in ("hard", "soft") and bool(result["ranked"])
        return {"status": "timeout" if reason in ("soft", "hard") and not partial else "success",
                "stop_reason": reason, "high_confidence_partial": partial}
    return run


def _native_runner(client, base):
    import httpx

    url = urlsplit(base)
    if url.scheme not in ("http", "https") or not url.hostname or url.username or url.query or url.fragment:
        raise ValueError("Invalid test origin")

    def run(query, *, deadline=None):
        kind = query["kind"]
        if kind not in KINDS:
            raise ValueError("Unknown collection")
        start, size = query.get("start", 0), query.get("page_size", 20)
        params = [("title" if kind == "song" else "name", query["query"]),
                  ("_start", start), ("_end", start + size)]
        params.extend(("library_id", library) for library in query["scope"])
        if "sort" in query:
            params.append(("_sort", query["sort"]))
        # A fresh Request never inherits cookies from another response. The test gateway
        # supplies isolated caller context and collects private phase telemetry out of band.
        try:
            response = client.send(httpx.Request("GET", base.rstrip("/") + "/api/" + kind, params=params))
        except httpx.TimeoutException as exc:
            raise TimeoutError from exc
        if response.status_code in (429, 503):
            return {"status": "rejected"}
        if response.status_code != 200 or not isinstance(items := response.json(), list):
            return {"status": "error"}
        allowed = query.get("authorized_ids")
        errors = sum(not row.get("id") or (allowed is not None and row["id"] not in allowed) for row in items)
        return {"full_page": len(items) == size, "acl_errors": errors}
    return run


def _join_native(samples, records):
    # Do not infer enhancement / fallback or a correct user state from HTTP 200.
    timings = ("local_ms", "upstream_ms", "assembly_ms")
    flags = ("enhanced", "fallback", "saturated", "wrong_user_state")
    for row in records:
        _validate_numbers(row, ("sequence", "acl_errors", *timings))
        if any(type(row[key]) is not bool for key in flags if key in row):
            raise ValueError("Invalid telemetry flag")
    telemetry = {row["sequence"]: row for row in records}
    if len(telemetry) != len(records):
        raise ValueError("Duplicate telemetry sequence")
    for sample in samples:
        row = telemetry.get(sample["sequence"], {})
        for key in (*flags, *timings, "acl_errors"):
            if key in row:
                sample[key] = row[key] + sample.get(key, 0) if key == "acl_errors" else row[key]
        sample["telemetry_complete"] = all(k in row for k in (*flags, *timings, "acl_errors"))


def evaluate_benchmark(samples, scenario, *, network="local", evidence=None):
    if evidence is None:
        evidence = {}
    if not isinstance(evidence, dict):
        raise TypeError("Invalid evidence object")
    failures, extra = [], {}
    metrics = summarize_samples(samples)
    if not samples:
        return {"passed": False, "release_passed": False,
                "metrics": metrics, "failures": ["no_arrivals"]}
    if any(s.get("missing_ranker") for s in samples):
        failures.append("missing_final_ranking")
    if metrics["success_rate"] < .99:
        failures.append("success_rate")
    if any(s.get("acl_errors") or s.get("wrong_user_state") for s in samples):
        failures.append("authorization")
    if scenario == "hot":
        if metrics["availability"] < 0.99:
            failures.append("availability")
        if metrics["p95_ms"] > 80:
            failures.append("p95_ms")
        if metrics["p99_ms"] > 150:
            failures.append("p99_ms")
    elif scenario == "cold":
        extra["first_query_ms"] = _latency(samples[0])
        if metrics["p95_ms"] > 250 or metrics["availability"] < 1:
            failures.append("cold_latency")
        if len(samples) < 2 or evidence.get("cold_verified") is not True:
            failures.append("cold_coverage")
    elif scenario in ("build", "build_concurrent"):
        windows = evidence.get("build_windows", [])
        if not isinstance(windows, (list, tuple)) or any(
            not isinstance(window, (list, tuple)) or len(window) != 2
            or any(_number(bound) is None for bound in window) or window[0] >= window[1]
            for window in windows
        ):
            raise ValueError("Invalid build windows")
        active = [s for s in samples if any(a <= s["scheduled_at"] < b for a, b in windows)]
        extra["during_build"] = summarize_samples(active)
        if (not active or extra["during_build"]["p95_ms"] > 120
                or extra["during_build"]["success_rate"] < .99):
            failures.append("build_latency")
        for field in ("full_build", "resumed", "wal_ok", "no_swapping", "no_oom"):
            if evidence.get(field) is not True:
                failures.append(field)
        baseline = _number(evidence.get("write_baseline_p95_ms"))
        loaded = _number(evidence.get("write_build_p95_ms"))
        extra["build_pause_ms"] = _number(evidence.get("build_pause_ms"))
        ratio = _number(loaded / baseline) if baseline and loaded is not None else None
        extra["write_increase"] = ratio - 1 if ratio is not None else None
        if ratio is None or loaded > 1.2 * baseline:
            failures.append("write_p95")
        if extra["build_pause_ms"] is None:
            failures.append("build_pause")
    elif scenario == "native":
        extra["native"] = _native_stats(samples)
        extra["kinds"] = {k: _native_stats([s for s in samples if s["kind"] == k]) for k in KINDS}
        extra["profiles"] = {k: _native_stats([s for s in samples if s.get("profile") == k])
                             for k in ("deep", "sort", "capacity", "refresh", "large", "high_rtt")}
        for key, group in {"all": extra["native"], **extra["kinds"]}.items():
            if group["success_rate"] < .99:
                failures.append("success_rate:" + key)
            if not group["eligible"] or group["enhanced_rate"] < 0.95:
                failures.append("enhancement:" + key)
            if group["eligible"] and group["normal"]["p95_ms"] > (220 if network == "local" else 650):
                failures.append("native_latency:" + key)
        if extra["native"]["acl_errors"]:
            failures.append("authorization")
        if not all(s.get("telemetry_complete") for s in samples):
            failures.append("native_telemetry")
        if not all(group["arrivals"] for group in extra["profiles"].values()):
            failures.append("native_coverage")
    else:
        raise ValueError("Unknown scenario")
    return {"passed": not failures, "release_passed": not failures,
            "metrics": metrics, "failures": failures, **extra}


def _metadata(args, catalog, config):
    # Deliberately after measurement: hashing or dbstat would warm a cold catalog.
    with closing(sqlite3.connect(catalog.database.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        fts5 = db.execute("SELECT 1 FROM pragma_module_list WHERE name='fts5'").fetchone() is not None
        try:
            # SQLite object names can contain caller-provided text.
            dbstat = {_fingerprint(name): size for name, size in
                      db.execute("SELECT name,sum(pgsize) FROM dbstat GROUP BY name")}
        except sqlite3.OperationalError:
            dbstat = None
    cgroup = Path(config.get("cgroup", "/sys/fs/cgroup"))
    cpu = (_read_optional("/proc/cpuinfo") or "").splitlines()
    _validate_numbers({"deletion_epoch": catalog.epoch}, ("deletion_epoch",))
    _validate_numbers(catalog.counts, KINDS)
    return {
        "git_sha": git_sha(), "generation_sha256": sha256(catalog.database),
        "generation_id": _fingerprint(catalog.generation), "revision": _fingerprint(catalog.revision),
        "deletion_epoch": catalog.epoch,
        "data_sha256": sha256(args.queries), "config_sha256": sha256(args.config) if args.config else None,
        "source_counts": catalog.counts, "source_coverage": _fingerprint(config.get("source_coverage")),
        "scenario": args.scenario, "parallel_build": args.scenario in ("build", "build_concurrent"), "network": args.network,
        "seed": args.seed, "qps": args.qps, "warmup": args.warmup, "duration": args.duration,
        "concurrency": args.concurrency, "timeout_ms": args.timeout_ms, "clock": "monotonic_seconds",
        "python": platform.python_version(), "sqlite": sqlite3.sqlite_version, "fts5": fts5,
        "fts5_version": sqlite3.sqlite_version if fts5 else None, "page_size": page_size, "dbstat": dbstat,
        "cpu": next((s.partition(":")[2].strip() for s in cpu if s.startswith("model name")), platform.machine()),
        "cpu_count": os.cpu_count(), "memory": (_read_optional("/proc/meminfo") or "").splitlines()[:1],
        "ssd": _fingerprint(config.get("ssd")), "rtt_ms": _number(config.get("rtt_ms")),
        "cgroup": _public_cgroup(cgroup),
        "application": _safe_config(config),
    }


def _execute(args):
    config = read_json(args.config) if args.config else {}
    if not isinstance(config, dict):
        raise TypeError("Invalid config object")
    _validate_numbers(config, (*CONFIG_NUMBERS, "rtt_ms", "deletion_epoch"))
    evidence = read_json(args.evidence) if args.evidence else {}
    if not isinstance(evidence, dict):
        raise TypeError("Invalid evidence object")
    queries = read_rows(args.queries)
    catalog = Catalog(args.generation, config)
    settings = {"qps": args.qps, "concurrency": args.concurrency, "warmup": args.warmup,
                "duration": args.duration, "seed": args.seed, "timeout_ms": args.timeout_ms,
                "sampler": _resource_probe(catalog, config, args.scenario)}
    if args.scenario == "native":
        import httpx

        with httpx.Client(trust_env=False, follow_redirects=False, timeout=(args.timeout_ms or 5000) / 1000) as client:
            run = _run_load(queries, _native_runner(client, config["native_url"]), **settings)
    else:
        run = _run_load(queries, _local_runner(catalog), **settings)
    catalog.check_frozen()
    samples = run["samples"]
    if args.scenario == "native":
        _join_native(samples, read_rows(args.telemetry) if args.telemetry else [])
    if args.scenario == "cold":
        # Only the first query of each fresh process qualifies. Join prior trials by fingerprint.
        samples = samples[:1]
        for path in args.cold_trial:
            prior = read_json(path)
            old = prior["metadata"]
            if (old["scenario"] != "cold" or _number(old["warmup"]) != 0
                    or old["generation_id"] != _fingerprint(catalog.generation)
                    or old["data_sha256"] != sha256(args.queries) or prior["cold_verified"] is not True):
                raise ValueError("Incompatible cold trial")
            first = prior["cold_first"]
            _validate_numbers(first, ("scheduled_at", "finished_at", "scheduled_ms", "finished_ms",
                                      "latency_ms", "queue_ms"))
            samples.append(first)
    report = evaluate_benchmark(samples, args.scenario, network=args.network, evidence=evidence)
    report["metadata"] = meta = _metadata(args, catalog, config)
    report["resources"] = resource_summary(run["resource_samples"], build=args.scenario in ("build", "build_concurrent"))
    failures = report["failures"]
    failures.extend(report["resources"]["failures"])
    if args.scenario == "cold":
        report.update(cold_first=_public_samples(samples[:1])[0],
                      cold_verified=evidence.get("cold_verified") is True)
        if args.warmup or len({s["scheduled_at"] for s in samples}) != len(samples):
            failures.append("cold_trials")
    elif (args.qps != 5 or args.concurrency != 4 or args.warmup < 300 or args.duration < 1800
          or len(samples) < 9000):
        failures.append("load_coverage")
    if not meta["fts5"] or not meta["git_sha"] or not meta["dbstat"]:
        failures.append("runtime_metadata")
    if (config.get("workers") != 1 or not 1 <= config.get("connections", 0) <= 4
            or not all(config.get(k) for k in ("ssd", "source_coverage", "target_2c3g"))):
        failures.append("target_metadata")
    if args.scenario == "native" and meta["rtt_ms"] is None:
        failures.append("rtt_ms")
    if config.get("generation_sha256", meta["generation_sha256"]) != meta["generation_sha256"]:
        failures.append("generation_mismatch")
    if args.evidence:
        meta["evidence_sha256"] = sha256(args.evidence)
    if args.telemetry:
        meta["telemetry_sha256"] = sha256(args.telemetry)
    report["passed"] = not failures
    report["release_passed"] = not failures
    if args.raw:
        write_json(args.raw, _public_samples(run["samples"]), lines=True)
    else:
        report["samples"] = _public_samples(run["samples"])
    report["resource_samples"] = run["resource_samples"]
    return report


def evaluate_thresholds(report):
    limits = {
        "hot": {"p95_ms": 80, "p99_ms": 150, "availability": .99},
        "cold": {"p95_ms": 250},
        "build_concurrent": {"p95_ms": 120, "write_p95_increase": .20},
        "native": {"local_p95_ms": 220, "wan_p95_ms": 650, "enhancement_rate": .95,
                   "acl_errors": 0, "caller_state_errors": 0},
        "resources": {"steady_pss_bytes": 320 * MIB, "build_peak_pss_bytes": 650 * MIB,
                      "steady_cgroup_p95_bytes": 550 * MIB,
                      "build_peak_cgroup_bytes": 900 * MIB,
                      "generation_bytes": int(1.4 * GIB), "workspace_peak_bytes": 6 * GIB},
    }
    violations = []
    for section, fields in limits.items():
        for key, limit in fields.items():
            value = report.get(section, {}).get(key)
            lower = key in ("availability", "enhancement_rate")
            if (not isinstance(value, (int, float)) or not math.isfinite(value)
                    or value < 0 or (value < limit if lower else value > limit)):
                violations.append(section + "." + key)
    return {"passed": not violations, "violations": violations}


def validate_run_config(config):
    errors = []
    for key, expected in (("qps", 5), ("concurrency", 4), ("asgi_workers", 1),
                          ("cpu_cores", 2), ("memory_bytes", 3 * GIB)):
        if config.get(key) != expected:
            errors.append(key)
    for key, minimum in (("warmup_seconds", 300), ("duration_seconds", 1800)):
        if config.get(key, 0) < minimum:
            errors.append(key)
    return {"passed": not errors, "errors": errors,
            "expected_arrivals": math.ceil(config.get("qps", 0) * config.get("duration_seconds", 0))}


def summarize_resources(samples):
    result = {}
    for phase, prefix in (("steady", "steady"), ("build", "build_peak")):
        group = [s for s in samples if s.get("phase") == phase]
        totals = [sum(s["pss_by_pid"].values()) for s in group if s.get("pss_by_pid")]
        if totals:
            result[prefix + "_pss_bytes"] = max(totals)
            if phase == "steady":
                result["steady_pss_p95_bytes"] = nearest_rank(totals, .95)
        memory = [s["memory_current"] for s in group if "memory_current" in s]
        if memory:
            result["steady_cgroup_p95_bytes" if phase == "steady" else
                   "build_peak_cgroup_bytes"] = nearest_rank(memory, .95) if phase == "steady" else max(memory)
    return result


def measure_disk(areas):
    measured, seen = {}, set()
    for name, root in areas.items():
        size = 0
        root = Path(root)
        for path in ([root] if root.is_file() else root.rglob("*")):
            if path.is_symlink():
                raise ValueError("Unaccounted disk link")
            if path.is_file() and path.resolve() not in seen:
                seen.add(path.resolve())
                size += path.stat().st_size
        measured[name] = size
    return {"areas": measured, "generation_bytes": measured.get("active", 0),
            "workspace_bytes": sum(measured.values())}


def _snapshot_runner(snapshot):
    """Small SQLite snapshots exercise I/O only; they cannot certify final ranking."""
    def run(query, *, deadline):
        kind = query["kind"]
        if kind not in KINDS:
            raise ValueError("Invalid kind")
        with closing(sqlite3.connect(Path(snapshot).resolve().as_uri() + "?mode=ro", uri=True)) as db:
            tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master")}
            if kind not in tables:
                return {"status": "complete", "ids": [], "missing_ranker": True}
            column = "title" if kind == "song" else "name"
            scope = query["scope"]
            ids = [r[0] for r in db.execute(
                f'SELECT id FROM "{kind}" WHERE "{column}" = ? AND library_id IN '
                f'({",".join("?" for _ in scope)}) LIMIT 300', [query["query"], *scope])]
        return {"status": "complete", "ids": ids, "missing_ranker": True}
    return run


def run_benchmark(*, snapshot, queries, config, clock=None, runner=None, resource_sampler=None):
    rows = read_rows(queries) if isinstance(queries, (str, Path)) else queries
    now = clock.now if clock else time.monotonic
    sleep = clock.sleep if clock else time.sleep
    run = _run_load(rows, runner or _snapshot_runner(snapshot),
                    qps=config.get("qps", 5), concurrency=config.get("concurrency", 4),
                    warmup=config.get("warmup_seconds", 300),
                    duration=config.get("duration_seconds", 1800), seed=config.get("seed", 0),
                    clock=now, sleep=sleep, sampler=resource_sampler)
    samples, metrics = run["samples"], run["metrics"]
    report = {**run, "arrival_count": len(samples), "complete_count": metrics["success"],
              "usable_partial_count": metrics["partial"], "rejected_count": metrics["rejected"],
              "hard_deadline_count": metrics["hard_deadline"],
              "availability": metrics["availability"], "hard_deadline_rate": metrics["hard_deadline_rate"],
              "latency_ms": {k: metrics[k + "_ms"] for k in ("p50", "p95", "p99")}}
    coverage = validate_run_config(config)
    gate = evaluate_benchmark(samples, config.get("scenario", "hot"),
                              network=config.get("network", "local"))
    # A single snapshot scenario has no native audit, side-build or full resource evidence.
    report.update(passed=False, coverage_passed=coverage["passed"],
                  expected_arrivals=coverage["expected_arrivals"], release_passed=False,
                  failure_reasons=coverage["errors"] + gate["failures"] + ["incomplete_release_evidence"])
    path = Path(snapshot)
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        fts = db.execute("SELECT 1 FROM pragma_module_list WHERE name='fts5'").fetchone()
    report["metadata"] = {
        "git_sha": git_sha(), "generation_id": _fingerprint(config.get("generation_id")),
        "data_sha256": sha256(path), "source_coverage": _fingerprint(config.get("source_coverage")),
        "python_version": platform.python_version(), "sqlite_version": sqlite3.sqlite_version,
        "fts5_version": sqlite3.sqlite_version if fts else None, "cpu": platform.processor(),
        "memory": _read_optional("/proc/meminfo"), "ssd": _fingerprint(config.get("ssd")),
        "cgroup": _fingerprint(_read_optional("/proc/self/cgroup")),
        "connections": _number(config.get("connections")),
        "app_config": _safe_config(config), "page_size": page_size,
        "network_rtt_ms": _number(config.get("rtt_ms")),
        "parallel_build": config.get("scenario") in ("build", "build_concurrent"),
        "seed": _number(config.get("seed", 0)),
    }
    if config.get("scenario") == "native":
        report["native"] = {}
        for kind in (*KINDS, "total"):
            group = samples if kind == "total" else [s for s in samples if s["kind"] == kind]
            stats = _native_stats(group)
            report["native"][kind] = {
                "local": stats["local_ms"], "upstream": stats["upstream_ms"],
                "assembly": stats["assembly_ms"], "end_to_end": percentiles(_latency(s) for s in group),
                "enhancement_rate": stats["enhanced_rate"],
                "window_saturation_rate": stats["saturated_rate"],
                "full_page_rate": stats["full_page_rate"], "fallback_rate": stats["fallback_rate"],
                "acl_errors": stats["acl_errors"],
            }
    report["samples"] = _public_samples(samples)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, exit_on_error=False)
    parser.add_argument("--generation", type=Path)
    parser.add_argument("--snapshot", type=Path)
    parser.add_argument("--queries", "--query-set", required=True, type=Path)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--scenario", choices=SCENARIOS, default="hot")
    parser.add_argument("--network", choices=("local", "public"), default="local")
    parser.add_argument("--qps", type=float, default=5)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--warmup", "--warmup-seconds", type=float)
    parser.add_argument("--duration", "--duration-seconds", type=float)
    parser.add_argument("--timeout-ms", type=float)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--output", "--report", type=Path)
    parser.add_argument("--raw", "--samples", type=Path)
    parser.add_argument("--cold-trial", action="append", type=Path, default=[])
    parser.add_argument("--evidence", type=Path, help="Isolated cold or side-build measurements")
    parser.add_argument("--telemetry", type=Path, help="Native phase and ACL audit by arrival sequence")
    try:
        args = parser.parse_args(argv)
    except argparse.ArgumentError:
        write_json(None, {"passed": False, "release_passed": False,
                          "failure_reasons": ["invalid_cli_arguments"]})
        return 2
    try:
        values = (args.qps, args.concurrency, args.warmup, args.duration, args.timeout_ms, args.seed)
        if any(_number(value) is None for value in values if value is not None):
            raise ValueError("Invalid numeric argument")
        if args.warmup is None:
            args.warmup = 0 if args.scenario == "cold" else 300
        if args.duration is None:
            args.duration = 1 / args.qps if args.scenario == "cold" and args.qps > 0 else 1800
        if args.snapshot:
            config = read_json(args.config) if args.config else {}
            config.update(scenario=args.scenario, qps=args.qps, concurrency=args.concurrency,
                          warmup_seconds=args.warmup, duration_seconds=args.duration, seed=args.seed)
            report = run_benchmark(snapshot=args.snapshot, queries=args.queries, config=config)
        elif args.generation:
            report = _execute(args)
        else:
            raise ValueError("Snapshot or generation required")
        write_json(args.output, report)
        return 0 if report.get("release_passed", report.get("passed", False)) else 1
    except (OSError, ValueError, TypeError, LookupError, RuntimeError, ArithmeticError, sqlite3.Error) as exc:
        write_json(args.output, {"passed": False, "release_passed": False,
                                 "failure_reasons": [type(exc).__name__]})
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
