"""Open-loop load against an isolated experiment driver (never a production origin)."""

import argparse
import asyncio
import json
import math
import random
import re
from bisect import bisect_left
from collections import Counter
from pathlib import Path

MOBILE = ("subsonic.search", "subsonic.search2", "subsonic.search3")
ENTRIES = MOBILE + ("native.song", "native.album", "native.artist")
RPC = ("rpc.search", "rpc.rank")
DEPTHS = (0, 10, 100)
HOT = ("晴天", "周杰伦", "夜曲", "zjl", "qingtian", "重庆", "宇多田光")
PEAKS = ("queue_len", "cpu_percent", "pss_mb", "disk_peak_mb", "wal_mb", "io_bytes")


def distribution(rows):
    n = len(rows)
    shares = {key: v / n for key, v in Counter(r["entry"] for r in rows).items()}
    hot = sum(r["query"] in HOT for r in rows)
    return {
        "entries": shares,
        "mobile_share": sum(shares.get(k, 0) for k in MOBILE),
        "hot": hot / n,
        "cold": (n - hot) / n,
        "depths": sorted({r["depth"] for r in rows}),
        "unauthorized": sum(r["authorized"] is False for r in rows),
        "revoked": sum(r["revoked"] is True for r in rows),
    }


def build_plan(
    *,
    users,
    workers,
    qps,
    warmup,
    seconds,
    burst,
    seed,
    rpc_only=False,
    during_build=False,
    delta_rate=0,
    rollback=False,
):
    if min(users, workers, qps, seconds) < 1 or min(warmup, burst, delta_rate) < 0:
        raise ValueError("Invalid scale")
    rng = random.Random(seed)
    n = qps * seconds + burst
    if n % 5 or n < 10:
        raise ValueError("Scale cannot represent the exact traffic mix")
    pool = RPC if rpc_only else ENTRIES
    routes = [pool[i % len(pool)] for i in range(n)]
    heat = [i % 5 != 0 for i in range(n)]
    depths = [DEPTHS[i % 3] for i in range(n)]
    for values in (routes, heat, depths):
        rng.shuffle(values)
    rows = []
    for i, route in enumerate(routes):
        spike = i < burst
        rows.append(
            {
                "at_ms": seconds * 500 if spike else (i - burst) * 1000 / qps,
                "user": f"sim{i % users if spike else rng.randrange(users)}",
                "entry": route,
                "query": rng.choices(HOT, weights=[j**-1.2 for j in range(1, len(HOT) + 1)])[0]
                if heat[i]
                else f"曲目{rng.randrange(20, 1000001)}",
                "depth": depths[i],
                "authorized": i % 100 != 0,
                "revoked": i % 100 == 1,
                "burst": spike,
            }
        )
    rows.sort(key=lambda r: r["at_ms"])
    return {
        "summary": {
            "offered": n,
            "users": users,
            "workers": workers,
            "qps": qps,
            "warmup": warmup,
            "seconds": seconds,
            "burst": burst,
            "seed": seed,
            "during_build": during_build,
            "delta_rate": delta_rate,
            "rollback": rollback,
        },
        "rpc_only": rpc_only,
        "entries": rows,
        "distribution": distribution(rows),
    }


def validate_plan(plan):
    errors = set()
    try:
        rows = plan["entries"]
        s = plan["summary"]
        if len(rows) != s["offered"] or len(rows) != s["qps"] * s["seconds"] + s["burst"]:
            errors.add("offered")
        if not rows:
            return ["offered"]
        actual = distribution(rows)
        declared = plan["distribution"]
        for d in (actual, declared):
            routes = d["entries"]
            if plan["rpc_only"]:
                if not routes or not set(routes) <= set(RPC):
                    errors.add("rpc")
            else:
                for k in ENTRIES:
                    if routes.get(k, 0) < 0.1 or routes.get(k) != actual["entries"].get(k):
                        errors.add("entry:" + k)
                mobile = sum(routes.get(k, 0) for k in MOBILE)
                if (
                    mobile < 0.5 - 1e-12
                    or d["mobile_share"] != mobile
                    or mobile != actual["mobile_share"]
                ):
                    errors.add("mobile_share")
            if d["hot"] != 0.8 or d["cold"] != 0.2:
                errors.add("hot_cold")
            if set(d["depths"]) != set(DEPTHS):
                errors.add("depth")
            for k in ("unauthorized", "revoked"):
                if d[k] < 1 or d[k] != actual[k]:
                    errors.add(k)
        if declared != actual:
            errors.add("distribution")
    except (LookupError, AttributeError, TypeError, ValueError):
        errors.add("invalid_plan")
    return sorted(errors)


def numeric(value):
    return type(value) in (int, float) and value >= 0 and math.isfinite(value)


def validate_report(report, *, smoke=False):
    errors = []
    try:
        text = json.dumps(report, ensure_ascii=False)
        if re.search(r"/(?:root|home|tmp|var|proc|etc|opt|srv|mnt|media)\b", text):
            errors.append("private_path")
        if re.search(
            r"password|passwd|passphrase|token|credential|secret|api_?key|salt|private_key|session_key|bearer\s|ghp_|sk-|AKIA",
            text,
            re.IGNORECASE,
        ):
            errors.append("credential")
        for field in (
            "offered",
            "achieved",
            "source_amplification",
            *PEAKS[:-1],
            "errors",
            "timeouts",
            "window_seconds",
            "measured_seconds",
            "latency_ms.p50",
            "latency_ms.p95",
            "latency_ms.p99",
            "throughput",
            "throughput.offered_qps",
            "throughput.achieved_qps",
        ):
            value = report
            for part in field.split("."):
                value = value.get(part) if isinstance(value, dict) else None
            if not (isinstance(value, dict) if field == "throughput" else numeric(value)):
                errors.append("missing_metric:" + field)
        telemetry = report.get("telemetry") or {}
        if (
            not telemetry.get("source")
            or not numeric(telemetry.get("samples"))
            or telemetry["samples"] < 1
        ):
            errors.append("telemetry_missing")
        if telemetry.get("real") is not True or telemetry.get("source") == "synthetic":
            errors.append("telemetry_not_real")
        if not smoke:
            if report.get("stage") != "formal":
                errors.append("smoke_as_formal")
            if min(report.get("window_seconds", 0), report.get("measured_seconds", 0)) < 1800:
                errors.append("window_too_short")
        elif report.get("stage") != "smoke" or report.get("release_passed"):
            errors.append("smoke_stage")
        if report.get("percentiles_from_all_samples") is not True or any(
            report.get(k) != 0 for k in ("slow_samples_dropped", "dropped")
        ):
            errors.append("slow_samples_dropped")
        if report.get("unauthorized_assertions") != 0:
            errors.append("unauthorized")
        if report.get("offered", 0) <= 0 or not 0 < report.get("achieved", 0) <= report["offered"]:
            errors.append("invalid_counts")
    except (LookupError, TypeError, ValueError, AttributeError, OverflowError):
        errors.append("invalid_report")
    return errors


async def measure(plan, target, smoke):
    import httpx

    loop = asyncio.get_running_loop()
    s = plan["summary"]
    rows = plan["entries"]
    delays = []
    counts = Counter()
    breaches = Counter()
    peaks = Counter(dict.fromkeys(PEAKS, 0))
    recovery = []
    async with httpx.AsyncClient(
        trust_env=False, timeout=10, limits=httpx.Limits(max_connections=s["workers"] * 64)
    ) as client:

        async def send(row, due, warming):
            end = None
            outcome = "errors"
            try:
                response = await client.post(
                    target, json={"request": row, "experiment": s, "warmup": warming}
                )
                end = loop.time()
                data = response.raise_for_status().json()
                if data["user"] != row["user"] or data["acl_ok"] is not True:
                    breaches[row["user"]] += 1
                if (row["revoked"] or not row["authorized"]) and data["outcome"] != "refused":
                    breaches[row["user"]] += 1
                if warming:
                    return
                if data["outcome"] not in ("success", "refused", "timeout", "errors"):
                    raise ValueError
                telemetry = data["telemetry"]
                if telemetry["real"] is not True or not all(
                    numeric(telemetry[k]) for k in (*PEAKS, "source_requests")
                ):
                    raise ValueError
                for k in PEAKS:
                    peaks[k] = max(peaks[k], telemetry[k])
                counts["source"] += telemetry["source_requests"]
                if numeric(data.get("recovery_ms")):
                    recovery.append(data["recovery_ms"])
                counts["samples"] += 1
                outcome = data["outcome"]
            except httpx.TimeoutException:
                end = loop.time()
                outcome = "timeout"
            except (httpx.HTTPError, LookupError, TypeError, ValueError, AttributeError):
                end = loop.time()
            finally:
                if not warming:
                    counts[outcome] += 1
                    delays.append(((end or loop.time()) - due) * 1000)
                    if row["burst"]:
                        counts["burst_" + outcome] += 1

        async def dispatch(warming):
            start = loop.time()
            duration = s["warmup"] if warming else s["seconds"]
            async with asyncio.TaskGroup() as tasks:
                for i in range(duration * s["qps"] if warming else len(rows)):
                    row = rows[i % len(rows)]
                    due = start + (i / s["qps"] if warming else row["at_ms"] / 1000)
                    await asyncio.sleep(max(0, due - loop.time()))
                    tasks.create_task(send(row, due, warming))
                await asyncio.sleep(max(0, start + duration - loop.time()))
            return loop.time() - start

        if s["warmup"]:
            await dispatch(True)
        elapsed = await dispatch(False)
    delays.sort()
    n = len(rows)
    limits = (10, 25, 50, 100, 200, 500, 1000, 3000, 10000)
    histogram = Counter(bisect_left(limits, d) for d in delays)
    achieved = counts["success"] + counts["refused"]
    return dict(
        stage="smoke" if smoke else "formal",
        window_seconds=s["seconds"],
        measured_seconds=elapsed,
        offered=n,
        achieved=achieved,
        dropped=n - len(delays),
        slow_samples_dropped=0,
        percentiles_from_all_samples=len(delays) == n,
        errors=counts["errors"],
        timeouts=counts["timeout"],
        outcomes=dict(counts),
        recovery_ms=max(recovery, default=None),
        histogram_ms={
            "upper_bounds": limits,
            "counts": [histogram[i] for i in range(len(limits) + 1)],
        },
        latency_ms={f"p{p}": delays[math.ceil(n * p / 100) - 1] for p in (50, 95, 99)},
        throughput={"offered_qps": n / s["seconds"], "achieved_qps": achieved / elapsed},
        source_amplification=counts["source"] / n,
        **peaks,
        unauthorized_assertions=sum(breaches.values()),
        users_with_violations=len(breaches),
        telemetry={
            "source": "driver",
            "samples": counts["samples"],
            "real": counts["samples"] == n,
        },
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("users", "workers", "qps", "warmup", "seconds", "burst", "seed"):
        parser.add_argument("--" + name, type=int, required=True)
    for name in ("rpc-only", "during-build", "rollback", "plan-only", "smoke"):
        parser.add_argument("--" + name, action="store_true")
    parser.add_argument("--delta-rate", type=int, default=0)
    parser.add_argument("--target")
    parser.add_argument("--report", type=Path)
    options = vars(parser.parse_args(argv))
    path = options.pop("report")
    target = options.pop("target")
    smoke = options.pop("smoke")
    planning = options.pop("plan_only")
    report = {"stage": "blocked", "blocked": True, "release_passed": False}
    ok = False
    try:
        plan = build_plan(**options)
        if validate_plan(plan):
            raise ValueError
        if planning:
            public = {k: v for k, v in plan.items() if k != "entries"}
            report = {"stage": "plan", "plan": public, "release_passed": False}
            ok = True
        elif target:
            report = asyncio.run(measure(plan, target, smoke))
            errors = validate_report(report, smoke=smoke)
            if options["rollback"] and (
                report["recovery_ms"] is None or report["recovery_ms"] > 3000
            ):
                errors.append("rollback")
            ok = not errors
            report.update(
                violations=errors,
                release_passed=ok and not smoke,
                experiment=plan["summary"],
                distribution=plan["distribution"],
            )
    except (ValueError, OverflowError, ExceptionGroup):
        pass
    output = json.dumps(report, allow_nan=False)
    if path:
        with path.open("x", encoding="utf-8") as stream:
            print(output, file=stream)
    else:
        print(output)
    return int(not ok)


if __name__ == "__main__":
    raise SystemExit(main())
