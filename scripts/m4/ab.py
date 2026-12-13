"""Compare frozen final observations without publishing queries or result IDs."""

import argparse
import re
import sys
from pathlib import Path
from statistics import fmean

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts import m2_replay as m2


def validate_manifest(manifest):
    if (
        not isinstance(manifest, dict)
        or manifest.get("stage") != "formal"
        or manifest.get("version") != 1
    ):
        return ["unfrozen"]
    errors = []
    try:
        cases = manifest["cases"]
        if not isinstance(cases, list):
            return ["unfrozen"]
        if len(cases) < 260:
            errors.append("count")
        errors.extend(
            "bucket:" + b if b in m2.MAIN_BUCKETS else b
            for b in m2.validate_coverage(cases)["errors"]
        )
        digest = manifest["snapshot_hash"]
        if not re.fullmatch("[a-f0-9]{64}", digest) or any(
            c["snapshot_hash"] != digest for c in cases
        ):
            errors.append("snapshot_hash")
        seen = set()
        for c in cases:
            if c["case_id"] in seen:
                errors.append("duplicate")
                break
            seen.add(c["case_id"])
            if not c["case_id"] or c["target_status"] not in ("present", "absent", "negative"):
                errors.append("unfrozen")
                break
    except (LookupError, TypeError, AttributeError):
        errors.append("unfrozen")
    return errors


def score(cases, results, folds):
    recall, mrr, ndcg, hits, refusals = [], [], [], [], []
    empty = 0
    for case in cases:
        ranked = results[case["case_id"]]["ranked"][:10]
        ids = [m2._hit(h)["id"] for h in ranked]
        empty += not ids
        if case["target_status"] != "present":
            refusals.append(not ids)
            continue
        labels = case["relevance"]
        relevant = {k for k in labels if m2._grade(labels, k) >= 2}
        if not relevant or not set(ids) <= labels.keys():
            raise ValueError("Incomplete judgments")
        recall.append(len(relevant.intersection(ids)) / len(relevant))
        mrr.append(next((1 / i for i, k in enumerate(ids, 1) if k in relevant), 0))
        ndcg.append(m2.ndcg_at_10(ranked, labels))
        hits.append(m2.hit_at_3(ranked, labels))
    return {
        "recall_at_10": fmean(recall or [0]),
        "mrr_at_10": fmean(mrr or [0]),
        "ndcg_at_10": fmean(ndcg or [0]),
        "hit_at_3": fmean(hits or [0]),
        "zero_result_rate": empty / max(len(cases), 1),
        "false_fold_rate": folds / max(len(cases), 1),
        "refusal_accuracy": fmean(refusals or [0]),
    }


def compare(manifest_cases, baseline, candidate, *, smoke=False):
    cases = list(manifest_cases)
    buckets = {*m2.MAIN_BUCKETS, *(c["primary_bucket"] for c in cases)}
    groups = {b: [c for c in cases if c["primary_bucket"] == b] for b in sorted(buckets)}
    groups["all"] = cases
    top, metrics, by_bucket = {}, {}, {}
    errors = set()
    negatives = []
    for name, run in zip(m2.ADAPTERS, (baseline, candidate)):
        if run["backend"] != name or any(c["snapshot_hash"] != run["snapshot_hash"] for c in cases):
            raise ValueError("Observation mismatch")
        results = run["results"]
        if set(results) != {c["case_id"] for c in cases} or not isinstance(
            run["fixed_failures"], list
        ):
            raise ValueError("Incomplete observations")
        for field in ("unauthorized", "wrong_folds", "negative_false_hits"):
            if type(run[field]) is not int or run[field] < 0:
                raise ValueError("Invalid audit")
        if run["unauthorized"]:
            errors.add("authorization")
        if run.get("ai", False) is not False or run.get("warmup", 0) != 0:
            raise ValueError("Contaminated observations")
        errors.update("fixed:" + key for key in run["fixed_failures"])
        top[name] = {
            k: [m2._hit(h)["id"] for h in row["ranked"][:10]] for k, row in results.items()
        }
        negatives.append(
            {
                c["case_id"]
                for c in cases
                if c["target_status"] != "present" and top[name][c["case_id"]]
            }
        )
        for c in cases:
            key = c["case_id"]
            row = results[key]
            ranked = row["ranked"]
            if not isinstance(ranked, list) or type(row.get("wrong_fold", False)) is not bool:
                raise ValueError("Invalid observation")
            if any(row.get(k) for k in ("unauthorized", "acl_errors", "wrong_user_state")):
                errors.add("authorization")
            if row.get("wrong_fold") and not baseline["results"][key].get("wrong_fold"):
                errors.add("wrong_fold")
            # Minimal smoke exports carry IDs only. Evidence-dependent rules need
            # a full observation. Always check the ID-based ordering constraints.
            if smoke and all(isinstance(h, dict) and set(h) == {"id"} for h in ranked):
                rules = {
                    k: v
                    for k, v in c["ordering_assertions"].items()
                    if k not in ("spans", "main_artist")
                }
                c = dict(c, ordering_assertions=rules)
            if m2.check_ordering(c, ranked):
                errors.add("fixed:" + key)
        by_bucket[name] = {}
        for b, rows in groups.items():
            folds = (
                run["wrong_folds"]
                if b == "all"
                else sum(results[c["case_id"]].get("wrong_fold", False) for c in rows)
            )
            by_bucket[name][b] = score(rows, results, folds)
        metrics[name] = by_bucket[name]["all"]
    if candidate["wrong_folds"] > baseline["wrong_folds"]:
        errors.add("wrong_fold")
    if (
        negatives[1] - negatives[0]
        or candidate["negative_false_hits"] > baseline["negative_false_hits"]
    ):
        errors.add("negative_false_hit")
    deltas = {}
    for b in groups:
        a, z = (by_bucket[name][b] for name in m2.ADAPTERS)
        deltas[b] = {key: z[key] - a[key] for key in a}
        for key in ("recall_at_10", "mrr_at_10", "ndcg_at_10"):
            if deltas[b][key] < 0:
                errors.add(key if b == "all" else key + ":" + b)
    return {
        "passed": not errors,
        "regressions": sorted(errors),
        "metrics": metrics,
        "buckets": by_bucket,
        "top10": top,
        "deltas": deltas,
    }


def replay(args):
    original_digest = m2.sha256(args.manifest)
    manifest = m2.read_json(args.manifest)
    if original_digest != m2.sha256(args.manifest):
        raise ValueError("Manifest changed during read")
    if not args.smoke and (errors := validate_manifest(manifest)):
        return {"passed": False, "blocked": True, "manifest_errors": errors}
    cases = manifest if isinstance(manifest, list) else manifest["cases"]
    if not cases or args.backends != ",".join(m2.ADAPTERS):
        raise ValueError("Invalid inputs")
    runs = [m2.read_json(path) for path in (args.baseline, args.candidate)]
    bound = any("binding" in run for run in runs) or "binding" in manifest or args.require_binding
    if bound:
        adapters = []
        for name, run in zip(m2.ADAPTERS, runs):
            if run["manifest_sha256"] != original_digest:
                raise ValueError("Changed labels")
            adapter = m2.build_adapter(name, run["binding"])
            adapter.observations(cases, run)
            if (
                isinstance(manifest, dict)
                and "binding" in manifest
                and manifest["binding"] != run["binding"]
            ):
                raise ValueError("Manifest binding mismatch")
            adapters.append(adapter)
        m2.verify_binding(*adapters)
    report = compare(cases, *runs, smoke=args.smoke)
    report["binding_verified"] = bound
    audits = [
        m2.evaluate_replay(
            cases,
            r,
            snapshot_hash=r["snapshot_hash"],
            stage="authorized" if bound and not args.smoke else None,
        )
        for r in runs
    ]
    report["candidates"] = {name: a["candidates"] for name, a in zip(m2.ADAPTERS, audits)}
    report["m2_failures"] = {name: audit["failures"] for name, audit in zip(m2.ADAPTERS, audits)}
    if not args.smoke:
        for audit in audits:
            failures = set(audit["failures"])
            if bound and (
                not audit["candidates"]
                or audit["candidates"]["positive_count"]
                != sum(c["target_status"] == "present" for c in cases)
            ):
                failures.add("candidate_coverage")
            if not bound and not any("fixed" in c["tags"] for c in cases):
                failures.discard("fixed_coverage")
                failures.difference_update("coverage:" + b for b in m2.OTHER_BUCKETS)
            report["regressions"].extend(failures)
    elif any("authorization" in audit["failures"] for audit in audits):
        report["regressions"].append("authorization")
    if args.details:
        m2.write_json(args.details, report["top10"])
    del report["top10"]
    safe = (*m2.MAIN_BUCKETS, *m2.OTHER_BUCKETS, "negative", "all")
    for values in [report["deltas"], *report["buckets"].values()]:
        for key in list(values):
            if key not in safe:
                del values[key]

    def public(code):
        prefix, sep, suffix = code.partition(":")
        return code if not sep or (prefix != "fixed" and suffix in safe) else prefix

    report["regressions"] = sorted({public(code) for code in report["regressions"]})
    report["passed"] = not report["regressions"]
    report["quality_gate_passed"] = bound and not args.smoke and report["passed"]
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("manifest", "baseline", "candidate", "report", "details"):
        parser.add_argument("--" + key, type=Path, required=key == "manifest")
    parser.add_argument("--backends", required=True)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--require-binding", action="store_true")
    args = parser.parse_args(argv)
    try:
        report = replay(args)
    except (OSError, ValueError, TypeError, LookupError, AttributeError):
        report = {"passed": False, "blocked": True}
    report.update(
        stage="smoke" if args.smoke else "formal",
        release_passed=report["passed"] and not args.smoke,
    )
    m2.write_json(args.report, report)
    return int(not report["passed"])


if __name__ == "__main__":
    raise SystemExit(main())
