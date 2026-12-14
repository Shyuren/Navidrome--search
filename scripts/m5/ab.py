"""Offline three-way acceptance for M5a work and credit search.

The report compares one frozen blind set across a SQLite hot standby, the
unmodified M4 ranking, and the M5a enhanced ranking.  Only anonymous sample
numbers, evidence categories, scores and durations leave this process; query
text, result IDs, private paths and credentials never do.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from pathlib import Path
from statistics import fmean

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts import m2_replay as m2
from scripts.m4 import ab as m4_ab

STAGE = "offline_frozen"
FAMILIES = ("work", "credit")
MEDIA = ("movie", "tv", "anime", "game")
CREDIT_ROLES = ("lyricist", "composer", "arranger")
NEGATIVE_CATEGORIES = (
    "homonym",
    "short",
    "cross_season",
    "remake",
    "cover",
    "fake_ost",
    "untagged",
    "role_conflict",
    "cross_library",
    "revoked",
)
REPRESENTATIVE = (
    "你的名字",
    "进击的巨人",
    "原神",
    "千与千寻",
    "鬼灭之刃",
    "泽野弘之",
    "久石让",
    "方文山 作词",
    "周杰伦 作曲",
)
Z_95 = 1.959963984540054
WORK_HIT_AT_3 = 0.95
WORK_NDCG_AT_10 = 0.90
SHOULD_LINK_RECALL = 0.85
BINDING_PRECISION = 0.99
BINDING_MIN_SAMPLES = 1000
VOLATILE_KEYS = frozenset(
    {
        "elapsed_ms",
        "duration_ms",
        "latency_ms",
        "took_ms",
        "request_id",
        "trace_id",
        "nonce",
        "random_id",
        "generation",
        "revision",
        "timestamp",
        "started_at",
    }
)
RUN_NAMES = ("sqlite", "m4", "m5a", "disabled")
COUNTER_FIELDS = (
    "unauthorized",
    "wrong_folds",
    "negative_false_hits",
    "wrong_roles",
    "forbidden_links",
    "deletion_revivals",
)
ROW_FLAGS = ("wrong_fold", "wrong_role", "forbidden_link", "revived_deleted", "unauthorized")
BASE_ORDERING_RULES = frozenset({"exclude_top3", "before", "distinct"})
SAFE_TEXT = re.compile(r"[a-z0-9][a-z0-9_:.\-]{0,79}")
REDACTED = "redacted"
BINDING_KEY_FIELDS = (
    "source_instance",
    "library",
    "song_id",
    "target_id",
    "role",
    "relation",
)


def _pairs(pairs):
    seen = set()
    for key, _ in pairs:
        if key in seen:
            raise ValueError("duplicate key")
        seen.add(key)
    return dict(pairs)


def read_json(path):
    """Read JSON while rejecting duplicate object keys anywhere in the file."""
    text = Path(path).read_text(encoding="utf-8")
    return json.loads(text, object_pairs_hook=_pairs)


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def digest(value):
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def relevance_digest(relevance):
    return digest(relevance)


def annotation_digest(cases):
    rows = [
        [
            c["case_id"],
            c["query"],
            c["kind"],
            c["target_status"],
            c["relevance"],
            c.get("allowed_ids", []),
            c.get("forbidden_ids", []),
            c.get("roles", []),
            c.get("relations", []),
        ]
        for c in sorted(cases, key=lambda row: row["case_id"])
    ]
    return digest(rows)


def _tags(case):
    return set(case.get("tags") or ())


def _grade(relevance, key):
    return m2._grade(relevance, key)


def fixed_inventory():
    """Derive the 15 inputs and 19 combinations from m2_replay, never a copy."""
    combos = tuple(sorted(m2.FIXED.items()))
    queries = tuple(sorted({query for (query, _), _ in combos}))
    return queries, combos


def verify_fixed_inventory():
    """The fixed list must still be the 15 by 19 definition embedded in M2."""
    errors = set()
    queries, combos = fixed_inventory()
    if len(queries) != 15:
        errors.add("fixed:query_count")
    if len(combos) != 19:
        errors.add("fixed:combination_count")
    try:
        source = Path(m2.__file__).read_text(encoding="utf-8")
    except OSError:
        return sorted(errors | {"fixed:source"})
    for query in queries:
        if json.dumps(query, ensure_ascii=False) not in source:
            errors.add("fixed:source_mismatch")
    return sorted(errors)


def _validate_case(case, seen, requests, errors):
    try:
        case_id, query, kind = case["case_id"], case["query"], case["kind"]
        status = case["target_status"]
        relevance = case["relevance"]
        if not isinstance(case_id, str) or not case_id:
            errors.add("case_id")
        if case_id in seen:
            errors.add("duplicate")
        seen.add(case_id)
        if not isinstance(query, str) or not query.strip() or len(query) > 256:
            errors.add("query")
        if kind not in m2.KINDS:
            errors.add("kind")
        if status not in ("present", "negative", "absent"):
            errors.add("target_status")
        if status == "absent" and not case.get("absent_reason"):
            errors.add("absent_reason")
        scope = case["scope"]
        visible = case["visible_libraries"]
        if (
            not isinstance(scope, (list, tuple))
            or not scope
            or any(type(library) is not int or library < 1 for library in scope)
            or not isinstance(visible, list)
            or not set(scope).issubset(visible)
        ):
            errors.add("scope")
        request = (query, kind, tuple(sorted(set(scope))), case.get("caller_group"))
        if request in requests:
            errors.add("duplicate_request")
        requests.add(request)
        if not isinstance(relevance, dict) or not relevance:
            errors.add("relevance")
        else:
            for key in relevance:
                if not isinstance(key, str) or not 0 <= _grade(relevance, key) <= 3:
                    errors.add("relevance")
        allowed = case.get("allowed_ids")
        forbidden = case.get("forbidden_ids")
        if (
            not isinstance(allowed, list)
            or not isinstance(forbidden, list)
            or set(allowed) & set(forbidden)
        ):
            errors.add("ids")
        positives = {
            key for key in relevance if _grade(relevance, key) >= 2 and key in set(allowed or ())
        }
        if status == "present" and not positives:
            errors.add("visible_positive")
        if status != "present" and positives:
            errors.add("negative_positive")
        if case.get("family") in FAMILIES:
            should = case.get("should_link_ids")
            if (
                not isinstance(should, list)
                or not should
                or not set(should).issubset(positives)
            ):
                errors.add("should_link")
        if case.get("family") == "work":
            if case.get("media_type") not in MEDIA:
                errors.add("media")
            if not isinstance(case.get("relations"), list) or not case["relations"]:
                errors.add("relations")
        if case.get("family") == "credit":
            roles = case.get("roles")
            if (
                not isinstance(roles, list)
                or not roles
                or not set(roles).issubset(CREDIT_ROLES)
            ):
                errors.add("roles")
        if case.get("split") not in ("tuning", "holdout"):
            errors.add("split")
        if not isinstance(case.get("work_family_id"), str) or not case["work_family_id"]:
            errors.add("work_family")
        if not isinstance(case.get("ordering_assertions"), dict):
            errors.add("ordering")
        votes = case.get("label_votes")
        if (
            not isinstance(votes, dict)
            or set(votes) != {"a", "b", "final"}
            or votes["final"] != relevance_digest(relevance)[:16]
            or any(not isinstance(votes[k], str) or len(votes[k]) != 16 for k in votes)
        ):
            errors.add("label_votes")
    except (KeyError, TypeError, ValueError, AttributeError):
        errors.add("case")


def validate_manifest(manifest):
    """Validate quotas, splits, annotations and visible positives."""
    errors = set()
    try:
        if (
            not isinstance(manifest, dict)
            or manifest.get("stage") != "formal"
            or manifest.get("version") != 1
            or manifest.get("frozen") is not True
        ):
            return ["unfrozen"]
        cases = manifest["cases"]
        if not isinstance(cases, list):
            return ["unfrozen"]
        if len(cases) < 300:
            errors.add("count")
        snapshot = manifest["snapshot_hash"]
        if not isinstance(snapshot, str) or len(snapshot) != 64:
            errors.add("snapshot_hash")
        libraries = manifest.get("visible_libraries")
        if (
            not isinstance(libraries, list)
            or not libraries
            or any(type(library) is not int or library < 1 for library in libraries)
        ):
            errors.add("visible_libraries")
        annotation = manifest["annotation"]
        if (
            not isinstance(annotation, dict)
            or annotation.get("annotators") != 2
            or not annotation.get("adjudicator")
            or annotation.get("summary_sha256") != annotation_digest(cases)
        ):
            errors.add("annotation")
        seen, requests = set(), set()
        families, media, cross = {"work": 0, "credit": 0, "negative": 0}, dict.fromkeys(MEDIA, 0), 0
        split_counts, categories = {"tuning": 0, "holdout": 0}, dict.fromkeys(
            NEGATIVE_CATEGORIES, 0
        )
        role_counts = dict.fromkeys(CREDIT_ROLES, 0)
        representative = set()
        for case in cases:
            _validate_case(case, seen, requests, errors)
            if case.get("snapshot_hash") != snapshot:
                errors.add("snapshot_hash")
            family = case.get("family")
            if family in families:
                families[family] += 1
            tags = _tags(case)
            if family == "work":
                if case.get("media_type") in media:
                    media[case["media_type"]] += 1
                if tags & {"cross_language", "transliteration"}:
                    cross += 1
            if family == "credit":
                roles = set(case.get("roles") or ())
                for role in CREDIT_ROLES:
                    if role in roles:
                        role_counts[role] += 1
            if case.get("target_status") != "present":
                for category in NEGATIVE_CATEGORIES:
                    if "negative:" + category in tags:
                        categories[category] += 1
            if case.get("split") in split_counts:
                split_counts[case["split"]] += 1
            if (
                case.get("query") in REPRESENTATIVE
                and case.get("target_status") == "present"
            ):
                allowed = set(case.get("allowed_ids") or ())
                top3 = case.get("ordering_assertions", {}).get("top3") or ()
                if any(
                    key in allowed and _grade(case["relevance"], key) >= 2 for key in top3
                ):
                    representative.add(case["query"])
        if families["work"] < 120:
            errors.add("work")
        if families["credit"] < 80:
            errors.add("credit")
        if families["negative"] < 100:
            errors.add("negative")
        if any(count < 25 for count in media.values()):
            errors.add("media")
        if cross < 40:
            errors.add("cross_language")
        if any(count < 1 for count in role_counts.values()):
            errors.add("roles")
        if any(count < 1 for count in categories.values()):
            errors.add("negative_categories")
        if set(REPRESENTATIVE) - representative:
            errors.add("representative")
        if "林夕" not in {c["query"] for c in cases if c.get("family") == "credit"}:
            errors.add("linxi")
        if not split_counts["tuning"] or not split_counts["holdout"]:
            errors.add("split")
        family_splits, recording_splits = {}, {}
        work_splits = {}
        for case in cases:
            family_id, split = case.get("family_id"), case.get("split")
            if family_id and family_splits.setdefault(family_id, split) != split:
                errors.add("split_family")
            work_family = case.get("work_family_id")
            if work_family and work_splits.setdefault(work_family, split) != split:
                errors.add("split_work_family")
            for recording in case.get("recording_ids") or ():
                if recording_splits.setdefault(recording, split) != split:
                    errors.add("split_recording")
        no_visible = manifest.get("no_visible_positive")
        if not isinstance(no_visible, list) or not no_visible:
            errors.add("no_visible_positive")
        else:
            by_id = {c["case_id"]: c for c in cases}
            for case_id in no_visible:
                case = by_id.get(case_id)
                if case is None or case.get("target_status") == "present":
                    errors.add("no_visible_positive")
        errors.update(fixed_guard_manifest(cases))
    except (KeyError, TypeError, ValueError, AttributeError):
        errors.add("manifest")
    return sorted(errors)


def fixed_guard_manifest(cases):
    errors = set()
    combos = fixed_inventory()[1]
    errors.update(verify_fixed_inventory())
    by_pair = {}
    for case in cases:
        if "fixed" in _tags(case):
            by_pair.setdefault((case["query"], case["kind"]), []).append(case)
    for (query, kind), rules in combos:
        matches = by_pair.get((query, kind), [])
        if len(matches) != 1:
            errors.add("fixed:case")
            continue
        case = matches[0]
        if case["target_status"] != "present":
            errors.add("fixed:status")
        assertions = case.get("ordering_assertions", {})
        if any(not assertions.get(rule) for rule in rules):
            errors.add("fixed:assertions")
        if "spans" in rules and (
            set(assertions.get("spans", ())) != set(query.split())
            or len(assertions.get("before", ())) < 2
        ):
            errors.add("fixed:spans")
    return errors


def _validate_run(run, name, cases, snapshot, annotation):
    errors = set()
    if not isinstance(run, dict):
        return {name + ":run"}
    if run.get("snapshot_hash") != snapshot:
        errors.add(name + ":snapshot_drift")
    for field in ("watermark", "deletion_epoch"):
        if type(run.get(field)) is not int or run[field] < 0:
            errors.add(name + ":binding")
    scope = run.get("scope")
    if (
        not isinstance(scope, list)
        or not scope
        or any(type(library) is not int or library < 1 for library in scope)
    ):
        errors.add(name + ":scope_drift")
    if run.get("annotation_sha256") != annotation:
        errors.add(name + ":annotation_drift")
    for field in COUNTER_FIELDS:
        if type(run.get(field)) is not int or run[field] < 0:
            errors.add(name + ":audit")
    results = run.get("results")
    if not isinstance(results, dict):
        errors.add(name + ":means_only")
        return errors
    expected = [case["case_id"] for case in cases]
    if set(results) - set(expected):
        errors.add(name + ":extra_rows")
    if set(expected) - set(results):
        errors.add(name + ":missing_rows")
    if len(results) != len(expected):
        errors.add(name + ":row_count")
    if run.get("query_order") != expected:
        errors.add(name + ":query_order_drift")
    for row in results.values():
        if not isinstance(row, dict):
            errors.add(name + ":row")
            continue
        if not any(key in row for key in ("ranked", "hits", "ids")):
            errors.add(name + ":means_only")
            continue
        for flag in ROW_FLAGS:
            if type(row.get(flag)) is not bool:
                errors.add(name + ":audit")
                break
        ranked = row.get("ranked", row.get("hits", row.get("ids")))
        if not isinstance(ranked, list):
            errors.add(name + ":row")
            continue
        for hit in ranked:
            try:
                item = m2._hit(hit)
            except (ValueError, TypeError, AttributeError):
                errors.add(name + ":hit")
                break
            if not isinstance(item["id"], str):
                errors.add(name + ":hit")
                break
    return errors


def _normalize_backend(run, backend):
    return dict(run, backend=backend)


def _strip_volatile(value):
    if isinstance(value, dict):
        return {
            key: _strip_volatile(item)
            for key, item in value.items()
            if key not in VOLATILE_KEYS
        }
    if isinstance(value, list):
        return [_strip_volatile(item) for item in value]
    return value


def _top10(run, case_id):
    row = run["results"][case_id]
    ranked = row.get("ranked", row.get("hits", row.get("ids", [])))
    return [m2._hit(hit)["id"] for hit in ranked[:10]]


def fixed_guard_runs(cases, m4_run, m5a_run, disabled=None):
    """Closed state equals M4; open state keeps original top-10 IDs and order."""
    errors = set()
    if not isinstance(disabled, dict):
        errors.add("fixed:disabled_missing")
    elif _strip_volatile(
        disabled.get("results")
    ) != _strip_volatile(m4_run.get("results")):
        errors.add("fixed:disabled_mismatch")
    for case in cases:
        if "fixed" not in _tags(case):
            continue
        case_id = case["case_id"]
        try:
            baseline = _top10(m4_run, case_id)
            candidate = _top10(m5a_run, case_id)
        except (KeyError, TypeError, IndexError):
            errors.add("fixed:missing")
            continue
        if not set(baseline).issubset(candidate):
            errors.add("fixed:top10_dropped")
        kept = [key for key in candidate if key in set(baseline)]
        if kept != baseline:
            errors.add("fixed:order")
        row = m5a_run["results"][case_id]
        ranked = row.get("ranked", row.get("hits", row.get("ids", [])))
        if m2.check_ordering(case, ranked):
            errors.add("fixed:ordering")
    return errors


def wilson(successes, total, z=Z_95):
    if total <= 0:
        return 0.0, 0.0
    proportion = successes / total
    denominator = 1 + z * z / total
    centre = (proportion + z * z / (2 * total)) / denominator
    margin = (
        z
        * math.sqrt(proportion * (1 - proportion) / total + z * z / (4 * total * total))
        / denominator
    )
    return max(0.0, centre - margin), min(1.0, centre + margin)


def _binding_key(row):
    """Return one unique binding identity, or None when the row cannot prove it."""
    binding_id = row.get("binding_id")
    if not isinstance(binding_id, str) or not binding_id.strip():
        return None
    values = []
    for field in BINDING_KEY_FIELDS:
        value = row.get(field)
        if field == "library":
            if type(value) is not int or value < 1:
                return None
        elif not isinstance(value, str) or not value.strip():
            return None
        values.append(value)
    return binding_id, tuple(values)


def audit_bindings(document):
    """Stratified binding spot check: at least 1,000 rows and 99% precision."""
    errors = set()
    try:
        if (
            not isinstance(document, dict)
            or document.get("stage") != "formal"
            or document.get("version") != 1
        ):
            return {"binding:unfrozen"}, {}
        samples = document["samples"]
        if not isinstance(samples, list) or len(samples) < BINDING_MIN_SAMPLES:
            return {"binding:sample_size"}, {}
        population = document.get("population")
        if not isinstance(population, dict):
            return {"binding:population"}, {}
        seen_ids, seen_composites = set(), set()
        for row in samples:
            key = _binding_key(row) if isinstance(row, dict) else None
            if key is None:
                errors.add("binding:key")
                continue
            binding_id, composite = key
            if binding_id in seen_ids or composite in seen_composites:
                errors.add("binding:duplicate")
            seen_ids.add(binding_id)
            seen_composites.add(composite)
        report = {}
        for family in FAMILIES:
            rows = [row for row in samples if row.get("family") == family]
            if not rows:
                errors.add("binding:" + family)
                continue
            correct = 0
            libraries, roles, strata = set(), set(), set()
            for row in rows:
                if (
                    type(row.get("correct")) is not bool
                    or type(row.get("library")) is not int
                    or not isinstance(row.get("role"), str)
                    or type(row.get("confidence")) is not int
                    or not 0 <= row["confidence"] <= 1000
                ):
                    errors.add("binding:row")
                correct += row.get("correct") is True
                libraries.add(row.get("library"))
                roles.add(row.get("role"))
                strata.add((row.get("library"), row.get("role")))
            precision = correct / len(rows)
            lower, upper = wilson(correct, len(rows))
            total = population.get(family)
            coverage = len(rows) / total if type(total) is int and total > 0 else 0.0
            if precision < BINDING_PRECISION:
                errors.add("binding:precision:" + family)
            if len(libraries) < 2 or len(roles) < 2 or len(strata) < 4:
                errors.add("binding:strata:" + family)
            report[family] = {
                "sample_size": len(rows),
                "correct": correct,
                "precision": precision,
                "wilson_lower": lower,
                "wilson_upper": upper,
                "coverage": coverage,
                "libraries": len(libraries),
                "roles": len(roles),
                "strata": len(strata),
            }
        return errors, report
    except (KeyError, TypeError, ValueError, AttributeError):
        return {"binding:manifest"}, {}


def _family_metrics(cases, results):
    rows = [case for case in cases if case.get("family") in FAMILIES]
    report = {}
    for family in FAMILIES:
        group = [case for case in rows if case["family"] == family]
        if not group:
            report[family] = {}
            continue
        metrics = m4_ab.score(group, results, 0)
        required = {
            case["case_id"]: set(case.get("should_link_ids") or ())
            for case in group
            if case["target_status"] == "present"
        }
        hits = {
            case_id: set(_top10({"results": results}, case_id)) & needed
            for case_id, needed in required.items()
        }
        metrics["should_link_recall"] = (
            fmean(len(hits[key]) / len(required[key]) for key in required) if required else 0.0
        )
        report[family] = metrics
    return report


def _family_gate(metrics):
    errors = set()
    for family in FAMILIES:
        values = metrics.get(family) or {}
        if (values.get("hit_at_3") or 0) < WORK_HIT_AT_3:
            errors.add(f"{family}:hit_at_3")
        if (values.get("ndcg_at_10") or 0) < WORK_NDCG_AT_10:
            errors.add(f"{family}:ndcg_at_10")
        if (values.get("should_link_recall") or 0) < SHOULD_LINK_RECALL:
            errors.add(f"{family}:should_link_recall")
    return errors


def _hard_zero(run, name):
    """Any missing or non-zero safety audit fails one observation, even closed."""
    errors = set()
    for field in COUNTER_FIELDS:
        if type(run.get(field)) is not int or run[field] < 0:
            errors.add(name + ":audit")
    for field in ("wrong_roles", "forbidden_links", "deletion_revivals"):
        if run.get(field):
            errors.add(name + ":" + field)
    if run.get("unauthorized"):
        errors.add(name + ":authorization")
    for row in run.get("results", {}).values():
        if not isinstance(row, dict):
            continue
        if row.get("wrong_role"):
            errors.add(name + ":wrong_roles")
        if row.get("forbidden_link"):
            errors.add(name + ":forbidden_links")
        if row.get("revived_deleted"):
            errors.add(name + ":deletion_revivals")
        if row.get("unauthorized") or row.get("acl_errors") or row.get("wrong_user_state"):
            errors.add(name + ":authorization")
    return errors


def _samples(cases, results):
    rows = []
    for case in cases[:20]:
        row = results.get(case["case_id"], {})
        ranked = row.get("ranked", row.get("hits", row.get("ids", [])))
        labels = case["relevance"]
        best = max(
            (_grade(labels, m2._hit(hit)["id"]) for hit in ranked[:3] if m2._hit(hit)["id"] in labels),
            default=0,
        )
        duration = row.get("duration_ms")
        rows.append(
            {
                "sample": "s-" + hashlib.sha256(case["case_id"].encode()).hexdigest()[:8],
                "family": case.get("family"),
                "evidence": case.get("media_type") or (case.get("roles") or ["negative"])[0],
                "score": best,
                "duration_ms": duration
                if type(duration) in (int, float) and math.isfinite(duration)
                else None,
            }
        )
    return rows


def _base_cases(cases):
    """Keep only M4-native ordering rules; KB quality gates never bind SQLite."""
    return [
        dict(
            case,
            ordering_assertions={
                key: value
                for key, value in case.get("ordering_assertions", {}).items()
                if key in BASE_ORDERING_RULES
            },
        )
        for case in cases
    ]


def _m4_cases(cases):
    """KB work/credit Top3 gates bind only M5a; M4 keeps its own fixed rules."""
    return [
        dict(
            case,
            ordering_assertions={
                key: value
                for key, value in case.get("ordering_assertions", {}).items()
                if key != "top3"
            },
        )
        if case.get("family") in FAMILIES
        else case
        for case in cases
    ]


def _anonymous_fixed_failures(run):
    """Replace each raw fixed-failure detail with a stable anonymous index."""
    failures = run.get("fixed_failures")
    if not isinstance(failures, list):
        return run
    return dict(
        run,
        fixed_failures=["failure-" + str(index) for index in range(len(failures))],
    )


def redact(value):
    """Replace any free text with a fixed marker so no upstream detail escapes."""
    if isinstance(value, str):
        return value if SAFE_TEXT.fullmatch(value) else REDACTED
    if isinstance(value, dict):
        return {key: redact(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(item) for item in value]
    return value


def evaluate(manifest, runs, bindings):
    """Return an anonymous verdict for four frozen runs and one binding audit."""
    errors = set(validate_manifest(manifest))
    if errors:
        return redact(
            {"stage": STAGE, "passed": False, "blocked": True, "regressions": sorted(errors)}
        )
    cases = manifest["cases"]
    snapshot = manifest["snapshot_hash"]
    annotation = annotation_digest(cases)
    if "disabled" not in runs:
        errors.add("fixed:disabled_missing")
    for name in RUN_NAMES:
        errors.update(_validate_run(runs.get(name), name, cases, snapshot, annotation))
    first = runs.get("sqlite") or {}
    for name in RUN_NAMES[1:]:
        current = runs.get(name) or {}
        for field in ("snapshot_hash", "watermark", "deletion_epoch", "scope", "annotation_sha256"):
            if current.get(field) != first.get(field):
                errors.add(name + ":binding_drift")
                break
    binding_errors, binding_report = audit_bindings(bindings)
    errors.update(binding_errors)
    if errors:
        return redact(
            {
                "stage": STAGE,
                "passed": False,
                "blocked": True,
                "regressions": sorted(errors),
            }
        )
    sqlite = _normalize_backend(runs["sqlite"], "sqlite")
    m4 = _normalize_backend(runs["m4"], "tantivy_sidecar")
    m5a = _normalize_backend(runs["m5a"], "tantivy_sidecar")
    base_cases = _base_cases(cases)
    # SQLite is only a baseline for base M4 metrics; its own M4-only fixed
    # failures must never gate the comparison.
    sqlite_baseline = dict(sqlite, fixed_failures=[])
    # Raw fixed-failure details can carry query text, so only anonymous indexes
    # reach the comparison and the report.
    m4_observed = _anonymous_fixed_failures(m4)
    m5a_observed = _anonymous_fixed_failures(m5a)
    try:
        sqlite_m4 = m4_ab.compare(base_cases, sqlite_baseline, m4_observed)
        sqlite_m5a = m4_ab.compare(base_cases, sqlite_baseline, m5a_observed)
        m4_as_sqlite = dict(m4_observed, backend="sqlite")
        m4_m5a = m4_ab.compare(_m4_cases(cases), m4_as_sqlite, m5a_observed)
    except (KeyError, TypeError, ValueError, LookupError, AttributeError):
        return redact(
            {
                "stage": STAGE,
                "passed": False,
                "blocked": True,
                "regressions": ["compare"],
            }
        )
    for name, report in (
        ("m4", sqlite_m4),
        ("m5a", sqlite_m5a),
        ("m4_m5a", m4_m5a),
    ):
        if not report["passed"]:
            errors.update(name + ":" + code for code in report["regressions"])
    for name in RUN_NAMES:
        errors.update(_hard_zero(runs[name], name))
    errors.update(fixed_guard_runs(cases, runs["m4"], runs["m5a"], runs.get("disabled")))
    families = {
        "sqlite": _family_metrics(cases, runs["sqlite"]["results"]),
        "m4": _family_metrics(cases, runs["m4"]["results"]),
        "m5a": _family_metrics(cases, runs["m5a"]["results"]),
    }
    errors.update(_family_gate(families["m5a"]))
    try:
        replay = m2.evaluate_replay(cases, runs["m5a"], snapshot_hash=snapshot)
    except (KeyError, TypeError, ValueError, LookupError, AttributeError):
        return redact(
            {
                "stage": STAGE,
                "passed": False,
                "blocked": True,
                "regressions": ["replay"],
            }
        )
    if replay.get("blocked"):
        errors.add("replay_blocked")
    else:
        errors.update("replay:" + code for code in replay.get("failures", ()))
    deltas = {}
    for family in FAMILIES:
        base = families["m4"].get(family, {})
        top = families["m5a"].get(family, {})
        deltas[family] = {
            key: top.get(key, 0) - base.get(key, 0)
            for key in ("hit_at_3", "ndcg_at_10", "should_link_recall")
        }
    return redact(
        {
            "stage": STAGE,
            "passed": not errors,
            "blocked": False,
            "regressions": sorted(errors),
            "snapshot_hash": snapshot,
            "annotation_sha256": annotation,
            "fixed": {
                "inputs": len(fixed_inventory()[0]),
                "combinations": len(fixed_inventory()[1]),
            },
            "quality": sqlite_m5a["metrics"],
            "families": families,
            "deltas": deltas,
            "bindings": binding_report,
            "samples": _samples(cases, runs["m5a"]["results"]),
        }
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--sqlite", type=Path, required=True)
    parser.add_argument("--m4", type=Path, required=True)
    parser.add_argument("--m5a", type=Path, required=True)
    parser.add_argument("--bindings", type=Path, required=True)
    parser.add_argument("--disabled", type=Path, required=True, help="M5a disabled response set")
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        manifest = read_json(args.manifest)
        checks = {"manifest_sha256": m2.sha256(args.manifest)}
        if m2.sha256(args.manifest) != checks["manifest_sha256"]:
            raise ValueError("Manifest changed during read")
        runs = {
            "sqlite": read_json(args.sqlite),
            "m4": read_json(args.m4),
            "m5a": read_json(args.m5a),
            "disabled": read_json(args.disabled),
        }
        report = evaluate(manifest, runs, read_json(args.bindings))
        report["manifest_sha256"] = checks["manifest_sha256"]
    except (OSError, ValueError, TypeError, KeyError, LookupError, AttributeError) as exc:
        report = {
            "stage": STAGE,
            "passed": False,
            "blocked": True,
            "failure_reasons": [redact(type(exc).__name__.lower())],
        }
    m2.write_json(args.report, redact(report))
    return int(not report["passed"])


if __name__ == "__main__":
    raise SystemExit(main())
