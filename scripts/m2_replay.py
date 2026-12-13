"""Score frozen M2 search observations. Only aggregates go to stdout."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import random
import re
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path
from statistics import fmean

if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

KINDS = ("song", "album", "artist")
MAIN_BUCKETS = ("pinyin", "initials", "typo", "mixed")
OTHER_BUCKETS = ("literal", "traditional", "prefix", "short", "version", "long_tail")
# Required assertions, not fixture-specific IDs. The actual ID truth is private.
FIXED = {
    **{(q, "song"): ("top3", "spans", "before") for q in ("周结伦 晴天", "zjl qt")},
    **{(q, "song"): ("first_page", "main_artist") for q in ("zhoujie伦", "zjl")},
    **{(q, "artist"): ("top3",) for q in ("zhoujie伦", "zjl", "Jay Chou", "周杰倫", "泰勒斯威夫特")},
    **{(q, "song"): ("top3", "exclude_top3", "distinct") for q in ("qingtian", "晴天")},
    **{(q, k): ("top3", "before") for q in ("十一月的萧邦 夜曲", "十一月的蕭邦 夜曲")
       for k in ("song", "album")},
    ("jay", "artist"): ("top3", "before"),
    ("宇多田光 First Love", "song"): ("top3",),
    ("晴天 现场", "song"): ("top3", "before"),
    ("晴天 伴奏", "song"): ("top3", "before"),
}
WEAK = frozenset({
    "prefix", "substring", "infix", "pinyin", "initials", "mixed", "typo", "homophone",
    "edit", "weak_combination", "weak_combo", "weak", "weak_field", "alias", "weak_alias",
    "long_tail", "fuzzy", "writer", "composer", "lyricist",
})
STRONG = frozenset({"exact", "literal", "title", "traditional", "main", "combination", "native"})


def sha256(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def git_sha():
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=Path(__file__).resolve().parent,
            text=True, stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def read_json(path):
    text = Path(path).read_text(encoding="utf-8")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return [json.loads(line) for line in text.splitlines() if line.strip()]


def read_rows(path):
    data = read_json(path)
    if isinstance(data, dict):
        return data.get("queries", data.get("cases", [data]))
    return data


def write_json(path, value, *, lines=False):
    def encode(row):
        return json.dumps(row, ensure_ascii=False, allow_nan=False, sort_keys=True)

    if path is None or str(path) == "-":
        if lines:
            raise ValueError("Private trace needs an output path")
        print(encode(value))
        return
    # Never clobber an input or append private observations to an existing public file.
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w",
                   encoding="utf-8") as stream:
        for row in value if lines else [value]:
            print(encode(row), file=stream)


def _id(hit):
    if isinstance(hit, str):
        return hit
    if isinstance(hit, (list, tuple)):
        return hit[1]
    if isinstance(hit, dict):
        return hit.get("id", hit.get("entity_id"))
    return hit.entity_id


def _hit(hit):
    item = dict(hit) if isinstance(hit, dict) else {}
    item["id"] = _id(hit)
    if not isinstance(item["id"], str) or not item["id"]:
        raise ValueError("Invalid entity ID")
    return item


def _label(value):
    return {"grade": value} if isinstance(value, int) else value


def _grade(relevance, key):
    grade = _label(relevance[key])["grade"]
    if type(grade) is not int or not 0 <= grade <= 3:
        raise ValueError("Invalid relevance grade")
    return grade


def _group(relevance, key):
    group = _label(relevance[key]).get("group")
    return ("group", group) if group else ("id", key)


def hit_at_3(ranked, relevance):
    return any(_grade(relevance, _id(item)) >= 2 for item in ranked[:3])


def ndcg_at_10(ranked, relevance):
    """Duplicates occupy their actual positions, but consume the group gain only once."""
    best = {}
    for key in relevance:
        group = _group(relevance, key)
        best[group] = max(best.get(group, 0), _grade(relevance, key))

    def dcg(grades):
        return sum((2**g - 1) / math.log2(i + 2) for i, g in enumerate(grades))

    ideal = dcg(sorted(best.values(), reverse=True)[:10])
    seen, grades = set(), []
    for hit in ranked[:10]:
        key = _id(hit)
        group = _group(relevance, key)
        grades.append(0 if group in seen else _grade(relevance, key))
        seen.add(group)
    return dcg(grades) / ideal if ideal else 0.0


def _codes(hit):
    codes = set()
    for field in ("reasons", "reason_codes", "reason", "route", "match_type"):
        values = hit.get(field) or ()
        for code in [values] if isinstance(values, str) else values:
            codes.add(str(code).lower().replace("-", "_"))
    if hit.get("weak_only") or hit.get("weak_field_only"):
        codes.add("weak")
    return codes & (WEAK | STRONG)


def _weak(hit):
    codes = _codes(hit)
    return (hit.get("weak_only") is True or hit.get("weak_field_only") is True
            or bool(codes & WEAK and not codes & STRONG))


def false_supplement_at_3(ranked, relevance, target_status="present"):
    for raw in ranked[:3]:
        hit = _hit(raw)
        label = _label(relevance[hit["id"]])
        if hit.get("enhanced", True) and not label.get("acceptable", False):
            if target_status == "present":
                if label["grade"] == 0 and _weak(hit):
                    return True
            elif label.get("should_return", label["grade"] > 0) is False:
                return True
    return False


def check_ordering(case, ranked):
    """Return stable, non-textual failure codes. Evidence must belong to the winning hit."""
    rules = case.get("ordering_assertions", {})
    relevance = case["relevance"]
    page = [_hit(h) for h in ranked[:20]]
    ids = [h["id"] for h in page]
    errors = []
    if set(ids[:3]).intersection(rules.get("exclude_top3", ())):
        errors.append("exclude_top3")
    if ((case["query"], case["kind"]) in {("晴天", "song"), ("qingtian", "song")}
            and any(h.get("weak_field_only") or (h.get("title_matched") is False and _weak(h))
                    for h in page[:3])):
        errors.append("weak_field_top3")
    if case["target_status"] != "present":
        return errors
    if "spans" in rules and not any(
        _grade(relevance, h["id"]) >= 2
        and set(rules["spans"]) <= set(h.get("spans", ()))
        for h in page[:3] if h["id"] in relevance
    ):
        errors.append("spans")
    for rule, limit in (("top3", 3), ("first_page", 20)):
        if rule not in rules:
            continue
        matched = [h for h in page[:limit] if h["id"] in rules[rule]
                   and _grade(relevance, h["id"]) >= 2]
        if not matched:
            errors.append(rule)
            continue
        if "main_artist" in rules:
            matched = [h for h in matched if h.get("main_artist", h.get("main_artist_id"))
                       == rules["main_artist"]]
            if not matched:
                errors.append("main_artist")
        if "spans" in rules and not any(
            set(rules["spans"]) <= set(h.get("spans", ())) for h in matched
        ):
            errors.append("spans")
    for first, last in rules.get("before", ()):
        if last in ids and not any(_group(relevance, key) == _group(relevance, first)
                                   for key in ids[:ids.index(last)] if key in relevance):
            errors.append("before")
    for a, b in rules.get("distinct", ()):
        if (a == b or _group(relevance, a) == _group(relevance, b)
                or any(not any(key in relevance and _group(relevance, key) == _group(relevance, x)
                               for key in ids) for x in (a, b))):
            errors.append("distinct")
    return errors


def _observation(value):
    if isinstance(value, list):
        return {"ranked": value}
    return value


def evaluate_case(case, result):
    result = _observation(result)
    ranked = [_hit(h) for h in result.get("ranked", result.get("hits", result.get("ids", [])))]
    relevance = case["relevance"]
    present = case["target_status"] == "present"
    unknown = [h["id"] for h in ranked[:10] if h["id"] not in relevance]
    row = {
        "case_id": case["case_id"], "target_status": case["target_status"],
        "unlabeled_top10": unknown,
        "top10": [{"id": h["id"], "grade": _grade(relevance, h["id"])
                   if h["id"] in relevance else None, "reasons": sorted(_codes(h))}
                  for h in ranked[:10]],
        "ordering_failures": [], "hit_at_3": None, "ndcg_at_10": None,
        "false_supplement_at_3": None,
        "false_top3": None, "positive_eligible": present, "negative_eligible": not present,
    }
    if present and "candidates" in result:
        for k in (64, 300):
            row[f"recall_at_{k}"] = any(
                _id(h) in relevance and _grade(relevance, _id(h)) >= 2
                for h in result["candidates"][:k])
    if not {"ranked", "hits", "ids"}.intersection(result):
        row["reason"] = "missing_final_ranking"
        return row
    if unknown:
        return row
    row["ordering_failures"] = check_ordering(case, ranked)
    row["false_supplement_at_3"] = false_supplement_at_3(ranked, relevance, case["target_status"])
    row["false_top3"] = row["false_supplement_at_3"]
    if present:
        row["hit_at_3"] = hit_at_3(ranked, relevance)
        row["ndcg_at_10"] = ndcg_at_10(ranked, relevance)
    return row


def load_labels(path):
    return read_rows(path)


def validate_coverage(labels):
    positives = [c for c in labels if c["target_status"] == "present"]
    errors = []
    if len(positives) < 220:
        errors.append("positive")
    if sum(c["target_status"] in ("negative", "absent") for c in labels) < 40:
        errors.append("negative")
    for bucket in MAIN_BUCKETS:
        if sum(c["primary_bucket"] == bucket for c in positives) < 45:
            errors.append(bucket)
    return {"passed": not errors, "errors": errors}


def quality_passes(report):
    return (all(report.get(k) is not None and report[k] >= v for k, v in
                (("hit_at_3", .90), ("ndcg_at_10", .80)))
            and all(report.get(k) is not None and report[k] <= .05 for k in
                    ("false_top3_rate", "negative_false_top3_rate"))
            and not report.get("ordering_failures")
            and all((report.get("buckets", {}).get(b, {}).get("hit_at_3") or 0) >= .85
                    for b in MAIN_BUCKETS))


def summarize(labels, results):
    results = _by_case(results)
    rows = [evaluate_case(c, results.get(c["case_id"], [])) for c in labels]
    if any(r["unlabeled_top10"] for r in rows):
        raise ValueError("Unjudged Top-10")
    report = _metrics(rows)
    report.update(request_count=len(rows), false_top3_rate=report["false_supplement_rate"],
                  negative_false_top3_rate=report["negative_false_supplement_rate"])
    report["buckets"] = {b: _metrics([r for c, r in zip(labels, rows)
                                    if c["primary_bucket"] == b]) for b in MAIN_BUCKETS}
    report["quality_passed"] = quality_passes(report)
    return report


def _metrics(rows):
    positives = [r for r in rows if r["target_status"] == "present"]
    negatives = [r for r in rows if r["target_status"] != "present"]

    def mean(key, group):
        return fmean(r[key] for r in group) if group else None

    return {
        "total": len(rows), "positive_count": len(positives), "negative_count": len(negatives),
        "absent_count": sum(r["target_status"] == "absent" for r in rows),
        "hit_at_3": mean("hit_at_3", positives), "ndcg_at_10": mean("ndcg_at_10", positives),
        "false_supplement_rate": mean("false_supplement_at_3", rows),
        "negative_false_supplement_rate": mean("false_supplement_at_3", negatives),
        "ordering_failures": sum(bool(r["ordering_failures"]) for r in rows),
    }


def _by_case(data):
    if isinstance(data, dict) and "results" in data:
        data = data["results"]
    if isinstance(data, dict) and "case_id" in data:
        data = [data]
    if isinstance(data, list):
        result = {row["case_id"]: row for row in data}
        if len(result) != len(data):
            raise ValueError("Duplicate observation")
        return result
    return data


def _public_key(name):
    allowed = MAIN_BUCKETS + OTHER_BUCKETS + KINDS + (
        "fixed", "combined", "translation", "representative", "album", "homonym", "negative",
        "cross_library", "no_target", "alias", "original", "simplified", "exact", "longtail",
    )
    return name if name in allowed else hashlib.sha256(name.encode()).hexdigest()[:12]


def evaluate_replay(labels, results, *, snapshot_hash=None, details=None, stage=None):
    """Compute a release verdict. Unknown top-ten judgments invalidate *all* scores."""
    envelope = results if isinstance(results, dict) and "results" in results else {}
    results = _by_case(results)
    rows, fixed = [], []
    buckets, tags, kinds = defaultdict(list), defaultdict(list), defaultdict(list)
    required, seen, requests, hashes = set(), set(), set(), set()
    failures, blockers = set(), Counter()
    if envelope.get("snapshot_hash", snapshot_hash) != snapshot_hash:
        blockers["snapshot_mismatch"] += 1
    for case in labels:
        key, status = case["case_id"], case["target_status"]
        if status not in ("present", "negative", "absent") or case["kind"] not in KINDS:
            raise ValueError("Invalid case")
        if (not isinstance(case["query"], str) or not case["query"].strip()
                or not isinstance(case["tags"], list) or not isinstance(case["scope"], (tuple, list))
                or any(type(library) is not int for library in case["scope"])):
            raise ValueError("Invalid request")
        if status == "absent" and not case.get("absent_reason"):
            blockers["missing_absent_reason"] += 1
        hashes.add(case["snapshot_hash"])
        pair = (case["query"], case["kind"])
        request = (*pair, tuple(sorted(set(case["scope"]))), case.get("caller_group"))
        if key in seen or request in requests:
            failures.add("duplicate_request")
        seen.add(key)
        requests.add(request)
        relevance = case["relevance"]
        if status == "present" and not any(_grade(relevance, k) >= 2 for k in relevance):
            blockers["missing_target_label"] += 1
        result = _observation(results.get(key, {}))
        if key not in results or not {"ranked", "hits", "ids"}.intersection(result):
            blockers["missing_final_ranking"] += 1
        if stage:
            # A CandidateSet.hits export is never evidence of final authorized order.
            if "ranked" not in result or result.get("stage", envelope.get("stage")) != stage:
                blockers["unverified_stage"] += 1
            if stage == "native" and not all(k in result for k in ("acl_errors", "wrong_user_state")):
                blockers["missing_native_audit"] += 1
        bound = envelope.get("snapshot_hash", None if stage else case["snapshot_hash"])
        if result.get("snapshot_hash", bound) != case["snapshot_hash"]:
            blockers["snapshot_mismatch"] += 1
        if any(k in result and result[k] != case.get(k) for k in ("kind", "scope", "caller_group")):
            blockers["request_mismatch"] += 1
        if any(result.get(k) for k in ("unauthorized", "wrong_user_state", "acl_errors")):
            failures.add("authorization")
        for index, raw in enumerate(result.get("ranked", [])):
            hit = _hit(raw)
            if (hit.get("kind", case["kind"]) != case["kind"]
                    or ("authorized_ids" in case and hit["id"] not in case["authorized_ids"])
                    or ("library_id" in hit and hit["library_id"] not in case["scope"])):
                failures.add("authorization")
            if (stage and index < 3 and status == "present" and hit["id"] in relevance
                    and _grade(relevance, hit["id"]) == 0 and hit.get("enhanced", True)
                    and not _codes(hit) and "weak_only" not in hit):
                blockers["missing_match_evidence"] += 1
        row = evaluate_case(case, result)
        if row["unlabeled_top10"]:
            blockers["unlabeled_top10"] += len(row["unlabeled_top10"])
        rows.append(row)
        buckets[case["primary_bucket"]].append(row)
        kinds[case["kind"]].append(row)
        for tag in set(case["tags"]):
            tags[tag].append(row)
        if "fixed" in case["tags"]:
            fixed.append(row)
            if pair in FIXED:
                rules = case["ordering_assertions"]
                if status == "absent" or (status == "present" and all(rules.get(k) for k in FIXED[pair])):
                    required.add(pair)
                    if status == "present" and "spans" in FIXED[pair] and (
                        set(rules["spans"]) != set(case["query"].split()) or len(rules["before"]) < 2
                    ):
                        failures.add("fixed_assertions")
                else:
                    failures.add("fixed_assertions")
    if len(hashes) != 1 or not all(hashes) or (snapshot_hash and hashes != {snapshot_hash}):
        blockers["snapshot_mismatch"] += 1
    if details is not None:
        details.extend(rows)
    recall = [r for r in rows if "recall_at_64" in r]
    candidates = {"positive_count": len(recall), **{
        k: fmean(r[k] for r in recall) if recall else None for k in ("recall_at_64", "recall_at_300")}}
    if blockers:
        if len(rows) < 260:
            failures.add("coverage")
        return {"passed": False, "blocked": True, "blockers": dict(blockers),
                "failures": sorted(failures | blockers.keys()), "metrics": None, "total": len(rows),
                "candidates": candidates if set(blockers) == {"missing_final_ranking"} else None}
    metrics = _metrics(rows)
    if (metrics["total"] < 260 or metrics["positive_count"] < 220 or metrics["negative_count"] < 40):
        failures.add("coverage")
    for bucket in MAIN_BUCKETS:
        group = _metrics(buckets[bucket])
        if group["positive_count"] < 45:
            failures.add(f"coverage:{bucket}")
        if (group["hit_at_3"] or 0) < 0.85:
            failures.add(f"hit_at_3:{bucket}")
    for name in OTHER_BUCKETS:
        if not any(r["target_status"] == "present" for r in buckets[name] + tags[name]):
            failures.add(f"coverage:{name}")
    if required != FIXED.keys():
        failures.add("fixed_coverage")
    if metrics["ordering_failures"]:
        failures.add("ordering_assertions")
    for key, threshold in (("hit_at_3", 0.90), ("ndcg_at_10", 0.80)):
        if (metrics[key] or 0) < threshold:
            failures.add(key)
    for key in ("false_supplement_rate", "negative_false_supplement_rate"):
        if metrics[key] is None or metrics[key] > 0.05:
            failures.add(key)
    return {
        "passed": not failures, "blocked": False, "failures": sorted(failures), "metrics": metrics,
        "buckets": {_public_key(k): _metrics(v) for k, v in buckets.items()},
        "tags": {_public_key(k): _metrics(v) for k, v in tags.items()},
        "kinds": {k: _metrics(v) for k, v in kinds.items()},
        "fixed": {**_metrics(fixed), "required": len(FIXED), "covered": len(required)},
        "candidates": candidates,
    }


def _field(obj, name, default=None):
    return obj.get(name, default) if isinstance(obj, dict) else getattr(obj, name, default)


ADAPTERS = ("sqlite", "tantivy_sidecar")


class FrozenAdapter:
    """Capture provenance without opening a reader or warming caches."""

    def __init__(self, backend, config):
        self._generations = dict(config["generation_map"])
        scope = config["scope"]
        if (backend not in ADAPTERS or config["ai"] is not False
                or type(config["warmup"]) is not int or config["warmup"] != 0
                or any(not re.fullmatch("[0-9a-f]{64}", config[k])
                       for k in ("source_hash", "snapshot_hash"))
                or any(type(config[k]) is not int or config[k] < 0
                       for k in ("watermark", "deletion_epoch"))
                or not isinstance(scope, list) or any(type(i) is not int or i < 1 for i in scope)
                or any(not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", self._generations[b])
                       for b in ADAPTERS)):
            raise ValueError("Invalid blind replay binding")
        self._binding = {
            "backend": backend, "source_hash": config["source_hash"],
            "snapshot_hash": config["snapshot_hash"], "watermark": config["watermark"],
            "deletion_epoch": config["deletion_epoch"], "scope": tuple(scope),
            "generation": self._generations[backend], "ai_enabled": False, "warmup_seconds": 0,
        }

    def binding(self):
        return dict(self._binding, scope=list(self._binding["scope"]))

    def observations(self, cases, run):
        if (run["backend"] != self._binding["backend"]
                or run["snapshot_hash"] != self._binding["snapshot_hash"]
                or any(not set(c["scope"]).issubset(self._binding["scope"]) for c in cases)):
            raise ValueError("Run outside binding")
        return run["results"]


def build_adapter(backend, config):
    try:
        return FrozenAdapter(backend, config)
    except (KeyError, TypeError) as exc:
        raise ValueError("Invalid binding") from exc


def verify_binding(first, second):
    a, b = first.binding(), second.binding()
    if ({a.pop("backend"), b.pop("backend")} != set(ADAPTERS)
            or first._generations != second._generations):
        raise ValueError("Backend generation mapping mismatch")
    for binding in (a, b):
        del binding["generation"]
    if a != b:
        raise ValueError("Incompatible replay bindings")


class Catalog:
    """Use the project's verified reader, including its source binding and deletion view."""

    def __init__(self, path, config):
        from app.catalog_models import SourceIdentity
        from app.sqlite_backend import SQLiteSearchBackend

        root = Path(path).resolve()
        if root.is_file():
            root = root.parent
        pinned = config.get("generation_id")
        if (root / "catalog.db").is_file():
            if pinned and pinned != root.name:
                raise ValueError("Generation mismatch")
            pinned = root.name
            root = root.parent
        source = SourceIdentity(config["source_key"]) if config.get("source_key") else None
        index = config.get("index_path")
        if not index and root.name.endswith(".generations-v5"):
            index = root.with_name(root.name.removesuffix(".generations-v5"))
        self.backend = SQLiteSearchBackend(root, source, index_path=index)
        with self.backend.read_lease() as lease:
            if not lease.manifest or (pinned and lease.generation_id != pinned):
                raise ValueError("Inactive generation")
            self.generation = lease.generation_id
            self.revision = lease.revision
            self.database = Path(lease.connection.execute("PRAGMA database_list").fetchone()[2])
            self.counts = {k: getattr(lease.manifest, k + "_count") for k in KINDS}
            self.epoch = lease.deletions.execute("SELECT epoch FROM deletion_state").fetchone()[0]
            if (config.get("revision", self.revision) != self.revision
                    or config.get("deletion_epoch", self.epoch) != self.epoch):
                raise ValueError("Deletion view mismatch")
        self.has_ranker = hasattr(self.backend, "search_ids")

    def check_frozen(self):
        with self.backend.read_lease() as lease:
            if (lease.generation_id != self.generation or lease.revision != self.revision or
                    lease.deletions.execute("SELECT epoch FROM deletion_state").fetchone()[0] != self.epoch):
                raise RuntimeError("Generation or deletion view changed")

    def __call__(self, case):
        from app.catalog_models import EntityRef, SearchRequest

        scope = tuple(case["scope"])
        request = SearchRequest(case["query"], scope, limit=300, kind=case["kind"])
        search = self.backend.search_ids if self.has_ranker else self.backend.search_candidates
        candidates = search(request)
        if candidates.generation_id != self.generation:
            raise RuntimeError("Generation changed")
        result = {"candidates": [_id(h) for h in candidates.hits],
                  "stop_reason": getattr(candidates, "stop_reason", "complete")}
        if not self.has_ranker:
            return result  # T-04 candidates are deliberately not a final authorization ranking.
        from app.search_rank import rank_ids

        def allowed(hit, evidence):
            return _field(evidence, "library_id", hit.library_id) in scope

        acl = case.get("authorized_ids")
        visible = {EntityRef(h.kind, h.entity_id): h for h in candidates.hits
                   if h.kind == case["kind"] and (acl is None or h.entity_id in acl)}
        ranked = rank_ids(candidates, authorized_ids=frozenset(visible), evidence_allowed=allowed)
        ids = getattr(ranked, "ids", getattr(ranked, "ordered_ids", None))
        if ids is None:
            ids = ranked.hits
        result["ranked"] = []
        for ref in ids:
            hit = visible[ref]
            item = {"id": hit.entity_id, "reasons": [], "spans": []}
            for evidence in hit.evidence:
                if not allowed(hit, evidence):
                    continue
                item["reasons"].extend(_field(evidence, k, "") for k in ("route", "match_type"))
                span = _field(evidence, "span")
                if isinstance(span, (list, tuple)):
                    span = case["query"][slice(*span)]
                if isinstance(span, str):
                    item["spans"].append(span)
                if _field(evidence, "role") == "main":
                    item["main_artist"] = _field(evidence, "relation_id")
            result["ranked"].append(item)
        return result


def run_replay(snapshot, labels, config=None, seed=0, *, results=None, native=None, details=None):
    config = config or {}
    cases = list(labels)
    random.Random(seed).shuffle(cases)
    path = Path(snapshot)
    stage = "authorized"
    metadata = {"seed": seed, "git_sha": git_sha()}
    if path.is_dir() or path.name == "catalog.db":
        catalog = Catalog(path, config)
        digest = sha256(catalog.database)
        metadata.update(generation_id=catalog.generation, revision=catalog.revision,
                        deletion_epoch=catalog.epoch, source_counts=catalog.counts)
        if results is None:
            stage = None
            results = {c["case_id"]: catalog(c) for c in cases}
        else:
            # Recall is measured independently; never promote these IDs to final results.
            observations = _by_case(results)
            for case in cases:
                observation = observations.get(case["case_id"])
                if isinstance(observation, dict) and "candidates" not in observation:
                    observation["candidates"] = catalog(case)["candidates"]
        catalog.check_frozen()
    else:
        frozen = read_json(path)
        digest = frozen.get("snapshot_hash") if isinstance(frozen, dict) else None
        digest = digest or sha256(path)
        if results is None:
            results = frozen
    if not re.fullmatch(r"[0-9a-f]{64}", digest) or config.get("snapshot_hash", digest) != digest:
        raise ValueError("Snapshot hash mismatch")
    report = evaluate_replay(cases, results, snapshot_hash=digest, details=details, stage=stage)
    report["metadata"] = {**metadata, "snapshot_sha256": digest, "ranking_source": stage or "catalog"}
    if native is not None:
        native_report = evaluate_replay(cases, native, snapshot_hash=digest, stage="native")
        report["native"] = native_report
        if not native_report["passed"]:
            report["passed"] = False
            report["failures"].append("native")
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True, type=Path)
    parser.add_argument("--labels", required=True, type=Path)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--results", type=Path, help="Frozen final authorized rankings (JSON/JSONL)")
    parser.add_argument("--native", type=Path, help="Actual Native rankings, reported separately")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--output", "--report", type=Path)
    parser.add_argument("--details", "--per-request", type=Path)
    args = parser.parse_args(argv)
    try:
        details = []
        report = run_replay(
            snapshot=args.snapshot, labels=read_rows(args.labels),
            config=read_json(args.config) if args.config else {},
            seed=args.seed, results=read_json(args.results) if args.results else None,
            native=read_json(args.native) if args.native else None, details=details,
        )
        for key in ("labels", "config", "results", "native", "snapshot"):
            path = getattr(args, key)
            if path and path.is_file():
                report.setdefault("metadata", {})[key + "_file_sha256"] = sha256(path)
        if args.details:
            write_json(args.details, details, lines=True)
        write_json(args.output, report)
        return 0 if report.get("release_passed", report.get("passed", False)) else 1
    except (OSError, ValueError, TypeError, LookupError, RuntimeError) as exc:
        # Neither arbitrary input fields nor exception messages belong in a public report.
        write_json(args.output, {"passed": False, "release_passed": False, "blocked": True,
                                 "failure_reasons": [type(exc).__name__]})
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
