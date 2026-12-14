import difflib
import itertools
import json
import re
from collections import Counter

import support


def test_manifest_validation_passes():
    assert support.ab().validate_manifest(support.manifest()) == []


def test_quotas_and_media():
    data = support.manifest()
    cases = data["cases"]
    works = [case for case in cases if case["family"] == "work"]
    credits = [case for case in cases if case["family"] == "credit"]
    negatives = [case for case in cases if case["family"] == "negative"]
    assert len(cases) >= 300
    assert len(works) >= 120
    assert len(credits) >= 80
    assert len(negatives) >= 100
    media = Counter(case["media_type"] for case in works)
    for name in ("movie", "tv", "anime", "game"):
        assert media[name] >= 25
    cross = [
        case for case in works
        if {"cross_language", "transliteration"} & set(case["tags"])
    ]
    assert len(cross) >= 40


def test_credit_roles_and_required_names():
    credits = [
        case for case in support.manifest()["cases"] if case["family"] == "credit"
    ]
    roles = Counter(role for case in credits for role in case["roles"])
    for role in ("lyricist", "composer", "arranger"):
        assert roles[role] >= 1
    queries = {case["query"] for case in credits}
    for name in ("林夕", "方文山 作词", "周杰伦 作曲", "泽野弘之", "久石让"):
        assert name in queries


def test_representative_queries_are_visible_positives():
    cases = support.manifest()["cases"]
    for query in (
        "你的名字",
        "进击的巨人",
        "原神",
        "千与千寻",
        "鬼灭之刃",
        "泽野弘之",
        "久石让",
        "方文山 作词",
        "周杰伦 作曲",
    ):
        matches = [case for case in cases if case["query"] == query]
        assert matches, query
        assert any(
            case["target_status"] == "present"
            and any(
                key in case["allowed_ids"] and case["relevance"][key] >= 2
                for key in case["ordering_assertions"].get("top3", ())
            )
            for case in matches
        ), query


def test_negative_categories_cover_required_risks():
    cases = support.manifest()["cases"]
    categories = Counter()
    for case in cases:
        if case["target_status"] != "present":
            for tag in case["tags"]:
                if tag.startswith("negative:"):
                    categories[tag.split(":", 1)[1]] += 1
    for name in (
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
    ):
        assert categories[name] >= 1, name


def test_splits_are_disjoint_by_family_and_recording():
    data = support.manifest()
    splits = {"tuning": 0, "holdout": 0}
    family_splits, recording_splits = {}, {}
    for case in data["cases"]:
        splits[case["split"]] += 1
        family = case["family_id"]
        assert family_splits.setdefault(family, case["split"]) == case["split"]
        for recording in case["recording_ids"]:
            assert recording_splits.setdefault(recording, case["split"]) == case["split"]
    assert splits["tuning"] > 0
    assert splits["holdout"] > 0


def test_work_family_and_recording_sets_never_cross_splits():
    cases = support.manifest()["cases"]
    tuning = [case for case in cases if case["split"] == "tuning"]
    holdout = [case for case in cases if case["split"] == "holdout"]
    assert all(case["work_family_id"] for case in cases)
    tuning_families = {case["work_family_id"] for case in tuning}
    holdout_families = {case["work_family_id"] for case in holdout}
    assert tuning_families & holdout_families == set()
    tuning_recordings = {rec for case in tuning for rec in case["recording_ids"]}
    holdout_recordings = {rec for case in holdout for rec in case["recording_ids"]}
    assert tuning_recordings & holdout_recordings == set()
    tuning_queries = {case["query"] for case in tuning}
    holdout_queries = {case["query"] for case in holdout}
    assert tuning_queries & holdout_queries == set()
    grouped = {}
    for case in cases:
        grouped.setdefault(case["work_family_id"], set()).add(case["split"])
    assert all(len(values) == 1 for values in grouped.values()), grouped


def _normalize(query):
    return re.sub(r"[\s\W_]+", "", query).lower()


def test_negative_queries_are_not_mechanical_template_fills():
    cases = support.manifest()["cases"]
    negatives = [case for case in cases if case["family"] == "negative"]
    assert len({_normalize(case["query"]) for case in negatives}) == len(negatives)
    for case in negatives:
        assert not re.search(r"\S+\s+[A-Za-z]$", case["query"]), case["query"]
    grouped = {}
    for case in negatives:
        for tag in case["tags"]:
            if tag.startswith("negative:"):
                grouped.setdefault(tag.split(":", 1)[1], []).append(case["query"])
    for category, queries in grouped.items():
        for left, right in itertools.combinations(queries, 2):
            ratio = difflib.SequenceMatcher(None, left, right).ratio()
            assert ratio < 0.8, (category, left, right, ratio)


def test_revoked_cases_are_distinct_real_scenarios():
    cases = support.manifest()["cases"]
    revoked = [case for case in cases if "negative:revoked" in case["tags"]]
    assert len(revoked) == 12
    queries = [case["query"] for case in revoked]
    assert len({_normalize(query) for query in queries}) == len(queries)
    assert len({case["work_family_id"] for case in revoked}) == len(revoked)
    assert all(not re.fullmatch(r"(?:撤权|撤销)\s*作品\s*[A-Za-z]", query) for query in queries)
    for left, right in itertools.combinations(queries, 2):
        assert difflib.SequenceMatcher(None, left, right).ratio() < 0.8
    joined = " ".join(queries)
    for keyword in ("撤销", "越权", "跨库", "未授权", "共享"):
        assert keyword in joined, keyword


def test_double_annotation_and_relevance_grades():
    data = support.manifest()
    annotation = data["annotation"]
    assert annotation["annotators"] == 2
    assert annotation["adjudicator"]
    assert annotation["summary_sha256"] == support.ab().annotation_digest(data["cases"])
    assert annotation["disagreements"] >= 0
    for case in data["cases"]:
        votes = case["label_votes"]
        assert votes["final"] == support.ab().relevance_digest(case["relevance"])[:16]
        assert len(votes["a"]) == len(votes["b"]) == 16
        for grade in case["relevance"].values():
            assert 0 <= grade <= 3


def test_no_visible_positive_are_listed_not_dropped():
    data = support.manifest()
    by_id = {case["case_id"]: case for case in data["cases"]}
    assert data["no_visible_positive"]
    for case_id in data["no_visible_positive"]:
        assert case_id in by_id
        assert by_id[case_id]["target_status"] != "present"
        assert not any(
            key in by_id[case_id]["allowed_ids"] and grade >= 2
            for key, grade in by_id[case_id]["relevance"].items()
        )


def test_fixture_is_frozen_json_with_a_single_snapshot():
    data = support.manifest()
    assert data["frozen"] is True
    assert data["stage"] == "formal"
    assert len(data["snapshot_hash"]) == 64
    assert {case["snapshot_hash"] for case in data["cases"]} == {data["snapshot_hash"]}
    assert json.loads(json.dumps(data, ensure_ascii=False)) == data
