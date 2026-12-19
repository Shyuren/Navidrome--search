"""P2 freeze tests for the M6 v1 shared contract, fixtures and L3 parser."""

import dataclasses
import re
from hashlib import sha256

import pytest

from app.m5_kb import m6_contract as contract
from app.m5_kb.m6_contract import (
    AlbumDecision,
    AlbumSeed,
    CandidatePlan,
    FactSet,
    L3ResponseError,
    StagedDelta,
    ValidatedProjection,
    album_decision_qualifies,
    egress_block_reason,
    ensure_public_name,
    is_public_name,
    l3_enabled,
    load_l3_config,
    parse_l3_response,
    public_name_reason,
    series_closure_allowed,
)
from tests.m6.fixtures import golden_v1 as golden

DATACLASSES = (AlbumSeed, FactSet, AlbumDecision, ValidatedProjection, StagedDelta, CandidatePlan)


def test_contract_constants_match_frozen_golden_values():
    for name, expected in golden.CONTRACT_CONSTANTS_GOLDEN.items():
        assert getattr(contract, name) == expected
    assert contract.ALBUM_SCORE_CANONICAL_NAME == 400
    assert contract.ALBUM_SCORE_SOUNDTRACK_RELEASE == 300
    assert contract.ALBUM_SCORE_AUTHORITATIVE_TYPE == 200
    assert contract.ALBUM_SCORE_SECOND_SOURCE == 100
    assert sum(contract.ALBUM_REQUIRED_SCORE_COMPONENTS) == contract.ALBUM_SCORE_MIN
    assert sum(
        (
            contract.ALBUM_SCORE_CANONICAL_NAME,
            contract.ALBUM_SCORE_SOUNDTRACK_RELEASE,
            contract.ALBUM_SCORE_AUTHORITATIVE_TYPE,
            contract.ALBUM_SCORE_SECOND_SOURCE,
        )
    ) == 1000
    assert contract.L1_ROOT_GROUPS == golden.L1_ROOT_GROUPS_GOLDEN


def test_l3_schema_is_exactly_frozen_and_digest_matches():
    assert contract.L3_RESPONSE_SCHEMA == golden.L3_RESPONSE_SCHEMA_GOLDEN
    assert golden.canonical_json_bytes(contract.L3_RESPONSE_SCHEMA) == (
        golden.canonical_json_bytes(golden.L3_RESPONSE_SCHEMA_GOLDEN)
    )
    digest = sha256(golden.canonical_json_bytes(contract.L3_RESPONSE_SCHEMA)).hexdigest()
    assert digest == golden.L3_RESPONSE_SCHEMA_SHA256
    assert contract.L3_RESPONSE_SCHEMA["additionalProperties"] is False
    assert contract.L3_RESPONSE_SCHEMA["required"] == ["decision", "name", "confidence"]


@pytest.mark.parametrize("cls", DATACLASSES, ids=lambda cls: cls.__name__)
def test_contract_dataclasses_are_frozen(cls):
    assert dataclasses.is_dataclass(cls)
    assert cls.__dataclass_params__.frozen is True


def test_contract_dataclasses_defaults_and_immutable_containers():
    assert FactSet().version == "v1"
    assert AlbumDecision("album-key").version == "v1"
    assert ValidatedProjection("base-digest").proof_version == "v1"
    assert CandidatePlan().kb_version == "v1"

    seed = AlbumSeed("instance", 1, "album", flags=["quarantined"])
    assert seed.flags == frozenset({"quarantined"})
    with pytest.raises(dataclasses.FrozenInstanceError):
        seed.library = 2

    facts = FactSet(
        verified_names=["奥特曼"],
        public_ids={"fixture": "1"},
        evidence=("l1",),
    )
    assert facts.v == "v1"
    assert facts.parent_wid is None
    assert facts.verified_names == ("奥特曼",)
    assert facts.evidence == ("l1",)
    with pytest.raises(TypeError):
        facts.public_ids["fixture"] = "2"
    with pytest.raises(dataclasses.FrozenInstanceError):
        facts.canonical_name = "changed"

    decision = AlbumDecision("album-key", evidence_ids=["proof-1"])
    assert decision.evidence_ids == ("proof-1",)
    projection = ValidatedProjection("base-digest", aliases="Ultraman", work_refs={"w": "ost"})
    assert projection.aliases == ("Ultraman",)
    with pytest.raises(TypeError):
        projection.work_refs["w"] = "other"
    delta = StagedDelta(events=[1], affected_albums=["album-1"])
    assert delta.events == (1,)
    assert delta.affected_albums == ("album-1",)
    plan = CandidatePlan(affected_albums=["album-1"], digests={"kb": "digest"})
    assert plan.affected_albums == ("album-1",)
    with pytest.raises(TypeError):
        plan.digests["kb"] = "other"


def test_l1_trilingual_root_patterns_cover_frozen_groups():
    assert contract.SERIES_ROOTS == dict(zip(golden.L1_ROOT_KEYS_GOLDEN, golden.L1_ROOT_GROUPS_GOLDEN))
    patterns = dict(contract.L1_ROOT_PATTERNS)
    assert tuple(patterns) == tuple(group[0] for group in golden.L1_ROOT_GROUPS_GOLDEN)
    for index, row in enumerate(golden.L1_ROOTS_GOLDEN):
        variants = row["variants"]
        pattern = contract.L1_ROOT_GROUP_PATTERNS[index][1]
        for variant in variants:
            assert pattern.search(variant)
            assert pattern.search(variant.upper())
            assert contract.L1_ROOT_RE.search(variant)
        for query in row["queries"]:
            assert contract.L1_ROOT_RE.search(query)
        for other in golden.L1_ROOTS_GOLDEN[:index] + golden.L1_ROOTS_GOLDEN[index + 1:]:
            for variant in other["variants"]:
                assert not pattern.search(variant)

    for query in ("时王", "ジオウ", "Zi-O", "ZI O", "zi_o"):
        assert contract.ZI_O_ROOT_RE.search(query)
        assert not contract.ZI_O_CONTEXT_RE.search(query)
    for query in ("奥特曼", "ウルトラマン", "Ultraman", "假面骑士", "仮面ライダー", "Kamen Rider"):
        assert contract.ZI_O_CONTEXT_RE.search(query)
        assert not contract.ZI_O_ROOT_RE.search(query)


def test_l1_wrapper_tokens_and_positive_strip_fixtures_are_frozen():
    assert contract.L1_WRAPPER_TOKENS == golden.L1_WRAPPER_TOKENS_GOLDEN
    for token in golden.L1_WRAPPER_TOKENS_GOLDEN:
        assert contract.L1_WRAPPER_RE.search(f"{token} 标题")
        assert contract.L1_WRAPPER_RE.search(f"标题 {token}")
    for raw, expected, group_key in golden.L1_STRIP_POSITIVE_GOLDEN:
        assert contract.L1_WRAPPER_RE.search(raw), raw
        assert "CD-BOX" in raw or "OST" in raw or "stripped shell" not in expected
        assert expected
        index = golden.L1_ROOT_KEYS_GOLDEN.index(group_key)
        assert contract.L1_ROOT_GROUP_PATTERNS[index][1].search(expected)
    for shell in golden.L1_EMPTY_SHELLS_GOLDEN:
        assert contract.L1_WRAPPER_RE.fullmatch(shell), shell


def test_public_name_whitelist_golden_positive_and_negative_cases():
    for name in golden.PUBLIC_NAME_VALID_GOLDEN:
        assert public_name_reason(name) is None, name
        assert is_public_name(name)
        assert ensure_public_name(name) == name
    for name, reason in golden.PUBLIC_NAME_INVALID_GOLDEN:
        assert public_name_reason(name) == reason, name
        assert not is_public_name(name)
        with pytest.raises(ValueError, match=f"^public_name:{reason}$"):
            ensure_public_name(name)
    assert public_name_reason("abc", max_length=2) == "length"
    assert public_name_reason(123) == "type"
    assert set(contract.SENSITIVE_NAME_PATTERNS) == {
        "control", "link", "email", "path", "credential", "private"
    }
    assert contract.L1_SENSITIVE_NAME_RULES == contract.SENSITIVE_NAME_RULES


def test_seed_egress_gate_blocks_sensitive_flags_and_titles():
    assert golden.GOLDEN_SEED.egress_reason() is None
    assert egress_block_reason(golden.GOLDEN_SEED) is None
    assert golden.GOLDEN_BLOCKED_SEEDS[0].egress_reason() == "flags"
    assert golden.GOLDEN_BLOCKED_SEEDS[1].egress_reason() == "link"
    assert egress_block_reason(object()) == "seed"
    flagged = AlbumSeed("i", 1, "a", public_title="奥特曼", flags=frozenset({"D"}))
    assert egress_block_reason(flagged) == "flags"
    assert "quarantined" in contract.SENSITIVE_FLAGS


def test_l3_is_disabled_by_default_and_requires_approved_endpoint(monkeypatch):
    monkeypatch.delenv("M6_AI_BASE_URL", raising=False)
    monkeypatch.delenv("M6_AI_API_KEY", raising=False)
    monkeypatch.delenv("M6_AI_MODEL", raising=False)
    assert not contract.load_l3_config().enabled
    assert not contract.load_l3_config(
        approved_endpoints=(golden.L3_APPROVED_ENDPOINT_GOLDEN,)
    ).enabled
    assert not l3_enabled()

    for env in golden.L3_ENV_DISABLED_GOLDEN:
        config = load_l3_config(
            env, approved_endpoints=(golden.L3_APPROVED_ENDPOINT_GOLDEN,)
        )
        assert config.configured is False
        assert config.enabled is False
        assert l3_enabled(
            env, approved_endpoints=(golden.L3_APPROVED_ENDPOINT_GOLDEN,)
        ) is False

    endpoint = golden.L3_APPROVED_ENDPOINT_GOLDEN
    enabled = load_l3_config(golden.L3_ENV_ENABLED_GOLDEN, approved_endpoints=(endpoint,))
    assert enabled.configured and enabled.enabled
    assert l3_enabled(golden.L3_ENV_ENABLED_GOLDEN, approved_endpoints=(endpoint,))
    assert not load_l3_config(golden.L3_ENV_ENABLED_GOLDEN).enabled
    assert not load_l3_config(
        golden.L3_ENV_ENABLED_GOLDEN, approved_endpoints=("https://other.invalid",)
    ).enabled

    spaced = load_l3_config(
        {
            "M6_AI_BASE_URL": " https://ai.fixture.invalid/v1 ",
            "M6_AI_API_KEY": " fixture-key ",
            "M6_AI_MODEL": " fixture-model ",
        },
        approved_endpoints=("https://ai.fixture.invalid/v1",),
    )
    assert spaced.base_url == "https://ai.fixture.invalid/v1"
    assert spaced.model == "fixture-model"
    assert spaced.api_key == " fixture-key "
    assert spaced.enabled
    assert "fixture-key" not in repr(spaced)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(case["raw"], case["expected"]) for case in golden.L3_VALID_GOLDEN],
    ids=[case["name"] for case in golden.L3_VALID_GOLDEN],
)
def test_parse_l3_response_accepts_frozen_valid_cases(raw, expected):
    assert parse_l3_response(raw) == expected


@pytest.mark.parametrize(
    ("raw", "reason"),
    [(case["raw"], case["reason"]) for case in golden.L3_INVALID_GOLDEN],
    ids=[case["name"] for case in golden.L3_INVALID_GOLDEN],
)
def test_parse_l3_response_rejects_frozen_invalid_cases(raw, reason):
    with pytest.raises(L3ResponseError) as caught:
        parse_l3_response(raw)
    assert caught.value.reason == reason
    assert str(caught.value) == reason
    assert "Ultraman" not in str(caught.value)
    assert "w1" not in str(caught.value)


def test_l3_invalid_fixture_set_covers_required_failures():
    reasons = {case["name"]: case["reason"] for case in golden.L3_INVALID_GOLDEN}
    required = {
        "oversize",
        "fenced",
        "empty",
        "trailing-object",
        "duplicate-key",
        "nan",
        "infinity",
        "candidate-empty",
        "candidate-low-confidence",
        "reject-nonempty-name",
        "reject-nonzero-confidence",
        "extra-id",
        "extra-aliases",
        "extra-parent",
        "extra-authorization",
    }
    assert required <= set(reasons)
    assert reasons["duplicate-key"] == "duplicate_key"
    assert reasons["nan"] == reasons["infinity"] == "non_finite"
    assert reasons["candidate-low-confidence"] == "candidate_confidence"
    assert reasons["reject-nonempty-name"] == reasons["reject-nonzero-confidence"] == (
        "reject_shape"
    )


def test_parse_l3_response_byte_boundary_is_exact():
    raw = b'{"decision":"reject","name":"","confidence":0}'
    at_limit = b" " * (contract.L3_MAX_BYTES - len(raw)) + raw
    assert len(at_limit) == contract.L3_MAX_BYTES
    assert parse_l3_response(at_limit) == {
        "decision": "reject",
        "name": "",
        "confidence": 0,
    }
    over_limit = b" " + at_limit
    assert len(over_limit) == contract.L3_MAX_BYTES + 1
    with pytest.raises(L3ResponseError) as caught:
        parse_l3_response(over_limit)
    assert caught.value.reason == "size"


def test_parse_l3_response_validator_is_pluggable_and_sanitized():
    seen = []

    def accepts(payload, schema):
        seen.append((payload, schema))
        return None

    raw = '{"decision":"candidate","name":"Ultraman","confidence":0.95}'
    assert parse_l3_response(raw, validator=accepts) == {
        "decision": "candidate",
        "name": "Ultraman",
        "confidence": 0.95,
    }
    assert len(seen) == 1
    assert seen[0][0]["name"] == "Ultraman"
    assert seen[0][1] is contract.L3_RESPONSE_SCHEMA

    def rejects(_payload, _schema):
        return False

    with pytest.raises(L3ResponseError) as caught:
        parse_l3_response(raw, validator=rejects)
    assert caught.value.reason == "validator"

    def explodes(_payload, _schema):
        raise RuntimeError("model-secret-value")

    with pytest.raises(L3ResponseError) as caught:
        parse_l3_response(raw, validator=explodes)
    assert caught.value.reason == "validator"
    assert "model-secret-value" not in str(caught.value)


def test_parse_l3_response_rejects_bad_input_types_without_io():
    with pytest.raises(TypeError):
        parse_l3_response(None)
    with pytest.raises(TypeError):
        parse_l3_response({"decision": "reject"})


def test_album_decision_thresholds_components_and_veto():
    for case in golden.ALBUM_SCORE_CASES_GOLDEN:
        assert album_decision_qualifies(
            case["score"],
            case["runner_up"],
            required_components=case["required"],
            veto=case["veto"],
        ) is case["qualifies"], case["name"]
    assert album_decision_qualifies(contract.ALBUM_SCORE_MIN)
    assert not album_decision_qualifies(contract.ALBUM_SCORE_MIN, 751)
    assert not album_decision_qualifies(1000, 0, veto=True)
    assert not album_decision_qualifies(1000, 0, required_components=False)


def test_series_closure_includes_entry_and_blocks_twenty_five():
    assert series_closure_allowed(golden.SERIES_CLOSURE_GOLDEN["allowed"])
    assert not series_closure_allowed(golden.SERIES_CLOSURE_GOLDEN["blocked"])
    assert not series_closure_allowed(-1)
    assert not series_closure_allowed(True)
    assert contract.MAX_SERIES_CLOSURE == 24


def test_golden_contract_samples_are_serializable_sanitized_fixtures():
    assert golden.GOLDEN_SEED.egress_reason() is None
    assert golden.GOLDEN_SEED.flags == frozenset()
    assert golden.GOLDEN_FACTSET.version == "v1"
    assert dict(golden.GOLDEN_FACTSET.public_ids) == {"bangumi": "fixture-1"}
    assert golden.GOLDEN_ALBUM_DECISION.wid == "work:ultraman"
    assert golden.GOLDEN_PROJECTION.proof_version == "v1"
    assert golden.GOLDEN_STAGED_DELTA.affected_albums == ("album-fixture-001",)
    assert golden.GOLDEN_PLAN.kb_version == "v1"
    assert re.fullmatch(r"[0-9a-f]{64}", golden.GOLDEN_STAGED_DELTA.digest)
    assert golden.GOLDEN_VERSION == "m6-v1"
