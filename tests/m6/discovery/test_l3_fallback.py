"""L3 pluggable AI fallback: default off, strict parsing and L2 reverification."""

from __future__ import annotations

import json

import httpx
import pytest

from app.m5_kb.m6_contract import L3Config, L3ResponseError, load_l3_config, parse_l3_response
from app.m5_kb.m6_discovery import (
    DiscoveryCache,
    L3Adapter,
    ProviderError,
    PublicWork,
    discover,
    l3_eligible,
    resolve_l3_config,
)
from app.m5_kb.m6_discovery.l1 import analyze_l1
from tests.m6.discovery._helpers import StubClient, make_seed
from tests.m6.fixtures import golden_v1 as golden

APPROVED_AI = golden.L3_APPROVED_ENDPOINT_GOLDEN
ELIGIBLE_TITLE = "扶摇 电视原声带"


def _envelope(content: str) -> httpx.Response:
    return httpx.Response(
        200,
        json={"choices": [{"message": {"content": content}}]},
    )


def _forbidden_transport(label: str):
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"{label} outbound was called: {request.url}")

    return httpx.MockTransport(handler)


def _config(model: str = "fixture-model", endpoint: str = APPROVED_AI) -> L3Config:
    return L3Config(
        base_url=endpoint,
        api_key="fixture-only-key",
        model=model,
        approved_endpoints=(endpoint,),
    )


def _content_handler(
    content: str,
    captured: list[dict] | None = None,
    *,
    status: int = 200,
    headers: dict[str, str] | None = None,
) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        if captured is not None:
            captured.append(json.loads(request.content))
        if status != 200:
            return httpx.Response(status, headers=headers or {})
        return _envelope(content)

    return httpx.MockTransport(handler)


def test_l3_is_disabled_by_default_and_for_partial_configuration():
    for environ in golden.L3_ENV_DISABLED_GOLDEN:
        facts = discover(
            make_seed(ELIGIBLE_TITLE),
            environ=environ,
            l3_transport=_forbidden_transport("l3"),
        )
        assert facts.reason == "no-match"
        assert facts.public_ids == {}
    # Even all three settings are insufficient without an explicitly approved endpoint.
    facts = discover(
        make_seed(ELIGIBLE_TITLE),
        environ=golden.L3_ENV_ENABLED_GOLDEN,
        l3_transport=_forbidden_transport("l3"),
    )
    assert facts.reason == "no-match"


def test_l3_config_loader_strips_non_secret_fields_and_preserves_key():
    env = {
        "M6_AI_BASE_URL": "  https://ai.fixture.invalid/v1  ",
        "M6_AI_API_KEY": " fixture-only-key ",
        "M6_AI_MODEL": "  fixture-model ",
    }
    config = load_l3_config(env, approved_endpoints=(APPROVED_AI,))
    assert config.base_url == APPROVED_AI
    assert config.model == "fixture-model"
    assert config.api_key == " fixture-only-key "
    assert "fixture-only-key" not in repr(config)
    assert config.configured is True
    assert config.enabled is True
    assert load_l3_config(env).enabled is False

    explicit = _config()
    assert resolve_l3_config(config=explicit, environ={}) is explicit
    assert resolve_l3_config(environ=env).enabled is False
    resolved = resolve_l3_config(
        environ={**env, "M6_AI_APPROVED_ENDPOINTS": APPROVED_AI}
    )
    assert resolved.enabled is True


def test_l3_requires_approved_https_endpoint_and_never_fetches_when_disabled():
    configured_unapproved = L3Config(
        base_url=APPROVED_AI,
        api_key="fixture-only-key",
        model="fixture-model",
        approved_endpoints=("https://other.fixture.invalid/v1",),
    )
    facts = discover(
        make_seed(ELIGIBLE_TITLE),
        ai_config=configured_unapproved,
        l3_transport=_forbidden_transport("l3"),
    )
    assert facts.reason == "no-match"

    insecure = L3Config(
        base_url="http://ai.fixture.invalid/v1",
        api_key="fixture-only-key",
        model="fixture-model",
        approved_endpoints=("http://ai.fixture.invalid/v1",),
    )
    assert insecure.enabled is True
    assert L3Adapter(insecure).enabled is False
    disabled = L3Adapter(insecure)
    assert disabled.propose("扶摇").decision == "disabled"
    assert disabled.model == ""

    captured: list[dict] = []
    enabled = L3Adapter(
        _config(),
        transport=_content_handler(
            '{"decision":"reject","name":"","confidence":0}',
            captured,
            status=429,
        ),
    )
    assert enabled.enabled is True
    assert enabled.model == "fixture-model"
    with pytest.raises(ProviderError) as caught:
        enabled.propose("扶摇")
    assert caught.value.code == "l3_http_429"
    assert len(captured) == 1


def test_l3_approved_configuration_triggers_only_for_eligible_names():
    captured: list[dict] = []
    transport = _content_handler(
        '{"decision":"reject","name":"","confidence":0}', captured
    )
    facts = discover(
        make_seed(ELIGIBLE_TITLE),
        ai_config=_config(),
        environ={},
        l3_transport=transport,
    )
    assert facts.reason == "l3-reject"
    assert len(captured) == 1
    assert captured[0]["messages"][1]["content"] == "扶摇"
    assert captured[0]["model"] == "fixture-model"

    # Ordinary pop albums are rejected at L1 before any AI call.
    pop = discover(
        make_seed("合成夜曲"),
        ai_config=_config(),
        environ={},
        l3_transport=_forbidden_transport("l3"),
    )
    assert pop.reason == "ordinary-pop"

    # Packaging-only series roots are rejected before any AI call.
    packaging = discover(
        make_seed("假面骑士 CD-BOX"),
        ai_config=_config(),
        environ={},
        l3_transport=_forbidden_transport("l3"),
    )
    assert packaging.reason == "series-root-only"

    # L1-ok but neither OST-like nor a work-context foreign title: L3 stays idle.
    no_ost = discover(
        make_seed("假面骑士时王 卷盘包装"),
        ai_config=_config(),
        environ={},
        l3_transport=_forbidden_transport("l3"),
    )
    assert no_ost.reason == "no-match"

    # Zi-O alone lacks series context, so L3 must not guess.
    zi_o = discover(
        make_seed("时王 OST"),
        ai_config=_config(),
        environ={},
        l3_transport=_forbidden_transport("l3"),
    )
    assert zi_o.reason == "ambiguous-pop"

    assert l3_eligible(analyze_l1("Tokyo Ghoul Season 2")) is True
    assert l3_eligible(analyze_l1("假面骑士时王 卷盘包装")) is False
    assert l3_eligible(analyze_l1("合成夜曲")) is False


def test_foreign_work_context_title_is_eligible_without_ost_word():
    captured: list[dict] = []
    facts = discover(
        make_seed("Tokyo Ghoul Season 2"),
        ai_config=_config(),
        environ={},
        l3_transport=_content_handler(
            '{"decision":"reject","name":"","confidence":0}', captured
        ),
    )
    assert facts.reason == "l3-reject"
    assert captured[0]["messages"][1]["content"] == "Tokyo Ghoul Season 2"


@pytest.mark.parametrize(
    ("name", "content", "reason"),
    [
        ("fenced", '```json\n{"decision":"reject","name":"","confidence":0}\n```', "json"),
        (
            "duplicate-key",
            '{"decision":"reject","name":"","confidence":0,"confidence":0}',
            "duplicate_key",
        ),
        (
            "nan",
            '{"decision":"candidate","name":"Ultraman","confidence":NaN}',
            "non_finite",
        ),
        ("oversize", " " * 2100, "size"),
        (
            "low-confidence",
            '{"decision":"candidate","name":"Ultraman","confidence":0.9499}',
            "candidate_confidence",
        ),
        (
            "trailing",
            '{"decision":"reject","name":"","confidence":0} extra',
            "trailing",
        ),
        (
            "extra-id",
            '{"decision":"candidate","name":"Ultraman","confidence":0.95,"id":"w1"}',
            "schema",
        ),
        (
            "reject-nonempty",
            '{"decision":"reject","name":"Ultraman","confidence":0}',
            "reject_shape",
        ),
    ],
)
def test_l3_invalid_responses_are_rejected_and_never_bind(name, content, reason):
    captured: list[dict] = []
    facts = discover(
        make_seed(ELIGIBLE_TITLE),
        ai_config=_config(),
        environ={},
        l3_transport=_content_handler(content, captured),
    )
    assert facts.reason == "l3-invalid:" + reason
    assert ("l3:invalid:" + reason) in facts.evidence
    assert facts.public_ids == {}
    assert facts.parent is None
    assert len(captured) == 1
    assert captured[0]["messages"][1]["content"] == "扶摇"


def test_l3_golden_parser_valid_and_invalid_cases_remain_contract_compatible():
    # The adapter must reject every frozen invalid payload and never echo content.
    for case in golden.L3_INVALID_GOLDEN:
        raw = case["raw"]
        if isinstance(raw, bytes):
            with pytest.raises(L3ResponseError) as caught:
                parse_l3_response(raw)
            assert caught.value.reason == case["reason"]
            continue
        adapter = L3Adapter(_config(), transport=_content_handler(raw))
        outcome = adapter.propose("扶摇")
        assert outcome.decision == "invalid"
        assert outcome.reason == case["reason"]

    for case in golden.L3_VALID_GOLDEN:
        raw = case["raw"]
        if not isinstance(raw, str):
            continue
        adapter = L3Adapter(_config(), transport=_content_handler(raw))
        outcome = adapter.propose("扶摇")
        assert outcome.decision == case["expected"]["decision"]
        assert outcome.name == case["expected"]["name"]
        assert outcome.confidence == case["expected"]["confidence"]


def test_l3_candidate_must_be_independently_reverified_by_l2():
    l2_stub = StubClient(())
    facts = discover(
        make_seed(ELIGIBLE_TITLE),
        ai_config=_config(),
        environ={},
        bangumi_client=l2_stub,
        l3_transport=_content_handler(
            '{"decision":"candidate","name":"虚构作品","confidence":0.99}'
        ),
    )
    assert facts.reason == "l3-unverified"
    assert facts.public_ids == {}
    assert facts.parent is None
    assert facts.canonical_name == "扶摇"
    assert "l3:unverified" in facts.evidence
    assert l2_stub.calls == ["扶摇", "虚构作品"]


def test_l3_candidate_verified_by_l2_returns_only_l2_public_facts():
    def works(name: str):
        if name == "扶摇传":
            return (
                PublicWork(
                    provider="bangumi",
                    names=("扶摇传", "Legend of Fuyao"),
                    media="tv",
                    public_ids={"bangumi": "55"},
                    year=2018,
                ),
            )
        return ()

    l2_stub = StubClient(works)
    facts = discover(
        make_seed("扶摇 OST", year=2018),
        ai_config=_config(),
        environ={},
        bangumi_client=l2_stub,
        l3_transport=_content_handler(
            '{"decision":"candidate","name":"扶摇传","confidence":0.99}'
        ),
    )
    assert facts.reason == "candidate"
    assert facts.canonical_name == "扶摇传"
    assert dict(facts.public_ids) == {"bangumi": "55"}
    assert facts.parent is None
    assert facts.verified_names == ("扶摇传", "Legend of Fuyao")
    assert "l3:reverified" in facts.evidence
    assert "l2:bangumi" in facts.evidence
    assert l2_stub.calls == ["扶摇", "扶摇传"]


def test_l3_candidate_with_sensitive_name_is_not_sent_to_l2():
    def works(name: str):
        if name == "扶摇":
            return ()
        raise AssertionError(f"L2 must not be called with candidate: {name}")

    l2_stub = StubClient(works)
    facts = discover(
        make_seed(ELIGIBLE_TITLE),
        ai_config=_config(),
        environ={},
        bangumi_client=l2_stub,
        l3_transport=_content_handler(
            '{"decision":"candidate","name":"user@example.invalid","confidence":0.99}'
        ),
    )
    assert facts.reason == "l3-unverified"
    assert facts.public_ids == {}
    assert l2_stub.calls == ["扶摇"]


def test_l3_dedup_by_model_and_prompt_schema_and_cache_replay(tmp_path):
    cache = DiscoveryCache(tmp_path / "discovery.sqlite")
    captured: list[dict] = []
    transport = _content_handler(
        '{"decision":"reject","name":"","confidence":0}',
        captured,
    )
    first = discover(
        make_seed(ELIGIBLE_TITLE),
        ai_config=_config("fixture-model-a"),
        environ={},
        cache=cache,
        l3_transport=transport,
    )
    second = discover(
        make_seed(ELIGIBLE_TITLE),
        ai_config=_config("fixture-model-a"),
        environ={},
        cache=cache,
        l3_transport=transport,
    )
    assert first.reason == second.reason == "l3-reject"
    assert len(captured) == 1
    assert captured[0]["model"] == "fixture-model-a"

    changed_model = discover(
        make_seed(ELIGIBLE_TITLE),
        ai_config=_config("fixture-model-b"),
        environ={},
        cache=cache,
        l3_transport=transport,
    )
    assert changed_model.reason == "l3-reject"
    assert len(captured) == 2
    assert captured[1]["model"] == "fixture-model-b"

    changed_schema = discover(
        make_seed(ELIGIBLE_TITLE),
        ai_config=_config("fixture-model-a"),
        environ={},
        cache=cache,
        prompt_schema_version="schema-v2",
        l3_transport=transport,
    )
    assert changed_schema.reason == "l3-reject"
    assert len(captured) == 3
    assert captured[2]["model"] == "fixture-model-a"

    # Old versioned rows remain replayable.
    l3_rows = [row for row in cache.rows() if row["layer"] == "l3"]
    assert len(l3_rows) == 3
    assert {row["model"] for row in l3_rows} == {
        "fixture-model-a",
        "fixture-model-b",
    }
    assert {row["prompt_schema_version"] for row in l3_rows} >= {"schema-v2"}
    assert all(row["outcome"] == "reject" for row in l3_rows)
    cache.close()


def test_l3_network_failure_is_reported_and_redirect_not_followed():
    def failing(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("fixture", request=request)

    facts = discover(
        make_seed(ELIGIBLE_TITLE),
        ai_config=_config(),
        environ={},
        l3_transport=httpx.MockTransport(failing),
    )
    assert facts.reason == "network-error"
    assert "l3:error" in facts.evidence

    redirects: list[httpx.Request] = []

    def redirect(request: httpx.Request) -> httpx.Response:
        redirects.append(request)
        return httpx.Response(302, headers={"Location": "https://evil.invalid/next"})

    adapter = L3Adapter(_config(), transport=httpx.MockTransport(redirect))
    with pytest.raises(ProviderError) as caught:
        adapter.propose("扶摇")
    assert caught.value.code == "l3_redirect"
    assert len(redirects) == 1
