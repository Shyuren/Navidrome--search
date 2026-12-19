"""Outbound privacy gate: sensitive names and private library features never leave."""

from __future__ import annotations

import json
from urllib.parse import unquote

import httpx
import pytest

from app.m5_kb.m6_contract import L3Config
from app.m5_kb.m6_discovery import (
    discover,
    is_outbound_name,
    outbound_gate_reason,
    verify_outbound_name,
)
from tests.m6.fixtures import golden_v1 as golden
from tests.m6.discovery._helpers import StubClient, make_seed

APPROVED_AI = "https://ai.fixture.invalid/v1"


def _forbidden_transport(label: str):
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"{label} outbound was called: {request.url}")

    return httpx.MockTransport(handler)


@pytest.mark.parametrize(("raw", "reason"), golden.PUBLIC_NAME_INVALID_GOLDEN)
def test_contract_sensitive_names_are_rejected_with_zero_outbound(raw, reason):
    assert outbound_gate_reason(make_seed(raw)) == reason
    stub = StubClient(error=AssertionError("client must not be called"))
    facts = discover(
        make_seed(raw),
        bangumi_client=stub,
        tmdb_client=stub,
        ai_config=L3Config(
            base_url=APPROVED_AI,
            api_key="fixture-only",
            model="fixture-model",
            approved_endpoints=(APPROVED_AI,),
        ),
        l3_transport=_forbidden_transport("l3"),
    )
    assert facts.reason == "rejected_sensitive"
    assert stub.calls == []
    assert facts.public_ids == {}
    assert facts.canonical_name == ""


@pytest.mark.parametrize(
    "flags",
    [{"quarantined"}, {"private"}, {"internal"}, {"D"}, {"sensitive"}, {"p"}],
)
def test_sensitive_flags_reject_whole_seed(flags):
    seed = make_seed("奥特曼 电视原声带", flags=frozenset(flags))
    stub = StubClient()
    facts = discover(seed, bangumi_client=stub)
    assert facts.reason == "rejected_sensitive"
    assert "gate:flags" in facts.evidence
    assert stub.calls == []


def test_private_identifier_embedded_in_title_is_rejected():
    seed = make_seed(
        "album-private-123 OST",
        album_id="album-private-123",
        instance="instance-secret-xyz",
        member_digest="digest-secret-4567",
    )
    assert outbound_gate_reason(seed) == "private"
    stub = StubClient()
    facts = discover(seed, bangumi_client=stub)
    assert facts.reason == "rejected_sensitive"
    assert stub.calls == []
    named_library = make_seed("family-vault OST", library="family-vault")
    assert outbound_gate_reason(named_library) == "private"
    assert discover(named_library, bangumi_client=stub).reason == "rejected_sensitive"
    assert stub.calls == []


@pytest.mark.parametrize(
    "title",
    [
        "album_id=fixture OST",
        "library:1 奥特曼 OST",
        "私库 奥特曼 OST",
        "内部库 奥特曼 OST",
        "file://private/album OST",
        "\\\\server\\share\\album OST",
    ],
)
def test_private_library_markers_are_rejected(title):
    assert outbound_gate_reason(make_seed(title)) in {"private", "path"}
    facts = discover(make_seed(title), bangumi_client=StubClient())
    assert facts.reason == "rejected_sensitive"


def test_outbound_name_helpers_reject_sensitive_and_accept_public():
    assert is_outbound_name("奥特曼")
    assert verify_outbound_name("奥特曼") == "奥特曼"
    assert not is_outbound_name("user@example.invalid")
    with pytest.raises(ValueError, match="^public_name:email$"):
        verify_outbound_name("user@example.invalid")


def test_l2_outbound_requests_contain_only_cleaned_public_name():
    captured: list[tuple[str, str, bytes, dict[str, str]]] = []

    def bangumi_handler(request: httpx.Request) -> httpx.Response:
        captured.append(
            (
                "bangumi",
                str(request.url),
                request.content,
                {key: value for key, value in request.headers.items()},
            )
        )
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "id": 777,
                        "name": "Ultraman",
                        "name_cn": "奥特曼",
                        "date": "1996-09-07",
                        "platform": "TV",
                        "type": 2,
                    }
                ]
            },
        )

    tmdb_token = "tmdb-fixture-secret-token"

    def tmdb_handler(request: httpx.Request) -> httpx.Response:
        captured.append(
            (
                "tmdb",
                str(request.url),
                request.content,
                {key: value for key, value in request.headers.items()},
            )
        )
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "id": 888,
                        "media_type": "tv",
                        "name": "奥特曼",
                        "original_name": "Ultraman",
                        "first_air_date": "1996-09-07",
                    }
                ]
            },
        )

    seed = make_seed(
        "奥特曼 OST",
        instance="instance-secret-xyz",
        library=9,
        album_id="album-secret-123",
        source_rev="rev-secret-456",
        member_digest="digest-secret-789",
    )
    facts = discover(
        seed,
        bangumi_transport=httpx.MockTransport(bangumi_handler),
        tmdb_transport=httpx.MockTransport(tmdb_handler),
        tmdb_token=tmdb_token,
    )
    assert facts.reason == "candidate"
    assert facts.canonical_name == "奥特曼"
    assert dict(facts.public_ids) == {"bangumi": "777", "tmdb": "888"}
    assert {entry[0] for entry in captured} == {"bangumi", "tmdb"}

    private_values = (
        "instance-secret-xyz",
        "album-secret-123",
        "rev-secret-456",
        "digest-secret-789",
    )
    for provider, url, body, headers in captured:
        blob = json.dumps(
            {"url": url, "body": body.decode("utf-8", "replace"), "headers": headers},
            ensure_ascii=False,
        )
        for secret in private_values:
            assert secret not in blob
        if provider == "bangumi":
            parsed = json.loads(body)
            assert parsed == {"keyword": "奥特曼", "filter": {"type": [2]}}
            assert "limit=10" in url
            assert tmdb_token not in blob
        else:
            assert "query=%E5%A5%A5%E7%89%B9%E6%9B%BC" in url
            assert headers.get("authorization") == f"Bearer {tmdb_token}"
        assert "奥特曼" in unquote(blob)


def test_l3_outbound_contains_only_cleaned_short_public_name():
    captured: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        captured.append(body)
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {"decision": "reject", "name": "", "confidence": 0},
                                ensure_ascii=False,
                            )
                        }
                    }
                ]
            },
        )

    seed = make_seed(
        "扶摇 电视原声带",
        instance="instance-secret-xyz",
        album_id="album-secret-123",
        member_digest="digest-secret-789",
    )
    facts = discover(
        seed,
        ai_config=L3Config(
            base_url=APPROVED_AI,
            api_key="fixture-api-key",
            model="fixture-model",
            approved_endpoints=(APPROVED_AI,),
        ),
        l3_transport=httpx.MockTransport(handler),
    )
    assert facts.reason == "l3-reject"
    assert len(captured) == 1
    body_text = json.dumps(captured[0], ensure_ascii=False)
    assert captured[0]["messages"][1]["content"] == "扶摇"
    for secret in (
        "instance-secret-xyz",
        "album-secret-123",
        "digest-secret-789",
        "fixture-api-key",
    ):
        assert secret not in body_text
    assert captured[0]["model"] == "fixture-model"
