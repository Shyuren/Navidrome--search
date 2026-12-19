"""L2 Bangumi/TMDB adapters: fixed HTTPS, no redirects/proxy, rate limits, retries."""

from __future__ import annotations

import json

import httpx
import pytest

from app.m5_kb.m6_discovery import (
    BangumiClient,
    CircuitOpenError,
    ProviderError,
    TmdbClient,
)
from tests.m6.discovery._helpers import FakeClock


def test_bangumi_adapter_parses_public_subjects_and_uses_fixed_https_host():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        body = json.loads(request.content)
        assert body == {"keyword": "奥特曼", "filter": {"type": [2]}}
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "id": 42,
                        "name": "Ultraman",
                        "name_cn": "奥特曼",
                        "date": "1996-09-07",
                        "platform": "TV",
                        "type": 2,
                    },
                    {"id": 43, "name": "Ultraman OST", "type": 3},
                    {"id": 44, "name": "Ultraman Movie", "date": "2004", "platform": "Movie", "type": 2},
                ]
            },
        )

    client = BangumiClient(transport=httpx.MockTransport(handler))
    works = client.search("奥特曼")
    assert len(searched := seen) == 1
    request = searched[0]
    assert request.method == "POST"
    assert request.url.scheme == "https"
    assert request.url.host == "api.bgm.tv"
    assert client.policy.base_url == "https://api.bgm.tv"
    assert client.policy.timeout == 5.0
    assert client.policy.client.trust_env is False
    assert client.policy.client.follow_redirects is False
    assert [work.provider for work in works] == ["bangumi", "bangumi"]
    assert works[0].names == ("Ultraman", "奥特曼")
    assert works[0].media == "tv"
    assert works[0].year == 1996
    assert dict(works[0].public_ids) == {"bangumi": "42"}
    assert works[1].media == "movie"
    assert works[1].year == 2004


def test_bangumi_adapter_rejects_private_name_before_any_request():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(200, json={"data": []})

    client = BangumiClient(transport=httpx.MockTransport(handler))
    with pytest.raises(ValueError, match="public_name"):
        client.search("http://example.invalid/album")
    assert calls == []


def test_tmdb_adapter_requires_token_from_explicit_env_and_hides_it():
    token = "tmdb-fixture-secret-token"
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "id": 10,
                        "media_type": "tv",
                        "name": "奥特曼",
                        "original_name": "Ultraman",
                        "first_air_date": "1996-09-07",
                    },
                    {
                        "id": 11,
                        "media_type": "movie",
                        "title": "奥特曼 剧场版",
                        "original_title": "Ultraman Movie",
                        "release_date": "2004-01-01",
                    },
                    {"id": 12, "media_type": "person", "name": "奥特曼"},
                ]
            },
        )

    disabled = TmdbClient(environ={}, transport=httpx.MockTransport(handler))
    assert disabled.enabled is False
    assert disabled.search("奥特曼") == ()
    assert calls == []

    client = TmdbClient.from_env(
        {"M5_TMDB_TOKEN": token}, transport=httpx.MockTransport(handler)
    )
    assert client.enabled is True
    assert token not in repr(client)
    works = client.search("奥特曼")
    assert len(calls) == 1
    request = calls[0]
    assert request.url.scheme == "https"
    assert request.url.host == "api.themoviedb.org"
    assert request.url.path == "/3/search/multi"
    assert request.url.params["query"] == "奥特曼"
    assert request.headers["authorization"] == f"Bearer {token}"
    assert client.policy.client.trust_env is False
    assert client.policy.client.follow_redirects is False
    assert [work.provider for work in works] == ["tmdb", "tmdb"]
    assert works[0].media == "tv" and works[0].year == 1996
    assert dict(works[0].public_ids) == {"tmdb": "10"}
    assert works[1].media == "movie" and works[1].year == 2004


def test_rate_limiter_allows_one_request_per_second():
    clock = FakeClock()
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(clock.now)
        return httpx.Response(200, json={"data": []})

    client = BangumiClient(
        transport=httpx.MockTransport(handler),
        clock=clock,
        sleep=clock.sleep,
    )
    client.search("奥特曼")
    client.search("假面骑士")
    assert len(calls) == 2
    assert calls[1] - calls[0] >= 1.0
    assert clock.sleeps == [1.0]


def test_429_respects_retry_after_header_and_retries():
    clock = FakeClock(100.0)
    attempts = []

    def handler(request: httpx.Request) -> httpx.Response:
        attempts.append(clock.now)
        if len(attempts) == 1:
            return httpx.Response(429, headers={"Retry-After": "7"})
        return httpx.Response(200, json={"data": []})

    client = BangumiClient(
        transport=httpx.MockTransport(handler),
        clock=clock,
        sleep=clock.sleep,
    )
    assert client.search("奥特曼") == ()
    assert len(attempts) == 2
    assert attempts[1] - attempts[0] >= 7.0
    assert 7.0 in clock.sleeps


def test_persistent_429_exhausts_two_retries_and_reports_sanitized_code():
    clock = FakeClock()
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(429, headers={"Retry-After": "2"})

    client = BangumiClient(
        transport=httpx.MockTransport(handler),
        clock=clock,
        sleep=clock.sleep,
    )
    with pytest.raises(ProviderError) as caught:
        client.search("奥特曼")
    assert caught.value.code == "http_429"
    assert len(calls) == 3  # initial + at most two retries
    assert clock.sleeps == [2.0, 2.0]


def test_5xx_retries_with_backoff_then_circuit_breaker_opens():
    clock = FakeClock()
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(503)

    client = BangumiClient(
        transport=httpx.MockTransport(handler),
        clock=clock,
        sleep=clock.sleep,
        max_retries=2,
        failure_threshold=2,
        cooldown=60.0,
    )
    for _ in range(2):
        with pytest.raises(ProviderError) as caught:
            client.search("奥特曼")
        assert caught.value.code == "http_5xx"
    assert len(calls) == 6
    with pytest.raises(CircuitOpenError) as caught:
        client.search("奥特曼")
    assert caught.value.code == "circuit_open"
    assert len(calls) == 6  # open circuit makes no outbound request


def test_redirects_are_never_followed():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(302, headers={"Location": "https://evil.invalid/next"})

    client = BangumiClient(transport=httpx.MockTransport(handler))
    with pytest.raises(ProviderError) as caught:
        client.search("奥特曼")
    assert caught.value.code == "redirect"
    assert len(calls) == 1


def test_invalid_or_duplicate_key_json_is_rejected_without_leaking_body():
    raw = b'{"data": [], "data": [{"id": 1}]}'

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=raw, headers={"content-type": "application/json"})

    client = BangumiClient(transport=httpx.MockTransport(handler))
    with pytest.raises(ProviderError) as caught:
        client.search("奥特曼")
    assert caught.value.code == "invalid_json"
    assert '"data"' not in str(caught.value)


def test_tmdb_http_policy_matches_bangumi_retry_and_circuit_rules():
    clock = FakeClock()

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": "1"})

    client = TmdbClient(
        token="fixture-token",
        transport=httpx.MockTransport(handler),
        clock=clock,
        sleep=clock.sleep,
        max_retries=1,
        failure_threshold=1,
    )
    with pytest.raises(ProviderError):
        client.search("奥特曼")
    with pytest.raises(CircuitOpenError):
        client.search("奥特曼")
