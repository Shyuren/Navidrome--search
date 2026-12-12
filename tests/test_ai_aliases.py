"""All provider calls are mocked; no real keys or external services are used."""

import asyncio
import json
import logging
import sqlite3
import time

import httpx
import pytest

from app.ai_aliases import AIAliases
from app.config import Settings
from app.indexer import SearchIndexer
from app.proxy import create_app
from tests.index_helpers import seed_index
from tests.test_proxy import reply, subsonic


@pytest.fixture
def ai_index(tmp_path):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    seed_index(index, [
        ("Unlisted Original", "Foreign Artist", "Soundtrack"),
        ("Unlisted Original (Live)", "Foreign Artist", "Concert"),
    ], aliases={})
    yield index
    index.close()


def options(tmp_path, **kwargs):
    return Settings(ai_alias_api_key="test-only-synthetic-key", index_db_path=str(tmp_path / "index.db"),
                    ai_alias_cache_path=str(tmp_path / "ai.db"), **kwargs)


def completion(candidates):
    return httpx.Response(200, json={"choices": [{"message": {
        "content": json.dumps({"candidates": candidates})}}]})


async def test_provider_success_verification_and_permanent_cache_across_restart(ai_index, tmp_path):
    calls = []
    settings = options(tmp_path, ai_alias_base_url="https://compatible.invalid/v1/",
                       ai_alias_model="custom-model")

    def handler(request):
        calls.append(request)
        assert request.url == "https://compatible.invalid/v1/chat/completions"
        assert request.headers["authorization"] == "Bearer test-only-synthetic-key"
        data = json.loads(request.content)
        assert data["model"] == "custom-model"
        assert data["messages"][1]["content"] == "冷门译名"
        return completion(["Unlisted Original", "Imaginary Missing Song", "Foreign Artist"])

    service = AIAliases(settings, ai_index, transport=httpx.MockTransport(handler))
    assert await service.expand("冷门译名") == ["Unlisted Original", "Foreign Artist"]
    assert await service.expand("冷门译名") == ["Unlisted Original", "Foreign Artist"]
    await service.close()
    service = AIAliases(settings, ai_index, transport=httpx.MockTransport(handler))
    assert await service.expand("冷門譯名") == ["Unlisted Original", "Foreign Artist"]
    await service.close()
    assert len(calls) == 1
    with sqlite3.connect(settings.ai_alias_cache_path) as connection:
        row = connection.execute("SELECT candidates, expires_at FROM ai_aliases").fetchone()
    assert json.loads(row[0]) == ["Unlisted Original", "Foreign Artist"]
    assert row[1] is None
    assert "test-only-synthetic-key" not in (tmp_path / "ai.db").read_bytes().decode(errors="ignore")


async def test_negative_cache_lasts_seven_days_then_retries(ai_index, tmp_path):
    calls = []

    def handler(request):
        calls.append(request)
        return completion(["Nonexistent Original"])

    service = AIAliases(options(tmp_path), ai_index, transport=httpx.MockTransport(handler))
    start = time.time()
    assert await service.expand("未收录译名") == []
    await service.close()
    service = AIAliases(options(tmp_path), ai_index, transport=httpx.MockTransport(handler))
    assert await service.expand("未收录译名") == []
    assert len(calls) == 1
    with sqlite3.connect(tmp_path / "ai.db") as connection:
        expiry = connection.execute("SELECT expires_at FROM ai_aliases").fetchone()[0]
        assert start + 7 * 86400 <= expiry <= time.time() + 7 * 86400
        connection.execute("UPDATE ai_aliases SET expires_at=?", (time.time() - 1,))
    assert await service.expand("未收录译名") == []
    assert len(calls) == 2
    await service.close()


async def test_single_flight_and_cancellation_preserve_shared_request(ai_index, tmp_path):
    entered, release = asyncio.Event(), asyncio.Event()
    calls = 0

    async def handler(request):
        nonlocal calls
        calls += 1
        entered.set()
        await release.wait()
        return completion(["Unlisted Original"])

    service = AIAliases(options(tmp_path), ai_index, transport=httpx.MockTransport(handler))
    first = asyncio.create_task(service.expand("冷门译名"))
    await entered.wait()
    others = [asyncio.create_task(service.expand("冷门译名")) for _ in range(8)]
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    release.set()
    assert await asyncio.gather(*others) == [["Unlisted Original"]] * 8
    assert calls == 1
    await service.close()


@pytest.mark.parametrize("failure", ["timeout", "network", "deadline", "429", "500", "401",
                                    "invalid-json", "invalid-content", "wrong-shape", "too-many",
                                    "too-long", "oversized"])
async def test_failures_are_silent_uncached_and_do_not_leak_keys(ai_index, tmp_path, caplog, failure):
    settings = options(tmp_path, ai_alias_timeout_seconds=0.02)

    async def handler(request):
        if failure == "timeout":
            raise httpx.ReadTimeout("test-only-synthetic-key", request=request)
        if failure == "network":
            raise httpx.ConnectError("test-only-synthetic-key", request=request)
        if failure == "deadline":
            await asyncio.Event().wait()
        if failure.isdigit():
            return httpx.Response(int(failure), text="test-only-synthetic-key")
        if failure == "invalid-json":
            return httpx.Response(200, text="test-only-synthetic-key")
        if failure == "invalid-content":
            return httpx.Response(200, json={"choices": [{"message": {"content": "broken"}}]})
        if failure == "wrong-shape":
            return completion({"bad": "shape"})
        if failure == "too-many":
            return completion(["Unlisted Original"] * 6)
        if failure == "too-long":
            return completion(["x" * 257])
        return httpx.Response(200, content=b"x" * 65537)

    caplog.set_level(logging.DEBUG)
    service = AIAliases(settings, ai_index, transport=httpx.MockTransport(handler))
    assert await service.expand("冷门译名") == []
    assert await asyncio.to_thread(service.cache.get, "冷门译名") is None
    assert "test-only-synthetic-key" not in caplog.text
    assert "test-only-synthetic-key" not in repr(settings)
    await service.close()


@pytest.mark.parametrize("query", ["unlisted", "shyj", "", " ", '""'])
async def test_non_chinese_queries_do_no_sql_or_http(ai_index, tmp_path, monkeypatch, query):
    def unexpected(*args, **kwargs):
        pytest.fail("AI admission must not touch storage or network")

    monkeypatch.setattr(ai_index, "local_hit_count", unexpected)
    service = AIAliases(options(tmp_path), ai_index, transport=httpx.MockTransport(unexpected))
    assert await service.expand(query) == []
    assert not (tmp_path / "ai.db").exists()
    await service.close()


async def test_sufficient_song_artist_hits_skip_ai_even_when_canonical_query_is_omitted(ai_index, tmp_path):
    seed_index(ai_index, [("中文曲目", "中文歌手", "Album"),
                          ("中文现场", "Artist", "Album")], aliases={})

    def unexpected(request):
        pytest.fail("Sufficient local hits must bypass AI")

    service = AIAliases(options(tmp_path), ai_index, transport=httpx.MockTransport(unexpected))
    assert ai_index.local_hit_count("中文", limit=3) == 3
    assert await service.expand("中文") == []
    assert not (tmp_path / "ai.db").exists()
    await service.close()


async def test_positive_cache_is_revalidated_against_current_library(ai_index, tmp_path):
    service = AIAliases(options(tmp_path), ai_index, transport=httpx.MockTransport(
        lambda request: completion(["Unlisted Original"])))
    assert await service.expand("冷门译名") == ["Unlisted Original"]
    # A mapping from another source must not be reused, even in the same cache.
    other = SearchIndexer("http://other-upstream", db_path=tmp_path / "other.db")
    seed_index(other, [("Different", "Artist", "Album")], aliases={})
    other_service = AIAliases(options(tmp_path), other, transport=httpx.MockTransport(
        lambda request: completion([])))
    assert await other_service.expand("冷门译名") == []
    assert await asyncio.to_thread(service.cache.get, "冷门译名") == ["Unlisted Original"]
    # Verify again before returning a previously cached suggestion.
    service.indexer = other
    assert await service.expand("冷门译名") == []
    await service.close()
    await other_service.close()
    other.close()


@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize("provider_failure", [False, True])
async def test_ai_proxy_retains_local_results_auth_and_post_form(
    ai_index, tmp_path, native, provider_failure, monkeypatch,
):
    if native:
        monkeypatch.setenv("NATIVE_SEARCH_MODE", "legacy")
    seed_index(ai_index, [("Unlisted Original", "Foreign Artist", "Soundtrack"),
                          ("Unlisted Original (Live)", "Foreign Artist", "Concert"),
                          ("冷门译名本地版", "Local Artist", "Album")], aliases={})
    settings = options(tmp_path)
    seen = []

    def provider(request):
        if provider_failure:
            raise httpx.ReadTimeout("test-only-synthetic-key", request=request)
        return completion(["Unlisted Original", "Missing Original"])

    async def upstream(request):
        assert request.headers["authorization"] == "Bearer caller-token"
        if native:
            term = request.url.params["title"]
        else:
            from urllib.parse import parse_qs

            form = parse_qs((await request.aread()).decode())
            assert form["u"] == ["caller"]
            term = form["query"][0]
        seen.append(term)
        titles = ["冷门译名本地版", "Unlisted Original", "Unlisted Original (Live)"]
        songs = [{"id": str(i), "title": title} for i, title in enumerate(titles) if term in title]
        return reply(songs if native else subsonic(songs))

    app = create_app(settings, indexer=ai_index, transport=httpx.MockTransport(upstream),
                     ai_transport=httpx.MockTransport(provider))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://proxy",
        headers={"authorization": "Bearer caller-token"},
    ) as client:
        if native:
            response = await client.get("/api/song", params={"title": "冷门译名"})
        else:
            response = await client.post("/rest/search3.view", data={
                "query": "冷门译名", "u": "caller", "f": "json",
            })
    assert response.status_code == 200
    songs = response.json() if native else response.json()["subsonic-response"]["searchResult3"]["song"]
    expected = {"冷门译名本地版"}
    if not provider_failure:
        expected.update(("Unlisted Original", "Unlisted Original (Live)"))
    assert {song["title"] for song in songs} == expected
    assert "Missing Original" not in seen
    assert "test-only-synthetic-key" not in response.text


async def test_disabled_feature_allocates_no_ai_service_or_cache(ai_index, tmp_path, monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("Disabled AI must allocate no service or do extra local hit queries")

    monkeypatch.setattr("app.proxy.AIAliases", unexpected)
    monkeypatch.setattr(ai_index, "local_hit_count", unexpected)
    app = create_app(Settings(ai_alias_cache_path=str(tmp_path / "ai.db")), indexer=ai_index,
                     transport=httpx.MockTransport(lambda request: reply(subsonic([]))))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://proxy",
    ) as client:
        assert app.state.ai_aliases is None
        assert (await client.get("/rest/search3?query=冷门译名&f=json")).status_code == 200
    assert not (tmp_path / "ai.db").exists()


@pytest.mark.parametrize(("name", "value"), [
    ("AI_ALIAS_TIMEOUT_SECONDS", "0"), ("AI_ALIAS_TIMEOUT_SECONDS", "nan"),
    ("AI_ALIAS_TIMEOUT_SECONDS", "inf"), ("AI_ALIAS_MIN_LOCAL_HITS", "-1"),
    ("AI_ALIAS_BASE_URL", "ftp://provider"), ("AI_ALIAS_BASE_URL", "https://user:secret@provider/v1"),
    ("AI_ALIAS_BASE_URL", "https://provider/v1?api_key=secret"),
    ("AI_ALIAS_CACHE_PATH", ":memory:"),
])
def test_invalid_ai_configuration_fails_without_echoing_values(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError):
        Settings.from_env()


def test_cache_cannot_use_metadata_database(tmp_path):
    with pytest.raises(ValueError, match="must differ"):
        Settings(index_db_path=str(tmp_path / "same.db"),
                 ai_alias_cache_path=str(tmp_path / "same.db"))
