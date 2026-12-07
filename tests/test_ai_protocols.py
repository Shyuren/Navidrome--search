"""Synthetic providers exercise protocol selection, secrecy and bounded fallback."""

import asyncio
import io
import json
import logging

import httpx
import pytest

from app.ai_aliases import AIAliases
from app.config import Settings
from app.indexer import SearchIndexer
from app.proxy import create_app
from tests.index_helpers import seed_index
from tests.test_ai_aliases import completion, options
from tests.test_proxy import reply, subsonic


@pytest.fixture
def theme_index(tmp_path):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    seed_index(index, [("Theme One", "Original artist", "Soundtrack"),
                       ("Theme Two (Live)", "Original artist", "Concert"),
                       ("Theme Three", "Other artist", "Soundtrack")], aliases={})
    yield index
    index.close()


def responses(candidates):
    return {"status": "completed", "output": [
        {"type": "reasoning", "summary": []},
        {"type": "message", "role": "assistant", "status": "completed", "content": [
            {"type": "output_text", "text": json.dumps({"candidates": candidates})},
        ]},
    ]}


@pytest.mark.parametrize("wire_api", ["chat_completions", "responses"])
async def test_protocol_and_private_headers_preserve_verified_multisong_cache(
        theme_index, tmp_path, wire_api):
    calls = []
    settings = options(tmp_path, ai_alias_wire_api=wire_api,
                       ai_alias_base_url="https://provider.invalid/v1/",
                       ai_alias_extra_headers_json='{"X-Provider-Actor":"synthetic-private-actor"}')

    def provider(request):
        calls.append(request)
        endpoint = "responses" if wire_api == "responses" else "chat/completions"
        assert request.url == "https://provider.invalid/v1/" + endpoint
        assert request.headers["authorization"] == "Bearer test-only-synthetic-key"
        assert request.headers["x-provider-actor"] == "synthetic-private-actor"
        data = json.loads(request.content)
        assert data["stream"] is False
        messages = data["input" if wire_api == "responses" else "messages"]
        assert messages[1] == {"role": "user", "content": "长尾动画作品"}
        for word in ("anime", "film", "television", "game", "variety show", "memes",
                     "misheard", "original", "artist", "1-3"):
            assert word in messages[0]["content"]
        values = ["Theme One", "Theme Two", "Invented Nonexistent Song"]
        if wire_api == "responses":
            assert data["store"] is False and "messages" not in data
            return httpx.Response(200, json=responses(values))
        assert "input" not in data
        return completion(values)

    service = AIAliases(settings, theme_index, transport=httpx.MockTransport(provider))
    try:
        assert await service.expand("长尾动画作品") == ["Theme One", "Theme Two"]
        assert await service.expand("长尾动画作品") == ["Theme One", "Theme Two"]
        assert len(calls) == 1
        assert service.cache.get("长尾动画作品") == ["Theme One", "Theme Two"]
    finally:
        await service.close()


async def test_responses_text_parts_are_joined_without_reasoning_text(theme_index, tmp_path):
    data = responses([])
    data["output"][0]["summary"] = [{"text": "not candidate JSON"}]
    data["output"][1]["content"] = [{"type": "output_text", "text": text}
                                    for text in ('{"candidates":', '["Theme One",',
                                                 '"Theme Two","Theme Three"]}')]
    service = AIAliases(options(tmp_path, ai_alias_wire_api="responses"), theme_index,
                        transport=httpx.MockTransport(lambda _: httpx.Response(200, json=data)))
    try:
        assert await service.expand("冷门电视剧") == ["Theme One", "Theme Two", "Theme Three"]
    finally:
        await service.close()


@pytest.mark.parametrize("failure", ["incomplete", "failed", "missing-status", "refusal",
                                      "empty-output", "tool-output", "invalid-json", "oversized",
                                      "not-object", "message-incomplete", "429", "timeout"])
async def test_responses_failures_never_poison_negative_cache(theme_index, tmp_path, failure):
    data = responses(["Theme One"])
    if failure in {"incomplete", "failed"}:
        data["status"] = failure
    elif failure == "missing-status":
        del data["status"]
    elif failure == "refusal":
        data["output"][1]["content"] = [{"type": "refusal", "refusal": "synthetic-refusal"}]
    elif failure == "empty-output":
        data["output"] = []
    elif failure == "tool-output":
        data["output"] = [{"type": "function_call"}]
    elif failure == "invalid-json":
        data["output"][1]["content"][0]["text"] = "not json"
    elif failure == "message-incomplete":
        data["output"][1]["status"] = "incomplete"
    elif failure == "not-object":
        data = []

    def provider(request):
        if failure == "timeout":
            raise httpx.ReadTimeout("synthetic-private-actor", request=request)
        if failure == "oversized":
            return httpx.Response(200, content=b" " * 65537)
        return httpx.Response(429 if failure == "429" else 200, json=data)

    service = AIAliases(options(tmp_path, ai_alias_wire_api="responses"), theme_index,
                        transport=httpx.MockTransport(provider))
    try:
        assert await service.expand("冷门电视剧") == []
        assert service.cache.get("冷门电视剧") is None
    finally:
        await service.close()


async def test_responses_confirmed_empty_candidates_do_negative_cache(theme_index, tmp_path):
    service = AIAliases(options(tmp_path, ai_alias_wire_api="responses"), theme_index,
                        transport=httpx.MockTransport(
                            lambda _: httpx.Response(200, json=responses([]))))
    try:
        assert await service.expand("冷门电视剧") == []
        assert service.cache.get("冷门电视剧") == []
    finally:
        await service.close()


@pytest.mark.parametrize("raw", [
    "[]", "null", "false", '{"X-Actor":', '{"X-Actor":1}', '{"X-Actor":null}',
    '{"Authorization":"synthetic-secret"}', '{"HOST":"elsewhere.invalid"}',
    '{"Content-Length":"999"}', '{"Transfer-Encoding":"chunked"}',
    '{"Cookie":"synthetic-secret"}', '{"X-Actor":"has\\r\\nnewline"}',
    '{"Bad Name":"value"}', '{"X-Actor":" leading"}', '{"X-Actor":"trailing "}',
    '{"X-Actor":"非ASCII"}', '{"X-Actor":"one","x-actor":"two"}',
    json.dumps({"X-Actor": "x" * 2049}), json.dumps({"X-" + "a" * 129: "value"}),
    json.dumps({f"X-Test-{i}": "value" for i in range(17)}), "x" * 8193,
])
def test_invalid_extra_headers_fail_without_echoing_credentials(monkeypatch, raw):
    monkeypatch.setenv("AI_ALIAS_EXTRA_HEADERS_JSON", raw)
    with pytest.raises(ValueError) as error:
        Settings.from_env()
    assert str(error.value) == "AI_ALIAS_EXTRA_HEADERS_JSON must contain safe HTTP header strings"
    assert error.value.__suppress_context__


@pytest.mark.parametrize("protocol", ["responses", "chat_completions"])
def test_protocol_environment_and_private_header_repr(monkeypatch, protocol):
    monkeypatch.setenv("AI_ALIAS_WIRE_API", protocol)
    monkeypatch.setenv("AI_ALIAS_EXTRA_HEADERS_JSON", '{"X-Actor":"synthetic-private-actor"}')
    settings = Settings.from_env()
    assert settings.ai_alias_wire_api == protocol
    assert settings.ai_alias_extra_headers["x-actor"] == "synthetic-private-actor"
    assert "synthetic-private-actor" not in repr(settings)
    with pytest.raises(TypeError):
        settings.ai_alias_extra_headers["authorization"] = "forbidden"


@pytest.mark.parametrize("value", ["invalid", "/responses", "Responses"])
def test_invalid_protocol_rejected_without_echo(monkeypatch, value):
    monkeypatch.setenv("AI_ALIAS_WIRE_API", value)
    with pytest.raises(ValueError, match="AI_ALIAS_WIRE_API must be"):
        Settings.from_env()


def test_custom_header_values_are_redacted_from_actual_handler_and_exception_chain(
        theme_index, tmp_path):
    secret = 'synthetic-actor-"quoted"-value'
    headers = json.dumps({"X-Provider-Actor": secret})
    settings = options(tmp_path, ai_alias_extra_headers_json=headers)
    stream = io.StringIO()
    logger = logging.getLogger("test.provider.output")
    handler = logging.StreamHandler(stream)
    logger.addHandler(handler)
    try:
        create_app(settings, indexer=theme_index)
        logger.warning("provider headers: %r", {"X-Provider-Actor": secret})
        logger.warning("provider JSON: %s", json.dumps({"arbitrary": secret}))
        try:
            try:
                raise ValueError(secret)
            except ValueError as error:
                raise RuntimeError(headers) from error
        except RuntimeError:
            logger.exception("Synthetic provider failure")
    finally:
        logger.removeHandler(handler)
        handler.close()
    output = stream.getvalue()
    assert secret not in output
    assert json.dumps(secret)[1:-1] not in output
    assert "[REDACTED]" in output
    assert "[redacted]" not in output


async def test_slow_responses_can_fill_cache_after_search_budget_fallback(theme_index, tmp_path):
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = []

    async def provider(request):
        calls.append(request)
        entered.set()
        await release.wait()
        return httpx.Response(200, json=responses(["Theme One"]))

    def upstream(request):
        assert "x-provider-actor" not in request.headers
        return reply(subsonic([]))

    settings = options(tmp_path, ai_alias_wire_api="responses", ai_alias_timeout_seconds=2,
                       search_enhancement_timeout_seconds=.15, ai_alias_max_concurrent=1,
                       ai_alias_extra_headers_json='{"X-Provider-Actor":"synthetic-actor"}')
    app = create_app(settings, indexer=theme_index, transport=httpx.MockTransport(upstream),
                     ai_transport=httpx.MockTransport(provider))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://proxy",
    ) as client:
        request = asyncio.create_task(client.post('/rest/search3', data={
            "query": "长尾动画作品", "f": "json",
        }))
        await asyncio.wait_for(entered.wait(), 1)
        response = await asyncio.wait_for(request, 1)
        assert response.status_code == 200
        service = app.state.ai_aliases
        assert len(service._flights) == 1
        assert await service.expand("另一部冷门动画") == []
        release.set()
        assert await service.expand("长尾动画作品") == ["Theme One"]
        assert service.cache.get("长尾动画作品") == ["Theme One"]
        assert await service.expand("长尾动画作品") == ["Theme One"]
        assert len(calls) == 1
