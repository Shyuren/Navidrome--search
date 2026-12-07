"""Provider options and fenced JSON preserve validation and cache boundaries."""

import io
import json
import logging

import httpx
import pytest

from app.ai_aliases import AIAliases, _response_candidates
from app.config import Settings
from app.indexer import SearchIndexer
from app.proxy import create_app
from tests.index_helpers import seed_index
from tests.test_ai_aliases import options


@pytest.fixture
def ai_index(tmp_path):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    seed_index(index, [("Unlisted Original", "Artist", "Album")], aliases={})
    yield index
    index.close()


def payload(text, protocol):
    if protocol == "chat_completions":
        return {"choices": [{"message": {"content": text}}]}
    return {"status": "completed", "output": [
        {"type": "message", "role": "assistant", "content": [
            {"type": "output_text", "text": text}]}]}


@pytest.mark.parametrize("protocol", ["chat_completions", "responses"])
@pytest.mark.parametrize("wrapper", ["{}", "```json\n{}\n```", "```\n{}\n```",
                                     " \n```JSON\r\n{}\r\n```\n "])
def test_plain_and_fenced_target_json(protocol, wrapper):
    text = wrapper.format('{"candidates":["Unlisted Original"]}')
    assert _response_candidates(payload(text, protocol), protocol) == ["Unlisted Original"]


@pytest.mark.parametrize("text", [
    'Analysis\n```json\n{"candidates":[]}\n```',
    '```json\n{"candidates":[]}\n```\nExplanation',
    '```json\n{"candidates":[]}\n``',
    '```python\n{"candidates":[]}\n```',
    '```json\nnot JSON\n```', '```json\n[]\n```',
    '{"candidates":[],"analysis":"explanation"}', '{"candidates":"wrong type"}',
    '```json\n{"candidates":[]}\n```\n```json\n{"candidates":[]}\n```',
])
async def test_invalid_output_never_writes_negative_cache(ai_index, tmp_path, text):
    service = AIAliases(options(tmp_path), ai_index, transport=httpx.MockTransport(
        lambda _: httpx.Response(200, json=payload(text, "chat_completions"))))
    try:
        assert await service.expand("冷门作品") == []
        assert service.cache.get("冷门作品") is None
    finally:
        await service.close()


@pytest.mark.parametrize("protocol", ["chat_completions", "responses"])
@pytest.mark.parametrize("extra", ["", ('{"response_format":{"type":"json_object"},'
                                       '"reasoning_effort":"minimal"}')])
async def test_options_merge_without_changing_protocol_or_prompt(ai_index, tmp_path, protocol, extra):
    def provider(request):
        body = json.loads(request.content)
        expected = json.loads(extra or "{}")
        assert body["model"] == "deepseek-chat" and body["stream"] is False
        assert body["input" if protocol == "responses" else "messages"][1]["content"] == "冷门作品"
        for key, value in expected.items():
            assert body[key] == value
        if not extra:
            assert "response_format" not in body and "reasoning_effort" not in body
        assert ("store" in body) == (protocol == "responses")
        return httpx.Response(200, json=payload(
            '```json\n{"candidates":["Unlisted Original"]}\n```', protocol))

    settings = options(tmp_path, ai_alias_wire_api=protocol, ai_alias_extra_body_json=extra)
    service = AIAliases(settings, ai_index, transport=httpx.MockTransport(provider))
    try:
        assert await service.expand("冷门作品") == ["Unlisted Original"]
        assert service.cache.get("冷门作品") == ["Unlisted Original"]
    finally:
        await service.close()


@pytest.mark.parametrize("raw", [
    "[]", "null", "false", "broken", '{"x":NaN}', '{"x":Infinity}', '{"x":1e999}',
    '{"x":1,"x":2}', '{"nested":{"x":1,"x":2}}', "x" * 8193,
    '{"x":' * 18 + '0' + '}' * 18, json.dumps({str(i): i for i in range(33)}),
    *[json.dumps({field: "synthetic-secret"}) for field in (
        "model", "messages", "input", "stream", "store", "instructions", "tools",
        "tool_choice", "functions", "function_call", "previous_response_id", "conversation",
        "background", "stream_options", " Model ", "STREAM")],
])
def test_invalid_body_rejected_without_disclosing_values(monkeypatch, raw):
    monkeypatch.setenv("AI_ALIAS_EXTRA_BODY_JSON", raw)
    with pytest.raises(ValueError) as error:
        Settings.from_env()
    assert str(error.value) == "AI_ALIAS_EXTRA_BODY_JSON must be a JSON object without reserved fields"
    assert error.value.__suppress_context__


@pytest.mark.parametrize("raw", ["", " ", "{}"])
def test_empty_body_is_optional(monkeypatch, raw):
    monkeypatch.setenv("AI_ALIAS_EXTRA_BODY_JSON", raw)
    assert dict(Settings.from_env().ai_alias_extra_body) == {}


def test_body_environment_repr_and_nested_log_redaction(ai_index, tmp_path, monkeypatch):
    secret = 'synthetic-body-"private"-value'
    raw = json.dumps({"metadata": {"private": [secret]}, "temperature": 0, "optional": None})
    monkeypatch.setenv("AI_ALIAS_EXTRA_BODY_JSON", raw)
    assert Settings.from_env().ai_alias_extra_body["metadata"]["private"] == [secret]
    settings = options(tmp_path, ai_alias_extra_body_json=raw)
    assert secret not in repr(settings) and "synthetic-body" not in repr(settings)
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    logger = logging.getLogger("test.extra.body.secrecy")
    logger.addHandler(handler)
    try:
        create_app(settings, indexer=ai_index)
        logger.warning("Provider options %s", raw)
        logger.warning("Provider nested value %r", secret)
    finally:
        logger.removeHandler(handler)
        handler.close()
    assert "synthetic-body" not in stream.getvalue()
    assert "[REDACTED]" in stream.getvalue()


def test_formatter_preserves_each_redacted_query_parameter(ai_index, tmp_path):
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    logger = logging.getLogger("test.query.redaction")
    logger.addHandler(handler)
    try:
        create_app(options(tmp_path), indexer=ai_index)
        logger.warning("POST /rest/search3?u=synthetic-user&t=synthetic-token&s=synthetic-salt&f=json")
    finally:
        logger.removeHandler(handler)
        handler.close()
    assert stream.getvalue().strip() == (
        "POST /rest/search3?u=[REDACTED]&t=[REDACTED]&s=[REDACTED]&f=json")
