"""Locked acceptance tests for M1 ticket T-03.

T-03 hardens the proxy trust boundary and completes the native search path:

1. P1 #1 -- the Compose proxy port defaults to loopback, callers can configure
   which externally supplied identity headers are stripped, and ``/readyz``
   stops exposing library details unless details are explicitly enabled.
2. P1 #3 -- Navidrome 0.64.2 ``_filters`` envelopes are understood, a direct
   query parameter overrides the same field inside ``_filters``, and repeated
   query parameters survive transparent forwarding and search rewriting.
3. P1 #4 -- the optional enhancement budget never aborts the original search
   request and never leaks the enhancement slot.
4. P1 #5 -- an oversized search response switches from incremental buffering to
   streaming after reaching ``MAX_SEARCH_RESPONSE_BYTES``.
5. ``app.native_hydrate`` -- a single batch request re-fetches native entities
   by candidate id, keeping local relevance order and only caller-visible rows.

The new settings, module and symbols do not exist yet, so every import of them
happens inside a test. Collection stays green while each test fails with a
clear ``ImportError`` / ``AttributeError`` until the matching part of T-03 lands.
Only this test file is added; no ``app/`` code, seed data or existing test is
modified.

``app.native_hydrate`` public contract::

    hydrate_native_by_ids(
        client: httpx.AsyncClient,
        *,
        base_url: str,
        entity: str,                      # "songs" | "albums" | "artists"
        candidate_ids: Sequence[str],     # already ordered by local relevance
        params: Sequence[tuple[str, str]] = (),
        headers: Sequence[tuple[str, str]] = (),
        max_batch_ids: int = 64,
    ) -> NativeHydrateResult

    NativeHydrateResult(
        status_code: int,
        entities: list[dict],
        total_count: int | None,          # None when the batch is unauthorized
        headers: httpx.Headers,           # upstream headers, refresh header kept
    )
"""

import asyncio
import dataclasses
import json
import re
from pathlib import Path

import httpx
import pytest

from app.config import Settings
from tests.test_proxy import client_for, reply, subsonic

ROOT = Path(__file__).resolve().parents[1]

DEFAULT_STRIPPED_AUTH_HEADERS = {
    "remote-user",
    "x-forwarded-user",
    "x-auth-request-user",
}

NATIVE_ENDPOINTS = [
    ("songs", "/api/song", "title"),
    ("albums", "/api/album", "name"),
    ("artists", "/api/artist", "name"),
]


class ExpandingIndex:
    """A deterministic resolver that always offers the original term and more."""

    def resolve_query(self, term, *, kind=None):
        return list(dict.fromkeys([term, "晴天", "qt"]))


class ReadinessIndex:
    def __init__(self, ready):
        self.ready = ready

    def status(self):
        return {
            "ready": self.ready,
            "counts": {"songs": 42, "artists": 7, "albums": 9},
            "last_sync": "2026-01-01T00:00:00Z",
            "sync_status": "idle",
        }


class UnavailableReadinessIndex:
    def status(self):
        raise RuntimeError("index unavailable")


# ---------------------------------------------------------------------------
# Deployment and settings hardening (P1 #1)
# ---------------------------------------------------------------------------


def _proxy_service_lines():
    lines = (ROOT / "docker-compose.yml").read_text().splitlines()
    start = next(index for index, line in enumerate(lines)
                 if line.strip() == "proxy:" and line.startswith("  "))
    block = []
    for line in lines[start + 1:]:
        if line.startswith("  ") and not line.startswith("    ") and line.strip():
            break
        block.append(line)
    return block


def _proxy_port_specs():
    specs = []
    in_ports = False
    for line in _proxy_service_lines():
        stripped = line.strip()
        if stripped == "ports:":
            in_ports = True
            continue
        if not in_ports or not stripped:
            continue
        if stripped.startswith("- "):
            specs.append(stripped[2:].strip().strip("\"'"))
        elif not line.startswith("      "):
            break
    return specs


def _resolved_bind_host(spec):
    # Resolve Compose's ``${VAR:-default}`` form before splitting the mapping.
    resolved = re.sub(r"\$\{[A-Za-z_][A-Za-z0-9_]*:-([^}]*)\}", r"\1", spec)
    parts = resolved.rsplit(":", 2)
    assert len(parts) == 3, spec
    return parts[0].strip("[]")


def test_compose_proxy_port_defaults_to_loopback_only():
    specs = _proxy_port_specs()
    assert specs
    assert any(spec.endswith(":4534:4534") for spec in specs)
    for spec in specs:
        assert "0.0.0.0" not in spec
        assert spec != "4534:4534"
        assert _resolved_bind_host(spec) in {"127.0.0.1", "localhost", "::1"}


def test_settings_define_auth_strip_and_readyz_detail_defaults():
    settings = Settings()
    assert isinstance(settings.strip_auth_headers, tuple)
    stripped = {header.lower() for header in settings.strip_auth_headers}
    assert DEFAULT_STRIPPED_AUTH_HEADERS <= stripped
    assert all(header == header.lower() for header in settings.strip_auth_headers)
    assert settings.readyz_expose_details is False


def test_settings_read_auth_strip_and_readyz_detail_from_environment(monkeypatch):
    monkeypatch.setenv(
        "STRIP_AUTH_HEADERS",
        "remote-user, X-Forwarded-User ,x-auth-request-user,x-private-user",
    )
    monkeypatch.setenv("READYZ_EXPOSE_DETAILS", "true")
    settings = Settings.from_env()
    assert settings.strip_auth_headers == (
        "remote-user",
        "x-forwarded-user",
        "x-auth-request-user",
        "x-private-user",
    )
    assert settings.readyz_expose_details is True

    monkeypatch.setenv("READYZ_EXPOSE_DETAILS", "false")
    assert Settings.from_env().readyz_expose_details is False


@pytest.mark.parametrize(("path", "params", "native"), [
    ("/rest/ping", {}, False),
    ("/api/song", {"title": "qt"}, True),
])
async def test_forwarded_requests_strip_forged_identity_headers(path, params, native):
    calls = []

    def handler(request):
        calls.append(request)
        for name in DEFAULT_STRIPPED_AUTH_HEADERS:
            assert name not in request.headers
        assert request.headers["x-nd-authorization"] == "Bearer caller"
        return reply([{"id": "a", "title": "qt"}] if native else b"pong")

    forged = {
        "Remote-User": "attacker",
        "x-forwarded-user": "attacker",
        "X-AUTH-REQUEST-USER": "attacker",
        "X-ND-Authorization": "Bearer caller",
    }
    from tests.test_t06_native_ids import ids_client

    context = ids_client(handler) if native else client_for(handler, indexer=ExpandingIndex())
    async with context as active:
        client = active[0] if native else active
        response = await client.get(path, params=params, headers=forged)
    assert response.status_code == 200
    assert calls
    if native:
        assert len(calls) == 1
        assert calls[0].url.params.get_list("id") == ["a", "b", "c"]


@pytest.mark.parametrize(("ready", "status_code", "body"), [
    (True, 200, {"status": "ready"}),
    (False, 503, {"status": "not_ready"}),
])
async def test_readyz_default_returns_only_minimal_status(ready, status_code, body):
    async with client_for(
        lambda request: pytest.fail("Readiness must not request upstream"),
        indexer=ReadinessIndex(ready),
    ) as client:
        response = await client.get("/readyz")
    assert response.status_code == status_code
    assert response.json() == body


async def test_readyz_default_hides_details_when_status_lookup_fails():
    async with client_for(
        lambda request: pytest.fail("Readiness must not request upstream"),
        indexer=UnavailableReadinessIndex(),
    ) as client:
        response = await client.get("/readyz")
    assert response.status_code == 503
    assert response.json() == {"status": "not_ready"}


async def test_readyz_exposes_details_only_when_explicitly_enabled():
    indexer = ReadinessIndex(True)
    async with client_for(
        lambda request: pytest.fail("Readiness must not request upstream"),
        indexer=indexer,
        readyz_expose_details=True,
    ) as client:
        response = await client.get("/readyz")
    assert response.status_code == 200
    assert response.json() == indexer.status()


# ---------------------------------------------------------------------------
# Native ``_filters`` and repeated parameters (P1 #3)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("entity", "path", "field"), NATIVE_ENDPOINTS)
def test_detect_search_reads_navidrome_064_filters_envelope(entity, path, field):
    from app.proxy import detect_search

    payload = json.dumps({field: "晴天", "year": 2003}, ensure_ascii=False)
    spec = detect_search(path, "GET", [("_filters", payload)], None)
    assert spec is not None
    assert spec.kind == "native"
    assert spec.term == "晴天"
    assert spec.key == field
    assert spec.entity == entity
    assert spec.filter_param == "_filters"
    assert spec.filter_data == {field: "晴天", "year": 2003}



async def test_direct_native_parameter_overrides_the_filters_field():
    from tests.test_t06_native_ids import ids_client, response

    calls = []

    def handler(request):
        calls.append(request)
        params = request.url.params
        assert "title" not in params
        assert json.loads(params["_filters"]) == {"year": 2003}
        assert params.get_list("id") == ["a", "b", "c"]
        return response([{"id": "a", "title": "晴天"}])

    filters = json.dumps({"title": "旧词", "year": 2003}, ensure_ascii=False)
    async with ids_client(handler) as (client, catalog, _):
        result = await client.get("/api/song", params=[("_filters", filters), ("title", "晴天")])
    assert result.status_code == 200
    assert catalog.calls[0].query == "晴天"
    assert len(calls) == 1



async def test_repeated_query_parameters_survive_native_search_rewriting():
    from tests.test_t06_native_ids import Catalog, ids_client, response

    calls = []

    def handler(request):
        calls.append(request)
        params = request.url.params
        assert params.get_list("genre_id") == ["one", "two"]
        assert params.get_list("id") == ["a"]
        assert json.loads(params["_filters"]) == {}
        assert "title" not in params
        return response([{"id": "a", "title": "晴天"}])

    filters = json.dumps({"title": "qt"}, ensure_ascii=False)
    query = [("_filters", filters), ("genre_id", "one"), ("genre_id", "two"),
             ("id", "a"), ("id", "b")]
    async with ids_client(handler, catalog=Catalog(("a", "c"))) as (client, _, _):
        result = await client.get("/api/song", params=query)
    assert result.status_code == 200
    assert result.headers["x-total-count"] == "1"
    assert len(calls) == 1


# ---------------------------------------------------------------------------
# Separate original-request and optional-enhancement budgets (P1 #4)
# ---------------------------------------------------------------------------


async def test_exhausted_enhancement_budget_still_completes_original_search():
    calls = []
    original_body = json.dumps(subsonic([{"id": "original"}])).encode()

    async def handler(request):
        calls.append(dict(request.url.params))
        if len(calls) == 1:
            # Slower than the optional enhancement budget, but a valid search.
            await asyncio.sleep(0.6)
            return reply(original_body, headers=[("content-type", "application/json")])
        term = request.url.params["query"]
        return reply(json.dumps(subsonic([{"id": term}])).encode(),
                     headers=[("content-type", "application/json")])

    async with client_for(handler, indexer=ExpandingIndex(),
                          search_enhancement_timeout_seconds=0.3, max_concurrent_searches=1) as client:
        first = await asyncio.wait_for(client.get("/rest/search3?query=qt&f=json"), 2)
        assert first.status_code == 200
        assert first.content == original_body
        # The expired enhancement must never replay the original upstream request.
        assert len(calls) == 1

        second = await asyncio.wait_for(client.get("/rest/search3?query=qt&f=json"), 2)
    assert second.status_code == 200
    songs = second.json()["subsonic-response"]["searchResult3"]["song"]
    # A leaked enhancement slot would leave only the original row here.
    assert {song["id"] for song in songs} == {"qt", "晴天"}


# ---------------------------------------------------------------------------
# Incremental buffer ceiling for oversized search responses (P1 #5)
# ---------------------------------------------------------------------------


async def test_oversized_search_response_streams_after_buffer_ceiling(monkeypatch):
    from app import proxy

    monkeypatch.setattr(proxy, "MAX_SEARCH_RESPONSE_BYTES", 8)
    first_sent = asyncio.Event()
    gate = asyncio.Event()
    closed = asyncio.Event()

    class GatedStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"12345"
            yield b"67890"
            # The ceiling is already exceeded; this chunk must not be buffered.
            await asyncio.wait_for(gate.wait(), 2)
            yield b"last"

        async def aclose(self):
            closed.set()

    class QuietIndex:
        def resolve_query(self, term, *, kind=None):
            return [term]

    app = proxy.create_app(
        Settings(),
        indexer=QuietIndex(),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, stream=GatedStream(),
                                           headers={"content-length": "14"})
        ),
    )
    messages = []
    never = asyncio.Event()

    async def receive():
        await never.wait()

    async def send(message):
        messages.append(message)
        if message["type"] == "http.response.body" and message.get("body"):
            first_sent.set()

    scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"},
             "http_version": "1.1", "scheme": "http", "method": "GET",
             "path": "/rest/search3", "raw_path": b"/rest/search3",
             "query_string": b"query=qt", "headers": [], "server": ("proxy", 80),
             "client": ("127.0.0.1", 1234)}
    async with app.router.lifespan_context(app):
        task = asyncio.create_task(app(scope, receive, send))
        try:
            await asyncio.wait_for(first_sent.wait(), 2)
            assert not closed.is_set()
            gate.set()
            await asyncio.wait_for(task, 2)
        finally:
            gate.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    body = b"".join(message.get("body", b"") for message in messages)
    assert body == b"1234567890last"
    assert closed.is_set()


# ---------------------------------------------------------------------------
# Native multi-id batch hydration (app/native_hydrate.py)
# ---------------------------------------------------------------------------


def _read_header(headers, name):
    if hasattr(headers, "get"):
        value = headers.get(name)
        if value is not None:
            return value
    for key, value in headers:
        key = key.decode() if isinstance(key, bytes) else key
        if key.lower() == name.lower():
            return value.decode() if isinstance(value, bytes) else value
    return None


def _hydrate_client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler), trust_env=False)


def test_native_hydrate_exports_result_and_batch_assembler():
    from app.native_hydrate import NativeHydrateResult, hydrate_native_by_ids

    assert dataclasses.is_dataclass(NativeHydrateResult)
    names = {field.name for field in dataclasses.fields(NativeHydrateResult)}
    assert {"status_code", "entities", "total_count", "headers"} <= names
    assert asyncio.iscoroutinefunction(hydrate_native_by_ids)


@pytest.mark.parametrize(("entity", "path", "_field"), NATIVE_ENDPOINTS)
async def test_hydrate_uses_one_batch_and_returns_visible_ids_in_order(
    entity, path, _field
):
    from app.native_hydrate import hydrate_native_by_ids

    seen = []

    def handler(request):
        assert request.method == "GET"
        assert request.url.path == path
        ids = request.url.params.get_list("id")
        seen.append(ids)
        assert request.headers["x-nd-authorization"] == "Bearer caller"
        for name in DEFAULT_STRIPPED_AUTH_HEADERS:
            assert name not in request.headers
        # Upstream may reorder and may hide id3 from this caller.
        return httpx.Response(
            200,
            headers={"x-nd-authorization": "Bearer refreshed", "x-total-count": "2"},
            json=[
                {"id": "id1", "playCount": 1, "starred": True, "rating": 4},
                {"id": "id2", "playCount": 7, "starred": False, "rating": 5},
            ],
        )

    headers = [
        ("X-ND-Authorization", "Bearer caller"),
        ("Remote-User", "attacker"),
        ("X-Forwarded-User", "attacker"),
        ("X-Auth-Request-User", "attacker"),
    ]
    async with _hydrate_client(handler) as client:
        result = await hydrate_native_by_ids(
            client,
            base_url="http://upstream",
            entity=entity,
            candidate_ids=["id2", "id1", "id3"],
            headers=headers,
        )

    assert seen == [["id2", "id1", "id3"]]
    assert result.status_code == 200
    assert [item["id"] for item in result.entities] == ["id2", "id1"]
    assert result.total_count == 2
    assert result.entities[0] == {
        "id": "id2", "playCount": 7, "starred": False, "rating": 5,
    }
    assert result.entities[1] == {
        "id": "id1", "playCount": 1, "starred": True, "rating": 4,
    }
    assert _read_header(result.headers, "x-nd-authorization") == "Bearer refreshed"


async def test_hydrate_intersects_existing_id_filter_with_candidate_ids():
    from app.native_hydrate import hydrate_native_by_ids

    seen = []

    def handler(request):
        seen.append(request.url.params.get_list("id"))
        return httpx.Response(200, json=[{"id": "id1", "title": "visible"}])

    async with _hydrate_client(handler) as client:
        result = await hydrate_native_by_ids(
            client,
            base_url="http://upstream",
            entity="songs",
            candidate_ids=["id2", "id1", "id3"],
            params=[("id", "id1"), ("id", "id9")],
        )

    assert seen == [["id1"]]
    assert [item["id"] for item in result.entities] == ["id1"]
    assert result.total_count == 1


async def test_hydrate_truncates_batches_to_the_default_limit():
    from app.native_hydrate import hydrate_native_by_ids

    candidates = [f"id{index}" for index in range(70)]
    seen = []

    def handler(request):
        ids = request.url.params.get_list("id")
        seen.append(ids)
        return httpx.Response(200, json=[{"id": value} for value in ids])

    async with _hydrate_client(handler) as client:
        result = await hydrate_native_by_ids(
            client,
            base_url="http://upstream",
            entity="songs",
            candidate_ids=candidates,
        )

    assert seen == [candidates[:64]]
    assert [item["id"] for item in result.entities] == candidates[:64]
    assert result.total_count == 64


async def test_hydrate_accepts_a_smaller_explicit_batch_limit():
    from app.native_hydrate import hydrate_native_by_ids

    seen = []

    def handler(request):
        ids = request.url.params.get_list("id")
        seen.append(ids)
        return httpx.Response(200, json=[{"id": value} for value in ids])

    async with _hydrate_client(handler) as client:
        result = await hydrate_native_by_ids(
            client,
            base_url="http://upstream",
            entity="albums",
            candidate_ids=["a", "b", "c", "d"],
            max_batch_ids=2,
        )

    assert seen == [["a", "b"]]
    assert [item["id"] for item in result.entities] == ["a", "b"]
    assert result.total_count == 2


@pytest.mark.parametrize("status", [401, 403])
async def test_hydrate_forwards_unauthorized_status_without_entities(status):
    from app.native_hydrate import hydrate_native_by_ids

    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(status, json={"error": "unauthorized"},
                              headers={"www-authenticate": "Bearer"})

    async with _hydrate_client(handler) as client:
        result = await hydrate_native_by_ids(
            client,
            base_url="http://upstream",
            entity="artists",
            candidate_ids=["id2", "id1"],
            headers=[("X-ND-Authorization", "Bearer caller")],
        )

    assert len(calls) == 1
    assert result.status_code == status
    assert result.entities == []
    assert result.total_count is None
