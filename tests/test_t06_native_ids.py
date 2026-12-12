"""T-06 HTTP acceptance: mock 0.64.2 protocol, never live ACL evidence.

Only network and catalog candidate production are controlled. The application
handler, rewriting, authorization boundary, ranking and response assembly run
normally. New model fields are constructed at execution time to keep collection
independent of T-05/T-06 implementation availability.
"""

import asyncio
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path

import httpx
import pytest

from app.config import Settings
from app.proxy import create_app

FIXTURES = Path(__file__).parent / "fixtures" / "native_0642"
KINDS = ("song", "album", "artist")


def protocol(kind):
    data = json.loads((FIXTURES / f"{kind}.json").read_text())
    assert data["source"] == "mock"
    assert data["navidrome_version"] == "0.64.2"
    return data


class Catalog:
    """A candidate boundary double; never authorizes or assembles HTTP rows."""

    def __init__(self, ids=("a", "b", "c"), *, ready=True, stop="complete", truncated=False):
        self.ids = ids
        self.ready = ready
        self.stop = stop
        self.truncated = truncated
        self.calls = []

    def status(self):
        return {"ready": self.ready}

    def resolve_query(self, term, *, kind=None):
        pytest.fail("ids handler called legacy text expansion")

    def search_ids(self, request, *, budget=None):
        from app.catalog_models import CandidateHit, CandidateSet

        self.calls.append(request)
        return CandidateSet(
            hits=tuple(CandidateHit(request.kind, value, "晴天", 1) for value in self.ids),
            generation_id="verified-mock-v5" if self.ready else None,
            revision="mock-r1", stop_reason=self.stop, truncated=self.truncated,
        )


@asynccontextmanager
async def ids_client(handler, *, catalog=None, mode="ids", allowlist="song,album,artist",
                     timeout=0.18, slots=4):
    # Assert environment plumbing explicitly: silently using legacy is a failure.
    from unittest.mock import patch

    with patch.dict("os.environ", {"NATIVE_SEARCH_MODE": mode,
                                  "NATIVE_SEARCH_ENTITY_ALLOWLIST": allowlist}):
        settings = Settings.from_env()
    assert getattr(settings, "native_search_mode", None) == mode, "missing Native mode setting"
    settings = replace(
        settings, navidrome_url="http://upstream", search_enhancement_timeout_seconds=timeout,
        max_concurrent_searches=slots,
    )
    catalog = catalog if catalog is not None else Catalog()
    app = create_app(settings, indexer=catalog, transport=httpx.MockTransport(handler))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://proxy",
        headers={"x-nd-authorization": "Bearer caller-A", "cookie": "session=A"},
    ) as client:
        yield client, catalog, app


def rows(kind, ids=("a", "b", "c"), caller="A"):
    field = "title" if kind == "song" else "name"
    return [{"id": value, field: label, "starred": caller == "A", "playCount": i + 7,
             "rating": 5 if caller == "A" else 1, "extension": {"caller": caller}}
            for i, (value, label) in enumerate(zip(ids, ("Zed", "Alpha", "Beta"), strict=True))]


def response(items, status=200):
    return httpx.Response(status, json=items, headers=[
        ("X-Total-Count", "9999"), ("Content-Range", "0-999/9999"),
        ("X-ND-Authorization", "Bearer mock-refresh"),
        ("Set-Cookie", "session=mock-refreshed; HttpOnly"),
        ("Set-Cookie", "refresh=mock-refreshed; HttpOnly"),
        ("Access-Control-Allow-Origin", "http://web.invalid"),
        ("Access-Control-Expose-Headers", "X-Total-Count"), ("ETag", '"obsolete"'),
    ])


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("suffix", ["", "/"])
async def test_song_album_artist_one_batch_with_caller_state(kind, suffix):
    fixture = protocol(kind)
    calls = []
    expected = fixture["response"]["body"]

    def upstream(request):
        calls.append(request)
        assert request.url.path.rstrip("/") == f"/api/{kind}"
        assert request.url.params.get_list("id") == ["a", "b", "c"]
        assert request.url.params["_start"] == "0"
        assert request.url.params["_end"] == "3"
        assert fixture["text_field"] not in request.url.params
        assert request.headers["x-nd-authorization"] == "Bearer caller-A"
        assert request.headers["cookie"] == "session=A"
        return response(expected)

    async with ids_client(upstream) as (client, catalog, app):
        result = await client.get(f"/api/{kind}{suffix}", params={
            fixture["text_field"]: "qt", "_start": 1, "_end": 2,
        })
        assert not list(app.state.client.cookies.jar)
    assert len(calls) == 1
    assert len(catalog.calls) == 1
    assert catalog.calls[0].kind == kind
    assert catalog.calls[0].query == "qt"
    assert result.json() == [expected[1]]
    assert result.headers["x-total-count"] == "3"
    assert result.headers["x-nd-authorization"] == "Bearer mock-refresh"
    assert len(result.headers.get_list("set-cookie")) == 2


@pytest.mark.parametrize("container", [None, "q", "query", "_filters", "filter", "_filter"])
@pytest.mark.parametrize("term", ["qt", "A+B 100%晴天"])
async def test_filters_rewrite_and_intersect_client_ids(container, term):
    calls = []
    params = [("genre_id", "one"), ("genre_id", "two"), ("starred", "true"),
              ("id", "b"), ("id", "outside"), ("_start", "0"), ("_end", "1")]
    if container in {"_filters", "filter", "_filter"}:
        params.append((container, json.dumps({"title": term, "year": 2003})))
    else:
        params.append((container or "title", term))

    def upstream(request):
        calls.append(request)
        p = request.url.params
        assert p.get_list("id") == ["b"]
        assert p.get_list("genre_id") == ["one", "two"]
        assert p["starred"] == "true"
        assert not {"title", "q", "query"}.intersection(p)
        if container in {"_filters", "filter", "_filter"}:
            assert json.loads(p[container]) == {"year": 2003}
        return response([rows("song")[1]])

    async with ids_client(upstream) as (client, catalog, _):
        result = await client.get("/api/song", params=params)
    assert len(calls) == 1
    assert catalog.calls[0].query == term
    assert result.json() == [rows("song")[1]]
    assert result.headers["x-total-count"] == "1"


@pytest.mark.parametrize("params", [
    [("_filters", "{broken"), ("title", "qt")],
    [("_filters", '{"title":"bad%Q1"}')],
    [("title", "qt"), ("query", "conflict")],
    [("title", "qt"), ("_start", "0"), ("_start", "1")],
    [("title", "qt"), ("_sort", "title"), ("_sort", "name")],
    [("filter", '{"title":"qt","id":["a"]}')],
    [("title", "qt"), ("_filters", "[]")],
])
async def test_filters_invalid_or_unknown_combinations_passthrough(params):
    calls = []

    def upstream(request):
        calls.append(request)
        assert list(request.url.params.multi_items()) == params
        return response([{"id": "native"}])

    async with ids_client(upstream) as (client, catalog, _):
        result = await client.get("/api/song", params=params)
    assert result.json() == [{"id": "native"}]
    assert len(calls) == 1
    assert catalog.calls == []


@pytest.mark.parametrize("bad", [[{"id": "outside"}], [{"id": ""}], [{}],
                                  [{"id": "a", "rating": 1}, {"id": "a", "rating": 5}],
                                  [None], {"id": "a"}])
async def test_filters_invalid_hydration_replays_original_once(bad):
    calls = []

    def upstream(request):
        calls.append(request)
        return response(bad if request.url.params.get_list("id") else [{"id": "native"}])

    async with ids_client(upstream) as (client, _, _):
        result = await client.get("/api/song?title=qt&_end=1")
    assert result.json() == [{"id": "native"}]
    assert len(calls) == 2
    assert calls[-1].url.params["title"] == "qt"


@pytest.mark.parametrize("count,width", [(65, 2), (64, 200)])
async def test_filters_batch_has_64_id_and_4096_encoded_url_bounds(count, width):
    ids = tuple(f"{i:02d}" + "x" * width for i in range(count))
    calls = []

    def upstream(request):
        calls.append(request)
        selected = request.url.params.get_list("id")
        assert 0 < len(selected) <= 64
        assert len(str(request.url).encode()) <= 4096
        assert selected == list(ids[:len(selected)])
        return response([{"id": value, "title": "same"} for value in selected])

    async with ids_client(upstream, catalog=Catalog(ids)) as (client, _, _):
        result = await client.get("/api/song?title=qt&_end=1")
    assert len(calls) == 1
    assert result.json()[0]["id"] == ids[0]


@pytest.mark.parametrize("sort,order,expected", [
    (None, None, ["a", "b", "c"]), ("relevance", None, ["a", "b", "c"]),
    ("title", "ASC", ["b", "c", "a"]), ("title", "DESC", ["a", "c", "b"]),
])
async def test_explicit_sort_web_default_and_window_pagination(sort, order, expected):
    calls = []
    data = rows("song")

    def upstream(request):
        calls.append(request)
        assert request.url.params.get("_sort") != "relevance"
        assert request.url.params["_start"] == "0"
        assert request.url.params["_end"] == "3"
        ranked = sorted(data, key=lambda row: row["title"], reverse=order == "DESC") if (
            sort == "title") else list(reversed(data))
        return response(ranked)

    params = [("title", "qt")]
    if sort:
        params.append(("_sort", sort))
    if order:
        params.append(("_order", order))
    async with ids_client(upstream) as (client, _, _):
        pages = [await client.get("/api/song", params=params + [("_start", str(i)),
                                                               ("_end", str(i + 1))])
                 for i in range(3)]
    assert [r.json()[0]["id"] for r in pages] == expected
    assert len(calls) == 3
    for result in pages:
        assert result.headers["x-total-count"] == "3"
        assert result.headers["cache-control"] == "private, no-store"
        assert result.headers["access-control-allow-origin"] == "http://web.invalid"
        assert "x-total-count" in result.headers["access-control-expose-headers"].lower()
        assert not {"content-range", "etag", "content-encoding"}.intersection(result.headers)
        assert int(result.headers["content-length"]) == len(result.content)


@pytest.mark.parametrize("truncated,start,end,visible,fallback", [
    (True, 0, 2, 3, False), (True, 0, 3, 1, True),
    (False, 2, 4, 3, False), (True, 70, 80, 3, True),
])
async def test_window_saturation_filter_shortfall_and_deep_page(
    truncated, start, end, visible, fallback,
):
    calls = []

    def upstream(request):
        calls.append(request)
        return response(rows("song")[:visible] if request.url.params.get_list("id")
                        else [{"id": "native"}])

    async with ids_client(upstream, catalog=Catalog(truncated=truncated)) as (client, _, _):
        result = await client.get("/api/song", params={
            "title": "qt", "_start": start, "_end": end,
        })
    if fallback:
        assert result.json() == [{"id": "native"}]
        assert sum(not r.url.params.get_list("id") for r in calls) == 1
    else:
        assert result.json() == rows("song")[:visible][start:end]
        assert result.headers["x-total-count"] == str(visible)
        assert len(calls) == 1


@pytest.mark.parametrize("case,expected_paths,status", [
    ("empty", ["/api/keepalive/"], 200),
    ("soft-empty", ["/api/song"], 200), ("truncated-empty", ["/api/song"], 200),
    ("unready", ["/api/song"], 200), ("passthrough", ["/api/song"], 200),
    ("missing", ["/api/keepalive/"], 401), ("expired", ["/api/keepalive/"], 401),
    ("401", ["/api/song"], 401), ("403", ["/api/song"], 403),
])
async def test_keepalive_auth_errors_readiness_and_passthrough(case, expected_paths, status):
    calls = []
    empty = case in {"empty", "soft-empty", "truncated-empty", "missing", "expired"}
    catalog = Catalog(() if empty else ("a", "b", "c"), ready=case != "unready",
                      stop="soft" if case == "soft-empty" else "complete",
                      truncated=case == "truncated-empty")

    def upstream(request):
        calls.append(request)
        return httpx.Response(status, json=[] if request.url.path == "/api/keepalive/" else
                              [{"id": "native"}], headers={"WWW-Authenticate": "Bearer"})

    async with ids_client(upstream, catalog=catalog,
                          mode="passthrough" if case == "passthrough" else "ids") as (client, _, _):
        if case == "missing":
            client.headers.clear()
        if case == "expired":
            client.headers["x-nd-authorization"] = "Bearer expired"
        result = await client.get("/api/song?title=qt")
        ready = await client.get("/readyz")
    assert result.status_code == status
    assert [r.url.path for r in calls] == expected_paths
    assert ready.status_code == (503 if case == "unready" else 200)
    assert ready.json() == {"status": "not_ready" if case == "unready" else "ready"}
    if status != 200:
        assert result.headers["www-authenticate"] == "Bearer"
    if case == "empty":
        assert result.json() == []
        assert result.headers["x-total-count"] == "0"


@pytest.mark.parametrize("kind", KINDS)
async def test_library_acl_revocation_and_cross_caller_isolation(kind):
    calls = []
    grants = {"A": {"a", "c"}, "B": {"b", "c"}}

    def upstream(request):
        calls.append(request)
        assert "remote-user" not in request.headers
        caller = request.headers["x-nd-authorization"].removeprefix("Bearer caller-")
        assert request.headers["cookie"] == f"session={caller}"
        selected = set(request.url.params.get_list("id"))
        assert selected
        library = request.url.params.get("library_id")
        allowed = grants[caller] & ({"a", "c"} if library == "1" else
                                    {"b", "c"} if library == "2" else {"a", "b", "c"})
        return response([r for r in rows(kind, caller=caller) if r["id"] in selected & allowed])

    field = "title" if kind == "song" else "name"
    async with ids_client(upstream) as (client, _, _):
        for caller, library in [("A", None), ("B", None), ("A", "1"), ("A", "2"),
                                ("B", "1"), ("B", "2"), ("A", None)]:
            if len(calls) == 6:
                grants["A"] = set()  # revoke while generation and process remain unchanged
            result = await client.get(f"/api/{kind}", params=[(field, "qt")] + (
                [("library_id", library)] if library else []), headers={
                    "x-nd-authorization": f"Bearer caller-{caller}", "cookie": f"session={caller}",
                    "Remote-User": "admin",
                })
            permitted = grants[caller] & ({"a", "c"} if library == "1" else
                                          {"b", "c"} if library == "2" else {"a", "b", "c"})
            assert {r["id"] for r in result.json()} == permitted
            assert result.headers["x-total-count"] == str(len(permitted))
            assert all(r["extension"]["caller"] == caller and
                       r["rating"] == (5 if caller == "A" else 1) for r in result.json())
    assert len(calls) == 7


class SlowBody(httpx.AsyncByteStream):
    def __init__(self, mode):
        self.mode = mode
        self.entered = asyncio.Event()
        self.closed = asyncio.Event()

    async def __aiter__(self):
        self.entered.set()
        if self.mode == "oversize":
            yield b" " * (2 * 1024 * 1024 + 1)
        else:
            yield b"["
            while True:
                await asyncio.sleep(0.005)
                yield b" "

    async def aclose(self):
        self.closed.set()


@pytest.mark.parametrize("mode", ["slow-head", "slow-body", "drip", "oversize", "cancel"])
async def test_hydration_cancellation_and_busy_original_budget(mode):
    calls = []
    stream = SlowBody(mode)
    entered = asyncio.Event()
    cancelled = asyncio.Event()

    async def upstream(request):
        calls.append(request)
        if not request.url.params.get_list("id"):
            assert "_sort" not in request.url.params
            assert "_order" not in request.url.params
            await asyncio.sleep(0.04)  # original budget survives enhancement exhaustion
            return response([{"id": "native"}])
        entered.set()
        if mode == "slow-head":
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        return httpx.Response(200, stream=stream, headers={"content-type": "application/json"})

    async with ids_client(upstream, timeout=0.025, slots=1) as (client, _, app):
        task = asyncio.create_task(client.get("/api/song?title=qt&_sort=relevance&_order=DESC"))
        if mode == "cancel":
            await asyncio.wait_for(stream.entered.wait(), 1)
            task.cancel()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 1)
            await asyncio.wait_for(stream.closed.wait(), 1)
            assert len(calls) == 1  # caller disconnect is never replayed
        else:
            result = await asyncio.wait_for(task, 1)
            assert result.json() == [{"id": "native"}]
            assert len(calls) == 2
            if mode == "slow-head":
                assert cancelled.is_set()
            else:
                assert stream.closed.is_set()
        assert not list(app.state.client.cookies.jar)


async def test_busy_path_sends_original_once_and_allowlist_bypasses_other_entities():
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def upstream(request):
        calls.append(request)
        if request.url.params.get_list("id"):
            entered.set()
            await release.wait()
            return response(rows("song"))
        assert "_sort" not in request.url.params
        return response([{"id": "native"}])

    async with ids_client(upstream, slots=1, allowlist="song") as (client, _, _):
        first = asyncio.create_task(client.get("/api/song?title=qt&_end=1"))
        try:
            await asyncio.wait_for(entered.wait(), 1)
            busy = await client.get("/api/song?title=qt&_sort=relevance")
            excluded = await client.get("/api/artist?name=qt")
            assert busy.json() == excluded.json() == [{"id": "native"}]
        finally:
            release.set()
            await first
    assert len(calls) == 3


@pytest.mark.parametrize("kind", KINDS)
async def test_real_v5_search_ids_enters_create_app_handler(tmp_path, monkeypatch, kind):
    """Exercise ordinary runtime construction without injecting a candidate stub."""
    from app.catalog_models import AlbumProjection, ArtistProjection, SongProjection
    from app.search_backend import create_search_backend

    monkeypatch.setenv("NATIVE_SEARCH_MODE", "ids")
    monkeypatch.setenv("NATIVE_SEARCH_ENTITY_ALLOWLIST", "song,album,artist")
    monkeypatch.setenv("INDEX_DB_PATH", str(tmp_path / "catalog.db"))
    monkeypatch.setenv("NAVIDROME_URL", "http://upstream")
    settings = Settings.from_env()
    assert getattr(settings, "native_search_mode", None) == "ids", "missing Native mode setting"
    backend = create_search_backend(settings)
    session = backend.begin_generation(backend.source_identity)
    session.upsert_songs([SongProjection("s-01", "晴天", library_id=1)])
    session.upsert_albums([AlbumProjection("al-01", "晴天", library_id=1)])
    session.upsert_artists([ArtistProjection("ar-01", "晴天", library_id=1)])
    backend.publish_generation(session)
    expected_id = {"song": "s-01", "album": "al-01", "artist": "ar-01"}[kind]
    calls = []

    def upstream(request):
        calls.append(request)
        assert request.url.path == f"/api/{kind}"
        assert request.url.params.get_list("id") == [expected_id]
        return response([{"id": expected_id, "title" if kind == "song" else "name": "晴天",
                          "starred": True, "rating": 5, "playCount": 7}])

    app = create_app(settings, transport=httpx.MockTransport(upstream))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://proxy",
    ) as client:
        result = await client.get(f"/api/{kind}", params={
            "title" if kind == "song" else "name": "qingtian",
        }, headers={"X-ND-Authorization": "Bearer caller-A"})
    assert result.status_code == 200
    assert [r["id"] for r in result.json()] == [expected_id]
    assert result.headers["x-total-count"] == "1"
    assert len(calls) == 1


async def test_ids_never_calls_ai_provider():
    calls = []

    def provider(request):
        pytest.fail("Native ids must never call an AI provider")

    def upstream(request):
        calls.append(request)
        assert request.url.params.get_list("id") == ["a", "b", "c"]
        return response(rows("song"))

    async with ids_client(upstream) as (client, _, app):
        assert app.state.ai_aliases is None
        # Install a tripwire even if the service normally isn't allocated.
        class ForbiddenAI:
            async def expand(self, *args, **kwargs):
                provider(None)

            async def close(self):
                pass

        app.state.ai_aliases = ForbiddenAI()
        result = await client.get("/api/song?title=中文译名")
    assert result.status_code == 200
    assert len(calls) == 1


async def test_tied_explicit_sort_is_stable_across_pages():
    turn = 0

    def upstream(request):
        nonlocal turn
        turn += 1
        ids = ("c", "a", "b") if turn % 2 else ("b", "c", "a")
        return response([{"id": value, "title": "same"} for value in ids])

    async with ids_client(upstream) as (client, _, _):
        results = [await client.get("/api/song", params={
            "title": "qt", "_sort": "title", "_order": "ASC", "_start": i, "_end": i + 1,
        }) for i in range(3)]
    assert [r.json()[0]["id"] for r in results] == ["a", "b", "c"]


async def test_quoted_fallback_preserves_original_query_bytes():
    calls = []
    raw = httpx.QueryParams({"title": '  " qt "  ', "genre_id": "A+B%"})

    def upstream(request):
        calls.append(request)
        if request.url.params.get_list("id"):
            return httpx.Response(500)
        assert request.url.query == str(raw).encode()
        return response([{"id": "native"}])

    async with ids_client(upstream) as (client, catalog, _):
        result = await client.get("/api/song", params=raw)
    assert catalog.calls[0].query == "qt"
    assert result.json() == [{"id": "native"}]
    assert len(calls) == 2


async def test_sql_worker_slot_survives_repeated_cancellation_until_real_exit():
    """Real SQLite VM holds the worker until progress permits cancellation."""
    import sqlite3
    import threading

    from app.query_work import query_worker

    entered, release, exited = threading.Event(), threading.Event(), threading.Event()
    slot = asyncio.Semaphore(1)

    def sql():
        connection = sqlite3.connect(":memory:")

        def progress():
            entered.set()
            release.wait(2)
            return 1

        connection.set_progress_handler(progress, 1)
        try:
            connection.execute("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL "
                               "SELECT x+1 FROM n WHERE x<1000000) SELECT sum(x) FROM n").fetchone()
        except sqlite3.OperationalError as exc:
            assert "interrupt" in str(exc).lower()
        finally:
            connection.close()
            exited.set()

    async def worker():
        async with slot:
            await query_worker(sql, timeout=1)

    task = asyncio.create_task(worker())
    try:
        assert await asyncio.to_thread(entered.wait, 1)
        task.cancel()
        await asyncio.sleep(0.01)
        task.cancel()
        await asyncio.sleep(0.01)
        assert not task.done()
        assert slot.locked()
        assert not exited.is_set()
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 1)
    assert exited.is_set()
    assert not slot.locked()


def test_legacy_is_default_native_mode(monkeypatch):
    monkeypatch.delenv("NATIVE_SEARCH_MODE", raising=False)
    assert getattr(Settings.from_env(), "native_search_mode", None) == "legacy"


@pytest.mark.parametrize("bad_id", ["", " ", None, 42, "a\x00b"])
async def test_invalid_candidate_ids_fall_back_without_partial_hydration(bad_id):
    calls = []

    def upstream(request):
        calls.append(request)
        assert not request.url.params.get_list("id")
        assert request.url.params["title"] == "qt"
        return response([{"id": "native"}])

    async with ids_client(upstream, catalog=Catalog(("a", bad_id))) as (client, _, _):
        result = await client.get("/api/song?title=qt&_end=1")
    assert result.json() == [{"id": "native"}]
    assert len(calls) == 1


async def test_first_direct_text_and_direct_ids_override_envelope():
    calls = []
    params = [("title", "first"), ("title", "ignored"), ("id", ""), ("id", "b"),
              ("_filters", json.dumps({"title": "stale", "id": ["a"], "year": 2003}))]

    def upstream(request):
        calls.append(request)
        p = request.url.params
        assert not p.get_list("title")
        assert p.get_list("id") == ["b"]
        assert json.loads(p["_filters"]).get("year") == 2003
        assert "title" not in json.loads(p["_filters"])
        return response([rows("song")[1]])

    async with ids_client(upstream) as (client, catalog, _):
        result = await client.get("/api/song", params=params)
    assert catalog.calls[0].query == "first"
    assert result.json() == [rows("song")[1]]
    assert len(calls) == 1


@pytest.mark.parametrize("kind", KINDS)
async def test_fixture_default_and_empty_page_windows(kind):
    fixture = protocol(kind)
    calls = []

    def upstream(request):
        calls.append(request)
        assert request.url.params["_start"] == "0"
        assert request.url.params["_end"] == "3"
        return response(rows(kind))

    async with ids_client(upstream) as (client, _, _):
        default = await client.get(f"/api/{kind}", params={fixture["text_field"]: "qt"})
        empty = await client.get(f"/api/{kind}", params={
            fixture["text_field"]: "qt", "_start": 1, "_end": 1,
        })
    start, end = fixture["semantics"]["default_window"]
    assert default.json() == rows(kind)[start:end]
    assert empty.json() == []
    assert empty.headers["x-total-count"] == "3"
    assert len(calls) == 2


@pytest.mark.parametrize("proof", [True, False, "untyped", "incomplete"])
@pytest.mark.parametrize("visible", [("s-main", "s-alt"), ("s-alt",)])
async def test_real_recording_fold_uses_only_authorized_versions(tmp_path, monkeypatch, visible, proof):
    from app.catalog_models import ArtistEdge, ArtistProjection, SongProjection
    from app.search_backend import create_search_backend

    monkeypatch.setenv("NATIVE_SEARCH_MODE", "ids")
    monkeypatch.setenv("NATIVE_SEARCH_ENTITY_ALLOWLIST", "song")
    monkeypatch.setenv("INDEX_DB_PATH", str(tmp_path / "catalog.db"))
    monkeypatch.setenv("NAVIDROME_URL", "http://upstream")
    settings = Settings.from_env()
    assert getattr(settings, "native_search_mode", None) == "ids", "missing Native mode setting"
    backend = create_search_backend(settings)
    session = backend.begin_generation(backend.source_identity)
    mbid = "12345678-1234-4123-8123-123456789abc"
    session.upsert_songs([
        SongProjection("s-main", "晴天", artist="Mock Artist", library_id=1, recording_mbid=mbid,
                       duration_ms=240000 if proof else None),
        SongProjection("s-alt", "晴天", artist="Mock Artist", library_id=1, recording_mbid=mbid,
                       duration_ms=241000 if proof else None),
    ])
    if proof:
        session.upsert_artists([ArtistProjection("artist", "Mock Artist", library_id=1)])
        session.upsert_edges([
            ArtistEdge("artist", value, "song", "main", 1) for value in ("s-main", "s-alt")
        ])
    backend.publish_generation(session)
    calls = []

    def upstream(request):
        calls.append(request)
        assert set(request.url.params.get_list("id")) == {"s-main", "s-alt"}
        return response([{"id": value, "title": "晴天", "starred": True, "rating": 4,
                          "playCount": 11, **({"libraryId": 1, "artistId": "artist"} if proof else {}),
                          **({"artists": [{"id": "artist"}]} if proof == "untyped" else {}),
                          **({"artists": [{"id": "artist", "role": "main"},
                                          {"id": "other", "role": "main"}]}
                             if proof == "incomplete" else {})} for value in visible])

    app = create_app(settings, transport=httpx.MockTransport(upstream))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://proxy",
    ) as client:
        result = await client.get("/api/song?title=qingtian", headers={
            "X-ND-Authorization": "Bearer caller-A",
        })
    expected = 1 if proof is True else len(visible)
    assert len(result.json()) == expected
    assert result.json()[0]["id"] in visible
    if visible == ("s-alt",):
        assert result.json()[0]["id"] == "s-alt"
    assert result.json()[0]["playCount"] == 11
    assert result.headers["x-total-count"] == str(expected)
    assert len(calls) == 1


@pytest.mark.parametrize("status", [401, 403])
@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("failure", ["slow", "oversize", "decode"])
async def test_auth_headers_are_terminal_even_when_body_fails(status, empty, failure):
    calls, closed = [], asyncio.Event()

    class Body(httpx.AsyncByteStream):
        async def __aiter__(self):
            if failure == "slow":
                await asyncio.sleep(1)
                yield b"late"
            elif failure == "oversize":
                yield b"x" * (2 * 1024 * 1024 + 1)
            else:
                yield b"invalid gzip"

        async def aclose(self):
            closed.set()

    def upstream(request):
        calls.append(request)
        return httpx.Response(status, stream=Body(), headers=[
            ("WWW-Authenticate", "Bearer challenge"), ("X-ND-Authorization", "refresh"),
            ("Set-Cookie", "a=1"), ("Set-Cookie", "b=2"),
            *(([("Content-Encoding", "gzip")]) if failure == "decode" else []),
        ])

    async with ids_client(upstream, catalog=Catalog(ids=() if empty else ("a",))) as (client, _, _):
        result = await client.get("/api/song?title=qt")
    assert result.status_code == status
    assert result.headers["www-authenticate"] == "Bearer challenge"
    assert result.headers["x-nd-authorization"] == "refresh"
    assert result.headers.get_list("set-cookie") == ["a=1", "b=2"]
    assert len(calls) == 1
    assert calls[0].url.path == ("/api/keepalive/" if empty else "/api/song")
    assert closed.is_set()


@pytest.mark.parametrize("phase", ["body", "worker"])
async def test_real_asgi_disconnect_cancels_enhancement_without_replay(phase):
    import time

    started, closed = asyncio.Event(), asyncio.Event()
    calls = []
    loop = asyncio.get_running_loop()

    class BlockingCatalog(Catalog):
        def search_ids(self, request, *, budget=None):
            loop.call_soon_threadsafe(started.set)
            while not budget.cancelled():
                time.sleep(.001)
            loop.call_soon_threadsafe(closed.set)
            return super().search_ids(request, budget=budget)

    class Body(httpx.AsyncByteStream):
        async def __aiter__(self):
            started.set()
            await asyncio.sleep(10)
            yield b"[]"

        async def aclose(self):
            closed.set()

    def upstream(request):
        calls.append(request)
        return httpx.Response(200, stream=Body())

    catalog = BlockingCatalog() if phase == "worker" else Catalog()
    async with ids_client(upstream, catalog=catalog) as (_, _, app):
        initial = True

        async def receive():
            nonlocal initial
            if initial:
                initial = False
                return {"type": "http.request", "body": b"", "more_body": False}
            await started.wait()
            return {"type": "http.disconnect"}

        async def send(message):
            pass

        await asyncio.wait_for(app({
            "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1",
            "method": "GET", "scheme": "http", "path": "/api/song", "raw_path": b"/api/song",
            "query_string": b"title=qt", "headers": [], "server": ("proxy", 80),
            "client": ("127.0.0.1", 1234),
        }, receive, send), .5)
    assert len(calls) == (0 if phase == "worker" else 1)
    assert closed.is_set()


async def test_connection_cookie_is_not_restored_on_native_fallback():
    calls = []

    def upstream(request):
        calls.append(request)
        assert "cookie" not in request.headers
        return response([])

    async with ids_client(upstream, mode="passthrough") as (client, _, _):
        result = await client.get("/api/song?title=qt", headers={"Connection": "Cookie"})
    assert result.status_code == 200
    assert len(calls) == 1


@pytest.mark.parametrize("truncated", [False, True])
async def test_empty_id_intersection_only_probes_keepalive_if_complete(truncated):
    calls = []

    def upstream(request):
        calls.append(request)
        return response([])

    async with ids_client(upstream, catalog=Catalog(ids=("a",), truncated=truncated)) as (client, catalog, _):
        result = await client.get("/api/song?title=qt&id=outside")
    assert result.status_code == 200
    assert catalog.calls[0].restrict_ids == frozenset({"outside"})
    assert [r.url.path for r in calls] == (["/api/song"] if truncated else ["/api/keepalive/"])


async def test_invalid_id_envelope_does_not_probe_keepalive():
    calls = []

    def upstream(request):
        calls.append(request)
        return response([])

    async with ids_client(upstream, catalog=Catalog(ids=())) as (client, catalog, _):
        await client.get("/api/song", params={"title": "qt", "_filters": '{"id":42}'})
    assert not catalog.calls
    assert [r.url.path for r in calls] == ["/api/song"]


async def test_residual_envelope_protects_plus_and_percent():
    from urllib.parse import unquote_plus

    def upstream(request):
        envelope = json.loads(unquote_plus(request.url.params["_filters"]))
        assert envelope == {"genre_id": "A+B%20"}
        return response([])

    async with ids_client(upstream) as (client, _, _):
        await client.get("/api/song", params={"title": "qt", "_filters": '{"genre_id":"A+B%20"}'})


async def test_nonsearch_relevance_is_untouched():
    def upstream(request):
        assert request.url.params["_sort"] == "relevance"
        assert request.url.params["_order"] == "DESC"
        return response([])

    async with ids_client(upstream) as (client, _, _):
        await client.post("/api/song?_sort=relevance&_order=DESC", json={"title": "qt"})


async def test_filter_only_get_relevance_is_untouched():
    def upstream(request):
        assert request.url.params["_sort"] == "relevance"
        return response([])

    async with ids_client(upstream) as (client, catalog, _):
        await client.get("/api/song", params={"_filters": '{"id":["a"]}', "_sort": "relevance"})
    assert not catalog.calls


@pytest.mark.parametrize("params", [
    [("library_id", "1"), ("library_id", "2")],
    [("_filters", '{"library_id":[1,2]}')],
    [("_filters", '{"library_id":true}')],
    [("_filters", '{"id":["bad\\n"]}'), ("id", "a")],
    [("_sort", "name")],
    [("_sort", "year")],
])
async def test_unproven_library_sort_and_id_shapes_passthrough(params):
    calls = []

    def upstream(request):
        calls.append(request)
        assert not request.url.params.get_list("id") or request.url.params.get_list("id") == ["a"]
        return response([])

    async with ids_client(upstream) as (client, catalog, _):
        await client.get("/api/song", params=[("title", "qt"), *params])
    assert not catalog.calls
    assert len(calls) == 1


async def test_explicit_sort_missing_fields_preserves_upstream_order():
    def upstream(request):
        return response([{"id": "c"}, {"id": "b"}, {"id": "a"}])

    async with ids_client(upstream) as (client, _, _):
        result = await client.get("/api/song?title=qt&_sort=title")
    assert [item["id"] for item in result.json()] == ["c", "b", "a"]


async def test_native_absolute_budget_stops_continuous_drip():
    import time

    closed, chunks = asyncio.Event(), []

    class Body(httpx.AsyncByteStream):
        async def __aiter__(self):
            for _ in range(100):
                await asyncio.sleep(.01)
                chunks.append(b" ")
                yield b" "

        async def aclose(self):
            closed.set()

    settings = replace(Settings.from_env(), navidrome_url="http://upstream",
                       native_search_mode="passthrough", request_timeout_seconds=.06)
    app = create_app(settings, indexer=Catalog(),
                     transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=Body())))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://proxy",
    ) as client:
        started = time.monotonic()
        with pytest.raises((TimeoutError, RuntimeError)):
            await asyncio.wait_for(client.get("/api/song?title=qt"), .5)
        assert time.monotonic() - started < .4
    assert closed.is_set()
    assert 0 < len(chunks) < 100


@pytest.mark.parametrize("defect", ["missing", "invalid_schema", "source", "publish_lock"])
async def test_ids_readiness_requires_usable_v5_and_lock_contention_is_bounded(
    tmp_path, monkeypatch, defect,
):
    import fcntl
    import os
    import sqlite3

    from app.catalog_models import SongProjection, SourceIdentity
    from app.search_backend import create_search_backend

    monkeypatch.setenv("NATIVE_SEARCH_MODE", "ids")
    monkeypatch.setenv("NATIVE_SEARCH_ENTITY_ALLOWLIST", "song")
    monkeypatch.setenv("INDEX_DB_PATH", str(tmp_path / "catalog.db"))
    monkeypatch.setenv("NAVIDROME_URL", "http://upstream")
    settings = Settings.from_env()
    backend = create_search_backend(settings)
    build = backend.begin_generation(backend.source_identity)
    build.upsert_songs([SongProjection("a", "晴天", library_id=1)])
    backend.publish_generation(build)
    database, = backend.directory.rglob("catalog.db")
    calls = []

    def upstream(request):
        calls.append(request)
        assert "title" in request.url.params
        assert not request.url.params.get_list("id")
        return response([])

    app = create_app(settings, indexer=backend, transport=httpx.MockTransport(upstream))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://proxy",
    ) as client:
        assert (await client.get("/readyz")).status_code == 200
        lock = None
        try:
            if defect == "missing":
                database.unlink()
            elif defect == "invalid_schema":
                with sqlite3.connect(database) as connection:
                    connection.execute("PRAGMA user_version=1")
            elif defect == "source":
                backend.source_identity = SourceIdentity("other-source")
            else:
                lock = os.open(database.parent.parent, os.O_RDONLY | os.O_DIRECTORY)
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            # Keep the writer lock held until both requests finish. A blocking
            # read lease deadlocks this test instead of degrading to Native.
            ready = await asyncio.wait_for(client.get("/readyz"), .5)
            assert ready.status_code == 503
            assert ready.json() == {"status": "not_ready"}
            result = await asyncio.wait_for(client.get("/api/song?title=qt"), .5)
            assert result.status_code == 200
            assert len(calls) == 1
        finally:
            if lock is not None:
                os.close(lock)


async def test_native_get_finishes_both_eof_closes_under_repeated_cancellation(monkeypatch):
    from app.native_hydrate import BorrowedTransport, native_get

    closing = [asyncio.Event(), asyncio.Event()]
    release = [asyncio.Event(), asyncio.Event()]
    closed = []

    async def finish(phase):
        closing[phase].set()
        await release[phase].wait()
        closed.append(phase)

    class Body(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"[]"

        async def aclose(self):
            await finish(0)

    async def close_borrowed(self):
        await finish(1)

    monkeypatch.setattr(BorrowedTransport, "aclose", close_borrowed)
    transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=Body()))
    async with httpx.AsyncClient(transport=transport) as client:
        task = asyncio.create_task(native_get(client, url="http://upstream/api/song", headers=()))
        try:
            for entered, resume in zip(closing, release, strict=True):
                await asyncio.wait_for(entered.wait(), 1)
                for _ in range(2):
                    task.cancel()
                    await asyncio.sleep(0)
                resume.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 1)
            assert closed == [0, 1]
            assert not client.is_closed
        finally:
            for resume in release:
                resume.set()
            await asyncio.gather(task, return_exceptions=True)


async def test_relevance_and_empty_library_search_follow_the_native_contract():
    calls = []

    def upstream(request):
        calls.append((request.url.path, request.url.query))
        return response([{"id": "native"}])

    async with ids_client(upstream, catalog=Catalog(ids=()), allowlist="song") as (client, catalog, _):
        for url in (
            "/api/artist?name=qt&_sort=relevance&_order=DESC",
            "/api/song?title=qt&_sort=relevance&library_id=1&library_id=2",
            "/api/song?title=qt&_sort=relevance&library_id=1",
        ):
            assert (await client.get(url)).json() == [{"id": "native"}]
    assert calls == [
        ("/api/artist", b"name=qt&_sort=relevance&_order=DESC"),
        ("/api/song", b"title=qt&_sort=relevance&library_id=1&library_id=2"),
        ("/api/song", b"title=qt&library_id=1"),
    ]
    assert len(catalog.calls) == 1


def test_album_artist_relevance_requires_only_the_matching_main_relationship():
    from app.catalog_models import CandidateHit, CandidateSet, MatchEvidence
    from app.native_search import ordered_entities, parse_search
    from app.query_work import QueryBudget

    proof = MatchEvidence((0, 2), "qt", "combination", "exact", "artist", "main", "ar", 1)
    visible = [
        {"id": "a", "libraryId": 1, "artistId": "ar"},
        {"id": "b", "libraryId": 1, "artists": [{"id": "ar", "role": "main"},
                                               {"id": "guest", "role": "featured"}]},
        {"id": "c", "libraryId": 2, "artistId": "ar"},
        {"id": "d", "libraryId": 1, "artists": [{"id": "ar"}]},
    ]
    candidates = CandidateSet(hits=tuple(
        CandidateHit("album", row["id"], "Release", 1, evidence=(proof,)) for row in visible
    ))
    spec = parse_search("/api/album", "GET", [("name", "qt")])
    assert ordered_entities(candidates, visible, spec, QueryBudget(clock=lambda: 0)) == visible[:2]
