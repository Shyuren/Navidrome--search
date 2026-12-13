"""T-10 HTTP delta: bounded independent sync identity and conservative watermarks.

scan_delta accepts the existing NavidromeApiSyncSource and injectable monotonic
clock/async sleep. This keeps deadlines and rate tests deterministic without
patching a database or replacing the real HTTP adapter. Native fixture responses
use the production paths, authentication envelope and pagination parameters.
"""

import asyncio
import gzip
import json
from datetime import UTC, datetime
from itertools import pairwise

import httpx
import pytest

STAMP = "2026-12-01T12:00:00Z"
NEW = "2026-12-01T12:01:00Z"


class Clock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def __call__(self):
        return self.now

    async def sleep(self, seconds):
        assert seconds >= 0
        self.sleeps.append(seconds)
        self.now += seconds
        await asyncio.sleep(0)


def song(index, stamp=NEW, **extra):
    return {"id": f"s{index:05d}", "title": f"Song {index}", "artist": "Artist",
            "libraryId": 1, "updatedAt": stamp, **extra}


class Api:
    def __init__(self, rows, clock, mode="ok"):
        self.rows, self.clock, self.mode = rows, clock, mode
        self.requests, self.pages, self.logins = [], [], []
        self.inflight = self.peak = 0
        self.failures = 0
        self.libraries = [1, 2]

    async def __call__(self, request):
        self.requests.append(request)
        self.inflight += 1
        self.peak = max(self.peak, self.inflight)
        await asyncio.sleep(0)
        try:
            if request.url.path == "/auth/login":
                self.logins.append(json.loads(request.content))
                return httpx.Response(200, json={"token": "sync-token"})
            if request.url.path.endswith("getMusicFolders.view"):
                return httpx.Response(200, json={"subsonic-response": {
                    "status": "ok", "musicFolders": {"musicFolder": [
                        {"id": library, "name": "fixture"} for library in self.libraries]}}})
            assert request.url.path in {"/api/song", "/api/album", "/api/artist"}
            if request.url.path != "/api/song":
                return httpx.Response(200, json=[], headers={"x-total-count": "0"})
            params = request.url.params
            start, end = int(params.get("_start", "0")), int(params.get("_end", "500"))
            self.pages.append((self.clock(), start, end, params.get("_sort"),
                               params.get("_order")))
            if self.mode in {"429", "403", "503"} and self.failures == 0:
                self.failures += 1
                return httpx.Response(int(self.mode), headers={"Retry-After": "7"})
            if self.mode == "slow":
                self.clock.now += 31
            if self.mode == "deep_error" and start:
                return httpx.Response(500)
            rows = self.rows[start:end]
            if self.mode == "drift" and start:
                rows = self.rows[:end-start]
            if self.mode == "missing_time":
                rows = [{k: v for k, v in row.items() if k != "updatedAt"} for row in rows]
            if self.mode == "shrink" and start:
                self.libraries = [1]
            if self.mode == "gzip":
                body = gzip.compress(json.dumps([
                    song(i, title="x" * 200) for i in range(10000)]).encode())
                return httpx.Response(200, content=body, headers={"content-encoding": "gzip"})
            return httpx.Response(200, json=rows, headers={"x-total-count": str(len(self.rows))})
        finally:
            self.inflight -= 1


async def scan(api, clock, *, checkpoint=None, deadline=60):
    from app.catalog_delta import scan_delta

    from app.sync_sources import NavidromeApiSyncSource

    async with httpx.AsyncClient(transport=httpx.MockTransport(api), trust_env=False) as client:
        source = NavidromeApiSyncSource("http://delta.test", "delta-reader", "sync-only",
                                       client=client, page_size=250, max_page_bytes=1024 * 1024)
        await source.probe_identity()
        cp = checkpoint or {"generation": "g1", "revision": "r1", "updated_at": STAMP,
                            "proof": {"source_key": source._identity.source_key,
                                      "libraries": [1, 2]}}
        return await scan_delta(source, cp, deadline, clock=clock, sleep=clock.sleep)


@pytest.mark.asyncio
async def test_updated_desc_overlap_complete_timestamp_segment_and_sync_account():
    from app.catalog_delta import Delta

    clock = Clock()
    api = Api([song(i, STAMP) for i in range(501)], clock)
    delta = await scan(api, clock)
    assert isinstance(delta, Delta) and delta.complete
    assert len({p.song_id for p in delta.upserts}) == 501
    assert api.logins == [{"username": "delta-reader", "password": "sync-only"}]
    assert api.pages and all(250 <= end-start <= 500 for _, start, end, _, _ in api.pages)
    assert all(sort == "updated_at" and order == "DESC" for *_, sort, order in api.pages)
    assert api.peak == 1
    starts = [page[0] for page in api.pages]
    assert all(1 <= b-a <= 2 for a, b in pairwise(starts))
    assert not delta.tombstones
    for request in api.requests:
        assert request.headers.get("cookie") is None
        assert "online-token" not in str(request.headers)
        assert "admin" not in request.content.decode()


@pytest.mark.asyncio
@pytest.mark.parametrize("age, included", [(299, True), (300, True), (601, False)])
async def test_default_overlap_is_five_to_ten_minutes(age, included):
    from datetime import timedelta

    from app.catalog_delta import Delta

    clock = Clock()
    stamp = datetime.fromisoformat(STAMP)
    previous = (stamp - timedelta(seconds=age)).astimezone(UTC).isoformat().replace("+00:00", "Z")
    delta = await scan(Api([song(0, previous)], clock), clock)
    assert isinstance(delta, Delta)
    assert ("s00000" in {p.song_id for p in delta.upserts}) is included
    assert delta.watermark["updated_at"] >= STAMP


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["pages", "slow"])
async def test_fixed_twenty_page_or_sixty_second_bound_keeps_old_watermark(mode):
    from app.catalog_delta import Delta

    clock = Clock()
    api = Api([song(i) for i in range(10500)], clock, "slow" if mode == "slow" else "ok")
    delta = await scan(api, clock)
    assert isinstance(delta, Delta)
    assert len(api.pages) <= 20
    assert not delta.complete and not delta.tombstones
    assert delta.watermark["updated_at"] == STAMP
    assert delta.watermark["full_rebuild_required"]
    if mode == "slow":
        assert len(api.pages) <= 2, "no new IO after the fixed absolute deadline"


@pytest.mark.asyncio
async def test_429_retry_after_controls_next_attempt():
    from app.catalog_delta import Delta

    clock = Clock()
    api = Api([song(0)], clock, "429")
    delta = await scan(api, clock)
    assert isinstance(delta, Delta) and delta.complete
    assert len(api.pages) >= 2
    assert api.pages[1][0] - api.pages[0][0] >= 7
    assert len(delta.upserts) == 1 and not delta.tombstones


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["403", "503", "drift", "missing_time", "deep_error", "shrink"])
async def test_failure_never_advances_or_deletes_and_schedules_full_inventory(mode):
    from app.catalog_delta import Delta

    clock = Clock()
    api = Api([song(i) for i in range(501)], clock, mode)
    delta = await scan(api, clock)
    assert isinstance(delta, Delta)
    assert not delta.complete and not delta.tombstones
    assert delta.watermark["updated_at"] == STAMP
    assert delta.watermark["full_rebuild_required"]
    if mode == "403":
        assert len(api.pages) == 1
        assert delta.watermark["disabled"], "403 must stop subsequent hot-loop polling"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["gzip", "field"])
async def test_decoded_response_and_individual_field_limits(mode):
    from app.catalog_delta import Delta

    clock = Clock()
    api = Api([song(0, title="x" * 100_000)], clock, mode)
    delta = await scan(api, clock)
    assert isinstance(delta, Delta)
    assert not delta.complete and not delta.upserts and not delta.tombstones
    assert delta.watermark["updated_at"] == STAMP


@pytest.mark.asyncio
async def test_daily_inventory_due_is_separate_from_partial_delta():
    from app.catalog_delta import Delta

    clock = Clock()
    api = Api([song(0)], clock)
    cp = {"generation": "g1", "revision": "r1", "updated_at": STAMP,
          "proof": {"libraries": [1, 2]}, "last_full_inventory_at": 0}
    clock.now = 72 * 3600 + 1
    delta = await scan(api, clock, checkpoint=cp, deadline=clock.now + 60)
    assert isinstance(delta, Delta) and not delta.tombstones
    assert delta.watermark["full_rebuild_required"]


@pytest.mark.asyncio
async def test_independent_cli_defaults_disabled_and_allocates_no_online_pool(monkeypatch):
    from scripts.m3_delta import run_delta

    monkeypatch.delenv("M3_DELTA_ENABLED", raising=False)
    calls = []
    def factory(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("disabled delta must allocate no source or connection pool")
    result = await run_delta([], source_factory=factory, online_pool=object())
    assert result == 0 and calls == []
    monkeypatch.setenv("M3_DELTA_ENABLED", "false")
    assert await run_delta([], source_factory=factory, online_pool=object()) == 0
    assert calls == []


@pytest.mark.asyncio
async def test_cli_uses_dedicated_pool_and_never_borrows_online_client(monkeypatch):
    from scripts.m3_delta import run_delta

    monkeypatch.setenv("M3_DELTA_ENABLED", "true")
    online = object()
    clients = []
    class StopAfterPool(RuntimeError):
        pass
    def factory(*args, **kwargs):
        clients.append(kwargs["client"])
        raise StopAfterPool
    with pytest.raises(StopAfterPool):
        await run_delta(["--once"], source_factory=factory, online_pool=online)
    assert len(clients) == 1 and clients[0] is not online


@pytest.mark.asyncio
async def test_api_replay_uses_real_api_generation_and_projection_digest(tmp_path):
    import runpy
    from pathlib import Path

    from app.catalog_delta import apply_delta, scan_delta

    from app.sync_sources import NavidromeApiSyncSource

    h = runpy.run_path(str(Path(__file__).with_name("test_m3_delta_db.py")))
    clock = Clock()
    api = Api([song(0, STAMP)], clock)
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as client:
        source = NavidromeApiSyncSource("http://delta.test", "delta-reader", "sync-only",
                                       client=client, page_size=250)
        backend, cp = await h["build"](tmp_path, source)
        api.rows = [song(0, NEW, title="晴空轨迹")]
        delta = await scan_delta(source, cp, clock() + 60, clock=clock, sleep=clock.sleep)
        first = apply_delta(backend, delta, cp["generation"])
        replay = apply_delta(backend, delta, first["generation"])
        assert replay["revision"] == first["revision"]
        assert replay["updated_at"] == first["updated_at"] == NEW
        assert h["ids"](backend, "晴空轨迹") == {"s00000"}
        assert not delta.tombstones
