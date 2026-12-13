"""Locked T-17 deadline budget, backpressure and circuit-breaker tests.

Frozen behaviour::

    * the entry deadline is ``min(total, 800 ms)``; a query RPC caps at
      ``budget_ms <= 100`` and at least 100 ms is reserved for the online read
      and commit, so a short remainder terminates without any RPC.
    * a slow reply, a dropped connection or ``429`` unloads immediately and the
      caller only ever sees a safe ``unavailable`` candidate set.
    * five consecutive transport/5xx/timeout failures open the breaker for 10 s;
      half-open allows exactly one health probe and one synthetic query; a
      failed probe doubles the window up to 60 s; one success closes it.
    * while open, the entry degrades to its original upstream response; no
      second backend is stitched in and the scope is never widened.
"""

import importlib
import itertools
import time

import pytest
from edge_uds import Clock, FakeSidecar, assert_transport_discipline
from edge_world import Upstream, World, edge_client, make_settings


def edge():
    return importlib.import_module("app.m4_edge")


def request(kind="song", query="晴天", limit=20, library_ids=(1,)):
    from app.catalog_models import SearchRequest

    return SearchRequest(query, kind=kind, limit=limit, library_ids=library_ids)


def backend_for(tmp_path, sidecar, clock=None):
    module = edge()
    kwargs = {} if clock is None else {"clock": clock}
    return module.TantivySidecarBackend(make_settings(tmp_path, sidecar), **kwargs)


def deadline(seconds):
    from app.query_work import query_deadline

    return query_deadline, query_deadline.set(time.monotonic() + seconds)


def test_short_remainder_terminates_without_any_rpc(tmp_path):
    edge()
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        backend = backend_for(tmp_path, sidecar)
        context, token = deadline(0.05)
        try:
            result = backend.search_ids(request())
        finally:
            context.reset(token)
        assert result.hits == ()
        assert result.stop_reason == "unavailable"
        assert sidecar.frames == []


def test_query_budget_is_capped_at_100ms(tmp_path):
    from app.query_work import QueryBudget

    edge()
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        backend = backend_for(tmp_path, sidecar)
        context, token = deadline(0.8)
        try:
            backend.search_ids(request(), budget=QueryBudget())
        finally:
            context.reset(token)
        assert sidecar.frames
        for frame in sidecar.frames:
            assert type(frame.budget_ms) is int
            assert 1 <= frame.budget_ms <= 100
        assert_transport_discipline(sidecar.frames)


@pytest.mark.parametrize("behaviour", ["slow", "drop", "busy"])
def test_slow_drop_and_busy_unload_immediately(tmp_path, behaviour):
    edge()
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        if behaviour == "slow":
            sidecar.delay("/v1/search", 0.6)
        elif behaviour == "drop":
            sidecar.drop("/v1/search")
        else:
            sidecar.fail("/v1/search", status=429)
        backend = backend_for(tmp_path, sidecar)
        context, token = deadline(0.5)
        started = time.monotonic()
        try:
            result = backend.search_ids(request())
        finally:
            context.reset(token)
        assert time.monotonic() - started < 0.45
        assert result.stop_reason == "unavailable"


def test_five_failures_open_for_ten_seconds(tmp_path):
    edge()
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.fail("/v1/search", status=500)
        clock = Clock()
        backend = backend_for(tmp_path, sidecar, clock)
        for index in range(5):
            assert backend.search_candidates(request()).stop_reason == "unavailable"
            clock.advance(0.01)
        flows = len(sidecar.frames_for("/v1/search"))
        assert flows == 5
        for _ in range(3):
            assert backend.search_candidates(request()).stop_reason == "unavailable"
        assert len(sidecar.frames_for("/v1/search")) == flows


def test_half_open_allows_exactly_one_probe_and_one_synthetic_query(tmp_path):
    edge()
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.fail("/v1/search", status=500)
        clock = Clock()
        backend = backend_for(tmp_path, sidecar, clock)
        for _ in range(5):
            backend.search_candidates(request())
        assert backend.search_candidates(request()).stop_reason == "unavailable"
        before = len(sidecar.frames)
        clock.advance(10.5)
        assert backend.search_candidates(request()).stop_reason == "unavailable"
        fresh = sidecar.frames[before:]
        assert fresh[0].target == "/readyz", "one health probe opens the half-open window"
        assert [frame.target for frame in fresh].count("/readyz") == 1
        assert [frame.target for frame in fresh].count("/v1/search") == 1
        assert_transport_discipline(fresh)


def test_failed_half_open_doubles_the_window_up_to_sixty_seconds(tmp_path):
    edge()
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.fail("/v1/search", status=500)
        clock = Clock()
        backend = backend_for(tmp_path, sidecar, clock)
        for _ in range(5):
            backend.search_candidates(request())

        def next_probe_after():
            start = clock.value
            for _ in range(121):
                clock.advance(1)
                mark = len(sidecar.frames)
                backend.search_candidates(request())
                if len(sidecar.frames) > mark:
                    return clock.value - start
            return None

        windows = [next_probe_after() for _ in range(4)]
        assert windows[0] is not None and 9 <= windows[0] <= 12
        for earlier, later in itertools.pairwise(windows):
            assert later is not None
            assert later >= earlier - 1
        assert windows[-1] <= 61


def test_successful_probe_closes_the_breaker(tmp_path):
    edge()
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.fail("/v1/search", status=500)
        clock = Clock()
        backend = backend_for(tmp_path, sidecar, clock)
        for _ in range(5):
            backend.search_candidates(request())
        clock.advance(10.5)
        assert backend.search_candidates(request()).stop_reason == "unavailable"
        # Now the sidecar recovers: half-open probe succeeds and closes.
        sidecar.reset()
        sidecar.hit("song", "s1", library=1)
        clock.advance(25)
        recovered = backend.search_candidates(request())
        assert [hit.entity_id for hit in recovered.hits] == ["s1"]
        mark = len(sidecar.frames)
        again = backend.search_candidates(request())
        assert [hit.entity_id for hit in again.hits] == ["s1"]
        assert sidecar.frames[mark:] and all(
            frame.target == "/v1/search" or frame.target == "/v1/acquire"
            for frame in sidecar.frames[mark:])
        assert "/readyz" not in {frame.target for frame in sidecar.frames[mark:]}


async def test_open_breaker_degrades_the_native_entry_to_baseline(tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    upstream = Upstream(World())
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.fail("/v1/search", status=500)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            for _ in range(6):
                response = await client.get("/api/song", params={
                    "title": "晴天", "library_id": "1", "_start": "0", "_end": "2"})
                assert response.status_code == 200
                assert [row["id"] for row in response.json()] == ["baseline-song"]
            mark = len(sidecar.frames)
            await client.get("/api/song", params={
                "title": "晴天", "library_id": "1", "_start": "0", "_end": "2"})
            fresh = [frame.target for frame in sidecar.frames[mark:]]
            assert "/v1/search" not in fresh and "/v1/acquire" not in fresh, \
                "an open breaker must not keep querying"
