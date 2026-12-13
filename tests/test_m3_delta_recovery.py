"""T-10 generation consistency, crash recovery and measured visibility gates.

Shared fixtures are loaded by file path (tests is not an importable package).
The optional apply_delta on_phase callback runs at transaction boundaries named
below; raising BaseException simulates abrupt termination, not normal recovery.
Delta metrics accept round samples, including explicit timeout/reconciliation
outcomes, and use nearest-rank P95. Measurements start before scan and end only
when probe_visible confirms keys through actual new-snapshot ID search.
validate_manifest returns a decision (compatible, full_rebuild_required,
reuse_old_generation, old_generation_usable, reason), preserving old files while
disabling serving on mismatch. evaluate_delta_latency returns a JSON report with
rounds/p95_s/timeouts/reconciliations/poll_wait_s/passed; fewer than 30 is no pass.
"""

import asyncio
import math
import runpy
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Event

import pytest


def helpers():
    return runpy.run_path(str(Path(__file__).with_name("test_m3_delta_db.py")))


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [
    ("instance_uuid", "other-instance"), ("canonical_url", "https://other.test"),
    ("db_file", "other-inode"), ("source_key", "other-source"),
    ("libraries", [1]), ("schema", "other-schema"),
    ("id_generation", "reused-ids"), ("normalizer", "other-normalizer"),
])
async def test_manifest_mismatch_disables_old_generation_and_requires_independent_build(
        tmp_path, field, value):
    from app.catalog_delta import validate_manifest

    h = helpers()
    source, writer = h["make_source"](tmp_path)
    try:
        backend, cp = await h["build"](tmp_path, source)
        proof = {**cp["proof"], "instance_uuid": "instance-a",
                 "canonical_url": "http://delta.test", "id_generation": "id-1"}
        result = validate_manifest(backend, proof, {**proof, field: value})
        assert not result.compatible and result.full_rebuild_required
        assert result.reuse_old_generation is False
        assert result.reason
        # Refusal must not destroy the previous validated catalog for forensic recovery.
        assert backend.active_manifest().generation_id == cp["generation"]
        assert result.old_generation_usable is False
        assert not h["ids"](backend, "旧日星辰"), "mismatched source must not serve old IDs"
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_apply_delta_generation_cas_refuses_stale_writer_without_side_effects(tmp_path):
    from app.catalog_delta import GenerationConflict, apply_delta

    h = helpers()
    source, writer = h["make_source"](tmp_path)
    try:
        backend, cp = await h["build"](tmp_path, source)
        with pytest.raises(GenerationConflict):
            apply_delta(backend, h["delta_for"](backend, cp), "stale-generation")
        assert backend.active_manifest().generation_id == cp["generation"]
        assert h["ids"](backend, "旧日星辰") == {"s00000"}
        assert not h["ids"](backend, "晴天")
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_single_writer_race_has_exactly_one_winner(tmp_path):
    from app.catalog_delta import GenerationConflict, apply_delta

    h = helpers()
    source, writer = h["make_source"](tmp_path)
    try:
        backend, cp = await h["build"](tmp_path, source)
        gate = Event()
        def write(title):
            gate.wait(5)
            try:
                return apply_delta(backend, h["delta_for"](backend, cp, title=title),
                                   cp["generation"])
            except GenerationConflict:
                return None
        with ThreadPoolExecutor(max_workers=2) as pool:
            a, b = pool.submit(write, "晴天"), pool.submit(write, "江南")
            gate.set()
            results = [a.result(timeout=10), b.result(timeout=10)]
        assert sum(result is not None for result in results) == 1
        assert bool(h["ids"](backend, "晴天")) != bool(h["ids"](backend, "江南"))
    finally:
        writer.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["unstable_inventory", "closure_limit"])
async def test_incomplete_or_large_closure_keeps_watermark_and_old_revision(tmp_path, reason):
    from app.catalog_delta import apply_delta

    h = helpers()
    source, writer = h["make_source"](tmp_path)
    try:
        backend, cp = await h["build"](tmp_path, source)
        delta = replace(h["delta_for"](backend, cp), complete=False,
                        watermark={**cp, "full_rebuild_required": True, "reason": reason})
        result = apply_delta(backend, delta, cp["generation"])
        assert result["updated_at"] == cp["updated_at"]
        assert result["revision"] == cp["revision"]
        assert result["full_rebuild_required"]
        assert h["ids"](backend, "旧日星辰") and not h["ids"](backend, "晴天")
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_reader_pins_snapshot_cache_revision_and_sees_no_half_batch(tmp_path):
    from app.catalog_delta import apply_delta, probe_visible

    from app.catalog_models import EntityRef, SearchRequest, SongProjection

    h = helpers()
    source, writer = h["make_source"](tmp_path)
    try:
        backend, cp = await h["build"](tmp_path, source)
        delta = h["delta_for"](backend, cp)
        delta = replace(delta, upserts=delta.upserts + (
            SongProjection("s00001", "江南", "周杰伦", "旧专辑", 1, album_id="a1"),))
        entered, release = Event(), Event()
        def pause(phase):
            if phase == "before_commit":
                entered.set()
                assert release.wait(5)
        with backend.read_lease() as pinned, ThreadPoolExecutor(max_workers=1) as pool:
            assert pinned.search_candidates(SearchRequest("旧日星辰", kind="song")).hits
            old_revision = pinned.revision
            future = pool.submit(apply_delta, backend, delta, cp["generation"], on_phase=pause)
            try:
                assert entered.wait(5)
                assert not h["ids"](backend, "晴天")
                assert not h["ids"](backend, "江南")
            finally:
                release.set()
            result = future.result(timeout=10)
            assert pinned.revision == old_revision == cp["revision"]
            assert pinned.search_candidates(SearchRequest("旧日星辰", kind="song")).hits
            assert not pinned.search_candidates(SearchRequest("晴天", kind="song")).hits
            assert result["revision"] != pinned.revision
        assert h["ids"](backend, "晴天") == {"s00000"}
        assert h["ids"](backend, "江南") == {"s00001"}
        assert probe_visible(backend, (EntityRef("song", "s00000"),), result["revision"])
        assert not probe_visible(backend, (EntityRef("song", "s00000"),), cp["revision"])
        assert backend.rollback_generation().verified
        assert h["ids"](backend, "旧日星辰") == {"s00000"}
    finally:
        writer.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["after_upserts", "before_commit", "before_pointer"])
async def test_crash_replay_atomic_and_confirmed_deletions_never_resurrect(tmp_path, phase):
    from app.catalog_delta import apply_delta, recover_delta

    from app.sqlite_backend import SQLiteSearchBackend

    class PowerLoss(BaseException):
        pass

    h = helpers()
    source, writer = h["make_source"](tmp_path)
    try:
        backend, cp = await h["build"](tmp_path, source)
        backend.mark_deleted("song", "s00001")
        delta = h["delta_for"](backend, cp)
        def crash(current):
            if current == phase:
                raise PowerLoss
        with pytest.raises(PowerLoss):
            apply_delta(backend, delta, cp["generation"], on_phase=crash)
        reopened = SQLiteSearchBackend(backend.directory, backend.source_identity,
                                      index_path=tmp_path / "index.db")
        recover_delta(reopened)
        assert not h["ids"](reopened, "晴天"), "unpublished batches must remain invisible"
        assert h["ids"](reopened, "旧日星辰") == {"s00000"}
        assert not h["ids"](reopened, "远山回声")
        result = apply_delta(reopened, delta, cp["generation"])
        replay = apply_delta(reopened, delta, result["generation"])
        assert replay["revision"] == result["revision"]
        assert h["ids"](reopened, "晴天") == {"s00000"}
        assert not h["ids"](reopened, "远山回声")
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_integrity_validation_precedes_pointer_and_preserves_verified_previous(tmp_path):
    from app.catalog_delta import apply_delta

    from app.catalog_models import ArtistEdge

    h = helpers()
    source, writer = h["make_source"](tmp_path)
    try:
        backend, cp = await h["build"](tmp_path, source)
        delta = replace(h["delta_for"](backend, cp), edges=(
            ArtistEdge("nonexistent", "s00000", "song", "main", 1),))
        with pytest.raises((ValueError, RuntimeError)):
            apply_delta(backend, delta, cp["generation"])
        assert backend.active_manifest().verified
        assert backend.active_manifest().generation_id == cp["generation"]
        assert not h["ids"](backend, "晴天")
    finally:
        writer.close()


def test_metrics_nearest_rank_p95_includes_timeouts_and_reconciliation():
    from app.catalog_delta import evaluate_delta_latency

    samples = [{"elapsed_s": n, "size": 1000, "outcome": "visible", "poll_wait_s": 2}
               for n in range(1, 31)]
    samples[-1] = {**samples[-1], "outcome": "timeout"}
    samples[-2] = {**samples[-2], "outcome": "reconciliation"}
    report = evaluate_delta_latency("db", samples)
    assert report["rounds"] == 30 and report["p95_s"] == 29
    assert report["timeouts"] == 1 and report["reconciliations"] == 1
    assert report["poll_wait_s"] == 60
    assert not report["passed"]


@pytest.mark.parametrize("source,limit,size", [("db", 10, 1000), ("api", 60, 100)])
def test_latency_threshold_boundary_and_insufficient_sample_rejection(source, limit, size):
    from app.catalog_delta import evaluate_delta_latency

    samples = [{"elapsed_s": limit, "size": size, "outcome": "visible", "poll_wait_s": 0}
               for _ in range(30)]
    assert evaluate_delta_latency(source, samples)["passed"]
    slow = [dict(sample, elapsed_s=limit + 0.001) for sample in samples]
    assert not evaluate_delta_latency(source, slow)["passed"]
    assert not evaluate_delta_latency(source, samples[:3])["passed"]
    # API has a per-round bound: one timeout must not hide below a P95 quantile.
    samples[-1] = dict(samples[-1], elapsed_s=limit + 1, outcome="timeout")
    assert not evaluate_delta_latency(source, samples)["passed"]


@pytest.mark.asyncio
async def test_db_thirty_round_start_to_actual_search_visibility_including_boundary(tmp_path):
    from app.catalog_delta import apply_delta, evaluate_delta_latency, probe_visible, scan_delta

    from app.catalog_models import EntityRef

    h = helpers()
    source, writer = h["make_source"](tmp_path, 1000)
    try:
        backend, cp = await h["build"](tmp_path, source)
        samples = []
        for round_no in range(30):
            size = (1, 999, 1000)[round_no % 3]
            title = f"可见曲{round_no}"
            stamp = f"2026-12-01T12:{round_no + 1:02d}:00Z"
            writer.execute("UPDATE media_file SET title=?,updated_at=? WHERE id<?",
                           (title, stamp, f"s{size:05d}"))
            writer.commit()
            started = time.monotonic()
            delta = await scan_delta(source, cp, started + 10)
            cp = apply_delta(backend, delta, cp["generation"])
            assert probe_visible(backend, (EntityRef("song", "s00000"),), cp["revision"])
            assert "s00000" in h["ids"](backend, title)
            samples.append({"elapsed_s": time.monotonic() - started, "size": size,
                            "outcome": "visible", "poll_wait_s": 0})
        report = evaluate_delta_latency("db", samples)
        assert report["rounds"] == 30 and report["p95_s"] <= 10 and report["passed"]
        assert report["p95_s"] == sorted(s["elapsed_s"] for s in samples)[math.ceil(.95 * 30)-1]
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_api_thirty_rounds_clock_counts_scan_through_new_snapshot_probe(tmp_path):
    import httpx
    from app.catalog_delta import apply_delta, evaluate_delta_latency, probe_visible, scan_delta

    from app.catalog_models import EntityRef
    from app.sync_sources import NavidromeApiSyncSource

    h = helpers()
    api_h = runpy.run_path(str(Path(__file__).with_name("test_m3_delta_api.py")))
    clock = api_h["Clock"]()
    api = api_h["Api"]([api_h["song"](i, h["STAMP"]) for i in range(100)], clock)
    samples = []
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as client:
        upstream = NavidromeApiSyncSource("http://delta.test", "delta-reader", "sync-only",
                                         client=client, page_size=250)
        # Build an actual API generation with its authoritative totals and proof.
        backend, cp = await h["build"](tmp_path, upstream)
        for round_no in range(30):
            size = (1, 99, 100)[round_no % 3]
            stamp = f"2026-12-01T12:{round_no + 1:02d}:00Z"
            api.rows = [dict(row, updatedAt=stamp, title=f"新曲{round_no}")
                        if int(row["id"][1:]) < size else row for row in api.rows]
            api.rows.sort(key=lambda row: (row["updatedAt"], row["id"]), reverse=True)
            started, clock_started = time.monotonic(), clock()
            delta = await scan_delta(upstream, cp, clock_started + 60,
                                     clock=clock, sleep=clock.sleep)
            cp = apply_delta(backend, delta, cp["generation"])
            assert probe_visible(backend, (EntityRef("song", "s00000"),), cp["revision"])
            assert "s00000" in h["ids"](backend, f"新曲{round_no}")
            samples.append({"elapsed_s": time.monotonic()-started+clock()-clock_started, "size": size,
                            "outcome": "visible", "poll_wait_s": 0})
            await asyncio.sleep(0)
    report = evaluate_delta_latency("api", samples)
    assert report["rounds"] == 30 and report["passed"]
    assert all(sample["elapsed_s"] <= 60 for sample in samples)


@pytest.mark.asyncio
async def test_source_missing_delta_is_durable_before_rollback(tmp_path):
    from app.catalog_delta import apply_delta, scan_delta
    from app.sqlite_backend import SQLiteSearchBackend

    h = helpers()
    source, writer = h["make_source"](tmp_path)
    try:
        backend, cp = await h["build"](tmp_path, source)
        assert h["ids"](backend, "旧日星辰") == {"s00000"}
        writer.execute("UPDATE media_file SET missing=1,updated_at=? WHERE id='s00000'", (h["NEW"],))
        writer.commit()
        delta = await scan_delta(source, cp, time.monotonic() + 10)
        assert delta.complete and not delta.tombstones
        assert [(record.song_id, record.missing) for record in delta.upserts] == [("s00000", True)]
        result = apply_delta(backend, delta, cp["generation"])
        assert result["generation"] != cp["generation"]
        assert result["updated_at"] == h["NEW"]

        reopened = SQLiteSearchBackend(backend.directory, backend.source_identity,
                                      index_path=tmp_path / "index.db")
        assert not h["ids"](reopened, "旧日星辰")
        with reopened.read_lease() as lease:
            persisted_epoch = lease.deletion("song", "s00000")
        previous = reopened.rollback_generation()
        assert previous.verified and previous.generation_id == cp["generation"]
        assert not h["ids"](reopened, "旧日星辰"), "rollback revived a source-confirmed deletion"
        assert h["ids"](reopened, "远山回声") == {"s00001"}
        assert persisted_epoch is not None, "publication must persist source deletion evidence"
    finally:
        writer.close()
