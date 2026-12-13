"""Independent v5 catalog worker and start-to-visible latency runner."""

import argparse
import asyncio
import json
import math
import os
import sqlite3
import time
from contextlib import ExitStack, nullcontext

import httpx

from app.catalog_build import CatalogBuildError, create_builder
from app.catalog_delta import (
    GenerationConflict,
    ScanRefused,
    apply_delta,
    evaluate_delta_latency,
    probe_visible,
    record_ref,
    recover_delta,
    scan_delta,
)
from app.catalog_models import SongProjection
from app.config import Settings
from app.navidrome_db_source import InvalidNavidromeDatabaseError, NavidromeDbSyncSource
from app.sync_sources import NavidromeApiSyncSource


def _source(settings, *, client):
    if settings.navidrome_db_path:
        return NavidromeDbSyncSource(settings.navidrome_db_path, batch_size=settings.sync_page_size)
    user, password = os.getenv("M3_DELTA_API_USER"), os.getenv("M3_DELTA_API_PASSWORD")
    if not user or not user.strip() or not password:
        raise ValueError("Set M3_DELTA_API_USER and M3_DELTA_API_PASSWORD to the dedicated sync account")
    return NavidromeApiSyncSource(settings.navidrome_url, user, password, client=client,
                                 page_size=settings.sync_page_size, dedicated_worker=True)


class _DBWake:
    def __init__(self, source):
        self.source = source
        self.resources = ExitStack()
        self.connection = self.file = self.version = None

    def changed(self):
        file = self.source._file_marker()
        if self.connection is None or file != self.file:
            self.resources.close()
            self.connection = self.resources.enter_context(self.source._connect())
            self.file = file
            self.version = None
        version = self.connection.execute("PRAGMA data_version").fetchone()[0]
        changed = version != self.version
        self.version = version
        return changed


def _write(control, operation, *args):
    with control.write_lock() if control else nullcontext():
        return operation(*args)


async def _round(builder, checkpoint, kind, started, poll_wait):
    deadline = started + (10 if kind == "db" else 60)
    delta = await scan_delta(builder.source, checkpoint, deadline)
    rows = {record_ref(row) for row in delta.upserts if not row.missing}
    absent = {record_ref(row) for row in delta.upserts if row.missing} | set(delta.tombstones)
    size = len({row.song_id for row in delta.upserts if isinstance(row, SongProjection)}
               | {ref.upstream_id for ref in delta.tombstones if ref.kind == "song"})
    try:
        committed = await asyncio.to_thread(apply_delta, builder.backend, delta,
                                            checkpoint["generation"])
    except (GenerationConflict, sqlite3.DatabaseError, ValueError) as exc:
        committed = {**checkpoint, "full_rebuild_required": True, "reason": type(exc).__name__}
    reason = committed.get("reason")
    visible = False
    changed = bool(rows or absent)
    if changed and delta.complete and not committed.get("full_rebuild_required"):
        visible = await asyncio.to_thread(probe_visible, builder.backend, rows,
                                          committed["revision"], absent=absent)
    ended = time.monotonic()
    if reason == "deadline" or ended > deadline and changed:
        outcome = "timeout"
    elif committed.get("full_rebuild_required"):
        outcome = "reconciliation"
    elif changed:
        outcome = "visible" if visible else "timeout"
    else:
        outcome = "idle"
    sample = {"elapsed_s": ended - started, "size": size,
              "outcome": outcome, "poll_wait_s": poll_wait}
    return committed, sample, reason


def _forbidden(error):
    while error is not None:
        if isinstance(error, httpx.HTTPStatusError) and error.response.status_code == 403:
            return True
        if isinstance(error, ScanRefused) and str(error) == "forbidden":
            return True
        error = error.__cause__
    return False


async def run_delta(argv=None, *, source_factory=_source, online_pool=None, control=None):
    """Run with a private client and no allocations when the feature is disabled."""
    enabled = os.getenv("M3_DELTA_ENABLED", "false").strip().lower() or "false"
    if enabled in {"false", "0", "no", "off"}:
        return 0
    if enabled not in {"true", "1", "yes", "on"}:
        raise ValueError("M3_DELTA_ENABLED must be a boolean")
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="Run one poll or required reconciliation")
    mode.add_argument("--rounds", type=int, help="Record a finite number of measured rounds")
    parser.add_argument("--poll-seconds", type=float, default=5)
    args = parser.parse_args(argv)
    if not math.isfinite(args.poll_seconds) or args.poll_seconds <= 0:
        parser.error("--poll-seconds must be positive and finite")
    if args.rounds is not None and args.rounds < 30:
        parser.error("--rounds requires at least 30 samples")
    settings = Settings.from_env()
    if os.getenv("M4_STATE_DIR") and control is None:
        raise RuntimeError("Managed delta requires coordinator ownership")
    if control is not None:
        from dataclasses import replace

        settings = replace(settings, search_backend="sqlite")
    period = min(72, max(24, settings.full_reconcile_hours)) * 3600
    limits = httpx.Limits(max_connections=1, max_keepalive_connections=1)
    async with httpx.AsyncClient(limits=limits, trust_env=False, timeout=30) as client:
        source = source_factory(settings, client=client)
        builder = create_builder(settings, source=source)
        if control is not None:
            builder.backend.publication_lock = control.write_lock
        kind = builder.source_kind
        checkpoint = await asyncio.to_thread(_write, control, recover_delta, builder.backend)
        samples = []
        result = 0
        with ExitStack() as resources:
            wake = _DBWake(source) if isinstance(source, NavidromeDbSyncSource) else None
            if wake is not None:
                resources.callback(wake.resources.close)
                if checkpoint:
                    await builder.probe_identity()
            poll_wait = 0.0
            next_reconciliation = 0.0
            while True:
                started = time.monotonic()
                try:
                    needs_reconcile = (
                        not checkpoint or checkpoint.get("full_rebuild_required")
                        or time.time() - checkpoint.get("last_full_inventory_at", 0) >= period
                    )
                    if needs_reconcile:
                        reason = "reconciliation_pending"
                        if started >= next_reconciliation:
                            # Full traversals consume their own cadence. A source
                            # without a supported delta index cannot trigger one every poll.
                            next_reconciliation = started + 300
                            builder = create_builder(settings, source=source)
                            if control is not None:
                                builder.backend.publication_lock = control.write_lock
                            await builder.build()
                            checkpoint = builder.backend.delta_checkpoint()
                            reason = None
                        sample = {"elapsed_s": time.monotonic() - started, "size": 0,
                                  "outcome": "reconciliation", "poll_wait_s": poll_wait}
                    else:
                        checkpoint, sample, reason = await _round(
                            builder, checkpoint, kind, started, poll_wait)
                except (CatalogBuildError, InvalidNavidromeDatabaseError, OSError) as exc:
                    reason = "forbidden" if _forbidden(exc) else type(exc).__name__
                    checkpoint = {}
                    sample = {"elapsed_s": time.monotonic() - started, "size": 0,
                              "outcome": "reconciliation", "poll_wait_s": poll_wait}
                print(json.dumps({**sample, "source": kind, "reason": reason}, sort_keys=True),
                      flush=True)
                if args.rounds is not None:
                    samples.append(sample)
                if reason == "forbidden":
                    result = 1
                    break
                if args.once or args.rounds is not None and len(samples) >= args.rounds:
                    result = int(sample["outcome"] == "timeout" or reason is not None)
                    break
                waiting = time.monotonic()
                delay = args.poll_seconds if reason is None else max(30, args.poll_seconds)
                if wake is not None and checkpoint and args.rounds is None and reason is None:
                    while time.monotonic() - waiting < min(60, period):
                        await asyncio.sleep(delay)
                        try:
                            if wake.changed():
                                break
                        except (InvalidNavidromeDatabaseError, OSError):
                            break
                else:
                    await asyncio.sleep(delay)
                poll_wait = time.monotonic() - waiting
        if args.rounds is not None:
            report = evaluate_delta_latency(kind, samples)
            print(json.dumps({"source": kind, **report}, sort_keys=True), flush=True)
            result = max(result, int(not report["passed"]))
        return result


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run_delta()))
