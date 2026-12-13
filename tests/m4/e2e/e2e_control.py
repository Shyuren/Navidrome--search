"""Helpers for the frozen ``app.m4_control`` coordinator surface (T-18).

The module is not imported at collection time: every test calls
:func:`control_module` from inside its own body so ``pytest --collect-only``
stays green until T-18 lands.
"""

import importlib
import json
import os
import sqlite3
import time
from pathlib import Path

BROADCAST_KEYS = {"epoch", "backend", "generation", "watermark", "lag_ms", "healthy"}
BACKENDS = {"sqlite", "tantivy_sidecar"}


def control_module():
    return importlib.import_module("app.m4_control")


def edge_fixtures():
    """Load the T-17 Navidrome 0.64.2 double without a package import."""
    import sys

    path = Path(__file__).resolve().parents[1] / "edge"
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))
    return importlib.import_module("edge_world")


class Clock:
    """Deterministic monotonic clock shared by the coordinator and workers."""

    def __init__(self, now=1000.0):
        self.now = float(now)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += float(seconds)
        return self.now

    def rewind(self, seconds):
        self.now -= float(seconds)
        return self.now


def write_config(path, backend, *, extra=""):
    """Atomically replace the controlled config file (SEARCH_BACKEND=...)."""
    path = Path(path)
    staging = path.with_name(path.name + ".staging")
    staging.write_text(f"SEARCH_BACKEND={backend}\n{extra}", encoding="utf-8")
    os.replace(staging, path)
    return path


def ai_settings(tmp_path, **overrides):
    from app.config import Settings

    values = {
        "m3_ai_enabled": True,
        "ai_alias_cache_path": str(Path(tmp_path) / "ai_alias_cache.db"),
        "index_db_path": str(Path(tmp_path) / "index.db"),
    }
    values.update(overrides)
    return Settings(**values)


def deletion_files(tmp_path):
    """A WAL family that must never be silently ignored or partially removed."""
    root = Path(tmp_path)
    root.mkdir(parents=True, exist_ok=True)
    db = root / "deletions.db"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS deleted(kind TEXT,id TEXT,seq INTEGER)")
        conn.execute("INSERT INTO deleted VALUES('song','s-dead',1)")
    (root / "deletions.db-wal").write_bytes(b"frozen-wal")
    (root / "deletions.db-shm").write_bytes(b"frozen-shm")
    return root


def failing_connect(error):
    """A ``sqlite3.connect`` replacement that fails like a read-only/IO error."""

    def connect(*_args, **_kwargs):
        raise error

    return connect


def wait_until(predicate, *, timeout=5.0, interval=0.01, message="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {message}")


def snapshot_types(snapshot, control):
    """Assert the frozen broadcast shape and the integer ``u`` scalar types."""
    assert set(snapshot) == BROADCAST_KEYS, sorted(snapshot)
    assert type(snapshot["epoch"]) is int and snapshot["epoch"] >= 0
    assert snapshot["backend"] in BACKENDS
    assert snapshot["generation"] is None or isinstance(snapshot["generation"], str)
    assert type(snapshot["watermark"]) is int and snapshot["watermark"] >= 0
    assert type(snapshot["lag_ms"]) is int and snapshot["lag_ms"] >= 0
    assert type(snapshot["healthy"]) is bool
    assert snapshot["epoch"] == control.epoch
    return snapshot


def json_roundtrip(value):
    return json.loads(json.dumps(value, ensure_ascii=False))
