"""SQLite discovery dedup cache: leases, unique key, retries and version replay."""

from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import replace

from app.m5_kb.m6_discovery import (
    CacheBusy,
    DiscoveryCache,
    DiscoveryVersions,
    LeaseLost,
    ProviderError,
    make_cache_key,
)
from tests.m6.discovery._helpers import FakeClock

KEY_COLUMNS = (
    "name_digest",
    "layer",
    "provider",
    "rule_version",
    "dict_version",
    "source_version",
    "model",
    "prompt_schema_version",
)


def _versions(**overrides) -> DiscoveryVersions:
    values = {
        "rule_version": "rule-v1",
        "dict_version": "dict-v1",
        "source_version": "source-v1",
        "model": "model-v1",
        "prompt_schema_version": "prompt-v1",
    }
    values.update(overrides)
    return DiscoveryVersions(**values)


def _key(
    name: str = "奥特曼",
    *,
    layer: str = "l2",
    provider: str = "bangumi",
    versions: DiscoveryVersions | None = None,
    model: str | None = None,
    prompt_schema_version: str | None = None,
):
    return make_cache_key(
        name,
        versions or _versions(),
        layer=layer,
        provider=provider,
        model=model,
        prompt_schema_version=prompt_schema_version,
    )


def test_primary_key_contains_all_eight_version_columns(tmp_path):
    path = tmp_path / "discovery.sqlite"
    DiscoveryCache(path)
    with sqlite3.connect(path) as conn:
        rows = conn.execute("PRAGMA table_info(discovery)").fetchall()
    pk_columns = tuple(row[1] for row in sorted(rows, key=lambda row: row[5]) if row[5] > 0)
    assert pk_columns == KEY_COLUMNS
    with sqlite3.connect(path) as conn:
        indexes = conn.execute("PRAGMA index_list(discovery)").fetchall()
    assert any(index[2] == 1 for index in indexes)


def test_terminal_outcomes_are_permanently_deduped(tmp_path):
    for outcome in ("hit", "miss", "candidate", "reject"):
        cache = DiscoveryCache(tmp_path / f"{outcome}.sqlite")
        key = _key()
        calls = []

        def loader():
            calls.append(1)
            return outcome, {"value": outcome}

        first = cache.get_or_fetch(key, loader)
        second = cache.get_or_fetch(key, loader)
        assert first.outcome == outcome and first.from_cache is False
        assert first.payload == {"value": outcome}
        assert second.outcome == outcome and second.from_cache is True
        assert second.payload == {"value": outcome}
        assert len(calls) == 1
        assert cache.count() == 1
        assert cache.claim_lease(key, "late-owner") is False
        cache.close()


def test_network_failure_sets_retry_at_and_is_not_a_negative_record(tmp_path):
    clock = FakeClock(100.0)
    cache = DiscoveryCache(
        tmp_path / "discovery.sqlite",
        clock=clock,
        sleep=clock.sleep,
        retry_after=7.0,
        poll_interval=1.0,
    )
    key = _key()
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) == 1:
            raise ProviderError("network")
        return "hit", [{"ok": True}]

    first = cache.get_or_fetch(key, flaky)
    assert first.outcome == "error"
    assert first.reason == "network"
    assert first.from_cache is False
    assert first.retry_at == 107.0
    row = cache.peek(key)
    assert row["outcome"] == "error"
    assert row["reason"] == "network"
    assert row["retry_at"] == 107.0
    assert row["result_json"] is None

    # Before retry_at the failure is served from cache and no outbound retry happens.
    second = cache.get_or_fetch(key, flaky)
    assert second.outcome == "error"
    assert second.from_cache is True
    assert second.retry_at == 107.0
    assert len(calls) == 1

    # Once retry_at passes the key is retried and becomes a permanent hit.
    clock.sleep(7.5)
    third = cache.get_or_fetch(key, flaky)
    assert third.outcome == "hit"
    assert third.from_cache is False
    assert third.payload == [{"ok": True}]
    assert len(calls) == 2
    row = cache.peek(key)
    assert row["outcome"] == "hit"
    assert row["retry_at"] is None
    assert cache.count() == 1
    cache.close()


def test_provider_retry_after_is_preferred_when_setting_retry_at(tmp_path):
    clock = FakeClock(0.0)
    cache = DiscoveryCache(
        tmp_path / "discovery.sqlite", clock=clock, sleep=clock.sleep, retry_after=5.0
    )
    key = _key()

    def loader():
        raise ProviderError("http_429", retry_after=42.0)

    result = cache.get_or_fetch(key, loader)
    assert result.outcome == "error"
    assert result.reason == "http_429"
    assert result.retry_at == 42.0
    assert cache.peek(key)["retry_at"] == 42.0
    cache.close()


def test_concurrent_requests_are_coalesced_by_lease_and_unique_key(tmp_path):
    cache = DiscoveryCache(
        tmp_path / "discovery.sqlite",
        poll_interval=0.01,
        wait_timeout=10.0,
    )
    key = _key()
    loader_calls = []
    calls_lock = threading.Lock()
    barrier = threading.Barrier(2)
    results = []
    errors = []

    def loader():
        with calls_lock:
            loader_calls.append(1)
        threading.Event().wait(0.05)
        return "candidate", {"wid": "fixture-1"}

    def worker(owner: str):
        try:
            barrier.wait(timeout=5.0)
            results.append(cache.get_or_fetch(key, loader, owner=owner))
        except BaseException as exc:  # pragma: no cover - surfaced by assertion below
            errors.append(exc)

    threads = [
        threading.Thread(target=worker, args=("owner-a",)),
        threading.Thread(target=worker, args=("owner-b",)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)

    assert errors == []
    assert len(results) == 2
    assert len(loader_calls) == 1
    assert sorted(result.from_cache for result in results) == [False, True]
    assert all(result.outcome == "candidate" for result in results)
    assert all(result.payload == {"wid": "fixture-1"} for result in results)
    assert cache.count() == 1
    cache.close()


def test_expired_lease_is_reclaimed_after_process_restart(tmp_path):
    path = tmp_path / "discovery.sqlite"
    now = [100.0]

    def clock() -> float:
        return now[0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    key = _key()

    crashed = DiscoveryCache(path, clock=clock, sleep=sleep, lease_ttl=30.0, poll_interval=1.0)
    assert crashed.claim_lease(key, "crashed-owner") is True
    row = crashed.peek(key)
    assert row["lease_owner"] == "crashed-owner"
    assert row["lease_expires_at"] == 130.0
    assert row["outcome"] is None

    # Simulate a new process running after the lease already expired.
    now[0] = 200.0
    restarted = DiscoveryCache(path, clock=clock, sleep=sleep, lease_ttl=30.0, poll_interval=1.0)
    loader_calls = []

    def loader():
        loader_calls.append(1)
        return "hit", {"restarted": True}

    result = restarted.get_or_fetch(key, loader, owner="new-owner", wait_timeout=0.1)
    assert result.outcome == "hit"
    assert result.from_cache is False
    assert len(loader_calls) == 1
    row = restarted.peek(key)
    assert row["outcome"] == "hit"
    assert row["lease_owner"] is None
    assert row["lease_expires_at"] is None
    crashed.close()
    restarted.close()


def test_waiting_request_times_out_while_lease_is_active(tmp_path):
    now = [50.0]
    cache = DiscoveryCache(
        tmp_path / "discovery.sqlite",
        clock=lambda: now[0],
        sleep=lambda seconds: now.__setitem__(0, now[0] + seconds),
        lease_ttl=60.0,
        poll_interval=1.0,
    )
    key = _key()
    assert cache.claim_lease(key, "holder") is True
    calls = []
    try:
        cache.get_or_fetch(
            key,
            lambda: (calls.append(1), ("hit", {}))[1],
            owner="waiter",
            wait_timeout=3.0,
        )
    except CacheBusy as exc:
        assert str(exc) == "cache_busy"
    else:  # pragma: no cover
        raise AssertionError("expected CacheBusy")
    assert calls == []
    assert cache.peek(key)["lease_owner"] == "holder"
    cache.close()


def test_lost_lease_writer_cannot_overwrite_new_result(tmp_path):
    cache = DiscoveryCache(tmp_path / "discovery.sqlite")
    key = _key()
    assert cache.claim_lease(key, "owner-a") is True
    try:
        cache.complete(key, "owner-b", "hit", {"bad": True})
    except LeaseLost as exc:
        assert str(exc) == "lease_lost"
    else:  # pragma: no cover
        raise AssertionError("expected LeaseLost")

    cache.complete(key, "owner-a", "hit", {"good": True})
    row = cache.peek(key)
    assert row["outcome"] == "hit"
    assert json.loads(row["result_json"]) == {"good": True}
    cache.close()


def test_version_changes_recompute_only_dependent_layers_and_keep_old_rows(tmp_path):
    cache = DiscoveryCache(tmp_path / "discovery.sqlite")
    v1 = _versions()
    v2 = replace(v1, source_version="source-v2")

    old_key = _key(versions=v1)
    new_key = _key(versions=v2)
    assert old_key != new_key

    calls = []

    def load_old():
        calls.append("old")
        return "hit", [{"source": "v1"}]

    def load_new():
        calls.append("new")
        return "hit", [{"source": "v2"}]

    assert cache.get_or_fetch(old_key, load_old).payload == [{"source": "v1"}]
    assert cache.get_or_fetch(new_key, load_new).payload == [{"source": "v2"}]
    assert cache.count() == 2

    # Old version row is retained and replayable without a fetch.
    replay = cache.get_or_fetch(old_key, lambda: (_ for _ in ()).throw(AssertionError("called")))
    assert replay.from_cache is True
    assert replay.payload == [{"source": "v1"}]
    assert json.loads(cache.peek(old_key)["result_json"]) == [{"source": "v1"}]
    assert json.loads(cache.peek(new_key)["result_json"]) == [{"source": "v2"}]
    assert calls == ["old", "new"]

    # L1/L2 keys depend on rule, dict and source versions, not model/prompt versions.
    l1 = _key(layer="l1", provider="l1-rules", versions=v1)
    l1_model_changed = _key(
        layer="l1", provider="l1-rules", versions=replace(v1, model="model-v2", prompt_schema_version="p-v2")
    )
    assert l1 == l1_model_changed
    assert l1 != _key(layer="l1", provider="l1-rules", versions=replace(v1, rule_version="r2"))
    assert l1 != _key(layer="l1", provider="l1-rules", versions=replace(v1, dict_version="d2"))
    assert l1 == _key(layer="l1", provider="l1-rules", versions=replace(v1, source_version="s2"))

    l2 = _key(versions=v1)
    assert l2 != _key(versions=replace(v1, source_version="s2"))
    assert l2 != _key(versions=replace(v1, dict_version="d2"))
    assert l2 == _key(versions=replace(v1, model="model-v2", prompt_schema_version="p-v2"))

    # L3 keys include model and prompt/schema versions.
    l3 = _key(layer="l3", provider="ai", versions=v1, model="model-v1", prompt_schema_version="p-v1")
    assert l3 != _key(
        layer="l3", provider="ai", versions=v1, model="model-v2", prompt_schema_version="p-v1"
    )
    assert l3 != _key(
        layer="l3", provider="ai", versions=v1, model="model-v1", prompt_schema_version="p-v2"
    )
    # L3 proposals do not depend on L2 source data version.
    assert l3 == _key(
        layer="l3",
        provider="ai",
        versions=replace(v1, source_version="source-v2"),
        model="model-v1",
        prompt_schema_version="p-v1",
    )
    cache.close()
