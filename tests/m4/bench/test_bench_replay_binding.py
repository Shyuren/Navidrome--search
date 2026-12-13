"""Locked T-19 dual-backend binding for ``scripts/m2_replay.py``.

Frozen contract
---------------
The replay scorer stays catalog-agnostic and gains two adapters that must be
bound before a blind A/B run::

    ADAPTERS = {"sqlite": ..., "tantivy_sidecar": ...}
    build_adapter(backend, config) -> adapter
    adapter.binding() -> dict
    verify_binding(first, second) -> None   # raises ValueError on mismatch

``build_adapter`` only freezes the binding metadata and never opens the
catalog, so a test can bind without a database. ``binding()`` is public and
carries exactly: ``backend``, ``source_hash``, ``snapshot_hash``,
``watermark``, ``deletion_epoch``, ``generation``, ``scope``,
``ai_enabled`` and ``warmup_seconds``.

Both adapters must bind the same source hash, logical watermark, deletion
epoch, snapshot hash and scope, with a per-backend generation mapping entry.
Config is ``{source_hash, snapshot_hash, watermark, deletion_epoch,
generation_map: {backend: generation}, scope, ai: false, warmup: 0}`` plus an
optional relative ``catalog`` path. An unknown backend, a missing generation
mapping, ``ai: true`` or a non-zero warmup is rejected: the blind A/B run is
never allowed to enable AI or to warm a backend with queries that the other
backend never saw. ``verify_binding`` rejects any divergence in the shared
fields, because a mismatched deletion epoch or watermark silently invalidates
every per-case difference in the report.
"""

from __future__ import annotations

import copy

import pytest
from bench_support import assert_public

SOURCE = "a" * 64
SNAPSHOT = "b" * 64


def replay_module():
    import importlib

    return importlib.import_module("scripts.m2_replay")


def config(**overrides):
    value = {
        "source_hash": SOURCE,
        "snapshot_hash": SNAPSHOT,
        "watermark": 42,
        "deletion_epoch": 3,
        "generation_map": {"sqlite": "gen-sqlite", "tantivy_sidecar": "gen-sidecar"},
        "scope": [1, 2],
        "ai": False,
        "warmup": 0,
        "catalog": "catalog.db",
    }
    value.update(overrides)
    return value


def adapter(backend, **overrides):
    return replay_module().build_adapter(backend, config(**overrides))


def test_replay_exposes_both_frozen_backends():
    adapters = replay_module().ADAPTERS
    assert {"sqlite", "tantivy_sidecar"} <= set(adapters)


def test_two_adapters_bind_the_same_snapshot_scope_and_deletion_epoch():
    module = replay_module()
    sqlite = adapter("sqlite")
    sidecar = adapter("tantivy_sidecar")
    module.verify_binding(sqlite, sidecar)

    left, right = sqlite.binding(), sidecar.binding()
    assert left["backend"] == "sqlite"
    assert right["backend"] == "tantivy_sidecar"
    for key in ("source_hash", "snapshot_hash", "watermark", "deletion_epoch", "scope"):
        assert left[key] == right[key], key
    assert left["source_hash"] == SOURCE
    assert left["snapshot_hash"] == SNAPSHOT
    assert left["watermark"] == 42
    assert left["deletion_epoch"] == 3
    assert left["scope"] == [1, 2]
    assert left["generation"] == "gen-sqlite"
    assert right["generation"] == "gen-sidecar"
    assert left["ai_enabled"] is False and right["ai_enabled"] is False
    assert left["warmup_seconds"] == 0 and right["warmup_seconds"] == 0
    assert_public(left)
    assert_public(right)


@pytest.mark.parametrize("field,value", [
    ("source_hash", "c" * 64),
    ("snapshot_hash", "d" * 64),
    ("watermark", 43),
    ("deletion_epoch", 4),
    ("scope", [1]),
])
def test_binding_rejects_any_divergence(field, value):
    module = replay_module()
    broken = adapter("tantivy_sidecar", **{field: value})
    with pytest.raises(ValueError):
        module.verify_binding(adapter("sqlite"), broken)


def test_binding_requires_one_generation_per_backend():
    module = replay_module()
    mapping = copy.deepcopy(config()["generation_map"])
    del mapping["tantivy_sidecar"]
    with pytest.raises(ValueError):
        module.build_adapter("tantivy_sidecar", config(generation_map=mapping))


def test_binding_rejects_unknown_backend():
    with pytest.raises(ValueError):
        adapter("mysql")


def test_binding_refuses_ai_and_warmup_pollution():
    with pytest.raises(ValueError):
        adapter("sqlite", ai=True)
    with pytest.raises(ValueError):
        adapter("sqlite", warmup=50)


def test_binding_does_not_open_the_catalog():
    # No catalog exists at this relative path; binding is metadata only.
    module = replay_module()
    first = module.build_adapter("sqlite", config(catalog="absent/catalog.db"))
    second = module.build_adapter("tantivy_sidecar", config(catalog="absent/catalog.db"))
    module.verify_binding(first, second)
