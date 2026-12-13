"""Locked M4 T-16 SQLite shadow replication and ``rollback_ready`` proof.

Frozen contract
---------------
``app.m4_sync.shadow`` reuses the M3 delta path (``apply_catalog_delta`` and
``recover_catalog_deltas``) and records the physical ``(generation, revision)``
of every applied delta against its logical seq, so a hot spare can be replayed
and compared.

``rollback_ready`` is true only when both the Sidecar watermark and the SQLite
shadow have the same contiguous seq, source key, deletion epoch and projection
digest, and the mapping resolves that exact physical pair. A lagging shadow
never allows new traffic to upgrade, and the strict cut only commits the
common durable prefix: ``committed_prefix`` never exceeds it and drops to 0
when the sources, deletion epoch or digest disagree. The deletion fence wins:
an advanced deletion epoch removes readiness even for equal seqs.

Frozen surface::

    Watermark(generation, revision, seq, source_key, deletion_epoch, digest)
    ShadowMapping(path).record(generation, revision, seq)
    ShadowMapping.logical(generation, revision) -> int | None
    ShadowMapping.physical(seq) -> (generation, revision) | None
    ShadowMapping.contiguous()  # each generation's seqs run without a gap
    apply(writer, delta, expected_generation, *, mapping, seq) -> checkpoint
    recover(writer, *, mapping) -> checkpoint
    common_prefix(sidecar, replica) -> int
    committed_prefix(sidecar, replica, requested) -> int
    rollback_ready(sidecar, replica, *, mapping) -> bool
    upgrade_allowed(sidecar, replica, *, mapping) -> bool
"""

import sqlite3

import pytest


def shadow_module():
    import importlib

    return importlib.import_module("app.m4_sync.shadow")


def digest(char="a"):
    return char * 64


def watermark(module, *, generation="g1", revision=2, seq=5, source_key="src",
              deletion_epoch=3, value=None):
    return module.Watermark(generation, revision, seq, source_key, deletion_epoch,
                            value or digest())


class Writer:
    """Minimal M3 delta writer double that counts the replayed calls."""

    def __init__(self, revision=0, *, error=None, checkpoint=True):
        self.revision = revision
        self.error = error
        self.checkpoint = checkpoint
        self.applied = []
        self.recovered = 0

    def apply_catalog_delta(self, delta, expected_generation, *, on_phase=None):
        self.applied.append((delta, expected_generation))
        if self.error is not None:
            raise self.error
        self.revision += 1
        return self.delta_checkpoint()

    def delta_checkpoint(self):
        if not self.checkpoint:
            return {}
        return {"revision": self.revision, "updated_at": "2026-12-13T04:05:06.1Z"}

    def recover_catalog_deltas(self):
        if self.error is not None:
            raise self.error
        self.recovered += 1


def mapping(tmp_path, *rows, name="shadow-map.json"):
    module = shadow_module()
    store = module.ShadowMapping(tmp_path / name)
    for generation, revision, seq in rows:
        store.record(generation, revision, seq)
    return store


def test_apply_records_the_physical_logical_mapping(tmp_path):
    shadow = shadow_module()
    store = mapping(tmp_path)
    writer = Writer(revision=7)
    delta = object()
    checkpoint = shadow.apply(writer, delta, "g1", mapping=store, seq=11)
    assert writer.applied == [(delta, "g1")]
    assert checkpoint["revision"] == 8
    assert store.logical("g1", 8) == 11
    assert store.physical(11) == ("g1", 8)
    assert shadow.ShadowMapping(tmp_path / "shadow-map.json").logical("g1", 8) == 11


def test_shadow_failures_are_unavailable_not_silent(tmp_path):
    shadow = shadow_module()
    store = mapping(tmp_path)
    with pytest.raises(shadow.ShadowUnavailable):
        shadow.apply(Writer(error=sqlite3.DatabaseError("shadow")), object(), "g1",
                     mapping=store, seq=1)
    with pytest.raises(shadow.ShadowUnavailable):
        shadow.recover(Writer(error=sqlite3.DatabaseError("shadow")), mapping=store)
    with pytest.raises(shadow.ShadowMismatch):
        shadow.apply(Writer(checkpoint=False), object(), "g1", mapping=store, seq=2)


def test_recover_replays_the_m3_recovery_once(tmp_path):
    shadow = shadow_module()
    store = mapping(tmp_path, ("g1", 4, 9))
    writer = Writer(revision=4)
    checkpoint = shadow.recover(writer, mapping=store)
    assert writer.recovered == 1
    assert checkpoint["revision"] == 4
    assert store.logical("g1", 4) == 9


def test_aligned_watermarks_are_rollback_ready(tmp_path):
    shadow = shadow_module()
    store = mapping(tmp_path, ("g1", 3, 5), ("g2", 3, 5), ("g1", 2, 4), ("g2", 2, 4))
    sidecar = watermark(shadow, revision=3)
    replica = watermark(shadow, generation="g2", revision=3)
    assert shadow.common_prefix(sidecar, replica) == 5
    assert shadow.committed_prefix(sidecar, replica, 100) == 5
    assert shadow.rollback_ready(sidecar, replica, mapping=store) is True
    assert shadow.upgrade_allowed(sidecar, replica, mapping=store) is True


def test_lagging_shadow_blocks_upgrade_and_caps_the_cut(tmp_path):
    shadow = shadow_module()
    store = mapping(tmp_path, ("g1", 5, 9), ("g2", 2, 4))
    sidecar = watermark(shadow, seq=9, revision=5)
    replica = watermark(shadow, generation="g2", seq=4, revision=2)
    assert shadow.common_prefix(sidecar, replica) == 4
    assert shadow.committed_prefix(sidecar, replica, 9) == 4
    assert shadow.rollback_ready(sidecar, replica, mapping=store) is False
    assert shadow.upgrade_allowed(sidecar, replica, mapping=store) is False


def test_source_epoch_digest_and_mapping_disagreements_are_never_ready(tmp_path):
    shadow = shadow_module()
    store = mapping(tmp_path, ("g1", 2, 5), ("g2", 2, 5))
    replica = watermark(shadow, generation="g2")
    assert shadow.rollback_ready(watermark(shadow), replica, mapping=store) is True

    for replica_change in (
        {"source_key": "other"},
        {"deletion_epoch": 4},
        {"value": digest("b")},
    ):
        changed = watermark(shadow, generation="g2", **replica_change)
        assert shadow.rollback_ready(watermark(shadow), changed, mapping=store) is False
        assert shadow.committed_prefix(watermark(shadow), changed, 5) == 0

    lagging = watermark(shadow, generation="g2", seq=4, revision=1)
    assert shadow.rollback_ready(watermark(shadow), lagging, mapping=store) is False
    assert shadow.committed_prefix(watermark(shadow), lagging, 5) == 4

    empty = shadow.ShadowMapping(tmp_path / "empty-map.json")
    assert shadow.rollback_ready(watermark(shadow), replica, mapping=empty) is False

    gapped = mapping(tmp_path, ("g1", 2, 5), ("g1", 3, 7), name="gapped-map.json")
    assert gapped.contiguous() is False
    assert shadow.rollback_ready(watermark(shadow), replica, mapping=gapped) is False


def test_deletion_fence_wins_over_an_aligned_watermark(tmp_path):
    shadow = shadow_module()
    store = mapping(tmp_path, ("g1", 2, 5), ("g2", 2, 5))
    sidecar = watermark(shadow)
    replica = watermark(shadow, generation="g2")
    assert shadow.rollback_ready(sidecar, replica, mapping=store) is True
    fenced = watermark(shadow, generation="g2", deletion_epoch=4)
    assert shadow.rollback_ready(sidecar, fenced, mapping=store) is False
    assert shadow.committed_prefix(sidecar, fenced, 5) == 0
