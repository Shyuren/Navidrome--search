"""Locked M4 T-16 cross-generation deletion fence and no-resurrection rules.

Frozen contract
---------------
``app.m4_sync.fence`` owns ``deletions.db`` for the source, not for a single
generation. Confirming a delete requires the publish exclusive lock, writes a
source-level ``(kind, entity_id, instance_key, seq)`` tombstone in one durable
transaction and bumps the deletion epoch.

* Every generation immediately filters the tombstone: ``deleted`` is true
  source-wide, ``visible`` is false for any generation, and the state survives
  reopening the store.
* Re-adding the same ID with the same ``instance_key`` is refused
  (``allow_reappearance`` false); only a new source instance can prove a
  re-add.
* A historical rollback replays the tombstones under the publish lock, stamps
  them with the new seq and bumps the epoch, so the rolled-back generation has
  zero resurrection.
* A missing, corrupt or differently-sourced store is fail-closed
  (``TombstoneUnavailable``). An empty store is never auto-created and a
  foreign store is never wiped or ignored.
"""

import pytest

 
def fence_module():
    import importlib

    return importlib.import_module("app.m4_sync.fence")


def open_store(tmp_path, *, create=True, source_key="src-a"):
    fence = fence_module()
    return fence.TombstoneStore(tmp_path, index_identity="idx", source_key=source_key,
                                create=create)


def test_confirm_requires_the_publish_exclusive_lock(tmp_path):
    fence = fence_module()
    store = open_store(tmp_path)
    lock = fence.PublishLock(tmp_path)
    with pytest.raises(fence.PublishLockRequired):
        store.confirm(lock=lock, kind="song", entity_id="s1",
                      instance_key="inst", seq=4)
    assert store.tombstones() == () and store.epoch == 0

    with lock:
        assert lock.held is True
        tombstone = store.confirm(lock=lock, kind="song", entity_id="s1",
                                  instance_key="inst", seq=4)
        assert (tombstone.kind, tombstone.entity_id, tombstone.instance_key) == (
            "song", "s1", "inst")
        assert tombstone.seq == 4
        assert store.epoch == 1
    assert lock.held is False


def test_tombstone_filters_every_generation_and_survives_reopen(tmp_path):
    fence = fence_module()
    store = open_store(tmp_path)
    with fence.PublishLock(tmp_path) as lock:
        store.confirm(lock=lock, kind="album", entity_id="a1",
                      instance_key="inst", seq=7)
    assert store.deleted("album", "a1") is True
    assert store.deleted("album", "a2") is False
    assert store.visible("g1", "album", "a1", instance_key="inst") is False
    assert store.visible("g2", "album", "a1", instance_key="inst") is False
    assert store.visible("g1", "album", "a2", instance_key="inst") is True

    reopened = open_store(tmp_path, create=False)
    assert reopened.deleted("album", "a1") is True
    assert reopened.epoch == store.epoch == 1
    assert reopened.tombstones() == store.tombstones()


def test_reappearance_needs_a_new_instance_key(tmp_path):
    fence = fence_module()
    store = open_store(tmp_path)
    lock = fence.PublishLock(tmp_path)
    with lock:
        store.confirm(lock=lock, kind="song", entity_id="s1",
                      instance_key="old-instance", seq=1)
    assert store.allow_reappearance("song", "s1", "old-instance") is False
    assert store.allow_reappearance("song", "s1", "new-instance") is True
    assert store.allow_reappearance("song", "s2", "old-instance") is True


def test_rollback_replay_restamps_deletions_with_a_new_revision(tmp_path):
    fence = fence_module()
    store = open_store(tmp_path)
    lock = fence.PublishLock(tmp_path)
    with lock:
        store.confirm(lock=lock, kind="song", entity_id="s1", instance_key="inst", seq=3)
        store.confirm(lock=lock, kind="artist", entity_id="ar1", instance_key="inst", seq=3)
        epoch = store.epoch
        replayed = store.replay(lock=lock, seq=11)
    assert replayed == 2
    assert store.epoch > epoch
    assert {item.seq for item in store.tombstones()} == {11}
    assert store.deleted("song", "s1") and store.deleted("artist", "ar1")
    assert store.visible("g3", "song", "s1", instance_key="inst") is False


def test_missing_store_is_unready_and_never_auto_created(tmp_path):
    fence = fence_module()
    store = open_store(tmp_path, create=False)
    with pytest.raises(fence.TombstoneUnavailable):
        _ = store.epoch
    with pytest.raises(fence.TombstoneUnavailable):
        store.deleted("song", "s1")
    assert not (tmp_path / "deletions.db").exists()


def test_corrupt_store_is_fail_closed_and_left_in_place(tmp_path):
    fence = fence_module()
    database = tmp_path / "deletions.db"
    damage = b"this is not a sqlite deletion store"
    database.write_bytes(damage)
    store = open_store(tmp_path, create=False)
    with pytest.raises(fence.TombstoneUnavailable):
        store.tombstones()
    with pytest.raises(fence.TombstoneUnavailable):
        _ = store.epoch
    assert database.read_bytes() == damage


def test_source_change_is_unready_without_ignoring_or_wiping_tombstones(tmp_path):
    fence = fence_module()
    store = open_store(tmp_path, source_key="src-a")
    lock = fence.PublishLock(tmp_path)
    with lock:
        store.confirm(lock=lock, kind="song", entity_id="s1",
                      instance_key="inst", seq=5)
    store.close()

    foreign = open_store(tmp_path, create=False, source_key="src-b")
    with pytest.raises(fence.TombstoneUnavailable):
        _ = foreign.epoch
    foreign.close()

    again = open_store(tmp_path, create=False, source_key="src-a")
    assert again.deleted("song", "s1") is True
    assert (tmp_path / "deletions.db").exists()
