"""Locked T-18 E2E: deletions.db WAL failures and mid-publish recovery.

Frozen ``app.m4_control`` surface used here::

    Control.deletions() -> Deletions
    Deletions(directory, *, connect=sqlite3.connect, epoch=0)
    Deletions.epoch -> int
    Deletions.check(refs, *, expected_epoch=None) -> bool   # True = still live
    DeletionUnavailable(RuntimeError)

A read-only database (``SQLITE_READONLY``), an I/O error or an epoch mismatch is
``unavailable``: the call raises, the live ``-wal``/``-shm`` family is left
untouched, and the answer never falls back to a previous generation or to
"not deleted".  Separate real-binary tests kill ``search-sidecar`` between
``begin``/``batch`` and ``publish`` and prove that only the last durable
generation is served after the restart and that a confirmed deletion is still
gone.
"""

import sqlite3

import pytest
from e2e_control import Clock, control_module, deletion_files, failing_connect
from e2e_support import (
    acquire,
    assert_ok,
    begin,
    build_generation,
    call,
    chain_digest,
    check,
    doc,
    key,
    readyz,
    release,
    search,
    send_batch,
)


def deletions_module():
    return control_module()


@pytest.mark.parametrize("message", [
    "attempt to write a readonly database",  # SQLITE_READONLY
    "attempt to write a readonly database: /data/deletions.db",
])
def test_readonly_deletions_family_is_unavailable_and_never_deletes_shm(tmp_path, message):
    module = deletions_module()
    root = deletion_files(tmp_path)
    before = {name: (root / name).read_bytes()
              for name in ("deletions.db", "deletions.db-wal", "deletions.db-shm")}
    owner = module.Deletions(root, connect=failing_connect(sqlite3.OperationalError(message)))
    with pytest.raises(module.DeletionUnavailable):
        owner.check([("song", "s-dead")])
    after = {name: (root / name).read_bytes()
             for name in ("deletions.db", "deletions.db-wal", "deletions.db-shm")}
    assert after == before, "the WAL family must be neither ignored nor partially removed"


def test_io_error_is_unavailable_without_a_stale_fallback(tmp_path):
    module = deletions_module()
    root = deletion_files(tmp_path)
    owner = module.Deletions(
        root, connect=failing_connect(sqlite3.OperationalError("disk I/O error")))
    with pytest.raises(module.DeletionUnavailable):
        owner.check([("song", "s-dead")])
    assert (root / "deletions.db-shm").read_bytes() == b"frozen-shm"
    assert (root / "deletions.db-wal").read_bytes() == b"frozen-wal"


def test_epoch_mismatch_is_unavailable(tmp_path):
    module = deletions_module()
    owner = module.Deletions(deletion_files(tmp_path), epoch=3)
    assert type(owner.epoch) is int
    with pytest.raises(module.DeletionUnavailable):
        owner.check([("song", "s-dead")], expected_epoch=owner.epoch - 1)


def test_control_exposes_the_deletion_owner_and_health_flag(tmp_path):
    from e2e_control import write_config

    module = deletions_module()
    config = write_config(tmp_path / "search.env", "tantivy_sidecar")
    control = module.Control(tmp_path / "state", config_path=config, clock=Clock())
    try:
        owner = control.deletions()
        assert isinstance(owner.epoch, int)
        assert type(control.snapshot()["healthy"]) is bool
    finally:
        control.close()


def test_kill_between_begin_and_batch_never_serves_a_partial_generation(sidecar):
    killed = "gen" + "a" * 16
    begin(sidecar, killed)
    sidecar.kill()
    sidecar.restart()

    assert readyz(sidecar)["ready"] is False, "no generation may be served yet"
    assert call(sidecar.query_path, "/v1/acquire", gen=killed).status == 409, \
        "an empty, interrupted generation can never be leased"

    # Recovery: a clean generation publishes and becomes the ready one.
    rows = [doc("song", "s1", name="晴天")]
    gen = "gen" + "c" * 16
    tx = begin(sidecar, gen)
    digest = send_batch(sidecar, tx, 0, rows)
    published = assert_ok(call(
        sidecar.admin_path, "/v1/publish", admin=True, tx=tx, parent=None,
        through=0, counts=[1, 0, 0], digest=chain_digest([digest])))
    assert published["gen"] == gen
    state = readyz(sidecar)
    assert state["ready"] is True and state["gen"] == gen


def test_kill_after_publish_keeps_the_generation_and_a_confirmed_deletion(sidecar):
    rows = [doc("song", "s1", name="晴天"), doc("song", "s2", name="龙卷风")]
    gen1, _tx1, _hashes, published = build_generation(sidecar, rows, counts=(2, 0, 0))
    base = published["visible"]

    # Delta targets the published active generation at its current rev; its
    # first event is the durable watermark plus one.
    seq = base + 1
    lease1 = acquire(sidecar, gen1)
    try:
        rev = lease1["rev"]
        assert lease1["seq"] == base
    finally:
        release(sidecar, lease1)
    assert_ok(call(
        sidecar.admin_path, "/v1/delta", admin=True, gen=gen1, rev=rev,
        **{"from": seq},
        events=[{"seq": seq, "key": key("song", "s1"), "op": "delete", "doc": None}]))

    gen2 = "gen" + "b" * 16
    tx2 = begin(sidecar, gen2, parent=gen1, base_seq=seq)
    digest = send_batch(sidecar, tx2, 0, [doc("song", "s2", name="龙卷风")])
    assert_ok(call(
        sidecar.admin_path, "/v1/publish", admin=True, tx=tx2, parent=gen1,
        through=seq, counts=[1, 0, 0], digest=chain_digest([digest])))

    sidecar.kill()
    sidecar.restart()
    state = readyz(sidecar)
    assert state["ready"] is True and state["gen"] == gen2

    lease = acquire(sidecar, gen2)
    try:
        fresh = search(sidecar, lease, query="晴天")
        assert fresh["hits"] == []
        assert check(sidecar, lease, [("song", "s1")])["valid"] is False
    finally:
        release(sidecar, lease)
    lease = acquire(sidecar, gen2)
    try:
        surviving = search(sidecar, lease, query="龙卷风")
        assert [hit["key"]["id"] for hit in surviving["hits"]] == ["s2"]
    finally:
        release(sidecar, lease)
