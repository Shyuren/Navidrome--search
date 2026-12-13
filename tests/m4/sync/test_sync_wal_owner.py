"""Locked M4 T-16 ``deletions.db`` WAL owner process and worker IPC.

Frozen contract
---------------
A single Python owner process keeps ``deletions.db`` open read-write in WAL
mode (``mode=rw``/``mode=rwc``, never ``mode=ro`` or ``immutable=1``) and
serves workers over a local UDS. Workers never open the live WAL themselves.

* ``SQLITE_BUSY``/``locked`` retries at most ``BUSY_RETRIES`` (2) times with
  ``BUSY_SLEEP_S`` (5 ms) each, so three attempts at most.
* ``SQLITE_READONLY`` and ``SQLITE_IOERR`` are returned as
  ``KeeperUnavailable`` immediately (``reason`` ``readonly``/``ioerr``); a
  missing file is ``missing`` and is never created; an epoch mismatch is
  ``epoch`` and is never answered from a stale epoch.
* The owner never deletes ``-shm``, never ignores/fakes WAL state and never
  falls back to an older generation: an unavailable keeper raises instead of
  returning ``valid``/an old epoch.
* The worker IPC is one compact UTF-8 JSON line ``{v:1, op:"check", refs,
  expected_epoch}`` in and ``{v:1, valid, epoch}`` out, with integers only for
  ``epoch``.
"""

import socket
import sqlite3

import pytest


def wal_module():
    import importlib

    return importlib.import_module("app.m4_sync.wal")


def keeper(tmp_path, *, connect=None, sleep=None, create=False):
    wal = wal_module()
    return wal.DeletionKeeper(tmp_path, connect=connect, sleep=sleep, create=create)


class Connect:
    """sqlite3.connect double: records calls, injects exceptions, then delegates."""

    def __init__(self, failures=()):
        self.failures = list(failures)
        self.calls = []

    def __call__(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        if self.failures:
            raise self.failures.pop(0)
        return sqlite3.connect(*args, **kwargs)


class Sleeps:
    def __init__(self):
        self.values = []

    def __call__(self, seconds):
        self.values.append(seconds)


def test_busy_retries_twice_with_five_milliseconds(tmp_path):
    wal = wal_module()
    assert wal.BUSY_RETRIES == 2 and wal.BUSY_SLEEP_S == 0.005
    seeding = keeper(tmp_path, create=True)
    seeding.confirm("song", "s1", "inst")
    seeding.epoch()
    seeding.close()

    connect = Connect([sqlite3.OperationalError("database is locked"),
                       sqlite3.OperationalError("database is locked")])
    sleeps = Sleeps()
    store = keeper(tmp_path, connect=connect, sleep=sleeps)
    assert store.epoch() == 1
    assert len(connect.calls) == 3
    assert sleeps.values == [0.005, 0.005]
    store.close()


def test_exhausted_busy_budget_is_unavailable(tmp_path):
    wal = wal_module()
    seed = keeper(tmp_path, create=True)
    seed.epoch()
    seed.close()
    before = {item.name for item in tmp_path.iterdir()}
    connect = Connect([sqlite3.OperationalError("database is locked")] * 3)
    sleeps = Sleeps()
    store = keeper(tmp_path, connect=connect, sleep=sleeps)
    with pytest.raises(wal.KeeperUnavailable) as caught:
        store.epoch()
    assert caught.value.reason == "busy"
    assert len(connect.calls) == 3
    assert sleeps.values == [0.005, 0.005]
    assert {item.name for item in tmp_path.iterdir()} == before


@pytest.mark.parametrize(
    ("message", "reason"),
    [
        ("attempt to write a readonly database", "readonly"),
        ("disk I/O error", "ioerr"),
    ],
)
def test_readonly_and_ioerr_are_immediate(tmp_path, message, reason):
    wal = wal_module()
    seed = keeper(tmp_path, create=True)
    seed.epoch()
    seed.close()
    error = sqlite3.OperationalError(message)
    connect = Connect([error])
    sleeps = Sleeps()
    with pytest.raises(wal.KeeperUnavailable) as caught:
        store = keeper(tmp_path, connect=connect, sleep=sleeps)
        store.epoch()
    assert caught.value.reason == reason
    assert len(connect.calls) == 1
    assert sleeps.values == []


def test_missing_store_is_unavailable_and_never_created(tmp_path):
    wal = wal_module()
    connect = Connect()
    with pytest.raises(wal.KeeperUnavailable) as caught:
        store = keeper(tmp_path, connect=connect)
        store.epoch()
    assert caught.value.reason == "missing"
    assert connect.calls == []
    assert not (tmp_path / "deletions.db").exists()


def test_owner_opens_read_write_wal_not_readonly(tmp_path):
    connect = Connect()
    store = keeper(tmp_path, connect=connect, create=True)
    assert store.epoch() == 0
    assert connect.calls, "the keeper must open deletions.db itself"
    for args, _kwargs in connect.calls:
        uri = str(args[0])
        assert "mode=ro" not in uri and "immutable=1" not in uri
        assert "mode=rw" in uri
    assert sqlite3.connect(tmp_path / "deletions.db").execute(
        "PRAGMA journal_mode").fetchone() == ("wal",)
    store.close()


def test_epoch_mismatch_is_unavailable(tmp_path):
    wal = wal_module()
    store = keeper(tmp_path, create=True)
    with pytest.raises(wal.KeeperUnavailable) as caught:
        store.check([["song", "s1"]], expected_epoch=4)
    assert caught.value.reason == "epoch"
    store.close()


def test_worker_ipc_checks_tombstones_without_opening_sqlite(tmp_path, monkeypatch):
    wal = wal_module()
    store = keeper(tmp_path, create=True)
    assert store.check([["song", "s1"]]) == {"valid": True, "epoch": 0}
    assert store.confirm("song", "s1", "inst") == 1

    server = wal.KeeperServer(store, str(tmp_path / "keeper.sock"))
    with server:
        client = wal.WorkerClient(str(tmp_path / "keeper.sock"))
        assert client.check([["song", "s2"]], expected_epoch=1) == {
            "valid": True, "epoch": 1}
        assert client.check([["song", "s1"]]) == {"valid": False, "epoch": 1}

        def forbidden(*args, **kwargs):
            raise AssertionError("workers must not open deletions.db directly")

        monkeypatch.setattr(wal.sqlite3, "connect", forbidden)
        assert client.check([["song", "s2"]])["valid"] is True

    with pytest.raises(wal.KeeperUnavailable):
        client.check([["song", "s2"]])
    store.close()


def test_worker_wire_is_one_minimal_json_line(tmp_path):
    wal = wal_module()
    store = keeper(tmp_path, create=True)
    store.confirm("song", "s1", "inst")
    with wal.KeeperServer(store, str(tmp_path / "keeper.sock")):
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.connect(str(tmp_path / "keeper.sock"))
        connection.sendall(
            b'{"v":1,"op":"check","refs":[["song","s1"]],"expected_epoch":1}\n')
        reply = b""
        while not reply.endswith(b"\n"):
            chunk = connection.recv(4096)
            assert chunk
            reply += chunk
        connection.close()
    import json

    decoded = json.loads(reply)
    assert set(decoded) == {"v", "valid", "epoch"}
    assert decoded["v"] == 1 and decoded["valid"] is False
    assert type(decoded["epoch"]) is int and decoded["epoch"] == 1
    store.close()
