"""单 owner 进程的删除墓碑守门服务（DeletionKeeper）及只读核验客户端。

把 deletions.db 的打开权集中到唯一 owner 进程，并通过同 UID Unix Socket 为工作进程提供
只读 check 接口；若检测到 journal 里仍有未结清的 delta/publish 或正在恢复，则直接报 unready。
"""

import json
import os
import socket
import socketserver
import sqlite3
import struct
import threading
from pathlib import Path

from .docs import KINDS, encode, unsigned, valid_text
from .fence import (
    BUSY_RETRIES,
    BUSY_SLEEP_S,
    PublishLock,
    Tombstone,
    TombstoneStore,
)
from .fence import TombstoneUnavailable as KeeperUnavailable


class DeletionKeeper:
    def __init__(
        self,
        directory,
        *,
        connect=None,
        sleep=None,
        create=False,
        index_identity="local",
        source_key="local",
    ):
        self.store = TombstoneStore(
            directory,
            connect=connect or sqlite3.connect,
            sleep=sleep,
            create=create,
            index_identity=index_identity,
            source_key=source_key,
        )

    def epoch(self):
        return self.store.epoch

    def close(self):
        self.store.close()

    def confirm(self, kind, entity_id, instance_key):
        def write(db, e):
            self.store.stamp(db, e, Tombstone(kind, entity_id, instance_key, e + 1))
            return e + 1

        with PublishLock(self.store.directory):
            return self.store.run(write, write=True)

    def check(self, refs, expected_epoch=None):
        if (
            not isinstance(refs, (tuple, list))
            or len(refs) > 2048
            or any(
                not isinstance(r, (tuple, list))
                or len(r) != 2
                or r[0] not in KINDS
                or not valid_text(r[1])
                for r in refs
            )
        ):
            raise KeeperUnavailable("invalid")

        def read(db, e):
            if expected_epoch is not None and (not unsigned(expected_epoch) or expected_epoch != e):
                raise KeeperUnavailable("epoch")
            if (
                db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='writes'"
                ).fetchone()
                and db.execute(
                    "SELECT 1 FROM writes WHERE reply IS NULL AND op IN ('delta','publish') UNION ALL SELECT 1 FROM journal WHERE recovering IS NOT NULL"
                ).fetchone()
            ):
                raise KeeperUnavailable("unready")
            blocked = db.execute(
                """SELECT 1 FROM json_each(?) r CROSS JOIN catalog_deletion d
                WHERE d.kind=json_extract(r.value,'$[0]') AND d.entity_id=json_extract(r.value,'$[1]') LIMIT 1""",
                (encode(refs).decode(),),
            ).fetchone()
            return {"valid": not blocked, "epoch": e}

        return self.store.run(read, reader=True)


def credentials(sock):
    _, uid, _ = struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    if uid != os.getuid():
        raise KeeperUnavailable("denied")


def unpack(stream):
    raw = stream.readline(65537)
    if len(raw) > 65536 or not raw.endswith(b"\n"):
        raise KeeperUnavailable("size")

    def unique(items):
        if len(items) != len(dict(items)):
            raise KeeperUnavailable("invalid")
        return dict(items)

    msg = json.loads(raw, object_pairs_hook=unique)
    if not isinstance(msg, dict) or type(msg.get("v")) is not int or msg.pop("v") != 1:
        raise KeeperUnavailable("invalid")
    return msg


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        try:
            self.connection.settimeout(0.5)
            credentials(self.connection)
            msg = unpack(self.rfile)
            if set(msg) != {"op", "refs", "expected_epoch"} or msg.pop("op") != "check":
                return
            result = self.server.store.check(**msg)
            self.wfile.write(encode(dict(v=1, **result)) + b"\n")
        except KeeperUnavailable as exc:
            self.wfile.write(encode({"v": 1, "error": exc.reason}) + b"\n")
        except (ValueError, OSError, RecursionError):
            return


class KeeperServer:
    def __init__(self, store, path):
        self.store = store
        self.path = str(path)

    def __enter__(self):
        self.store.epoch()
        self.server = socketserver.UnixStreamServer(self.path, Handler)
        os.chmod(self.path, 0o600)
        self.server.store = self.store
        self.thread = threading.Thread(target=self.server.serve_forever, args=(0.05,), daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()
        Path(self.path).unlink(missing_ok=True)


class WorkerClient:
    def __init__(self, path):
        self.path = str(path)

    def check(self, refs, expected_epoch=None):
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                sock.settimeout(0.5)
                sock.connect(self.path)
                credentials(sock)
                sock.sendall(
                    encode({"v": 1, "op": "check", "refs": refs, "expected_epoch": expected_epoch})
                    + b"\n"
                )
                with sock.makefile("rb") as stream:
                    result = unpack(stream)
            if "error" in result:
                raise KeeperUnavailable(result["error"])
            if (
                set(result) != {"valid", "epoch"}
                or type(result["valid"]) is not bool
                or not unsigned(result["epoch"])
            ):
                raise KeeperUnavailable("invalid")
            if expected_epoch is not None and result["epoch"] != expected_epoch:
                raise KeeperUnavailable("epoch")
            return result
        except (OSError, ValueError, RecursionError) as exc:
            raise KeeperUnavailable("ipc") from exc


__all__ = [
    "BUSY_RETRIES",
    "BUSY_SLEEP_S",
    "DeletionKeeper",
    "KeeperServer",
    "KeeperUnavailable",
    "WorkerClient",
]


def serve(directory, path, index_identity, source_key, stop):
    """独立 owner 进程入口：用排他 .keeper.lock 防止双开，bootstrap 必须提前显式完成。"""
    import fcntl

    fd = os.open(Path(directory) / ".keeper.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        keeper = DeletionKeeper(directory, index_identity=index_identity, source_key=source_key)
        try:
            with KeeperServer(keeper, path):
                stop.wait()
        finally:
            keeper.close()
    finally:
        os.close(fd)
