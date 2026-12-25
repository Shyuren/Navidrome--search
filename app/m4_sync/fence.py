"""与 M3 兼容的来源级删除墓碑账本（deletions.db）及目录发布锁。

只有控制面 owner 进程可以打开此库：所有写操作必须持有目录排他 PublishLock，
每次读写前后校验主库与 -wal/-shm 的 inode 未被掉包，保证删除记录跨代次与回滚持久生效。
"""

import os
import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from app.sqlite_backend import INDEX_DB_APPLICATION_ID, _directory_lock

from .docs import KINDS, unsigned, valid_text

BUSY_RETRIES = 2
BUSY_SLEEP_S = 0.005


class PublishLockRequired(RuntimeError):
    pass


class TombstoneUnavailable(RuntimeError):
    def __init__(self, reason="corrupt"):
        self.reason = reason
        super().__init__(reason)


class PublishLock:
    """不可重入的目录级排他文件锁，用于串行化墓碑写入、事件追加和代次发布。"""
    def __init__(self, directory):
        self.directory = Path(directory).absolute()
        self.owner = None

    @property
    def held(self):
        return self.owner == (os.getpid(), threading.get_ident())

    def __enter__(self):
        if self.owner is not None:
            raise PublishLockRequired
        self.lock = _directory_lock(self.directory, exclusive=True)
        self.lock.__enter__()
        self.owner = os.getpid(), threading.get_ident()
        return self

    def __exit__(self, *exc):
        self.owner = None
        return self.lock.__exit__(*exc)


@dataclass(frozen=True)
class Tombstone:
    kind: str
    entity_id: str
    instance_key: str
    seq: int


def _reason(exc):
    code = getattr(exc, "sqlite_errorcode", 0) & 255
    msg = str(exc).lower()
    if code == sqlite3.SQLITE_READONLY or "readonly" in msg:
        return "readonly"
    if code == sqlite3.SQLITE_IOERR or "i/o error" in msg:
        return "ioerr"
    if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED) or "locked" in msg or "busy" in msg:
        return "busy"
    return "corrupt"


class TombstoneStore:
    """持久化墓碑存储：维护单调递增 deletion epoch 与每条删除对应的事件序号（deletion_seq）。"""
    def __init__(
        self, directory, *, index_identity, source_key, create=False, connect=None, sleep=None
    ):
        self.directory = Path(directory).absolute()
        self.path = self.directory / "deletions.db"
        self.identity = index_identity, source_key
        self.connect = connect or sqlite3.connect
        self.sleep = sleep or time.sleep
        self.guard = threading.RLock()
        self.connections = {}
        self.inode = None
        self.sidecars = {}
        self.closed = False
        if create:
            if self.directory.resolve() != self.directory:
                raise TombstoneUnavailable("missing")
            with PublishLock(directory):
                if not self.path.exists():
                    # 只有显式首次 bootstrap 允许新建 deletions.db；若留有标记或孤立 WAL/SHM 直接报错防覆盖
                    marker = self.directory / ".m4-deletions"
                    if marker.exists() or any(
                        self.path.with_name(self.path.name + s).exists() for s in ("-wal", "-shm")
                    ):
                        raise TombstoneUnavailable("missing")
                    marker.touch(exist_ok=False)
                    self.path.touch(mode=0o600, exist_ok=False)
                    self.run(lambda db, epoch: None, bootstrap=True)

    def _stat(self):
        if (
            self.directory.resolve() != self.directory
            or self.path.is_symlink()
            or not self.path.is_file()
            or any(self.path.with_name(self.path.name + s).is_symlink() for s in ("-wal", "-shm"))
        ):
            raise TombstoneUnavailable("missing")
        info = self.path.stat()
        pair = info.st_dev, info.st_ino
        if self.inode is not None and pair != self.inode:
            raise TombstoneUnavailable("missing")
        self.inode = pair
        if self.connections:
            for suffix in ("-wal", "-shm"):
                path = self.path.with_name(self.path.name + suffix)
                if not path.is_file():
                    raise TombstoneUnavailable("missing")
                info = path.stat()
                inode = info.st_dev, info.st_ino
                if self.sidecars.setdefault(suffix, inode) != inode:
                    raise TombstoneUnavailable("missing")

    def _open(self, reader, bootstrap):
        if reader and False not in self.connections:
            self._open(False, False)
        if reader in self.connections:
            return self.connections[reader]
        db = self.connect(
            self.path.as_uri() + "?mode=rw", uri=True, timeout=0, check_same_thread=False
        )
        try:
            db.execute("PRAGMA synchronous=FULL")
            if bootstrap:
                db.executescript(f"""
                PRAGMA journal_mode=WAL;
                BEGIN IMMEDIATE;
                PRAGMA application_id={INDEX_DB_APPLICATION_ID};
                PRAGMA user_version=5;
                CREATE TABLE deletion_identity(singleton INTEGER PRIMARY KEY,index_identity TEXT,source_identity TEXT);
                CREATE TABLE deletion_state(singleton INTEGER PRIMARY KEY,epoch INTEGER NOT NULL);
                INSERT INTO deletion_state VALUES(1,0);
                CREATE TABLE catalog_deletion(kind TEXT,entity_id TEXT,epoch INTEGER,instance_key TEXT,
                  PRIMARY KEY(kind,entity_id,instance_key)) WITHOUT ROWID;
                CREATE TABLE deletion_seq(kind TEXT,entity_id TEXT,instance_key TEXT,seq INTEGER NOT NULL,
                  PRIMARY KEY(kind,entity_id,instance_key)) WITHOUT ROWID;
                """)
                db.execute("INSERT INTO deletion_identity VALUES(1,?,?)", self.identity)
                db.commit()
            if reader:
                db.execute("PRAGMA query_only=ON")
            self.connections[reader] = db
            return db
        except BaseException:
            db.close()
            raise

    def run(self, action, *, reader=False, write=False, bootstrap=False):
        with self.guard:
            if self.closed:
                raise TombstoneUnavailable("closed")
            for attempt in range(BUSY_RETRIES + 1):
                try:
                    self._stat()
                    db = self._open(reader, bootstrap)
                    with db:
                        db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                        if (
                            db.execute("PRAGMA application_id").fetchone()
                            != (INDEX_DB_APPLICATION_ID,)
                            or db.execute("PRAGMA user_version").fetchone() != (5,)
                            or db.execute("PRAGMA journal_mode").fetchone() != ("wal",)
                            or db.execute(
                                "SELECT index_identity,source_identity FROM deletion_identity WHERE singleton=1"
                            ).fetchone()
                            != self.identity
                        ):
                            raise TombstoneUnavailable()
                        row = db.execute(
                            "SELECT epoch FROM deletion_state WHERE singleton=1"
                        ).fetchone()
                        if not row or not unsigned(row[0]):
                            raise TombstoneUnavailable()
                        db.execute(
                            "SELECT kind,entity_id,epoch,instance_key FROM catalog_deletion LIMIT 0"
                        )
                        result = action(db, row[0])
                    self._stat()
                    return result
                except sqlite3.Error as exc:
                    reason = _reason(exc)
                    if reason != "busy" or attempt == BUSY_RETRIES:
                        raise TombstoneUnavailable(reason) from exc
                    self.sleep(BUSY_SLEEP_S)
                except OSError as exc:
                    raise TombstoneUnavailable("missing") from exc

    @property
    def epoch(self):
        return self.run(lambda db, epoch: epoch)

    def close(self):
        with self.guard:
            self.closed = True
            for db in self.connections.values():
                db.close()
            self.connections.clear()

    def require(self, lock):
        if not isinstance(lock, PublishLock) or not lock.held or lock.directory != self.directory:
            raise PublishLockRequired

    @staticmethod
    def stamp(db, epoch, item):
        if (
            item.kind not in KINDS
            or not valid_text(item.entity_id)
            or not valid_text(item.instance_key)
            or not unsigned(item.seq)
        ):
            raise TombstoneUnavailable()
        key = item.kind, item.entity_id, item.instance_key
        prior = db.execute(
            "SELECT seq FROM deletion_seq WHERE kind=? AND entity_id=? AND instance_key=?", key
        ).fetchone()
        if prior and prior[0] > item.seq:
            raise TombstoneUnavailable("sequence")
        if prior and prior[0] == item.seq:
            return
        db.execute("INSERT OR REPLACE INTO deletion_seq VALUES(?,?,?,?)", (*key, item.seq))
        db.execute(
            "INSERT OR REPLACE INTO catalog_deletion VALUES(?,?,?,?)",
            (item.kind, item.entity_id, epoch + 1, item.instance_key),
        )
        db.execute("UPDATE deletion_state SET epoch=? WHERE singleton=1", (epoch + 1,))

    def confirm(self, *, lock, kind, entity_id, instance_key, seq):
        self.require(lock)
        item = Tombstone(kind, entity_id, instance_key, seq)
        self.run(lambda db, e: self.stamp(db, e, item), write=True)
        return item

    def replay(self, *, lock, seq):
        """将当前所有历史墓碑统一重盖到新 seq 并推进 epoch，确保历史快照回滚后已删项不会复活。"""
        self.require(lock)

        def restamp(db, e):
            if (
                not unsigned(seq)
                or db.execute("SELECT 1 FROM deletion_seq WHERE seq>=?", (seq,)).fetchone()
            ):
                raise TombstoneUnavailable("sequence")
            n = db.execute("UPDATE catalog_deletion SET epoch=?", (e + 1,)).rowcount
            db.execute(
                "INSERT OR REPLACE INTO deletion_seq SELECT kind,entity_id,instance_key,? FROM catalog_deletion",
                (seq,),
            )
            db.execute("UPDATE deletion_state SET epoch=epoch+1")
            return n

        return self.run(restamp, write=True)

    def tombstones(self):
        def read(db, e):
            rows = db.execute("""SELECT kind,entity_id,instance_key,seq FROM catalog_deletion
                LEFT JOIN deletion_seq USING(kind,entity_id,instance_key) ORDER BY 1,2,3""")
            items = tuple(Tombstone(*r) for r in rows)
            if any(not unsigned(t.seq) for t in items):
                raise TombstoneUnavailable()
            return items

        return self.run(read, reader=True)

    def deleted(self, kind, entity_id):
        return self.run(
            lambda db, e: bool(
                db.execute(
                    "SELECT 1 FROM catalog_deletion WHERE kind=? AND entity_id=?", (kind, entity_id)
                ).fetchone()
            ),
            reader=True,
        )

    def allow_reappearance(self, kind, entity_id, instance_key):
        if not valid_text(instance_key):
            return False
        return self.run(
            lambda db, e: (
                not db.execute(
                    "SELECT 1 FROM catalog_deletion WHERE kind=? AND entity_id=? AND instance_key IN ('',?)",
                    (kind, entity_id, instance_key),
                ).fetchone()
            ),
            reader=True,
        )

    def visible(self, generation, kind, entity_id, *, instance_key):
        return self.allow_reappearance(kind, entity_id, instance_key)
