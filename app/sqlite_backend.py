"""SQLite catalog generations with durable publication and source-scoped deletion."""

from __future__ import annotations

import ctypes
import errno
import fcntl
import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import stat
import tempfile
import threading
from collections.abc import Iterable
from contextlib import ExitStack, closing, contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from app.catalog_models import (
    AlbumProjection,
    ArtistEdge,
    ArtistProjection,
    CandidateHit,
    CandidateSet,
    EntityRef,
    GenerationManifest,
    SearchRequest,
    SongProjection,
    SourceIdentity,
)
from app.catalog_schema import (
    CATALOG_SCHEMA_VERSION,
    MAX_DELETE_KEYS,
    NORMALIZER_VERSION,
    ROLES,
    SCHEMA,
)
from app.index_db import INDEX_DB_APPLICATION_ID
from app.query_work import QueryBudget
from app.search_backend import CatalogBuildSession
from app.search_text import _spellings, _variants, catalog_forms, strip_query_quotes

_KINDS = ("song", "album", "artist")
_GENERATION_ID = re.compile(r"[0-9a-f]{32}")
_DATABASE = "catalog.db"
_SCHEMA_VERSION = CATALOG_SCHEMA_VERSION
_SCHEMA = SCHEMA
_LOG = logging.getLogger(__name__)


def _safe_source(source):
    return source.persistent() if source is not None else None


def validate_checkpoint(value, field="checkpoint", depth=0):
    if depth > 5:
        raise ValueError(f"Unbounded checkpoint field: {field}")
    if isinstance(value, dict):
        if len(value) > 32:
            raise ValueError(f"Unbounded checkpoint field: {field}")
        for key, item in value.items():
            if not isinstance(key, str) or len(key) > 64:
                raise ValueError(f"Invalid checkpoint field: {field}")
            validate_checkpoint(item, key, depth + 1)
    elif isinstance(value, (list, tuple)):
        if len(value) > 32:
            raise ValueError(f"Unbounded checkpoint field: {field}")
        for item in value:
            validate_checkpoint(item, field, depth + 1)
    elif isinstance(value, str):
        if len(value) > 255:
            raise ValueError(f"Unbounded checkpoint field: {field}")
    elif value is not None and type(value) not in (bool, int):
        raise ValueError(f"Invalid checkpoint field: {field}")


def _sync(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def _directory_lock(directory: Path, *, exclusive: bool, wait=True):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        operation = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        fcntl.flock(fd, operation if wait else operation | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def _write_json(path: Path, value: object) -> None:
    temporary = path.with_name(f".{path.name}.{uuid4().hex}")
    try:
        with temporary.open("x", encoding="utf-8") as stream:
            json.dump(value, stream, separators=(",", ":"), sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        _sync(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def _create_json(path: Path, value: object) -> list[int]:
    """Link fully written contents into place without replacing any directory entry."""
    private = Path(tempfile.mkdtemp(prefix=".manifest-", dir=path.parent))
    temporary = private / "manifest"
    try:
        with temporary.open("x", encoding="utf-8") as stream:
            try:
                json.dump(value, stream, separators=(",", ":"), sort_keys=True)
                stream.flush()
                os.fsync(stream.fileno())
                info = os.fstat(stream.fileno())
                os.link(temporary, path, follow_symlinks=False)
            finally:
                temporary.unlink()
    finally:
        private.rmdir()
    return [info.st_dev, info.st_ino]


def _rename_exclusive(source, target, *, src_fd=-100, dst_fd=-100):
    # Linux renameat2(RENAME_NOREPLACE) also protects an occupied empty directory.
    rename = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if rename is None:
        raise OSError(errno.ENOTSUP, "Exclusive catalog rename is unavailable")
    if rename(src_fd, os.fsencode(source), dst_fd, os.fsencode(target), 1) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), os.fspath(target))


def _open_state(path: Path):
    return os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), encoding="utf-8")


def _read_json(path: Path, *, default=None):
    try:
        stream = _open_state(path)
    except FileNotFoundError:
        return default
    with stream:
        try:
            return json.load(stream)
        except (ValueError, UnicodeError) as exc:
            raise RuntimeError(f"Invalid catalog state in {path.name}") from exc


def _generation_id(value: object) -> bool:
    return isinstance(value, str) and _GENERATION_ID.fullmatch(value) is not None


def _kind(value: str) -> str:
    singular = value.removesuffix("s")
    if singular not in _KINDS:
        raise ValueError(f"Unknown catalog entity kind: {value!r}")
    return singular


@dataclass(frozen=True)
class _Scope:
    directory: Path
    index_identity: str
    source: SourceIdentity

    @property
    def source_token(self) -> str:
        value = json.dumps(self.source.to_dict(), sort_keys=True).encode()
        return hashlib.sha256(value).hexdigest()

    def manifest(self, generation_id: str) -> GenerationManifest:
        directory = self.directory / generation_id
        if directory.is_symlink():
            raise RuntimeError("Invalid catalog generation directory")
        value = _read_json(directory / "manifest.json")
        try:
            if not isinstance(value, dict) or value["index_identity"] != self.index_identity:
                raise ValueError
            manifest = GenerationManifest.from_dict(value["manifest"])
            if (manifest.generation_id != generation_id or manifest.source_identity != self.source
                    or manifest.verified is not True
                    or any(type(count) is not int or count < 0 for count in (
                        manifest.song_count, manifest.album_count, manifest.artist_count,
                    ))):
                raise ValueError
        except (ValueError, TypeError, KeyError) as exc:
            raise RuntimeError(f"Invalid catalog generation manifest: {generation_id}") from exc
        return manifest

    def pointer(self) -> dict:
        value = _read_json(self.directory / "active.json",
                           default={"active": None, "previous": None, "revision": None})
        if (not isinstance(value, dict) or set(value) != {"active", "previous", "revision"}
                or any(v is not None and not _generation_id(v) for v in value.values())
                or (value["active"] is None and any(value.values()))
                or (value["active"] is not None and value["revision"] is None)
                or (value["active"] is not None and value["active"] == value["previous"])):
            raise RuntimeError("Invalid active catalog pointer")
        return value

    def registry(self) -> set[str]:
        value = _read_json(self.directory / "generations.json", default=[])
        if not isinstance(value, list) or not all(_generation_id(item) for item in value):
            raise RuntimeError("Invalid catalog generation registry")
        return set(value)

    def save_registry(self, registered: set[str]) -> None:
        _write_json(self.directory / "generations.json", sorted(registered))

    def register_object(self, generation_id, directory):
        objects = _read_json(self.directory / "objects.json", default={})
        files = {_DATABASE: list(_file_identity(directory / _DATABASE)[:2])}
        info = directory.lstat()
        objects[generation_id] = {"directory": [info.st_dev, info.st_ino], "files": files,
                                  "source": self.source_token, "version": _SCHEMA_VERSION}
        _write_json(self.directory / "objects.json", objects)

    @staticmethod
    def check_object(directory, owned):
        info = directory.lstat()
        if ([info.st_dev, info.st_ino] != owned["directory"]
                or set(os.listdir(directory)) != set(owned["files"])):
            raise RuntimeError("Catalog object contains unregistered files or has changed identity")
        for name, identity in owned["files"].items():
            info = (directory / name).lstat()
            if not stat.S_ISREG(info.st_mode) or [info.st_dev, info.st_ino] != identity:
                raise RuntimeError("Catalog object contains a file whose identity changed")

    def prepare_manifest(self, generation_id, directory, manifest, revision):
        objects = _read_json(self.directory / "objects.json", default={})
        owned = objects[generation_id]
        self.check_object(directory, owned)
        value = {"index_identity": self.index_identity, "manifest": manifest.to_dict()}
        path = directory / "manifest.json"
        if "manifest.json" in owned["files"]:
            if _read_json(path) != value:
                raise RuntimeError("Registered stage manifest changed")
            if owned["publish_revision"] != revision:
                raise RuntimeError("Active catalog changed since the first publication attempt")
        else:
            owned["files"]["manifest.json"] = _create_json(path, value)
            owned["publish_revision"] = revision
            _write_json(self.directory / "objects.json", objects)
        _sync(directory)
        return owned

    def remove_object(self, generation_id, directory):
        """Remove exactly registered inodes, preserving any unexpected entry."""
        objects = _read_json(self.directory / "objects.json", default={})
        owned = objects.get(generation_id)
        if not owned or owned.get("source") != self.source_token or owned.get("version") != 5:
            return False
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return False
            info = os.fstat(fd)
            if ([info.st_dev, info.st_ino] != owned["directory"]
                    or not {_DATABASE} <= owned["files"].keys() <= {_DATABASE, "manifest.json"}):
                return False
            if set(os.listdir(fd)) != set(owned["files"]):
                _LOG.warning("Catalog GC retained a directory containing unknown files")
                return False
            with ExitStack() as resources:
                for name, identity in owned["files"].items():
                    handle = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
                    resources.callback(os.close, handle)
                    info = os.fstat(handle)
                    if not stat.S_ISREG(info.st_mode) or [info.st_dev, info.st_ino] != identity:
                        return False
                    if name == _DATABASE:
                        try:
                            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except BlockingIOError:
                            return False
                if not self._remove_isolated(generation_id, directory, fd, owned):
                    return False
        finally:
            os.close(fd)
        del objects[generation_id]
        _write_json(self.directory / "objects.json", objects)
        _sync(self.directory)
        return True

    def _remove_isolated(self, generation_id, directory, fd, owned):
        # Move the directory and then the files. An existing fd for the old
        # generation directory can still change its entries after the first move.
        with ExitStack() as resources:
            flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            root_fd = os.open(self.directory, flags)
            resources.callback(os.close, root_fd)
            info = os.fstat(root_fd)
            if info.st_uid != os.geteuid() or info.st_mode & 0o022:
                return False
            root = Path(f"/proc/self/fd/{root_fd}")
            private = Path(tempfile.mkdtemp(prefix=".gc-", dir=root))
            private_fd = os.open(private.name, flags, dir_fd=root_fd)
            resources.callback(os.close, private_fd)
            try:
                info = os.fstat(private_fd)
                if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
                    return False
                return self._remove_private(generation_id, directory.name, fd, root_fd,
                                            private_fd, owned)
            finally:
                try:
                    os.rmdir(private.name, dir_fd=root_fd)
                except OSError:
                    _LOG.warning("Catalog GC retained isolated files in %s", private.name)

    def _remove_private(self, generation_id, name, fd, root_fd, private_fd, owned):
        retired = "retired"
        moved = []
        _rename_exclusive(name, retired, src_fd=root_fd, dst_fd=private_fd)
        removed = False
        try:
            info = os.stat(retired, dir_fd=private_fd, follow_symlinks=False)
            if [info.st_dev, info.st_ino] != owned["directory"]:
                return False
            for entry, identity in owned["files"].items():
                _rename_exclusive(entry, entry, src_fd=fd, dst_fd=private_fd)
                moved.append(entry)
                info = os.stat(entry, dir_fd=private_fd, follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode) or [info.st_dev, info.st_ino] != identity:
                    return False
            database = Path(f"/proc/self/fd/{private_fd}") / _DATABASE
            with closing(_readonly(database, self, generation_id)):
                pass
            # A writer retaining an old directory fd can create another entry,
            # in which case rmdir fails and the whole object is retained.
            os.rmdir(retired, dir_fd=private_fd)
            removed = True
        finally:
            if not removed:
                for entry in moved:
                    _rename_exclusive(entry, entry, src_fd=private_fd, dst_fd=fd)
                _rename_exclusive(retired, name, src_fd=private_fd, dst_fd=root_fd)
        for entry in moved:
            os.unlink(entry, dir_fd=private_fd)
        return True

    def collect(self, pointer: dict, registered: set[str]) -> None:
        retained = {pointer["active"], pointer["previous"]} - {None}
        if not retained <= registered:
            raise RuntimeError("Active catalog pointer references an unregistered generation")
        obsolete = registered - retained
        if obsolete:
            # A previous pointer replacement may have returned a directory fsync error.
            # Confirm the visible pointer is durable before removing either old target.
            _sync(self.directory)
        for generation_id in sorted(obsolete):
            directory = self.directory / generation_id
            if directory.exists() or directory.is_symlink():
                try:
                    self.manifest(generation_id)
                    if not self.remove_object(generation_id, directory):
                        continue
                except (OSError, RuntimeError, sqlite3.DatabaseError):
                    _LOG.exception("Catalog GC retained an object whose ownership cannot be verified")
                    continue
            registered.remove(generation_id)
            self.save_registry(registered)

    def deletion_connection(self, *, create=False, readonly=False, control=None):
        path = self.directory / "deletions.db"
        if path.is_symlink():
            raise RuntimeError("Invalid deletion database")
        existing = path.exists()
        if existing and not stat.S_ISREG(path.lstat().st_mode):
            raise RuntimeError("Deletion state is not a regular file")
        if not existing and (not create or self.pointer()["active"] is not None):
            raise RuntimeError("Catalog deletion state is missing; refusing to recreate deletions.db")
        uri = path.as_uri() + ("?mode=ro" if readonly else "?mode=rwc" if create else "?mode=rw")
        connection = _open_reader(uri, control) if control else sqlite3.connect(uri, uri=True)
        try:
            if existing:
                if (_one(connection, "PRAGMA application_id") != (INDEX_DB_APPLICATION_ID,)
                        or _one(connection, "PRAGMA user_version") != (5,)
                        or _one(connection,
                            "SELECT index_identity,source_identity FROM deletion_identity "
                            "WHERE singleton=1")
                        != (self.index_identity, self.source_token)):
                    raise RuntimeError("Deletion database has an invalid identity")
            elif create:
                connection.executescript(f"""
                PRAGMA journal_mode=WAL;
                PRAGMA application_id={INDEX_DB_APPLICATION_ID};
                PRAGMA user_version=5;
                CREATE TABLE deletion_identity (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                    index_identity TEXT NOT NULL, source_identity TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS deletion_state (
                    singleton INTEGER PRIMARY KEY, epoch INTEGER NOT NULL);
                INSERT OR IGNORE INTO deletion_state VALUES(1,0);
                CREATE TABLE IF NOT EXISTS catalog_deletion (
                    kind TEXT NOT NULL, entity_id TEXT NOT NULL, epoch INTEGER NOT NULL,
                    instance_key TEXT NOT NULL,
                    PRIMARY KEY(kind,entity_id,instance_key)) WITHOUT ROWID;
            """)
                with connection:
                    connection.execute("INSERT INTO deletion_identity VALUES(1,?,?)",
                                       (self.index_identity, self.source_token))
            if readonly:
                with closing(connection.cursor()) as cursor:
                    cursor.execute("PRAGMA query_only=ON")
                    cursor.execute("BEGIN")
                    cursor.execute("SELECT epoch FROM deletion_state WHERE singleton=1").fetchone()
        except BaseException:
            _close_reader(connection, control)
            raise
        return connection

    def sequence(self, *, create=False):
        with closing(self.deletion_connection(create=create)) as connection:
            return connection.execute("SELECT epoch FROM deletion_state WHERE singleton=1").fetchone()[0]


def _one(connection, sql):
    with closing(connection.execute(sql)) as cursor:
        return cursor.fetchone()


def _open_reader(uri, control):
    control.check()
    connection = sqlite3.connect(uri, uri=True, timeout=0)
    try:
        connection.set_progress_handler(control.progress, 500)
    except BaseException:
        connection.close()
        raise
    return connection


def _close_reader(connection, control):
    try:
        if control is not None:
            connection.set_progress_handler(None, 0)
            connection.rollback()
    finally:
        connection.close()


def _readonly(path: Path, scope: _Scope, generation_id: str, *, control=None
              ) -> sqlite3.Connection:
    uri = path.as_uri() + "?mode=ro&immutable=1"
    connection = _open_reader(uri, control) if control else sqlite3.connect(uri, uri=True)
    try:
        _require_catalog(connection, scope, generation_id)
        with closing(connection.execute("PRAGMA query_only=ON")):
            pass
        if control is not None:
            with closing(connection.execute("BEGIN")):
                pass
    except BaseException:
        _close_reader(connection, control)
        raise
    return connection


def _require_catalog(connection: sqlite3.Connection, scope: _Scope, generation_id: str) -> None:
    if (_one(connection, "PRAGMA application_id") != (INDEX_DB_APPLICATION_ID,)
            or _one(connection, "PRAGMA user_version") != (_SCHEMA_VERSION,)
            or _one(connection,
                "SELECT index_identity, source_identity, generation_id FROM generation_identity "
                "WHERE singleton=1",
            ) != (scope.index_identity, scope.source_token, generation_id)):
        raise sqlite3.DatabaseError("Catalog database has an invalid identity")


def _check_integrity(connection: sqlite3.Connection) -> None:
    if connection.execute("PRAGMA integrity_check").fetchone() != ("ok",):
        raise sqlite3.DatabaseError("Catalog database integrity check failed")
    if connection.execute("PRAGMA foreign_key_check").fetchone():
        raise sqlite3.DatabaseError("Catalog foreign key check failed")
    connection.execute("INSERT INTO lexeme_trigram(lexeme_trigram) VALUES('integrity-check')")
    if connection.execute(
        "SELECT 1 FROM lexeme_form f LEFT JOIN lexeme_trigram t ON t.rowid=f.pk "
        "WHERE t.rowid IS NULL OR t.form!=f.form OR t.lexeme_id!=f.lexeme_id LIMIT 1"
    ).fetchone():
        raise sqlite3.DatabaseError("Catalog forms do not match FTS")


def _file_identity(path: Path) -> tuple[int, int, int, int, int]:
    if path.is_symlink() or any(os.path.lexists(str(path) + suffix)
                               for suffix in ("-wal", "-shm", "-journal")):
        raise RuntimeError("Catalog database is not a standalone generation")
    info = path.stat(follow_symlinks=False)
    if not stat.S_ISREG(info.st_mode):
        raise RuntimeError("Catalog database is not a regular file")
    return info.st_dev, info.st_ino, info.st_size, info.st_ctime_ns, info.st_mtime_ns


def _catalog_counts(connection: sqlite3.Connection) -> tuple[int, ...]:
    counts = dict(connection.execute("SELECT kind, count(*) FROM catalog_entity GROUP BY kind"))
    return tuple(counts.get(kind, 0) for kind in _KINDS)


def _source_id_generation(proof):
    generation = proof.get("id_generation")
    if generation is None:
        return 1
    encoded = json.dumps(generation, sort_keys=True).encode()
    return int.from_bytes(hashlib.sha256(encoded).digest()[:7], "big")


class _SQLiteBuildSession:
    def __init__(self, backend: SQLiteSearchBackend, scope: _Scope, sequence: int, *, snapshot=None):
        self._backend = backend
        self._scope = scope
        self._generation_id = uuid4().hex
        prefix = ".build-" if snapshot is None else ".delta-"
        self._stage = scope.directory / (prefix + self._generation_id)
        self._stage.mkdir(mode=0o700)
        self._recovery_sequence = sequence + 1
        self._lock = threading.RLock()
        self._published: GenerationManifest | None = None
        self._aborted = False
        self._lease_fd = os.open(self._stage, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        fcntl.flock(self._lease_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            database = self._stage / _DATABASE
            if snapshot is not None:
                with snapshot.open("rb") as source, database.open("xb") as destination:
                    try:
                        fcntl.ioctl(destination, 0x40049409, source.fileno())  # Linux FICLONE
                    except OSError as exc:
                        if exc.errno not in {errno.ENOTTY, errno.EOPNOTSUPP, errno.EXDEV,
                                             errno.EINVAL, errno.ENOSYS}:
                            raise
                        shutil.copyfileobj(source, destination, length=1024 * 1024)
            with closing(sqlite3.connect(database)) as connection:
                if snapshot is None:
                    connection.executescript(_SCHEMA)
                with connection:
                    connection.execute("INSERT OR REPLACE INTO generation_identity VALUES (1, ?, ?, ?)",
                                       (scope.index_identity, scope.source_token, self._generation_id))
                    self._prepare_delta_tables(connection)
            scope.register_object(self._generation_id, self._stage)
        except BaseException:
            self.release()
            raise

    @classmethod
    def resume(cls, backend, scope, stage_id):
        if not _generation_id(stage_id):
            raise ValueError("Invalid stage ID")
        stage = scope.directory / f".build-{stage_id}"
        owned = _read_json(scope.directory / "objects.json", default={}).get(stage_id)
        if not owned or owned["source"] != scope.source_token or owned["version"] != 5:
            raise RuntimeError("Stage is not registered to this source")
        fd = os.open(stage, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            info = os.fstat(fd)
            if ([info.st_dev, info.st_ino] != owned["directory"]
                    or set(os.listdir(fd)) != set(owned["files"])):
                raise RuntimeError("Stage files or directory identity changed")
            for name, identity in owned["files"].items():
                handle = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=fd)
                try:
                    info = os.fstat(handle)
                    if not stat.S_ISREG(info.st_mode) or [info.st_dev, info.st_ino] != identity:
                        raise RuntimeError("Stage file identity changed")
                finally:
                    os.close(handle)
            with closing(_readonly(stage / _DATABASE, scope, stage_id)) as connection:
                proof = connection.execute("SELECT proof FROM build_state WHERE singleton=1").fetchone()
                row = connection.execute("SELECT checkpoint FROM ingest_checkpoint WHERE singleton=1"
                                         ).fetchone()
                if proof is None or row is None:
                    raise RuntimeError("Stage has no committed resume boundary")
                proof, checkpoint = json.loads(proof[0]), json.loads(row[0])
        except BaseException:
            os.close(fd)
            raise
        session = cls.__new__(cls)
        session._backend, session._scope = backend, scope
        session._generation_id, session._stage = stage_id, stage
        session._recovery_sequence = scope.sequence() + 1
        session._lock = threading.RLock()
        session._published, session._aborted, session._lease_fd = None, False, fd
        return session, proof, checkpoint

    def prepare(self, proof):
        with self._transaction() as connection:
            connection.execute("INSERT INTO build_state VALUES(1,?)",
                               (json.dumps(proof, sort_keys=True),))

    def release(self):
        if self._lease_fd is not None:
            os.close(self._lease_fd)
            self._lease_fd = None

    @contextmanager
    def _transaction(self):
        with self._lock:
            if self._published is not None or self._aborted or self._lease_fd is None:
                raise RuntimeError("Catalog build is closed")
            database = self._stage / _DATABASE
            owned = _read_json(self._scope.directory / "objects.json", default={}).get(
                self._generation_id)
            info = os.fstat(self._lease_fd)
            identity = _file_identity(database)
            if (not owned or [info.st_dev, info.st_ino] != owned["directory"]
                    or list(identity[:2]) != owned["files"].get(_DATABASE)):
                raise RuntimeError("Registered stage identity changed before writing")
            with closing(sqlite3.connect(database.as_uri() + "?mode=rw", uri=True)) as connection:
                _require_catalog(connection, self._scope, self._generation_id)
                connection.execute("PRAGMA foreign_keys=ON")
                with connection:
                    connection.execute("BEGIN IMMEDIATE")
                    yield connection

    @property
    def database_path(self):
        return self._stage / _DATABASE

    def _upsert(self, connection, kind, record):
        from app.sync_sources import validate_projection

        validate_projection(record)
        entity_id = getattr(record, kind + "_id")
        name = record.title if kind == "song" else record.name
        if not isinstance(entity_id, str) or not entity_id or not name.strip():
            raise ValueError("Catalog entities require an ID and a nonblank name")
        if kind != "artist":
            # An arriving endpoint can complete edges staged before its first row.
            # Only replacement of a known endpoint supersedes its pending edges.
            connection.execute("""DELETE FROM pending_edge WHERE entity_kind=? AND entity_id=?
                AND EXISTS (SELECT 1 FROM catalog_entity WHERE kind=? AND upstream_id=?)""",
                (kind, entity_id, kind, entity_id))
        fields = ("album_id", "disc_number", "track_number", "year", "duration_ms",
                  "genres", "version_tags", "recording_mbid", "isrc", "release_date",
                  "album_type", "release_group_mbid", "total_tracks", "completeness",
                  "sort_name", "mbid")
        values = []
        for field in fields:
            value = getattr(record, field, None)
            values.append(json.dumps(value) if isinstance(value, (tuple, list)) else value)
        columns = ("kind", "upstream_id", "name", "missing", "source_version", *fields)
        placeholders = ",".join("?" for _ in columns)
        updates = ",".join(f"{field}=excluded.{field}" for field in columns[2:])
        pk = connection.execute(
            f"INSERT INTO catalog_entity({','.join(columns)}) VALUES({placeholders}) "
            f"ON CONFLICT(kind,upstream_id) DO UPDATE SET {updates} RETURNING pk",
            (kind, entity_id, name, int(record.missing), self._recovery_sequence, *values),
        ).fetchone()[0]
        connection.execute("INSERT OR IGNORE INTO affected VALUES(?,?)", (kind, entity_id))
        connection.execute("INSERT OR IGNORE INTO artist_dirty SELECT artist_pk FROM artist_edge "
                           "WHERE entity_pk=?", (pk,))
        # Artists can have several independently evidenced library memberships.
        # A song/album row, in contrast, replaces its previous source membership.
        if kind != "artist":
            connection.execute("DELETE FROM entity_library WHERE entity_pk=?", (pk,))
            connection.execute("DELETE FROM direct_library WHERE entity_pk=?", (pk,))
            connection.execute("DELETE FROM artist_edge WHERE entity_pk=?", (pk,))
        if kind == "song":
            connection.execute("DELETE FROM song_album WHERE song_pk=?", (pk,))
        if kind == "artist":
            connection.execute("DELETE FROM artist_edge WHERE artist_pk=?", (pk,))
        if record.library_id is not None:
            connection.execute("INSERT OR IGNORE INTO direct_library VALUES(?,?)",
                               (pk, record.library_id))
            connection.execute("INSERT OR IGNORE INTO entity_library VALUES(?,?)",
                               (pk, record.library_id))
        forms = catalog_forms(name)
        # The normalized original identifies a shared name, independently of entity ID.
        key = f"{NORMALIZER_VERSION}:{_spellings(name)[0]}"
        connection.execute("INSERT OR IGNORE INTO lexeme(key) VALUES(?)", (key,))
        lexeme = connection.execute("SELECT pk FROM lexeme WHERE key=?", (key,)).fetchone()[0]
        connection.execute("DELETE FROM entity_lexeme WHERE entity_pk=?", (pk,))
        connection.execute("INSERT INTO entity_lexeme VALUES(?,?)", (pk, lexeme))
        for form_type, form in forms:
            inserted = connection.execute(
                "INSERT OR IGNORE INTO lexeme_form(lexeme_id,form_type,form) VALUES(?,?,?) "
                "RETURNING pk", (lexeme, form_type, form),
            ).fetchone()
            if not inserted:
                continue
            connection.execute("INSERT INTO lexeme_trigram(rowid,form,lexeme_id) VALUES(?,?,?)",
                               (inserted[0], form, lexeme))
            tokens = {form[i:i+width] for width in (1, 2)
                      for i in range(len(form)-width+1)}
            connection.executemany("INSERT OR IGNORE INTO short_posting VALUES(?,?)",
                                   ((token, lexeme) for token in sorted(tokens)))
            keys = tuple(dict.fromkeys(form[:i]+form[i+1:] for i in range(len(form))))
            connection.executemany("INSERT OR IGNORE INTO typo_key VALUES(?,?,?)",
                                   ((lexeme, form, key) for key in keys[:MAX_DELETE_KEYS]))

    def _edges(self, connection, edges):
        from app.sync_sources import source_id

        for edge in edges:
            source_id(edge.artist_id)
            source_id(edge.entity_id)
            if (edge.role not in ROLES or edge.entity_kind not in {"song", "album"}
                    or edge.library_id is not None and (
                        type(edge.library_id) is not int or edge.library_id < 1)):
                raise ValueError("Invalid artist relation evidence")
            connection.execute("INSERT OR IGNORE INTO affected VALUES(?,?)",
                               (edge.entity_kind, edge.entity_id))
            connection.execute("INSERT OR IGNORE INTO artist_dirty SELECT pk FROM catalog_entity "
                               "WHERE kind='artist' AND upstream_id=?", (edge.artist_id,))
        connection.executemany("INSERT OR IGNORE INTO pending_edge VALUES(?,?,?,?,?)", (
            (edge.artist_id, _kind(edge.entity_kind), edge.entity_id, edge.role,
             edge.library_id if edge.library_id is not None else -1) for edge in edges))

    def _resolve(self, connection):
        # Endpoint and artist keys come only from this batch. The indexed joins
        # also resolve earlier pending edges when their endpoint arrives later.
        connection.execute("""WITH relevant AS (
            SELECT p.* FROM affected t CROSS JOIN pending_edge p INDEXED BY pending_entity
                ON p.entity_kind=t.kind AND p.entity_id=t.id
            UNION SELECT p.* FROM affected t CROSS JOIN pending_edge p
                ON p.artist_id=t.id WHERE t.kind='artist')
            INSERT OR IGNORE INTO artist_edge
            SELECT a.pk,e.pk,edge.role,edge.library_id FROM relevant edge
            CROSS JOIN catalog_entity a ON a.kind='artist' AND a.upstream_id=edge.artist_id
            CROSS JOIN catalog_entity e ON e.kind=edge.entity_kind AND e.upstream_id=edge.entity_id
            WHERE a.missing=0 AND e.missing=0
                AND (edge.library_id=-1 OR EXISTS(SELECT 1 FROM direct_library l
                    WHERE l.entity_pk=e.pk AND l.library_id=edge.library_id))""")
        connection.execute("""INSERT OR IGNORE INTO artist_dirty SELECT pk FROM catalog_entity
            WHERE kind='artist' AND upstream_id IN (SELECT id FROM affected WHERE kind='artist')""")
        connection.execute("""INSERT OR IGNORE INTO artist_dirty SELECT r.artist_pk
            FROM affected t CROSS JOIN catalog_entity e ON e.kind=t.kind AND e.upstream_id=t.id
            CROSS JOIN artist_edge r INDEXED BY entity_artists ON r.entity_pk=e.pk""")
        connection.execute("DELETE FROM entity_library WHERE entity_pk IN (SELECT pk FROM artist_dirty)")
        connection.execute("""INSERT OR IGNORE INTO entity_library
            SELECT entity_pk,library_id FROM direct_library WHERE entity_pk IN
                (SELECT pk FROM artist_dirty)
            UNION SELECT artist_pk,library_id FROM artist_edge WHERE library_id!=-1
                AND artist_pk IN (SELECT pk FROM artist_dirty)""")
        connection.execute("""DELETE FROM song_album WHERE album_pk IN
            (SELECT pk FROM catalog_entity WHERE kind='album' AND upstream_id IN
                (SELECT id FROM affected WHERE kind='album'))""")
        connection.execute("""WITH songs AS (
            SELECT s.pk,s.album_id FROM affected t CROSS JOIN catalog_entity s
                ON s.kind=t.kind AND s.upstream_id=t.id WHERE t.kind='song' AND s.missing=0
            UNION SELECT s.pk,s.album_id FROM affected t
                CROSS JOIN catalog_entity s INDEXED BY entity_album
                ON s.album_id=t.id AND s.kind='song' WHERE t.kind='album' AND s.missing=0)
            INSERT OR IGNORE INTO song_album
            SELECT changed.pk,a.pk,coalesce(l.library_id,-1) FROM songs changed
            CROSS JOIN catalog_entity a ON a.kind='album' AND a.upstream_id=changed.album_id
            LEFT JOIN entity_library l ON l.entity_pk=changed.pk WHERE a.missing=0""")

    def upsert_songs(self, songs: Iterable[SongProjection]) -> None:
        from app.sync_sources import SyncBatch
        self.apply_batch(SyncBatch(songs=tuple(songs)))

    def upsert_albums(self, albums: Iterable[AlbumProjection]) -> None:
        from app.sync_sources import SyncBatch
        self.apply_batch(SyncBatch(albums=tuple(albums)))

    def upsert_artists(self, artists: Iterable[ArtistProjection]) -> None:
        from app.sync_sources import SyncBatch
        self.apply_batch(SyncBatch(artists=tuple(artists)))

    def upsert_edges(self, edges: Iterable[ArtistEdge]) -> None:
        from app.sync_sources import SyncBatch
        self.apply_batch(SyncBatch(artist_edges=tuple(edges)))

    @staticmethod
    def _prepare_delta_tables(connection):
        connection.execute("""CREATE TABLE IF NOT EXISTS delta_projection (
            kind TEXT NOT NULL, id TEXT NOT NULL, library INTEGER NOT NULL,
            signature TEXT NOT NULL, PRIMARY KEY(kind,id,library)) WITHOUT ROWID""")
        connection.execute("CREATE INDEX IF NOT EXISTS pending_artist ON pending_edge(artist_id)")
        connection.execute("CREATE INDEX IF NOT EXISTS short_by_lexeme ON short_posting(lexeme_id)")

    def _apply_rows(self, connection, batch, *, delta=False):
        from app.catalog_delta import batch_records, projection_signatures, record_ref

        connection.execute("CREATE TEMP TABLE affected(kind TEXT,id TEXT,PRIMARY KEY(kind,id)) "
                           "WITHOUT ROWID")
        connection.execute("CREATE TEMP TABLE artist_dirty(pk INTEGER PRIMARY KEY)")
        records = batch_records(batch)
        for kind, entity_id in {(ref.kind, ref.upstream_id) for ref in map(record_ref, records)}:
            if delta or kind != "artist":
                connection.execute("DELETE FROM delta_projection WHERE kind=? AND id=?",
                                   (kind, entity_id))
            if delta and kind == "artist":
                connection.execute("""DELETE FROM direct_library WHERE entity_pk IN
                    (SELECT pk FROM catalog_entity WHERE kind='artist' AND upstream_id=?)""",
                    (entity_id,))
        for record in records:
            ref = record_ref(record)
            if delta and connection.execute("SELECT 1 FROM catalog_deletion WHERE kind=? AND entity_id=?",
                                            (ref.kind, ref.upstream_id)).fetchone():
                continue
            self._upsert(connection, ref.kind, record)
        self._edges(connection, batch.artist_edges)
        self._resolve(connection)
        connection.executemany("INSERT OR REPLACE INTO delta_projection VALUES(?,?,?,?)",
                               projection_signatures(records, batch.artist_edges))

    def apply_batch(self, batch):
        validate_checkpoint(batch.checkpoint)
        checkpoint = json.dumps(batch.checkpoint, separators=(",", ":"), sort_keys=True)
        if len(checkpoint) >= 2048:
            raise ValueError("Unbounded catalog checkpoint")
        with self._transaction() as connection:
            self._prepare_delta_tables(connection)
            self._apply_rows(connection, batch)
            connection.execute("""INSERT INTO ingest_checkpoint VALUES(
                1,?,'manual','[]','v5',?,1,'',?,'{}','{}','')
                ON CONFLICT(singleton) DO UPDATE SET checkpoint=excluded.checkpoint""",
                (self._scope.source.source_key, NORMALIZER_VERSION, checkpoint))

    def record_proof(self, proof, source_kind, capabilities, *, delta_checkpoint=None):
        with self._transaction() as connection:
            libraries = proof["libraries"]
            connection.execute("""UPDATE ingest_checkpoint SET source_key=?,source_kind=?,
                library_ids=?,schema_fingerprint=?,normalizer_version=?,scan_marker=?,
                counts=?,capabilities=?,id_generation=? WHERE singleton=1""", (
                proof["source_key"], source_kind, json.dumps(libraries), proof["schema"],
                proof["normalizer"], json.dumps(proof["scan"]),
                json.dumps(dict(zip(_KINDS, _catalog_counts(connection), strict=True))),
                json.dumps(capabilities), _source_id_generation(proof)))
            if delta_checkpoint is not None:
                self._write_delta_checkpoint(connection, delta_checkpoint)

    @staticmethod
    def _write_delta_checkpoint(connection, checkpoint):
        row = json.dumps(checkpoint, separators=(",", ":"), sort_keys=True)
        validate_checkpoint(checkpoint)
        connection.execute("UPDATE ingest_checkpoint SET checkpoint=?,updated_at=? WHERE singleton=1",
                           (row, checkpoint.get("updated_at", "")))

    def apply_delta(self, delta, checkpoint, *, alias_path, phase, missing_refs):
        from app.catalog_delta import delta_batch
        from app.query_aliases import bind_catalog_aliases

        with self._transaction() as connection:
            self._prepare_delta_tables(connection)
            # The proof relation stores the authoritative role edges, including
            # those whose artist has yet to arrive.
            self._check_delta_edges(connection, delta)
            connection.execute("CREATE TEMP TABLE changed_lexeme(pk INTEGER PRIMARY KEY)")
            self._capture_lexemes(connection, delta)
            self._apply_rows(connection, delta_batch(delta), delta=True)
            connection.executemany("INSERT OR IGNORE INTO catalog_deletion VALUES(?,?,?)",
                                   ((ref.kind, ref.upstream_id, self._recovery_sequence)
                                    for ref in missing_refs.union(delta.tombstones)))
            for ref in delta.tombstones:
                self._apply_tombstone(connection, ref)
            if delta.tombstones:
                self._resolve(connection)
            phase("after_upserts")
            self._capture_lexemes(connection, delta)
            # Alias groups are a small, configured dictionary. The resolver
            # uses indexed lookups of its names against the changed snapshot.
            connection.execute("DELETE FROM alias_pending")
            connection.execute("DELETE FROM alias_target")
            bind_catalog_aliases(connection, self._generation_id, alias_path)
            self._refresh_delta_postings(connection)
            self._write_delta_checkpoint(connection, checkpoint)
            counts = _catalog_counts(connection)
            connection.execute("UPDATE ingest_checkpoint SET counts=? WHERE singleton=1",
                               (json.dumps(dict(zip(_KINDS, counts, strict=True))),))
            _check_integrity(connection)
            phase("before_commit")
        return GenerationManifest(self._generation_id, self._scope.source, True, *counts)

    @staticmethod
    def _capture_lexemes(connection, delta):
        from app.catalog_delta import record_ref

        refs = set(map(record_ref, delta.upserts)) | set(delta.tombstones)
        connection.executemany("""INSERT OR IGNORE INTO changed_lexeme
            SELECT el.lexeme_id FROM catalog_entity c CROSS JOIN entity_lexeme el ON el.entity_pk=c.pk
            WHERE c.kind=? AND c.upstream_id=?""", ((r.kind, r.upstream_id) for r in refs))

    @staticmethod
    def _check_delta_edges(connection, delta):
        from app.catalog_delta import record_ref

        upserts = set(map(record_ref, delta.upserts))
        for edge in delta.edges:
            for ref in (EntityRef("artist", edge.artist_id), EntityRef(edge.entity_kind, edge.entity_id)):
                if ref in upserts:
                    continue
                if not connection.execute(
                    "SELECT 1 FROM catalog_entity WHERE kind=? AND upstream_id=?",
                    (ref.kind, ref.upstream_id),
                ).fetchone():
                    # DB/API adapters provide explicit orphan evidence for the
                    # entity being updated. Arbitrary unproven edges are refused.
                    if ref.kind == "artist" and (
                        edge.to_dict() in delta.watermark.get("_source_orphan_edges", ())
                        and EntityRef(edge.entity_kind, edge.entity_id) in upserts
                    ):
                        continue
                    raise ValueError("Delta edge references an unknown endpoint")

    def _apply_tombstone(self, connection, ref):
        connection.execute("UPDATE catalog_entity SET missing=1 WHERE kind=? AND upstream_id=?",
                           (ref.kind, ref.upstream_id))
        connection.execute("DELETE FROM delta_projection WHERE kind=? AND id=?",
                           (ref.kind, ref.upstream_id))
        pk = connection.execute("SELECT pk FROM catalog_entity WHERE kind=? AND upstream_id=?",
                                (ref.kind, ref.upstream_id)).fetchone()
        if pk is None:
            return
        connection.execute("INSERT OR IGNORE INTO artist_dirty SELECT artist_pk FROM artist_edge "
                           "WHERE entity_pk=?", pk)
        connection.execute("DELETE FROM artist_edge WHERE entity_pk=? OR artist_pk=?", (*pk, *pk))
        connection.execute("DELETE FROM song_album WHERE song_pk=? OR album_pk=?", (*pk, *pk))
        connection.execute("DELETE FROM entity_library WHERE entity_pk=?", pk)
        connection.execute("DELETE FROM direct_library WHERE entity_pk=?", pk)
        connection.execute("DELETE FROM entity_lexeme WHERE entity_pk=?", pk)

    @staticmethod
    def _refresh_delta_postings(connection):
        connection.execute("""CREATE TEMP TABLE changed_token AS SELECT DISTINCT token
            FROM changed_lexeme c CROSS JOIN short_posting s ON s.lexeme_id=c.pk""")
        connection.execute("""CREATE TEMP TABLE unused_lexeme AS SELECT pk FROM changed_lexeme c
            WHERE NOT EXISTS(SELECT 1 FROM entity_lexeme WHERE lexeme_id=c.pk)""")
        connection.execute("DELETE FROM lexeme_trigram WHERE rowid IN (SELECT f.pk FROM lexeme_form f "
                           "JOIN unused_lexeme u ON u.pk=f.lexeme_id)")
        for table in ("typo_key", "short_posting", "lexeme_form", "lexeme_stat"):
            connection.execute(f"DELETE FROM {table} WHERE lexeme_id IN (SELECT pk FROM unused_lexeme)")
        connection.execute("DELETE FROM lexeme WHERE pk IN (SELECT pk FROM unused_lexeme)")
        connection.execute("""INSERT OR REPLACE INTO lexeme_stat SELECT l.pk,
            (SELECT count(*) FROM entity_lexeme e WHERE e.lexeme_id=l.pk),
            (SELECT count(*) FROM short_posting s WHERE s.lexeme_id=l.pk)
            FROM changed_lexeme c CROSS JOIN lexeme l ON l.pk=c.pk""")
        connection.execute("DELETE FROM posting_stat WHERE term IN (SELECT token FROM changed_token)")
        connection.execute("""INSERT INTO posting_stat SELECT t.token,count(*)
            FROM changed_token t CROSS JOIN short_posting s ON s.token=t.token GROUP BY t.token""")

    def set_projection(self, projection):
        self._projection = projection

    def reconcile(self, custom_aliases_path=None):
        from app.query_aliases import bind_catalog_aliases

        with self._transaction() as connection:
            projection = getattr(self, "_projection", None)
            verified = []
            if projection:
                verified = [(kind, ident, names) for (_, kind, ident), names
                            in projection.aliases.items()]
                for _, kind, ident in projection.hidden:
                    if kind == "album":
                        connection.execute("UPDATE catalog_entity SET album_id=NULL WHERE album_id=?",
                                           (ident,))
            if connection.execute("""SELECT 1 FROM pending_edge p
                LEFT JOIN catalog_entity a ON a.kind='artist' AND a.upstream_id=p.artist_id
                LEFT JOIN catalog_entity e ON e.kind=p.entity_kind AND e.upstream_id=p.entity_id
                WHERE a.pk IS NULL OR e.pk IS NULL LIMIT 1""").fetchone():
                raise ValueError("Source contains unresolved required artist relations")
            if connection.execute("""SELECT 1 FROM catalog_entity s
                LEFT JOIN catalog_entity a ON a.kind='album' AND a.upstream_id=s.album_id
                WHERE s.kind='song' AND s.album_id IS NOT NULL AND a.pk IS NULL LIMIT 1
                """).fetchone():
                raise ValueError("Source contains unresolved required album relations")
            bind_catalog_aliases(connection, self._generation_id, custom_aliases_path, verified)
            connection.execute("DELETE FROM lexeme_stat")
            connection.execute("""INSERT INTO lexeme_stat SELECT l.pk,
                (SELECT count(*) FROM entity_lexeme e WHERE e.lexeme_id=l.pk),
                (SELECT count(*) FROM short_posting s WHERE s.lexeme_id=l.pk)
                FROM lexeme l""")
            connection.execute("DELETE FROM posting_stat")
            connection.execute("INSERT INTO posting_stat SELECT token,count(*) FROM short_posting "
                               "GROUP BY token")

    def verify(self) -> GenerationManifest:
        with self._transaction() as connection:
            _check_integrity(connection)
            counts = _catalog_counts(connection)
        return GenerationManifest(self._generation_id, self._scope.source, True, *counts)

    def abort(self) -> None:
        with self._lock:
            if self._published is None and not self._aborted:
                self.release()
                self._backend._discard_build(self)
                self._aborted = True


class SQLiteSearchBackend:
    """Build immutable catalogs beside the live one and switch a durable pointer."""

    def __init__(
        self, directory: str | Path, source_identity: SourceIdentity | None = None, *,
        index_path: str | Path | None = None, legacy_directory=None,
    ):
        self.directory = Path(directory).resolve()
        index_name = str(Path(index_path).resolve()) if index_path is not None else str(self.directory)
        self._index_identity = hashlib.sha256(os.fsencode(index_name)).hexdigest()
        self.source_identity = _safe_source(source_identity)
        self._configured_source = self.source_identity
        self.legacy_directory = Path(legacy_directory) if legacy_directory else None
        self.publication_lock = nullcontext
        self._id_readers = threading.BoundedSemaphore(4)

    def _scope(self, source: SourceIdentity | None = None) -> _Scope | None:
        source = _safe_source(source)
        if self._configured_source is not None:
            if source is not None and source != self._configured_source:
                raise ValueError("Catalog build source differs from backend source")
            source = self._configured_source
        default = _read_json(self.directory / "source.json")
        if default is not None:
            default = SourceIdentity.from_dict(default)
        source = source or self.source_identity or default
        if source is None:
            return None
        directory = self.directory
        if source != default:
            identity = json.dumps(source.to_dict(), sort_keys=True).encode()
            directory /= ".source-" + hashlib.sha256(identity).hexdigest()
        return _Scope(directory, self._index_identity, source)

    @contextmanager
    def _legacy_snapshot(self):
        root = self.legacy_directory
        source = self.source_identity
        if root is None or not root.exists() or source is None:
            yield None
            return
        default = _read_json(root / "source.json")
        if default != source.to_dict():
            root = root / (".source-" + hashlib.sha256(
                json.dumps(source.to_dict(), sort_keys=True).encode()).hexdigest())
        if not root.exists():
            yield None
            return
        scope = _Scope(root, self._index_identity, source)
        with _directory_lock(root, exclusive=False):
            pointer = scope.pointer()
            active = pointer["active"]
            if active is None:
                yield None
                return
            manifest = scope.manifest(active)
            database = root / active / _DATABASE
            _file_identity(database)
            with os.fdopen(os.open(database, os.O_RDONLY | os.O_NOFOLLOW), "rb") as handle:
                fcntl.flock(handle, fcntl.LOCK_SH)
                with closing(sqlite3.connect(database.as_uri() + "?mode=ro&immutable=1",
                                             uri=True)) as connection:
                    identity = connection.execute(
                        "SELECT index_identity,source_identity,generation_id FROM generation_identity "
                        "WHERE singleton=1").fetchone()
                    if (connection.execute("PRAGMA application_id").fetchone()
                            != (INDEX_DB_APPLICATION_ID,)
                            or connection.execute("PRAGMA user_version").fetchone() != (4,)
                            or identity != (scope.index_identity, scope.source_token, active)):
                        raise RuntimeError("Legacy v4 compatibility identity validation failed")
                    deleted = _read_json(root / "deleted.json")
                    if (not isinstance(deleted, dict) or type(deleted.get("sequence")) is not int
                            or not isinstance(deleted.get("entities"), dict)):
                        raise RuntimeError("Legacy v4 deletion evidence is missing or invalid")
                    for kind, entities in deleted["entities"].items():
                        if kind not in _KINDS or not isinstance(entities, dict) or any(
                            not isinstance(key, str) or type(epoch) is not int
                            or not 0 <= epoch <= deleted["sequence"]
                            for key, epoch in entities.items()
                        ):
                            raise RuntimeError("Legacy v4 deletion evidence is invalid")
                    yield connection, manifest, pointer["revision"], deleted

    def _inherit_legacy_deletions(self, session, database):
        with self._legacy_snapshot() as legacy:
            if legacy is None:
                return
            with closing(_readonly(database, session._scope, session._generation_id)) as catalog:
                proof = catalog.execute("SELECT source_key,source_kind FROM ingest_checkpoint").fetchone()
            instance = proof[0] if proof and proof[1] != "manual" else ""
            with closing(session._scope.deletion_connection()) as deleted, deleted:
                for kind, entities in legacy[3]["entities"].items():
                    for entity_id in entities:
                        deleted.execute("INSERT OR IGNORE INTO catalog_deletion VALUES(?,?,?,?)",
                                        (kind, entity_id, legacy[3]["sequence"], instance))
                deleted.execute("UPDATE deletion_state SET epoch=max(epoch,?) WHERE singleton=1",
                                (legacy[3]["sequence"],))

    def _confirm_missing(self, session, pointer, database):
        """Full, verified source observations persist deletions across rollback."""
        if pointer["active"] is None:
            return
        previous = session._scope.directory / pointer["active"] / _DATABASE
        with (closing(_readonly(database, session._scope, session._generation_id)) as fresh,
              closing(_readonly(previous, session._scope, pointer["active"])) as old):
            sql = "SELECT source_key,source_kind,id_generation,library_ids FROM ingest_checkpoint"
            proof, old_proof = fresh.execute(sql).fetchone(), old.execute(sql).fetchone()
            if (proof is None or old_proof is None or proof[1] == "manual"
                    or proof != old_proof):
                return
        with closing(session._scope.deletion_connection()) as deleted:
            deleted.execute("ATTACH ? AS old", (previous.as_uri()+"?mode=ro&immutable=1",))
            deleted.execute("ATTACH ? AS fresh", (database.as_uri()+"?mode=ro&immutable=1",))
            with deleted:
                epoch = deleted.execute("SELECT epoch+1 FROM deletion_state WHERE singleton=1"
                                        ).fetchone()[0]
                inserted = deleted.execute("""INSERT INTO main.catalog_deletion
                    SELECT o.kind,o.upstream_id,?,? FROM old.catalog_entity o
                    LEFT JOIN fresh.catalog_entity n ON n.kind=o.kind AND n.upstream_id=o.upstream_id
                    WHERE n.pk IS NULL OR n.missing=1
                    ON CONFLICT DO NOTHING""", (epoch, proof[0])).rowcount
                if inserted:
                    deleted.execute("UPDATE deletion_state SET epoch=? WHERE singleton=1", (epoch,))
        _sync(session._scope.directory / "deletions.db")

    def begin_generation(self, source_identity: SourceIdentity) -> _SQLiteBuildSession:
        source_identity = _safe_source(source_identity)
        if not source_identity.source_key:
            raise ValueError("Catalog source key must not be blank")
        self.directory.mkdir(parents=True, exist_ok=True)
        with _directory_lock(self.directory, exclusive=True):
            if self._configured_source is None and _read_json(
                self.directory / "source.json",
            ) is None:
                _write_json(self.directory / "source.json", source_identity.to_dict())
            scope = self._scope(source_identity)
            scope.directory.mkdir(exist_ok=True)
            _sync(self.directory.parent)
            _sync(self.directory)
        with _directory_lock(scope.directory, exclusive=True):
            sequence = scope.sequence(create=True)
            return _SQLiteBuildSession(self, scope, sequence)

    def resume_generation(self, stage_id):
        scope = self._scope()
        if scope is None:
            raise RuntimeError("No source bound for stage resumption")
        with _directory_lock(scope.directory, exclusive=True):
            return _SQLiteBuildSession.resume(self, scope, stage_id)

    def _discard_build(self, session: _SQLiteBuildSession) -> None:
        scope = session._scope
        with _directory_lock(scope.directory, exclusive=True):
            pointer = scope.pointer()
            if session._generation_id in (pointer["active"], pointer["previous"]):
                return
            registered = scope.registry()
            if session._generation_id in registered:
                scope.collect(pointer, registered)
            if session._stage.exists():
                scope.remove_object(session._generation_id, session._stage)

    def publish_generation(self, session: CatalogBuildSession, *, delta_manifest=None,
                           expected_pointer=None, delta_deletions=()) -> GenerationManifest:
        if not isinstance(session, _SQLiteBuildSession) or session._backend is not self:
            raise ValueError("Catalog build belongs to a different backend")
        scope, generation_id = session._scope, session._generation_id
        with self.publication_lock(), session._lock:
            if session._published is not None:
                _sync(scope.directory)
                return session._published
            with _directory_lock(scope.directory, exclusive=True):
                pointer = scope.pointer()
                if expected_pointer is not None and (
                    pointer != expected_pointer or pointer["active"] in self._disabled_generations(scope)
                ):
                    from app.catalog_delta import GenerationConflict

                    raise GenerationConflict("Catalog changed before publishing shadow")
                scope.sequence()
                registered = scope.registry()
                scope.collect(pointer, registered)
                target = scope.directory / generation_id
                if target.exists() or target.is_symlink():
                    raise RuntimeError("Catalog generation directory already exists")
                manifest = delta_manifest if delta_manifest is not None else session.verify()
                identity = _file_identity(session._stage / _DATABASE)
                space = os.statvfs(session._stage)
                if space.f_bavail * space.f_frsize < max(identity[2], 1024 * 1024):
                    raise RuntimeError("Insufficient free space to publish a standalone catalog")
                _sync(session._stage / _DATABASE)
                owned = scope.prepare_manifest(generation_id, session._stage, manifest, pointer["revision"])
                moved = False
                try:
                    registered.add(generation_id)
                    scope.save_registry(registered)
                    _rename_exclusive(session._stage, target)
                    moved = True
                    _sync(scope.directory)
                    database = target / _DATABASE
                    scope.check_object(target, owned)
                    if _file_identity(database) != identity:
                        raise RuntimeError("Catalog database changed during publication")
                    if pointer["active"] is None:
                        self._inherit_legacy_deletions(session, database)
                    if delta_deletions:
                        # Commit confirmed absence before exposing the verified
                        # generation or allowing a rollback to its predecessor.
                        self._carry_delta_deletions(scope, generation_id, refs=delta_deletions)
                    if delta_manifest is None and pointer["active"] is not None:
                        self._carry_delta_deletions(scope, pointer["active"])
                        if pointer["active"] not in self._disabled_generations(scope):
                            self._confirm_missing(session, pointer, database)
                    if os.getenv("M4_STATE_DIR"):
                        # Only published, inode-verified catalogs are visible to the Edge group.
                        os.fchmod(session._lease_fd, 0o750)
                        _sync(target)
                    _write_json(scope.directory / "active.json", {
                        "active": generation_id, "previous": pointer["active"],
                        "revision": uuid4().hex,
                    })
                except BaseException as exc:
                    # A rename can succeed even if its durability confirmation fails.
                    try:
                        current = scope.pointer()
                        if current["active"] == generation_id:
                            session._published = manifest
                            session.release()
                            self.source_identity = scope.source
                            _sync(scope.directory)
                        else:
                            if moved:
                                info = target.lstat()
                                leased = os.fstat(session._lease_fd)
                                if (info.st_dev, info.st_ino) != (leased.st_dev, leased.st_ino):
                                    raise RuntimeError("Published directory changed during recovery")
                                _rename_exclusive(target, session._stage)
                            registered.discard(generation_id)
                            scope.save_registry(registered)
                    except (OSError, RuntimeError) as recovery_error:
                        exc.add_note(f"Catalog publication recovery deferred: {recovery_error}")
                    raise
                session._published = manifest
                session.release()
                self.source_identity = scope.source
                try:
                    scope.collect(scope.pointer(), registered)
                except (OSError, RuntimeError, sqlite3.DatabaseError):
                    _LOG.exception("Catalog pointer committed; garbage collection deferred")
        return manifest

    @staticmethod
    def _disabled_generations(scope):
        ids = _read_json(scope.directory / "delta-disabled.json", default=[])
        if not isinstance(ids, list) or not all(_generation_id(i) for i in ids):
            raise RuntimeError("Invalid delta generation quarantine")
        return ids

    def disable_delta_generation(self, generation=None, *, reason):
        scope = self._scope()
        if scope is None or not scope.directory.exists():
            return
        with _directory_lock(scope.directory, exclusive=True):
            pointer = scope.pointer()
            if pointer["active"] is not None and generation in (None, pointer["active"]):
                # A proven mismatch applies to both candidates for rollback.
                stale = set(self._disabled_generations(scope)) & scope.registry()
                stale.update(i for i in (pointer["active"], pointer["previous"]) if i is not None)
                _write_json(scope.directory / "delta-disabled.json", sorted(stale))
                _LOG.warning("Catalog generation disabled following delta evidence: %s", reason)

    @staticmethod
    def _read_delta_checkpoint(lease):
        if lease.connection is None or lease.manifest is None:
            return {}
        if not isinstance(lease, _ReadLease):
            return {}
        row = lease.connection.execute("SELECT checkpoint,updated_at,source_kind FROM ingest_checkpoint"
                                       " WHERE source_kind IN ('db','api')").fetchone()
        proof = lease.connection.execute("SELECT proof FROM build_state WHERE singleton=1").fetchone()
        if row is None or proof is None:
            return {}
        return {**json.loads(row[0]), "updated_at": row[1], "source_kind": row[2],
                "proof": json.loads(proof[0]),
                "generation": lease.generation_id, "revision": lease.revision}

    def delta_checkpoint(self):
        with self.read_lease() as lease:
            checkpoint = self._read_delta_checkpoint(lease)
            if checkpoint:
                queued = _read_json(lease.scope.directory / "delta-rebuild.json", default={})
                if queued.get("revision") == lease.revision:
                    checkpoint.update(queued)
            return checkpoint

    @staticmethod
    def _queue_rebuild(lease, current, reason, *, disabled=False):
        fields = {"full_rebuild_required": True, "reason": reason}
        if disabled:
            fields["disabled"] = True
        scope = lease.scope
        with _directory_lock(scope.directory, exclusive=True):
            if scope.pointer()["revision"] == lease.revision:
                _write_json(scope.directory / "delta-rebuild.json",
                            {"revision": lease.revision, **fields})
        return {**current, **fields}

    @staticmethod
    def _delta_closure(connection, refs, edges, cap):
        from app.catalog_delta import ClosureLimit

        original = sorted((ref.kind, ref.upstream_id) for ref in refs)
        if len(original) > cap:
            raise ClosureLimit("Delta entities exceed dependency limit")
        originals = json.dumps(original)
        rows = connection.execute("""WITH changed(kind,id) AS (
            SELECT value->>0,value->>1 FROM json_each(?)
        )
        SELECT kind,id FROM changed
        UNION ALL SELECT 'album',s.album_id FROM changed t
            CROSS JOIN catalog_entity s ON s.kind=t.kind AND s.upstream_id=t.id
            WHERE t.kind='song' AND s.album_id IS NOT NULL
        UNION ALL SELECT s.kind,s.upstream_id FROM changed t
            CROSS JOIN catalog_entity s INDEXED BY entity_album ON s.album_id=t.id AND s.kind='song'
            WHERE t.kind='album'
        UNION ALL SELECT p.entity_kind,p.entity_id FROM changed t
            CROSS JOIN pending_edge p ON p.artist_id=t.id WHERE t.kind='artist'
        UNION ALL SELECT 'artist',p.artist_id FROM changed t
            CROSS JOIN pending_edge p INDEXED BY pending_entity ON p.entity_kind=t.kind
            AND p.entity_id=t.id""", (originals,))
        closure = {EntityRef("artist", edge.artist_id) for edge in edges}
        with closing(rows):
            for row in rows:
                closure.add(EntityRef(*row))
                if len(closure) > cap:
                    raise ClosureLimit("Delta dependencies exceed closure limit")
        return closure

    def delta_changes(self, checkpoint, records, edges, max_closure):
        from app.catalog_delta import GenerationConflict, projection_signatures, record_ref

        with self.read_lease() as lease:
            if (lease.generation_id != checkpoint.get("generation")
                    or lease.revision != checkpoint.get("revision") or lease.connection is None):
                raise GenerationConflict("Catalog changed during source scan")
            connection = lease.connection
            proposed = {}
            for kind, identity, library, signature in projection_signatures(records, edges):
                proposed.setdefault(EntityRef(kind, identity), {})[library] = signature
            existing = {}
            if connection.execute("SELECT 1 FROM sqlite_master WHERE name='delta_projection'").fetchone():
                keys = json.dumps([(ref.kind, ref.upstream_id) for ref in proposed])
                for kind, identity, library, signature in connection.execute("""
                    SELECT p.kind,p.id,p.library,p.signature FROM json_each(?) x
                    CROSS JOIN delta_projection p ON p.kind=x.value->>0 AND p.id=x.value->>1""",
                    (keys,),
                ):
                    existing.setdefault(EntityRef(kind, identity), {})[library] = signature
            changed = {ref for ref, values in proposed.items() if existing.get(ref) != values}
            edges = [e for e in edges if EntityRef(e.entity_kind, e.entity_id) in changed]
            self._delta_closure(connection, changed, edges, max_closure)
            orphans = tuple(edge for edge in edges if EntityRef("artist", edge.artist_id) not in changed
                            and not connection.execute("SELECT 1 FROM catalog_entity "
                                "WHERE kind='artist' AND upstream_id=?", (edge.artist_id,)).fetchone())
            return [r for r in records if record_ref(r) in changed], edges, orphans

    @contextmanager
    def _delta_writer(self, scope):
        lock = scope.directory / ".delta-writer"
        lock.mkdir(mode=0o700, exist_ok=True)
        with _directory_lock(lock, exclusive=True):
            yield

    def apply_catalog_delta(self, delta, expected_generation, *, on_phase=None):
        from app.catalog_delta import (
            DEFAULT_MAX_CLOSURE,
            ClosureLimit,
            GenerationConflict,
            _hash,
            alias_fingerprint,
            confirmed_inventory,
            manifest_difference,
            record_ref,
            stamp_time,
        )

        if not _generation_id(expected_generation):
            raise GenerationConflict("Missing expected catalog generation")
        scope = self._scope()
        if scope is None or not scope.directory.exists() or self.source_identity != delta.source_identity:
            raise GenerationConflict("Delta does not belong to this catalog source")
        digest = _hash((delta.boundary_digest, [item.to_dict() for item in delta.upserts],
                        [edge.to_dict() for edge in delta.edges],
                        [ref.to_dict() for ref in delta.tombstones], delta.watermark.get("updated_at")))
        phase = on_phase or (lambda _: None)
        with self._delta_writer(scope), self.read_lease(allow_disabled=True) as lease:
            current = self._read_delta_checkpoint(lease)
            if not current or current["source_kind"] != delta.kind:
                raise GenerationConflict("Active catalog has no proven delta checkpoint")
            with _directory_lock(scope.directory, exclusive=False):
                pointer = scope.pointer()
                if pointer["revision"] != lease.revision or pointer["active"] != lease.generation_id:
                    raise GenerationConflict("Catalog changed before preparing shadow")
            if lease.generation_id != expected_generation:
                raise GenerationConflict("Unexpected active catalog generation")
            if current.get("delta_digest") == digest and (
                delta.generation in (lease.generation_id, current.get("delta_base_generation"))
            ):
                return current
            if (delta.generation != expected_generation
                    or delta.watermark.get("revision") != lease.revision):
                raise GenerationConflict("Delta has a stale catalog revision")
            if not delta.complete:
                return self._queue_rebuild(lease, current, delta.watermark.get("reason", "incomplete"),
                                           disabled=delta.watermark.get("disabled") is True)
            if pointer["active"] in self._disabled_generations(scope):
                return self._queue_rebuild(lease, current, "manifest")
            proof = delta.watermark.get("proof", current["proof"])
            reason = manifest_difference(current["proof"], proof)
            if reason is not None:
                self.disable_delta_generation(lease.generation_id, reason=reason)
                return self._queue_rebuild(lease, current, "manifest_" + reason)
            if list(delta.library) != current["proof"]["libraries"]:
                return self._queue_rebuild(lease, current, "library_evidence")
            if delta.tombstones and not confirmed_inventory(delta, current):
                return self._queue_rebuild(lease, current, "unstable_inventory")
            alias_path = getattr(self, "_delta_alias_path", None)
            alias_version = alias_fingerprint(alias_path)
            if current.get("aliases") not in (None, alias_version):
                return self._queue_rebuild(lease, current, "alias_dictionary_changed")
            high = delta.watermark.get("updated_at") or current.get("updated_at", "")
            old = current.get("updated_at")
            if old and high and stamp_time(old) >= stamp_time(high):
                high = old
            if not delta.upserts and not delta.edges and not delta.tombstones and high == old:
                return current
            refs = set(map(record_ref, delta.upserts)) | set(delta.tombstones)
            try:
                closure = self._delta_closure(lease.connection, refs, delta.edges,
                                              delta.watermark.get("max_closure", DEFAULT_MAX_CLOSURE))
                closure.update(EntityRef("album", item.album_id) for item in delta.upserts
                               if isinstance(item, SongProjection) and item.album_id is not None)
                if len(closure) > delta.watermark.get("max_closure", DEFAULT_MAX_CLOSURE):
                    raise ClosureLimit("New album dependencies exceed closure limit")
            except ClosureLimit:
                return self._queue_rebuild(lease, current, "closure_limit")
            checkpoint = {
                "updated_at": high, "delta_digest": digest, "aliases": alias_version,
                "delta_base_generation": delta.generation,
            }
            if "last_full_inventory_at" in current:
                checkpoint["last_full_inventory_at"] = current["last_full_inventory_at"]
            missing_refs = {record_ref(record) for record in delta.upserts if record.missing}
            with _directory_lock(scope.directory, exclusive=True):
                if scope.pointer() != pointer:
                    raise GenerationConflict("Catalog changed before copying shadow")
                session = _SQLiteBuildSession(self, scope, scope.sequence(),
                                              snapshot=scope.directory / lease.generation_id / _DATABASE)
            try:
                manifest = session.apply_delta(delta, checkpoint, alias_path=alias_path, phase=phase,
                                               missing_refs=missing_refs)
                if alias_fingerprint(alias_path) != alias_version:
                    session.abort()
                    return self._queue_rebuild(lease, current, "alias_dictionary_changed")
                phase("before_pointer")
                self.publish_generation(session, delta_manifest=manifest, expected_pointer=pointer,
                                        delta_deletions=missing_refs)
            except BaseException:
                session.abort()
                raise
            return self.delta_checkpoint()

    def recover_catalog_deltas(self):
        scope = self._scope()
        if scope is None or not scope.directory.exists():
            return
        with self._delta_writer(scope), _directory_lock(scope.directory, exclusive=True):
            pointer = scope.pointer()
            scope.collect(pointer, scope.registry())
            for stage in scope.directory.glob(".delta-*"):
                generation_id = stage.name.removeprefix(".delta-")
                if _generation_id(generation_id):
                    try:
                        self._recover_delta_stage(scope, generation_id, stage)
                    except (OSError, RuntimeError, sqlite3.DatabaseError):
                        _LOG.exception("Catalog recovery retained an unverifiable shadow")

    @staticmethod
    def _recover_delta_stage(scope, generation_id, stage):
        owned = _read_json(scope.directory / "objects.json", default={}).get(generation_id)
        if not owned:
            return
        info = stage.lstat()
        if not stat.S_ISDIR(info.st_mode) or [info.st_dev, info.st_ino] != owned["directory"]:
            return
        journal = stage / (_DATABASE + "-journal")
        files = set(os.listdir(stage))
        if files - set(owned["files"]) == {journal.name}:
            info = journal.lstat()
            database = stage / _DATABASE
            db_info = database.lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1
                    or not stat.S_ISREG(db_info.st_mode)
                    or [db_info.st_dev, db_info.st_ino] != owned["files"][_DATABASE]):
                return
            # SQLite rolls back a hot rollback journal before this identity
            # query. Both the writer mutex and object registry pin the stage.
            with closing(sqlite3.connect(database.as_uri() + "?mode=rw", uri=True)) as connection:
                _require_catalog(connection, scope, generation_id)
        scope.remove_object(generation_id, stage)

    @staticmethod
    def _carry_delta_deletions(scope, generation, *, refs=None):
        database = scope.directory / generation / _DATABASE
        with closing(_readonly(database, scope, generation)) as catalog:
            proof = catalog.execute("SELECT source_key,source_kind FROM ingest_checkpoint").fetchone()
            if proof is None or proof[1] == "manual":
                return
            if refs is None:
                recorded = catalog.execute("SELECT kind,entity_id,epoch FROM catalog_deletion").fetchall()
            else:
                # Visit only this delta's keys, even when the shadow has a long
                # history of previously published deletions.
                recorded = catalog.execute("""SELECT d.kind,d.entity_id,d.epoch
                    FROM json_each(?) refs CROSS JOIN catalog_deletion d
                    ON d.kind=json_extract(refs.value,'$[0]')
                    AND d.entity_id=json_extract(refs.value,'$[1]')""",
                    (json.dumps([(ref.kind, ref.upstream_id) for ref in refs]),)).fetchall()
        if not recorded:
            return
        with closing(scope.deletion_connection()) as connection, connection:
            connection.execute("PRAGMA synchronous=FULL")
            connection.executemany("INSERT OR IGNORE INTO catalog_deletion VALUES(?,?,?,?)",
                                   ((*row, proof[0]) for row in recorded))
            connection.execute("UPDATE deletion_state SET epoch=max(epoch,?)",
                               (max(row[2] for row in recorded),))

    def active_manifest(self) -> GenerationManifest | None:
        scope = self._scope()
        if scope is None or not scope.directory.exists():
            return None
        with _directory_lock(scope.directory, exclusive=False):
            active = scope.pointer()["active"]
            return scope.manifest(active) if active else None

    def rollback_generation(self) -> GenerationManifest:
        with ExitStack() as resources:
            return self._rollback_generation(resources)

    def _rollback_generation(self, resources):
        scope = self._scope()
        if scope is None or not scope.directory.exists():
            raise RuntimeError("No previous catalog generation")
        with _directory_lock(scope.directory, exclusive=False):
            scope.sequence()
            pointer = scope.pointer()
            previous = pointer["previous"]
            if previous is None or previous in self._disabled_generations(scope):
                raise RuntimeError("No previous catalog generation")
            manifest = scope.manifest(previous)
            database = scope.directory / previous / _DATABASE
            identity = _file_identity(database)
            handle = os.open(database, os.O_RDONLY | os.O_NOFOLLOW)
            resources.callback(os.close, handle)
            fcntl.flock(handle, fcntl.LOCK_SH)
            info = os.fstat(handle)
            if (info.st_dev, info.st_ino) != identity[:2]:
                raise RuntimeError("Rollback lease inode changed")
            connection = _readonly(database, scope, previous)
        # FTS5's integrity command requires a writable connection. Use a scratch
        # database so validation cannot mutate a published generation.
        with (
            closing(connection),
            tempfile.TemporaryDirectory(dir=scope.directory) as directory,
            closing(sqlite3.connect(Path(directory) / _DATABASE)) as snapshot,
        ):
            connection.backup(snapshot)
            _check_integrity(snapshot)
            if _catalog_counts(snapshot) != (
                manifest.song_count, manifest.album_count, manifest.artist_count,
            ):
                raise sqlite3.DatabaseError("Catalog database counts differ from its manifest")
        with _directory_lock(scope.directory, exclusive=True):
            if (scope.pointer() != pointer or scope.manifest(previous) != manifest
                    or _file_identity(database) != identity):
                raise RuntimeError("Catalog rollback target changed during verification")
            registered = scope.registry()
            scope.collect(pointer, registered)
            self._carry_delta_deletions(scope, pointer["active"])
            updated = {
                "active": previous, "previous": pointer["active"], "revision": uuid4().hex,
            }
            try:
                _write_json(scope.directory / "active.json", updated)
            except OSError:
                if scope.pointer() != updated:
                    raise
                _sync(scope.directory)
        return manifest

    def mark_deleted(self, kind: str, entity_id: str) -> None:
        kind = _kind(kind)
        if not isinstance(entity_id, str) or not entity_id:
            raise ValueError("Catalog deletion requires an entity ID")
        scope = self._scope()
        if scope is None:
            raise RuntimeError("No catalog source selected")
        scope.directory.mkdir(parents=True, exist_ok=True)
        with (
            _directory_lock(scope.directory, exclusive=True),
            closing(scope.deletion_connection(create=True)) as connection,
            connection,
        ):
            epoch = connection.execute(
                "UPDATE deletion_state SET epoch=epoch+1 WHERE singleton=1 RETURNING epoch"
            ).fetchone()[0]
            instance = ""
            active = scope.pointer()["active"]
            if active:
                with closing(_readonly(scope.directory / active / _DATABASE, scope, active)) as catalog:
                    row = catalog.execute("SELECT source_key,source_kind FROM ingest_checkpoint").fetchone()
                    if row and row[1] != "manual":
                        instance = row[0]
            connection.execute("INSERT INTO catalog_deletion VALUES(?,?,?,?) "
                               "ON CONFLICT DO UPDATE SET epoch=excluded.epoch",
                               (kind, entity_id, epoch, instance))
        _sync(scope.directory / "deletions.db")

    def collect_garbage(self):
        scope = self._scope()
        if scope is not None and scope.directory.exists():
            with _directory_lock(scope.directory, exclusive=True):
                scope.collect(scope.pointer(), scope.registry())

    @contextmanager
    def read_lease(self, *, control=None, allow_disabled=False):
        scope = self._scope()
        if scope is None or not scope.directory.exists():
            if control is None and not os.getenv("M4_CONTROL_SOCKET"):
                with self._legacy_snapshot() as legacy:
                    if legacy is not None:
                        yield _LegacyReadLease(*legacy)
                        return
            yield _ReadLease(None, None, None)
            return
        with ExitStack() as resources:
            disabled = False
            with _directory_lock(scope.directory, exclusive=False, wait=control is None):
                pointer = scope.pointer()
                active = pointer["active"]
                disabled = (active is not None and not allow_disabled
                            and active in self._disabled_generations(scope))
                if active is not None and not disabled:
                    manifest = scope.manifest(active)
                    directory = scope.directory / active
                    handle = resources.enter_context(os.fdopen(os.open(
                        directory / _DATABASE, os.O_RDONLY | os.O_NOFOLLOW), "rb"))
                    fcntl.flock(handle, fcntl.LOCK_SH if control is None
                                else fcntl.LOCK_SH | fcntl.LOCK_NB)
                    identity = _file_identity(directory / _DATABASE)
                    info = os.fstat(handle.fileno())
                    if (info.st_dev, info.st_ino) != identity[:2]:
                        raise RuntimeError("Catalog lease inode changed")
                    options = {"control": control} if control is not None else {}
                    connection = _readonly(directory / _DATABASE, scope, active, **options)
                    resources.callback(_close_reader, connection, control)
                    if _file_identity(directory / _DATABASE) != identity:
                        raise RuntimeError("Catalog lease path changed during open")
                    if os.getenv("M4_CONTROL_SOCKET"):
                        from app.m4_control.ipc import DeletionReader

                        deletions = DeletionReader(scope)
                    else:
                        deletions = scope.deletion_connection(readonly=True, **options)
                        resources.callback(_close_reader, deletions, control)
                    lease = _ReadLease(connection, manifest, scope, deletions, pointer["revision"])
            if disabled:
                yield _ReadLease(None, None, None)
                return
            if active is not None:
                yield lease
                return
            if control is None and not os.getenv("M4_CONTROL_SOCKET"):
                with self._legacy_snapshot() as legacy:
                    if legacy is not None:
                        yield _LegacyReadLease(*legacy)
                        return
            yield _ReadLease(None, None, None)

    def search_candidates(self, request: SearchRequest) -> CandidateSet:
        with self.read_lease() as lease:
            return lease.search_candidates(request)

    def search_ids(self, request: SearchRequest, *, budget: QueryBudget | None = None
                   ) -> CandidateSet:
        from app.search_recall import RecallControl, SearchStopped, recall_ids, validate_request

        control = RecallControl(budget if budget is not None else QueryBudget())
        validate_request(request)
        try:
            control.check()
            if not self._id_readers.acquire(blocking=False):
                return CandidateSet(stop_reason="unavailable")
            try:
                with self.read_lease(control=control) as lease:
                    return recall_ids(lease, request, control)
            finally:
                self._id_readers.release()
        except SearchStopped as exc:
            return CandidateSet(truncated=True, stop_reason=exc.reason)
        except sqlite3.DatabaseError as exc:
            try:
                control.interrupted(exc)
            except SearchStopped as stopped:
                return CandidateSet(truncated=True, stop_reason=stopped.reason)
            return CandidateSet(stop_reason="unavailable")
        except (OSError, RuntimeError, ValueError):
            return CandidateSet(stop_reason="unavailable")


class _ReadLease:
    def __init__(self, connection, manifest, scope, deletions=None, revision=None):
        self.connection, self.manifest, self.scope = connection, manifest, scope
        self.generation_id = manifest.generation_id if manifest else None
        self.revision = revision
        self.deletions = deletions

    def entities(self, *, kind=None, after=0, limit=100):
        """A bounded keyset page from this generation, with real IDs and narrow fields."""
        if self.connection is None:
            return ()
        self.connection.row_factory = sqlite3.Row
        rows = self.connection.execute(
            "SELECT * FROM catalog_entity WHERE pk>? AND (? IS NULL OR kind=?) ORDER BY pk LIMIT ?",
            (after, kind, kind, min(max(limit, 0), 500)))
        return tuple(dict(row) for row in rows)

    def evidence(self, entity_pk):
        """Role/library edges and typed forms use the same immutable reader lease."""
        if self.connection is None:
            return {"libraries": (), "edges": (), "forms": ()}
        self.connection.row_factory = sqlite3.Row
        return {
            "libraries": tuple(row[0] for row in self.connection.execute(
                "SELECT library_id FROM entity_library WHERE entity_pk=? ORDER BY library_id",
                (entity_pk,))),
            "edges": tuple(dict(row) for row in self.connection.execute(
                "SELECT a.upstream_id AS artist_id,e.role,e.library_id FROM artist_edge e "
                "JOIN catalog_entity a ON a.pk=e.artist_pk WHERE e.entity_pk=? "
                "ORDER BY e.artist_pk,e.role,e.library_id", (entity_pk,))),
            "forms": tuple(dict(row) for row in self.connection.execute(
                "SELECT f.lexeme_id,f.form_type,f.form,s.document_frequency,s.posting_count "
                "FROM entity_lexeme e JOIN lexeme_form f ON f.lexeme_id=e.lexeme_id "
                "LEFT JOIN lexeme_stat s ON s.lexeme_id=f.lexeme_id "
                "WHERE e.entity_pk=? ORDER BY f.pk", (entity_pk,))),
        }

    def deletion(self, kind, entity_id):
        if self.deletions is None:
            return None
        proof = self.connection.execute(
            "SELECT source_key,source_kind FROM ingest_checkpoint").fetchone()
        instance = proof[0] if proof and proof[1] != "manual" else ""
        if hasattr(self.deletions, "deletion"):
            return self.deletions.deletion(_kind(kind), entity_id, instance)
        row = self.deletions.execute("SELECT epoch FROM catalog_deletion WHERE kind=? AND entity_id=? "
                                     "AND instance_key IN ('',?) ORDER BY epoch DESC LIMIT 1",
                                     (_kind(kind), entity_id, instance)).fetchone()
        return row[0] if row else None

    def search_candidates(self, request):
        if self.connection is None:
            return CandidateSet()
        return CandidateSet(_search(self.connection, request, self.deletions),
                            self.generation_id, self.revision)


class _LegacyReadLease:
    def __init__(self, connection, manifest, revision, deletions):
        self.connection, self.manifest, self.revision = connection, manifest, revision
        self.generation_id = manifest.generation_id
        self.deletions = deletions

    def search_candidates(self, request):
        values = _spellings(strip_query_quotes(request.query))
        hits = []
        if not any(values) or request.library_ids == ():
            return CandidateSet((), self.generation_id)
        for kind, entity_id, name, library, recovery in self.connection.execute(
            "SELECT kind,entity_id,name,library_id,recovery_sequence FROM catalog WHERE missing=0"
        ):
            if (request.kind is not None and kind != _kind(request.kind)
                    or request.library_ids is not None and library not in request.library_ids
                    or recovery <= self.deletions["entities"].get(kind, {}).get(entity_id, -1)
                    or not any(value and value in form for value in values for form in _variants(name))):
                continue
            hits.append(CandidateHit(kind, entity_id, name, library))
        return CandidateSet(tuple(hits[:max(0, request.limit)]), self.generation_id)


def _search(connection: sqlite3.Connection, request: SearchRequest, deleted) -> tuple[CandidateHit, ...]:
    values = tuple(value for value in _spellings(strip_query_quotes(request.query)) if value)
    if (not values or request.library_ids == () or request.limit <= 0
            or (request.limit_per_kind is not None and request.limit_per_kind <= 0)):
        return ()
    proof = connection.execute("SELECT source_key,source_kind FROM ingest_checkpoint").fetchone()
    instance = proof[0] if proof and proof[1] != "manual" else ""

    def visible(kind, entity_id, evidence):
        if hasattr(deleted, "deletion"):
            return deleted.deletion(kind, entity_id, instance) is None
        row = deleted.execute("SELECT epoch FROM catalog_deletion WHERE kind=? AND entity_id=? "
                              "AND instance_key IN ('',?) ORDER BY epoch DESC LIMIT 1",
                              (kind, entity_id, instance)).fetchone()
        if instance:
            return row is None
        return row is None or evidence > row[0]

    connection.create_function("visible", 3, visible)
    conditions = ["c.missing=0", "visible(c.kind,c.upstream_id,c.source_version)"]
    parameters = []
    if request.kind is not None:
        conditions.append("c.kind=?")
        parameters.append(_kind(request.kind))
    if request.library_ids is not None:
        conditions.append("EXISTS(SELECT 1 FROM entity_library l WHERE l.entity_pk=c.pk "
                          "AND l.library_id IN (SELECT value FROM json_each(?)))")
        parameters.append(json.dumps(request.library_ids))
    matches = []
    for value in values:
        if len(value) < 3:
            matches.append("SELECT lexeme_id FROM short_posting WHERE token=?")
            parameters.append(value)
        else:
            matches.append("SELECT lexeme_id FROM lexeme_trigram WHERE lexeme_trigram MATCH ?")
            parameters.append('"' + value.replace('"', '""') + '"')
    conditions.append("c.pk IN (SELECT entity_pk FROM entity_lexeme WHERE lexeme_id IN ("
                      + " UNION ".join(matches) + "))")
    sql = ("SELECT c.kind,c.upstream_id,c.name,(SELECT min(l.library_id) "
           "FROM entity_library l WHERE l.entity_pk=c.pk" +
           (" AND l.library_id IN (SELECT value FROM json_each(?))" if request.library_ids
            is not None else "") + ") AS library_id,c.pk FROM catalog_entity c WHERE "
           + " AND ".join(conditions))
    if request.library_ids is not None:
        parameters.insert(0, json.dumps(request.library_ids))
    if request.limit_per_kind is not None:
        sql = ("SELECT kind,upstream_id,name,library_id,pk FROM (SELECT *,row_number() "
               "OVER(PARTITION BY kind ORDER BY pk) AS rank FROM (" + sql + ")) WHERE rank<=?")
        parameters.append(request.limit_per_kind)
    rows = connection.execute("SELECT kind,upstream_id,name,library_id FROM (" + sql +
                              ") ORDER BY pk LIMIT ?", (*parameters, request.limit))
    return tuple(CandidateHit(*row) for row in rows)
