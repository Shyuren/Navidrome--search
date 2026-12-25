"""同机只读访问 Navidrome SQLite 源库的同步适配器（WAL 感知，绝不写源库）。

所有连接都以 mode=ro + PRAGMA query_only=ON 打开，且每批读完立即 rollback 释放读快照，
避免长时间拖住 Navidrome 的 WAL checkpoint 导致源库 WAL 膨胀。
"""

import asyncio
import hashlib
import json
import re
import sqlite3
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path

from app.catalog_models import AlbumProjection, ArtistEdge, ArtistProjection, SourceIdentity
from app.catalog_schema import CATALOG_SCHEMA_VERSION, NORMALIZER_VERSION
from app.sync_sources import (
    SyncBatch,
    SyncCapabilities,
    album_projection,
    artist_projection,
    role_edges,
    song_projection,
)


def _fingerprint(value):
    return hashlib.sha256(json.dumps(value).encode()).hexdigest()


_DELTA_TABLES = (
    ("song", "media_file", song_projection),
    ("album", "album", album_projection),
    ("artist", "artist", artist_projection),
)
_MAX_UNINDEXED_MEMBERSHIPS = 20_000
_CATALOG_COLUMNS = {
    "song": ("id", "title", "artist", "album", "album_id", "artist_id", "library_id",
             "missing", "disc_number", "track_number", "year", "duration", "genre",
             "recording_mbid", "isrc"),
    "album": ("id", "name", "artist", "artist_id", "library_id", "missing", "release_date",
              "album_type", "release_group_mbid", "total_tracks"),
    "artist": ("id", "name", "library_id", "missing", "sort_name", "mbid"),
}
for _kind in ("song", "album"):
    _CATALOG_COLUMNS[_kind] += ("album_artist_id", "featured_artist_ids", "writer_ids")


class InvalidNavidromeDatabaseError(RuntimeError):
    """配置的源库文件不可读，或缺少 Navidrome 必需的核心表与列。"""


class NavidromeDbSyncSource:
    def __init__(self, db_path, *, batch_size=500):
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self.path = Path(db_path).resolve()
        self.batch_size = batch_size
        self._file_key = self._source_key = None

    @contextmanager
    def _connect(self):
        connection = None
        try:
            connection = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA query_only=ON")
            required = {
                "library": {"id", "name"}, "artist": {"id", "name"},
                "album": {"id", "name", "artist"},
                "media_file": {"id", "title", "artist", "album", "updated_at"},
            }
            for table, columns in required.items():
                actual = {row[1] for row in connection.execute(f'PRAGMA table_info("{table}")')}
                if not columns <= actual:
                    raise InvalidNavidromeDatabaseError("Missing required Navidrome columns")
            yield connection
        except sqlite3.DatabaseError as exc:
            raise InvalidNavidromeDatabaseError("Cannot read Navidrome database") from exc
        finally:
            if connection is not None:
                connection.close()

    async def probe_identity(self, *, previous=None):
        """探测 Navidrome 源库身份（文件 inode + InstanceUUID/IDGeneration）与表结构能力。

        在无 InstanceUUID 的老库上，如果曲库集合完全换血且抽样锚点曲目的 ID 被复用到了
        不同录音（MBID/ISRC 均不重合），则主动派生新 source_key，逼迫上层重建而非复用旧索引。
        """
        prior = None
        if (previous is not None
                and previous.execute("PRAGMA user_version").fetchone()[0] == CATALOG_SCHEMA_VERSION):
            row = previous.execute("SELECT source_key,library_ids FROM ingest_checkpoint "
                                   "WHERE source_kind='db'").fetchone()
            if row is not None:
                state = previous.execute("SELECT proof FROM build_state WHERE singleton=1").fetchone()
                proof = json.loads(state[0]) if state else {}
                anchors = previous.execute("SELECT upstream_id,recording_mbid,isrc FROM catalog_entity "
                                           "WHERE kind='song' ORDER BY upstream_id LIMIT 64").fetchall()
                prior = (row[0], json.loads(row[1]), proof, anchors)

        def probe():
            file = self._file_marker()
            with self._connect() as connection:
                connection.execute("BEGIN")
                file_key = source_key = _fingerprint(file)
                evidence = self._instance_evidence(connection)
                if evidence:
                    source_key = _fingerprint((file_key, evidence))
                if prior is not None:
                    key, libraries, prior_proof, anchors = prior
                    prior_file_key = prior_proof.get("db_file")
                    legacy_key = _fingerprint((*file, [(i,) for i in libraries]))
                    prior_evidence = {}
                    if prior_proof.get("instance_uuid"):
                        prior_evidence["instance_uuid"] = prior_proof["instance_uuid"]
                    if type(prior_proof.get("id_generation")) is int:
                        prior_evidence["id_generation"] = prior_proof["id_generation"]
                    if (prior_evidence == evidence and (
                        prior_file_key == file_key or (prior_file_key is None and key == legacy_key)
                    )):
                        current_libraries = self._libraries(connection)
                        # 缺少源库 UUID 时，仅靠曲库全换还不够；再查锚点曲目的 ID 是否被复用给不同录音
                        if libraries and current_libraries and set(libraries).isdisjoint(current_libraries):
                            reused_ids = self._reused_ids(connection, anchors)
                            if reused_ids:
                                key = _fingerprint((key, reused_ids))
                        source_key = key
                columns = {row[1] for row in connection.execute('PRAGMA table_info(library_artist)')}
                if file != self._file_marker():
                    raise InvalidNavidromeDatabaseError("Source database changed during identity probe")
                self._file_key, self._source_key = file_key, source_key
                self._instance = evidence
                return SourceIdentity(source_key), SyncCapabilities(
                    library_artist={"library_id", "artist_id"} <= columns,
                    album_enumeration=True, artist_enumeration=True,
                )
        return await asyncio.to_thread(probe)

    def _file_marker(self):
        info = self.path.stat()
        return str(self.path), info.st_dev, info.st_ino

    @staticmethod
    def _libraries(connection):
        return [row[0] for row in connection.execute("SELECT id FROM library ORDER BY id")]

    @staticmethod
    def _instance_evidence(connection):
        columns = {row[1] for row in connection.execute("PRAGMA table_info(property)")}
        if not {"key", "value"} <= columns:
            return {}
        values = dict(connection.execute(
            "SELECT key,value FROM property WHERE key IN ('InstanceUUID','IDGeneration')"
        ))
        evidence = {}
        value = values.get("InstanceUUID")
        if isinstance(value, str) and re.fullmatch(r"[a-fA-F0-9-]{36}", value):
            evidence["instance_uuid"] = value.lower()
        value = values.get("IDGeneration")
        if isinstance(value, (str, int)) and re.fullmatch(r"[0-9]{1,15}", str(value)):
            evidence["id_generation"] = int(value)
        return evidence

    def _identity_evidence(self, connection, file_key):
        evidence = self._instance_evidence(connection)
        if file_key == self._file_key and evidence == getattr(self, "_instance", {}):
            source_key = self._source_key
        else:
            source_key = _fingerprint((file_key, evidence)) if evidence else file_key
        return {"source_key": source_key, "id_generation": source_key, "instance_uuid": None,
                **evidence}

    @staticmethod
    def _reused_ids(connection, anchors):
        if not {"recording_mbid", "isrc"} <= {
            row[1] for row in connection.execute("PRAGMA table_info(media_file)")
        }:
            return ()
        reused = []
        for identity, mbid, isrc in anchors:
            if not mbid or not isrc:
                continue
            row = connection.execute("SELECT recording_mbid,isrc FROM media_file WHERE id=?",
                                     (identity,)).fetchone()
            if row is None or not all(row):
                continue
            if mbid == row[0] or isrc == row[1]:
                return ()
            reused.append((identity, *row))
        return tuple(reused)

    def _scan_marker(self):
        """组合主库和 -wal 文件的 dev/ino/size/mtime_ns 作为轻量级源库变更指纹。"""
        markers = []
        for path in (self.path, self.path.with_name(self.path.name + "-wal")):
            try:
                info = path.stat()
            except FileNotFoundError:
                if path == self.path:
                    raise
                continue
            markers.append((info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns))
        return _fingerprint(markers)

    def source_proof(self):
        marker = self._scan_marker()
        file_key = _fingerprint(self._file_marker())
        with self._connect() as connection:
            connection.execute("BEGIN")
            schema = connection.execute(
                "SELECT type,name,sql FROM sqlite_master ORDER BY type,name"
            ).fetchall()
            counts = {kind: connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0]
                      for kind, table in (("song", "media_file"), ("album", "album"),
                                          ("artist", "artist"))}
            libraries = self._libraries(connection)
            identity = self._identity_evidence(connection, file_key)
            if marker != self._scan_marker() or file_key != _fingerprint(self._file_marker()):
                raise InvalidNavidromeDatabaseError("Source database changed during snapshot proof")
            return {
                **identity,
                "db_file": file_key,
                "canonical_url": getattr(self, "_delta_url", ""),
                "schema": _fingerprint([tuple(row) for row in schema]),
                "libraries": libraries,
                "scan": marker,
                "normalizer": NORMALIZER_VERSION, "counts": counts,
            }

    def delta_identity(self):
        """只读取源库身份与扫描标记，不做全表 count(*)，用于增量轮次快速核验。"""
        marker = self._scan_marker()
        file_key = _fingerprint(self._file_marker())
        with self._connect() as connection:
            connection.execute("BEGIN")
            schema = connection.execute(
                "SELECT type,name,sql FROM sqlite_master ORDER BY type,name"
            ).fetchall()
            libraries = self._libraries(connection)
            identity = self._identity_evidence(connection, file_key)
        if marker != self._scan_marker():
            raise InvalidNavidromeDatabaseError("Source changed during identity probe")
        return SourceIdentity(identity["source_key"]), {
            **identity, "db_file": file_key, "libraries": libraries,
            "canonical_url": getattr(self, "_delta_url", ""),
            "schema": _fingerprint([tuple(row) for row in schema]),
            "normalizer": NORMALIZER_VERSION, "scan": marker,
        }

    @staticmethod
    def _leading_index(connection, table, keys):
        """检查源表是否存在以指定列为前导且 BINARY 排序的非部分索引，用于 INDEXED BY 避免全表扫。"""
        for row in connection.execute("SELECT name FROM pragma_index_list(?) WHERE partial=0",
                                      (table,)):
            columns = connection.execute(
                'SELECT name,"desc",coll FROM pragma_index_xinfo(?) WHERE key=1 '
                'ORDER BY seqno LIMIT ?',
                (row[0], len(keys)),
            ).fetchall()
            if (tuple(item[0] for item in columns) == keys
                    and len({item[1] for item in columns}) == 1
                    and all(item[2] == "BINARY" for item in columns)):
                return '"' + row[0].replace('"', '""') + '"'
        return None

    def _delta_bounds(self, table, cutoff):
        from app.catalog_delta import ScanRefused, stamp_time

        with self._connect() as connection:
            connection.execute("BEGIN")
            index = self._leading_index(connection, table, ("updated_at", "id"))
            if index is None:
                raise ScanRefused("missing_delta_index")
            if connection.execute(
                f'SELECT 1 FROM "{table}" INDEXED BY {index} WHERE updated_at IS NULL LIMIT 1'
            ).fetchone():
                raise ScanRefused("invalid_timestamp")
            first = connection.execute(
                f'SELECT updated_at FROM "{table}" INDEXED BY {index} '
                'WHERE updated_at IS NOT NULL ORDER BY updated_at,id LIMIT 1'
            ).fetchone()
            last = connection.execute(
                f'SELECT updated_at FROM "{table}" INDEXED BY {index} '
                'WHERE updated_at IS NOT NULL ORDER BY updated_at DESC,id DESC LIMIT 1'
            ).fetchone()
        if first is None:
            return index, "", None
        stamp_time(first[0])
        stamp_time(last[0])
        if first[0][10] != last[0][10]:
            raise ScanRefused("inconsistent_timestamp_format")
        if not cutoff:
            raise ScanRefused("missing_watermark")
        # Navidrome SQLite 里的无时区时间默认按 UTC 存，回看 5 分钟并对齐到与源表一致的日期分隔符（空格或 T）
        sample = last[0]
        lower = (stamp_time(cutoff) - timedelta(minutes=5)).strftime(
            "%Y-%m-%d" + sample[10] + "%H:%M:%S")
        return index, lower, last[0]

    def _delta_artist_memberships(self, connection):
        from app.catalog_delta import ScanRefused

        available = {row[1] for row in connection.execute("PRAGMA table_info(library_artist)")}
        if not {"artist_id", "library_id"} <= available:
            return None, {}
        index = self._leading_index(connection, "library_artist", ("artist_id",))
        if index is not None:
            return index, {}
        # 逐行计数而非 SELECT DISTINCT，防止大量重复行掩盖无索引全表扫描的真实开销
        rows = connection.execute("SELECT artist_id,library_id FROM library_artist LIMIT ?",
                                  (_MAX_UNINDEXED_MEMBERSHIPS + 1,))
        memberships = {}
        for count, (artist_id, library) in enumerate(rows, 1):
            if count > _MAX_UNINDEXED_MEMBERSHIPS:
                raise ScanRefused("unindexed_artist_memberships")
            memberships.setdefault(artist_id, set()).add(library)
        return None, memberships

    def _delta_page(self, kind, table, projection, index, after, upper, size, artist_memberships):
        with self._connect() as connection:
            connection.execute("BEGIN")
            columns = self._columns(connection, table, (*_CATALOG_COLUMNS[kind], "updated_at"))
            rows = [dict(row) for row in connection.execute(
                f'SELECT {columns} FROM "{table}" INDEXED BY {index} '
                "WHERE (updated_at,id)>(?,?) AND updated_at<=? ORDER BY updated_at,id LIMIT ?",
                (*after, upper, size),
            )]
            memberships = {}
            if kind == "artist" and rows:
                if artist_memberships is None:
                    artist_memberships = self._delta_artist_memberships(connection)
                membership_index, memberships = artist_memberships
                if membership_index is not None:
                    memberships = {}
                    for artist_id, library in connection.execute(
                        "SELECT DISTINCT artist_id,library_id FROM library_artist "
                        f"INDEXED BY {membership_index} "
                        "WHERE artist_id COLLATE BINARY IN (SELECT value FROM json_each(?))",
                        (json.dumps([row["id"] for row in rows]),),
                    ):
                        memberships.setdefault(artist_id, set()).add(library)
        records, edges = [], []
        for row in rows:
            if kind == "song":
                row["duration_ms"] = row.pop("duration", None)
            records.append(projection(row))
            if kind == "artist":
                records.extend(projection({**row, "library_id": library})
                               for library in sorted(memberships.get(row["id"], ()))
                               if library != row.get("library_id"))
            edges.extend(role_edges(row, kind, scalar_lists=True))
        return rows, records, edges, artist_memberships

    async def iter_delta_batches(self, checkpoint, deadline, *, clock, marker):
        """按 (updated_at, id) 索引游标分批读取增量变更，每批通过 PRAGMA data_version 检测源库写入。"""
        from app.catalog_delta import ScanRefused, canonical_stamp, stamp_time

        size = min(2000, max(500, self.batch_size))
        cutoff = checkpoint.get("updated_at")
        with self._connect() as observer:
            wake = observer.execute("PRAGMA data_version").fetchone()[0]
            for kind, table, projection in _DELTA_TABLES:
                index, lower, upper = await asyncio.to_thread(self._delta_bounds, table, cutoff)
                if upper is None:
                    continue
                after = (lower, "")
                artist_memberships = None
                while True:
                    if clock() >= deadline:
                        raise ScanRefused("deadline")
                    rows, records, edges, artist_memberships = await asyncio.to_thread(
                        self._delta_page, kind, table, projection, index, after, upper, size,
                        artist_memberships)
                    if not rows:
                        break
                    if any(not isinstance(row["id"], str) for row in rows):
                        raise ScanRefused("invalid_db_key")
                    after = (rows[-1]["updated_at"], rows[-1]["id"])
                    high = max(stamp_time(row["updated_at"]) for row in rows)
                    yield SyncBatch(**{kind + "s": tuple(records)}, artist_edges=tuple(edges),
                                    checkpoint={"updated_at": canonical_stamp(high)})
                    if (observer.execute("PRAGMA data_version").fetchone()[0] != wake
                            or marker != self._scan_marker()):
                        raise ScanRefused("scan_marker_changed")
                    if len(rows) < size:
                        break
            if (observer.execute("PRAGMA data_version").fetchone()[0] != wake
                    or marker != self._scan_marker()):
                raise ScanRefused("scan_marker_changed")

    async def iter_catalog_batches(self, checkpoint=None):
        from app.catalog_delta import newest_delta_stamp

        # v5 全量遍历分别扫 song/album/artist 及 library_artist，包含空专辑/空歌手；只透出白名单列
        wanted = _CATALOG_COLUMNS
        with self._connect() as connection:
            checkpoint = checkpoint or {}
            high = checkpoint.get("updated_at", "")
            phase = checkpoint.get("kind", "song")
            if phase not in {"song", "album", "artist", "membership"}:
                raise ValueError("Invalid database scan checkpoint kind")
            started = False
            for kind, table, projection in (("song", "media_file", song_projection),
                                            ("album", "album", album_projection),
                                            ("artist", "artist", artist_projection)):
                if kind == phase:
                    started = True
                if not started:
                    continue
                last_id = checkpoint.get("last_id", "") if kind == phase else ""
                while True:
                    connection.execute("BEGIN")
                    columns = self._columns(connection, table, (*wanted[kind], "updated_at"))
                    rows = [dict(row) for row in connection.execute(
                        f'SELECT {columns} FROM "{table}" WHERE id>? ORDER BY id LIMIT ?',
                        (last_id, self.batch_size),
                    )]
                    records, edges = [], []
                    for row in rows:
                        if kind == "song":
                            row["duration_ms"] = row.pop("duration", None)
                        records.append(projection(row))
                        edges.extend(role_edges(row, kind, scalar_lists=True))
                    if rows:
                        last_id = str(rows[-1]["id"])
                    done = len(rows) < self.batch_size
                    # 每批读完立刻 rollback 释放源库 WAL 读事务，避免消费者写库或暂停时阻塞 Navidrome checkpoint；
                    # 整轮一致性靠首尾的 source_proof 比对兜底
                    connection.rollback()
                    high = newest_delta_stamp(high, (row.get("updated_at") for row in rows))
                    cursor = {"kind": kind, "last_id": last_id,
                              "page_signature": hashlib.sha256(json.dumps(
                                  rows, sort_keys=True).encode()).hexdigest()}
                    if done:
                        cursor = {"kind": {"song": "album", "album": "artist",
                                           "artist": "membership"}[kind], "last_id": ""}
                    yield SyncBatch(**{kind + "s": tuple(records)}, artist_edges=tuple(edges),
                                    checkpoint={**cursor, "updated_at": high})
                    if done:
                        break
            # library_artist 单独按 (artist_id, library_id) 键集翻页，避免单个歌手跨多库时撑破单批上限
            available = {r[1] for r in connection.execute("PRAGMA table_info(library_artist)")}
            if not {"artist_id", "library_id"} <= available:
                yield SyncBatch(checkpoint={"kind": "membership", "updated_at": high}, complete=True)
                return
            last_artist = checkpoint.get("last_id", "") if phase == "membership" else ""
            last_library = checkpoint.get("last_library", -1) if phase == "membership" else -1
            while True:
                connection.execute("BEGIN")
                columns = self._columns(connection, "artist", wanted["artist"])
                rows = connection.execute("SELECT artist_id,library_id FROM library_artist "
                    "WHERE (artist_id,library_id)>(?,?) GROUP BY artist_id,library_id "
                    "ORDER BY artist_id,library_id LIMIT ?",
                    (last_artist, last_library, self.batch_size)).fetchall()
                artists = []
                for identity, library in rows:
                    row = connection.execute(f"SELECT {columns} FROM artist WHERE id=?",
                                             (identity,)).fetchone()
                    if row is None:
                        raise InvalidNavidromeDatabaseError("Membership references an unknown artist")
                    artists.append(artist_projection({**dict(row), "library_id": library}))
                if rows:
                    last_artist, last_library = rows[-1]
                connection.rollback()
                complete = len(rows) < self.batch_size
                yield SyncBatch(artists=tuple(artists), checkpoint={
                    "kind": "membership", "last_id": last_artist, "last_library": last_library,
                    "updated_at": high,
                }, complete=complete)
                if complete:
                    return

    @staticmethod
    def _columns(connection, table, wanted):
        available = {row[1] for row in connection.execute(f'PRAGMA table_info("{table}")')}
        return ", ".join(f'"{name}"' for name in wanted if name in available)

    def _batch(self, last_id, cutoff, high):
        with self._connect() as connection:
            connection.execute("BEGIN")
            columns = self._columns(connection, "media_file", (
                "id", "title", "artist", "album", "subtitle", "library_id", "missing",
                "artist_id", "album_id", "updated_at",
            ))
            rows = [dict(row) for row in connection.execute(
                f"SELECT {columns} FROM media_file WHERE id > ? "
                + ("AND updated_at > ? " if cutoff is not None else "")
                + "ORDER BY id ASC LIMIT ?",
                (last_id, cutoff, self.batch_size) if cutoff is not None
                else (last_id, self.batch_size),
            )]
            albums, artists, edges = {}, {}, set()
            for row in rows:
                library = row.get("library_id")
                for table, id_key, projection, output in (
                    ("album", "album_id", AlbumProjection, albums),
                    ("artist", "artist_id", ArtistProjection, artists),
                ):
                    entity_id = row.get(id_key)
                    if not entity_id:
                        continue
                    wanted = ("id", "name", "library_id", "missing")
                    fields = self._columns(connection, table,
                                           (*wanted, "artist") if table == "album" else wanted)
                    entity = connection.execute(
                        f"SELECT {fields} FROM {table} WHERE id=?", (entity_id,),
                    ).fetchone()
                    if entity:
                        values = dict(entity)
                        values[f"{table}_id"] = str(values.pop("id"))
                        values["missing"] = bool(values.get("missing", False))
                        output[entity_id] = projection(**values)
                if row.get("artist_id"):
                    edges.add(ArtistEdge(str(row["artist_id"]), str(row["id"]), "song",
                                         "artist", library))
                    if row.get("album_id"):
                        edges.add(ArtistEdge(str(row["artist_id"]), str(row["album_id"]),
                                             "album", "artist", library))
            high = max([high] + [row.get("updated_at") or "" for row in rows])
            last_id = str(rows[-1]["id"]) if rows else last_id
            complete = len(rows) < self.batch_size
            if cutoff is None:
                checkpoint = {"last_id": last_id, "updated_at": high}
            elif complete:
                checkpoint = {"updated_at": high}
            else:
                # 增量分页尚未读完前冻结 cutoff 不推进，等本轮全部匹配 ID 读净后再更新水位
                checkpoint = {"updated_at": cutoff, "resume_last_id": last_id,
                              "high_updated_at": high}
            batch = SyncBatch(
                songs=tuple(song_projection(row) for row in rows),
                albums=tuple(albums.values()), artists=tuple(artists.values()),
                artist_edges=tuple(sorted(edges, key=lambda edge: (
                    edge.artist_id, edge.entity_kind, edge.entity_id,
                ))), checkpoint=checkpoint, complete=complete,
            )
            return batch, last_id, high

    async def _iterate(self, last_id, cutoff, high):
        while True:
            batch, last_id, high = await asyncio.to_thread(self._batch, last_id, cutoff, high)
            yield batch
            if batch.complete:
                return

    def iter_full_batches(self, checkpoint=None):
        cp = checkpoint or {}
        return self._iterate(cp.get("last_id", ""), None, cp.get("updated_at", ""))

    def iter_incremental_batches(self, since_checkpoint=None):
        cp = since_checkpoint or {}
        cutoff = cp.get("updated_at", "")
        start_last_id = cp.get("resume_last_id", "")
        start_high = max(cutoff, cp.get("high_updated_at", ""))
        return self._iterate(start_last_id, cutoff, start_high)
