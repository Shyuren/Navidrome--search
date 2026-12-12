"""Read-only, WAL-aware same-host Navidrome catalog traversal."""

import asyncio
import hashlib
import json
import sqlite3
from contextlib import contextmanager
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


class InvalidNavidromeDatabaseError(RuntimeError):
    """The configured file does not have the required Navidrome schema."""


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
        prior = None
        if (previous is not None
                and previous.execute("PRAGMA user_version").fetchone()[0] == CATALOG_SCHEMA_VERSION):
            row = previous.execute("SELECT source_key,library_ids FROM ingest_checkpoint "
                                   "WHERE source_kind='db'").fetchone()
            if row is not None:
                state = previous.execute("SELECT proof FROM build_state WHERE singleton=1").fetchone()
                anchors = previous.execute("SELECT upstream_id,recording_mbid,isrc FROM catalog_entity "
                                           "WHERE kind='song' ORDER BY upstream_id LIMIT 64").fetchall()
                prior = (row[0], json.loads(row[1]), json.loads(state[0]).get("db_file")
                         if state else None, anchors)

        def probe():
            file = self._file_marker()
            with self._connect() as connection:
                connection.execute("BEGIN")
                file_key = source_key = _fingerprint(file)
                if prior is not None:
                    key, libraries, prior_file_key, anchors = prior
                    legacy_key = _fingerprint((*file, [(i,) for i in libraries]))
                    if prior_file_key == file_key or (prior_file_key is None and key == legacy_key):
                        current_libraries = self._libraries(connection)
                        # Without a source UUID, require independent evidence of
                        # ID reuse as well as a completely replaced library scope.
                        if libraries and current_libraries and set(libraries).isdisjoint(current_libraries):
                            reused_ids = self._reused_ids(connection, anchors)
                            if reused_ids:
                                key = _fingerprint((key, reused_ids))
                        source_key = key
                columns = {row[1] for row in connection.execute('PRAGMA table_info(library_artist)')}
                if file != self._file_marker():
                    raise InvalidNavidromeDatabaseError("Source database changed during identity probe")
                self._file_key, self._source_key = file_key, source_key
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
            if marker != self._scan_marker() or file_key != _fingerprint(self._file_marker()):
                raise InvalidNavidromeDatabaseError("Source database changed during snapshot proof")
            return {
                "source_key": self._source_key if file_key == self._file_key else file_key,
                "db_file": file_key,
                "schema": _fingerprint([tuple(row) for row in schema]),
                "libraries": libraries,
                "scan": marker,
                "normalizer": NORMALIZER_VERSION, "counts": counts,
            }

    async def iter_catalog_batches(self, checkpoint=None):
        # The v5 traversal enumerates every kind independently, including empty
        # albums/artists. Only explicitly whitelisted columns cross this boundary.
        wanted = {
            "song": ("id", "title", "artist", "album", "album_id", "artist_id", "library_id",
                     "missing", "disc_number", "track_number", "year", "duration", "genre",
                     "recording_mbid", "isrc"),
            "album": ("id", "name", "artist", "artist_id", "library_id", "missing", "release_date",
                      "album_type", "release_group_mbid", "total_tracks"),
            "artist": ("id", "name", "library_id", "missing", "sort_name", "mbid"),
        }
        for kind in ("song", "album"):
            wanted[kind] += ("album_artist_id", "featured_artist_ids", "writer_ids")
        with self._connect() as connection:
            checkpoint = checkpoint or {}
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
                    columns = self._columns(connection, table, wanted[kind])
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
                    # Do not hold the source WAL snapshot across a destination
                    # transaction or an async consumer pause. Proofs bracket all pages.
                    connection.rollback()
                    cursor = {"kind": kind, "last_id": last_id,
                              "page_signature": hashlib.sha256(json.dumps(
                                  rows, sort_keys=True).encode()).hexdigest()}
                    if done:
                        cursor = {"kind": {"song": "album", "album": "artist",
                                           "artist": "membership"}[kind], "last_id": ""}
                    yield SyncBatch(**{kind + "s": tuple(records)}, artist_edges=tuple(edges),
                                    checkpoint=cursor)
                    if done:
                        break
            # Membership rows have their own bounded keyset, independent of
            # artist entity deduplication and number of libraries per artist.
            available = {r[1] for r in connection.execute("PRAGMA table_info(library_artist)")}
            if not {"artist_id", "library_id"} <= available:
                yield SyncBatch(checkpoint={"kind": "membership"}, complete=True)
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
                # Keep the scan boundary stable until every matching ID is read.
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
