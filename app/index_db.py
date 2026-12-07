"""Bounded-memory SQLite metadata storage and FTS5 candidate lookup.

Metadata, FTS terms and resumable progress commit together in bounded WAL batches.
Readers see complete batches; readiness and successful watermarks advance only
when a sync finishes. Only the serialized writer crosses worker threads.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import threading
import time
import unicodedata
from collections import OrderedDict
from collections.abc import Callable, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from itertools import groupby, pairwise, zip_longest
from pathlib import Path
from uuid import uuid4

from app.query_work import query_deadline, remaining_seconds
from app.search_ranking import WorkEntity

_LOGGER = logging.getLogger(__name__)
_SCHEMA_VERSION = 3
_SCHEMA = """
CREATE TABLE IF NOT EXISTS index_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    source_key TEXT NOT NULL,
    last_sync TEXT NOT NULL,
    songs INTEGER NOT NULL,
    artists INTEGER NOT NULL,
    albums INTEGER NOT NULL,
    last_full_sync TEXT,
    scan TEXT,
    watermarks TEXT NOT NULL DEFAULT '{}',
    aliases_hash TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS sync_progress (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    source_key TEXT NOT NULL,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS entities (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('songs', 'artists', 'albums')),
    name TEXT NOT NULL,
    terms TEXT NOT NULL,
    short_terms TEXT NOT NULL,
    UNIQUE (kind, name)
);
CREATE TABLE IF NOT EXISTS entity_forms (
    form TEXT NOT NULL,
    entity_id INTEGER NOT NULL REFERENCES entities(id),
    PRIMARY KEY (form, entity_id)
) WITHOUT ROWID;
CREATE VIRTUAL TABLE IF NOT EXISTS entity_fts USING fts5(
    terms, kind, content='entities', content_rowid='id', tokenize='trigram'
);
CREATE VIRTUAL TABLE IF NOT EXISTS entity_short_fts USING fts5(
    short_terms, kind, content='entities', content_rowid='id',
    tokenize='unicode61 remove_diacritics 0', detail=column
);
CREATE TABLE IF NOT EXISTS artists (
    id TEXT PRIMARY KEY,
    entity_id INTEGER NOT NULL REFERENCES entities(id),
    generation TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS albums (
    id TEXT PRIMARY KEY,
    entity_id INTEGER NOT NULL REFERENCES entities(id),
    artist_id INTEGER REFERENCES entities(id),
    generation TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS songs (
    id TEXT PRIMARY KEY,
    title_id INTEGER NOT NULL REFERENCES entities(id),
    artist_id INTEGER REFERENCES entities(id),
    album_id INTEGER REFERENCES entities(id),
    album_artist_id INTEGER REFERENCES entities(id),
    generation TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS artists_entity ON artists(entity_id);
CREATE INDEX IF NOT EXISTS albums_entity ON albums(entity_id);
CREATE INDEX IF NOT EXISTS albums_artist ON albums(artist_id);
CREATE INDEX IF NOT EXISTS artists_generation ON artists(generation);
CREATE INDEX IF NOT EXISTS albums_generation ON albums(generation);
CREATE INDEX IF NOT EXISTS songs_generation ON songs(generation);
CREATE INDEX IF NOT EXISTS songs_title ON songs(title_id);
CREATE INDEX IF NOT EXISTS songs_artist ON songs(artist_id);
CREATE INDEX IF NOT EXISTS songs_album ON songs(album_id);
CREATE INDEX IF NOT EXISTS songs_album_artist ON songs(album_artist_id);
CREATE TABLE IF NOT EXISTS entity_gc (entity_id INTEGER PRIMARY KEY);
"""
# Queue the OLD references only when metadata actually changes (generation-only
# touches must not create a 450k-entry garbage queue on every reconciliation).
for _table, _columns in (
    ("songs", ("title_id", "artist_id", "album_id", "album_artist_id")),
    ("albums", ("entity_id", "artist_id")), ("artists", ("entity_id",)),
):
    _enqueue = " ".join(
        f"INSERT INTO entity_gc SELECT old.{column} WHERE old.{column} IS NOT NULL "
        "ON CONFLICT(entity_id) DO NOTHING;"
        for column in _columns
    )
    _changed = " OR ".join(f"old.{column} IS NOT new.{column}" for column in _columns)
    _SCHEMA += (
        f"CREATE TRIGGER IF NOT EXISTS {_table}_gc_update AFTER UPDATE ON {_table} "
        f"WHEN {_changed} BEGIN {_enqueue} END;\n"
        f"CREATE TRIGGER IF NOT EXISTS {_table}_gc_delete AFTER DELETE ON {_table} "
        f"BEGIN {_enqueue} END;\n"
    )


_UNREFERENCED_ENTITY = " AND ".join(
    f"NOT EXISTS (SELECT 1 FROM {table} r WHERE r.{column}=e.id)"
    for table, columns in (
        ("songs", ("title_id", "artist_id", "album_id", "album_artist_id")),
        ("artists", ("entity_id",)), ("albums", ("entity_id", "artist_id")),
    ) for column in columns
)


def _short_token(value: str) -> str:
    # Encode punctuation as well as letters so MATCH always receives a literal
    # token, never FTS syntax. This companion index handles 1/2-character queries
    # which SQLite's trigram tokenizer cannot match.
    return "".join(f"x{ord(character):x}" for character in value)


def _short_terms(forms: Sequence[str]) -> str:
    tokens: dict[str, None] = {}

    def latin(character: str) -> bool:
        return character.isascii() or "LATIN" in unicodedata.name(character, "")

    for form in forms:
        # Latin/pinyin runs need only a two-character prefix. Keep sliding
        # windows for CJK and word-character pairs crossing script boundaries.
        for is_latin, characters in groupby(form, key=latin):
            text = "".join(characters)
            if is_latin:
                if len(text) >= 2 and all(character.isalnum() for character in text[:2]):
                    tokens[_short_token(text[:2])] = None
            else:
                for size in (1, 2):
                    for start in range(len(text) - size + 1):
                        term = text[start:start + size]
                        if all(character.isalnum() for character in term):
                            tokens[_short_token(term)] = None
        for first, second in pairwise(form):
            if (first.isalnum() and second.isalnum()
                    and latin(first) != latin(second)):
                tokens[_short_token(first + second)] = None
    return " ".join(tokens)


class IndexNotReady(RuntimeError):
    """No source-matching complete metadata snapshot is available for validation."""


class IndexDatabase:
    def __init__(self, path: str | Path, source_key: str):
        self.path = Path(path)
        self.source_key = source_key
        self._initialized = False
        self._initialization_lock = threading.RLock()
        self._local = threading.local()
        self._readers: list[tuple[sqlite3.Connection, threading.Lock]] = []

    def connect(self, *, writer: bool = False, readonly: bool = False) -> sqlite3.Connection:
        path = self.path.resolve().as_uri() + "?mode=ro" if readonly else self.path
        # Cached readers stay on their owning thread; cross-thread access is
        # enabled only so close/rebuild can reclaim idle worker connections.
        connection = sqlite3.connect(path, timeout=15, uri=readonly,
                                     check_same_thread=not (writer or readonly))
        try:
            connection.execute("PRAGMA busy_timeout=15000")
            connection.execute("PRAGMA foreign_keys=ON")
            connection.execute("PRAGMA cache_size=-8192")
            if readonly:
                connection.execute("PRAGMA query_only=ON")
            if writer:
                connection.execute("PRAGMA synchronous=NORMAL")
        except BaseException:
            connection.close()
            raise
        return connection

    def _close_readers(self) -> None:
        # Caller holds the lifecycle lock. Independent readers do not share a
        # query lock; closing waits for each in-flight transaction to finish.
        for connection, lock in self._readers:
            with lock:
                connection.close()
        self._readers.clear()
        self._local = threading.local()

    def close(self) -> None:
        with self._initialization_lock:
            self._close_readers()
            self._initialized = False

    @contextmanager
    def _reader(self):
        with self._initialization_lock:
            self.initialize()
            reader = getattr(self._local, "reader", None)
            if reader is None:
                reader = (self.connect(readonly=True), threading.Lock())
                self._local.reader = reader
                self._readers.append(reader)
            connection, lock = reader
            lock.acquire()
        deadline = query_deadline.get()
        try:
            if deadline is not None:
                connection.execute(f"PRAGMA busy_timeout={max(1, int(remaining_seconds(15) * 1000))}")
                connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
            connection.execute("BEGIN")
            version = connection.execute("PRAGMA data_version").fetchone()[0]
            if getattr(self._local, "cache_version", None) != version:
                self._local.query_cache = OrderedDict()
                self._local.cache_version = version
            yield connection
        finally:
            try:
                # In particular, early returns and failed MATCH queries must
                # release the WAL snapshot before this connection is reused.
                connection.set_progress_handler(None, 0)
                connection.rollback()
                if deadline is not None:
                    connection.execute("PRAGMA busy_timeout=15000")
            finally:
                lock.release()

    def _cache_get(self, key):
        cache = self._local.query_cache
        entry = cache.get(key)
        if entry is not None:
            expires, result = entry
            if expires > time.monotonic():
                cache.move_to_end(key)
                return list(result)
            del cache[key]
        return None

    def _cache_put(self, key, result):
        cache = self._local.query_cache
        cache[key] = (time.monotonic() + 2.0, tuple(result))
        cache.move_to_end(key)
        while len(cache) > 128:
            cache.popitem(last=False)
        return result

    def initialize(self) -> None:
        # Existing databases need no traversal, count(*) or in-memory rebuild.
        if self._initialized:
            return
        with self._initialization_lock:
            if self._initialized:
                return
            self.path.parent.mkdir(parents=True, exist_ok=True)
            connection = self.connect()
            try:
                version = connection.execute("PRAGMA user_version").fetchone()[0]
                if version not in (0, _SCHEMA_VERSION):
                    _LOGGER.warning("Search index schema version %d does not match %d; "
                                    "rebuilding an empty index", version, _SCHEMA_VERSION)
                    connection.close()
                    self._close_readers()
                    for suffix in ("", "-wal", "-shm"):
                        Path(str(self.path) + suffix).unlink(missing_ok=True)
                    connection = self.connect()
                    version = 0
                if connection.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                    raise sqlite3.DatabaseError("Search index requires SQLite WAL mode")
                if version == 0:
                    try:
                        connection.executescript(
                            "BEGIN IMMEDIATE;\n" + _SCHEMA
                            + f"\nPRAGMA user_version={_SCHEMA_VERSION};\nCOMMIT;"
                        )
                    except BaseException:
                        connection.rollback()
                        raise
            finally:
                connection.close()
            self._initialized = True

    def _state(self, connection: sqlite3.Connection) -> dict:
        row = connection.execute(
            "SELECT last_sync, songs, artists, albums FROM index_state "
            "WHERE singleton=1 AND source_key=?", (self.source_key,),
        ).fetchone()
        return {
            "ready": row is not None,
            "counts": dict(zip(("songs", "artists", "albums"), row[1:] if row else (0, 0, 0))),
            "last_sync": row[0] if row else None,
        }

    def status(self) -> dict:
        with self._reader() as connection:
            return self._state(connection)

    def sync_state(self) -> dict:
        """Private scheduling state; never exposed by readiness endpoints."""
        with self._reader() as connection:
            row = connection.execute(
                "SELECT last_full_sync, scan, watermarks, aliases_hash FROM index_state "
                "WHERE singleton=1 AND source_key=?", (self.source_key,),
            ).fetchone()
            progress = connection.execute(
                "SELECT payload FROM sync_progress WHERE singleton=1 AND source_key=?",
                (self.source_key,),
            ).fetchone()
            return {
                **self._state(connection),
                "last_full_sync": row[0] if row else None,
                "scan": json.loads(row[1]) if row and row[1] else None,
                "watermarks": json.loads(row[2]) if row else {},
                "aliases_hash": row[3] if row else "",
                "progress": json.loads(progress[0]) if progress else None,
            }

    @staticmethod
    def _exact_matches(
        connection: sqlite3.Connection, forms: Sequence[str], *, limit: int, kind: str | None,
        strict_kind: bool = False,
    ) -> list:
        # One form at a time lets the existing (form, entity_id) primary key
        # supply entity_id order without a temporary GROUP BY / ORDER BY tree.
        # CROSS JOIN pins the small term lookup before the entity primary-key
        # probes; an ordinary JOIN can instead walk every entity of this kind.
        kinds = ((kind,) if strict_kind else
                 ("songs", "artists", "albums") if kind == "songs" else
                 ("artists", "albums", "songs") if kind is None else (kind,))
        matches = []
        for exact_kind in kinds:
            by_id = {}
            for form in dict.fromkeys(forms):
                rows = connection.execute(
                    "SELECT e.id, e.kind, e.name FROM entity_forms f "
                    "CROSS JOIN entities e ON e.id=f.entity_id "
                    "WHERE f.form=? AND e.kind=? ORDER BY f.entity_id LIMIT ?",
                    (form, exact_kind, limit),
                ).fetchall()
                by_id.update((row[0], row) for row in rows)
            # The union's first K IDs are within each form's first K IDs.
            # Deduplicate only the bounded candidates, preserving the previous
            # per-kind ID ordering and native song-before-artist preference.
            matches.extend(by_id[entity_id] for entity_id in sorted(by_id)[:limit])
            if kind == "songs" and len(matches) >= limit:
                return matches[:limit]
        return matches[:limit] if kind == "songs" else matches

    def resolve(self, raw_query: str, forms: Sequence[str], *, limit: int, kind: str | None,
                match_kind: str | None = None, cache_token=None) -> list[str]:
        result = [raw_query]
        seen = {raw_query}
        candidate_limit = min(max(limit * 4, 32), 256)
        # Pin the readiness check and both lookup phases to the same version.
        with self._reader() as connection:
            if not self._state(connection)["ready"]:
                return result
            key = ("resolve", raw_query, tuple(forms), limit, kind, match_kind, cache_token)
            cached = self._cache_get(key)
            if cached is not None:
                return cached
            lookup_kind = match_kind or kind
            scope = " AND e.kind=?" if match_kind or kind in {"artists", "albums"} else ""
            # Bound each kind separately before sharing the output slots. A
            # global song-first LIMIT can hide even exact artist/album matches.
            exact = self._exact_matches(connection, forms, limit=candidate_limit, kind=lookup_kind,
                                        strict_kind=match_kind is not None)
            if match_kind:
                exact = [row for row in exact if row[1] == match_kind]

            def append(name: str) -> None:
                if name not in seen and len(result) < limit:
                    seen.add(name)
                    result.append(name)

            def collect(matches: list) -> None:
                # Only the native song endpoint needs artist/album matches
                # expanded into titles. Subsonic can search those names itself.
                if kind == "songs":
                    for _, entity_kind, name in matches:
                        if entity_kind == "songs":
                            append(name)
                    for entity_id, entity_kind, _ in matches:
                        if len(result) >= limit:
                            break
                        if entity_kind == "songs":
                            continue
                        condition = ("s.artist_id=? OR s.album_artist_id=?"
                                     if entity_kind == "artists" else "s.album_id=?")
                        ids = (entity_id, entity_id) if entity_kind == "artists" else (entity_id,)
                        for (name,) in connection.execute(
                            "SELECT DISTINCT e.name FROM songs s "
                            "JOIN entities e ON e.id=s.title_id "
                            f"WHERE ({condition}) LIMIT ?", (*ids, limit),
                        ):
                            append(name)
                elif kind is None:
                    groups = [[name for _, entity_kind, name in matches if entity_kind == group]
                              for group in ("artists", "albums", "songs")]
                    for names in zip_longest(*groups):
                        for name in names:
                            if name is not None:
                                append(name)
                else:
                    for _, _, name in matches:
                        append(name)

            collect(exact)
            if len(result) >= limit:
                return self._cache_put(key, result)
            exact_ids = {match[0] for match in exact}
            partials = []
            for table, values in (
                ("entity_fts", [form for form in forms if len(form) >= 3]),
                ("entity_short_fts", [_short_token(form) for form in forms if len(form) < 3]),
            ):
                if not values:
                    continue
                expression = " OR ".join('"' + value.replace('"', '""') + '"' for value in values)
                column = "terms" if table == "entity_fts" else "short_terms"
                expression = f"{column}:({expression})"
                if scope:
                    expression += f' AND kind:"{lookup_kind}"'
                # rank is FTS5's BM25 score, ascending. LIMIT bounds all Python
                # materialization even for broad matches in a large library.
                partials.extend(connection.execute(
                    f"SELECT e.id, e.kind, e.name FROM {table} "
                    f"JOIN entities e ON e.id={table}.rowid "
                    f"WHERE {table} MATCH ?{scope} ORDER BY rank LIMIT ?",
                    (expression, *((lookup_kind,) if scope else ()), candidate_limit),
                ).fetchall())
            collect([match for match in partials if match[0] not in exact_ids])
            return self._cache_put(key, result)

    def has_exact_music_name(self, forms):
        with self._reader() as connection:
            return self._state(connection)["ready"] and any(
                self._exact_matches(connection, forms, limit=1, kind=kind, strict_kind=True)
                for kind in ("artists", "songs")
            )

    def work_entity_songs(self, aliases, *, limit):
        """Expand verified title and album references, sharing slots across albums."""
        groups = {"albums": {}, "songs": {}}
        for entity, (literal, anchors) in aliases:
            for kind, matches in groups.items():
                ids = self.match_ids(literal, limit=96, kinds=(kind,))
                if anchors:
                    ids.update(self.match_ids(anchors, limit=64, kinds=(kind,)))
                if not ids:
                    continue
                placeholders = ",".join("?" for _ in ids)
                with self._reader() as connection:
                    for id_, name in connection.execute(
                        f"SELECT id, name FROM entities WHERE id IN ({placeholders}) ORDER BY name, id",
                        tuple(sorted(ids)),
                    ):
                        if id_ not in matches and entity.matches({"title": name}):
                            matches[id_] = entity

        albums, titles = [], {}
        with self._reader() as connection:
            for id_, entity in groups["albums"].items():
                album_ids = connection.execute(
                    "SELECT id FROM albums WHERE entity_id=? LIMIT 2", (id_,),
                ).fetchall()
                if len(album_ids) == 1:
                    entity = WorkEntity(entity.name, album_id=album_ids[0][0])
                rows = connection.execute(
                    "SELECT s.id FROM songs s JOIN entities t ON t.id=s.title_id "
                    "WHERE s.album_id=? ORDER BY t.name, s.id LIMIT ?", (id_, limit),
                ).fetchall()
                albums.append([(song_id, entity) for (song_id,) in rows])
            for id_, entity in groups["songs"].items():
                rows = connection.execute(
                    "SELECT id FROM songs WHERE title_id=? ORDER BY id LIMIT ?", (id_, limit),
                )
                for (song_id,) in rows:
                    titles.setdefault(song_id, entity)
                    if len(titles) >= limit:
                        break
                if len(titles) >= limit:
                    break

        # A few title-tagged tracks can share the pool with strongly tagged OSTs.
        # One album or a redundant alias cannot consume the other discs' slots.
        pool = {}
        for batch in zip_longest(*albums, list(titles.items())):
            for match in batch:
                if match is not None:
                    pool.setdefault(*match)
                    if len(pool) >= limit:
                        return pool
        return pool

    def work_songs(self, target, forms):
        """Read title candidates first so artist spellings can't hide a title."""
        literal, anchors = forms
        ids = self.match_ids(literal, limit=256, kinds=("songs",))
        if anchors:
            ids.update(self.match_ids(anchors, limit=96, kinds=("songs",)))
        if not ids:
            return []
        placeholders = ",".join("?" for _ in ids)
        with self._reader() as connection:
            titles = connection.execute(
                f"SELECT id,name FROM entities WHERE id IN ({placeholders})", tuple(sorted(ids)),
            )
            title_ids = [id_ for id_, name in titles if target.title_matches(name)]
            if not title_ids:
                return []
            placeholders = ",".join("?" for _ in title_ids)
            rows = connection.execute(
                "SELECT s.id,t.name,a.name FROM songs s "
                "JOIN entities t ON t.id=s.title_id "
                "LEFT JOIN entities a ON a.id=s.artist_id "
                f"WHERE s.title_id IN ({placeholders}) ORDER BY s.id LIMIT 4096",
                title_ids,
            ).fetchall()
        return [{"id": id_, "title": title, "artist": artist} for id_, title, artist in rows]

    def work_titles(self, target, forms, *, limit, cache_token=None):
        """Validate bounded directed candidates against existing song/artist joins."""
        names = self.resolve("", forms, limit=33, kind="songs", match_kind="songs",
                             cache_token=cache_token)[1:]
        accepted = []
        with self._reader() as connection:
            if not self._state(connection)["ready"]:
                return accepted
            for name in names:
                rows = connection.execute(
                    "SELECT title.name, artist.name FROM entities title "
                    "JOIN songs s ON s.title_id=title.id "
                    "LEFT JOIN entities artist ON artist.id=s.artist_id "
                    "WHERE title.kind='songs' AND title.name=? LIMIT 256", (name,),
                )
                if any(target.matches({"title": title, "artist": artist})
                       for title, artist in rows):
                    accepted.append(name)
                    if len(accepted) >= limit:
                        break
        return accepted

    def hit_count(self, forms: Sequence[str], *, limit: int, include_albums=False,
                  require_ready=False) -> int:
        kinds = ("songs", "artists", "albums") if include_albums else ("songs", "artists")
        return len(self.match_ids(forms, limit=limit, kinds=kinds, require_ready=require_ready))

    def match_ids(self, forms: Sequence[str], *, limit: int,
                  kinds=("songs", "artists"), require_ready=False) -> set[int]:
        """Bounded entity matches for AI admission and literal candidate validation."""
        seen = set()
        if limit <= 0:
            return seen
        with self._reader() as connection:
            if not self._state(connection)["ready"]:
                if require_ready:
                    raise IndexNotReady("Metadata index is not ready")
                return seen
            for kind in kinds:
                for row in self._exact_matches(connection, forms, limit=limit, kind=kind,
                                               strict_kind=True):
                    if row[1] == kind:
                        seen.add(row[0])
                if len(seen) >= limit:
                    return set(sorted(seen)[:limit])
                for table, values in (
                    ("entity_fts", [form for form in forms if len(form) >= 3]),
                    ("entity_short_fts", [_short_token(form) for form in forms if len(form) < 3]),
                ):
                    if not values:
                        continue
                    column = "terms" if table == "entity_fts" else "short_terms"
                    expression = " OR ".join('"' + value.replace('"', '""') + '"' for value in values)
                    expression = f'{column}:({expression}) AND kind:"{kind}"'
                    seen.update(row[0] for row in connection.execute(
                        f"SELECT rowid FROM {table} WHERE {table} MATCH ? LIMIT ?",
                        (expression, limit),
                    ))
                    if len(seen) >= limit:
                        return set(sorted(seen)[:limit])
        return seen


class IndexWriter:
    """Serialized, bounded writer with durable batch checkpoints.

    Only the uncommitted batch rolls back on close. Successful watermarks and
    readiness never advance until commit(); generation cleanup is deferred until
    all source pages have been read successfully.
    """

    def __init__(self, database: IndexDatabase, forms: Callable[[str, str], tuple[str, ...]]):
        self.database = database
        self.forms = forms
        self.connection: sqlite3.Connection | None = None
        self._entities: OrderedDict[tuple[str, str], int] = OrderedDict()
        self.song_count = 0
        self.skipped_songs = 0
        self.progress: dict = {}

    def begin(self, options: dict | None = None) -> None:
        self.database.initialize()
        self.connection = self.database.connect(writer=True)
        connection = self.connection
        owners = connection.execute(
            "SELECT source_key FROM index_state UNION SELECT source_key FROM sync_progress",
        ).fetchall()
        saved = connection.execute(
            "SELECT payload FROM sync_progress WHERE singleton=1",
        ).fetchone()
        resetting = bool(saved and json.loads(saved[0]).get("resetting"))
        if resetting or any(owner != self.database.source_key for (owner,) in owners):
            self._reset_source()
        options = options or {}
        saved = connection.execute(
            "SELECT payload FROM sync_progress WHERE singleton=1 AND source_key=?",
            (self.database.source_key,),
        ).fetchone()
        previous = json.loads(saved[0]) if saved else None
        identity = ("backend", "page_size", "full", "watermarks")
        # Empty scans advance lastScan without invalidating committed offsets.
        if (options.get("scan") is not None and previous and previous.get("scan") is not None
                and previous["scan"]["count"] == options["scan"]["count"]
                and all(previous.get(key) == options.get(key) for key in identity)):
            self.progress = previous
        else:
            self.progress = {
                **options, "generation": uuid4().hex, "cursor": {},
                "high_watermarks": ({} if options.get("full", True)
                                    else dict(options.get("watermarks", {}))),
                "processed_songs": 0,
            }
        self.song_count = self.progress.get("processed_songs", 0)
        self.commit_batch()

    def _reset_source(self) -> None:
        """Invalidate ownership first, then clear the old source in bounded commits."""
        connection = self.connection
        connection.execute("DELETE FROM index_state")
        connection.execute("INSERT OR REPLACE INTO sync_progress VALUES(1, ?, ?)",
                           (self.database.source_key, '{"resetting":true}'))
        connection.commit()
        for table in ("songs", "albums", "artists"):
            while True:
                rows = connection.execute(f"SELECT id FROM {table} LIMIT 500").fetchall()
                if not rows:
                    break
                connection.executemany(f"DELETE FROM {table} WHERE id=?", rows)
                connection.execute("DELETE FROM entity_gc")
                connection.commit()
        while True:
            rows = connection.execute(
                "SELECT id, kind, terms, short_terms FROM entities LIMIT 500",
            ).fetchall()
            if not rows:
                break
            self._remove_entities(rows)
            connection.commit()
        connection.execute("DELETE FROM entity_gc")
        connection.execute("DELETE FROM sync_progress")
        connection.commit()

    def _delete_fts(self, row: tuple) -> None:
        entity_id, kind, terms, short_terms = row
        # External-content FTS5 requires the OLD text before touching its source
        # row. Both indexes, exact forms and the source mutate in one transaction.
        self.connection.execute(
            "INSERT INTO entity_fts(entity_fts, rowid, terms, kind) VALUES('delete', ?, ?, ?)",
            (entity_id, terms, kind),
        )
        self.connection.execute(
            "INSERT INTO entity_short_fts(entity_short_fts, rowid, short_terms, kind) "
            "VALUES('delete', ?, ?, ?)", (entity_id, short_terms, kind),
        )

    def _remove_entities(self, rows: Sequence[tuple]) -> None:
        for row in rows:
            self._delete_fts(row)
            self.connection.execute("DELETE FROM entity_forms WHERE entity_id=?", (row[0],))
            self.connection.execute("DELETE FROM entities WHERE id=?", (row[0],))
        self._entities.clear()

    def _entity(self, kind: str, name: str) -> int | None:
        if not name.strip():
            return None
        key = (kind, name)
        if key in self._entities:
            self._entities.move_to_end(key)
            return self._entities[key]
        connection = self.connection
        row = connection.execute(
            "SELECT id, kind, terms, short_terms FROM entities WHERE kind=? AND name=?", key,
        ).fetchone()
        forms = self.forms(kind, name)
        terms, short_terms = "\n".join(forms), _short_terms(forms)
        if row and (row[2], row[3]) == (terms, short_terms):
            entity_id = row[0]
        else:
            if row:
                entity_id = row[0]
                self._delete_fts(row)
                connection.execute("DELETE FROM entity_forms WHERE entity_id=?", (entity_id,))
                connection.execute("UPDATE entities SET terms=?, short_terms=? WHERE id=?",
                                   (terms, short_terms, entity_id))
            else:
                entity_id = connection.execute(
                    "INSERT INTO entities(kind, name, terms, short_terms) VALUES(?, ?, ?, ?)",
                    (kind, name, terms, short_terms),
                ).lastrowid
            connection.executemany("INSERT INTO entity_forms(form, entity_id) VALUES(?, ?)",
                                   ((form, entity_id) for form in forms))
            connection.execute("INSERT INTO entity_fts(rowid, terms, kind) VALUES(?, ?, ?)",
                               (entity_id, terms, kind))
            connection.execute("INSERT INTO entity_short_fts(rowid, short_terms, kind) VALUES(?, ?, ?)",
                               (entity_id, short_terms, kind))
        self._entities[key] = entity_id
        if len(self._entities) > 8192:
            self._entities.popitem(last=False)
        return entity_id

    def _generation(self, kind: str) -> str:
        return self.progress.get("generations", {}).get(kind, self.progress["generation"])

    def add_artist(self, source_id: str, name: str) -> None:
        entity_id = self._entity("artists", name)
        if entity_id is not None:
            self.connection.execute(
                "INSERT INTO artists VALUES(?, ?, ?) ON CONFLICT(id) DO UPDATE SET "
                "entity_id=excluded.entity_id, generation=excluded.generation",
                (source_id, entity_id, self._generation("artists")),
            )

    def add_album(self, source_id: str, name: str, artist: str) -> None:
        entity_id = self._entity("albums", name)
        artist_id = self._entity("artists", artist)
        if entity_id is not None:
            self.connection.execute(
                "INSERT INTO albums VALUES(?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET "
                "entity_id=excluded.entity_id, artist_id=excluded.artist_id, "
                "generation=excluded.generation",
                (source_id, entity_id, artist_id, self._generation("albums")),
            )

    def add_songs(self, songs: Sequence[tuple[str, str, str, str, str]]) -> int:
        for source_id, title, artist, album, album_artist in songs:
            if (isinstance(source_id, bool) or not isinstance(source_id, (str, int))
                    or not str(source_id).strip() or not isinstance(title, str) or not title.strip()):
                self.skipped_songs += 1
                continue
            values = (str(source_id), self._entity("songs", title), self._entity("artists", artist),
                      self._entity("albums", album), self._entity("artists", album_artist),
                      self._generation("songs"))
            self.connection.execute(
                "INSERT INTO songs VALUES(?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET "
                "title_id=excluded.title_id, artist_id=excluded.artist_id, album_id=excluded.album_id, "
                "album_artist_id=excluded.album_artist_id, generation=excluded.generation", values,
            )
            self.song_count += 1
        return self.song_count

    def add_records(self, kind: str, records: Sequence[dict]) -> None:
        """Normalize one native page slice without retaining library-wide data."""
        if kind == "songs":
            def text(record, *keys):
                return next((record[key] for key in keys if isinstance(record.get(key), str)), "")

            self.add_songs([
                (record.get("id"), text(record, "title"), text(record, "artist"),
                 text(record, "album"), text(record, "albumArtist", "album_artist", "artist"))
                for record in records
            ])
        else:
            for record in records:
                source_id, name = record.get("id"), record.get("name")
                if (not isinstance(source_id, (str, int)) or isinstance(source_id, bool)
                        or not str(source_id).strip() or not isinstance(name, str) or not name.strip()):
                    continue
                if kind == "artists":
                    self.add_artist(str(source_id), name)
                elif kind == "albums":
                    artist = record.get("albumArtist") or record.get("artist") or ""
                    self.add_album(str(source_id), name, artist if isinstance(artist, str) else "")
                else:
                    raise ValueError("Unknown metadata kind")

    def commit_batch(self) -> None:
        self.progress["processed_songs"] = self.song_count
        self.connection.execute(
            "INSERT INTO sync_progress VALUES(1, ?, ?) ON CONFLICT(singleton) DO UPDATE SET "
            "source_key=excluded.source_key, payload=excluded.payload",
            (self.database.source_key, json.dumps(self.progress, sort_keys=True)),
        )
        self.connection.commit()

    def cleanup_batch(self, size: int = 500) -> bool:
        """Scan each primary-key range once; never repeatedly scan 450k live rows."""
        if self.progress.get("cleanup_done"):
            return True
        cursor = self.progress.setdefault("cleanup", {})
        if (not self.progress.get("full", True)
                or self.progress.get("skip_generation_cleanup")):
            ids = self.connection.execute(
                "SELECT entity_id FROM entity_gc ORDER BY entity_id LIMIT ?", (size,),
            ).fetchall()
            if ids:
                rows = self.connection.execute(
                    "SELECT e.id, e.kind, e.terms, e.short_terms FROM entities e "
                    "WHERE e.id IN (SELECT entity_id FROM entity_gc ORDER BY entity_id LIMIT ?) "
                    f"AND {_UNREFERENCED_ENTITY}", (size,),
                ).fetchall()
                self._remove_entities(rows)
                self.connection.executemany("DELETE FROM entity_gc WHERE entity_id=?", ids)
            self.progress["cleanup_done"] = len(ids) < size
            self.commit_batch()
            return self.progress["cleanup_done"]
        if self.progress.get("full", True):
            for table in ("songs", "albums", "artists"):
                if cursor.get(f"{table}_done"):
                    continue
                rows = self.connection.execute(
                    f"SELECT id, generation FROM {table} WHERE id>? ORDER BY id LIMIT ?",
                    (cursor.get(table, ""), size),
                ).fetchall()
                self.connection.executemany(
                    f"DELETE FROM {table} WHERE id=?",
                    ((source_id,) for source_id, generation in rows
                     if generation != self._generation(table)),
                )
                if rows:
                    cursor[table] = rows[-1][0]
                if len(rows) < size:
                    cursor[f"{table}_done"] = True
                self.commit_batch()
                return False
        # First select a bounded ID range, then test references inside it. A
        # LIMIT on orphan matches alone would rescan all earlier live entities.
        ids = self.connection.execute(
            "SELECT id FROM entities WHERE id>? ORDER BY id LIMIT ?",
            (cursor.get("entities", 0), size),
        ).fetchall()
        if ids:
            rows = self.connection.execute(
                "SELECT e.id, e.kind, e.terms, e.short_terms FROM entities e WHERE "
                f"e.id>? AND e.id<=? AND {_UNREFERENCED_ENTITY}",
                (cursor.get("entities", 0), ids[-1][0]),
            ).fetchall()
            self._remove_entities(rows)
            cursor["entities"] = ids[-1][0]
            self.connection.execute("DELETE FROM entity_gc WHERE entity_id<=?", (ids[-1][0],))
        self.progress["cleanup_done"] = len(ids) < size
        self.commit_batch()
        return self.progress["cleanup_done"]

    def commit(self) -> dict:
        # The synchronous convenience API also finishes in bounded transactions.
        while not self.cleanup_batch():
            pass
        counts = {kind: self.connection.execute(f"SELECT count(*) FROM {kind}").fetchone()[0]
                  for kind in ("songs", "artists", "albums")}
        now = datetime.now(UTC).isoformat()
        previous = self.connection.execute(
            "SELECT last_full_sync FROM index_state WHERE singleton=1",
        ).fetchone()
        last_full = now if self.progress.get("full", True) else (previous[0] if previous else None)
        self.connection.execute(
            "INSERT OR REPLACE INTO index_state "
            "(singleton, source_key, last_sync, songs, artists, albums, last_full_sync, "
            "scan, watermarks, aliases_hash) VALUES(1, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (self.database.source_key, now, counts["songs"], counts["artists"], counts["albums"],
             last_full, json.dumps(self.progress.get("scan")),
             json.dumps(self.progress.get("high_watermarks", {})),
             self.progress.get("aliases_hash", "")),
        )
        self.connection.execute("DELETE FROM sync_progress")
        self.connection.commit()
        return counts

    def close(self) -> None:
        if self.connection is not None:
            try:
                self.connection.rollback()
            finally:
                self.connection.close()
                self.connection = None
        self._entities.clear()
