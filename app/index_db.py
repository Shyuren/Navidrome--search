"""Bounded-memory SQLite metadata storage and FTS5 candidate lookup.

Each refresh uses one WAL transaction. Readers use independent connections and
see the previous complete library until both metadata and search terms commit.
Only the refresh writer crosses worker threads; its calls are serialized by the
indexer, including cancellation cleanup. All other connections are thread-local.
"""

from __future__ import annotations

import logging
import sqlite3
import threading
import unicodedata
from collections import OrderedDict
from collections.abc import Callable, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from itertools import groupby
from pathlib import Path

_LOGGER = logging.getLogger(__name__)
_SCHEMA_VERSION = 2
_SCHEMA = """
CREATE TABLE IF NOT EXISTS index_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    source_key TEXT NOT NULL,
    last_sync TEXT NOT NULL,
    songs INTEGER NOT NULL,
    artists INTEGER NOT NULL,
    albums INTEGER NOT NULL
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
    entity_id INTEGER NOT NULL REFERENCES entities(id)
);
CREATE TABLE IF NOT EXISTS albums (
    id TEXT PRIMARY KEY,
    entity_id INTEGER NOT NULL REFERENCES entities(id),
    artist_id INTEGER REFERENCES entities(id)
);
CREATE TABLE IF NOT EXISTS songs (
    id TEXT PRIMARY KEY,
    title_id INTEGER NOT NULL REFERENCES entities(id),
    artist_id INTEGER REFERENCES entities(id),
    album_id INTEGER REFERENCES entities(id),
    album_artist_id INTEGER REFERENCES entities(id)
);
CREATE INDEX IF NOT EXISTS songs_title ON songs(title_id);
CREATE INDEX IF NOT EXISTS songs_artist ON songs(artist_id);
CREATE INDEX IF NOT EXISTS songs_album ON songs(album_id);
CREATE INDEX IF NOT EXISTS songs_album_artist ON songs(album_artist_id);
"""


def _short_token(value: str) -> str:
    # Encode punctuation as well as letters so MATCH always receives a literal
    # token, never FTS syntax. This companion index handles 1/2-character queries
    # which SQLite's trigram tokenizer cannot match.
    return "".join(f"x{ord(character):x}" for character in value)


def _short_terms(forms: Sequence[str]) -> str:
    tokens: dict[str, None] = {}
    for form in forms:
        # Latin/pinyin runs need only a two-character prefix. Keep sliding
        # windows for CJK (including mixed-script names), never lone ASCII.
        for latin, characters in groupby(
            form, key=lambda character: character.isascii()
            or "LATIN" in unicodedata.name(character, ""),
        ):
            text = "".join(characters)
            if latin:
                if len(text) >= 2:
                    tokens[_short_token(text[:2])] = None
            else:
                for size in (1, 2):
                    for start in range(len(text) - size + 1):
                        tokens[_short_token(text[start:start + size])] = None
    return " ".join(tokens)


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
        try:
            connection.execute("BEGIN")
            yield connection
        finally:
            try:
                # In particular, early returns and failed MATCH queries must
                # release the WAL snapshot before this connection is reused.
                connection.rollback()
            finally:
                lock.release()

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

    def resolve(self, raw_query: str, forms: Sequence[str], *, limit: int, kind: str | None) -> list[str]:
        result = [raw_query]
        seen = {raw_query}
        candidate_limit = min(max(limit * 4, 32), 256)
        # Pin the readiness check and both lookup phases to the same version.
        with self._reader() as connection:
            if not self._state(connection)["ready"]:
                return result
            scope = " AND e.kind=?" if kind in {"artists", "albums"} else ""
            parameters = (*forms, *((kind,) if scope else ()), candidate_limit)
            exact = connection.execute(
                "SELECT e.id, e.kind, e.name FROM entity_forms f "
                "JOIN entities e ON e.id=f.entity_id "
                f"WHERE f.form IN ({','.join('?' for _ in forms)}){scope} "
                "GROUP BY e.id ORDER BY CASE e.kind WHEN 'songs' THEN 0 "
                "WHEN 'artists' THEN 1 ELSE 2 END, e.id LIMIT ?", parameters,
            ).fetchall()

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
                if kind != "songs":
                    for _, _, name in matches:
                        append(name)

            collect(exact)
            if len(result) >= limit:
                return result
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
                    expression += f' AND kind:"{kind}"'
                # rank is FTS5's BM25 score, ascending. LIMIT bounds all Python
                # materialization even for broad matches in a large library.
                partials.extend(connection.execute(
                    f"SELECT e.id, e.kind, e.name FROM {table} "
                    f"JOIN entities e ON e.id={table}.rowid "
                    f"WHERE {table} MATCH ?{scope} ORDER BY rank LIMIT ?",
                    (expression, *((kind,) if scope else ()), candidate_limit),
                ).fetchall())
            collect([match for match in partials if match[0] not in exact_ids])
        return result


class IndexWriter:
    """One bounded-cache writer, used sequentially through asyncio.to_thread."""

    def __init__(self, database: IndexDatabase, forms: Callable[[str, str], tuple[str, ...]]):
        self.database = database
        self.forms = forms
        self.connection: sqlite3.Connection | None = None
        self._entities: OrderedDict[tuple[str, str], int] = OrderedDict()
        self.song_count = 0

    def begin(self) -> None:
        self.database.initialize()
        self.connection = self.database.connect(writer=True)
        self.connection.execute("BEGIN IMMEDIATE")
        for table in ("entity_fts", "entity_short_fts"):
            self.connection.execute(f"INSERT INTO {table}({table}) VALUES('delete-all')")
        for table in ("songs", "albums", "artists", "entity_forms", "entities"):
            self.connection.execute(f"DELETE FROM {table}")

    def _entity(self, kind: str, name: str) -> int | None:
        if not name.strip():
            return None
        key = (kind, name)
        if key in self._entities:
            self._entities.move_to_end(key)
            return self._entities[key]
        connection = self.connection
        row = connection.execute("SELECT id FROM entities WHERE kind=? AND name=?", key).fetchone()
        if row:
            entity_id = row[0]
        else:
            forms = self.forms(kind, name)
            terms, short_terms = "\n".join(forms), _short_terms(forms)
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

    def add_artist(self, source_id: str, name: str) -> None:
        entity_id = self._entity("artists", name)
        if entity_id is not None:
            self.connection.execute("INSERT OR IGNORE INTO artists VALUES(?, ?)",
                                    (source_id, entity_id))

    def add_album(self, source_id: str, name: str, artist: str) -> None:
        entity_id = self._entity("albums", name)
        artist_id = self._entity("artists", artist)
        if entity_id is not None:
            self.connection.execute("INSERT OR IGNORE INTO albums VALUES(?, ?, ?)",
                                    (source_id, entity_id, artist_id))

    def add_songs(self, songs: Sequence[tuple[str, str, str, str, str]]) -> int:
        for source_id, title, artist, album, album_artist in songs:
            if self.connection.execute("SELECT 1 FROM songs WHERE id=?", (source_id,)).fetchone():
                continue
            values = (source_id, self._entity("songs", title), self._entity("artists", artist),
                      self._entity("albums", album), self._entity("artists", album_artist))
            self.connection.execute("INSERT INTO songs VALUES(?, ?, ?, ?, ?)", values)
            self.song_count += 1
        return self.song_count

    def commit(self) -> dict:
        counts = {kind: self.connection.execute(f"SELECT count(*) FROM {kind}").fetchone()[0]
                  for kind in ("songs", "artists", "albums")}
        self.connection.execute(
            "INSERT OR REPLACE INTO index_state VALUES(1, ?, ?, ?, ?, ?)",
            (self.database.source_key, datetime.now(UTC).isoformat(),
             counts["songs"], counts["artists"], counts["albums"]),
        )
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
