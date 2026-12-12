"""Locked acceptance tests for M2 ticket T-04 -- real IDs, shared lexemes, v5 generations.

T-04 replaces the ad-hoc terms/FTS projection with a v5 catalog generation that
keeps *real* upstream IDs and relations, shares one lexeme table across entities,
ingests the same shapes from the public API and a read-only Navidrome SQLite file,
and publishes through an atomic pointer with reader leases and bounded checkpoints.

This module only adds the locked test file. No ``app/`` code, ``.pipeline/`` file or
existing test is modified. Every new symbol is imported *inside* a test, so
``pytest --collect-only`` stays green while each test fails (RED) until T-04 lands.

Public contract locked here
===========================

``app.catalog_schema``
    ``CATALOG_SCHEMA_VERSION = 5``; ``MAX_FORMS_PER_NAME = 12``;
    ``MAX_FORM_LENGTH = 64``; ``MAX_DELETE_KEYS = 32``; ``ROLE_MAIN``,
    ``ROLE_FEATURED``, ``ROLE_ALBUM_ARTIST``, ``ROLE_WRITER``, ``ROLE_UNKNOWN``
    and ``ROLES``; ``CatalogSchemaError``; ``create_schema(connection)`` and
    ``validate_schema(connection)``.

    v5 tables (all STRICT-safe, narrow only):

    * ``catalog_entity(pk, kind, upstream_id, name, missing, source_version,
      album_id, disc_number, track_number, year, duration_ms, genres,
      version_tags, recording_mbid, isrc, release_date, album_type,
      release_group_mbid, total_tracks, completeness, sort_name, mbid)`` with
      ``UNIQUE(kind, upstream_id)``. ``upstream_id`` is the untouched source ID
      (case and leading zeros preserved); absent narrow fields are ``NULL``.
    * ``entity_library(entity_pk, library_id)`` -- every evidenced membership,
      including one artist in several libraries.
    * ``song_album(song_pk, album_pk, library_id)`` -- the real album relation.
    * ``artist_edge(artist_pk, entity_pk, role, library_id)`` -- one row per
      role: main/featured/album-artist/writer/unknown are never collapsed.
    * ``lexeme(pk, key)``, ``lexeme_form(lexeme_id, form_type, form)`` with an
      index ``(form_type, form, lexeme_id)``, ``entity_lexeme(entity_pk,
      lexeme_id)`` -- forms are deduplicated per name+normalized version and a
      song never copies its artist's or album's forms.
    * ``short_posting(token, lexeme_id)``, ``lexeme_trigram(lexeme_id, gram)``,
      ``typo_key(lexeme_id, base_form, delete_key)``.
    * ``alias_target(form_id, target_kind, target_id, catalog_version)`` and
      ``ingest_checkpoint(singleton, source_key, source_kind, library_ids,
      schema_fingerprint, normalizer_version, id_generation, scan_marker,
      checkpoint, counts, capabilities, updated_at)``.
    * ``catalog_deletion(kind, entity_id, epoch)`` -- the bounded deletion view,
      seeked by ID.

``app.catalog_models`` (backwards compatible additions, all optional)
    ``SongProjection`` also carries ``album_id``, ``disc_number``,
    ``track_number``, ``year``, ``duration_ms``, ``genres``,
    ``recording_mbid``, ``isrc``. ``AlbumProjection`` adds ``release_date``,
    ``album_type``, ``release_group_mbid``, ``total_tracks``,
    ``completeness``. ``ArtistProjection`` adds ``sort_name``, ``mbid``.
    ``SyncCapabilities`` adds conservative flags ``library_artist``,
    ``album_enumeration``, ``artist_enumeration`` (default ``False`` when the
    source cannot prove them).

``app.sync_sources``
    ``CatalogSyncSource`` gains ``source_proof() -> dict``: a small,
    JSON-serializable proof of source binding, schema fingerprint, library set,
    scan/snapshot marker, normalized version and per-kind counts. ``SyncBatch``
    keeps its M1 fields.

``app.catalog_build``
    ``CatalogBuildError``; ``create_builder(settings, *, client=None,
    source=None) -> CatalogBuilder``; ``async build_catalog(settings, *,
    client=None, source=None, checkpoint=None) -> GenerationManifest`` (also
    the ``python -m app.catalog_build`` entry point via ``main()``);
    ``CatalogBuilder.settings``, ``CatalogBuilder.source_kind`` (``"api"`` or
    ``"db"``), ``await builder.probe_identity()``, ``builder.source_proof()``
    and ``await builder.build(checkpoint=None)``.

    ``build()`` probes once, applies each batch atomically through
    ``CatalogBuildSession.apply_batch()``, re-reads the proof after traversal and
    refuses to publish when the source binding, scan/snapshot marker or declared
    counts changed, when the iterator ends without a ``complete=True`` batch,
    or when a checkpoint was taken against another proof. Refusals leave the
    active generation and every entity untouched (no deletion, no publish).

``app.sqlite_backend``
    ``begin_generation()`` returns a v5 session that also exposes
    ``apply_batch(batch)`` (sync, atomic per batch) and ``database_path``;
    the M1 ``upsert_songs/albums/artists/edges``, ``verify`` and ``abort`` stay.
    ``publish_generation()`` is retryable after a pointer-write failure.
    ``read_lease()`` is a context manager yielding a lease with
    ``generation_id``, ``manifest`` and ``search_candidates(request)`` pinned to
    that generation. ``collect_garbage()`` removes only registered generations
    that are neither active, previous, nor leased; foreign files and legacy
    v2/v3/v4 artifacts are never touched.
"""

import hashlib
import json
import os
import re
import sqlite3
from contextlib import closing
from pathlib import Path

import httpx
import pytest

from app.config import Settings

SECRET_PASSWORD = "s3cr3t-P@ss"
LYRIC_MARKER = "LYRIC-MARKER-do-not-index"
AUDIO_MARKER = "/music/private/secret.mp3"
TOKEN_MARKER = "tok-should-never-persist"
COOKIE_MARKER = "cookie-should-never-persist"
STAMP = "2026-02-01T00:00:00Z"

_NAVIDROME_SCHEMA = """
CREATE TABLE library (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE artist (
    id TEXT PRIMARY KEY, name TEXT NOT NULL, sort_name TEXT, mbid TEXT,
    library_id INTEGER, missing INTEGER DEFAULT 0
);
CREATE TABLE album (
    id TEXT PRIMARY KEY, name TEXT NOT NULL, artist TEXT, artist_id TEXT,
    release_date TEXT, album_type TEXT, release_group_mbid TEXT,
    total_tracks INTEGER, library_id INTEGER, missing INTEGER DEFAULT 0
);
CREATE TABLE media_file (
    id TEXT PRIMARY KEY, title TEXT NOT NULL, artist TEXT, album TEXT,
    album_artist TEXT, album_id TEXT, artist_id TEXT, library_id INTEGER,
    missing INTEGER DEFAULT 0, disc_number INTEGER, track_number INTEGER,
    year INTEGER, duration INTEGER, genre TEXT, recording_mbid TEXT,
    isrc TEXT, updated_at TEXT, path TEXT, lyrics TEXT
);
CREATE TABLE library_artist (library_id INTEGER, artist_id TEXT);
"""

_NAVIDROME_LEGACY_SCHEMA = """
CREATE TABLE library (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE artist (
    id TEXT PRIMARY KEY, name TEXT NOT NULL, library_id INTEGER,
    missing INTEGER DEFAULT 0
);
CREATE TABLE album (
    id TEXT PRIMARY KEY, name TEXT NOT NULL, artist TEXT, library_id INTEGER,
    missing INTEGER DEFAULT 0
);
CREATE TABLE media_file (
    id TEXT PRIMARY KEY, title TEXT NOT NULL, artist TEXT, album TEXT,
    album_artist TEXT, library_id INTEGER, missing INTEGER DEFAULT 0,
    updated_at TEXT, path TEXT, lyrics TEXT
);
"""

_V5_TABLES = {
    "catalog_entity", "entity_library", "song_album", "artist_edge", "lexeme",
    "lexeme_form", "entity_lexeme", "short_posting", "lexeme_trigram", "typo_key",
    "alias_target", "ingest_checkpoint", "catalog_deletion",
}


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------


def _settings(index_path, **overrides):
    values = {
        "navidrome_url": "http://navidrome.test",
        "navidrome_user": "listener",
        "navidrome_password": SECRET_PASSWORD,
        "index_db_path": str(index_path),
    }
    values.update(overrides)
    return Settings(**values)


def _backend_for(settings):
    """Open the exact backend the configured factory builds, including its source scope."""
    from app.search_backend import create_search_backend

    return create_search_backend(settings)


def _readonly(path):
    return closing(sqlite3.connect(Path(path).as_uri() + "?mode=ro", uri=True))


def _generation_database(backend, manifest):
    root = Path(backend.directory)
    matches = [
        path for path in root.rglob("catalog.db")
        if manifest.generation_id in path.parts
    ]
    assert matches, f"no catalog.db for generation {manifest.generation_id} under {root}"
    return matches[0]


def _generation_directory(backend, manifest):
    return _generation_database(backend, manifest).parent


def _deletion_database(backend):
    """The sidecar deletion database the production read path opens."""
    matches = sorted(Path(backend.directory).rglob("deletions.db"))
    assert len(matches) == 1, matches
    return matches[0]


def _table_names(connection):
    return {
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        )
    }


def _columns(connection, table):
    return [row[1] for row in connection.execute(f'PRAGMA table_info("{table}")')]


def _scalar(connection, sql, params=()):
    row = connection.execute(sql, params).fetchone()
    return None if row is None else row[0]


def _plan(connection, sql, params=()):
    return [row[3] for row in connection.execute("EXPLAIN QUERY PLAN " + sql, params)]


def _assert_index_seek(plan, table):
    text = " | ".join(plan).upper()
    assert table.upper() in text, plan
    assert not re.search(rf"\bSCAN {re.escape(table.upper())}\b", text), plan


def _source_snapshot(path):
    """Logical + byte snapshot of a source SQLite file, used to prove zero writes."""
    path = Path(path)
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
        schema = connection.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()
        tables = [
            row[1]
            for row in schema
            if row[0] == "table" and not row[1].startswith("sqlite_")
        ]
        rows = {
            table: connection.execute(f'SELECT * FROM "{table}" ORDER BY rowid').fetchall()
            for table in tables
        }
    return {
        "schema": schema,
        "rows": rows,
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "journal": (path.parent / (path.name + "-journal")).exists(),
    }


def _batch(*, songs=(), albums=(), artists=(), edges=(), checkpoint=None, complete=False):
    from app.sync_sources import SyncBatch

    return SyncBatch(
        songs=tuple(songs),
        albums=tuple(albums),
        artists=tuple(artists),
        artist_edges=tuple(edges),
        checkpoint=dict(checkpoint or {}),
        complete=complete,
    )


def _song(song_id, title, **extra):
    from app.catalog_models import SongProjection

    return SongProjection(song_id=song_id, title=title, **extra)


_V5_STATE_TABLES = (
    "generation_identity", "catalog_entity", "entity_library", "song_album",
    "artist_edge", "pending_edge", "lexeme", "lexeme_form", "entity_lexeme",
    "short_posting", "lexeme_trigram", "typo_key", "alias_target", "alias_pending",
    "ingest_checkpoint", "catalog_deletion",
)


def _normalized_row(row):
    """A type-tagged row so SQLite's mixed value types sort deterministically."""
    return tuple((type(value).__name__, value) for value in row)


def _catalog_state(path):
    """Full row set of every real v5 table, plus counts and the checkpoint text."""
    with _readonly(path) as connection:
        tables = {
            row[0] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )
        }
        missing = set(_V5_STATE_TABLES) - tables
        assert not missing, missing
        counts = {
            table: _scalar(connection, f"SELECT count(*) FROM {table}")
            for table in _V5_STATE_TABLES
        }
        checkpoint = _scalar(connection, "SELECT checkpoint FROM ingest_checkpoint")
        rows = {
            table: tuple(sorted(
                (_normalized_row(row) for row in connection.execute(f'SELECT * FROM "{table}"')),
                key=repr,
            ))
            for table in _V5_STATE_TABLES
        }
    return counts, checkpoint, rows


def _checkpoint_text(path):
    with _readonly(path) as connection:
        return _scalar(connection, "SELECT checkpoint FROM ingest_checkpoint")


def _bounded_limits(value):
    """Largest list length and largest string under a JSON value."""
    largest_list, largest_string = 0, 0
    stack = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            stack.extend(item.keys())
            stack.extend(item.values())
        elif isinstance(item, list):
            largest_list = max(largest_list, len(item))
            stack.extend(item)
        elif isinstance(item, str):
            largest_string = max(largest_string, len(item))
    return largest_list, largest_string


def _ids(backend, query, **kwargs):
    from app.catalog_models import SearchRequest

    result = backend.search_candidates(SearchRequest(query=query, **kwargs))
    return {hit.entity_id for hit in result.hits}


def _search_request(query, **kwargs):
    from app.catalog_models import SearchRequest

    return SearchRequest(query=query, **kwargs)


# ---------------------------------------------------------------------------
# API fixtures
# ---------------------------------------------------------------------------


def _api_pages():
    return {
        "song": [
            {
                "id": "SoNG-0007", "title": "晴天", "artist": "周杰伦",
                "album": "叶惠美", "albumId": "ALB-0007", "artistId": "ART-0001",
                "libraryId": 1, "discNumber": 1, "trackNumber": 3, "year": 2003,
                "duration": 269, "genre": "Mandopop", "mbid": "rec-0007",
                "isrc": "CN-A00-03-00007", "createdAt": STAMP, "updatedAt": STAMP,
                "path": AUDIO_MARKER, "lyrics": LYRIC_MARKER,
            },
            {
                "id": "song-0008", "title": "夜曲", "artist": "周杰伦",
                "album": "十一月的萧邦", "albumId": "ALB-0008", "artistId": "ART-0001",
                "libraryId": 2, "createdAt": STAMP, "updatedAt": STAMP,
            },
        ],
        "album": [
            {
                "id": "ALB-0007", "name": "叶惠美", "artist": "周杰伦",
                "artistId": "ART-0001", "libraryId": 1, "releaseDate": "2003-07-31",
                "albumType": "album", "songCount": 11, "createdAt": STAMP,
                "updatedAt": STAMP,
            },
            {
                "id": "ALB-0008", "name": "十一月的萧邦", "artist": "周杰伦",
                "artistId": "ART-0001", "libraryId": 2, "createdAt": STAMP,
                "updatedAt": STAMP,
            },
        ],
        "artist": [
            {"id": "ART-0001", "name": "周杰伦", "libraryId": 1, "createdAt": STAMP},
            {"id": "ART-0002", "name": "方文山", "libraryId": 1, "createdAt": STAMP},
        ],
    }


def _api_client(pages, calls, *, page_size=2, fail_song_page=None, total_count=None,
                short_page=None):
    async def handler(request):
        calls.append(request)
        path = request.url.path
        if path.endswith("/rest/getMusicFolders.view"):
            return httpx.Response(200, json={"subsonic-response": {
                "status": "ok",
                "musicFolders": {"musicFolder": [
                    {"id": 1, "name": "Music"},
                    {"id": 2, "name": "Archive"},
                ]},
            }})
        if path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": TOKEN_MARKER})
        kind = path.rsplit("/", 1)[-1]
        start = int(request.url.params.get("_start", "0"))
        end = int(request.url.params.get("_end", str(start + page_size)))
        if fail_song_page is not None and kind == "song" and fail_song_page(request, start):
            return httpx.Response(500, json={"error": "injected"})
        rows = sorted(pages.get(kind, []), key=lambda row: str(row["id"]))
        if short_page is not None and kind == "song":
            rows = rows[:short_page]
        headers = {}
        if total_count is not None:
            headers["X-Total-Count"] = str(
                total_count[kind] if isinstance(total_count, dict) else total_count
            )
        return httpx.Response(200, json=rows[start:end], headers=headers)

    return httpx.AsyncClient(transport=httpx.MockTransport(handler), trust_env=False)


# ---------------------------------------------------------------------------
# SQLite fixtures
# ---------------------------------------------------------------------------


def _navidrome_db(base, *, modern=True):
    path = Path(base) / "navidrome.db"
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.executescript(_NAVIDROME_SCHEMA if modern else _NAVIDROME_LEGACY_SCHEMA)
        connection.executemany("INSERT INTO library VALUES (?, ?)", [(1, "Music"), (2, "Archive")])
        connection.executemany(
            "INSERT INTO artist (id, name, library_id, missing) VALUES (?, ?, ?, 0)",
            [("ART-0001", "周杰伦", 1), ("ART-0002", "方文山", 1), ("ART-EMPTY", "独立艺人", 2)],
        )
        connection.executemany(
            "INSERT INTO album (id, name, artist, library_id, missing) VALUES (?, ?, ?, ?, 0)",
            [("ALB-0001", "叶惠美", "周杰伦", 1), ("ALB-EMPTY", "未收录专辑", "独立艺人", 2)],
        )
        if modern:
            connection.executemany(
                "INSERT INTO media_file (id, title, artist, album, album_artist, album_id, "
                "artist_id, library_id, missing, disc_number, track_number, year, duration, "
                "genre, recording_mbid, isrc, updated_at, path, lyrics) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    ("S-0001", "晴天", "周杰伦", "叶惠美", "周杰伦", "ALB-0001", "ART-0001", 1,
                     1, 3, 2003, 269000, "Mandopop", "rec-0001", "CN-A00-03-00001", STAMP,
                     AUDIO_MARKER, LYRIC_MARKER),
                    ("S-0002", "夜曲", "周杰伦", "叶惠美", "周杰伦", "ALB-0001", "ART-0001", 2,
                     1, 1, 2005, 226000, "Mandopop", None, None, STAMP, AUDIO_MARKER, LYRIC_MARKER),
                    ("S-0099", "未知库之歌", "周杰伦", None, None, None, None, 99,
                     None, None, None, None, None, None, None, STAMP, AUDIO_MARKER,
                     LYRIC_MARKER),
                ],
            )
            connection.executemany(
                "INSERT INTO library_artist VALUES (?, ?)",
                [(1, "ART-0001"), (2, "ART-0001"), (1, "ART-0002"), (2, "ART-EMPTY")],
            )
        else:
            connection.executemany(
                "INSERT INTO media_file (id, title, artist, album, album_artist, library_id, "
                "missing, updated_at, path, lyrics) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?)",
                [
                    ("S-0001", "晴天", "周杰伦", "叶惠美", "周杰伦", 1, STAMP,
                     AUDIO_MARKER, LYRIC_MARKER),
                    ("S-0002", "夜曲", "周杰伦", "叶惠美", "周杰伦", 2, STAMP,
                     AUDIO_MARKER, LYRIC_MARKER),
                ],
            )
        connection.commit()
    return path


def _foreign_database(base):
    path = Path(base) / "notes.db"
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
        connection.execute("INSERT INTO notes VALUES (1, 'unrelated')")
        connection.commit()
    return path


def _legacy_generation(root, generation_id, *, user_version=4):
    from app.index_db import INDEX_DB_APPLICATION_ID

    directory = Path(root) / generation_id
    directory.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(directory / "catalog.db")) as connection:
        connection.execute(f"PRAGMA application_id={INDEX_DB_APPLICATION_ID}")
        connection.execute(f"PRAGMA user_version={user_version}")
        connection.execute("CREATE TABLE catalog (kind TEXT, entity_id TEXT, name TEXT)")
        connection.execute("INSERT INTO catalog VALUES ('song', 'legacy-1', '旧代次')")
        connection.commit()
    (directory / "manifest.json").write_text(
        json.dumps({"manifest": {"generation_id": generation_id}}), encoding="utf-8",
    )
    return directory


class _ScriptedSource:
    """A CatalogSyncSource whose batches, proofs and counts the test controls."""

    def __init__(self, batches, proofs, *, source_key="scripted-source"):
        self.batches = list(batches)
        self.proofs = list(proofs)
        self.source_key = source_key
        self.proof_calls = 0

    async def probe_identity(self):
        from app.catalog_models import SourceIdentity
        from app.sync_sources import SyncCapabilities

        return SourceIdentity(self.source_key, "http://scripted"), SyncCapabilities(
            incremental=True, resumable=True, library_artist=True,
            album_enumeration=True, artist_enumeration=True,
        )

    def source_proof(self):
        index = min(self.proof_calls, len(self.proofs) - 1)
        self.proof_calls += 1
        return dict(self.proofs[index])

    def iter_full_batches(self, checkpoint=None):
        async def generate():
            for batch in self.batches:
                yield batch

        return generate()


def _proof(*, scan="scan-1", songs=3):
    return {
        "source_key": "scripted-source",
        "schema": "sha256:scripted-schema",
        "libraries": [1],
        "scan": scan,
        "normalizer": "nfkc-1",
        "counts": {"song": songs, "album": 0, "artist": 0},
    }


# ---------------------------------------------------------------------------
# 1. Both ingestion entries keep real upstream IDs, relations and scope proof
# ---------------------------------------------------------------------------


async def test_configured_builder_ingests_api_and_readonly_db(tmp_path):
    from app.catalog_build import build_catalog, create_builder
    from app.catalog_schema import CATALOG_SCHEMA_VERSION
    from app.navidrome_db_source import NavidromeDbSyncSource

    assert CATALOG_SCHEMA_VERSION == 5

    calls = []
    api_index = tmp_path / "api" / "index.db"
    api_index.parent.mkdir(parents=True, exist_ok=True)
    api_settings = _settings(api_index, sync_page_size=2)
    pages = _api_pages()
    api_client = _api_client(
        pages, calls, page_size=2,
        total_count={kind: len(rows) for kind, rows in pages.items()},
    )
    async with api_client:
        builder = create_builder(api_settings, client=api_client)
        identity = await builder.probe_identity()
        assert identity.source_key
        assert builder.source_kind == "api"
        api_manifest = await builder.build()

    assert api_manifest.verified is True
    assert (api_manifest.song_count, api_manifest.album_count, api_manifest.artist_count) == (
        2, 2, 2,
    )
    # The generation stays bound to the factory source; the probe identity is the
    # publication proof recorded in ``ingest_checkpoint``.
    api_backend = _backend_for(api_settings)
    assert api_manifest.source_identity == api_backend.source_identity
    assert api_backend.active_manifest() == api_manifest
    api_db = _generation_database(api_backend, api_manifest)
    with _readonly(api_db) as connection:
        assert _scalar(connection, "PRAGMA user_version") == 5
        pairs = {(kind, upstream_id) for kind, upstream_id in connection.execute(
            "SELECT kind, upstream_id FROM catalog_entity"
        )}
        assert ("song", "SoNG-0007") in pairs
        assert ("album", "ALB-0007") in pairs
        assert ("artist", "ART-0001") in pairs
        assert ("song", "S-0001") not in pairs

        relation = connection.execute(
            "SELECT sa.library_id FROM song_album sa "
            "JOIN catalog_entity s ON s.pk=sa.song_pk "
            "JOIN catalog_entity a ON a.pk=sa.album_pk "
            "WHERE s.kind='song' AND s.upstream_id=? AND a.kind='album' "
            "AND a.upstream_id=?",
            ("SoNG-0007", "ALB-0007"),
        ).fetchall()
        assert relation == [(1,)]

        libraries = {
            library for (library,) in connection.execute(
                "SELECT el.library_id FROM entity_library el "
                "JOIN catalog_entity e ON e.pk=el.entity_pk "
                "WHERE e.kind='artist' AND e.upstream_id='ART-0001'"
            )
        }
        assert libraries == {1, 2}

        proof = connection.execute(
            "SELECT source_key, source_kind, library_ids, schema_fingerprint, "
            "normalizer_version, id_generation FROM ingest_checkpoint"
        ).fetchone()
        assert proof[0] == identity.source_key
        assert proof[1] == "api"
        assert set(json.loads(proof[2])) == {1, 2}
        assert proof[3] and proof[4]
        assert type(proof[5]) is int
        assert _scalar(
            connection,
            "SELECT album_id FROM catalog_entity WHERE kind='song' AND upstream_id=?",
            ("SoNG-0007",),
        ) == "ALB-0007"
        assert _scalar(
            connection,
            "SELECT disc_number FROM catalog_entity WHERE kind='song' AND upstream_id=?",
            ("SoNG-0007",),
        ) == 1

    db_source = _navidrome_db(tmp_path / "db")
    db_settings = _settings(tmp_path / "db-index" / "index.db",
                            navidrome_db_path=str(db_source))
    db_probe, _ = await NavidromeDbSyncSource(db_source).probe_identity()
    db_manifest = await build_catalog(db_settings)
    db_backend = _backend_for(db_settings)
    assert db_manifest.source_identity == db_backend.source_identity
    assert db_backend.active_manifest() == db_manifest
    with _readonly(_generation_database(db_backend, db_manifest)) as connection:
        pairs = {(kind, upstream_id) for kind, upstream_id in connection.execute(
            "SELECT kind, upstream_id FROM catalog_entity"
        )}
        assert ("song", "S-0001") in pairs
        assert ("album", "ALB-0001") in pairs
        assert ("artist", "ART-0001") in pairs
        proof = connection.execute(
            "SELECT source_key, source_kind FROM ingest_checkpoint"
        ).fetchone()
        assert proof[0] == db_probe.source_key
        assert proof[1] == "db"


# ---------------------------------------------------------------------------
# 2. Shared lexemes, library memberships and separate role edges
# ---------------------------------------------------------------------------


def test_shared_lexeme_memberships_and_role_edges(tmp_path):
    from app.catalog_models import (
        AlbumProjection,
        ArtistEdge,
        ArtistProjection,
        SourceIdentity,
    )
    from app.catalog_schema import (
        ROLE_ALBUM_ARTIST,
        ROLE_FEATURED,
        ROLE_MAIN,
        ROLE_WRITER,
    )
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    source = SourceIdentity("lexeme-source", "http://navidrome", "listener")
    session = backend.begin_generation(source)
    session.apply_batch(_batch(
        songs=[
            _song("S-1", "晴天", artist="周杰伦", album="叶惠美",
                  album_id="ALB-01", library_id=1),
            _song("S-2", "晴天", artist="周杰伦", album="叶惠美",
                  album_id="ALB-01", library_id=2),
            _song("S-3", "无专辑关系", artist="周杰伦", library_id=1),
            _song("S-99", "未知库之歌", artist="周杰伦", library_id=99),
        ],
        albums=[
            AlbumProjection(album_id="ALB-01", name="叶惠美", artist="周杰伦", library_id=1),
            AlbumProjection(album_id="ALB-02", name="第二张", artist="同名艺人", library_id=2),
        ],
        artists=[
            ArtistProjection(artist_id="ART-01", name="周杰伦", library_id=1),
            ArtistProjection(artist_id="ART-02", name="方文山", library_id=1),
            ArtistProjection(artist_id="ART-03", name="合作艺人", library_id=1),
            ArtistProjection(artist_id="ART-10", name="同名艺人", library_id=1),
            ArtistProjection(artist_id="ART-11", name="同名艺人", library_id=2),
        ],
        edges=[
            ArtistEdge("ART-01", "S-1", "song", ROLE_MAIN, 1),
            ArtistEdge("ART-03", "S-1", "song", ROLE_FEATURED, 1),
            ArtistEdge("ART-01", "ALB-01", "album", ROLE_ALBUM_ARTIST, 1),
            ArtistEdge("ART-02", "S-1", "song", ROLE_WRITER, 1),
            ArtistEdge("ART-01", "S-2", "song", ROLE_MAIN, 2),
        ],
        checkpoint={"kind": "song", "start": 4, "updated_at": STAMP},
        complete=True,
    ))
    manifest = backend.publish_generation(session)

    with _readonly(_generation_database(backend, manifest)) as connection:
        entities = {
            (kind, upstream_id): pk
            for pk, kind, upstream_id in connection.execute(
                "SELECT pk, kind, upstream_id FROM catalog_entity"
            )
        }
        assert entities[("song", "S-1")] != entities[("song", "S-2")]
        assert entities[("artist", "ART-10")] != entities[("artist", "ART-11")]
        assert _scalar(
            connection,
            "SELECT count(*) FROM catalog_entity WHERE kind='song' AND name='晴天'",
        ) == 2

        memberships = {
            (upstream, library) for upstream, library in connection.execute(
                "SELECT e.upstream_id, el.library_id FROM entity_library el "
                "JOIN catalog_entity e ON e.pk=el.entity_pk WHERE e.kind='artist'"
            )
        }
        assert ("ART-01", 1) in memberships
        assert ("ART-01", 2) in memberships
        assert ("ART-10", 1) in memberships
        assert ("ART-11", 2) in memberships

        roles = {
            (artist, role) for artist, role in connection.execute(
                "SELECT a.upstream_id, ae.role FROM artist_edge ae "
                "JOIN catalog_entity a ON a.pk=ae.artist_pk JOIN catalog_entity e "
                "ON e.pk=ae.entity_pk WHERE e.kind='song' AND e.upstream_id='S-1'"
            )
        }
        assert ("ART-01", ROLE_MAIN) in roles
        assert ("ART-03", ROLE_FEATURED) in roles
        assert ("ART-02", ROLE_WRITER) in roles
        album_roles = {
            (artist, role) for artist, role in connection.execute(
                "SELECT a.upstream_id, ae.role FROM artist_edge ae "
                "JOIN catalog_entity a ON a.pk=ae.artist_pk JOIN catalog_entity e "
                "ON e.pk=ae.entity_pk WHERE e.kind='album' AND e.upstream_id='ALB-01'"
            )
        }
        assert ("ART-01", ROLE_ALBUM_ARTIST) in album_roles
        assert ("ART-01", ROLE_MAIN) not in album_roles

        assert _scalar(
            connection,
            "SELECT count(*) FROM artist_edge ae JOIN catalog_entity e "
            "ON e.pk=ae.entity_pk WHERE e.upstream_id='S-3'",
        ) == 0
        assert _scalar(
            connection,
            "SELECT count(*) FROM song_album sa JOIN catalog_entity s "
            "ON s.pk=sa.song_pk WHERE s.upstream_id='S-3'",
        ) == 0

        assert _scalar(
            connection,
            "SELECT count(DISTINCT l.pk) FROM lexeme l "
            "JOIN lexeme_form lf ON lf.lexeme_id=l.pk "
            "WHERE lf.form_type='original' AND lf.form='晴天'",
        ) == 1
        assert _scalar(
            connection,
            "SELECT count(DISTINCT l.pk) FROM lexeme l "
            "JOIN lexeme_form lf ON lf.lexeme_id=l.pk "
            "WHERE lf.form_type='original' AND lf.form='周杰伦'",
        ) == 1
        assert _scalar(
            connection,
            "SELECT count(DISTINCT l.pk) FROM lexeme l "
            "JOIN lexeme_form lf ON lf.lexeme_id=l.pk "
            "WHERE lf.form_type='original' AND lf.form='同名艺人'",
        ) == 1

        song_pk = entities[("song", "S-1")]
        leaked = connection.execute(
            "SELECT lf.form FROM entity_lexeme el "
            "JOIN lexeme_form lf ON lf.lexeme_id=el.lexeme_id "
            "WHERE el.entity_pk=? AND lf.form IN ('周杰伦', '叶惠美')",
            (song_pk,),
        ).fetchall()
        assert leaked == []
        assert _scalar(
            connection,
            "SELECT count(*) FROM entity_lexeme el JOIN catalog_entity e "
            "ON e.pk=el.entity_pk WHERE e.kind='song' AND e.name='晴天'",
        ) >= 2

    assert _ids(backend, "无专辑关系", library_ids=(1,)) == {"S-3"}
    assert _ids(backend, "未知库之歌", library_ids=(1,)) == set()
    assert _ids(backend, "未知库之歌", library_ids=(99,)) == {"S-99"}
    assert _ids(backend, "晴天", library_ids=(1,)) == {"S-1"}
    assert _ids(backend, "晴天") == {"S-1", "S-2"}


# ---------------------------------------------------------------------------
# 3. Source probes, capability degradation, immutability and identity refusal
# ---------------------------------------------------------------------------


async def test_source_supports_probes_and_missing_projection_fields(tmp_path):
    from app import catalog_build
    from app.navidrome_db_source import NavidromeDbSyncSource

    modern_path = _navidrome_db(tmp_path / "modern", modern=True)
    legacy_path = _navidrome_db(tmp_path / "legacy", modern=False)

    modern_source = NavidromeDbSyncSource(modern_path)
    modern_identity, modern_caps = await modern_source.probe_identity()
    legacy_source = NavidromeDbSyncSource(legacy_path)
    legacy_identity, legacy_caps = await legacy_source.probe_identity()
    assert modern_identity.source_key != legacy_identity.source_key
    assert modern_caps.library_artist is True
    assert legacy_caps.library_artist is False
    assert modern_caps.album_enumeration is True
    assert modern_caps.artist_enumeration is True
    assert legacy_caps.album_enumeration is True
    assert legacy_caps.artist_enumeration is True

    modern_snapshot = _source_snapshot(modern_path)
    modern_settings = _settings(tmp_path / "modern-index" / "index.db",
                                navidrome_db_path=str(modern_path))
    modern_manifest = await catalog_build.build_catalog(modern_settings)
    assert modern_manifest.verified is True
    assert _source_snapshot(modern_path) == modern_snapshot

    modern_backend = _backend_for(modern_settings)
    with _readonly(_generation_database(modern_backend, modern_manifest)) as connection:
        pairs = {(kind, upstream_id) for kind, upstream_id in connection.execute(
            "SELECT kind, upstream_id FROM catalog_entity"
        )}
        assert ("album", "ALB-EMPTY") in pairs
        assert ("artist", "ART-EMPTY") in pairs
        assert ("song", "S-0099") in pairs
        assert _scalar(
            connection,
            "SELECT count(*) FROM entity_library el JOIN catalog_entity e "
            "ON e.pk=el.entity_pk WHERE e.kind='artist' AND e.upstream_id='ART-EMPTY' "
            "AND el.library_id=2",
        ) == 1
        assert _scalar(
            connection,
            "SELECT disc_number FROM catalog_entity WHERE kind='song' "
            "AND upstream_id='S-0001'",
        ) == 1
        assert _scalar(
            connection,
            "SELECT album_id FROM catalog_entity WHERE kind='song' "
            "AND upstream_id='S-0001'",
        ) == "ALB-0001"

    legacy_snapshot = _source_snapshot(legacy_path)
    legacy_settings = _settings(tmp_path / "legacy-index" / "index.db",
                                navidrome_db_path=str(legacy_path))
    legacy_manifest = await catalog_build.build_catalog(legacy_settings)
    assert legacy_manifest.verified is True
    assert _source_snapshot(legacy_path) == legacy_snapshot
    legacy_backend = _backend_for(legacy_settings)
    with _readonly(_generation_database(legacy_backend, legacy_manifest)) as connection:
        assert _scalar(
            connection,
            "SELECT album_id FROM catalog_entity WHERE kind='song' "
            "AND upstream_id='S-0001'",
        ) is None
        assert _scalar(
            connection,
            "SELECT disc_number FROM catalog_entity WHERE kind='song' "
            "AND upstream_id='S-0001'",
        ) is None
        legacy_libraries = {
            library for (library,) in connection.execute(
                "SELECT el.library_id FROM entity_library el JOIN catalog_entity e "
                "ON e.pk=el.entity_pk WHERE e.kind='artist' AND e.upstream_id='ART-0001'"
            )
        }
        assert 2 not in legacy_libraries

    foreign = _foreign_database(tmp_path / "foreign")
    foreign_settings = _settings(tmp_path / "foreign-index" / "index.db",
                                 navidrome_db_path=str(foreign))
    with pytest.raises(catalog_build.CatalogBuildError):
        await catalog_build.build_catalog(foreign_settings)
    assert _backend_for(foreign_settings).active_manifest() is None

    builder_source = _navidrome_db(tmp_path / "builder-source", modern=True)
    builder = catalog_build.create_builder(
        _settings(tmp_path / "resume-index" / "index.db",
                  navidrome_db_path=str(builder_source)),
    )
    await builder.probe_identity()
    proof = builder.source_proof()
    assert proof and isinstance(proof, dict)
    builder_source.write_bytes(legacy_path.read_bytes())
    with pytest.raises(catalog_build.CatalogBuildError):
        await builder.build(checkpoint={"proof": proof})
    assert _backend_for(builder.settings).active_manifest() is None


# ---------------------------------------------------------------------------
# 4. Batch atomicity, retry/fallback, idempotency and bounded checkpoints
# ---------------------------------------------------------------------------


async def test_batch_retry_rolls_back_terms_edges_and_checkpoint(tmp_path, monkeypatch):
    from app import catalog_build
    from app.catalog_models import ArtistEdge, ArtistProjection, SourceIdentity
    from app.search_backend import CatalogBuildSession
    from app.sqlite_backend import SQLiteSearchBackend
    from app.sync_sources import NavidromeApiSyncSource

    assert hasattr(CatalogBuildSession, "apply_batch")

    backend = SQLiteSearchBackend(tmp_path / "atomic")
    source = SourceIdentity("atomic-source", "http://navidrome")
    session = backend.begin_generation(source)
    good = _batch(
        songs=[_song("S-1", "晴天", artist="周杰伦", library_id=1)],
        artists=[ArtistProjection(artist_id="ART-01", name="周杰伦", library_id=1)],
        edges=[ArtistEdge("ART-01", "S-1", "song", "main", 1)],
        checkpoint={"kind": "song", "start": 1, "updated_at": STAMP},
    )
    session.apply_batch(good)
    stage = Path(session.database_path)
    before = _catalog_state(stage)

    session.apply_batch(good)
    assert _catalog_state(stage) == before

    bad = _batch(
        songs=[_song("S-2", "夜曲", artist="周杰伦", library_id=1), _song("S-3", "", library_id=1)],
        edges=[ArtistEdge("ART-01", "S-2", "song", "main", 1)],
        checkpoint={"kind": "song", "start": 3, "updated_at": STAMP},
    )
    with pytest.raises(ValueError):
        session.apply_batch(bad)
    assert _catalog_state(stage) == before

    crashing = _batch(
        songs=[_song("S-4", "回滚注入新词", artist="周杰伦", library_id=1)],
        edges=[ArtistEdge("ART-01", "S-1", "song", "writer", 1)],
        checkpoint={"kind": "song", "start": 4, "updated_at": STAMP},
    )
    stage_uri = Path(session.database_path).resolve().as_uri() + "?mode=rw"
    real_connect = sqlite3.connect
    hits = []

    class PostingFailureConnection(sqlite3.Connection):
        """Inject a write failure only after a fresh posting row really landed."""

        def executemany(self, sql, parameters):
            if sql != "INSERT OR IGNORE INTO short_posting VALUES(?,?)":
                return super().executemany(sql, parameters)
            changes = self.total_changes
            cursor = super().executemany(sql, parameters)
            if self.total_changes > changes:
                assert self.in_transaction
                hits.append(self.total_changes - changes)
                raise sqlite3.OperationalError("injected posting failure")
            return cursor

    def connect(database, *args, **kwargs):
        if database == stage_uri and kwargs.get("uri") is True:
            kwargs["factory"] = PostingFailureConnection
        return real_connect(database, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", connect)
        with pytest.raises(sqlite3.OperationalError, match="injected posting failure"):
            session.apply_batch(crashing)
    assert len(hits) == 1
    assert _catalog_state(stage) == before

    session.apply_batch(crashing)
    retried = _catalog_state(stage)
    session.apply_batch(crashing)
    assert _catalog_state(stage) == retried
    with _readonly(stage) as connection:
        duplicates = connection.execute(
            "SELECT token, lexeme_id FROM short_posting "
            "GROUP BY token, lexeme_id HAVING count(*) > 1"
        ).fetchall()
    assert duplicates == []

    checkpoint_batch = _batch(
        songs=[_song("S-CHK", "检查点回滚", artist="周杰伦", library_id=1)],
        edges=[ArtistEdge("ART-01", "S-1", "song", "album-artist", 1)],
        checkpoint={"kind": "song", "start": 5, "updated_at": STAMP},
    )
    checkpoint_hits = []

    class CheckpointFailureConnection(sqlite3.Connection):
        """Fail the batch's checkpoint insert after entities, edges and forms landed."""

        def execute(self, sql, parameters=()):
            normalized = " ".join(sql.split()).upper()
            if normalized.startswith("INSERT INTO INGEST_CHECKPOINT"):
                assert self.in_transaction
                checkpoint_hits.append(normalized)
                raise sqlite3.OperationalError("injected checkpoint failure")
            return super().execute(sql, parameters)

    def connect_checkpoint(database, *args, **kwargs):
        if database == stage_uri and kwargs.get("uri") is True:
            kwargs["factory"] = CheckpointFailureConnection
        return real_connect(database, *args, **kwargs)

    before_checkpoint = _catalog_state(stage)
    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", connect_checkpoint)
        with pytest.raises(sqlite3.OperationalError, match="injected checkpoint failure"):
            session.apply_batch(checkpoint_batch)
    assert len(checkpoint_hits) == 1
    assert _catalog_state(stage) == before_checkpoint

    session.apply_batch(checkpoint_batch)
    assert _catalog_state(stage) != before_checkpoint
    with _readonly(stage) as connection:
        assert _scalar(
            connection,
            "SELECT count(*) FROM artist_edge ae "
            "JOIN catalog_entity a ON a.pk=ae.artist_pk "
            "JOIN catalog_entity e ON e.pk=ae.entity_pk "
            "WHERE a.upstream_id='ART-01' AND e.upstream_id='S-1' "
            "AND ae.role='album-artist'",
        ) == 1
        assert _scalar(
            connection,
            "SELECT count(*) FROM catalog_entity WHERE upstream_id='S-CHK'",
        ) == 1
    backend.publish_generation(session)

    sizes = []
    for size in (60, 600):
        checkpoint_backend = SQLiteSearchBackend(tmp_path / f"checkpoint-{size}")
        checkpoint_session = checkpoint_backend.begin_generation(source)
        for start in range(0, size, 100):
            chunk = [
                _song(f"bulk-{index:04d}", f"批量歌曲 {index}", library_id=1)
                for index in range(start, min(start + 100, size))
            ]
            checkpoint_session.apply_batch(_batch(
                songs=chunk,
                checkpoint={"kind": "song", "start": start + len(chunk),
                            "updated_at": STAMP},
            ))
        text = _checkpoint_text(Path(checkpoint_session.database_path))
        assert text
        assert len(text) < 2048
        assert "seen" not in text.lower()
        largest_list, largest_string = _bounded_limits(json.loads(text))
        assert largest_list <= 32
        assert largest_string < 256
        sizes.append(len(text))
    assert sizes[1] - sizes[0] <= 256

    calls = []
    fallback_client = _api_client(
        _api_pages(), calls, page_size=2,
        fail_song_page=lambda request, start: (
            request.url.params.get("_sort") == "created_at" and start > 0
        ),
    )
    async with fallback_client:
        api_source = NavidromeApiSyncSource(
            "http://navidrome.test", "listener", SECRET_PASSWORD,
            client=fallback_client, page_size=2,
        )
        batches = [batch async for batch in api_source.iter_full_batches()]
    song_ids = [song.song_id for batch in batches for song in batch.songs]
    assert len(song_ids) == len(set(song_ids))
    assert {"SoNG-0007", "song-0008"} <= set(song_ids)
    song_requests = [request for request in calls if request.url.path.endswith("/api/song")]
    assert any(
        request.url.params.get("_sort") == "id"
        and request.url.params.get("_start") == "0"
        for request in song_requests
    ), [str(request.url) for request in song_requests]
    assert any(request.url.params.get("_sort") == "id" for request in song_requests[1:])
    assert batches[-1].complete is True

    scan_settings = _settings(tmp_path / "scan" / "index.db")
    old_songs = [
        _song("OLD-1", "旧歌一", library_id=1),
        _song("OLD-2", "旧歌二", library_id=1),
        _song("OLD-3", "旧歌三", library_id=1),
    ]

    def batch_for(entities, *, complete=True):
        return _batch(songs=entities, checkpoint={"kind": "song", "start": len(entities)},
                      complete=complete)

    first = await catalog_build.build_catalog(
        scan_settings,
        source=_ScriptedSource([batch_for(old_songs)], [_proof(), _proof()]),
    )
    scan_backend = _backend_for(scan_settings)
    assert scan_backend.active_manifest() == first
    assert _ids(scan_backend, "旧歌一") == {"OLD-1"}

    sparse = _ScriptedSource([batch_for(old_songs[:1])], [_proof(songs=3), _proof(songs=3)])
    with pytest.raises(catalog_build.CatalogBuildError):
        await catalog_build.build_catalog(scan_settings, source=sparse)
    assert scan_backend.active_manifest() == first
    assert _ids(scan_backend, "旧歌一") == {"OLD-1"}
    assert _ids(scan_backend, "旧歌三") == {"OLD-3"}

    changed = _ScriptedSource(
        [batch_for(old_songs)], [_proof(scan="scan-1"), _proof(scan="scan-2")],
    )
    with pytest.raises(catalog_build.CatalogBuildError):
        await catalog_build.build_catalog(scan_settings, source=changed)
    assert scan_backend.active_manifest() == first
    assert _ids(scan_backend, "旧歌一") == {"OLD-1"}

    truncated = _ScriptedSource([batch_for(old_songs, complete=False)], [_proof(), _proof()])
    with pytest.raises(catalog_build.CatalogBuildError):
        await catalog_build.build_catalog(scan_settings, source=truncated)
    assert scan_backend.active_manifest() == first
    assert _ids(scan_backend, "旧歌三") == {"OLD-3"}


# ---------------------------------------------------------------------------
# 5. Atomic publish, restart recovery, reader leases, GC and tombstones
# ---------------------------------------------------------------------------


async def test_publish_restart_rollback_and_reader_lease(tmp_path, monkeypatch):
    import app.sqlite_backend as module
    from app.catalog_models import SourceIdentity

    directory = tmp_path / "generations"
    backend = module.SQLiteSearchBackend(directory)
    source = SourceIdentity("lease-source", "http://navidrome")
    kept = _song("KEEP-1", "留下的歌", library_id=1)

    def publish(songs):
        session = backend.begin_generation(source)
        session.apply_batch(_batch(songs=songs, checkpoint={"kind": "song", "start": len(songs)},
                                   complete=True))
        return backend.publish_generation(session)

    first = publish([kept])
    second = publish([kept, _song("SECOND", "第二代", library_id=1)])

    building = backend.begin_generation(source)
    building.apply_batch(_batch(
        songs=[kept, _song("THIRD", "第三代", library_id=1)],
        checkpoint={"kind": "song", "start": 2}, complete=True,
    ))
    real_write = module._write_json
    fired = {"value": False}

    def flaky_write(path, value):
        if Path(path).name == "active.json" and not fired["value"]:
            fired["value"] = True
            raise OSError("injected pointer failure")
        return real_write(path, value)

    monkeypatch.setattr(module, "_write_json", flaky_write)
    try:
        with pytest.raises(OSError):
            backend.publish_generation(building)
    finally:
        monkeypatch.setattr(module, "_write_json", real_write)
    assert backend.active_manifest() == second
    assert _ids(backend, "第三代") == set()

    third = backend.publish_generation(building)
    assert backend.active_manifest() == third
    assert _ids(backend, "第三代") == {"THIRD"}

    reopened = module.SQLiteSearchBackend(directory)
    assert reopened.active_manifest() == third
    assert _ids(reopened, "第三代") == {"THIRD"}

    with backend.read_lease() as lease:
        assert lease.generation_id == third.generation_id
        assert lease.manifest == third
        assert {hit.entity_id for hit in lease.search_candidates(
            _search_request("留下的歌")
        ).hits} == {"KEEP-1"}
        fourth = publish([kept, _song("FOURTH", "第四代", library_id=1)])
        fifth = publish([kept, _song("FIFTH", "第五代", library_id=1)])
        assert fourth.generation_id not in {first.generation_id, second.generation_id,
                                            third.generation_id}
        assert fifth.generation_id not in {fourth.generation_id, third.generation_id}
        assert (directory / third.generation_id).exists()
        assert {hit.entity_id for hit in lease.search_candidates(
            _search_request("第三代")
        ).hits} == {"THIRD"}

    backend.collect_garbage()
    assert not (directory / third.generation_id).exists()
    assert (directory / fifth.generation_id).exists()
    assert (directory / fourth.generation_id).exists()

    other = module.SQLiteSearchBackend(directory, SourceIdentity("other-source", "http://o"))
    other_source = SourceIdentity("other-source", "http://o")
    other_session = other.begin_generation(other_source)
    other_session.apply_batch(_batch(
        songs=[_song("OTHER-1", "外源", library_id=1)],
        checkpoint={"kind": "song", "start": 1}, complete=True,
    ))
    other_manifest = other.publish_generation(other_session)
    backend.collect_garbage()
    assert other.active_manifest() == other_manifest
    assert list(other.directory.rglob(other_manifest.generation_id))

    legacy_root = directory
    legacy = _legacy_generation(legacy_root, "legacy-v4-generation")
    backend.collect_garbage()
    assert (legacy / "catalog.db").exists()
    assert (legacy / "manifest.json").exists()

    backend.mark_deleted("song", "KEEP-1")
    assert _ids(backend, "留下的歌") == set()
    rolled_back = backend.rollback_generation()
    assert rolled_back.generation_id == fourth.generation_id
    assert _ids(backend, "留下的歌") == set()

    revived = publish([kept, _song("FIFTH", "第五代", library_id=1)])
    assert _ids(backend, "留下的歌") == {"KEEP-1"}
    assert revived.generation_id not in {third.generation_id, fourth.generation_id}

    stale = backend.begin_generation(source)
    stale.apply_batch(_batch(
        songs=[_song("KEEP-1", "留下的歌", library_id=1, missing=True)],
        checkpoint={"kind": "song", "start": 1}, complete=True,
    ))
    backend.publish_generation(stale)
    assert _ids(backend, "留下的歌") == set()

    foreign_file = tmp_path / "foreign" / "index.db"
    foreign_file.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(foreign_file)) as connection:
        connection.execute("PRAGMA user_version=3")
        connection.execute("CREATE TABLE songs (id TEXT)")
        connection.commit()
    legacy_bytes = foreign_file.read_bytes()
    backend.collect_garbage()
    assert foreign_file.read_bytes() == legacy_bytes


# ---------------------------------------------------------------------------
# 6. Narrow projection only, bounded forms and index-backed seeks
# ---------------------------------------------------------------------------


async def test_catalog_projection_contains_only_narrow_fields(tmp_path):
    from app import catalog_build
    from app.catalog_models import ArtistEdge, ArtistProjection, SourceIdentity
    from app.catalog_schema import MAX_DELETE_KEYS, MAX_FORM_LENGTH, MAX_FORMS_PER_NAME
    from app.sqlite_backend import SQLiteSearchBackend

    assert (MAX_FORMS_PER_NAME, MAX_FORM_LENGTH, MAX_DELETE_KEYS) == (12, 64, 32)

    api_index = tmp_path / "api" / "index.db"
    api_index.parent.mkdir(parents=True, exist_ok=True)
    api_settings = _settings(api_index, sync_page_size=2)
    calls = []
    pages = _api_pages()
    async with _api_client(
        pages, calls, page_size=2,
        total_count={kind: len(rows) for kind, rows in pages.items()},
    ) as client:
        manifest = await catalog_build.create_builder(api_settings, client=client).build()
    api_backend = _backend_for(api_settings)
    generation = _generation_directory(api_backend, manifest)

    for marker in (SECRET_PASSWORD, LYRIC_MARKER, AUDIO_MARKER, TOKEN_MARKER,
                   COOKIE_MARKER):
        blob = b"".join(
            path.read_bytes() for path in generation.rglob("*") if path.is_file()
        )
        assert marker.encode() not in blob, marker

    forbidden_exact = {
        "password", "passwd", "token", "cookie", "lyrics", "payload",
        "participants", "tags", "path", "username", "user",
        "secret", "credential", "credentials",
    }
    # ``lexeme.key`` and ``typo_key.delete_key`` are retrieval keys required by the
    # v5 contract, so "key" is not a sensitive-name fragment here; credentials and
    # secrets are still rejected everywhere.
    forbidden_parts = (
        "password", "passwd", "token", "cookie", "lyrics", "payload",
        "secret", "credential",
    )
    allowed_pairs = {("short_posting", "token")}
    with _readonly(generation / "catalog.db") as connection:
        assert _V5_TABLES <= _table_names(connection)
        pairs = {
            (table.casefold(), column.casefold())
            for table in _table_names(connection)
            for column in _columns(connection, table)
        }
    for table, name in sorted(pairs):
        if (table, name) in allowed_pairs:
            continue
        assert name not in forbidden_exact, (table, name)
        assert not any(part in name for part in forbidden_parts), (table, name)

    backend = SQLiteSearchBackend(tmp_path / "narrow")
    source = SourceIdentity("narrow-source", "http://navidrome")
    session = backend.begin_generation(source)
    long_title = "超长标题" * 25
    session.apply_batch(_batch(
        songs=[_song("N-1", long_title, artist="周杰伦", album="叶惠美",
                     album_id="ALB-1", library_id=1)] + [
            _song(f"N-{index:02d}", f"普通歌曲 {index}", library_id=1)
            for index in range(2, 20)
        ],
        artists=[ArtistProjection(artist_id="ART-1", name="周杰伦", library_id=1)],
        edges=[ArtistEdge("ART-1", "N-1", "song", "main", 1)],
        checkpoint={"kind": "song", "start": 20}, complete=True,
    ))
    narrow = backend.publish_generation(session)

    with _readonly(_generation_database(backend, narrow)) as connection:
        assert _scalar(connection, "SELECT max(length(form)) FROM lexeme_form") <= (
            MAX_FORM_LENGTH
        )
        assert _scalar(
            connection,
            "SELECT coalesce(max(forms), 0) FROM (SELECT count(*) AS forms "
            "FROM lexeme_form GROUP BY lexeme_id)",
        ) <= MAX_FORMS_PER_NAME
        assert _scalar(
            connection,
            "SELECT coalesce(max(keys), 0) FROM (SELECT count(*) AS keys "
            "FROM typo_key GROUP BY base_form)",
        ) <= MAX_DELETE_KEYS

        _assert_index_seek(_plan(
            connection,
            "SELECT lexeme_id FROM lexeme_form WHERE form_type=? AND form>=? "
            "AND form<? ORDER BY form LIMIT 10",
            ("original", "晴", "晴\U0010ffff"),
        ), "lexeme_form")
        _assert_index_seek(_plan(
            connection,
            "SELECT lexeme_id FROM short_posting WHERE token=? ORDER BY lexeme_id LIMIT 10",
            ("晴天",),
        ), "short_posting")
        _assert_index_seek(_plan(
            connection,
            "SELECT entity_pk FROM artist_edge WHERE entity_pk=? AND role=? "
            "AND library_id=? ORDER BY artist_pk LIMIT 10",
            (1, "main", 1),
        ), "artist_edge")
        _assert_index_seek(_plan(
            connection,
            "SELECT song_pk FROM song_album WHERE album_pk=? AND library_id=? "
            "ORDER BY song_pk LIMIT 10",
            (1, 1),
        ), "song_album")
        with _readonly(_deletion_database(backend)) as deletions:
            _assert_index_seek(_plan(
                deletions,
                "SELECT epoch FROM catalog_deletion WHERE kind=? AND entity_id=?",
                ("song", "N-1"),
            ), "catalog_deletion")


# ---------------------------------------------------------------------------
# 7. R1 locks: retirement safety and deletion-state data safety (oracle 6/7)
# ---------------------------------------------------------------------------


def test_gc_preserves_foreign_sqlite_inside_retired_generation(tmp_path):
    """Oracle #6: GC keeps unknown extra files inside a registered retired generation."""
    from app.catalog_models import SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    source = SourceIdentity("gc-source", "http://navidrome")

    def publish(song_id, title):
        session = backend.begin_generation(source)
        session.apply_batch(_batch(
            songs=[_song(song_id, title, library_id=1)],
            checkpoint={"kind": "song", "start": 1}, complete=True,
        ))
        return backend.publish_generation(session)

    first = publish("GC-1", "第一代")
    first_directory = _generation_directory(backend, first)
    foreign = _foreign_database(first_directory)
    foreign_bytes = foreign.read_bytes()

    second = publish("GC-2", "第二代")
    assert backend.active_manifest() == second
    third = publish("GC-3", "第三代")
    assert backend.active_manifest() == third

    backend.collect_garbage()

    assert foreign.exists(), (
        "retirement GC removed an unknown foreign SQLite file from a retired generation"
    )
    assert foreign.read_bytes() == foreign_bytes, (
        "retirement GC changed the contents of an unknown foreign SQLite file"
    )
    assert _ids(backend, "第三代") == {"GC-3"}, (
        "preserving unknown files must not block the newly published generation"
    )


def test_missing_sidecar_deletion_state_blocks_reads_loudly(tmp_path):
    """Oracle #7: a live generation with a missing deletions.db must fail loudly."""
    from app.catalog_models import SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    source = SourceIdentity("missing-deletions", "http://navidrome")
    session = backend.begin_generation(source)
    session.apply_batch(_batch(
        songs=[_song("D-1", "删除态缺失", library_id=1)],
        checkpoint={"kind": "song", "start": 1}, complete=True,
    ))
    manifest = backend.publish_generation(session)
    assert backend.active_manifest() == manifest

    deletion_path = _deletion_database(backend)
    deletion_path.unlink()
    assert not deletion_path.exists()

    write_errors = []
    try:
        backend.mark_deleted("song", "D-1")
    except Exception as exc:  # noqa: BLE001 - the lock is "fails loudly, never silently"
        write_errors.append(exc)
    else:
        raise AssertionError(
            "mark_deleted silently recreated a missing deletions.db and accepted a write "
            "instead of refusing the missing deletion state"
        )
    assert not deletion_path.exists(), (
        "mark_deleted silently recreated an empty deletions.db after it went missing"
    )
    write_message = str(write_errors[0]).lower()
    assert (
        "deletion" in write_message
        or deletion_path.name in write_message
        or "sidecar" in write_message
        or "missing" in write_message
    ), (
        "a write against a missing sidecar deletion database must be refused as missing "
        f"deletion state, not as a bare low-level error: {write_errors[0]!r}"
    )

    try:
        with backend.read_lease() as lease:
            result = lease.search_candidates(_search_request("删除态缺失"))
    except Exception as exc:  # noqa: BLE001 - the lock is "fails loudly, never silently"
        message = str(exc).lower()
        assert (
            "deletion" in message
            or deletion_path.name in message
            or "sidecar" in message
        ), (
            "a missing sidecar deletion database must be reported as missing deletion "
            f"state, not as a bare low-level error: {exc!r}"
        )
    else:
        raise AssertionError(
            "the read path silently accepted a missing deletions.db as an empty deletion "
            f"set and returned {[hit.entity_id for hit in result.hits]}"
        )
    assert not deletion_path.exists(), (
        "the read path silently recreated an empty deletions.db after it went missing"
    )


def test_read_lease_keeps_deletion_snapshot_across_writer_commits(tmp_path):
    """Oracle #7: one read lease keeps one deletion snapshot despite later commits."""
    from app.catalog_models import SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    source = SourceIdentity("snapshot-source", "http://navidrome")
    session = backend.begin_generation(source)
    session.apply_batch(_batch(
        songs=[
            _song("SNAP-A", "快照甲", library_id=1),
            _song("SNAP-B", "快照乙", library_id=1),
        ],
        checkpoint={"kind": "song", "start": 2}, complete=True,
    ))
    backend.publish_generation(session)

    with backend.read_lease() as lease:
        assert {hit.entity_id for hit in lease.search_candidates(
            _search_request("快照甲")).hits} == {"SNAP-A"}
        assert {hit.entity_id for hit in lease.search_candidates(
            _search_request("快照乙")).hits} == {"SNAP-B"}

        backend.mark_deleted("song", "SNAP-A")
        backend.mark_deleted("song", "SNAP-B")

        assert {hit.entity_id for hit in lease.search_candidates(
            _search_request("快照甲")).hits} == {"SNAP-A"}, (
            "an open read lease observed a deletion committed after it opened"
        )
        assert {hit.entity_id for hit in lease.search_candidates(
            _search_request("快照乙")).hits} == {"SNAP-B"}, (
            "an open read lease observed a deletion committed after it opened"
        )

    assert _ids(backend, "快照甲") == set(), (
        "a new read lease after the commit must observe the deletion"
    )
    assert _ids(backend, "快照乙") == set(), (
        "a new read lease after the commit must observe the deletion"
    )


async def test_deleted_entity_never_resurrects_from_stale_upstream_snapshot(tmp_path):
    """Oracle #7: a stale upstream snapshot must not revive an explicitly deleted entity."""
    from app import catalog_build

    source_path = _navidrome_db(tmp_path / "source")
    settings = _settings(
        tmp_path / "index" / "index.db", navidrome_db_path=str(source_path),
    )
    first = await catalog_build.build_catalog(settings)
    backend = _backend_for(settings)
    assert backend.active_manifest() == first
    assert _ids(backend, "晴天") == {"S-0001"}

    backend.mark_deleted("song", "S-0001")
    assert _ids(backend, "晴天") == set(), (
        "mark_deleted must hide the entity from the active generation"
    )
    with _readonly(_deletion_database(backend)) as deletions:
        assert _scalar(
            deletions,
            "SELECT count(*) FROM catalog_deletion WHERE kind='song' AND entity_id='S-0001'",
        ) == 1

    second = await catalog_build.build_catalog(settings)
    assert backend.active_manifest() == second
    assert _ids(backend, "晴天") == set(), (
        "a stale upstream snapshot must not resurrect an entity deleted via mark_deleted"
    )
    with _readonly(_deletion_database(backend)) as deletions:
        assert _scalar(
            deletions,
            "SELECT count(*) FROM catalog_deletion WHERE kind='song' AND entity_id='S-0001'",
        ) == 1, "the deletion evidence must survive an unrelated republication"


async def test_same_path_new_instance_does_not_reuse_source_scope(tmp_path):
    """Oracle #2: replacing the file at one path must produce a distinct source identity."""
    from app import catalog_build

    source_path = _navidrome_db(tmp_path / "source")
    settings = _settings(
        tmp_path / "index" / "index.db", navidrome_db_path=str(source_path),
    )
    builder = catalog_build.create_builder(settings)
    await builder.probe_identity()
    old_proof = builder.source_proof()
    assert old_proof["source_key"]
    first = await builder.build()

    backend = _backend_for(settings)
    assert backend.active_manifest() == first
    with _readonly(_generation_database(backend, first)) as connection:
        old_persisted = _scalar(connection, "SELECT source_key FROM ingest_checkpoint")
    assert old_persisted == old_proof["source_key"]
    assert _ids(backend, "晴天") == {"S-0001"}

    backend.mark_deleted("song", "S-0001")
    assert _ids(backend, "晴天") == set()

    # Same path, same settings: the file now holds a different Navidrome instance
    # whose catalog even reuses the upstream ID ``S-0001`` for another song.
    with closing(sqlite3.connect(source_path)) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("DELETE FROM library_artist")
        connection.execute("DELETE FROM media_file")
        connection.execute("DELETE FROM album")
        connection.execute("DELETE FROM artist")
        connection.execute("DELETE FROM library")
        connection.executemany(
            "INSERT INTO library VALUES (?, ?)", [(3, "Other"), (4, "Empty")],
        )
        connection.execute(
            "INSERT INTO artist (id, name, library_id, missing) VALUES (?, ?, ?, 0)",
            ("ART-NEW", "新艺人", 3),
        )
        connection.execute(
            "INSERT INTO album (id, name, artist, library_id, missing) VALUES (?, ?, ?, ?, 0)",
            ("ALB-NEW", "新专辑", "新艺人", 3),
        )
        connection.execute(
            "INSERT INTO media_file (id, title, artist, album, album_artist, album_id, "
            "artist_id, library_id, missing, disc_number, track_number, year, duration, "
            "genre, recording_mbid, isrc, updated_at, path, lyrics) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 1, 1, 2020, 200000, 'Genre', "
            "'rec-new', 'isrc-new', ?, '/music/new.mp3', '')",
            ("S-0001", "新歌", "新艺人", "新专辑", "新艺人", "ALB-NEW", "ART-NEW", 3, STAMP),
        )
        connection.execute("INSERT INTO library_artist VALUES (?, ?)", (3, "ART-NEW"))
        connection.commit()

    new_builder = catalog_build.create_builder(settings)
    await new_builder.probe_identity()
    new_proof = new_builder.source_proof()
    second = await new_builder.build()
    assert backend.active_manifest() == second
    with _readonly(_generation_database(backend, second)) as connection:
        new_persisted = _scalar(connection, "SELECT source_key FROM ingest_checkpoint")

    assert new_proof["source_key"] != old_proof["source_key"], (
        "the same path must not prove the same source after the file became another "
        "instance; the source identity cannot be derived from the path alone"
    )
    assert new_persisted != old_persisted, (
        "the persisted source identity must change when the instance at the same path changes"
    )
    assert _ids(backend, "新歌") == {"S-0001"}, (
        "deletion evidence recorded for the previous instance must not hide the same "
        "upstream ID in a different instance"
    )


async def test_unknown_and_empty_libraries_stay_inside_authorized_scope(tmp_path):
    """Oracle #2: unknown libraries are never authorized and empty ones stay recorded."""
    from app import catalog_build

    unknown_calls = []
    unknown_pages = {
        "song": [
            {
                "id": "LIB-OK", "title": "授权库之歌", "artist": "歌手", "libraryId": 1,
                "createdAt": STAMP, "updatedAt": STAMP,
            },
            {
                "id": "LIB-UNKNOWN", "title": "未知库之歌", "artist": "歌手",
                "libraryId": 99, "createdAt": STAMP, "updatedAt": STAMP,
            },
        ],
        "album": [],
        "artist": [],
    }
    unknown_settings = _settings(tmp_path / "unknown-library" / "index.db")
    unknown_client = _api_client(
        unknown_pages, unknown_calls, page_size=2,
        total_count={kind: len(rows) for kind, rows in unknown_pages.items()},
    )
    async with unknown_client:
        unknown_manifest = await catalog_build.build_catalog(
            unknown_settings, client=unknown_client,
        )
    unknown_backend = _backend_for(unknown_settings)
    assert unknown_backend.active_manifest() == unknown_manifest
    with _readonly(
        _generation_database(unknown_backend, unknown_manifest)
    ) as connection:
        assert _scalar(
            connection, "SELECT count(*) FROM entity_library WHERE library_id=99",
        ) == 0, (
            "a row from an unauthorized library must never gain a library membership"
        )
        proof_libraries = set(json.loads(
            _scalar(connection, "SELECT library_ids FROM ingest_checkpoint"),
        ))
        assert 99 not in proof_libraries, (
            "the source proof must record only authorized libraries, "
            f"got {sorted(proof_libraries)}"
        )

    empty_pages = {
        "song": [
            {
                "id": "ONLY-LIB-1", "title": "唯一歌曲", "artist": "歌手",
                "libraryId": 1, "createdAt": STAMP, "updatedAt": STAMP,
            },
        ],
        "album": [],
        "artist": [],
    }
    empty_settings = _settings(tmp_path / "empty-library" / "index.db")
    empty_client = _api_client(
        empty_pages, [], page_size=2,
        total_count={kind: len(rows) for kind, rows in empty_pages.items()},
    )
    async with empty_client:
        empty_manifest = await catalog_build.build_catalog(
            empty_settings, client=empty_client,
        )
    empty_backend = _backend_for(empty_settings)
    assert empty_backend.active_manifest() == empty_manifest
    with _readonly(_generation_database(empty_backend, empty_manifest)) as connection:
        proof_libraries = set(json.loads(
            _scalar(connection, "SELECT library_ids FROM ingest_checkpoint"),
        ))
        assert proof_libraries == {1, 2}, (
            "an authorized library with no rows must still be recorded in the source "
            f"proof, got {sorted(proof_libraries)}"
        )
        assert _scalar(
            connection, "SELECT count(*) FROM entity_library WHERE library_id=2",
        ) == 0, "an empty library must not gain fabricated membership rows"


# ---------------------------------------------------------------------------
# 8. R1 locks: v4 upgrade, API coverage proof and bounded checkpoints (1/4/5)
# ---------------------------------------------------------------------------

_V4_SCHEMA = """
CREATE TABLE generation_identity (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    index_identity TEXT NOT NULL,
    source_identity TEXT NOT NULL,
    generation_id TEXT NOT NULL
) STRICT;
CREATE TABLE catalog (
    rowid INTEGER PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('song','album','artist')),
    entity_id TEXT NOT NULL CHECK (length(entity_id) > 0),
    name TEXT NOT NULL CHECK (length(name) > 0),
    artist TEXT NOT NULL,
    album TEXT NOT NULL,
    library_id INTEGER,
    missing INTEGER NOT NULL CHECK (missing IN (0,1)),
    recovery_sequence INTEGER NOT NULL,
    terms TEXT NOT NULL,
    short_terms TEXT NOT NULL,
    UNIQUE (kind, entity_id)
) STRICT;
CREATE INDEX catalog_name ON catalog (name COLLATE NOCASE);
CREATE TABLE artist_edges (
    artist_id TEXT NOT NULL CHECK (length(artist_id) > 0),
    entity_kind TEXT NOT NULL CHECK (entity_kind IN ('song','album','artist')),
    entity_id TEXT NOT NULL CHECK (length(entity_id) > 0),
    role TEXT NOT NULL,
    library_id INTEGER,
    PRIMARY KEY (artist_id, entity_kind, entity_id, role)
) STRICT;
CREATE VIRTUAL TABLE catalog_fts USING fts5(terms, tokenize='trigram');
CREATE VIRTUAL TABLE catalog_short_fts USING fts5(short_terms, tokenize='unicode61');
"""


def _v4_generation(root, generation_id, *, source, index_identity, songs):
    """Write one real v4 generation (schema 4, manifest.json) under ``root``."""
    from app.catalog_models import GenerationManifest
    from app.index_db import INDEX_DB_APPLICATION_ID

    directory = Path(root) / generation_id
    directory.mkdir(parents=True)
    source_token = hashlib.sha256(
        json.dumps(source.to_dict(), sort_keys=True).encode()
    ).hexdigest()
    with closing(sqlite3.connect(directory / "catalog.db")) as connection:
        connection.execute(f"PRAGMA application_id={INDEX_DB_APPLICATION_ID}")
        connection.execute("PRAGMA user_version=4")
        connection.executescript(_V4_SCHEMA)
        connection.execute(
            "INSERT INTO generation_identity VALUES (1, ?, ?, ?)",
            (index_identity, source_token, generation_id),
        )
        for rowid, (entity_id, name) in enumerate(songs, start=1):
            connection.execute(
                "INSERT INTO catalog(rowid, kind, entity_id, name, artist, album, "
                "library_id, missing, recovery_sequence, terms, short_terms) "
                "VALUES (?, 'song', ?, ?, '', '', 1, 0, 1, ?, ?)",
                (rowid, entity_id, name, name, name),
            )
            connection.execute(
                "INSERT INTO catalog_fts(rowid, terms) VALUES (?, ?)", (rowid, name),
            )
            connection.execute(
                "INSERT INTO catalog_short_fts(rowid, short_terms) VALUES (?, ?)",
                (rowid, name),
            )
        connection.commit()
    manifest = GenerationManifest(generation_id, source, True, len(songs), 0, 0)
    (directory / "manifest.json").write_text(
        json.dumps(
            {"index_identity": index_identity, "manifest": manifest.to_dict()},
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    return directory


def _v4_state(settings, *, source):
    """A v4 root with an active generation, a previous one and a tombstone."""
    index_path = Path(settings.index_db_path).resolve()
    root = index_path.with_name(index_path.name + ".generations")
    root.mkdir(parents=True, exist_ok=True)
    index_identity = hashlib.sha256(os.fsencode(str(index_path))).hexdigest()
    active_id, previous_id = "a" * 32, "b" * 32
    _v4_generation(
        root, previous_id, source=source, index_identity=index_identity,
        songs=[("PREV-1", "上一代歌曲")],
    )
    _v4_generation(
        root, active_id, source=source, index_identity=index_identity,
        songs=[("S-0001", "晴天"), ("S-0002", "夜曲")],
    )

    def write(name, value):
        (root / name).write_text(
            json.dumps(value, separators=(",", ":"), sort_keys=True), encoding="utf-8",
        )

    write("source.json", source.to_dict())
    write("active.json", {
        "active": active_id, "previous": previous_id, "revision": "c" * 32,
    })
    write("generations.json", sorted([active_id, previous_id]))
    write("deleted.json", {"sequence": 1, "entities": {"song": {"S-0001": 1}}})
    return root, active_id, previous_id


def _v4_snapshot(root, generation_ids):
    files = {
        name: (Path(root) / name).read_bytes()
        for name in ("active.json", "generations.json", "deleted.json")
    }
    generations = {
        generation_id: {
            path.name: path.read_bytes()
            for path in sorted((Path(root) / generation_id).iterdir())
        }
        for generation_id in generation_ids
    }
    return files, generations


async def test_v4_generations_upgrade_without_touching_legacy_state(tmp_path):
    """Oracle #5: real v4 active/previous/tombstones keep their namespace."""
    from app import catalog_build

    source_path = _navidrome_db(tmp_path / "source")
    settings = _settings(
        tmp_path / "index" / "index.db", navidrome_db_path=str(source_path),
    )
    source = _backend_for(settings).source_identity
    root, active_id, previous_id = _v4_state(settings, source=source)
    files_before, generations_before = _v4_snapshot(root, (active_id, previous_id))

    compat_outcome = None
    try:
        with _backend_for(settings).read_lease() as lease:
            compat_outcome = ("lease", lease.generation_id, lease.manifest)
    except Exception as exc:  # noqa: BLE001 - the lock is "read it or say why"
        compat_outcome = ("error", exc)

    build_error = None
    v5_manifest = None
    try:
        v5_manifest = await catalog_build.build_catalog(settings)
    except Exception as exc:  # noqa: BLE001 - report the upgrade failure as an assertion
        build_error = exc

    # (a) The v4 namespace is byte-identical after the first v5 publication.
    for name, before in files_before.items():
        path = root / name
        assert path.exists(), f"v5 publication removed the v4 {name}"
        assert path.read_bytes() == before, (
            f"v5 publication rewrote the v4 {name}; the v4 and v5 layouts need "
            "independent namespaces"
        )
    pointer = json.loads((root / "active.json").read_text(encoding="utf-8"))
    assert pointer["active"] == active_id, (
        "v4 active.json must keep pointing at the v4 generation after a v5 publication"
    )
    assert pointer["previous"] == previous_id
    for generation_id, files in generations_before.items():
        for name, before in files.items():
            path = root / generation_id / name
            assert path.exists(), f"v5 publication removed the v4 file {path}"
            assert path.read_bytes() == before, (
                f"v5 publication rewrote the v4 file {path}"
            )

    # (b) The v4 generation stays readable by the v4 layout itself.
    with _readonly(root / active_id / "catalog.db") as v4_database:
        assert _scalar(
            v4_database, "SELECT count(*) FROM catalog WHERE entity_id='S-0001'",
        ) == 1

    # (c) The v4 tombstone is carried into the first v5 publication.
    if v5_manifest is None:
        raise AssertionError(
            "the first v5 publication over a real v4 layout must succeed, "
            f"got {build_error!r}"
        )
    v5_backend = _backend_for(settings)
    assert v5_backend.active_manifest() == v5_manifest
    assert _ids(v5_backend, "晴天") == set(), (
        "the v4 deleted.json tombstone for S-0001 must govern the first v5 "
        "publication; re-ingesting the same upstream snapshot must not resurrect it"
    )

    # (d) GC neither errors on nor removes the v4 namespace.
    v5_backend.collect_garbage()
    assert (root / active_id).is_dir(), "collect_garbage removed the v4 active directory"
    assert (root / previous_id).is_dir(), (
        "collect_garbage removed the v4 previous directory"
    )
    for name, before in files_before.items():
        assert (root / name).read_bytes() == before

    # (b) A v5 reader facing the v4 active either reads it or says why, never silently.
    if compat_outcome[0] == "lease":
        assert compat_outcome[1] == active_id, (
            "a v5 read lease over a v4 active generation must report the v4 "
            f"generation id, got {compat_outcome[1]!r}"
        )
        assert compat_outcome[2] is not None
        assert compat_outcome[2].generation_id == active_id
    else:
        exc = compat_outcome[1]
        message = str(exc).lower()
        assert any(
            term in message
            for term in ("v4", "version 4", "legacy", "upgrade", "compatib")
        ), (
            "a v5 reader facing a real v4 active generation must either read it or "
            "refuse with an explicit v4/upgrade compatibility message, "
            f"got {exc!r}"
        )


async def test_api_incomplete_pages_never_publish_complete_catalog(tmp_path):
    """Oracle #1: short pages and equal-size ID drift must not publish as complete."""
    from app import catalog_build

    # (a) X-Total-Count=4 while a stable two-row page is served for every request.
    songs = [
        {
            "id": f"COV-{index}", "title": f"覆盖歌曲{index}", "artist": "歌手",
            "libraryId": 1, "createdAt": STAMP, "updatedAt": STAMP,
        }
        for index in range(1, 5)
    ]
    pages = {"song": songs, "album": [], "artist": []}
    settings = _settings(tmp_path / "short-page" / "index.db", sync_page_size=3)
    client = _api_client(pages, [], page_size=3, total_count=4, short_page=2)
    async with client:
        try:
            await catalog_build.build_catalog(settings, client=client)
        except catalog_build.CatalogBuildError:
            pass
        else:
            active = _backend_for(settings).active_manifest()
            assert active is None or active.song_count == 4, (
                "an API that declares X-Total-Count=4 but serves a stable 2-row page "
                "must not be published as a complete "
                f"{active.song_count if active else 0}-song catalog"
            )

    # (b) Equal-size ID drift: the build traversal sees another ID set than the proofs.
    def song(entity_id, title):
        return {
            "id": entity_id, "title": title, "artist": "歌手", "libraryId": 1,
            "createdAt": STAMP, "updatedAt": STAMP,
        }

    stable = [
        song("DRIFT-1", "漂移一"), song("DRIFT-2", "漂移二"), song("DRIFT-3", "漂移三"),
    ]
    drifted = [
        song("DRIFT-1", "漂移一"), song("DRIFT-2", "漂移二"), song("DRIFT-4", "漂移四"),
    ]
    traversals = {"count": 0}

    async def handler(request):
        path = request.url.path
        if path.endswith("/rest/getMusicFolders.view"):
            return httpx.Response(200, json={"subsonic-response": {
                "status": "ok",
                "musicFolders": {"musicFolder": [
                    {"id": 1, "name": "Music"}, {"id": 2, "name": "Archive"},
                ]},
            }})
        if path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": TOKEN_MARKER})
        kind = path.rsplit("/", 1)[-1]
        start = int(request.url.params.get("_start", "0"))
        if kind == "song" and start == 0:
            traversals["count"] += 1
        if kind != "song":
            return httpx.Response(200, json=[], headers={"X-Total-Count": "0"})
        rows = sorted(
            drifted if traversals["count"] == 2 else stable,
            key=lambda row: str(row["id"]),
        )
        return httpx.Response(
            200, json=rows[start:start + 3], headers={"X-Total-Count": "3"},
        )

    drift_client = httpx.AsyncClient(
        transport=httpx.MockTransport(handler), trust_env=False,
    )
    drift_settings = _settings(tmp_path / "drift" / "index.db", sync_page_size=3)
    async with drift_client:
        try:
            await catalog_build.build_catalog(drift_settings, client=drift_client)
        except catalog_build.CatalogBuildError:
            pass
        else:
            active = _backend_for(drift_settings).active_manifest()
            assert active is None, (
                "an equal-size but different ID set seen during the build traversal "
                "must not be published as a complete catalog"
            )
    assert traversals["count"] >= 2, (
        "the drift probe needs at least the proof and build traversals"
    )


async def test_checkpoint_structure_is_bounded_per_field(tmp_path):
    """Oracle #4: checkpoint volume is bounded per structural field, not only in bytes."""
    from app import catalog_build

    def scripted_source():
        return _ScriptedSource(
            [_batch(
                songs=[_song("CP-1", "检查点歌曲", library_id=1)],
                checkpoint={"kind": "song", "start": 1}, complete=True,
            )],
            [_proof(songs=1)],
        )

    settings = _settings(tmp_path / "bounded" / "index.db")
    builder = catalog_build.create_builder(settings, source=scripted_source())
    await builder.probe_identity()
    proof = builder.source_proof()
    oversized = {
        "proof": proof,
        "kind": "song",
        "resume_ids": ["x"] * 200,
    }
    encoded = json.dumps(oversized, separators=(",", ":"))
    assert len(encoded) < 2048, (
        "the probe checkpoint must stay under the total byte guard so that only a "
        f"structural bound can reject it, got {len(encoded)} bytes"
    )

    rejected = None
    try:
        await builder.build(checkpoint=oversized)
    except (ValueError, catalog_build.CatalogBuildError) as exc:
        rejected = exc
    else:
        raise AssertionError(
            "a checkpoint with 200 entries in one field was accepted instead of "
            "being refused as structurally unbounded"
        )

    chain = " ".join(
        str(item).lower()
        for item in (rejected, getattr(rejected, "__cause__", None))
        if item is not None
    )
    assert "resume_ids" in chain, (
        "the checkpoint refusal must name the offending field (resume_ids), "
        f"got {rejected!r}"
    )

    normal_settings = _settings(tmp_path / "bounded-ok" / "index.db")
    normal_builder = catalog_build.create_builder(
        normal_settings, source=scripted_source(),
    )
    await normal_builder.probe_identity()
    normal_proof = normal_builder.source_proof()
    manifest = await normal_builder.build(checkpoint={
        "proof": normal_proof, "kind": "song", "start": 0, "scanned": 1,
        "sort": "id",
    })
    assert manifest.verified is True, "a normal, small checkpoint must still be accepted"


# R2 blockers: independent behavioral locks, deliberately without xfail.


async def test_r2_api_without_any_total_header_refuses_publication(tmp_path):
    from app.catalog_build import CatalogBuildError, build_catalog

    settings = _settings(tmp_path / "index.db", sync_page_size=2)
    calls = []
    async with _api_client(_api_pages(), calls) as client:
        with pytest.raises(CatalogBuildError, match="authoritative totals"):
            await build_catalog(settings, client=client)
    assert any(request.url.path.endswith("/api/song") for request in calls)
    assert _backend_for(settings).active_manifest() is None


async def test_r2_api_tail_without_header_cannot_hide_missing_fourth_song(tmp_path):
    from app.catalog_build import CatalogBuildError, build_catalog

    traversals = []

    async def handler(request):
        path = request.url.path
        if path.endswith("/rest/getMusicFolders.view"):
            return httpx.Response(200, json={"subsonic-response": {
                "status": "ok", "musicFolders": {"musicFolder": [{"id": 1}]},
            }})
        if path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": TOKEN_MARKER})
        kind = path.rsplit("/", 1)[-1]
        start = int(request.url.params.get("_start", 0))
        if kind != "song":
            return httpx.Response(200, json=[], headers={"X-Total-Count": "0"})
        traversals.append(start)
        rows = [{"id": f"TAIL-{i}", "title": f"尾页歌曲{i}", "libraryId": 1}
                for i in range(3)]
        # First page promises four; every stable traversal returns only three.
        return httpx.Response(200, json=rows[start:start + 2], headers=(
            {"X-Total-Count": "4"} if start == 0 else {}
        ))

    settings = _settings(tmp_path / "index.db", sync_page_size=2)
    rejected = False
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        try:
            await build_catalog(settings, client=client)
        except CatalogBuildError:
            rejected = True
    assert 0 in traversals and 2 in traversals, traversals
    active = _backend_for(settings).active_manifest()
    assert rejected and active is None, (
        "stable 3/4 traversal with a headerless tail must refuse publication", traversals, active,
    )


async def test_r2_api_reprobes_authorization_after_library_revocation(tmp_path):
    from app.catalog_build import CatalogBuildError, build_catalog

    state = {"revoked": False, "probes": 0, "post_revocation_probes": 0}

    async def handler(request):
        path = request.url.path
        if path.endswith("/rest/getMusicFolders.view"):
            state["probes"] += 1
            state["post_revocation_probes"] += int(state["revoked"])
            ids = [2] if state["revoked"] else [1, 2]
            return httpx.Response(200, json={"subsonic-response": {
                "status": "ok", "musicFolders": {
                    "musicFolder": [{"id": item} for item in ids],
                },
            }})
        if path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": TOKEN_MARKER})
        kind = path.rsplit("/", 1)[-1]
        start = int(request.url.params.get("_start", 0))
        rows = [{"id": "REVOKED", "title": "撤权歌曲", "libraryId": 1}]
        if kind == "song":
            state["revoked"] = True
        return httpx.Response(200, json=rows[start:start + 2] if kind == "song" else [],
                              headers={"X-Total-Count": "1" if kind == "song" else "0"})

    settings = _settings(tmp_path / "index.db", sync_page_size=2)
    rejected = False
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        try:
            await build_catalog(settings, client=client)
        except CatalogBuildError:
            rejected = True
    backend = _backend_for(settings)
    hits = _ids(backend, "撤权歌曲", library_ids=(1,))
    assert (state["post_revocation_probes"] >= 1 and rejected
            and backend.active_manifest() is None and not hits), (
        "post-proof must re-probe revoked libraries and refuse library-1 publication", state, hits,
    )


async def test_r2_empty_library_addition_preserves_same_db_tombstone(tmp_path):
    from app.catalog_build import build_catalog

    source = _navidrome_db(tmp_path / "source")
    settings = _settings(tmp_path / "index.db", navidrome_db_path=str(source))
    await build_catalog(settings)
    backend = _backend_for(settings)
    assert _ids(backend, "晴天") == {"S-0001"}
    backend.mark_deleted("song", "S-0001")
    assert not _ids(backend, "晴天")
    with closing(sqlite3.connect(source)) as connection:
        before = connection.execute("SELECT * FROM media_file ORDER BY id").fetchall()
        connection.execute("INSERT INTO library VALUES (3, 'Empty')")
        connection.commit()
        assert connection.execute("SELECT * FROM media_file ORDER BY id").fetchall() == before
    manifest = await build_catalog(settings)
    backend = _backend_for(settings)
    assert backend.active_manifest() == manifest
    assert not _ids(backend, "晴天"), "adding an empty library must not invalidate a song tombstone"


def test_r2_stage_manifest_collision_preserves_foreign_sqlite(tmp_path):
    from app.catalog_models import SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    session = backend.begin_generation(SourceIdentity("collision", "http://navidrome"))
    session.apply_batch(_batch(songs=[_song("SAFE", "保全歌曲")], complete=True))
    occupied = Path(session.database_path).parent / "manifest.json"
    foreign = _foreign_database(occupied.parent)
    foreign.rename(occupied)
    before = occupied.read_bytes()
    error = None
    try:
        backend.publish_generation(session)
    except (OSError, RuntimeError, ValueError, sqlite3.DatabaseError) as exc:
        error = exc
    finally:
        session.release()
    candidates = list(Path(backend.directory).rglob("manifest.json"))
    assert candidates and all(path.read_bytes() == before for path in candidates), (
        "publishing must preserve the bytes of foreign SQLite occupying manifest.json", error,
    )
    assert error is not None and backend.active_manifest() is None


def test_r2_pointer_retry_is_idempotent_and_rollback_keeps_confirmed_deletion(tmp_path, monkeypatch):
    import app.sqlite_backend as module
    from app.catalog_models import SourceIdentity

    backend = module.SQLiteSearchBackend(tmp_path / "generations")
    source = SourceIdentity("pointer-delete", "http://navidrome")
    first_session = backend.begin_generation(source)
    first_session.apply_batch(_batch(songs=[_song("GONE", "确认删除")], complete=True))
    first_session.record_proof(_proof(songs=1), "db", {})
    first = backend.publish_generation(first_session)
    assert _ids(backend, "确认删除") == {"GONE"}
    replacement = backend.begin_generation(source)
    replacement.apply_batch(_batch(songs=[_song("KEEP", "保留歌曲")], complete=True))
    replacement.record_proof(_proof(songs=1), "db", {})
    real_write = module._write_json

    def fail_pointer(path, value):
        if Path(path).name == "active.json":
            raise OSError("injected active pointer failure")
        return real_write(path, value)

    with monkeypatch.context() as patch:
        patch.setattr(module, "_write_json", fail_pointer)
        with pytest.raises(OSError, match="injected active pointer failure"):
            backend.publish_generation(replacement)
    assert backend.active_manifest() == first
    # Confirmed deletions may commit independently of the pointer, and stay effective.
    assert not _ids(backend, "确认删除")
    with _readonly(_deletion_database(backend)) as connection:
        confirmed = connection.execute("SELECT * FROM catalog_deletion ORDER BY entity_id").fetchall()
    assert confirmed
    second = backend.publish_generation(replacement)
    assert backend.publish_generation(replacement) == second
    with _readonly(_deletion_database(backend)) as connection:
        retried = connection.execute("SELECT * FROM catalog_deletion ORDER BY entity_id").fetchall()
    assert backend.rollback_generation() == first
    assert not _ids(backend, "确认删除"), "rollback must never revive a confirmed deletion"
    assert retried == confirmed, "retrying the same manifest must not advance deletion epochs"


def test_r2_small_batch_resolution_uses_indexed_pending_edge_keys(tmp_path, monkeypatch):
    import app.sqlite_backend as module
    from app.catalog_models import ArtistEdge, SourceIdentity

    backend = module.SQLiteSearchBackend(tmp_path / "generations")
    session = backend.begin_generation(SourceIdentity("plans", "http://navidrome"))
    session.apply_batch(_batch(edges=[
        ArtistEdge(artist_id="ART", entity_kind="song", entity_id=f"HISTORY-{i}",
                   role="main", library_id=1) for i in range(200)
    ]))
    plans = []
    real_resolve = type(session)._resolve

    class InspectConnection:
        def __init__(self, connection):
            self.connection = connection

        def execute(self, sql, parameters=()):
            if "pending_edge" in sql.lower():
                plans.extend(row[3] for row in self.connection.execute(
                    "EXPLAIN QUERY PLAN " + sql, parameters,
                ))
            return self.connection.execute(sql, parameters)

    def inspect_resolution(self, connection):
        return real_resolve(self, InspectConnection(connection))

    monkeypatch.setattr(type(session), "_resolve", inspect_resolution)
    try:
        session.apply_batch(_batch(songs=[_song("HISTORY-1", "小批次歌曲", library_id=1)]))
    finally:
        session.abort()
    assert plans, "capture the production resolver SQL rather than a test-only query"
    assert not any(re.search(r"\bSCAN (?:p|pending_edge)\b", plan, re.IGNORECASE)
                   for plan in plans), (
        "small batches must seek pending edges from affected endpoint keys", plans,
    )


async def test_r2_string_genres_never_persist_as_individual_characters(tmp_path):
    from app.catalog_build import CatalogBuildError, build_catalog

    pages = {"song": [{"id": "GENRE", "title": "流派歌曲", "genres": "Rock", "libraryId": 1}],
             "album": [], "artist": []}
    settings = _settings(tmp_path / "index.db")
    async with _api_client(pages, [], total_count={"song": 1, "album": 0, "artist": 0}) as client:
        try:
            manifest = await build_catalog(settings, client=client)
        except CatalogBuildError:
            assert _backend_for(settings).active_manifest() is None
            return  # Refusing the invalid container is also an acceptable contract.
    backend = _backend_for(settings)
    with _readonly(_generation_database(backend, manifest)) as connection:
        genres = json.loads(_scalar(connection, "SELECT genres FROM catalog_entity WHERE kind='song'"))
    assert genres == ["Rock"], "a scalar genre must be rejected or normalized whole, never split"


def test_r2_mixed_han_latin_name_has_segmented_catalog_form(tmp_path):
    from app.catalog_models import SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    session = backend.begin_generation(SourceIdentity("mixed-name", "http://navidrome"))
    session.apply_batch(_batch(songs=[_song("MIXED", "ABC周杰伦")], complete=True))
    manifest = backend.publish_generation(session)
    with _readonly(_generation_database(backend, manifest)) as connection:
        forms = connection.execute("""SELECT f.form FROM lexeme_form f
            JOIN entity_lexeme l ON l.lexeme_id=f.lexeme_id
            JOIN catalog_entity e ON e.pk=l.entity_pk
            WHERE e.upstream_id='MIXED' AND f.form_type='segmented'""").fetchall()
    assert any(re.search(r"abc\s+周", form, re.IGNORECASE) and "杰" in form and "伦" in form
               for (form,) in forms), ("mixed Han/Latin names require segmented forms", forms)
