"""Locked acceptance tests for M1 ticket T-02.

T-02 extracts the metadata synchronization layer into two pluggable sources and
fixes three P1 consistency defects in the legacy indexer:

1. ``app.sync_sources``       -- unified source contract plus the 0.64.2-safe
                                 public Navidrome API source (explicit
                                 User-Agent, ``created_at`` full ordering with a
                                 safe mid-sort fallback, narrow projections,
                                 byte budget, checkpoints and capped incremental
                                 pages).
2. ``app.navidrome_db_source`` -- same-host readonly Navidrome SQLite adapter
                                 (modern and legacy schemas, keyset paging,
                                 incremental change awareness, no writes).
3. ``app.indexer``            -- P1 #6 scan-marker change protection, P1 #7
                                 Subsonic checkpoint preservation across a native
                                 fallback, and P1 #8 truncated Subsonic child
                                 lists never authorizing generation deletion.

The new modules and symbols do not exist yet, so every import of them happens
inside a test. Collection therefore stays green while each new assertion fails
independently until the matching part of T-02 lands. This module only adds the
locked test file; it never edits ``app/`` code, ``.pipeline/`` files or any
existing test.
"""

import dataclasses
import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from app import indexer as module
from app.index_db import IndexWriter
from app.indexer import IndexerError, SearchIndexer

# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------


def _client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler), trust_env=False)


async def _collect(iterator):
    return [batch async for batch in iterator]


def _api_song(index, **extra):
    song = {
        "id": f"s{index}",
        "title": f"Song {index}",
        "artist": "Artist",
        "album": "Album",
        "albumArtist": "Album Artist",
        "createdAt": f"2026-01-01T00:00:0{index}Z",
        "updatedAt": f"2026-01-01T00:00:0{index}Z",
        "path": "/music/private/path.mp3",
        "lyrics": "x" * 200_000,
    }
    song.update(extra)
    return song


def _song_projection_fields():
    from app.catalog_models import SongProjection

    return {field.name for field in dataclasses.fields(SongProjection)}


def _has_explicit_user_agent(request):
    agent = request.headers.get("user-agent", "")
    return "NavidromeSearchProxy" in agent and "python-httpx" not in agent.lower()


def _normalized_tags(projection):
    tags = getattr(projection, "version_tags", ())
    if isinstance(tags, str):
        tags = (tags,)
    return {str(tag).strip().lower() for tag in tags}


def _create_wal_database(tmp_path, songs, *, modern=True):
    path = tmp_path / "navidrome.db"
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.executescript(
            """
            CREATE TABLE library (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
            CREATE TABLE artist (
                id TEXT PRIMARY KEY, name TEXT NOT NULL, library_id INTEGER DEFAULT 1,
                missing INTEGER DEFAULT 0, updated_at TEXT, created_at TEXT
            );
            CREATE TABLE album (
                id TEXT PRIMARY KEY, name TEXT NOT NULL, artist TEXT,
                artist_id TEXT, library_id INTEGER DEFAULT 1, missing INTEGER DEFAULT 0,
                updated_at TEXT, created_at TEXT
            );
            CREATE TABLE media_file (
                id TEXT PRIMARY KEY, title TEXT NOT NULL, artist TEXT, album TEXT,
                album_artist TEXT, album_id TEXT, artist_id TEXT,
                library_id INTEGER DEFAULT 1, missing INTEGER DEFAULT 0,
                updated_at TEXT, created_at TEXT, path TEXT, lyrics TEXT
            );
            """
        )
        if modern:
            connection.execute(
                "CREATE TABLE library_artist (library_id INTEGER, artist_id TEXT)"
            )
        connection.execute("INSERT INTO library VALUES (1, 'Music')")
        for row in songs:
            connection.execute(
                "INSERT INTO media_file (id, title, artist, album, album_artist, album_id, "
                "artist_id, library_id, missing, updated_at, created_at, path, lyrics) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    row["id"], row["title"], row.get("artist", "Artist"),
                    row.get("album", "Album"), row.get("album_artist", "Album Artist"),
                    row.get("album_id", "a1"), row.get("artist_id", "ar1"),
                    row.get("library_id", 1), row.get("missing", 0),
                    row.get("updated_at", "2026-01-01T00:00:01Z"),
                    row.get("created_at", "2026-01-01T00:00:01Z"),
                    "/music/private/path.mp3", "x" * 200_000,
                ),
            )
        connection.execute(
            "INSERT INTO artist (id, name, library_id, missing, updated_at, created_at) "
            "VALUES ('ar1', 'Artist', 1, 0, '2026-01-01T00:00:01Z', "
            "'2026-01-01T00:00:01Z')",
        )
        connection.execute(
            "INSERT INTO album (id, name, artist, artist_id, library_id, missing, "
            "updated_at, created_at) VALUES ('a1', 'Album', 'Artist', 'ar1', 1, 0, "
            "'2026-01-01T00:00:01Z', '2026-01-01T00:00:01Z')",
        )
        if modern:
            connection.execute("INSERT INTO library_artist VALUES (1, 'ar1')")
        connection.commit()
    return path


def _foreign_database(tmp_path):
    path = tmp_path / "not-navidrome.db"
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
        connection.execute("INSERT INTO notes VALUES (1, 'unrelated')")
        connection.commit()
    return path


def _database_rows(connection):
    tables = [
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' "
            "ORDER BY name",
        )
    ]
    return {
        table: connection.execute(f'SELECT * FROM "{table}" ORDER BY rowid').fetchall()
        for table in tables
    }


def _force_reconcile(index):
    with closing(index._database.connect()) as connection:
        connection.execute(
            "UPDATE index_state SET last_full_sync=?",
            ((datetime.now(UTC) - timedelta(hours=25)).isoformat(),),
        )
        connection.commit()


def _song_ids(index):
    with closing(index._database.connect()) as connection:
        return {row[0] for row in connection.execute("SELECT id FROM songs").fetchall()}


def _seed_committed_index(index, *, scan=None):
    writer = IndexWriter(index._database, lambda kind, value: module._variants(value))
    try:
        writer.begin()
        writer.add_artist("old-artist", "旧歌手")
        writer.add_album("old-album", "旧专辑", "旧歌手")
        writer.add_songs([("old-song", "旧歌曲", "旧歌手", "旧专辑", "旧歌手")])
        writer.commit()
    finally:
        writer.close()
    if scan is not None:
        with closing(index._database.connect()) as connection:
            connection.execute("UPDATE index_state SET scan=?", (json.dumps(scan),))
            connection.commit()


def _index(tmp_path, **kwargs):
    return SearchIndexer(
        "http://navidrome/music", "listener", "secret",
        db_path=tmp_path / "index.db", **kwargs,
    )


# ---------------------------------------------------------------------------
# 1. app.sync_sources -- unified contract and 0.64.2-safe public API source
# ---------------------------------------------------------------------------


def test_sync_sources_exports_the_unified_contract():
    from app.sync_sources import (
        CatalogSyncSource,
        NavidromeApiSyncSource,
        SyncBatch,
        SyncCapabilities,
    )

    for symbol in (SyncCapabilities, SyncBatch, CatalogSyncSource, NavidromeApiSyncSource):
        assert symbol is not None
    assert dataclasses.is_dataclass(SyncBatch)
    for method in ("probe_identity", "iter_full_batches", "iter_incremental_batches"):
        assert hasattr(NavidromeApiSyncSource, method)


async def test_api_source_probe_uses_music_folders_and_explicit_user_agent():
    from app.catalog_models import SourceIdentity
    from app.sync_sources import NavidromeApiSyncSource, SyncCapabilities

    requests = []

    async def handler(request):
        requests.append(request)
        path = request.url.path
        assert "/api/library" not in path
        if path.endswith("/rest/getMusicFolders.view"):
            return httpx.Response(200, json={"subsonic-response": {
                "status": "ok",
                "musicFolders": {"musicFolder": [{"id": 1, "name": "Music"}]},
            }})
        if path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": "token"})
        return httpx.Response(200, json=[])

    async with _client(handler) as client:
        source = NavidromeApiSyncSource(
            "http://navidrome/music", "listener", "secret", client=client,
        )
        identity, capabilities = await source.probe_identity()

    assert isinstance(identity, SourceIdentity)
    assert identity.navidrome_user == "listener"
    assert identity.navidrome_url == "http://navidrome/music"
    assert identity.source_key
    assert isinstance(capabilities, SyncCapabilities)
    assert capabilities.incremental is True
    assert any(request.url.path.endswith("getMusicFolders.view") for request in requests)
    assert all(_has_explicit_user_agent(request) for request in requests)


async def test_api_full_pull_prefers_created_at_and_narrow_projections():
    from app.catalog_models import SongProjection
    from app.sync_sources import NavidromeApiSyncSource

    requests = []
    songs = [_api_song(index) for index in range(1, 4)]

    async def handler(request):
        requests.append(request)
        path = request.url.path
        if path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": "token"})
        if path.endswith("/rest/getMusicFolders.view"):
            return httpx.Response(200, json={"subsonic-response": {
                "status": "ok", "musicFolders": {"musicFolder": [{"id": 1}]},
            }})
        if path.startswith("/api/song"):
            start = int(request.url.params["_start"])
            end = int(request.url.params["_end"])
            return httpx.Response(200, json=songs[start:end])
        return httpx.Response(200, json=[])

    async with _client(handler) as client:
        source = NavidromeApiSyncSource(
            "http://navidrome/music", "listener", "secret", client=client, page_size=2,
        )
        batches = await _collect(source.iter_full_batches())

    projections = [song for batch in batches for song in batch.songs]
    assert {song.song_id for song in projections} == {"s1", "s2", "s3"}
    assert all(isinstance(song, SongProjection) for song in projections)
    fields = _song_projection_fields()
    assert "lyrics" not in fields
    assert "path" not in fields
    song_requests = [request for request in requests if request.url.path.startswith("/api/song")]
    assert song_requests
    assert song_requests[0].url.params["_sort"] == "created_at"
    assert song_requests[0].url.params["_order"] == "ASC"
    assert all(_has_explicit_user_agent(request) for request in requests)


async def test_api_source_recognizes_controlled_version_tags():
    from app.sync_sources import NavidromeApiSyncSource

    songs = [
        _api_song(1, title="晴天 (Live)"),
        _api_song(2, title="东风破", subtitle="Instrumental Version"),
        _api_song(3, title="Karaoke Version"),
        _api_song(4, title="夜曲", subtitle="Remix"),
        _api_song(5, title="Cover"),
    ]

    async def handler(request):
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": "token"})
        if request.url.path.startswith("/api/song"):
            start = int(request.url.params["_start"])
            end = int(request.url.params["_end"])
            return httpx.Response(200, json=songs[start:end])
        return httpx.Response(200, json=[])

    async with _client(handler) as client:
        source = NavidromeApiSyncSource(
            "http://navidrome/music", "listener", "secret", client=client, page_size=10,
        )
        batches = await _collect(source.iter_full_batches())

    projections = [song for batch in batches for song in batch.songs]
    tags = set().union(*(_normalized_tags(song) for song in projections))
    assert {"live", "instrumental", "karaoke", "remix", "cover"} <= tags


async def test_api_source_restarts_from_zero_on_mid_sort_500_without_concatenation():
    from app.sync_sources import NavidromeApiSyncSource

    songs = [_api_song(index) for index in range(1, 6)]
    song_requests = []

    async def handler(request):
        path = request.url.path
        if path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": "token"})
        if not path.startswith("/api/song"):
            return httpx.Response(200, json=[])
        sort = request.url.params.get("_sort")
        start = int(request.url.params["_start"])
        end = int(request.url.params["_end"])
        song_requests.append((sort, start))
        if sort == "created_at" and start >= 2:
            return httpx.Response(500, json={"error": "ambiguous column name: id"})
        return httpx.Response(200, json=songs[start:end])

    async with _client(handler) as client:
        source = NavidromeApiSyncSource(
            "http://navidrome/music", "listener", "secret", client=client, page_size=2,
        )
        batches = await _collect(source.iter_full_batches())

    projections = [song for batch in batches for song in batch.songs]
    assert [song.song_id for song in projections] == ["s1", "s2", "s3", "s4", "s5"]
    assert len(projections) == len({song.song_id for song in projections}) == 5

    created_at_positions = [
        position for position, (sort, _start) in enumerate(song_requests) if sort == "created_at"
    ]
    last_created = max(created_at_positions)
    fallback = next(
        (
            position for position, (sort, start) in enumerate(song_requests)
            if position > last_created and sort != "created_at" and start == 0
        ),
        None,
    )
    assert fallback is not None, f"expected a restarted alternate sort, got {song_requests}"
    assert all(sort != "created_at" for sort, _start in song_requests[fallback:])


async def test_api_source_checkpoint_resumes_full_batches_without_loss():
    from app.sync_sources import NavidromeApiSyncSource

    songs = [_api_song(index) for index in range(1, 6)]

    async def handler(request):
        path = request.url.path
        if path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": "token"})
        if path.startswith("/api/song"):
            start = int(request.url.params["_start"])
            end = int(request.url.params["_end"])
            return httpx.Response(200, json=songs[start:end])
        return httpx.Response(200, json=[])

    async with _client(handler) as client:
        source = NavidromeApiSyncSource(
            "http://navidrome/music", "listener", "secret", client=client, page_size=2,
        )
        batches = await _collect(source.iter_full_batches())
        first_song_batch = next(batch for batch in batches if batch.songs)
        checkpoint = json.loads(json.dumps(first_song_batch.checkpoint))
        resumed_source = NavidromeApiSyncSource(
            "http://navidrome/music", "listener", "secret", client=client, page_size=2,
        )
        resumed = await _collect(resumed_source.iter_full_batches(checkpoint=checkpoint))

    first_ids = {song.song_id for song in first_song_batch.songs}
    resumed_ids = [song.song_id for batch in resumed for song in batch.songs]
    assert first_ids
    assert not first_ids & set(resumed_ids)
    assert first_ids | set(resumed_ids) == {f"s{index}" for index in range(1, 6)}


async def test_api_source_rejects_pages_over_the_byte_budget():
    from app.sync_sources import NavidromeApiSyncSource

    oversized = _api_song(1, lyrics="x" * 400_000, path="/music/" + "p" * 10_000)

    async def handler(request):
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": "token"})
        if request.url.path.startswith("/api/song"):
            payload = json.dumps([oversized]).encode()
            return httpx.Response(
                200, content=payload, headers={"content-type": "application/json"},
            )
        return httpx.Response(200, json=[])

    async with _client(handler) as client:
        source = NavidromeApiSyncSource(
            "http://navidrome/music", "listener", "secret", client=client,
            page_size=1, max_page_bytes=2048,
        )
        with pytest.raises((RuntimeError, ValueError)):
            await _collect(source.iter_full_batches())

    fields = _song_projection_fields()
    assert "lyrics" not in fields
    assert "path" not in fields


async def test_api_incremental_pull_uses_updated_at_desc():
    from app.sync_sources import NavidromeApiSyncSource

    songs = [_api_song(index) for index in range(1, 7)]
    requests = []

    async def handler(request):
        path = request.url.path
        if path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": "token"})
        if path.startswith("/api/song"):
            requests.append(request)
            start = int(request.url.params["_start"])
            end = int(request.url.params["_end"])
            return httpx.Response(200, json=songs[start:end])
        return httpx.Response(200, json=[])

    async with _client(handler) as client:
        source = NavidromeApiSyncSource(
            "http://navidrome/music", "listener", "secret", client=client, page_size=2,
        )
        batches = await _collect(source.iter_incremental_batches(
            since_checkpoint={"updated_at": "2025-01-01T00:00:00Z"}, max_pages=10,
        ))

    assert requests
    assert all(request.url.params["_sort"] == "updated_at" for request in requests)
    assert all(request.url.params["_order"] == "DESC" for request in requests)
    assert len([song for batch in batches for song in batch.songs]) == 6
    assert batches[-1].complete is True


async def test_api_incremental_page_cap_marks_the_batch_incomplete():
    from app.sync_sources import NavidromeApiSyncSource

    songs = [_api_song(index) for index in range(1, 7)]
    requests = []

    async def handler(request):
        path = request.url.path
        if path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": "token"})
        if path.startswith("/api/song"):
            requests.append(request)
            start = int(request.url.params["_start"])
            end = int(request.url.params["_end"])
            return httpx.Response(200, json=songs[start:end])
        return httpx.Response(200, json=[])

    async with _client(handler) as client:
        source = NavidromeApiSyncSource(
            "http://navidrome/music", "listener", "secret", client=client, page_size=2,
        )
        batches = await _collect(source.iter_incremental_batches(
            since_checkpoint={"updated_at": "2025-01-01T00:00:00Z"}, max_pages=1,
        ))

    assert len(requests) == 1
    assert [song.song_id for batch in batches for song in batch.songs] == ["s1", "s2"]
    assert batches[-1].complete is False


async def test_api_incremental_deep_page_500_returns_incomplete_without_raising():
    from app.sync_sources import NavidromeApiSyncSource

    songs = [_api_song(index) for index in range(1, 7)]
    requests = []

    async def handler(request):
        path = request.url.path
        if path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": "token"})
        if path.startswith("/api/song"):
            requests.append(request)
            start = int(request.url.params["_start"])
            end = int(request.url.params["_end"])
            if start >= 2:
                return httpx.Response(500, json={"error": "ambiguous column name: id"})
            return httpx.Response(200, json=songs[start:end])
        return httpx.Response(200, json=[])

    async with _client(handler) as client:
        source = NavidromeApiSyncSource(
            "http://navidrome/music", "listener", "secret", client=client, page_size=2,
        )
        batches = await _collect(source.iter_incremental_batches(
            since_checkpoint={"updated_at": "2025-01-01T00:00:00Z"}, max_pages=10,
        ))

    assert [song.song_id for batch in batches for song in batch.songs] == ["s1", "s2"]
    assert batches[-1].complete is False


# ---------------------------------------------------------------------------
# 2. app.navidrome_db_source -- readonly same-host SQLite adapter
# ---------------------------------------------------------------------------


def test_db_source_exports_a_runtime_error_type():
    from app.navidrome_db_source import InvalidNavidromeDatabaseError, NavidromeDbSyncSource

    assert NavidromeDbSyncSource is not None
    assert issubclass(InvalidNavidromeDatabaseError, RuntimeError)


async def test_db_source_rejects_a_non_navidrome_sqlite_database(tmp_path):
    from app.navidrome_db_source import InvalidNavidromeDatabaseError, NavidromeDbSyncSource

    source = NavidromeDbSyncSource(_foreign_database(tmp_path), batch_size=2)
    with pytest.raises(InvalidNavidromeDatabaseError):
        await source.probe_identity()


async def test_db_source_reads_wal_schema_without_any_write(tmp_path, monkeypatch):
    from app.catalog_models import SourceIdentity
    from app.navidrome_db_source import NavidromeDbSyncSource
    from app.sync_sources import SyncCapabilities

    path = _create_wal_database(
        tmp_path,
        [{"id": f"s{index}", "title": f"Song {index}"} for index in range(1, 4)],
    )
    reader = sqlite3.connect(path)
    try:
        before = _database_rows(reader)
        data_version = reader.execute("PRAGMA data_version").fetchone()[0]
        captured = []
        real_connect = sqlite3.connect

        def recording_connect(database, *args, **kwargs):
            captured.append((str(database), repr(kwargs)))
            return real_connect(database, *args, **kwargs)

        monkeypatch.setattr(sqlite3, "connect", recording_connect)
        source = NavidromeDbSyncSource(path, batch_size=2)
        identity, capabilities = await source.probe_identity()
        batches = await _collect(source.iter_full_batches())

        assert isinstance(identity, SourceIdentity)
        assert identity.source_key
        assert isinstance(capabilities, SyncCapabilities)
        assert any(batch.songs for batch in batches)
        assert _database_rows(reader) == before
        assert reader.execute("PRAGMA data_version").fetchone()[0] == data_version
        assert not any("immutable=1" in database or "immutable=1" in kwargs
                       for database, kwargs in captured)
    finally:
        reader.close()


async def test_db_source_accepts_the_legacy_schema_without_library_artist(tmp_path):
    from app.navidrome_db_source import NavidromeDbSyncSource

    path = _create_wal_database(
        tmp_path,
        [{"id": f"s{index}", "title": f"Song {index}", "library_id": 1}
         for index in range(1, 3)],
        modern=False,
    )
    with closing(sqlite3.connect(path)) as connection:
        tables = {
            row[0] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'",
            )
        }
    assert "library_artist" not in tables

    source = NavidromeDbSyncSource(path, batch_size=2)
    identity, _capabilities = await source.probe_identity()
    batches = await _collect(source.iter_full_batches())
    ids = {song.song_id for batch in batches for song in batch.songs}
    assert identity.source_key
    assert ids == {"s1", "s2"}


async def test_db_source_uses_keyset_batches_and_resumes_from_checkpoint(tmp_path):
    from app.navidrome_db_source import NavidromeDbSyncSource

    path = _create_wal_database(
        tmp_path,
        [{"id": f"s{index}", "title": f"Song {index}"} for index in range(1, 6)],
    )
    source = NavidromeDbSyncSource(path, batch_size=2)
    batches = await _collect(source.iter_full_batches())
    song_batches = [batch for batch in batches if batch.songs]
    assert [[song.song_id for song in batch.songs] for batch in song_batches] == [
        ["s1", "s2"], ["s3", "s4"], ["s5"],
    ]

    checkpoint = json.loads(json.dumps(song_batches[0].checkpoint))
    resumed = await _collect(
        NavidromeDbSyncSource(path, batch_size=2).iter_full_batches(checkpoint=checkpoint),
    )
    first_ids = {song.song_id for song in song_batches[0].songs}
    resumed_ids = [song.song_id for batch in resumed for song in batch.songs]
    assert first_ids
    assert not first_ids & set(resumed_ids)
    assert first_ids | set(resumed_ids) == {f"s{index}" for index in range(1, 6)}


async def test_db_source_maps_narrow_projections_library_and_missing(tmp_path):
    from app.catalog_models import AlbumProjection, ArtistEdge, ArtistProjection, SongProjection
    from app.navidrome_db_source import NavidromeDbSyncSource

    path = _create_wal_database(tmp_path, [
        {"id": "s1", "title": "晴天", "artist": "周杰伦", "album": "叶惠美",
         "library_id": 1, "missing": 0},
        {"id": "s2", "title": "Lemon", "artist": "米津玄师", "album": "BOOTLEG",
         "library_id": 2, "missing": 1},
    ])
    source = NavidromeDbSyncSource(path, batch_size=2)
    batches = await _collect(source.iter_full_batches())

    songs = {song.song_id: song for batch in batches for song in batch.songs}
    assert songs["s1"].title == "晴天"
    assert songs["s1"].artist == "周杰伦"
    assert songs["s1"].album == "叶惠美"
    assert songs["s1"].library_id == 1
    assert songs["s1"].missing is False
    assert songs["s2"].library_id == 2
    assert songs["s2"].missing is True
    fields = _song_projection_fields()
    assert "lyrics" not in fields
    assert "path" not in fields

    albums = [album for batch in batches for album in batch.albums]
    artists = [artist for batch in batches for artist in batch.artists]
    edges = [edge for batch in batches for edge in batch.artist_edges]
    assert albums and all(isinstance(album, AlbumProjection) for album in albums)
    assert artists and all(isinstance(artist, ArtistProjection) for artist in artists)
    assert edges and all(isinstance(edge, ArtistEdge) for edge in edges)
    assert all(song.__class__ is SongProjection for song in songs.values())
    album_edges = [edge for edge in edges if edge.entity_kind == "album"]
    assert all(edge.entity_id and edge.artist_id for edge in album_edges)


async def test_db_source_incremental_returns_nothing_when_unchanged(tmp_path):
    from app.navidrome_db_source import NavidromeDbSyncSource

    path = _create_wal_database(
        tmp_path,
        [{"id": f"s{index}", "title": f"Song {index}",
          "updated_at": f"2026-01-01T00:00:0{index}Z"} for index in range(1, 4)],
    )
    source = NavidromeDbSyncSource(path, batch_size=2)
    batches = await _collect(source.iter_incremental_batches(
        since_checkpoint={"updated_at": "2026-01-01T00:00:03Z"},
    ))
    assert [song for batch in batches for song in batch.songs] == []


async def test_db_source_incremental_reports_updated_and_missing_songs(tmp_path):
    from app.navidrome_db_source import NavidromeDbSyncSource

    path = _create_wal_database(tmp_path, [
        {"id": "s1", "title": "晴天", "library_id": 1, "missing": 0,
         "updated_at": "2026-01-01T00:00:01Z"},
        {"id": "s2", "title": "Lemon", "library_id": 2, "missing": 0,
         "updated_at": "2026-01-01T00:00:02Z"},
    ])
    with closing(sqlite3.connect(path)) as connection:
        connection.execute(
            "UPDATE media_file SET title=?, updated_at=? WHERE id='s1'",
            ("晴天 (Live)", "2026-02-01T00:00:01Z"),
        )
        connection.execute(
            "UPDATE media_file SET missing=1, updated_at=? WHERE id='s2'",
            ("2026-02-01T00:00:02Z",),
        )
        connection.commit()

    source = NavidromeDbSyncSource(path, batch_size=2)
    batches = await _collect(source.iter_incremental_batches(
        since_checkpoint={"updated_at": "2026-01-01T00:00:02Z"},
    ))
    songs = {song.song_id: song for batch in batches for song in batch.songs}
    assert set(songs) == {"s1", "s2"}
    assert songs["s1"].title == "晴天 (Live)"
    assert songs["s1"].library_id == 1
    assert songs["s2"].missing is True
    assert songs["s2"].library_id == 2


# ---------------------------------------------------------------------------
# 3. app.indexer -- P1 #6 / #7 / #8 consistency regressions
# ---------------------------------------------------------------------------


async def test_p1_6_scan_marker_change_skips_generation_cleanup(tmp_path, monkeypatch):
    index = _index(tmp_path)
    try:
        _seed_committed_index(
            index, scan={"lastScan": "2026-11-01T00:00:00Z", "count": 2},
        )
        _force_reconcile(index)
        calls = 0

        async def scan_status(_client):
            nonlocal calls
            calls += 1
            marker = "2026-11-01T00:00:00Z" if calls == 1 else "2026-11-02T00:00:00Z"
            return {"lastScan": marker, "count": 2}

        class Source:
            name = "navidrome"

            async def synchronize(self, writer):
                writer.add_songs([("new-song", "新歌曲", "旧歌手", "旧专辑", "旧歌手")])
                writer.progress.setdefault("cursor", {})["songs_done"] = True
                writer.commit_batch()

        monkeypatch.setattr(index, "_scan_status", scan_status)
        index._source = Source()
        await index.refresh()

        assert "old-song" in _song_ids(index)
    finally:
        index.close()


async def test_p1_7_native_fallback_preserves_subsonic_checkpoint(tmp_path, monkeypatch):
    index = _index(tmp_path)
    try:
        writer = IndexWriter(index._database, lambda kind, value: module._variants(value))
        try:
            writer.begin({
                "backend": "subsonic",
                "scan": {"lastScan": "2026-11-01T00:00:00Z", "count": 2},
                "aliases_hash": "",
                "page_size": index.page_size,
                "full": True,
                "watermarks": {},
            })
            writer.add_artist("old-artist", "旧歌手")
            writer.add_album("old-album", "旧专辑", "旧歌手")
            writer.add_songs([("old-song", "旧歌曲", "旧歌手", "旧专辑", "旧歌手")])
            saved_cursor = {"artist": 0, "album": 1, "song": 1}
            writer.progress["cursor"] = dict(saved_cursor)
            writer.commit_batch()
        finally:
            writer.close()

        class NativeSource:
            name = "navidrome"

            async def synchronize(self, _writer):
                raise httpx.HTTPStatusError(
                    "native metadata unavailable",
                    request=httpx.Request("GET", "http://navidrome/api/song"),
                    response=httpx.Response(404),
                )

        observed = {}

        async def capture_subsonic(writer, _client):
            observed.update(writer.progress["cursor"])
            raise IndexerError("stop after capturing the resume point")

        async def scan_status(_client):
            return {"lastScan": "2026-11-01T00:00:00Z", "count": 2}

        async def http_source(_client):
            return NativeSource()

        monkeypatch.setattr(index, "_scan_status", scan_status)
        monkeypatch.setattr(index, "_http_source", http_source)
        monkeypatch.setattr(index, "_fetch_subsonic", capture_subsonic)
        with pytest.raises(IndexerError, match="stop after capturing"):
            await index.refresh()

        assert observed == saved_cursor
    finally:
        index.close()


async def test_p1_8_truncated_subsonic_children_never_authorize_cleanup(tmp_path, monkeypatch):
    index = _index(tmp_path, page_size=2)
    try:
        _seed_committed_index(index)
        _force_reconcile(index)

        async def request(_client, method, **_parameters):
            if method == "getScanStatus":
                return {"scanStatus": {"lastScan": "2026-11-01T00:00:00Z", "count": 2}}
            if method == "getArtists":
                return {"artists": {"index": [{"artist": [
                    {"id": "new-artist", "name": "新歌手"},
                ]}]}}
            if method == "getArtist":
                return {"artist": {
                    "name": "新歌手", "albumCount": 2,
                    "album": [{"id": "new-album", "name": "新专辑"}],
                }}
            if method == "getAlbum":
                return {"album": {
                    "name": "新专辑", "artist": "新歌手", "songCount": 2,
                    "song": [{"id": "new-song", "title": "新歌"}],
                }}
            raise AssertionError(f"unexpected Subsonic method {method}")

        class Source:
            name = "subsonic"

            async def synchronize(self, writer):
                await index._fetch_subsonic(writer, None)

        monkeypatch.setattr(index, "_request", request)
        index._source = Source()
        try:
            await index.refresh()
        except IndexerError:
            pass

        assert "old-song" in _song_ids(index)
    finally:
        index.close()
