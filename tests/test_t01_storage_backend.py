"""Locked acceptance tests for M1 ticket T-01.

T-01 introduces a pluggable ``SearchBackend`` abstraction, SQLite ownership
protection against accidental deletion (P1 #2), and the v4 narrow-projection /
generation atomic-switch skeleton. This module pins the exact public contract
before any implementation exists: every test below is expected to be RED until
the implementation lands. Only this test file may be added; no ``app/`` code or
existing tests are modified.

The contract is split into five areas:

1. ``app.config``         -- ``search_backend`` / ``navidrome_db_path`` wiring and
                             same-file conflict protection.
2. ``app.index_db``       -- ``INDEX_DB_APPLICATION_ID`` / ``ForeignDatabaseError``
                             and foreign-database preservation.
3. ``app.catalog_models`` -- frozen narrow-projection models and their
                             ``to_dict`` / ``from_dict`` round trips.
4. ``app.search_backend`` -- ``SearchBackend`` protocol + registry factory.
5. ``app.sqlite_backend`` -- sidecar build, atomic publish, rollback, scoping.

The new modules and symbols do not exist yet, so the imports below are performed
inside each test: collection stays green while each test fails with a clear
``ImportError`` / ``AttributeError`` until the matching piece of T-01 lands.
"""

import dataclasses
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from app.config import Settings
from app.index_db import IndexDatabase


def _record_unlinks(monkeypatch):
    """Return a list that records every ``Path.unlink`` the code under test calls."""
    removed = []
    original = Path.unlink

    def record(target, *args, **kwargs):
        removed.append(target)
        return original(target, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", record)
    return removed


# ---------------------------------------------------------------------------
# 1. app.config -- search_backend / navidrome_db_path and same-file protection
# ---------------------------------------------------------------------------


def test_search_backend_defaults_to_sqlite():
    assert Settings().search_backend == "sqlite"
    assert Settings(search_backend="sqlite").search_backend == "sqlite"


def test_invalid_search_backend_is_rejected(monkeypatch):
    with pytest.raises(ValueError):
        Settings(search_backend="unknown_engine")
    monkeypatch.setenv("SEARCH_BACKEND", "unknown_engine")
    with pytest.raises(ValueError):
        Settings.from_env()


def test_search_backend_env_var_is_wired(monkeypatch):
    monkeypatch.setenv("SEARCH_BACKEND", "sqlite")
    assert Settings.from_env().search_backend == "sqlite"


def test_identical_navidrome_and_index_paths_are_rejected(tmp_path):
    shared = tmp_path / "shared.db"
    with pytest.raises(ValueError):
        Settings(index_db_path=str(shared), navidrome_db_path=str(shared))


def test_relative_and_absolute_navidrome_paths_are_rejected(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ValueError):
        Settings(index_db_path=str(tmp_path / "shared.db"), navidrome_db_path="shared.db")


def test_symlinked_navidrome_path_aliasing_index_is_rejected(tmp_path):
    target = tmp_path / "real.db"
    target.write_bytes(b"")
    link = tmp_path / "alias.db"
    link.symlink_to(target)
    with pytest.raises(ValueError):
        Settings(index_db_path=str(target), navidrome_db_path=str(link))


# ---------------------------------------------------------------------------
# 2. app.index_db -- application_id marker and foreign-database protection
# ---------------------------------------------------------------------------


def test_index_db_exports_application_id_and_foreign_error():
    from app.index_db import INDEX_DB_APPLICATION_ID, ForeignDatabaseError

    assert isinstance(INDEX_DB_APPLICATION_ID, int)
    assert INDEX_DB_APPLICATION_ID != 0
    assert issubclass(ForeignDatabaseError, RuntimeError)


def test_new_index_writes_application_id(tmp_path):
    from app.index_db import INDEX_DB_APPLICATION_ID

    database = IndexDatabase(tmp_path / "index.db", "source")
    try:
        database.initialize()
        with closing(sqlite3.connect(database.path)) as connection:
            assert connection.execute("PRAGMA application_id").fetchone()[0] == (
                INDEX_DB_APPLICATION_ID
            )
    finally:
        database.close()


def test_foreign_sqlite_with_business_table_is_never_deleted(tmp_path, monkeypatch):
    from app.index_db import ForeignDatabaseError

    path = tmp_path / "navidrome.db"
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE media_file (id INTEGER PRIMARY KEY, path TEXT NOT NULL)")
        connection.executemany(
            "INSERT INTO media_file (id, path) VALUES (?, ?)",
            [(1, "/music/one.mp3"), (2, "/music/two.flac")],
        )
        connection.execute("PRAGMA user_version=99")
        connection.commit()
    original = path.read_bytes()
    removed = _record_unlinks(monkeypatch)

    database = IndexDatabase(path, "source")
    try:
        with pytest.raises(ForeignDatabaseError):
            database.initialize()
    finally:
        database.close()

    assert removed == []
    assert path.read_bytes() == original
    with closing(sqlite3.connect(path)) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 99
        assert connection.execute("SELECT id, path FROM media_file ORDER BY id").fetchall() == [
            (1, "/music/one.mp3"),
            (2, "/music/two.flac"),
        ]


def test_foreign_sqlite_with_unknown_tables_is_not_absorbed(tmp_path, monkeypatch):
    from app.index_db import ForeignDatabaseError

    path = tmp_path / "foreign.db"
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        connection.execute("INSERT INTO users (id, name) VALUES (1, 'admin')")
        connection.commit()
    original = path.read_bytes()
    removed = _record_unlinks(monkeypatch)

    database = IndexDatabase(path, "source")
    try:
        with pytest.raises(ForeignDatabaseError):
            database.initialize()
    finally:
        database.close()

    assert removed == []
    assert path.read_bytes() == original
    with closing(sqlite3.connect(path)) as connection:
        names = {row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()}
        assert names == {"users"}


@pytest.mark.parametrize("contents", [b"plain text, not sqlite", b"\x00\x01\x02\xff\xfe binary"])
def test_non_sqlite_file_is_rejected_and_preserved(tmp_path, monkeypatch, contents):
    from app.index_db import ForeignDatabaseError

    path = tmp_path / "index.db"
    path.write_bytes(contents)
    removed = _record_unlinks(monkeypatch)

    database = IndexDatabase(path, "source")
    try:
        with pytest.raises(ForeignDatabaseError):
            database.initialize()
    finally:
        database.close()

    assert removed == []
    assert path.read_bytes() == contents


def test_legacy_v3_index_is_upgraded_in_place(tmp_path):
    from app.index_db import INDEX_DB_APPLICATION_ID

    path = tmp_path / "index.db"
    database = IndexDatabase(path, "source")
    database.initialize()
    database.close()
    # Simulate a pre-T-01 legacy index: version 3 but no application_id marker.
    with closing(sqlite3.connect(path)) as connection:
        assert connection.execute("PRAGMA user_version").fetchone() == (3,)
        connection.execute("PRAGMA application_id=0")

    reopened = IndexDatabase(path, "source")
    try:
        reopened.initialize()  # must not raise ForeignDatabaseError
        with closing(sqlite3.connect(path)) as connection:
            assert connection.execute("PRAGMA application_id").fetchone()[0] == (
                INDEX_DB_APPLICATION_ID
            )
            assert connection.execute("PRAGMA user_version").fetchone() == (3,)
    finally:
        reopened.close()


def test_legacy_v2_index_is_rebuilt_safely(tmp_path):
    from app.index_db import _SCHEMA_VERSION, INDEX_DB_APPLICATION_ID

    path = tmp_path / "index.db"
    database = IndexDatabase(path, "source")
    database.initialize()
    database.close()
    # Simulate an older system index: a known schema table set but an old version.
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("PRAGMA user_version=2")
        connection.execute("PRAGMA application_id=0")

    reopened = IndexDatabase(path, "source")
    try:
        reopened.initialize()  # safe rebuild allowed, never ForeignDatabaseError
        with closing(sqlite3.connect(path)) as connection:
            assert connection.execute("PRAGMA application_id").fetchone()[0] == (
                INDEX_DB_APPLICATION_ID
            )
            assert connection.execute("PRAGMA user_version").fetchone()[0] == _SCHEMA_VERSION
    finally:
        reopened.close()


# ---------------------------------------------------------------------------
# 3. app.catalog_models -- frozen narrow-projection models
# ---------------------------------------------------------------------------


def test_catalog_models_are_importable_and_immutable():
    from app.catalog_models import (
        AlbumProjection,
        ArtistEdge,
        ArtistProjection,
        CandidateHit,
        CandidateSet,
        GenerationManifest,
        SearchRequest,
        SongProjection,
        SourceIdentity,
    )

    models = (
        SourceIdentity,
        SongProjection,
        AlbumProjection,
        ArtistProjection,
        ArtistEdge,
        GenerationManifest,
        SearchRequest,
        CandidateHit,
        CandidateSet,
    )
    for model in models:
        assert dataclasses.is_dataclass(model), f"{model.__name__} must be a dataclass"
        assert model.__dataclass_params__.frozen, f"{model.__name__} must be frozen"


def test_song_projection_is_narrow_without_large_text_fields():
    from app.catalog_models import SongProjection

    field_names = {field.name for field in dataclasses.fields(SongProjection)}
    assert "lyrics" not in field_names
    assert "path" not in field_names


def test_source_identity_round_trips_losslessly():
    from app.catalog_models import SourceIdentity

    source = SourceIdentity(
        source_key="sha256:abc", navidrome_url="http://navidrome:4533", navidrome_user="listener",
    )
    assert SourceIdentity.from_dict(source.to_dict()) == source


def test_generation_manifest_round_trips_losslessly():
    from app.catalog_models import GenerationManifest, SourceIdentity

    manifest = GenerationManifest(
        generation_id="gen-0001",
        source_identity=SourceIdentity(source_key="sha256:abc", navidrome_url="http://navidrome"),
        verified=True,
        song_count=12,
        album_count=3,
        artist_count=4,
    )
    assert GenerationManifest.from_dict(manifest.to_dict()) == manifest


# ---------------------------------------------------------------------------
# 4. app.search_backend -- SearchBackend protocol and registry factory
# ---------------------------------------------------------------------------


def test_search_backend_exports():
    from app import search_backend

    for name in ("CatalogBuildSession", "SearchBackend", "create_search_backend",
                 "register_search_backend"):
        assert hasattr(search_backend, name), f"app.search_backend must export {name}"


def test_create_search_backend_default_returns_sqlite(tmp_path):
    from app.search_backend import create_search_backend
    from app.sqlite_backend import SQLiteSearchBackend

    settings = Settings(index_db_path=str(tmp_path / "index.db"))
    backend = create_search_backend(settings)
    assert isinstance(backend, SQLiteSearchBackend)


def test_register_and_create_custom_backend(tmp_path):
    from app.search_backend import create_search_backend, register_search_backend

    class FakeBackend:
        def __init__(self, settings):
            self.settings = settings

    register_search_backend("meilisearch", FakeBackend)
    settings = Settings(index_db_path=str(tmp_path / "index.db"))
    # Bypass config validation to exercise the registry factory in isolation.
    object.__setattr__(settings, "search_backend", "meilisearch")

    backend = create_search_backend(settings)
    assert isinstance(backend, FakeBackend)
    assert backend.settings is settings


def test_create_unregistered_backend_raises(tmp_path):
    from app.search_backend import create_search_backend

    settings = Settings(index_db_path=str(tmp_path / "index.db"))
    object.__setattr__(settings, "search_backend", "does_not_exist_backend")
    with pytest.raises(ValueError):
        create_search_backend(settings)


# ---------------------------------------------------------------------------
# 5. app.sqlite_backend -- sidecar build, atomic switch, rollback, scoping
# ---------------------------------------------------------------------------


def test_backend_starts_empty(tmp_path):
    from app.catalog_models import CandidateSet, SearchRequest
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    assert backend.active_manifest() is None
    result = backend.search_candidates(SearchRequest(query="anything"))
    assert isinstance(result, CandidateSet)
    assert result.hits == ()


def test_build_and_publish_generation(tmp_path):
    from app.catalog_models import (
        AlbumProjection,
        ArtistProjection,
        GenerationManifest,
        SongProjection,
        SourceIdentity,
    )
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    source = SourceIdentity(
        source_key="sha256:abc", navidrome_url="http://navidrome", navidrome_user="listener",
    )
    session = backend.begin_generation(source)
    session.upsert_songs([
        SongProjection(song_id="s1", title="晴天", artist="周杰伦", album="叶惠美"),
        SongProjection(song_id="s2", title="Lemon", artist="米津玄师", album="BOOTLEG"),
    ])
    session.upsert_albums([AlbumProjection(album_id="a1", name="叶惠美", artist="周杰伦")])
    session.upsert_artists([
        ArtistProjection(artist_id="ar1", name="周杰伦"),
        ArtistProjection(artist_id="ar2", name="米津玄师"),
    ])

    manifest = backend.publish_generation(session)
    assert isinstance(manifest, GenerationManifest)
    assert manifest.verified is True
    assert manifest.song_count == 2
    assert manifest.album_count == 1
    assert manifest.artist_count == 2
    assert manifest.source_identity == source
    assert backend.active_manifest() == manifest


def test_build_is_invisible_until_publish(tmp_path):
    from app.catalog_models import SearchRequest, SongProjection, SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    source = SourceIdentity(source_key="sha256:abc", navidrome_url="http://navidrome")
    session = backend.begin_generation(source)
    session.upsert_songs([SongProjection(song_id="old-1", title="Old Song")])
    backend.publish_generation(session)
    old = backend.active_manifest()

    building = backend.begin_generation(source)
    building.upsert_songs([SongProjection(song_id="new-1", title="New Song")])

    assert backend.active_manifest() == old
    assert backend.search_candidates(SearchRequest(query="Old")).generation_id == old.generation_id
    assert {h.entity_id for h in backend.search_candidates(SearchRequest(query="Old")).hits} == {
        "old-1",
    }
    assert backend.search_candidates(SearchRequest(query="New")).hits == ()


def test_restart_recovers_active_manifest(tmp_path):
    from app.catalog_models import SearchRequest, SongProjection, SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    directory = tmp_path / "generations"
    source = SourceIdentity(source_key="sha256:abc", navidrome_url="http://navidrome")
    backend = SQLiteSearchBackend(directory)
    session = backend.begin_generation(source)
    session.upsert_songs([SongProjection(song_id="s1", title="晴天", artist="周杰伦")])
    published = backend.publish_generation(session)

    reopened = SQLiteSearchBackend(directory)
    assert reopened.active_manifest() == published
    result = reopened.search_candidates(SearchRequest(query="晴天"))
    assert {h.entity_id for h in result.hits} == {"s1"}


def test_generation_files_write_application_id(tmp_path):
    from app.catalog_models import SongProjection, SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    from app.index_db import INDEX_DB_APPLICATION_ID

    directory = tmp_path / "generations"
    backend = SQLiteSearchBackend(directory)
    session = backend.begin_generation(SourceIdentity(source_key="abc", navidrome_url="http://n"))
    session.upsert_songs([SongProjection(song_id="s1", title="晴天")])
    backend.publish_generation(session)

    sqlite_files = []
    for path in directory.rglob("*"):
        if not path.is_file():
            continue
        try:
            with closing(sqlite3.connect(path)) as connection:
                application_id = connection.execute("PRAGMA application_id").fetchone()[0]
        except sqlite3.DatabaseError:
            continue
        sqlite_files.append(application_id)
    assert sqlite_files, "no generation SQLite files found"
    assert all(application_id == INDEX_DB_APPLICATION_ID for application_id in sqlite_files)


def test_abort_cleans_up_without_affecting_active(tmp_path):
    from app.catalog_models import SearchRequest, SongProjection, SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    directory = tmp_path / "generations"
    backend = SQLiteSearchBackend(directory)
    source = SourceIdentity(source_key="abc", navidrome_url="http://navidrome")
    session = backend.begin_generation(source)
    session.upsert_songs([SongProjection(song_id="old-1", title="Old Song")])
    published = backend.publish_generation(session)
    before = {p.resolve() for p in directory.rglob("*") if p.is_file()}

    building = backend.begin_generation(source)
    building.upsert_songs([SongProjection(song_id="new-1", title="New Song")])
    building.abort()

    assert {p.resolve() for p in directory.rglob("*") if p.is_file()} == before
    assert backend.active_manifest() == published
    assert backend.search_candidates(SearchRequest(query="New")).hits == ()


def test_corrupt_generation_is_rejected_on_publish(tmp_path):
    from app.catalog_models import SearchRequest, SongProjection, SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    directory = tmp_path / "generations"
    backend = SQLiteSearchBackend(directory)
    source = SourceIdentity(source_key="abc", navidrome_url="http://navidrome")
    session = backend.begin_generation(source)
    session.upsert_songs([SongProjection(song_id="old-1", title="Old Song")])
    published = backend.publish_generation(session)
    before = {p.resolve() for p in directory.rglob("*") if p.is_file()}

    building = backend.begin_generation(source)
    building.upsert_songs([SongProjection(song_id="new-1", title="New Song")])
    new_files = [p for p in directory.rglob("*") if p.is_file() and p.resolve() not in before]
    assert new_files, "the in-progress generation must materialize its own files"
    for path in new_files:
        path.write_bytes(b"corrupted generation payload")

    # Corruption must be rejected on publish; the old active generation keeps serving.
    with pytest.raises((sqlite3.DatabaseError, RuntimeError, ValueError)):
        backend.publish_generation(building)
    assert backend.active_manifest() == published
    assert backend.search_candidates(SearchRequest(query="New")).hits == ()


def test_rollback_keeps_previous_and_cleans_oldest(tmp_path):
    from app.catalog_models import SearchRequest, SongProjection, SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    directory = tmp_path / "generations"
    backend = SQLiteSearchBackend(directory)
    source = SourceIdentity(source_key="abc", navidrome_url="http://navidrome")
    manifests = []
    for index in range(3):
        session = backend.begin_generation(source)
        session.upsert_songs([SongProjection(song_id=f"song-{index}", title=f"Title {index}")])
        manifests.append(backend.publish_generation(session))
    gen1, gen2, gen3 = manifests

    assert backend.active_manifest().generation_id == gen3.generation_id
    # Bounded storage: only the active generation and the rollback target remain.
    assert len([p for p in directory.iterdir() if p.is_dir()]) == 2

    rolled_back = backend.rollback_generation()
    assert rolled_back.generation_id == gen2.generation_id
    assert backend.active_manifest().generation_id == gen2.generation_id
    assert {h.entity_id for h in backend.search_candidates(SearchRequest(query="Title 1")).hits} == {
        "song-1",
    }
    assert backend.search_candidates(SearchRequest(query="Title 2")).hits == ()
    assert gen1.generation_id not in {p.name for p in directory.rglob("*")}


def test_library_scoping_is_strict(tmp_path):
    from app.catalog_models import SearchRequest, SongProjection, SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    session = backend.begin_generation(SourceIdentity(source_key="abc", navidrome_url="http://n"))
    session.upsert_songs([
        SongProjection(song_id="lib1-song", title="晴天", library_id=1),
        SongProjection(song_id="lib2-song", title="晴天", library_id=2),
    ])
    backend.publish_generation(session)

    scoped = backend.search_candidates(SearchRequest(query="晴天", library_ids=(1,)))
    assert scoped.hits
    assert {h.entity_id for h in scoped.hits} == {"lib1-song"}
    assert all(h.library_id == 1 for h in scoped.hits)


def test_empty_library_ids_returns_empty_candidate_set(tmp_path):
    from app.catalog_models import CandidateSet, SearchRequest, SongProjection, SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    session = backend.begin_generation(SourceIdentity(source_key="abc", navidrome_url="http://n"))
    session.upsert_songs([SongProjection(song_id="s1", title="晴天", library_id=1)])
    published = backend.publish_generation(session)

    result = backend.search_candidates(SearchRequest(query="晴天", library_ids=()))
    assert isinstance(result, CandidateSet)
    assert result.hits == ()
    assert result.generation_id == published.generation_id


def test_missing_and_deleted_entities_are_excluded(tmp_path):
    from app.catalog_models import SearchRequest, SongProjection, SourceIdentity
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    session = backend.begin_generation(SourceIdentity(source_key="abc", navidrome_url="http://n"))
    session.upsert_songs([
        SongProjection(song_id="gone-1", title="Gone Song"),
        SongProjection(song_id="gone-2", title="Missing Song", missing=True),
        SongProjection(song_id="live-1", title="Live Song"),
    ])
    backend.publish_generation(session)
    backend.mark_deleted("song", "gone-1")

    result = backend.search_candidates(SearchRequest(query="Song"))
    assert {h.entity_id for h in result.hits} == {"live-1"}


def test_search_matches_song_title_artist_and_album_names(tmp_path):
    from app.catalog_models import (
        AlbumProjection,
        ArtistProjection,
        SearchRequest,
        SongProjection,
        SourceIdentity,
    )
    from app.sqlite_backend import SQLiteSearchBackend

    backend = SQLiteSearchBackend(tmp_path / "generations")
    session = backend.begin_generation(SourceIdentity(source_key="abc", navidrome_url="http://n"))
    session.upsert_artists([ArtistProjection(artist_id="ar1", name="周杰伦")])
    session.upsert_albums([AlbumProjection(album_id="al1", name="叶惠美", artist="周杰伦")])
    session.upsert_songs([SongProjection(song_id="s1", title="晴天", artist="周杰伦", album="叶惠美")])
    published = backend.publish_generation(session)

    assert {h.entity_id for h in backend.search_candidates(SearchRequest(query="晴天")).hits} == {
        "s1",
    }
    assert {h.entity_id for h in backend.search_candidates(SearchRequest(query="周杰伦")).hits} == {
        "ar1",
    }
    assert {h.entity_id for h in backend.search_candidates(SearchRequest(query="叶惠美")).hits} == {
        "al1",
    }
    # Substring match on the artist name hits the artist entity id.
    assert {h.entity_id for h in backend.search_candidates(SearchRequest(query="杰")).hits} == {
        "ar1",
    }
    assert backend.search_candidates(SearchRequest(query="晴天")).generation_id == (
        published.generation_id
    )
