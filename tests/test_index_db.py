"""Short-index size bounds and cached SQLite reader lifecycle."""

import logging
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest

from app.index_db import _SCHEMA_VERSION, IndexDatabase, _short_terms, _short_token
from app.indexer import SearchIndexer
from tests.index_helpers import seed_index


@pytest.mark.parametrize("form", ["a", "Z", "7", "*", '"', "'", "  ", "!?", "？！"])
def test_short_index_omits_single_ascii_characters(form):
    assert _short_terms([form]) == ""


@pytest.mark.parametrize("form", ["qingtian", "love story", "lovestory", "étoile", "café", "naïve"])
def test_latin_short_terms_only_store_two_character_prefix(form):
    assert _short_terms([form]).split() == [_short_token(form[:2])]


def test_short_index_preserves_cjk_windows_and_mixed_script_prefixes():
    terms = set(_short_terms(["晴天", "晴天", "東京の夜", "hello世界"]).split())
    assert terms == {_short_token(term) for term in (
        "晴", "天", "晴天", "東", "京", "の", "夜", "東京", "京の", "の夜",
        "he", "o世", "世", "界", "世界",
    )}
    assert len(_short_terms(["a" * 10000]).split()) == 1


def test_short_fts_uses_column_details_and_prefix_search(tmp_path):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    try:
        seed_index(index, [("Qingtian", "Artist", "Album"), ("東京の夜", "Artist", "Album")])
        with closing(index._database.connect()) as connection:
            schema = connection.execute(
                "SELECT sql FROM sqlite_master WHERE name='entity_short_fts'",
            ).fetchone()[0]
            assert "detail=column" in schema
            connection.execute(
                "INSERT INTO entity_short_fts(entity_short_fts, rank) VALUES('integrity-check', 1)",
            )
        assert "Qingtian" in index.resolve_query("qi", kind="songs")
        assert index.resolve_query("ti", kind="songs") == ["ti"]
        assert "東京の夜" in index.resolve_query("の夜", kind="songs")
        assert "東京の夜" in index.resolve_query("夜", kind="songs")
    finally:
        index.close()


@pytest.mark.parametrize(("query", "title"), [
    ("k歌", "k歌之王"), ("a梦", "哆啦a梦"), ("b站", "我的b站"), ("歌k", "好歌k王"),
])
def test_short_fts_matches_mixed_ascii_cjk_boundaries(tmp_path, query, title):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    try:
        seed_index(index, [(title, "Artist", "Album")])
        assert title in index.resolve_query(query, kind="songs")
    finally:
        index.close()


@pytest.mark.parametrize("song_count", [12, 80])
def test_all_kind_exact_matches_reserve_artist_and_album_slots(tmp_path, song_count):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    # Every distinct title has the exact same zjl initials, even above the SQL
    # candidate limit; artist and album rows are deliberately inserted last.
    titles = [first + second + third
              for first in "早再最在" for second in "家间江见" for third in "来里路蓝流"]
    try:
        seed_index(index, [(title, "Other Artist", "Other Album")
                           for title in titles[:song_count]]
                   + [("晴天", "周杰伦", "紫禁楼")])
        result = index.resolve_query("zjl", kind=None)
        assert result[0] == "zjl"
        assert len(result) == index.max_query_variants
        assert "周杰伦" in result
        assert "紫禁楼" in result
        assert any(title in result for title in titles[:song_count])
    finally:
        index.close()


@pytest.mark.parametrize("kind", [None, "songs", "artists", "albums"])
@pytest.mark.parametrize("forms", [("shared",), ("shared", "other", "shared")])
@pytest.mark.parametrize("limit", [5, 16])
def test_exact_lookup_matches_previous_order_limits_and_deduplication(tmp_path, kind, forms, limit):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    try:
        seed_index(index, metadata=[(entity_kind, f"Name {i}")
                                   for i in range(12)
                                   for entity_kind in ("artists", "albums", "songs")], aliases={})
        with closing(index._database.connect()) as connection:
            entities = connection.execute("SELECT id FROM entities ORDER BY id").fetchall()
            connection.executemany("INSERT INTO entity_forms(form, entity_id) VALUES (?, ?)",
                                   [(form, entity_id) for (entity_id,) in entities
                                    for form in (("shared", "other") if entity_id % 2 else ("other",))])
            connection.commit()
            expected = []
            for exact_kind in (("artists", "albums", "songs") if kind is None else (kind,)):
                scope = " AND e.kind=?" if kind != "songs" else ""
                expected.extend(connection.execute(
                    "SELECT e.id, e.kind, e.name FROM entity_forms f "
                    "JOIN entities e ON e.id=f.entity_id "
                    f"WHERE f.form IN ({','.join('?' for _ in forms)}){scope} "
                    "GROUP BY e.id ORDER BY CASE e.kind WHEN 'songs' THEN 0 "
                    "WHEN 'artists' THEN 1 ELSE 2 END, e.id LIMIT ?",
                    (*forms, *((exact_kind,) if scope else ()), limit),
                ).fetchall())
            assert index._database._exact_matches(connection, forms, limit=limit, kind=kind) == expected
            assert index._database._exact_matches(
                connection, ("absent",), limit=limit, kind=kind,
            ) == []
    finally:
        index.close()


@pytest.mark.parametrize("kind", [None, "songs", "artists", "albums"])
def test_exact_query_plan_seeks_terms_then_entity_ids_without_temporary_trees(tmp_path, kind):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    try:
        seed_index(index, [("晴天", "周杰倫", "葉惠美")])
        with index._database._reader() as connection:
            statements = []
            connection.set_trace_callback(statements.append)
            try:
                index._database._exact_matches(connection, ("zjl", "周杰倫"), limit=32, kind=kind)
            finally:
                connection.set_trace_callback(None)
            assert statements
            for statement in statements:
                plan = [row[3] for row in connection.execute("EXPLAIN QUERY PLAN " + statement)]
                assert plan[0].startswith("SEARCH f USING PRIMARY KEY (form=?)")
                assert plan[1].startswith("SEARCH e USING INTEGER PRIMARY KEY (rowid=?)")
                assert not any("TEMP B-TREE" in step or "SCAN" in step for step in plan)
    finally:
        index.close()


def test_existing_v3_index_reopens_without_migration_or_metadata_changes(tmp_path, monkeypatch):
    path = tmp_path / "index.db"
    index = SearchIndexer("http://upstream", db_path=path)
    seed_index(index, [("晴天", "周杰倫", "葉惠美")])
    before_status = index.status()
    before_sync = index._database.sync_state()
    index.close()
    inode = path.stat().st_ino
    with closing(sqlite3.connect(path)) as connection:
        before = {table: connection.execute(f"SELECT * FROM {table}").fetchall()
                  for table in ("sqlite_master", "entities", "entity_forms", "songs", "artists",
                                "albums", "index_state", "sync_progress")}
    statements = []
    original = sqlite3.connect

    def connect(*args, **kwargs):
        connection = original(*args, **kwargs)
        connection.set_trace_callback(statements.append)
        return connection

    monkeypatch.setattr(sqlite3, "connect", connect)
    reopened = SearchIndexer("http://upstream", db_path=path)
    try:
        assert reopened.status() == before_status
        assert reopened._database.sync_state() == before_sync
        assert "周杰倫" in reopened.resolve_query("zjl")
        assert path.stat().st_ino == inode
        with closing(sqlite3.connect(path)) as connection:
            assert connection.execute("PRAGMA user_version").fetchone() == (3,)
            for table, rows in before.items():
                assert connection.execute(f"SELECT * FROM {table}").fetchall() == rows
        assert not any(statement.lstrip().upper().startswith(
            ("CREATE", "DROP", "DELETE", "INSERT", "UPDATE", "ALTER"),
        ) for statement in statements)
    finally:
        reopened.close()


def test_read_connections_reuse_cache_and_are_readonly(tmp_path, monkeypatch):
    database = IndexDatabase(tmp_path / "index #?.db", "source")
    database.initialize()
    connects = []
    original = sqlite3.connect

    def connect(*args, **kwargs):
        connects.append(kwargs)
        return original(*args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", connect)
    try:
        assert database.status()["ready"] is False
        assert database.resolve("qt", ("qt",), limit=8, kind=None) == ["qt"]
        with database._reader() as connection:
            assert connection.execute("PRAGMA query_only").fetchone() == (1,)
            assert connection.execute("PRAGMA busy_timeout").fetchone() == (15000,)
            assert connection.execute("PRAGMA cache_size").fetchone() == (-8192,)
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                connection.execute("DELETE FROM index_state")
            # URI mode=ro also protects the file if query_only is turned off.
            connection.execute("PRAGMA query_only=OFF")
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                connection.execute("DELETE FROM index_state")
        assert len(connects) == 1
        assert connects[0]["timeout"] == 15
        assert connects[0]["uri"] is True
        assert not connection.in_transaction
        with database._reader() as reused:
            assert reused is connection
    finally:
        database.close()
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connection.execute("SELECT 1")


def test_reader_failure_releases_snapshot_before_reuse(tmp_path):
    database = IndexDatabase(tmp_path / "index.db", "source")
    try:
        with (pytest.raises(RuntimeError, match="failed query"),
              database._reader() as connection):
            connection.execute("SELECT * FROM index_state").fetchall()
            raise RuntimeError("failed query")
        assert not connection.in_transaction
        assert database.status()["ready"] is False
        with database._reader() as reused:
            assert reused is connection
    finally:
        database.close()


def test_workers_reuse_independent_readers_without_serializing_queries(tmp_path):
    database = IndexDatabase(tmp_path / "index.db", "source")
    barrier = threading.Barrier(2, timeout=5)

    def read():
        with database._reader() as connection:
            barrier.wait()  # Both transactions must be able to run at once.
            assert connection.execute("SELECT count(*) FROM entities").fetchone() == (0,)
        assert database.status()["ready"] is False
        with database._reader() as reused:
            assert reused is connection
            barrier.wait()
        return connection

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(read) for _ in range(2)]
            connections = [future.result(timeout=10) for future in futures]
        assert connections[0] is not connections[1]
        assert len(database._readers) == 2
    finally:
        database.close()
    for connection in connections:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            connection.execute("SELECT 1")
    assert database._readers == []
    # Closing invalidates thread locals; reopening obtains a fresh connection.
    assert database.status()["ready"] is False
    database.close()


def test_close_waits_for_active_reader(tmp_path):
    database = IndexDatabase(tmp_path / "index.db", "source")
    entered, closing_started, gate = threading.Event(), threading.Event(), threading.Event()

    def read():
        with database._reader() as connection:
            entered.set()
            assert gate.wait(5)
            assert connection.execute("SELECT 1").fetchone() == (1,)
        return connection

    def close():
        closing_started.set()
        database.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        reader = pool.submit(read)
        try:
            assert entered.wait(5)
            closer = pool.submit(close)
            assert closing_started.wait(5)
            with pytest.raises(TimeoutError):
                closer.result(timeout=0.05)
        finally:
            gate.set()
        connection = reader.result(timeout=5)
        closer.result(timeout=5)
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connection.execute("SELECT 1")


@pytest.mark.parametrize("version", [1, 99])
def test_schema_mismatch_rebuilds_empty_database_and_removes_sidecars(tmp_path, monkeypatch,
                                                                    caplog, version):
    path = tmp_path / "index.db"
    index = SearchIndexer("http://upstream", db_path=path)
    seed_index(index, [("晴天", "周杰倫", "葉惠美")])
    assert index.status()["ready"] is True
    reader = index._database._local.reader[0]
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE old_schema_marker (value TEXT)")
        connection.execute(f"PRAGMA user_version={version}")
    removed = []
    unlink = Path.unlink

    def record_unlink(target, **kwargs):
        removed.append(target)
        return unlink(target, **kwargs)

    monkeypatch.setattr(Path, "unlink", record_unlink)
    index._database._initialized = False
    try:
        with caplog.at_level(logging.WARNING, logger="app.index_db"):
            index._database.initialize()
        assert removed == [path, Path(str(path) + "-wal"), Path(str(path) + "-shm")]
        assert f"schema version {version} does not match {_SCHEMA_VERSION}" in caplog.text
        assert "rebuilding an empty index" in caplog.text
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            reader.execute("SELECT 1")
        assert index.status()["ready"] is False
        assert index.status()["counts"] == {"songs": 0, "artists": 0, "albums": 0}
        assert index.status()["last_sync"] is None
        assert index.resolve_query("qt") == ["qt"]
        with closing(sqlite3.connect(path)) as connection:
            assert connection.execute("PRAGMA user_version").fetchone() == (_SCHEMA_VERSION,)
            assert connection.execute(
                "SELECT name FROM sqlite_master WHERE name='old_schema_marker'",
            ).fetchone() is None
        seed_index(index, [("晴天", "周杰倫", "葉惠美")])
        assert "晴天" in index.resolve_query("qt")
    finally:
        index.close()
