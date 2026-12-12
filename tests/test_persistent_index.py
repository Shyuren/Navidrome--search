"""Persistence, WAL isolation, bounded writes and FTS5 regression coverage."""

import asyncio
import logging
import sqlite3
import threading
from contextlib import closing
from datetime import datetime

import httpx
import pytest

from app import indexer as module
from app.config import Settings
from app.index_db import IndexWriter
from app.indexer import IndexerError, SearchIndexer
from tests.index_helpers import seed_index
from tests.test_indexer import library as library  # noqa: PLC0414 -- expose the shared pytest fixture
from tests.test_proxy import client_for, reply, subsonic


@pytest.fixture
def index(tmp_path):
    return SearchIndexer("http://navidrome/music", "listener", "secret",
                         db_path=tmp_path / "index.db")


async def test_persisted_wal_index_is_readable_without_refresh(library, index):
    await index.refresh()
    status = index.status()
    assert status["ready"] is True
    assert status["counts"] == {"songs": 8, "artists": 2, "albums": 2}
    assert status["sync_status"] == "idle"
    assert datetime.fromisoformat(status["last_sync"]).utcoffset().total_seconds() == 0
    before = len(library["requests"])
    reopened = SearchIndexer(index.base_url, index.username, "changed-password",
                             db_path=index._database.path,
                             custom_aliases_path="/missing/aliases.json")
    await reopened.initialize()
    assert reopened.status() == status
    assert "周杰倫" in reopened.resolve_query("zjl")
    assert "Lemon" in reopened.resolve_query("柠檬")
    assert len(library["requests"]) == before
    with closing(sqlite3.connect(index._database.path)) as connection:
        assert connection.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        assert connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        for table in ("entity_fts", "entity_short_fts"):
            connection.execute(f"INSERT INTO {table}({table}, rank) VALUES('integrity-check', 1)")
        assert connection.execute("SELECT count(*) FROM songs").fetchone()[0] == 8
        assert connection.execute("SELECT count(*) FROM entities WHERE kind='artists' "
                                  "AND name='周杰倫'").fetchone()[0] == 1
        source_key = connection.execute("SELECT source_key FROM index_state").fetchone()[0]
        assert index.username not in source_key and index.password not in source_key
    assert index.password.encode() not in index._database.path.read_bytes()


@pytest.mark.parametrize(("url", "username"), [
    ("http://other/music", "listener"), ("http://navidrome/music", "other-user"),
])
async def test_other_upstream_or_index_account_cannot_reuse_stale_terms(library, index, url, username):
    await index.refresh()
    reopened = SearchIndexer(url, username, db_path=index._database.path)
    assert reopened.status()["ready"] is False
    assert reopened.status()["counts"] == {"songs": 0, "artists": 0, "albums": 0}
    assert reopened.resolve_query("qt") == ["qt"]
    assert "晴天" in index.resolve_query("qt")


async def test_new_reader_sees_committed_batches_during_refresh(library, index, monkeypatch):
    monkeypatch.setattr(module, "_WRITE_BATCH_SIZE", 1)
    await index.refresh()
    before = index.status()
    library["albums"]["a1"]["song"][0]["title"] = "新标题"
    library["gate"] = asyncio.Event()
    library["entered"] = asyncio.Event()
    task = asyncio.create_task(index.refresh())
    try:
        await asyncio.wait_for(library["entered"].wait(), 2)
        reopened = SearchIndexer(index.base_url, index.username, db_path=index._database.path)
        await reopened.initialize()
        assert reopened.status()["last_sync"] == before["last_sync"]
        assert index.status()["sync_status"] == "syncing"
        assert "晴天" in reopened.resolve_query("qingtian")
        assert "新标题" in reopened.resolve_query("xinbiaoti")
        library["gate"].set()
        await asyncio.wait_for(task, 2)
        assert "新标题" in reopened.resolve_query("xinbiaoti")
        assert reopened.resolve_query("qingtian") == ["qingtian"]
    finally:
        library["gate"].set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_failed_and_cancelled_refresh_retain_committed_batches(library, index, monkeypatch):
    monkeypatch.setattr(module, "_WRITE_BATCH_SIZE", 1)
    await index.refresh()
    before = index.status()
    library["albums"]["a1"]["song"][0]["title"] = "半成品"
    library["gate"] = asyncio.Event()
    library["entered"] = asyncio.Event()
    task = asyncio.create_task(index.refresh())
    try:
        await asyncio.wait_for(library["entered"].wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert index.status()["sync_status"] == "cancelled"
        assert index.status()["last_sync"] == before["last_sync"]
        assert "晴天" in index.resolve_query("qingtian")
        assert "半成品" in index.resolve_query("banchengpin")
        assert index._database.sync_state()["progress"] is not None
        library["gate"].set()
        library["failure"] = "api"
        with pytest.raises(IndexerError):
            await index.refresh()
        assert index.status()["sync_status"] == "failed"
        assert index.status()["counts"] == before["counts"]
        assert index.status()["last_sync"] == before["last_sync"]
        library["failure"] = None
        await index.refresh()
        assert "半成品" in index.resolve_query("banchengpin")
    finally:
        library["gate"].set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_cancel_during_worker_write_waits_before_rollback(library, index, monkeypatch):
    await index.refresh()
    before = index.status()["last_sync"]
    entered, gate = threading.Event(), threading.Event()
    original = IndexWriter.add_songs

    def delayed(writer, songs):
        entered.set()
        assert gate.wait(5)
        return original(writer, songs)

    monkeypatch.setattr(IndexWriter, "add_songs", delayed)
    task = asyncio.create_task(index.refresh())
    try:
        assert await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        gate.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert index.status()["last_sync"] == before
        assert "晴天" in index.resolve_query("qt")
        await index.refresh()  # No leaked writer or outstanding SQLite transaction.
    finally:
        gate.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize(("title", "query"), [
    ("米津玄師", "米津玄师"), ("澤野弘之", "泽野弘之"), ("沢田研二", "泽田研二"),
    ("櫻花", "樱花"), ("桜の花", "樱の花"), ("駅前", "站前"),
    ("音楽", "音乐"), ("黒い夢", "黑い梦"), ("広い世界", "广い世界"),
    ("帰り道", "归り道"), ("緑の街", "绿の街"), ("駅", "站"),
    ("音乐", "音楽"), ("音乐", "yin yue"), ("駅前", "zhanqian"),
    ("黒い夢", "黑"), ("桜の花", "の花"),
])
def test_japanese_kanji_and_short_substrings(index, title, query):
    seed_index(index, [(title, "Artist", "Album")])
    assert title in index.resolve_query(query, kind="songs")


@pytest.mark.parametrize("query", ["a", "Z", " q ", "Ａ", "　Ｚ　"])
def test_single_ascii_letter_never_opens_database(index, monkeypatch, query):
    def unavailable():
        pytest.fail("Single ASCII letters must not open SQLite")

    monkeypatch.setattr(index._database, "initialize", unavailable)
    assert index.resolve_query(query) == [query]


@pytest.mark.parametrize("query", ["a-b", 'abc" OR "def', "title:hello", "a*)"])
def test_fts_and_sql_syntax_is_always_literal(index, query):
    seed_index(index, [(f"Song {query} end", "Artist", "Album"), ("unrelated", "Artist", "Album")])
    result = index.resolve_query(query, kind="songs")
    assert f"Song {query} end" in result
    assert "unrelated" not in result


def test_fts_rank_beats_insertion_order_and_limit_is_configurable(index):
    seed_index(index, [("Lemon and many many other words", "Artist", "Album"),
                       ("Lemons", "Artist", "Album"),
                       *[(f"Lemon tune {i}", "Artist", "Album") for i in range(40)]])
    assert index.resolve_query("lemon", kind="songs")[1] == "Lemons"
    assert len(index.resolve_query("lemon", kind="songs")) == 8
    index.max_query_variants = 32
    assert len(index.resolve_query("lemon", kind="songs")) == 32


async def test_refresh_writes_are_batched_off_event_loop_and_log_progress(library, index,
                                                                       monkeypatch, caplog):
    library["albums"]["a1"]["song"] = [
        {"id": str(i), "title": f"Track {i}", "artist": "周杰倫"} for i in range(5001)
    ]
    main_thread = threading.get_ident()
    batch_sizes = []
    original = IndexWriter.add_songs

    def record(writer, songs):
        assert threading.get_ident() != main_thread
        batch_sizes.append(len(songs))
        return original(writer, songs)

    monkeypatch.setattr(IndexWriter, "add_songs", record)
    with caplog.at_level(logging.INFO, logger="app.indexer"):
        await index.refresh()
    assert max(batch_sizes) <= 500
    assert sum(batch_sizes) == 5005
    assert "sync progress: 5000 songs" in caplog.text
    assert "refreshed: 5005 songs" in caplog.text
    assert index.status()["counts"]["songs"] == 5005
    assert not hasattr(index, "_snapshot")


async def test_duplicate_song_ids_count_once(library, index):
    library["albums"]["a2"]["song"].append(library["albums"]["a1"]["song"][0])
    await index.refresh()
    assert index.status()["counts"]["songs"] == 8


async def test_missing_song_id_is_skipped_without_aborting_sync(library, index, caplog):
    await index.refresh()
    before = index.status()["last_sync"]
    del library["albums"]["a1"]["song"][0]["id"]
    with caplog.at_level(logging.WARNING, logger="app.indexer"):
        await index.refresh()
    assert index.status()["last_sync"] != before
    assert index.status()["counts"]["songs"] == 7
    assert "invalid songs skipped=1" in caplog.text


async def test_database_write_failure_keeps_last_complete_index(library, index, monkeypatch):
    await index.refresh()
    before = index.status()["last_sync"]

    def failed(writer, songs):
        raise sqlite3.OperationalError("disk is full")

    monkeypatch.setattr(IndexWriter, "add_songs", failed)
    with pytest.raises(sqlite3.OperationalError):
        await index.refresh()
    assert index.status()["last_sync"] == before
    assert "晴天" in index.resolve_query("qt")


@pytest.mark.parametrize("path", ["/readyz", "/readyz/"])
async def test_readyz_reports_reused_index_without_upstream(library, index, path):
    await index.refresh()

    def unavailable(request):
        pytest.fail("Readiness must not request upstream")

    async with client_for(unavailable, indexer=index, readyz_expose_details=True) as client:
        response = await client.get(path)
        assert response.status_code == 200
        assert response.json() == index.status()
        assert index.username not in response.text
        assert index.password not in response.text
        assert "http://" not in response.text


async def test_health_stays_responsive_during_blocking_sqlite_lookup(index, monkeypatch):
    seed_index(index, [("晴天", "周杰倫", "葉惠美")])
    entered, gate = threading.Event(), threading.Event()
    original = index.resolve_query
    main_thread = threading.get_ident()

    def delayed(term, **kwargs):
        assert threading.get_ident() != main_thread
        entered.set()
        assert gate.wait(5)
        return original(term, **kwargs)

    monkeypatch.setattr(index, "resolve_query", delayed)
    async with client_for(lambda request: reply(subsonic([])), indexer=index) as client:
        task = asyncio.create_task(client.get("/rest/search3?query=qt"))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            response = await asyncio.wait_for(client.get("/healthz"), 1)
            assert response.status_code == 200
            gate.set()
            assert (await task).status_code == 200
        finally:
            gate.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("contents", [b"not sqlite", b""])
async def test_unusable_or_uninitialized_database_keeps_liveness_local(tmp_path, contents):
    path = tmp_path / "index.db"
    path.write_bytes(contents)
    index = SearchIndexer("http://navidrome", db_path=path)
    async with client_for(lambda request: reply(b"original"), indexer=index, readyz_expose_details=True) as client:
        assert (await client.get("/healthz")).json() == {"status": "ok"}
        response = await client.get("/readyz")
        assert response.status_code == 503
        assert response.json()["ready"] is False
        assert response.json()["last_sync"] is None
        assert (await client.get("/rest/search3?query=qt")).content == b"original"


def test_persistence_and_variant_settings(monkeypatch, tmp_path):
    monkeypatch.delenv("INDEX_DB_PATH", raising=False)
    monkeypatch.delenv("MAX_QUERY_VARIANTS", raising=False)
    assert Settings.from_env().index_db_path == "/data/search_index.db"
    assert Settings.from_env().max_query_variants == 8
    monkeypatch.setenv("INDEX_DB_PATH", str(tmp_path / "local.db"))
    monkeypatch.setenv("MAX_QUERY_VARIANTS", "40")
    settings = Settings.from_env()
    assert settings.index_db_path == str(tmp_path / "local.db")
    assert settings.max_query_variants == 40


@pytest.mark.parametrize("value", ["", "  ", ":memory:"])
def test_persistence_requires_a_file_path(value):
    with pytest.raises(ValueError, match="INDEX_DB_PATH"):
        Settings(index_db_path=value)
    with pytest.raises(ValueError, match="db_path"):
        SearchIndexer("http://navidrome", db_path=value)


async def test_failed_refresh_log_does_not_include_authenticated_url(index, monkeypatch, caplog):
    attempted = asyncio.Event()
    request = httpx.Request("GET", "http://navidrome/rest/getArtists?u=listener&p=secret&t=token")
    response = httpx.Response(503, request=request)

    async def failed_refresh():
        attempted.set()
        response.raise_for_status()

    monkeypatch.setattr(index, "refresh", failed_refresh)
    with caplog.at_level(logging.WARNING, logger="app.indexer"):
        task = asyncio.create_task(index.run())
        try:
            await asyncio.wait_for(attempted.wait(), 2)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    assert "HTTPStatusError: HTTP 503" in caplog.text
    assert "listener" not in caplog.text
    assert "secret" not in caplog.text
    assert "token" not in caplog.text
