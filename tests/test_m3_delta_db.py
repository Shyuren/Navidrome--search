"""T-10 DB contract, using real v5 construction, leases and ID search.

New APIs are imported only inside functions. scan_delta is async and returns
Delta; apply_delta is synchronous and accepts the existing backend as writer.
Checkpoint is a JSON dict containing generation, revision, updated_at and proof.
Optional clock/sleep/on_batch and on_phase callbacks are deterministic IO seams,
not substitutes for the source, storage transaction or search implementation.
A refused/incomplete scan returns complete=False, retains the old watermark and
sets watermark['full_rebuild_required']; it never invents deletion evidence.
max_closure is an optional per-round affected-entity cap. Hard-deletion inventory
contains complete/stable, authorized libraries, source_key, matching before/after
source proofs and per-kind ID lists; a local partial page cannot supply it.
"""

import sqlite3
import time
from contextlib import closing
from dataclasses import replace
from pathlib import Path

import pytest

STAMP = "2026-12-01T12:00:00Z"
NEW = "2026-12-01T12:01:00Z"
SCHEMA = """
CREATE TABLE library(id INTEGER PRIMARY KEY,name TEXT);
CREATE TABLE artist(id TEXT PRIMARY KEY,name TEXT,library_id INTEGER,
 missing INTEGER DEFAULT 0,updated_at TEXT);
CREATE TABLE album(id TEXT PRIMARY KEY,name TEXT,artist TEXT,artist_id TEXT,
 library_id INTEGER,missing INTEGER DEFAULT 0,updated_at TEXT);
CREATE TABLE media_file(id TEXT PRIMARY KEY,title TEXT,artist TEXT,album TEXT,
 album_id TEXT,artist_id TEXT,library_id INTEGER,missing INTEGER DEFAULT 0,
 updated_at TEXT,recording_mbid TEXT,isrc TEXT,duration INTEGER);
CREATE TABLE library_artist(library_id INTEGER,artist_id TEXT);
CREATE INDEX delta_song_seek ON media_file(updated_at,id);
CREATE INDEX delta_album_seek ON album(updated_at,id);
CREATE INDEX delta_artist_seek ON artist(updated_at,id);
"""


def make_source(tmp_path, count=2):
    """Keep a WAL writer open so committed changes really live in the sidecar."""
    from app.navidrome_db_source import NavidromeDbSyncSource

    path = tmp_path / "navidrome.db"
    writer = sqlite3.connect(path)
    writer.execute("PRAGMA journal_mode=WAL")
    writer.execute("PRAGMA wal_autocheckpoint=0")
    writer.executescript(SCHEMA)
    writer.executemany("INSERT INTO library VALUES(?,?)", [(1, "A"), (2, "B")])
    writer.execute("INSERT INTO artist VALUES('ar1','周杰伦',1,0,?)", (STAMP,))
    writer.execute("INSERT INTO album VALUES('a1','旧专辑','周杰伦','ar1',1,0,?)", (STAMP,))
    writer.execute("INSERT INTO library_artist VALUES(1,'ar1')")
    writer.executemany(
        "INSERT INTO media_file VALUES(?,?,'周杰伦','旧专辑','a1','ar1',1,0,?,NULL,NULL,200000)",
        [(f"s{i:05d}", ("旧日星辰", "远山回声")[i] if i < 2 else f"旧曲{i}", STAMP)
         for i in range(count)],
    )
    writer.commit()
    return NavidromeDbSyncSource(path, batch_size=500), writer


async def build(tmp_path, source):
    from app.catalog_build import create_builder
    from app.config import Settings

    settings = Settings(navidrome_url="http://delta.test", navidrome_user="indexer",
                        navidrome_password="fixture-only",
                        navidrome_db_path=str(source.path) if hasattr(source, "path") else "",
                        index_db_path=str(tmp_path / "index.db"), sync_page_size=500)
    builder = create_builder(settings, source=source)
    manifest = await builder.build()
    with builder.backend.read_lease() as lease:
        cp = {"generation": manifest.generation_id, "revision": lease.revision,
              "updated_at": STAMP, "proof": source.source_proof()}
    return builder.backend, cp


def ids(reader, query, library=1):
    from app.catalog_models import SearchRequest

    return {h.entity_id for h in reader.search_ids(
        SearchRequest(query, library_ids=(library,), kind="song", limit=2000)).hits}


def delta_for(backend, cp, *, title="晴天", complete=True):
    from app.catalog_delta import Delta

    from app.catalog_models import SongProjection

    return Delta(source_identity=backend.source_identity, generation=cp["generation"],
                 library=(1, 2), kind="db",
                 upserts=(SongProjection("s00000", title, "周杰伦", "旧专辑", 1,
                                         album_id="a1"),), edges=(), tombstones=(),
                 watermark={**cp, "updated_at": NEW}, boundary_digest="fixture-stable",
                 complete=complete)


@pytest.mark.asyncio
async def test_wal_readonly_short_transactions_and_no_source_mutation(tmp_path, monkeypatch):
    from app.catalog_delta import scan_delta

    import app.navidrome_db_source as db_module

    source, writer = make_source(tmp_path)
    try:
        _, cp = await build(tmp_path, source)
        writer.execute("UPDATE media_file SET title='晴天',updated_at=?", (NEW,))
        writer.commit()
        assert Path(str(source.path) + "-wal").stat().st_size > 0
        original = sqlite3.connect
        opened, sql, batches = [], [], []

        def connect(database, *args, **kwargs):
            connection = original(database, *args, **kwargs)
            if str(source.path) in str(database):
                assert "mode=ro" in str(database) and "immutable" not in str(database)
                opened.append(connection)
                connection.set_trace_callback(sql.append)
            return connection

        def consume(batch):
            batches.append(batch)
            for connection in opened:
                try:
                    assert not connection.in_transaction
                    assert connection.execute("PRAGMA query_only").fetchone()[0] == 1
                except sqlite3.ProgrammingError:  # a closed short-lived connection is fine
                    pass
            # A second writer must be able to commit while processing a destination batch.
            with closing(original(source.path, timeout=0.1)) as other:
                other.execute("UPDATE library SET name=name WHERE id=1")
                other.commit()

        monkeypatch.setattr(db_module.sqlite3, "connect", connect)
        delta = await scan_delta(source, cp, time.monotonic() + 10, on_batch=consume)
        assert delta.complete and batches and opened
        assert delta.upserts[0].title == "晴天"
        forbidden = ("CREATE ", "ALTER ", "DROP ", "INSERT ", "UPDATE ", "DELETE ",
                     "WAL_CHECKPOINT", "IMMUTABLE")
        assert not any(token in statement.upper() for statement in sql for token in forbidden)
    finally:
        writer.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [500, 1000, 2001])
async def test_equal_timestamp_keyset_batches_index_plan_and_replay(tmp_path, count, monkeypatch):
    from app.catalog_delta import apply_delta, scan_delta

    import app.navidrome_db_source as db_module

    source, writer = make_source(tmp_path, count)
    try:
        backend, cp = await build(tmp_path, source)
        writer.execute("UPDATE media_file SET title='晴天' || id,updated_at=?", (NEW,))
        writer.commit()
        original = sqlite3.connect
        plans, statements, sizes = [], [], []

        def connect(database, *args, **kwargs):
            connection = original(database, *args, **kwargs)
            if str(source.path) in str(database):
                def trace(statement):
                    statements.append(statement)
                    if (statement.lstrip().upper().startswith("SELECT")
                            and "media_file" in statement and "ORDER BY" in statement.upper()):
                        plans.extend(row[3] for row in connection.execute(
                            "EXPLAIN QUERY PLAN " + statement))
                connection.set_trace_callback(trace)
            return connection

        monkeypatch.setattr(db_module.sqlite3, "connect", connect)
        delta = await scan_delta(source, cp, time.monotonic() + 10,
                                 on_batch=lambda batch: sizes.append(len(batch.songs)))
        assert delta.complete
        assert {p.song_id for p in delta.upserts if hasattr(p, "song_id")} == {
            f"s{i:05d}" for i in range(count)}
        sizes = [n for n in sizes if n]
        assert sizes and all(0 < n <= 2000 for n in sizes)
        assert all(n >= 500 for n in sizes[:-1] if n)
        assert plans and any("delta_song_seek" in p for p in plans)
        assert not any("SCAN media_file" in p for p in plans)
        assert not any("OFFSET" in s.upper() for s in statements if "media_file" in s)
        first = apply_delta(backend, delta, cp["generation"])
        second = apply_delta(backend, delta, first["generation"])
        assert second["revision"] == first["revision"]
        assert second["updated_at"] == NEW
        rescanned = await scan_delta(source, first, time.monotonic() + 10)
        assert apply_delta(backend, rescanned, first["generation"])["revision"] == first["revision"]
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_db_lookback_finds_late_projection_without_rewinding_watermark(tmp_path):
    from app.catalog_delta import apply_delta, scan_delta

    source, writer = make_source(tmp_path)
    try:
        backend, cp = await build(tmp_path, source)
        writer.execute("UPDATE media_file SET title='迟到星光',updated_at=? WHERE id='s00000'",
                       ("2026-12-01T11:59:30Z",))
        writer.commit()
        delta = await scan_delta(source, cp, time.monotonic() + 10)
        result = apply_delta(backend, delta, cp["generation"])
        assert ids(backend, "迟到星光") == {"s00000"}
        assert result["updated_at"] >= STAMP
        assert not delta.tombstones
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_data_version_is_wakeup_not_a_count_or_projection_change(tmp_path):
    from app.catalog_delta import apply_delta, scan_delta

    source, writer = make_source(tmp_path)
    try:
        backend, cp = await build(tmp_path, source)
        with source._connect() as observer:
            before = observer.execute("PRAGMA data_version").fetchone()[0]
            writer.execute("UPDATE library SET name='renamed' WHERE id=1")
            writer.commit()
            assert observer.execute("PRAGMA data_version").fetchone()[0] != before
        noop = await scan_delta(source, cp, time.monotonic() + 10)
        assert not noop.upserts and not noop.tombstones
        assert apply_delta(backend, noop, cp["generation"])["revision"] == cp["revision"]
        writer.execute("UPDATE media_file SET title='晴天',updated_at=? WHERE id='s00000'", (NEW,))
        writer.commit()
        changed = await scan_delta(source, cp, time.monotonic() + 10)
        assert any(p.song_id == "s00000" and p.title == "晴天" for p in changed.upserts
                   if hasattr(p, "song_id"))
    finally:
        writer.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", ["move", "missing", "rekey", "same_count_replace"])
async def test_scope_and_delete_evidence_without_partial_difference_deletion(tmp_path, mutation):
    from app.catalog_delta import apply_delta, probe_visible, scan_delta

    from app.catalog_models import EntityRef

    source, writer = make_source(tmp_path)
    try:
        backend, cp = await build(tmp_path, source)
        if mutation == "move":
            writer.execute("UPDATE media_file SET library_id=2,updated_at=? WHERE id='s00000'", (NEW,))
        elif mutation == "missing":
            writer.execute("UPDATE media_file SET missing=1,updated_at=? WHERE id='s00000'", (NEW,))
        elif mutation == "rekey":
            writer.execute("UPDATE media_file SET id='replacement',title='晴天',updated_at=? "
                           "WHERE id='s00000'", (NEW,))
        else:
            writer.execute("DELETE FROM media_file WHERE id='s00000'")
            writer.execute("INSERT INTO media_file VALUES('replacement','晴天','周杰伦',"
                           "'旧专辑','a1','ar1',1,0,?,NULL,NULL,200000)", (NEW,))
        writer.commit()
        delta = await scan_delta(source, cp, time.monotonic() + 10)
        next_cp = apply_delta(backend, delta, cp["generation"])
        assert "s00001" in ids(backend, "远山回声"), "untouched rows are not a local difference"
        if mutation == "move":
            assert not ids(backend, "旧日星辰", 1)
            assert ids(backend, "旧日星辰", 2) == {"s00000"}
        elif mutation == "missing":
            assert not ids(backend, "旧日星辰")
        else:
            # Absence alone in a partial scan cannot authorize a hard tombstone.
            if delta.tombstones:
                assert delta.watermark["inventory"]["complete"]
                assert delta.watermark["inventory"]["stable"]
                assert delta.watermark["inventory"]["libraries"] == [1, 2]
            assert probe_visible(backend, (EntityRef("song", "replacement"),), next_cp["revision"])
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_scan_marker_change_cancels_delete_and_keeps_watermark(tmp_path):
    from app.catalog_delta import scan_delta

    source, writer = make_source(tmp_path, 1001)
    try:
        _, cp = await build(tmp_path, source)
        writer.execute("DELETE FROM media_file WHERE id='s00000'")
        writer.execute("UPDATE media_file SET updated_at=?", (NEW,))
        writer.commit()
        def change(_batch):
            writer.execute("UPDATE album SET name='scan changed'")
            writer.commit()
        delta = await scan_delta(source, cp, time.monotonic() + 10, on_batch=change)
        assert not delta.complete and not delta.tombstones
        assert delta.watermark["updated_at"] == cp["updated_at"]
        assert delta.watermark["full_rebuild_required"]
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_closure_updates_old_new_relations_forms_aliases_fts_and_fold(tmp_path, monkeypatch):
    from app.catalog_delta import apply_delta, probe_visible, scan_delta

    from app.catalog_build import CatalogBuilder
    from app.catalog_models import EntityRef, SearchRequest
    from app.search_rank import rank_ids

    source, writer = make_source(tmp_path)
    try:
        backend, cp = await build(tmp_path, source)
        def forbidden(*args, **kwargs):
            pytest.fail("a small delta must not call full CatalogBuilder.build")
        monkeypatch.setattr(CatalogBuilder, "build", forbidden)
        writer.execute("INSERT INTO artist VALUES('ar2','林俊杰',1,0,?)", (NEW,))
        writer.execute("INSERT INTO album VALUES('a2','新专辑','林俊杰','ar2',1,0,?)", (NEW,))
        writer.execute("UPDATE media_file SET title='江南',artist='林俊杰',album='新专辑',"
                       "artist_id='ar2',album_id='a2',"
                       "recording_mbid='12345678-1234-1234-8234-123456789abc',"
                       "updated_at=?", (NEW,))
        writer.commit()
        delta = await scan_delta(source, cp, time.monotonic() + 10)
        next_cp = apply_delta(backend, delta, cp["generation"])
        assert ids(backend, "江南") == {"s00000", "s00001"}
        assert ids(backend, "jiangnan") == {"s00000", "s00001"}
        assert {hit.entity_id for hit in backend.search_ids(SearchRequest(
            "JJ Lin", library_ids=(1,), kind="artist")).hits} == {"ar2"}
        assert not ids(backend, "旧日星辰") and not ids(backend, "远山回声")
        assert not ids(backend, "旧专辑") and not ids(backend, "周杰伦")
        hits = backend.search_ids(SearchRequest("江南", library_ids=(1,), kind="song"))
        assert hits.revision == next_cp["revision"] != cp["revision"]
        refs = frozenset(EntityRef("song", s) for s in ("s00000", "s00001"))
        assert probe_visible(backend, tuple(refs), next_cp["revision"])
        ranked = rank_ids(hits, authorized_ids=refs,
                          evidence_allowed=lambda hit, evidence: evidence.library_id == 1)
        assert len(ranked.ids) == 1 and ranked.folded_count == 1
        with backend.read_lease() as lease:
            for row in lease.entities(kind="song"):
                evidence = lease.evidence(row["pk"])
                assert {e["artist_id"] for e in evidence["edges"]} == {"ar2"}
                assert evidence["forms"]
            assert lease.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_oversized_artist_closure_refuses_partial_commit(tmp_path):
    from app.catalog_delta import apply_delta, scan_delta

    source, writer = make_source(tmp_path, 3)
    try:
        backend, cp = await build(tmp_path, source)
        writer.execute("UPDATE artist SET name='改名歌手',updated_at=?", (NEW,))
        writer.commit()
        delta = await scan_delta(source, cp, time.monotonic() + 10, max_closure=2)
        assert not delta.complete
        result = apply_delta(backend, delta, cp["generation"])
        assert result["updated_at"] == STAMP and result["full_rebuild_required"]
        assert result["revision"] == cp["revision"]
        assert not ids(backend, "晴天")
    finally:
        writer.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("inventory", [None, "incomplete", "shrunk", "stable"])
async def test_hard_delete_requires_positive_stable_inventory_of_same_scope(tmp_path, inventory):
    from app.catalog_delta import apply_delta

    from app.catalog_models import EntityRef

    source, writer = make_source(tmp_path)
    try:
        backend, cp = await build(tmp_path, source)
        writer.execute("DELETE FROM media_file WHERE id='s00000'")
        writer.commit()
        stable_proof = source.source_proof()
        watermark = {**cp, "updated_at": NEW}
        if inventory:
            watermark["inventory"] = {
                "complete": inventory != "incomplete", "stable": True,
                "libraries": [1] if inventory == "shrunk" else [1, 2],
                "source_key": cp["proof"]["source_key"],
                "before": stable_proof, "after": stable_proof,
                "ids": {"song": ["s00001"], "album": ["a1"], "artist": ["ar1"]},
            }
        delta = replace(delta_for(backend, cp), upserts=(),
                        tombstones=(EntityRef("song", "s00000"),), watermark=watermark)
        result = apply_delta(backend, delta, cp["generation"])
        assert ids(backend, "远山回声") == {"s00001"}
        if inventory == "stable":
            assert not ids(backend, "旧日星辰")
            assert result["updated_at"] == NEW
        else:
            assert ids(backend, "旧日星辰") == {"s00000"}
            assert result["updated_at"] == STAMP and result["full_rebuild_required"]
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_orphan_edge_late_endpoint_converges_without_stale_artist_credit(tmp_path):
    from app.catalog_delta import apply_delta, scan_delta

    source, writer = make_source(tmp_path)
    try:
        backend, cp = await build(tmp_path, source)
        writer.execute("UPDATE media_file SET artist='后到歌手',artist_id='late',updated_at=? "
                       "WHERE id='s00000'", (NEW,))
        writer.commit()
        delta = await scan_delta(source, cp, time.monotonic() + 10)
        cp = apply_delta(backend, delta, cp["generation"])
        with backend.read_lease() as lease:
            row = next(r for r in lease.entities(kind="song") if r["upstream_id"] == "s00000")
            assert not lease.evidence(row["pk"])["edges"]
        writer.execute("INSERT INTO artist VALUES('late','后到歌手',1,0,?)",
                       ("2026-12-01T12:02:00Z",))
        writer.execute("INSERT INTO library_artist VALUES(1,'late')")
        writer.commit()
        delta = await scan_delta(source, cp, time.monotonic() + 10)
        apply_delta(backend, delta, cp["generation"])
        assert ids(backend, "后到歌手") == {"s00000"}
        with backend.read_lease() as lease:
            row = next(r for r in lease.entities(kind="song") if r["upstream_id"] == "s00000")
            assert {e["artist_id"] for e in lease.evidence(row["pk"])["edges"]} == {"late"}
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_artist_delta_memberships_use_index_or_one_bounded_scan(tmp_path, monkeypatch):
    from app.catalog_delta import scan_delta

    original = sqlite3.connect

    async def exercise(indexed):
        directory = tmp_path / ("indexed" if indexed else "unindexed")
        directory.mkdir()
        source, writer = make_source(directory)
        with closing(writer):
            artist_ids = [f"extra{i:04d}" for i in range(1000)]
            writer.executemany("INSERT INTO artist VALUES(?,'分页歌手',1,0,?)",
                               ((identity, NEW) for identity in artist_ids))
            writer.executemany("INSERT INTO library_artist VALUES(2,?)",
                               ((identity,) for identity in artist_ids))
            writer.execute("INSERT INTO library_artist VALUES(2,?)", (artist_ids[-1],))
            writer.execute("CREATE INDEX membership_library_first "
                           "ON library_artist(library_id,artist_id)")
            writer.execute("CREATE INDEX membership_partial ON library_artist(artist_id) "
                           "WHERE library_id=1")
            if indexed:
                writer.execute("CREATE INDEX membership_artist_first ON library_artist(artist_id)")
            writer.commit()

            plans = []

            def connect(database, *args, **kwargs):
                connection = original(database, *args, **kwargs)
                if str(source.path) in str(database):
                    def trace(statement):
                        if "FROM library_artist" in statement or 'FROM "library_artist"' in statement:
                            details = [row[3] for row in connection.execute(
                                "EXPLAIN QUERY PLAN " + statement)]
                            plans.append((statement, details))
                    connection.set_trace_callback(trace)
                return connection

            with monkeypatch.context() as patch:
                patch.setattr(sqlite3, "connect", connect)
                _, proof = source.delta_identity()
                batches = [batch async for batch in source.iter_delta_batches(
                    {"updated_at": STAMP}, time.monotonic() + 10,
                    clock=time.monotonic, marker=proof["scan"],
                ) if batch.artists]

            assert len(batches) == 3
            memberships = [(artist.artist_id, artist.library_id)
                           for batch in batches for artist in batch.artists]
            assert sorted(memberships) == sorted(
                [("ar1", 1)] + [(identity, library)
                               for identity in artist_ids for library in (1, 2)])
            if indexed:
                assert len(plans) == len(batches)
                assert all(any("SEARCH library_artist" in detail
                               and "membership_artist_first" in detail and "(artist_id=?)" in detail
                               for detail in details)
                           for _, details in plans), plans
            else:
                assert len(plans) == 1, [details for _, details in plans]
                statement, details = plans[0]
                assert "LIMIT" in statement.upper()
                assert any("SCAN library_artist" in detail for detail in details), details

                writer.executemany("INSERT INTO library_artist VALUES(2,?)",
                                   ((artist_ids[-1],) for _ in range(20_000)))
                writer.commit()
                checkpoint = {"updated_at": STAMP, "proof": proof}
                delta = await scan_delta(source, checkpoint, time.monotonic() + 10)
                assert not delta.complete and not delta.upserts
                assert delta.watermark["full_rebuild_required"]
                assert delta.watermark["reason"] == "unindexed_artist_memberships"
                assert delta.watermark["updated_at"] == STAMP

    await exercise(indexed=True)
    await exercise(indexed=False)
