"""M2 T-05 locked acceptance: bounded ID recall against real T-04 v5 catalogs.

No new implementation symbol is imported during collection. The fixture uses
CatalogBuilder, reconciliation, verification and atomic publication, not hand-made
SQL rows. Run ``validate_fixture`` separately before accepting the missing-import
RED baseline; otherwise an absent T-05 module could conceal a broken fixture.

Small public additions pinned here: QueryBudget(clock=..., cancel_event=...,
soft_ms=60, hard_ms=100), backend.search_ids(SearchRequest, budget=...), and the
records from engineering plan sections 3.1-3.4. Clocks return monotonic seconds.
Evidence uses span/term/route/match_type/field/role/relation_id/library_id.
RankedSet's narrow result is ids: tuple[EntityRef, ...], folded_count, elapsed_ms.
SQL instrumentation subclasses connections/cursors; sqlite3.Connection itself
is never monkeypatched. All SQL, including injected work, runs in the real VM.
"""

import asyncio
import json
import sqlite3
import threading
from collections import Counter
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path

import pytest


@dataclass
class Clock:
    now: float = 0.0

    def __call__(self):
        return self.now


def budget_for(clock=None, cancel_event=None, **kwargs):
    from app.query_work import QueryBudget

    return QueryBudget(clock=clock or Clock(), cancel_event=cancel_event or threading.Event(),
                       **kwargs)


def search(backend, query, **kwargs):
    from app.catalog_models import SearchRequest

    budget = kwargs.pop("budget", None) or budget_for()
    return backend.search_ids(SearchRequest(query, **kwargs), budget=budget)


def keys(candidates):
    return tuple((hit.kind, hit.entity_id) for hit in candidates.hits)


def song_ids(candidates):
    return {hit.entity_id for hit in candidates.hits if hit.kind == "song"}


def build_catalog(root, *, crowded=False):
    """A complete, source-proven snapshot with real IDs and deliberately absent edges."""
    from app.catalog_build import create_builder
    from app.catalog_models import (
        AlbumProjection,
        ArtistEdge,
        ArtistProjection,
        SongProjection,
        SourceIdentity,
    )
    from app.catalog_schema import NORMALIZER_VERSION
    from app.config import Settings
    from app.sync_sources import SyncBatch, SyncCapabilities

    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    artists = [
        ArtistProjection("jay", "周杰伦", library_id=1),
        ArtistProjection("jay", "周杰伦", library_id=2),
        ArtistProjection("jay-en", "Jay Chou", library_id=1),
        ArtistProjection("internal", "Michael Jay", library_id=1),
        ArtistProjection("utada", "宇多田ヒカル", library_id=1),
        ArtistProjection("taylor", "Taylor Swift", library_id=1),
        ArtistProjection("other", "另一位歌手", library_id=1),
        ArtistProjection("homophone", "周结伦", library_id=1),
        ArtistProjection("weak-a", "同名歌手", library_id=1),
        ArtistProjection("weak-b", "同名歌手", library_id=1),
    ]
    albums = [
        AlbumProjection("nov", "十一月的萧邦", "周杰伦", 1,
                        album_type="album", completeness="complete", total_tracks=12),
        AlbumProjection("primary", "叶惠美", "周杰伦", 1,
                        release_date="2003-07-31", album_type="album",
                        completeness="complete", total_tracks=11),
        AlbumProjection("reissue", "晴天精选", "周杰伦", 1,
                        album_type="compilation", completeness="unknown"),
        AlbumProjection("concert", "演唱会", "周杰伦", 1, album_type="live"),
        AlbumProjection("first", "First Love", "宇多田ヒカル", 1),
    ]
    recording = "12345678-1234-4234-8234-123456789abc"
    isrc = "TWAAA0300001"

    def song(identifier, title="晴天", *, artist="周杰伦", library=1,
             album_id=None, tags=(), duration=240000, mbid=None, code=None, **extra):
        return SongProjection(identifier, title, artist=artist, library_id=library,
                              album_id=album_id, version_tags=tags, duration_ms=duration,
                              recording_mbid=mbid, isrc=code, **extra)

    songs = [
        song("main", album_id="primary", mbid=recording, code=isrc),
        song("copy", album_id="reissue", duration=244000, mbid=recording, code=isrc),
        song("too-long", duration=245001, mbid=recording, code=isrc),
        song("conflict-isrc", mbid=recording, code="TWAAA0300002"),
        song("conflict-mbid", mbid="22345678-1234-4234-8234-123456789abc", code=isrc),
        song("no-id-a"), song("no-id-b"),
        song("other-artist", artist="另一位歌手", mbid=recording, code=isrc),
        song("other-title", "夜曲", mbid=recording, code=isrc),
        song("isrc-a", "孤独的旋律", code="TWAAA0300003"),
        song("isrc-b", "孤独的旋律", duration=242000, code="TWAAA0300003"),
        song("isrc-too-long", "孤独的旋律", duration=245001, code="TWAAA0300003"),
        song("invalid-a", "无效标识", mbid="bad-mbid", code="bad-isrc"),
        song("invalid-b", "无效标识", mbid="bad-mbid", code="bad-isrc"),
        song("hidden", library=2), song("missing", missing=True), song("deleted"),
        song("unknown-library", library=None),
        song("a-unknown", "未知原唱", duration=None, year=None),
        song("z-early", "未知原唱", duration=None, year=1900),
        song("nocturne", "夜曲", album_id="nov"),
        # Copied display text does not prove an artist relationship.
        song("no-edge", "晴天", album_id=None),
        song("first-love", "First Love", artist="宇多田ヒカル", album_id="first"),
        song("supermarket", "24hr Supermarket", album_id="nov"),
        song("rare", "青花瓷的秘密花园"),
        song("one-char", "青"), song("frequent", "清田"),
        song("literal", "晴天 OR 夜曲"),
        song("direction-target", "长尾专用曲名"),
    ]
    for version in ("live", "instrumental", "karaoke", "cover", "remix"):
        songs.append(song(version, tags=(version,), mbid=recording, code=isrc,
                          artist="另一位歌手" if version == "cover" else "周杰伦",
                          album_id="concert" if version == "live" else None))
    for role in ("main", "featured", "album-artist", "writer"):
        songs.append(song(f"role-{role}", "角色测试"))
    # Many different IDs share the common two-character homophone. A single
    # 清田 anchor must not consume the popular 晴天 artist's whole discography.
    songs.extend(song(f"homophone-common-{n:02}", "清田") for n in range(40))
    if crowded:
        songs.extend(song(f"bulk-{n:04}", f"天热门歌曲{n:04}") for n in range(650))
        albums.extend(AlbumProjection(f"bulk-album-{n:03}", f"天专辑{n:03}",
                                      library_id=1) for n in range(65))
        artists.extend(ArtistProjection(f"bulk-artist-{n:03}", f"天艺人{n:03}",
                                        library_id=1) for n in range(65))
        songs.append(song("exact-common", "天"))

    edges = []
    for item in songs:
        if item.song_id in {"no-edge", "unknown-library"}:
            continue
        artist_id = ("utada" if item.song_id == "first-love" else
                     "other" if item.artist == "另一位歌手" else "jay")
        role = item.song_id.removeprefix("role-") if item.song_id.startswith("role-") else "main"
        if item.song_id == "supermarket":
            role = "writer"
        edges.append(ArtistEdge(artist_id, item.song_id, "song", role, item.library_id))
    edges.extend(ArtistEdge("jay", item.album_id, "album", "main", 1)
                 for item in albums if item.artist == "周杰伦")
    aliases = root / "aliases.json"
    aliases.write_text(json.dumps({
        "artists": {"周杰伦": ["周董"], "Taylor Swift": ["泰勒斯威夫特", "泰勒姐姐"],
                    "宇多田ヒカル": ["宇多田光"], "同名歌手": ["弱歧义别名"]},
        "song_queries": {"审核长尾触发": ["长尾专用曲名"]},
    }, ensure_ascii=False), encoding="utf-8")
    batch = SyncBatch(songs=tuple(songs), albums=tuple(albums), artists=tuple(artists),
                      artist_edges=tuple(edges), complete=True)
    counts = {"song": len(songs), "album": len(albums),
              "artist": len({item.artist_id for item in artists})}

    class Source:
        async def probe_identity(self):
            return SourceIdentity("t05-fixture"), SyncCapabilities(
                library_artist=True, album_enumeration=True, artist_enumeration=True)

        def source_proof(self):
            return {"source_key": "t05-fixture", "libraries": [1, 2], "schema": "t05-v5",
                    "normalizer": NORMALIZER_VERSION, "scan": "stable-fixture",
                    "counts": counts}

        async def iter_full_batches(self, checkpoint=None):
            yield batch

    settings = Settings(index_db_path=str(root / "index.db"),
                        navidrome_url="http://t05.invalid", navidrome_user="fixture",
                        custom_aliases_path=str(aliases))
    builder = create_builder(settings, source=Source())
    manifest = asyncio.run(builder.build())
    backend = builder.backend
    backend.mark_deleted("song", "deleted")
    validate_fixture(backend, expected_counts=counts)
    assert manifest.verified
    return backend


def validate_fixture(backend, *, expected_counts=None):
    """Executable baseline self-check: no search_recall/search_rank imports here."""
    from app.catalog_models import CandidateSet, SearchRequest

    manifest = backend.active_manifest()
    assert manifest and manifest.verified
    database = next(path for path in backend.directory.rglob("catalog.db")
                    if manifest.generation_id in path.parts)
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as connection:
        assert connection.execute("PRAGMA user_version").fetchone() == (5,)
        assert connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        counts = dict(connection.execute("SELECT kind,count(*) FROM catalog_entity GROUP BY kind"))
        if expected_counts is not None:
            assert counts == expected_counts
        assert connection.execute("SELECT count(*) FROM lexeme_form").fetchone()[0] > 100
        assert connection.execute("SELECT count(*) FROM alias_target").fetchone()[0] > 0
        assert connection.execute("SELECT count(*) FROM alias_pending WHERE form=?",
                                  ("弱歧义别名",)).fetchone()[0] > 0
        assert connection.execute("""SELECT count(*) FROM artist_edge r
            JOIN catalog_entity e ON e.pk=r.entity_pk WHERE e.upstream_id='no-edge'"""
                                  ).fetchone() == (0,)
        assert connection.execute("""SELECT library_id FROM entity_library l
            JOIN catalog_entity e ON e.pk=l.entity_pk
            WHERE e.kind='artist' AND e.upstream_id='jay' ORDER BY library_id"""
                                  ).fetchall() == [(1,), (2,)]
        assert connection.execute("SELECT DISTINCT role FROM artist_edge").fetchall()
        forms = {row[0] for row in connection.execute("SELECT form_type FROM lexeme_form")}
        assert {"original", "pinyin", "initials", "alias"} <= forms
    old = backend.search_candidates(SearchRequest("晴天", (1,), 50, 50, "song"))
    assert isinstance(old, CandidateSet) and "main" in song_ids(old)
    assert not {"missing", "deleted", "hidden", "unknown-library"} & song_ids(old)
    return counts


@pytest.fixture
def catalog(tmp_path):
    return build_catalog(tmp_path / "catalog")


@dataclass
class SQLTrace:
    statements: list = field(default_factory=list)
    forms: set = field(default_factory=set)
    handlers: list = field(default_factory=list)
    cleared: set = field(default_factory=set)
    closed: set = field(default_factory=set)
    open_cursors: set = field(default_factory=set)
    cursor_owners: dict = field(default_factory=dict)
    connections: dict = field(default_factory=dict)
    interrupts: list = field(default_factory=list)
    vm_calls: int = 0


def trace_sql(monkeypatch, *, clock=None, cancel=None, interrupt=False):
    """Observe rows actually fetched, not just retained; optional real VM interrupt."""
    trace = SQLTrace()
    connect = sqlite3.connect

    class Cursor(sqlite3.Cursor):
        def execute(self, sql, parameters=()):
            trace.statements.append((sql, parameters))
            trace.open_cursors.add(id(self))
            trace.cursor_owners[id(self)] = id(self.connection)
            if (interrupt and self.connection.armed and not trace.interrupts
                    and sql.lstrip().upper().startswith("SELECT")
                    and any(table in sql.lower() for table in ("lexeme", "catalog_entity"))):
                try:
                    # 500 VM instructions must be reached well before this finishes.
                    sqlite3.Cursor.execute(self, """WITH RECURSIVE n(x) AS
                        (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<1000000)
                        SELECT sum(x) FROM n""")
                except sqlite3.OperationalError as exc:
                    trace.interrupts.append(exc.sqlite_errorcode)
                    raise
                pytest.fail("real SQLite progress handler failed to interrupt the VM")
            return super().execute(sql, parameters)

        def observed(self, row):
            if row is not None and self.description:
                columns = [item[0] for item in self.description]
                if "form" in columns:
                    trace.forms.add(row[columns.index("form")])
            return row

        def fetchone(self):
            return self.observed(super().fetchone())

        def fetchmany(self, size=None):
            rows = super().fetchmany() if size is None else super().fetchmany(size)
            return [self.observed(row) for row in rows]

        def fetchall(self):
            return [self.observed(row) for row in super().fetchall()]

        def __next__(self):
            return self.observed(super().__next__())

        def close(self):
            trace.open_cursors.discard(id(self))
            return super().close()

        def __del__(self):
            trace.open_cursors.discard(id(self))

    class Connection(sqlite3.Connection):
        armed = False

        def cursor(self, factory=Cursor):
            return super().cursor(factory)

        def execute(self, sql, parameters=()):
            return self.cursor().execute(sql, parameters)

        def set_progress_handler(self, callback, n=0):
            self.armed = callback is not None
            if callback is None:
                trace.cleared.add(id(self))
                return super().set_progress_handler(None, 0)
            trace.handlers.append((id(self), n))

            def progress():
                trace.vm_calls += 1
                if interrupt:
                    clock.now = 0.100
                    if cancel is not None:
                        cancel.set()
                return callback()

            return super().set_progress_handler(progress, n)

        def close(self):
            trace.closed.add(id(self))
            return super().close()

    def observed_connect(*args, **kwargs):
        kwargs["factory"] = Connection
        connection = connect(*args, **kwargs)
        trace.connections[id(connection)] = connection
        return connection

    monkeypatch.setattr(sqlite3, "connect", observed_connect)
    return trace


def test_search_ids_preserves_v4_contract_and_scopes(catalog, tmp_path):
    from app.catalog_models import CandidateSet, SearchRequest, SourceIdentity, StaticFilters
    from app.search_backend import SearchBackend
    from app.sqlite_backend import SQLiteSearchBackend

    assert callable(SearchBackend.search_ids)
    old_request = SearchRequest("晴天", (1,), 50, 20, "song")
    assert isinstance(old_request.static_filters, StaticFilters)
    assert old_request.restrict_ids is None
    old = catalog.search_candidates(old_request)
    result = catalog.search_ids(old_request, budget=budget_for())
    assert isinstance(result, CandidateSet)
    assert set(keys(old)) <= set(keys(result))
    assert result.generation_id == old.generation_id and result.revision
    assert not {"missing", "deleted", "hidden", "unknown-library"} & song_ids(result)
    assert "hidden" in song_ids(search(catalog, "晴天", library_ids=None, kind="song"))
    assert "hidden" in song_ids(search(catalog, "晴天", library_ids=(2,), kind="song"))
    for libraries in ((1,), (2,)):
        assert ("artist", "jay") in keys(search(catalog, "周杰伦", library_ids=libraries,
                                               kind="artist"))
    for kwargs in ({"library_ids": ()}, {"kind": "song", "restrict_ids": frozenset()},
                   {"limit": 0}, {"limit_per_kind": 0}):
        empty = search(catalog, "晴天", **kwargs)
        assert empty.hits == ()
        assert empty.generation_id == old.generation_id and empty.revision
        assert not empty.truncated and empty.stop_reason == "complete"
    restricted = search(catalog, "晴天", kind="song", restrict_ids=frozenset({"main"}))
    assert keys(restricted) == (("song", "main"),)
    for query in ("没有任何对应词项987654321", ""):
        empty = search(catalog, query)
        assert empty.hits == () and empty.generation_id == old.generation_id and empty.revision
        assert not empty.truncated and empty.stop_reason == "complete"
    for kwargs in ({"kind": "songs"}, {"limit": "5"}, {"limit": True},
                   {"library_ids": ("1",)}, {"restrict_ids": frozenset({"main"})},
                   {"kind": "song", "restrict_ids": {"main"}}, {"static_filters": {}}):
        with pytest.raises((TypeError, ValueError)):
            search(catalog, "晴天", **kwargs)
    for invalid in (None, 42, [], b"qt"):
        with pytest.raises((TypeError, ValueError)):
            search(catalog, invalid)
    for milliseconds in (0, -1):
        exhausted = search(catalog, "晴天", budget=budget_for(hard_ms=milliseconds))
        assert not exhausted.hits and exhausted.truncated and exhausted.stop_reason == "hard"
    unavailable = SQLiteSearchBackend(tmp_path / "empty", SourceIdentity("empty"))
    empty = search(unavailable, "晴天")
    assert empty.hits == () and empty.generation_id is None and empty.stop_reason == "unavailable"


@pytest.mark.parametrize(("query", "kind", "expected"), [
    ("晴天", "song", "main"), ("周傑倫", "artist", "jay"),
    ("泰勒姐姐", "artist", "taylor"), ("jay", "artist", "jay-en"),
    ("十一月的萧邦 夜曲", "song", "nocturne"),
    ("夜曲 十一月的萧邦", "song", "nocturne"),
    ("十一月的蕭邦 夜曲", "song", "nocturne"),
    ('"十一月的萧邦" "夜曲"', "song", "nocturne"),
    ("zjl qt", "song", "main"), ("qingtian", "song", "main"),
    ("qt", "song", "main"), ("zhoujie伦", "artist", "jay"),
    ("zoujielun", "artist", "jay"), ("周结伦 晴天", "song", "main"),
    ("晴夭", "song", "main"), ("青花瓷的秘蜜花圆", "song", "rare"),
    ("泰勒斯威夫特", "artist", "taylor"),
    ("宇多田光 First Love", "song", "first-love"),
    ("审核长尾触发", "song", "direction-target"),
])
def test_five_routes_cover_evidence_and_require_real_edges(catalog, query, kind, expected):
    from app import search_recall

    assert search_recall is not None
    result = search(catalog, query, kind=kind, library_ids=(1,), limit=300)
    assert (kind, expected) in keys(result)
    hit = next(hit for hit in result.hits if hit.entity_id == expected)
    assert isinstance(hit.evidence, tuple) and hit.evidence
    for evidence in hit.evidence:
        assert evidence.span is not None and evidence.term and evidence.route
        assert evidence.match_type and evidence.field
        assert hasattr(evidence, "role") and hasattr(evidence, "relation_id")
        assert evidence.library_id == 1
    if query in {"zjl qt", "周结伦 晴天"}:
        assert "no-edge" not in song_ids(result)
        assert any(e.relation_id and e.role == "main" for e in hit.evidence)
    if "十一月" in query:
        assert "other-title" not in song_ids(result)  # Same title, wrong album.
        assert any(e.relation_id for e in hit.evidence)
    if query == "jay":
        order = [item.entity_id for item in result.hits]
        assert order.index("jay-en") < order.index("internal")
    if query == "泰勒姐姐":
        assert any(e.match_type == "alias" for e in hit.evidence)
        ambiguous = search(catalog, "周董", kind="artist", library_ids=(1,))
        assert {("artist", "jay"), ("artist", "jay-en")}.isdisjoint(keys(ambiguous))
        with catalog.read_lease() as lease:
            assert lease.connection.execute(
                "SELECT reason FROM alias_pending WHERE kind=? AND form=?",
                ("artist", "周董"),
            ).fetchall() == [("ambiguous",)]


def test_weak_single_anchor_and_directional_aliases(catalog, monkeypatch):
    from app import search_recall
    from app.ai_aliases import AIAliases
    from app.query_aliases import QueryAliases

    def forbidden_ai(*args, **kwargs):
        pytest.fail("synchronous native recall invoked the legacy expansion/AI path")

    monkeypatch.setattr(QueryAliases, "expand", forbidden_ai)
    monkeypatch.setattr(AIAliases, "expand", forbidden_ai)
    monkeypatch.setattr(AIAliases, "_lookup", forbidden_ai)
    assert search_recall is not None
    assert "one-char" in song_ids(search(catalog, "青", kind="song"))
    assert "one-char" not in song_ids(search(catalog, "清", kind="song"))
    # 清田 and 晴天 are common homophones; no naked high-frequency substitution.
    assert "main" not in song_ids(search(catalog, "清田", kind="song"))
    assert "weak-a" not in {hit.entity_id for hit in search(
        catalog, "弱歧义别名", kind="artist").hits}
    assert "direction-target" in song_ids(search(catalog, "审核长尾触发", kind="song"))
    reverse = search(catalog, "长尾专用曲名", kind="song")
    assert all(hit.name != "审核长尾触发" for hit in reverse.hits)
    exact = search(catalog, "周结伦", kind="artist")
    assert exact.hits[0].entity_id == "homophone"
    # At most one controlled fuzzy syllable, never a chain of z/zh and n/l edits.
    assert ("artist", "jay") not in keys(search(catalog, "zoujielung", kind="artist"))
    assert "rare" not in song_ids(search(catalog, "红花瓶的秘蜜花圆", kind="song"))


@pytest.mark.parametrize("query", ['"', '"晴天" OR *', "晴天' OR 1=1 --",
                                   "NEAR(晴天 夜曲, 2)", 'ZZ_T05_BIND" OR *'])
def test_public_query_is_bound_and_fts_operators_are_data(catalog, monkeypatch, query):
    from app import search_recall

    trace = trace_sql(monkeypatch)
    assert search_recall is not None
    result = search(catalog, query, kind="song", library_ids=(1,))
    assert len(result.hits) <= 300 and "hidden" not in song_ids(result)
    assert trace.statements
    assert not any(query in sql for sql, _ in trace.statements if len(query) > 1)
    assert all("ZZ_T05_BIND" not in sql for sql, _ in trace.statements)
    # Injection must neither widen the result to all records nor damage the index.
    assert len(result.hits) < catalog.active_manifest().song_count - 4
    assert "main" in song_ids(search(catalog, "晴天", kind="song", library_ids=(1,)))


def test_frequent_terms_do_not_exhaust_other_groups(tmp_path, monkeypatch):
    from app import search_recall

    backend = build_catalog(tmp_path / "crowded", crowded=True)
    trace = trace_sql(monkeypatch)
    assert search_recall is not None
    first = search(backend, "天", library_ids=(1,), limit=10000)
    assert len(keys(first)) == len(set(keys(first))) <= 300
    counts = Counter(hit.kind for hit in first.hits)
    assert all(counts[kind] >= 30 for kind in ("song", "album", "artist"))
    assert first.truncated and first.stop_reason == "cap"
    # Rows read from the VM count too: reading all forms then slicing in Python fails.
    assert 0 < len(trace.forms) <= 512
    assert keys(search(backend, "天", library_ids=(1,), limit=10000)) == keys(first)
    capped = search(backend, "天", library_ids=(1,), limit=300, limit_per_kind=7)
    assert all(value <= 7 for value in Counter(hit.kind for hit in capped.hits).values())
    assert capped.truncated and capped.stop_reason == "cap"
    artist_only = search(backend, "周杰伦", kind="song", library_ids=(1,), limit=300)
    assert 0 < len(artist_only.hits) <= 30  # No second anchor: only representatives.


@pytest.mark.parametrize("milliseconds", [59, 60, 99, 100])
def test_soft_cutoff_and_hard_interrupt_release_the_reader(catalog, milliseconds):
    from app import search_recall

    assert search_recall is not None
    clock = Clock()
    budget = budget_for(clock)
    clock.now = milliseconds / 1000
    result = search(catalog, "晴天", kind="song", library_ids=(1,), budget=budget)
    if milliseconds == 100:
        assert result.hits == () and result.truncated and result.stop_reason == "hard"
    else:
        assert "main" in song_ids(result)
        if milliseconds >= 60:
            assert result.truncated and result.stop_reason == "soft"
            assert all(e.route not in {"typo", "homophone", "longtail"}
                       for hit in result.hits for e in hit.evidence)
    # This spelling needs the low-priority edit route: unlike an exact title,
    # it must stop producing new evidence at the soft boundary.
    typo_clock = Clock()
    typo_budget = budget_for(typo_clock)
    typo_clock.now = milliseconds / 1000
    typo = search(catalog, "晴夭", kind="song", library_ids=(1,), budget=typo_budget)
    if milliseconds == 59:
        assert "main" in song_ids(typo)
    else:
        assert "main" not in song_ids(typo) and typo.truncated
        assert typo.stop_reason == ("hard" if milliseconds == 100 else "soft")
    assert "main" in song_ids(search(catalog, "晴天", kind="song", library_ids=(1,)))


@pytest.mark.parametrize("cancelled", [False, True])
def test_real_sqlite_interrupt_cleans_hooks_cursors_transactions_and_leases(
        catalog, monkeypatch, cancelled):
    from app import search_recall
    from app.sync_sources import SyncBatch

    assert search_recall is not None
    old = catalog.active_manifest().generation_id
    old_directory = next(path.parent for path in catalog.directory.rglob("catalog.db")
                         if old in path.parts)
    for _ in range(2):  # Repeated cancellation/timeout must not leak a read slot.
        clock, cancellation = Clock(), threading.Event()
        with monkeypatch.context() as patch:
            trace = trace_sql(patch, clock=clock, cancel=cancellation if cancelled else None,
                              interrupt=True)
            budget = budget_for(clock, cancellation)
            if cancelled:
                with pytest.raises(asyncio.CancelledError):
                    search(catalog, "晴天", kind="song", budget=budget)
            else:
                result = search(catalog, "晴天", kind="song", budget=budget)
                assert result.truncated and result.stop_reason == "hard"
            assert trace.interrupts == [sqlite3.SQLITE_INTERRUPT] and trace.vm_calls
            assert trace.handlers and all(0 < n <= 500 for _, n in trace.handlers)
            assert {identity for identity, _ in trace.handlers} <= trace.cleared
            # A closed connection owns no transaction/cursor; pooled connections
            # must explicitly close cursors before becoming reusable.
            for identity, _ in trace.handlers:
                if identity not in trace.closed:
                    connection = trace.connections[identity]
                    assert not connection.in_transaction
                    assert connection.execute("SELECT 1").fetchone() == (1,)
                    assert not any(trace.cursor_owners[cursor] == identity
                                   for cursor in trace.open_cursors)
        assert "main" in song_ids(search(catalog, "晴天", kind="song"))
    cancellation = threading.Event()
    cancellation.set()
    with pytest.raises(asyncio.CancelledError):
        search(catalog, "晴天", budget=budget_for(cancel_event=cancellation))
    # Move the interrupted generation past active/previous and collect it. A leaked
    # reader lease would pin it, even though the search call had already returned.
    for _ in range(2):
        session = catalog.begin_generation(catalog.source_identity)
        session.apply_batch(SyncBatch(complete=True))
        session.reconcile()
        session.verify()
        catalog.publish_generation(session)
    catalog.collect_garbage()
    assert not old_directory.exists()


def test_incomplete_main_artist_evidence_keeps_recording_ids_separate(tmp_path):
    from dataclasses import replace

    from app.catalog_build import create_builder
    from app.catalog_models import (
        ArtistEdge,
        ArtistProjection,
        EntityRef,
        SongProjection,
        SourceIdentity,
    )
    from app.catalog_schema import NORMALIZER_VERSION
    from app.config import Settings
    from app.search_rank import rank_ids
    from app.sync_sources import SyncBatch, SyncCapabilities

    artists = tuple(ArtistProjection(name, name, library_id=1) for name in "abcde")
    credits = {"over-a": "abcd", "over-b": "abce", "at-a": "abd",
               "at-copy": "abd", "at-b": "abe", "unknown": "ab", "two-main": "ab"}
    songs = tuple(SongProjection(song_id, "Same Recording", library_id=1,
                                 duration_ms=200000, isrc="USAAA2400001")
                  for song_id in credits)
    edges = tuple(ArtistEdge(artist, song_id, "song", "main", 1)
                  for song_id, members in credits.items() for artist in members)
    edges += (ArtistEdge("d", "unknown", "song", "main", None),)

    class Source:
        async def probe_identity(self):
            return SourceIdentity("t05-recording"), SyncCapabilities(
                library_artist=True, album_enumeration=True, artist_enumeration=True)

        def source_proof(self):
            return {"source_key": "t05-recording", "libraries": [1], "schema": "t05-v5",
                    "normalizer": NORMALIZER_VERSION, "scan": "stable",
                    "counts": {"song": len(songs), "album": 0, "artist": len(artists)}}

        async def iter_full_batches(self, checkpoint=None):
            yield SyncBatch(songs=songs, artists=artists, artist_edges=edges, complete=True)

    builder = create_builder(Settings(index_db_path=str(tmp_path / "index.db")), source=Source())
    asyncio.run(builder.build())

    def recall():
        return search(builder.backend, "Same Recording", kind="song", library_ids=(1,))

    candidates = recall()

    def rank_pair(candidates, members, *, evidence_allowed=lambda hit, proof: True):
        hits = tuple(hit for hit in candidates.hits if hit.entity_id in members)
        assert {hit.entity_id for hit in hits} == members
        result = rank_ids(replace(candidates, hits=hits),
                          authorized_ids=frozenset(EntityRef("song", member) for member in members),
                          evidence_allowed=evidence_allowed, budget=budget_for())
        return tuple(ref.upstream_id for ref in result.ids), result.folded_count

    def assert_separate(candidates, members, **kwargs):
        survivors, folded = rank_pair(candidates, members, **kwargs)
        assert set(survivors) == members
        assert folded == 0

    assert_separate(candidates, {"over-a", "over-b"})
    assert rank_pair(candidates, {"at-a", "at-copy"}) == (("at-a",), 1)
    assert_separate(candidates, {"at-a", "at-b"},
                    evidence_allowed=lambda hit, proof: proof.relation_id not in {"d", "e"})
    assert_separate(candidates, {"two-main", "unknown"})
    builder.backend.mark_deleted("artist", "d")
    builder.backend.mark_deleted("artist", "e")
    assert_separate(recall(), {"at-a", "at-b"})
