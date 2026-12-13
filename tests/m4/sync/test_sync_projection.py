"""Locked M4 T-16 source projection, batching and digest chain.

Frozen contract
---------------
``app.m4_sync.docs`` is the single batch encoder shared by the API and SQLite
sources. It turns ``SongProjection``/``AlbumProjection``/``ArtistProjection``
plus ``ArtistEdge`` into the closed ``Doc`` of ``contracts/m4/v1.schema.json``:

* exactly ``PROPERTY_ORDER`` keys in schema order; one doc per
  ``(kind, id, library)``; canonical order is song, album, artist then the
  decimal library string then the upstream ID (independent of page order);
* ``instance`` is the upstream ID, ``version`` comes from ``version_tags``
  (live/instrumental/remix/cover; anything else is ``unknown``), ``mbid`` is
  the song recording MBID, album release-group MBID or artist MBID;
* edges only reference the document's own library (never spliced across
  libraries), map ``main -> primary``, ``album-artist -> album_artist``,
  ``featured -> featured`` and are sorted and deduplicated;
* more than ``MAX_DOC_EDGES`` (512) edges refuse the batch loudly with
  ``ProjectionRefused.reason == "edges"``; edges are never dropped silently;
* parts are contiguous from 0, at most ``MAX_PART_ROWS`` (2048) rows and
  ``MAX_PART_BYTES`` (8 MiB) of compact UTF-8 JSON; ``part_sha256`` hashes the
  compact rows, ``chain_digest`` is SHA-256 over the ordered raw part digests.

The real ``NavidromeApiSyncSource`` and ``NavidromeDbSyncSource`` traversals
must produce the same record/edge stream for the same catalog, including the
0.64.2 genres object array, a blank ``genre`` scalar and Go RFC3339Nano
stamps, so both feed one identical doc stream and digest.
"""

from hashlib import sha256

import pytest
from sync_world import (
    api_sections,
    build_navidrome_db,
    collect_api,
    collect_db,
    compact,
    song_row,
)

KINDS = ("song", "album", "artist")


def docs_module():
    import importlib

    return importlib.import_module("app.m4_sync.docs")


def key_of(doc):
    return doc["key"]["kind"], doc["key"]["id"]


async def test_api_and_db_sources_project_the_same_doc_stream(tmp_path):
    docs = docs_module()
    sections = api_sections()
    database = build_navidrome_db(tmp_path / "navidrome.db", sections)

    api_records, api_edges = await collect_api(sections)
    db_records, db_edges = await collect_db(database)
    assert sorted(map(repr, api_records)) == sorted(map(repr, db_records))
    assert sorted(map(repr, api_edges)) == sorted(map(repr, db_edges))

    api_docs = docs.docs(api_records, api_edges)
    db_docs = docs.docs(db_records, db_edges)
    assert api_docs == db_docs
    assert [key_of(doc) for doc in api_docs] == [
        ("song", "s1"), ("song", "s2"), ("album", "a1"), ("album", "a2"), ("artist", "ar1"),
    ]

    song = next(doc for doc in api_docs if key_of(doc) == ("song", "s1"))
    assert song["genres"] == ["流行"]
    assert song["library"] == "1" and song["instance"] == "s1"
    assert {"to": {"kind": "artist", "id": "ar1"}, "role": "primary",
            "relation": "ar1"} in song["edges"]
    blank = next(doc for doc in api_docs if key_of(doc) == ("song", "s2"))
    assert blank["genres"] == []
    assert blank["version"] == "unknown"

    api_parts = docs.parts(api_docs)
    db_parts = docs.parts(db_docs)
    assert [part.sha256 for part in api_parts] == [part.sha256 for part in db_parts]
    assert docs.chain_digest(p.sha256 for p in api_parts) == docs.chain_digest(
        p.sha256 for p in db_parts)

    # The SQLite catalog column is scalar, so the shared fixture is single-genre;
    # the API's genre object array must still keep every element.
    multi = api_sections()
    multi["song"][0]["genres"] = [{"id": "g1", "name": "流行"}, {"name": "华语"}]
    multi_records, multi_edges = await collect_api(multi)
    multi_song = next(
        doc for doc in docs.docs(multi_records, multi_edges)
        if key_of(doc) == ("song", "s1")
    )
    assert multi_song["genres"] == ["流行", "华语"]


async def test_canonical_order_and_property_order_ignore_input_order(tmp_path):
    docs = docs_module()
    database = build_navidrome_db(tmp_path / "navidrome.db")
    records, edges = await collect_db(database)

    forward = docs.docs(records, edges)
    backward = docs.docs(tuple(reversed(records)), tuple(reversed(edges)))
    assert backward == forward
    for doc in forward:
        assert tuple(doc) == tuple(docs.PROPERTY_ORDER)
    assert tuple(docs.PROPERTY_ORDER) == (
        "key", "library", "instance", "name", "aliases", "genres", "year",
        "duration_ms", "version", "mbid", "isrc", "edges",
    )
    assert [key_of(doc) for doc in forward] == sorted(
        (key_of(doc) for doc in forward),
        key=lambda key: (KINDS.index(key[0]), key[1]),
    )


async def test_compact_rows_and_hash_chain_follow_the_frozen_vectors(tmp_path):
    docs = docs_module()
    database = build_navidrome_db(tmp_path / "navidrome.db")
    records, edges = await collect_db(database)
    rows = docs.docs(records, edges)[:2]

    raw = docs.encode(rows)
    assert raw == compact(list(rows)).encode()
    assert docs.part_sha256(rows) == sha256(raw).hexdigest()
    assert docs.chain_digest([docs.part_sha256(rows)]) == sha256(
        bytes.fromhex(docs.part_sha256(rows))
    ).hexdigest()


async def test_parts_split_on_row_and_byte_limits(tmp_path):
    docs = docs_module()
    assert docs.MAX_PART_ROWS == 2048
    assert docs.MAX_PART_BYTES == 8 * 1024 * 1024

    from app.catalog_models import SongProjection

    def project(count, name):
        records = [SongProjection(f"s{index:05d}", name, library_id=1)
                   for index in range(count)]
        return docs.docs(records)

    small = docs.parts(project(2049, "夜曲"))
    assert [len(part.rows) for part in small] == [2048, 1]
    assert [part.part for part in small] == [0, 1]

    large = docs.parts(project(2048, "界" * 1300))
    assert len(large) > 1
    assert sum(len(part.rows) for part in large) == 2048
    for part in large:
        assert len(docs.encode(part.rows)) <= docs.MAX_PART_BYTES
        assert part.sha256 == docs.part_sha256(part.rows)
    assert docs.chain_digest(part.sha256 for part in large) == docs.chain_digest(
        [docs.part_sha256(part.rows) for part in large])


def test_cross_library_edges_are_never_spliced_into_a_doc():
    docs = docs_module()
    from app.catalog_models import ArtistEdge, SongProjection

    song = SongProjection("s1", "夜曲", library_id=1)
    same = ArtistEdge("ar1", "s1", "song", "main", 1)
    foreign = ArtistEdge("ar2", "s1", "song", "featured", 2)
    projected = docs.docs([song], [same, foreign])
    assert len(projected) == 1
    assert projected[0]["edges"] == [
        {"to": {"kind": "artist", "id": "ar1"}, "role": "primary", "relation": "ar1"},
    ]


def test_edge_overflow_refuses_the_batch_without_dropping_edges():
    docs = docs_module()
    from app.catalog_models import ArtistEdge, SongProjection

    song = SongProjection("s1", "夜曲", library_id=1)
    edges = [ArtistEdge(f"ar{index:03d}", "s1", "song", "featured", 1)
             for index in range(513)]
    assert len(edges) > docs.MAX_DOC_EDGES == 512
    with pytest.raises(docs.ProjectionRefused) as caught:
        docs.docs([song], edges)
    assert caught.value.reason == "edges"


async def test_rfc3339nano_stamps_drive_source_order_not_doc_order(tmp_path):
    docs = docs_module()
    sections = api_sections()
    sections["song"] = [
        song_row("s20", created="2026-12-13T04:05:06.000000002Z"),
        song_row("s10", created="2026-12-13T04:05:06.000000009Z"),
    ]
    records, edges = await collect_api(sections)
    assert [record.song_id for record in records if hasattr(record, "song_id")] == [
        "s20", "s10"]
    projected = docs.docs(records, edges)
    assert [key_of(doc) for doc in projected if key_of(doc)[0] == "song"] == [
        ("song", "s10"), ("song", "s20")]
