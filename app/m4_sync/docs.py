"""Canonical public projection shared by both catalog sources."""

import json
import logging
import re
from collections import defaultdict
from dataclasses import dataclass
from hashlib import sha256

from app.catalog_delta import batch_records, record_ref
from app.navidrome_db_source import NavidromeDbSyncSource
from app.sync_sources import CatalogDigest, NavidromeApiSyncSource, batch_digest

PROPERTY_ORDER = (
    "key",
    "library",
    "instance",
    "name",
    "aliases",
    "genres",
    "year",
    "duration_ms",
    "version",
    "mbid",
    "isrc",
    "edges",
)
KINDS = ("song", "album", "artist")
MAX_PART_ROWS = 2048
MAX_PART_BYTES = 8 * 1024 * 1024
MAX_DOC_EDGES = 512
VERSIONS = ("live", "instrumental", "remix", "cover")
ROLES = {
    "main": "primary",
    "album-artist": "album_artist",
    "featured": "featured",
    "writer": "artist",
    "artist": "artist",
    "": "artist",
}


class ProjectionRefused(ValueError):
    def __init__(self, reason):
        self.reason = reason
        logging.getLogger(__name__).error("Catalog projection refused (%s)", reason)
        super().__init__(reason)


def encode(value):
    if isinstance(value, dict) and "edges" in value:
        value = canonical_doc(value)
    elif isinstance(value, list) and value and isinstance(value[0], dict) and "edges" in value[0]:
        value = [canonical_doc(row) for row in value]
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def part_sha256(rows):
    return sha256(encode(list(rows))).hexdigest()


def chain_digest(hashes):
    digest = sha256()
    for item in hashes:
        if not re.fullmatch("[a-f0-9]{64}", item):
            raise ProjectionRefused("hash")
        digest.update(bytes.fromhex(item))
    return digest.hexdigest()


def valid_text(value, identifier=True):
    return (
        isinstance(value, str)
        and (not identifier or bool(value))
        and len(value.encode()) <= (256 if identifier else 4096)
        and not re.search(
            r"(?i)(?:^|\s)(?:bearer|basic)\s+|(?:^|[?&\s])(?:u|t|p|api_key|password|cookie|authorization)\s*[:=]",
            value,
        )
        and not re.search(r"[\x00-\x1f\x7f-\x9f]", value)
    )


def unsigned(value):
    return type(value) is int and 0 <= value < 2**63


def valid_key(key):
    return (
        isinstance(key, dict)
        and tuple(key) == ("kind", "id")
        and key["kind"] in KINDS
        and valid_text(key["id"])
    )


def canonical_doc(doc):
    if type(doc) is not dict:
        raise ProjectionRefused("schema")
    if tuple(doc) == PROPERTY_ORDER:
        return doc
    from app.m4_edge.wire import DEFS, canonical
    from app.m4_edge.wire import validate as validate_wire

    try:
        validate_wire(doc, DEFS["Doc"])
    except ValueError as exc:
        raise ProjectionRefused("schema") from exc
    return canonical(doc, DEFS["Doc"])


def validate(doc):
    doc = canonical_doc(doc)
    if not valid_key(doc["key"]):
        raise ProjectionRefused("schema")
    for field in ("library", "instance", "mbid", "isrc"):
        if field in ("mbid", "isrc") and doc[field] is None:
            continue
        if not valid_text(doc[field]):
            raise ProjectionRefused(field)
    if not valid_text(doc["name"], False):
        raise ProjectionRefused("name")
    for field in ("aliases", "genres"):
        if (
            not isinstance(doc[field], list)
            or len(doc[field]) > 64
            or not all(valid_text(v, False) for v in doc[field])
        ):
            raise ProjectionRefused(field)
    for field in ("year", "duration_ms"):
        if doc[field] is not None and not unsigned(doc[field]):
            raise ProjectionRefused(field)
    if doc["version"] not in (*VERSIONS, "studio", "unknown"):
        raise ProjectionRefused("version")
    if not isinstance(doc["edges"], list) or len(doc["edges"]) > MAX_DOC_EDGES:
        raise ProjectionRefused("edges")
    for e in doc["edges"]:
        if (
            tuple(e) != ("to", "role", "relation")
            or not valid_key(e["to"])
            or not valid_text(e["relation"])
            or e["role"] not in ("album", "primary", "artist", "featured", "album_artist")
        ):
            raise ProjectionRefused("edges")


def project(rows, enrich):
    if enrich is None:
        return rows
    expected = encode(rows)
    result = [canonical_doc(row) for row in enrich(rows)]
    if encode([{k: row[k] for k in PROPERTY_ORDER} for row in result]) != expected:
        raise ProjectionRefused("projection")
    return result


def docs(records, edges=(), *, enrich=None):
    grouped = defaultdict(set)
    for edge in edges:
        if edge.role not in ROLES:
            raise ProjectionRefused("role")
        grouped[edge.entity_kind, edge.entity_id, edge.library_id].add(
            ("artist", edge.artist_id, ROLES[edge.role])
        )
    result = {}
    for r in records:
        if r.missing:
            continue
        ref = record_ref(r)
        kind, ident = ref.kind, ref.upstream_id
        if not unsigned(r.library_id):
            raise ProjectionRefused("library")
        links = grouped.get((kind, ident, r.library_id), set()).copy()
        if kind == "song" and r.album_id:
            links.add(("album", r.album_id, "album"))
        tags = getattr(r, "version_tags", ())
        row = {
            "key": {"kind": kind, "id": ident},
            "library": str(r.library_id),
            "instance": ident,
            "name": r.title if kind == "song" else r.name,
            "aliases": [],
            "genres": list(getattr(r, "genres", ())),
            "year": getattr(r, "year", None),
            "duration_ms": getattr(r, "duration_ms", None),
            "version": next((tag for tag in VERSIONS if tag in tags), "unknown"),
            "mbid": getattr(
                r, {"song": "recording_mbid", "album": "release_group_mbid", "artist": "mbid"}[kind]
            ),
            "isrc": getattr(r, "isrc", None),
            "edges": [
                {"to": {"kind": k, "id": i}, "role": role, "relation": i}
                for k, i, role in sorted(links)
            ],
        }
        validate(row)
        key = KINDS.index(kind), row["library"], ident
        if result.setdefault(key, row) != row:
            raise ProjectionRefused("duplicate")
    return project([result[key] for key in sorted(result)], enrich)


@dataclass(frozen=True)
class Part:
    part: int
    rows: list
    sha256: str


def iter_parts(rows):
    block = []
    size = 2
    index = 0
    for row in rows:
        row = canonical_doc(row)
        validate(row)
        n = len(encode(row))
        # Reserve the standard 32 KiB control frame budget for envelope fields.
        if n + 2 > MAX_PART_BYTES - 32768:
            raise ProjectionRefused("size")
        if len(block) == MAX_PART_ROWS or size + n + bool(block) > MAX_PART_BYTES - 32768:
            yield Part(index, block, part_sha256(block))
            block = []
            index += 1
            size = 2
        size += n + bool(block)
        block.append(row)
    if block:
        yield Part(index, block, part_sha256(block))


def parts(rows):
    return list(iter_parts(rows))


async def source_parts(source, *, enrich=None):
    """External sort. No page or WAL snapshot remains pinned during admin I/O."""
    import sqlite3
    from contextlib import ExitStack, aclosing, closing

    with ExitStack() as stack:
        db = stack.enter_context(closing(sqlite3.connect("")))
        db.execute(
            "CREATE TABLE spool(k INTEGER,l TEXT,i TEXT,raw BLOB, PRIMARY KEY(k,l,i)) WITHOUT ROWID"
        )
        db.execute("CREATE TABLE artists(i TEXT PRIMARY KEY)")
        watcher = None
        if isinstance(source, NavidromeDbSyncSource):
            watcher = stack.enter_context(source._connect())

            def version():
                return watcher.execute("PRAGMA data_version").fetchone(), source._scan_marker()

            before = version()
            stream = source.iter_catalog_batches()
        elif isinstance(source, NavidromeApiSyncSource):
            await source.probe_identity()
            proof = await source.refresh_proof()
            digest = CatalogDigest()
            stream = source.iter_full_batches(expected_totals=proof["counts"])
        else:
            raise TypeError("unknown source")
        complete = False
        async with aclosing(stream):
            async for batch in stream:
                complete = batch.complete
                if watcher is None:
                    batch_digest(batch, digest)
                page = []
                for record in batch_records(batch):
                    if (
                        record.library_id is None
                        and hasattr(record, "artist_id")
                        and not record.missing
                    ):
                        db.execute("INSERT OR IGNORE INTO artists VALUES(?)", (record.artist_id,))
                    else:
                        page.append(record)
                for doc in docs(page, batch.artist_edges, enrich=enrich):
                    key = doc["key"]
                    params = KINDS.index(key["kind"]), doc["library"], key["id"], encode(doc)
                    if not db.execute(
                        """INSERT INTO spool VALUES(?,?,?,?) ON CONFLICT(k,l,i)
                        DO UPDATE SET raw=excluded.raw WHERE raw=excluded.raw""",
                        params,
                    ).rowcount:
                        raise ProjectionRefused("duplicate")
        if watcher is None:
            await source.probe_identity()
            if (
                source.delta_identity()[1]["libraries"] != proof["libraries"]
                or source.delta_identity()[1]["source_key"] != proof["source_key"]
            ):
                raise ProjectionRefused("scope")
        if watcher is None and digest.hexdigest() != proof["scan"]:
            raise ProjectionRefused("snapshot")
        if not complete or (watcher and before != version()):
            raise ProjectionRefused("snapshot")
        db.execute("CREATE INDEX by_entity ON spool(k,i,l)")
        if db.execute(
            "SELECT 1 FROM artists a WHERE NOT EXISTS(SELECT 1 FROM spool WHERE k=2 AND i=a.i)"
        ).fetchone():
            raise ProjectionRefused("membership")

        def sorted_rows():
            for (raw,) in db.execute("SELECT raw FROM spool ORDER BY k,l,i"):
                row = json.loads(raw)
                for edge in row["edges"]:
                    target = edge["to"]
                    if not db.execute(
                        "SELECT 1 FROM spool WHERE k=? AND l=? AND i=?",
                        (KINDS.index(target["kind"]), row["library"], target["id"]),
                    ).fetchone():
                        raise ProjectionRefused("relation")
                yield row

        for part in iter_parts(sorted_rows()):
            yield part
