"""Durable correspondence between each physical revision and a logical event."""

import hashlib
import heapq
import json
import re
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

from .docs import unsigned, valid_text


class ShadowUnavailable(RuntimeError):
    pass


class ShadowMismatch(ShadowUnavailable):
    pass


@dataclass(frozen=True)
class Watermark:
    generation: str
    revision: int | str
    seq: int
    source_key: str
    deletion_epoch: int
    digest: str


def sqlite_revision(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{32}", value) is not None


def revision_key(value):
    # INTEGER affinity would round a numeric-looking UUID. Keep all 128 bits.
    return bytes.fromhex(value) if sqlite_revision(value) else value


def _projection_digest(connection, delta=None):
    """Stream the logical rows, optionally overlaying the requested batch before publication."""
    from app.catalog_delta import projection_signatures, record_ref

    changed = set()
    replacements = {}
    if delta is not None:
        names = {}
        for item in delta.upserts:
            ref = record_ref(item)
            names[ref.kind, ref.upstream_id] = item.title if ref.kind == "song" else item.name
        removed = {(ref.kind, ref.upstream_id) for ref in delta.tombstones}
        changed = names.keys() | removed
        for kind, identity, library, signature in projection_signatures(delta.upserts, delta.edges):
            if (kind, identity) not in removed:
                replacements[kind, identity, library] = (signature, names[kind, identity])

    # The signature covers the source DTO and edges. Also read the actual display
    # name independently, since a stale signature cannot prove what a search sees.
    rows = connection.execute("""SELECT p.kind,p.id,p.library,p.signature,e.name
        FROM delta_projection p LEFT JOIN catalog_entity e
        ON e.kind=p.kind AND e.upstream_id=p.id ORDER BY p.kind,p.id,p.library""")
    unchanged = (tuple(row) for row in rows if row[:2] not in changed)
    overlay = sorted(key + value for key, value in replacements.items())
    digest = hashlib.sha256()
    for row in heapq.merge(unchanged, overlay):
        digest.update(json.dumps(row, separators=(",", ":")).encode())
    return digest.hexdigest()


def _matches(proof):
    directory, generation, revision, request, expected = proof
    root = Path(directory)
    pointer = root / "active.json"
    try:
        active = json.loads(pointer.read_bytes())
        if (active["active"], active["revision"]) != (generation, revision):
            return False
        uri = (root / generation / "catalog.db").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as catalog:
            catalog.execute("BEGIN")
            row = catalog.execute("SELECT checkpoint FROM ingest_checkpoint WHERE singleton=1").fetchone()
            return (
                row is not None
                and json.loads(row[0])["delta_digest"] == request
                and _projection_digest(catalog) == expected
                and json.loads(pointer.read_bytes()) == active
            )
    except (OSError, sqlite3.Error, KeyError, TypeError, ValueError):
        return False


class ShadowMapping:
    def __init__(self, path):
        self.path = Path(path)
        create = not self.path.exists()
        with self.open(create=create) as db:
            if create:
                db.execute("""CREATE TABLE revisions(gen TEXT, rev INTEGER, seq INTEGER, first_seq INTEGER,
                    PRIMARY KEY(gen,rev), UNIQUE(gen,seq))""")
                db.execute("CREATE INDEX by_seq ON revisions(seq)")
            db.execute("CREATE TABLE IF NOT EXISTS tainted(id INTEGER PRIMARY KEY CHECK(id=1))")

            db.execute("""CREATE TABLE IF NOT EXISTS shadow_proof(
                id INTEGER PRIMARY KEY CHECK(id=1), directory TEXT, gen TEXT, rev TEXT,
                request TEXT, expected TEXT)""")

    @contextmanager
    def checked(self, *watermarks):
        with self.open(write=True) as db:
            if db.execute("SELECT 1 FROM tainted").fetchone():
                raise ShadowMismatch
            proof = db.execute("SELECT directory,gen,rev,request,expected FROM shadow_proof").fetchone()
            tip = db.execute(
                "SELECT gen,rev,seq FROM revisions WHERE typeof(rev)='blob' ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            mismatch = proof is not None and (
                not tip or tip[:2] != (proof[1], revision_key(proof[2])) or not _matches(proof)
            )
            if watermarks:
                left, right = watermarks
                if (left.seq, left.source_key, left.deletion_epoch) == (
                    right.seq, right.source_key, right.deletion_epoch
                ) and left.digest != right.digest:
                    mismatch = True
            if mismatch or (not proof and tip and tip[2] > 0):
                db.execute("INSERT INTO tainted VALUES(1)")
                # Commit with synchronous=FULL before propagating the failure.
                db.commit()
                raise ShadowMismatch
            for mark in watermarks:
                if sqlite_revision(mark.revision) and (
                    not proof or (mark.generation, mark.revision) != proof[1:3]
                ):
                    raise ShadowMismatch
            yield db

    @contextmanager
    def open(self, create=False, *, write=False):
        if self.path.is_symlink():
            raise ShadowUnavailable
        try:
            uri = self.path.absolute().as_uri() + ("?mode=rwc" if create else "?mode=rw")
            with closing(sqlite3.connect(uri, uri=True)) as db, db:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("BEGIN IMMEDIATE" if create or write else "BEGIN")
                yield db
        except sqlite3.IntegrityError as exc:
            raise ShadowMismatch from exc
        except sqlite3.Error as exc:
            raise ShadowUnavailable from exc

    def record(self, generation, revision, seq, *, first_seq=None):
        if first_seq is None:
            first_seq = seq
        if not unsigned(first_seq) or not unsigned(seq) or first_seq > seq:
            raise ShadowMismatch
        if not valid_text(generation) or not (unsigned(revision) or sqlite_revision(revision)):
            raise ShadowMismatch
        with self.open() as db:
            db.execute(
                """INSERT INTO revisions VALUES(?,?,?,?) ON CONFLICT(gen,rev)
                DO UPDATE SET seq=excluded.seq WHERE seq=excluded.seq AND first_seq=excluded.first_seq""",
                (generation, revision_key(revision), seq, first_seq),
            )
            if not db.execute("SELECT changes()").fetchone()[0]:
                raise ShadowMismatch

    def logical(self, generation, revision):
        with self.open() as db:
            row = db.execute(
                "SELECT seq FROM revisions WHERE gen=? AND rev=?",
                (generation, revision_key(revision)),
            ).fetchone()
            return row[0] if row else None

    def physical(self, seq):
        with self.open() as db:
            row = db.execute(
                "SELECT gen,rev FROM revisions WHERE ? BETWEEN first_seq AND seq ORDER BY rowid DESC LIMIT 1",
                (seq,),
            ).fetchone()

            if row and isinstance(row[1], bytes):
                return row[0], row[1].hex()
            return row

    def _begin_apply(self, generation, revision, start):
        # The catalog commits independently. Persist the fence before calling it,
        # so even a crash or a full disk after publication leaves rollback closed.
        with self.checked() as db:
            if sqlite_revision(revision):
                baseline = db.execute(
                    "SELECT rev,seq FROM revisions WHERE gen=?", (generation,)
                ).fetchall()
                if baseline and baseline != [(revision_key(revision), start - 1)]:
                    raise ShadowMismatch
                tip = db.execute(
                    "SELECT gen,rev,seq FROM revisions WHERE typeof(rev)='blob' ORDER BY seq DESC LIMIT 1"
                ).fetchone()
                if tip and tip != (generation, revision_key(revision), start - 1):
                    raise ShadowMismatch
            db.execute("INSERT INTO tainted VALUES(1)")

    def _finish_apply(self, generation, revision, start, seq, proof):
        # Read back the committed batch under the same lock that releases the fence.
        with self.open(write=True) as db:
            row = db.execute(
                "SELECT first_seq,seq FROM revisions WHERE gen=? AND rev=?",
                (generation, revision_key(revision)),
            ).fetchone()
            if row != (start, seq) or db.execute("DELETE FROM tainted WHERE id=1").rowcount != 1:
                raise ShadowMismatch
            if proof is not None:
                if not _matches(proof):
                    raise ShadowMismatch
                db.execute("INSERT OR REPLACE INTO shadow_proof VALUES(1,?,?,?,?,?)", proof)
            if not self.continuous(db):
                raise ShadowMismatch

    @staticmethod
    def continuous(db):
        if db.execute("SELECT 1 FROM tainted").fetchone():
            return False
        return not db.execute("""SELECT 1 FROM (SELECT rev,first_seq,
            lag(rev) OVER w AS prev_rev,lag(seq) OVER w AS prev_seq
            FROM revisions WINDOW w AS (PARTITION BY gen ORDER BY rev))
            WHERE prev_rev IS NOT NULL AND (typeof(rev)!='integer' OR typeof(prev_rev)!='integer'
            OR prev_rev+1!=rev OR prev_seq+1!=first_seq) LIMIT 1""").fetchone()

    def contiguous(self):
        try:
            with self.checked() as db:
                return self.continuous(db)
        except ShadowMismatch:
            return False


def verified(checkpoint):
    if (
        not isinstance(checkpoint, dict)
        or not (
            unsigned(checkpoint.get("revision"))
            or (
                sqlite_revision(checkpoint.get("revision"))
                and valid_text(checkpoint.get("generation"))
            )
        )
        or checkpoint.get("full_rebuild_required")
        or checkpoint.get("disabled")
    ):
        raise ShadowMismatch
    return checkpoint


def apply(writer, delta, expected_generation, *, mapping, seq, first_seq=None):
    try:
        start = seq if first_seq is None else first_seq
        if not unsigned(start) or not unsigned(seq) or start > seq:
            raise ShadowMismatch
        revision = getattr(delta, "watermark", {}).get("revision")
        mapping._begin_apply(expected_generation, revision, start)
        proof = None
        projection = None
        if sqlite_revision(revision) and hasattr(writer, "read_lease"):
            with writer.read_lease() as lease:
                if (lease.generation_id, lease.revision) != (expected_generation, revision):
                    raise ShadowMismatch
                directory = str(lease.scope.directory.absolute())
                projection = _projection_digest(lease.connection, delta)
        checkpoint = verified(writer.apply_catalog_delta(delta, expected_generation))
        generation = checkpoint.get("generation", expected_generation)
        if sqlite_revision(revision) and generation == expected_generation:
            raise ShadowMismatch
        if generation != expected_generation:
            from app.catalog_delta import _hash

            if (
                not sqlite_revision(checkpoint["revision"])
                or checkpoint.get("delta_base_generation") != expected_generation
                or getattr(delta, "generation", None) != expected_generation
                or not sqlite_revision(revision)
                or checkpoint["revision"] == revision
                or checkpoint.get("delta_digest")
                != _hash(
                    (
                        delta.boundary_digest,
                        [item.to_dict() for item in delta.upserts],
                        [edge.to_dict() for edge in delta.edges],
                        [ref.to_dict() for ref in delta.tombstones],
                        delta.watermark.get("updated_at"),
                    )
                )
                or writer.delta_checkpoint() != checkpoint
                or projection is None
            ):
                raise ShadowMismatch
            proof = (directory, generation, checkpoint["revision"], checkpoint["delta_digest"], projection)
        mapping.record(generation, checkpoint["revision"], seq, first_seq=first_seq)
        mapping._finish_apply(generation, checkpoint["revision"], start, seq, proof)
        return checkpoint
    except ShadowUnavailable:
        raise
    except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
        raise ShadowUnavailable from exc


def recover(writer, *, mapping):
    try:
        writer.recover_catalog_deltas()
        with mapping.checked() as db:
            checkpoint = verified(writer.delta_checkpoint())
            if (
                not mapping.continuous(db)
                or not db.execute(
                    "SELECT 1 FROM revisions WHERE rev=? AND (? IS NULL OR gen=?)",
                    (
                        revision_key(checkpoint["revision"]),
                        checkpoint.get("generation"),
                        checkpoint.get("generation"),
                    ),
                ).fetchone()
            ):
                raise ShadowMismatch
        return checkpoint
    except ShadowUnavailable:
        raise
    except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
        raise ShadowUnavailable from exc


def compatible(a, b):
    return all(
        valid_text(w.generation)
        and w.source_key
        and unsigned(w.seq)
        and (unsigned(w.revision) or sqlite_revision(w.revision))
        and unsigned(w.deletion_epoch)
        and isinstance(w.digest, str)
        and re.fullmatch("[0-9a-f]{64}", w.digest)
        for w in (a, b)
    ) and (a.source_key, a.deletion_epoch, a.digest) == (b.source_key, b.deletion_epoch, b.digest)


def common_prefix(sidecar, replica):
    return min(sidecar.seq, replica.seq) if compatible(sidecar, replica) else 0


def committed_prefix(sidecar, replica, requested):
    return min(common_prefix(sidecar, replica), requested) if unsigned(requested) else 0


def rollback_ready(sidecar, replica, *, mapping):
    try:
        with mapping.checked(sidecar, replica) as db:
            if not compatible(sidecar, replica) or sidecar.seq != replica.seq:
                return False
            return mapping.continuous(db) and all(
                db.execute(
                    "SELECT rev,seq FROM revisions WHERE gen=? ORDER BY rev DESC LIMIT 1",
                    (w.generation,),
                ).fetchone()
                == (revision_key(w.revision), w.seq)
                for w in (sidecar, replica)
            )
    except ShadowUnavailable:
        return False


upgrade_allowed = rollback_ready


def strict_cut(sidecar, replica, requested, *, mapping, current_epoch, max_lag):
    if (
        not unsigned(max_lag)
        or abs(sidecar.seq - replica.seq) > max_lag
        or current_epoch != sidecar.deletion_epoch
    ):
        raise ShadowUnavailable
    with mapping.checked(sidecar, replica) as db:
        if not compatible(sidecar, replica):
            raise ShadowMismatch
        if not mapping.continuous(db) or any(
            db.execute(
                "SELECT rev,seq FROM revisions WHERE gen=? ORDER BY rev DESC LIMIT 1",
                (w.generation,),
            ).fetchone()
            != (revision_key(w.revision), w.seq)
            for w in (sidecar, replica)
        ):
            raise ShadowMismatch
        prefix = committed_prefix(sidecar, replica, requested)
        # Never expose half a physical batch, even when both tips cover it.
        result = db.execute(
            """SELECT max(a.seq) FROM revisions a JOIN revisions b ON a.seq=b.seq
            WHERE a.gen=? AND b.gen=? AND a.seq<=?""",
            (sidecar.generation, replica.generation, prefix),
        ).fetchone()
        if result[0] is None:
            raise ShadowUnavailable
        return result[0]
