"""Durable correspondence between each physical revision and a logical event."""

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
    revision: int
    seq: int
    source_key: str
    deletion_epoch: int
    digest: str


class ShadowMapping:
    def __init__(self, path):
        self.path = Path(path)
        if not self.path.exists():
            with self.open(create=True) as db:
                db.execute("""CREATE TABLE revisions(gen TEXT, rev INTEGER, seq INTEGER, first_seq INTEGER,
                    PRIMARY KEY(gen,rev), UNIQUE(gen,seq))""")
                db.execute("CREATE INDEX by_seq ON revisions(seq)")

    @contextmanager
    def open(self, create=False):
        if self.path.is_symlink():
            raise ShadowUnavailable
        try:
            uri = self.path.absolute().as_uri() + ("?mode=rwc" if create else "?mode=rw")
            with closing(sqlite3.connect(uri, uri=True)) as db, db:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("BEGIN IMMEDIATE" if create else "BEGIN")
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
        if not valid_text(generation) or not unsigned(revision) or not unsigned(seq):
            raise ShadowMismatch
        with self.open() as db:
            db.execute(
                """INSERT INTO revisions VALUES(?,?,?,?) ON CONFLICT(gen,rev)
                DO UPDATE SET seq=excluded.seq WHERE seq=excluded.seq AND first_seq=excluded.first_seq""",
                (generation, revision, seq, first_seq),
            )
            if not db.execute("SELECT changes()").fetchone()[0]:
                raise ShadowMismatch

    def logical(self, generation, revision):
        with self.open() as db:
            row = db.execute(
                "SELECT seq FROM revisions WHERE gen=? AND rev=?", (generation, revision)
            ).fetchone()
            return row[0] if row else None

    def physical(self, seq):
        with self.open() as db:
            return db.execute(
                "SELECT gen,rev FROM revisions WHERE ? BETWEEN first_seq AND seq ORDER BY rowid DESC LIMIT 1",
                (seq,),
            ).fetchone()

    @staticmethod
    def continuous(db):
        return not db.execute("""SELECT 1 FROM (SELECT rev,first_seq,
            lag(rev) OVER w AS prev_rev,lag(seq) OVER w AS prev_seq
            FROM revisions WINDOW w AS (PARTITION BY gen ORDER BY rev))
            WHERE prev_rev+1!=rev OR prev_seq+1!=first_seq LIMIT 1""").fetchone()

    def contiguous(self):
        with self.open() as db:
            return self.continuous(db)


def verified(checkpoint):
    if (
        not unsigned(checkpoint.get("revision"))
        or checkpoint.get("full_rebuild_required")
        or checkpoint.get("disabled")
    ):
        raise ShadowMismatch
    return checkpoint


def apply(writer, delta, expected_generation, *, mapping, seq, first_seq=None):
    try:
        checkpoint = verified(writer.apply_catalog_delta(delta, expected_generation))
        if checkpoint.get("generation", expected_generation) != expected_generation:
            raise ShadowMismatch
        mapping.record(expected_generation, checkpoint["revision"], seq, first_seq=first_seq)
        return checkpoint
    except ShadowUnavailable:
        raise
    except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
        raise ShadowUnavailable from exc


def recover(writer, *, mapping):
    try:
        writer.recover_catalog_deltas()
        checkpoint = verified(writer.delta_checkpoint())
        with mapping.open() as db:
            if (
                not mapping.continuous(db)
                or not db.execute(
                    "SELECT 1 FROM revisions WHERE rev=? AND (? IS NULL OR gen=?)",
                    (
                        checkpoint["revision"],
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
        and unsigned(w.revision)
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
    if not compatible(sidecar, replica) or sidecar.seq != replica.seq:
        return False
    try:
        with mapping.open() as db:
            return mapping.continuous(db) and all(
                db.execute(
                    "SELECT rev,seq FROM revisions WHERE gen=? ORDER BY rev DESC LIMIT 1",
                    (w.generation,),
                ).fetchone()
                == (w.revision, w.seq)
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
    if not compatible(sidecar, replica):
        raise ShadowMismatch
    with mapping.open() as db:
        if not mapping.continuous(db) or any(
            db.execute(
                "SELECT rev,seq FROM revisions WHERE gen=? ORDER BY rev DESC LIMIT 1",
                (w.generation,),
            ).fetchone()
            != (w.revision, w.seq)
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
