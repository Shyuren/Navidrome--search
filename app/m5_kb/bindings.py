"""Private bindings v1. Batch results follow input order, including misses."""

import json
import os
import re
import sqlite3
from dataclasses import dataclass, field, replace
from hashlib import sha256
from itertools import islice
from pathlib import Path

from app.m4_edge.wire import DEFS, validate
from app.m4_sync import docs

from .build import RELATIONS, ROLES
from .match import Match, album_version_eligible, edges, match_batch
from .m6_contract import ALBUM_SCORE_MIN, CONTRACT_VERSION, AlbumDecision
from .schema import PRIVATE
from .sources.cache import check

ALBUM_PRIVATE = """
CREATE TABLE IF NOT EXISTS album_work(
    instance TEXT NOT NULL,
    library TEXT NOT NULL,
    song TEXT NOT NULL,
    projection TEXT NOT NULL,
    kb_version TEXT NOT NULL,
    wid TEXT NOT NULL,
    relation TEXT NOT NULL,
    confidence INTEGER NOT NULL,
    PRIMARY KEY(instance,library,song,projection,kb_version,wid,relation)
);
"""


@dataclass(frozen=True)
class ProjectionKey:
    instance: str
    library: str
    song: str
    projection: str
    kb_version: str

    def values(self):
        return (self.instance, self.library, self.song, self.projection, self.kb_version)


@dataclass
class Projection:
    works: list = field(default_factory=list)
    credits: list = field(default_factory=list)
    slots: list = field(default_factory=list)
    truncated: int = 0

    def wire(self):
        return {
            key: values
            for key, values in [("works", self.works), ("credits", self.credits)]
            if values
        }


def projection_key(instance, doc, kb_version):
    check(set(doc) == set(docs.PROPERTY_ORDER) and doc["key"]["kind"] == "song")
    validate(instance, DEFS["Id"])
    validate(doc, DEFS["Doc"])
    base = docs.canonical_doc(doc)
    docs.validate(base)
    return ProjectionKey(
        instance,
        base["library"],
        base["key"]["id"],
        sha256(docs.encode(base)).hexdigest(),
        kb_version,
    )


def export_aliases(kb):
    """Streaming dictionary v1 in UTF-8 order. Includes original display forms."""
    sql = """SELECT form,norm,kind,entity_id,priority,locale,raw,ambiguous FROM alias
        WHERE kind IN ('person','work') ORDER BY form,norm,kind,entity_id,priority,locale,raw"""
    for row in kb.execute(sql):
        yield dict(row)


def display(kb, uid, primary, limit):
    names = dict.fromkeys(
        r[0]
        for r in kb.execute(
            """SELECT raw FROM alias WHERE entity_id=?
        AND form='norm' AND raw<>? ORDER BY priority,locale,raw""",
            (uid, primary),
        )
    )
    return list(names)[:limit], max(0, len(names) - limit)


def work_ref(kb, uid, rel, confidence, source):
    row = kb.execute("SELECT title,media_type FROM work WHERE wid=?", (uid,)).fetchone()
    if row is None:
        raise ValueError("work_not_found")
    title, media = row
    aliases, cut = display(kb, uid, title, 16)
    ref = {
        "work_id": uid,
        "title": title,
        "aliases": aliases,
        "media_type": media,
        "relation": rel,
        "source": source,
        "confidence": confidence,
    }
    validate(ref, DEFS["WorkRef"])
    return ref, cut


def project_match(kb, result):
    projection = Projection()
    for items, order in [(result.works, RELATIONS), (result.credits, ROLES)]:
        ranked = sorted(set(items), key=lambda x: (-x[2], order.index(x[1]), x[0]))
        projection.truncated += max(0, len(ranked) - 32)
        for uid, rel, confidence, source in ranked[:32]:
            if order is RELATIONS:
                ref, cut = work_ref(kb, uid, rel, confidence, source)
                projection.works.append(ref)
            else:
                name = kb.execute("SELECT name FROM person WHERE pid=?", (uid,)).fetchone()[0]
                aliases, cut = display(kb, uid, name, 8)
                ref = {"role": rel, "name": name, "aliases": aliases}
                validate(ref, DEFS["CreditRef"])
                projection.credits.append(ref)
                projection.slots.append((uid, rel, confidence))
            projection.truncated += cut
    return projection


def merge_album_projection(kb, result, album_works):
    """Supplement a base match's works without replacing its credits."""
    combined = list(result.works)
    existing = {(uid, rel) for uid, rel, _, _ in result.works}
    for uid, rel, confidence in album_works:
        if (uid, rel) in existing:
            continue
        existing.add((uid, rel))
        combined.append((uid, rel, int(confidence), "kb"))
    return project_match(kb, Match(works=tuple(combined), credits=result.credits))


def base_digest(doc):
    base = docs.canonical_doc(doc)
    docs.validate(base)
    return sha256(docs.encode(base)).hexdigest()


class Bindings:
    def __init__(self, path, kb, *, readonly=False):
        self.kb = kb
        self.version = kb.execute("SELECT value FROM meta WHERE key='kb_version'").fetchone()[0]
        path = Path(path)
        if readonly:
            # Private bindings can change in place. Keep SQLite's change detection active.
            self.db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA query_only=ON")
        else:
            fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            try:
                os.fchmod(fd, 0o600)
            finally:
                os.close(fd)
            self.db = sqlite3.connect(path)
            self.db.row_factory = sqlite3.Row
            self.db.executescript(PRIVATE)
            self.db.executescript(ALBUM_PRIVATE)
            self._album_table = True
            return
        self._album_table = (
            self.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='album_work'"
            ).fetchone()
            is not None
        )

    def close(self):
        self.db.close()

    def key(self, instance, doc):
        return projection_key(instance, doc, self.version)

    def _clear(self, instance, library, song):
        self.db.execute(
            "DELETE FROM binding WHERE instance=? AND library=? AND song=?",
            (instance, library, song),
        )
        if self._album_table:
            self.db.execute(
                "DELETE FROM album_work WHERE instance=? AND library=? AND song=?",
                (instance, library, song),
            )

    def _validate_song(self, doc, song):
        check(re.fullmatch("[a-z]{2,3}(-[A-Z]{2})?", song.locale))
        check(song.sample_correct is None or type(song.sample_correct) is bool)
        missing = ",".join(
            k for k in ("title", "artist", "album", "duration_ms", "year") if not getattr(song, k)
        )
        check(
            song.title == doc["name"]
            and song.duration_ms == doc["duration_ms"]
            and song.year == doc["year"]
        )
        check(doc["version"] == "unknown" or doc["version"] == song.version)
        if doc["mbid"]:
            check(song.recording_id == "mb:recording:" + doc["mbid"])
        return missing

    def _insert_binding(self, key, result, projection, song, missing):
        self.db.execute(
            "INSERT INTO binding VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                *key.values(),
                result.rid,
                json.dumps(result.scores),
                result.reason,
                docs.encode(projection.wire()).decode(),
                json.dumps(projection.slots),
                projection.truncated,
                result.confidence,
                song.locale,
                missing,
                song.sample_correct,
            ),
        )

    def update(self, instance, rows, *, deletes=(), replace_all=False):
        """Atomically replace (base Doc, Song) pairs and remove (library, song) keys."""
        with self.db:
            if replace_all:
                self.db.execute("DELETE FROM binding WHERE instance=?", (instance,))
                if self._album_table:
                    self.db.execute("DELETE FROM album_work WHERE instance=?", (instance,))

            for doc, song, result in self._batches(rows):
                key = self.key(instance, doc)
                self._clear(instance, key.library, key.song)
                check(type(song.authorized) is bool and type(song.deleted) is bool)
                if song.deleted or not song.authorized:
                    continue
                missing = self._validate_song(doc, song)
                projection = project_match(self.kb, result)
                self._insert_binding(key, result, projection, song, missing)
            for library, song_id in deletes:
                self._clear(instance, library, song_id)

    def _album_decision(self, decision, doc, song, result, instance):
        """Return ``(wid, relation, score)`` when a controlled album work may bind."""
        check(isinstance(decision, AlbumDecision))
        wid = decision.wid
        if not wid:
            return None
        relation, score = decision.relation, decision.score
        check(relation == "ost" and decision.version == CONTRACT_VERSION)
        check(type(score) is int and ALBUM_SCORE_MIN <= score <= 1000)
        prefix = f"{instance}:{doc['library']}:"
        check(decision.album_key.startswith(prefix))
        album_id = decision.album_key[len(prefix) :]
        check(
            album_id
            and [edge["to"] for edge in doc["edges"] if edge["role"] == "album"]
            == [{"kind": "album", "id": album_id}]
        )
        if result.reason not in ("accepted", "missing", "unconfirmed"):
            return None
        if not album_version_eligible(song):
            return None
        # Preserve any strong E1 work edge (and its exact confidence/credits).
        if result.works:
            return None
        if result.rid:
            if self.kb.execute(
                "SELECT 1 FROM work_recording WHERE rid=? LIMIT 1", (result.rid,)
            ).fetchone():
                return None
            rules = self.kb.execute(
                "SELECT target,relation,action FROM override_rule WHERE selector=?",
                (result.rid,),
            ).fetchall()
            if any(action == "pin" for _, _, action in rules):
                return None
            if any(action == "deny" and target == wid for target, _, action in rules):
                return None
        if self.kb.execute("SELECT 1 FROM work WHERE wid=?", (wid,)).fetchone() is None:
            raise ValueError("album_work")
        return wid, relation, score

    def update_with_album(self, instance, rows):
        """Atomically write E1 matches supplemented by controlled album works.

        Each row is ``(base Doc, Song, AlbumDecision[, library])``.  Authorization,
        version, E1 strong matches, deny/pin rules and credits are rechecked per
        song; only works are ever added, never recordings, people or credits.
        """
        with self.db:
            rows = iter(rows)
            while batch := list(islice(rows, 128)):
                matches = match_batch(self.kb, (song for _, song, *_ in batch), album=True)
                for row, result in zip(batch, matches, strict=True):
                    if len(row) < 3 or len(row) > 4:
                        raise ValueError("album_row")
                    doc, song, decision = row[0], row[1], row[2]
                    if isinstance(doc, dict) and "key" in doc:
                        if len(row) == 4:
                            check(str(doc["library"]) == str(row[3]))
                    key = self.key(instance, doc)
                    self._clear(instance, key.library, key.song)
                    check(type(song.authorized) is bool and type(song.deleted) is bool)
                    if song.deleted or not song.authorized:
                        continue
                    missing = self._validate_song(doc, song)
                    album = self._album_decision(decision, doc, song, result, instance)
                    if album is not None:
                        projection = merge_album_projection(self.kb, result, [album])
                        result = replace(result, reason=decision.reason or "album-bind")
                    else:
                        projection = project_match(self.kb, result)
                    self._insert_binding(key, result, projection, song, missing)
                    if album is not None:
                        self.db.execute(
                            """INSERT OR REPLACE INTO album_work
                            (instance,library,song,projection,kb_version,wid,relation,confidence)
                            VALUES(?,?,?,?,?,?,?,?)""",
                            (*key.values(), album[0], album[1], album[2]),
                        )

    def _batches(self, rows):
        rows = iter(rows)
        while batch := list(islice(rows, 128)):
            matches = match_batch(self.kb, (song for _, song in batch))
            for (doc, song), result in zip(batch, matches, strict=True):
                yield doc, song, result

    def record_coverage(self, instance):
        """Record private publication statistics once, after all incremental batches."""
        with self.db:
            self.db.execute(
                """INSERT INTO coverage
                SELECT (SELECT coalesce(max(publication),0)+1 FROM coverage),
                    instance,kb_version,locale,missing,count(*),count(rid),count(sample),coalesce(sum(sample),0)
                FROM binding WHERE instance=? AND kb_version=? GROUP BY locale,missing""",
                (instance, self.version),
            )

    def coverage(self, instance):
        return [
            dict(row)
            for row in self.db.execute(
                """SELECT *,
            1.0*accepted/total AS coverage_rate,1.0*(total-accepted)/total AS rejection_rate
            FROM coverage WHERE instance=? AND kb_version=? ORDER BY publication,locale,missing""",
                (instance, self.version),
            )
        ]

    def _read(self, row):
        refs = json.loads(row["refs"])
        slots = [tuple(s) for s in json.loads(row["slots"])]
        validate(
            refs,
            {
                "type": "object",
                "required": [],
                "properties": {k: DEFS["Doc"]["properties"][k] for k in ("works", "credits")},
            },
        )
        result = Projection(refs.get("works", []), refs.get("credits", []), slots, row["truncated"])
        for _, _, confidence in slots:
            check(type(confidence) is int and 850 <= confidence <= 1000)
        base = Match()
        if row["rid"]:
            works, credits = edges(self.kb, row["rid"], row["confidence"])
            base = Match(works=works, credits=credits)
        album_works = []
        if self._album_table:
            for wid, relation, confidence in self.db.execute(
                """SELECT wid,relation,confidence FROM album_work
                WHERE instance=? AND library=? AND song=? AND projection=? AND kb_version=?
                ORDER BY wid,relation""",
                (
                    row["instance"],
                    row["library"],
                    row["song"],
                    row["projection"],
                    row["kb_version"],
                ),
            ):
                check(relation == "ost" and not base.works and not album_works)
                check(type(confidence) is int and ALBUM_SCORE_MIN <= confidence <= 1000)
                album_works.append((wid, relation, confidence))
        if album_works:
            expected = merge_album_projection(self.kb, base, album_works)
        else:
            expected = project_match(self.kb, base)
        check(result == expected and docs.encode(expected.wire()).decode() == row["refs"])
        return result

    def lookup(self, keys):
        keys = list(keys)
        check(all(key.kb_version == self.version for key in keys))
        result = []
        for start in range(0, len(keys), 128):
            part = keys[start : start + 128]
            values = ",".join("(?,?,?,?,?)" for _ in part)
            query = f"""WITH wanted(instance,library,song,projection,kb_version) AS (VALUES {values})
                SELECT binding.* FROM wanted JOIN binding USING(instance,library,song,projection,kb_version)"""
            found = {
                tuple(row[:5]): self._read(row)
                for row in self.db.execute(query, [v for key in part for v in key.values()])
            }
            result.extend(found.get(key.values(), Projection()) for key in part)
        return result

    def enrich(self, instance, docs_batch):
        docs_batch = list(docs_batch)
        projections = iter(
            self.lookup(self.key(instance, d) for d in docs_batch if d["key"]["kind"] == "song")
        )
        return [
            doc | next(projections).wire() if doc["key"]["kind"] == "song" else doc
            for doc in docs_batch
        ]

    def lookup_work_refs(self, source_instance, library, song_id, base_digest, kb_version=None):
        """Return the same work refs read by the Rust five-column lookup."""
        key = ProjectionKey(
            source_instance,
            str(library),
            song_id,
            base_digest,
            self.version if kb_version is None else kb_version,
        )
        return tuple(self.lookup([key])[0].works)

    work_refs = lookup_work_refs

    def work_refs_for_doc(self, instance, doc):
        return tuple(self.lookup([self.key(instance, doc)])[0].works)
