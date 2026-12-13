"""One publisher per source. Intents precede RPCs and receipts follow verification."""

import json
import secrets
from dataclasses import dataclass
from pathlib import Path

from .admin import Admin, CoordinatorConflict, CoordinatorUnready, SequenceGap, hex64
from .docs import (
    MAX_PART_BYTES,
    ProjectionRefused,
    chain_digest,
    encode,
    iter_parts,
    unsigned,
    valid_key,
    valid_text,
    validate,
)
from .fence import PublishLock, Tombstone, TombstoneStore, TombstoneUnavailable


def check_events(events, start):
    if not events:
        raise SequenceGap
    for seq, event in enumerate(events, start):
        if not unsigned(event["seq"]) or event["seq"] != seq:
            raise SequenceGap
        if set(event) != {"seq", "key", "op", "doc"} or not valid_key(event["key"]):
            raise ProjectionRefused("event")
        rows = event["doc"]
        if event["op"] == "delete" and rows is None:
            continue
        if event["op"] != "put" or not isinstance(rows, list) or not 1 <= len(rows) <= 2048:
            raise ProjectionRefused("event")
        seen = set()
        for row in rows:
            validate(row)
            if row["key"] != event["key"] or row["library"] in seen:
                raise ProjectionRefused("group")
            seen.add(row["library"])


class EventLog:
    """The named log binds a journal UUID to the source DB, never a second WAL."""

    def __init__(self, path, *, store=None, instance_key=None, owner=None):
        self.path = Path(path).absolute()
        self.directory = self.path.parent
        if self.path.is_symlink():
            raise CoordinatorUnready
        fresh = not self.path.exists()
        self.store = store or TombstoneStore(
            self.directory, index_identity="local", source_key="local", create=fresh
        )
        if self.store.directory != self.directory:
            raise CoordinatorUnready
        self.instance = instance_key or self.store.identity[1]
        self.owner = owner
        with PublishLock(self.directory):
            if fresh:
                token = secrets.token_hex(32)

                def init(db, e):
                    db.execute(
                        "CREATE TABLE journal(token TEXT,instance TEXT,owner TEXT,recovering TEXT)"
                    )
                    db.execute(
                        "INSERT INTO journal VALUES(?,?,?,NULL)", (token, self.instance, owner)
                    )
                    db.execute("CREATE TABLE events(seq INTEGER PRIMARY KEY,payload BLOB NOT NULL)")
                    db.execute(
                        "CREATE TABLE writes(id INTEGER PRIMARY KEY,gen TEXT,op TEXT,k TEXT,body BLOB,reply BLOB, UNIQUE(gen,op,k))"
                    )
                    db.execute("CREATE UNIQUE INDEX one_pending ON writes((1)) WHERE reply IS NULL")

                self.store.run(init, write=True)
                from app.sqlite_backend import _write_json

                _write_json(self.path, token)
            token = json.loads(self.path.read_bytes())
            if not hex64(token) or self.store.run(
                lambda db, e: db.execute("SELECT token,instance,owner FROM journal").fetchall()
            ) != [(token, self.instance, owner)]:
                raise CoordinatorUnready
            if (
                self.store.run(
                    lambda db, e: db.execute("SELECT count(*) FROM events").fetchone()[0]
                )
                != self.next_seq
            ):
                raise SequenceGap

    @property
    def through(self):
        return self.store.run(
            lambda db, e: db.execute("SELECT coalesce(max(seq),-1) FROM events").fetchone()[0]
        )

    @property
    def next_seq(self):
        return self.through + 1

    def replay(self, start, limit=-1):
        return self.store.run(
            lambda db, e: [
                json.loads(row[0])
                for row in db.execute(
                    "SELECT payload FROM events WHERE seq>=? ORDER BY seq LIMIT ?", (start, limit)
                )
            ]
        )

    def _append(self, db, epoch, events):
        start = db.execute("SELECT coalesce(max(seq),-1)+1 FROM events").fetchone()[0]
        check_events(events, start)
        for item in events:
            key = item["key"]
            if item["op"] == "delete":
                self.store.stamp(
                    db, epoch, Tombstone(key["kind"], key["id"], self.instance, item["seq"])
                )
            elif db.execute(
                "SELECT 1 FROM catalog_deletion WHERE kind=? AND entity_id=? AND instance_key IN ('',?)",
                (key["kind"], key["id"], self.instance),
            ).fetchone():
                raise CoordinatorConflict
            db.execute("INSERT INTO events VALUES(?,?)", (item["seq"], encode(item)))
        return events[-1]["seq"]

    def append(self, events):
        with PublishLock(self.directory):
            if self.pending() or self.recovering():
                raise CoordinatorUnready
            return self.store.run(lambda db, e: self._append(db, e, events), write=True)

    def recovering(self):
        return self.store.run(
            lambda db, e: db.execute("SELECT recovering FROM journal").fetchone()[0]
        )

    def isolate(self, generation):
        self.store.run(
            lambda db, e: db.execute("UPDATE journal SET recovering=?", (generation,)), write=True
        )

    def pending(self):
        return self.store.run(
            lambda db, e: db.execute(
                "SELECT gen,op,k,body FROM writes WHERE reply IS NULL"
            ).fetchone()
        )

    def receipts(self, gen, op, *, latest=False):
        return self.store.run(
            lambda db, e: [
                (json.loads(b), json.loads(r))
                for b, r in db.execute(
                    "SELECT body,reply FROM writes WHERE gen=? AND op=? AND reply IS NOT NULL ORDER BY id"
                    + (" DESC LIMIT 1" if latest else ""),
                    (gen, op),
                )
            ]
        )

    def record(self, gen, op, key, body):
        def prepare(db, e):
            row = db.execute(
                "SELECT body,reply FROM writes WHERE gen=? AND op=? AND k=?", (gen, op, key)
            ).fetchone()
            if row:
                if row[0] != encode(body):
                    raise CoordinatorConflict
                if not row[1]:
                    raise CoordinatorUnready
                return json.loads(row[1])
            db.execute(
                "INSERT INTO writes(gen,op,k,body) VALUES(?,?,?,?)", (gen, op, key, encode(body))
            )

        return self.store.run(prepare, write=True)

    def finish(self, reply, events=None):
        def save(db, e):
            if events:
                self._append(db, e, events)
            # After commit only the part hash and index are needed to verify resume.
            if "next_part" in reply:
                db.execute("""UPDATE writes SET body=json_remove(CAST(body AS TEXT),'$.rows')
                    WHERE reply IS NULL AND op='batch'""")
            if (
                db.execute(
                    "UPDATE writes SET reply=? WHERE reply IS NULL", (encode(reply),)
                ).rowcount
                != 1
            ):
                raise CoordinatorUnready

        self.store.run(save, write=True)


@dataclass
class Build:
    generation: str
    parent: str | None
    base_seq: int
    tx: str
    revision: int = 0


class Coordinator:
    CoordinatorUnready = CoordinatorUnready
    CoordinatorConflict = CoordinatorConflict
    SequenceGap = SequenceGap

    def __init__(self, socket_path, *, log, uid=None):
        self.admin = Admin(socket_path, uid)
        self.log = log
        self._ready = not log.pending()

    @classmethod
    def for_source(
        cls, socket_path, directory, identity, *, index_identity, bootstrap=False, uid=None
    ):
        """Bind only a fresh source directory or a previously provisioned one."""
        from .owner import OwnerStore

        directory = Path(directory).absolute()
        if directory.resolve() != directory:
            raise CoordinatorUnready
        owners = OwnerStore(directory / "owner.json")
        if bootstrap:
            if any(
                (directory / name).exists() for name in ("owner.json", "deletions.db", "events.log")
            ):
                raise CoordinatorConflict
        else:
            if not owners.path.is_file() or not (directory / "events.log").is_file():
                raise CoordinatorUnready
        binding = owners.bind(identity)
        store = TombstoneStore(
            directory,
            index_identity=index_identity,
            source_key=identity.persistent().source_key,
            create=bootstrap,
        )
        log = EventLog(
            directory / "events.log",
            store=store,
            owner=binding.owner,
            instance_key=binding.instance_key,
        )
        return cls(socket_path, log=log, uid=uid)

    @property
    def ready(self):
        try:
            return self._ready and not self.log.pending() and self.log.recovering() is None
        except TombstoneUnavailable:
            return False

    @ready.setter
    def ready(self, value):
        self._ready = value

    def _guard(self):
        if not self.ready:
            raise CoordinatorUnready

    def _build(self, gen):
        receipts = self.log.receipts(gen, "begin")
        if not receipts:
            raise CoordinatorConflict
        body, result = receipts[0]
        return Build(
            gen,
            body["parent"],
            body["base_seq"],
            result["tx"],
            self.log.store.run(
                lambda db, e: db.execute(
                    "SELECT count(*) FROM writes WHERE gen=? AND op='delta' AND reply IS NOT NULL",
                    (gen,),
                ).fetchone()[0]
            ),
        )

    def _check(self, build):
        self._guard()
        if self._build(build.generation) != build:
            raise CoordinatorConflict

    def _hashes(self, gen):
        return [b["sha256"] for b, r in self.log.receipts(gen, "batch")]

    def _verify(self, gen, op, body, reply):
        if op == "batch" and reply["next_part"] != body["part"] + 1:
            raise CoordinatorUnready
        if op == "publish" and reply != {"gen": gen, "visible": body["through"]}:
            raise CoordinatorUnready
        if op == "delta" and (
            reply["applied"] != len(body["events"])
            or reply["visible"] not in (body["events"][-1]["seq"], body["events"][-1]["seq"] + 1)
        ):
            raise CoordinatorUnready
        self.log.finish(
            reply, body["events"] if op == "delta" and body["from"] == self.log.next_seq else None
        )
        self.ready = True
        return reply

    def _write(self, gen, op, key, body):
        if (
            op == "delta"
            and self.log.receipts(gen, "abort")
            and int(key) > self._build(gen).revision
        ):
            raise CoordinatorConflict
        if op != "begin" and (
            self.log.receipts(gen, "abort") or (op != "delta" and self.log.receipts(gen, "publish"))
        ):
            if not self.log.receipts(gen, op):
                raise CoordinatorConflict
            if op == "batch":
                raise CoordinatorConflict
        if op == "delta" and self.log.receipts(gen, "publish"):
            latest = self.log.store.run(
                lambda db, e: db.execute(
                    "SELECT gen FROM writes WHERE op='publish' AND reply IS NOT NULL ORDER BY id DESC LIMIT 1"
                ).fetchone()
            )
            if latest != (gen,):
                raise CoordinatorConflict
        cached = self.log.record(gen, op, str(key), body)
        if cached is not None:
            return cached
        self.ready = False
        try:
            reply = self.admin.call(op, body)
        except CoordinatorConflict:
            self.log.store.run(
                lambda db, e: db.execute("DELETE FROM writes WHERE reply IS NULL"), write=True
            )
            self.ready = True
            raise
        except CoordinatorUnready:
            if op == "batch":
                return self._resolve(gen, op, body)
            raise
        return self._verify(gen, op, body, reply)

    def begin(self, generation, *, parent, base_seq, schema, owner):
        with PublishLock(self.log.directory):
            self._guard()
            if (
                not valid_text(generation)
                or (parent is not None and not valid_text(parent))
                or not unsigned(base_seq)
                or not hex64(schema)
                or not hex64(owner)
            ):
                raise ValueError("begin")
            bound = self.log.store.run(
                lambda db, e: db.execute(
                    "SELECT json_extract(CAST(body AS TEXT),'$.owner') FROM writes WHERE op='begin' LIMIT 1"
                ).fetchone()
            )
            if (bound and bound[0] != owner) or (self.log.owner and self.log.owner != owner):
                raise CoordinatorConflict
            body = {
                "gen": generation,
                "parent": parent,
                "base_seq": base_seq,
                "schema": schema,
                "owner": owner,
            }
            if not self.log.receipts(generation, "begin"):
                last = self.log.store.run(
                    lambda db, e: db.execute(
                        "SELECT gen FROM writes WHERE op='publish' AND reply IS NOT NULL ORDER BY id DESC LIMIT 1"
                    ).fetchone()
                )
                if last and last[0] != parent:
                    raise CoordinatorConflict
            if not self.log.receipts(generation, "begin") and base_seq > max(0, self.log.through):
                raise SequenceGap
            self._write(generation, "begin", 0, body)
            return self._build(generation)

    def batch(self, build, rows):
        gen = build.generation
        with PublishLock(self.log.directory):
            self._check(build)
            hashes = self._hashes(gen)
            result = len(hashes)
            for part in iter_parts(rows):
                if part.sha256 in hashes:
                    result = hashes.index(part.sha256) + 1
                    continue
                body = {
                    "tx": build.tx,
                    "part": len(hashes),
                    "sha256": part.sha256,
                    "rows": part.rows,
                }
                result = self._write(gen, "batch", len(hashes), body)["next_part"]
                hashes.append(part.sha256)
            return result

    def delta(self, build, events, *, revision):
        gen = build.generation
        with PublishLock(self.log.directory):
            self._check(build)
            if not unsigned(revision) or not 1 <= revision <= build.revision + 1:
                raise SequenceGap
            if not 1 <= len(events) <= 512:
                raise ProjectionRefused("events")
            start = events[0]["seq"]
            check_events(events, start)
            body = {"gen": gen, "rev": revision, "from": start, "events": events}
            if len(encode(body)) > MAX_PART_BYTES - 256:
                raise ProjectionRefused("full_rebuild_required")
            if revision > build.revision:
                prior = self.log.receipts(gen, "delta", latest=True)
                expected = (
                    prior[-1][0]["events"][-1]["seq"] + 1
                    if prior
                    else (build.base_seq + 1 if build.base_seq else 0)
                )
                if start != expected:
                    raise SequenceGap
                if start != self.log.next_seq and self.log.replay(start, len(events)) != events:
                    raise SequenceGap
                deleted = set()
                for item in events:
                    key = item["key"]["kind"], item["key"]["id"]
                    if item["op"] == "delete":
                        deleted.add(key)
                    elif key in deleted or not self.log.store.allow_reappearance(
                        *key, self.log.instance
                    ):
                        raise CoordinatorConflict
            result = self._write(gen, "delta", revision, body)
            build.revision = max(build.revision, revision)
            return result

    def publish(self, build, *, through, counts):
        with PublishLock(self.log.directory):
            self._check(build)
            gen = build.generation
            deltas = self.log.receipts(gen, "delta", latest=True)
            covered = deltas[-1][0]["events"][-1]["seq"] if deltas else build.base_seq
            last = self.log.store.run(
                lambda db, e: db.execute(
                    "SELECT gen FROM writes WHERE op='publish' AND reply IS NOT NULL ORDER BY id DESC LIMIT 1"
                ).fetchone()
            )
            if last and last[0] not in (gen, build.parent):
                raise CoordinatorConflict
            if not unsigned(through) or through != max(0, self.log.through) or through != covered:
                raise SequenceGap
            if len(counts) != 3 or not all(map(unsigned, counts)):
                raise ValueError("counts")
            return self._write(
                gen,
                "publish",
                0,
                {
                    "tx": build.tx,
                    "parent": build.parent,
                    "through": through,
                    "counts": counts,
                    "digest": chain_digest(self._hashes(gen)),
                },
            )

    def abort(self, build):
        with PublishLock(self.log.directory):
            self._check(build)
            return self._write(build.generation, "abort", 0, {"tx": build.tx})["aborted"]

    def status(self, build):
        return self.admin.call("status", {"tx": build.tx})

    def _resolve(self, gen, op, body):
        if op in ("begin", "delta"):
            reply = self.admin.call(op, body)
        else:
            state = self.admin.call("status", {"tx": body["tx"]})
            hashes = self._hashes(gen)
            if op == "batch" and state["next_part"] == len(hashes) + 1:
                hashes.append(body["sha256"])
            if state["digest"] != chain_digest(hashes) or state["next_part"] != len(hashes):
                raise CoordinatorUnready
            if op == "batch" and len(hashes) == body["part"] + 1 and state["state"] == "building":
                reply = {"next_part": len(hashes)}
            elif (
                op == "publish"
                and state["state"] == "published"
                and state["digest"] == body["digest"]
            ):
                reply = {"gen": gen, "visible": body["through"]}
            elif op == "abort" and state["state"] == "aborted":
                reply = {"aborted": True}
            elif state["state"] in ("building", "verified"):
                reply = self.admin.call(op, body)
            else:
                raise CoordinatorUnready
        return self._verify(gen, op, body, reply)

    def recover(self, build=None):
        with PublishLock(self.log.directory):
            self.ready = False
            try:
                pending = self.log.pending()
                isolated = self.log.recovering()
                gen = pending[0] if pending else isolated or (build and build.generation)
                if not gen or (isolated and gen != isolated) or (build and build.generation != gen):
                    raise CoordinatorUnready
                self.log.isolate(gen)
                if pending:
                    gen, op, _, raw = pending
                    if build and build.generation != gen:
                        raise CoordinatorUnready
                    self._resolve(gen, op, json.loads(raw))
                    self.ready = False
                actual = self._build(gen)
                if build and actual.tx != build.tx:
                    raise CoordinatorUnready
                status = self.status(actual)
                hashes = self._hashes(gen)
                if status["next_part"] != len(hashes) or status["digest"] != chain_digest(hashes):
                    raise CoordinatorUnready
                if (status["state"] == "published") != bool(self.log.receipts(gen, "publish")) or (
                    status["state"] == "aborted"
                ) != bool(self.log.receipts(gen, "abort")):
                    raise CoordinatorUnready
                if build:
                    build.revision = actual.revision
                self.log.isolate(None)
                self.ready = True
                return status["state"]
            except (CoordinatorConflict, TombstoneUnavailable, ValueError) as exc:
                raise CoordinatorUnready from exc

    def catch_up(self, build):
        """Replay only committed events since the pinned snapshot."""
        prior = self.log.receipts(build.generation, "delta", latest=True)
        start = (
            prior[0][0]["events"][-1]["seq"] + 1
            if prior
            else (build.base_seq + 1 if build.base_seq else 0)
        )
        through = self.log.through
        while start <= through:
            events = self.log.replay(start, min(512, through - start + 1))
            while len(events) > 1 and len(encode(events)) > MAX_PART_BYTES - 2048:
                events = events[: len(events) // 2]
            if not events:
                raise SequenceGap
            self.delta(build, events, revision=build.revision + 1)
            start += len(events)
        return max(0, through)

    async def load(self, build, source):
        """Resume a full traversal only if every already acknowledged part matches."""
        from .docs import KINDS, source_parts

        counts = [0, 0, 0]
        if self.log.owner:
            from app.sync_sources import NavidromeApiSyncSource

            from .owner import OwnerChanged, owner_fingerprint

            if isinstance(source, NavidromeApiSyncSource):
                await source.probe_identity()
            identity, _ = source.delta_identity()
            if owner_fingerprint(identity, self.log.instance) != self.log.owner:
                raise OwnerChanged
        previous = self._hashes(build.generation)
        sent = 0
        async for part in source_parts(source):
            if part.part < len(previous):
                if previous[part.part] != part.sha256:
                    raise CoordinatorConflict
            elif self.batch(build, part.rows) != part.part + 1:
                raise CoordinatorConflict
            for row in part.rows:
                counts[KINDS.index(row["key"]["kind"])] += 1
            sent += 1
        if sent < len(previous):
            raise CoordinatorConflict
        return counts

    def rollback(self, build, *, counts):
        """A freshly loaded historical snapshot must never reuse an active revision."""
        if self.log.receipts(build.generation, "publish"):
            raise CoordinatorConflict
        self.catch_up(build)
        with PublishLock(self.log.directory):
            self._check(build)
            records = self.log.store.tombstones()
            keys = sorted(
                {
                    (t.kind, t.entity_id)
                    for t in records
                    if t.instance_key in ("", self.log.instance)
                }
            )
            start = self.log.next_seq
            if keys:
                events = [
                    {"seq": start + i, "key": {"kind": k, "id": ident}, "op": "delete", "doc": None}
                    for i, (k, ident) in enumerate(keys)
                ]
                self.log.store.run(lambda db, e: self.log._append(db, e, events), write=True)
        through = self.catch_up(build)
        return self.publish(build, through=through, counts=counts)
