"""One publisher per source. Intents precede RPCs and receipts follow verification."""

import json
import secrets
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from app.m4_edge.schema import SCHEMA

from .admin import (
    Admin,
    CoordinatorConflict,
    CoordinatorRejected,
    CoordinatorUnready,
    SequenceGap,
    active_revision,
    hex64,
    local_seq,
    wire_seq,
)
from .docs import (
    MAX_PART_BYTES,
    ProjectionRefused,
    canonical_doc,
    chain_digest,
    edge_budget,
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

    def __init__(self, path, *, store=None, instance_key=None, owner=None, source_identity=None):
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
        self.source_identity = source_identity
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
            self.store.run(
                lambda db, e: db.execute("""
                CREATE TABLE IF NOT EXISTS wire_v1(
                    gen TEXT PRIMARY KEY, logical INTEGER, physical INTEGER, visible INTEGER)
            """),
                write=True,
            )
            token = json.loads(self.path.read_bytes())
            self.store.run(lambda db, epoch: db.execute(
                "CREATE TABLE IF NOT EXISTS source_manifest(gen TEXT PRIMARY KEY, data BLOB, "
                "digest TEXT, chain TEXT, blocked INTEGER NOT NULL)"), write=True)
            if source_identity is not None:
                from .owner import OwnerChanged, owner_fingerprint

                try:
                    bound = owner_fingerprint(source_identity, self.instance)
                except OwnerChanged:
                    raise CoordinatorUnready from None
                if not owner or bound != owner:
                    raise CoordinatorUnready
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

    def manifest(self, gen):
        row = self.store.run(lambda db, epoch: db.execute(
            "SELECT data,digest,chain FROM source_manifest WHERE gen=?", (gen,)).fetchone())
        if row is None:
            return None
        if not row[0] or sha256(row[0]).hexdigest() != row[1]:
            raise CoordinatorUnready
        return json.loads(row[0]), row[2]

    def start_scan(self, gen):
        self.store.run(lambda db, epoch: db.execute(
            "INSERT INTO source_manifest(gen,blocked) VALUES(?,1) "
            "ON CONFLICT(gen) DO UPDATE SET blocked=1,chain=NULL", (gen,)), write=True)

    def save_scan(self, build, manifest):
        def save(db, epoch):
            data = json.dumps(dict(manifest, owner=self.owner, generation=build.generation,
                                   tx=build.tx, epoch=epoch, base=build.base_seq),
                              sort_keys=True, separators=(",", ":")).encode()
            if not db.execute("UPDATE source_manifest SET data=?,digest=? WHERE gen=? "
                              "AND (data IS NULL OR data=?)",
                              (data, sha256(data).hexdigest(), build.generation, data)).rowcount:
                raise CoordinatorConflict

        self.store.run(save, write=True)

    def finish_abort(self, build, reply, source_key):
        """Atomically settle this v1 intent and only its own scan block."""

        def save(db, epoch):
            prior = db.execute(
                "SELECT body,reply FROM writes WHERE gen=? AND op='abort'", (build.generation,)
            ).fetchone()
            if prior is not None:
                if prior[0] != encode({"tx": build.tx}):
                    raise CoordinatorConflict
                if prior[1] is not None and prior[1] != encode(reply):
                    raise CoordinatorUnready
            scan = db.execute(
                "SELECT data,digest,chain FROM source_manifest WHERE gen=? AND blocked=1",
                (build.generation,),
            ).fetchone()
            # Never re-stamp a committed abort or invalidate an already published generation.
            if scan is not None and prior is None and db.execute(
                "SELECT 1 FROM writes WHERE gen=? AND op IN ('abort','publish') "
                "AND reply IS NOT NULL", (build.generation,)
            ).fetchone() is not None:
                raise CoordinatorConflict
            if scan is not None and scan[2] is not None and scan[0] is not None:
                data = json.loads(scan[0])
                proof = data.get("proof", {})
                owner = self.owner or data.get("owner")
                hashes = [json.loads(raw)["sha256"] for (raw,) in
                    db.execute("SELECT body FROM writes WHERE gen=? AND op='batch' "
                               "AND reply IS NOT NULL ORDER BY id", (build.generation,))]
                if chain_digest(hashes) != scan[2]:
                    raise CoordinatorUnready
                data = dict(data, epoch=epoch)
                if (
                    not scan[1]
                    or sha256(scan[0]).hexdigest() != scan[1]
                    or not hex64(owner)
                    or data.get("owner") != owner
                    or data.get("generation") != build.generation
                    or data.get("tx") != build.tx
                    or data.get("base") != build.base_seq
                    or data.get("source_key", proof.get("source_key")) != source_key
                    or proof.get("source_key", source_key) != source_key
                    or not isinstance(proof.get("scan"), str)
                    or not hex64(proof["scan"])
                    or scan[2] != chain_digest(hashes)
                ):
                    raise CoordinatorUnready
            else:
                data = dict(owner=self.owner, generation=build.generation,
                            tx=build.tx, epoch=epoch, base=build.base_seq,
                            source_key=source_key)
            data = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
            db.execute(
                "INSERT OR REPLACE INTO writes(gen,op,k,body,reply) VALUES(?,'abort','0',?,?)",
                (build.generation, encode({"tx": build.tx}), encode(reply)),
            )
            db.execute(
                "UPDATE source_manifest SET data=?,digest=?,blocked=0 WHERE gen=? AND blocked=1",
                (data, sha256(data).hexdigest(), build.generation),
            )
            # The per-intent fence is idempotent; redoing settlement must not advance epoch.
            if prior is None or db.execute(
                "SELECT 1 FROM catalog_deletion WHERE kind='abort' AND entity_id=? "
                "AND instance_key=?", (build.generation, self.instance)
            ).fetchone() is None:
                db.execute(
                    "INSERT OR REPLACE INTO catalog_deletion VALUES(?,?,?,?)",
                    ("abort", build.generation, epoch + 1, self.instance),
                )
                db.execute(
                    "INSERT OR REPLACE INTO deletion_seq VALUES(?,?,?,?)",
                    ("abort", build.generation, self.instance, 0),
                )
                db.execute("UPDATE deletion_state SET epoch=epoch+1")

        self.store.run(save, write=True)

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
        wire_seq(events[-1]["seq"])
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

    def record(self, gen, op, key, body, forward=None):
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

            if forward:
                # Persist the child-to-parent batch key with the RPC intent.
                child, revision = forward
                db.execute(
                    "INSERT INTO writes(gen,op,k,body,reply) VALUES(?,'forward',?,?,?)",
                    (
                        child,
                        str(revision),
                        encode(sha256(encode(body)).hexdigest()),
                        encode(int(key)),
                    ),
                )

        return self.store.run(prepare, write=True)

    def binding(self, gen):
        return self.store.run(
            lambda db, e: db.execute(
                "SELECT logical,physical,visible FROM wire_v1 WHERE gen=?", (gen,)
            ).fetchone()
        )

    def legacy(self, gen):
        return self.store.run(
            lambda db, e: db.execute(
                "SELECT k FROM writes WHERE gen=? AND op='begin'", (gen,)
            ).fetchone()
        ) == ("legacy-local",)

    def versioned(self, gen):
        return self.store.run(
            lambda db, e: db.execute(
                "SELECT k FROM writes WHERE gen=? AND op='begin'", (gen,)
            ).fetchone()
        ) == ("wire-v1",)

    def finish(self, reply, events=None, physical=None):
        def save(db, e):
            db.execute("UPDATE source_manifest SET blocked=0 WHERE EXISTS "
                       "(SELECT 1 FROM writes WHERE op='publish' AND reply IS NULL "
                       "AND gen=source_manifest.gen)")
            if events:
                self._append(db, e, events)
            if physical is not None:
                db.execute(
                    """INSERT OR REPLACE INTO wire_v1
                    SELECT gen,CASE WHEN op='publish' THEN COALESCE(
                        (SELECT MAX(CAST(f.k AS INTEGER)) FROM writes f
                         WHERE f.gen=w.gen AND f.op='forward'), 0)
                        ELSE CAST(k AS INTEGER) END,?,? FROM writes w WHERE reply IS NULL""",
                    (physical, reply["visible"]),
                )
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
    physical: int | None = None
    wire: bool = False


class Coordinator:
    CoordinatorUnready = CoordinatorUnready
    CoordinatorConflict = CoordinatorConflict
    CoordinatorRejected = CoordinatorRejected
    SequenceGap = SequenceGap

    def __init__(
        self, socket_path, *, log, uid=None, query_path=None, enrich=None, max_dangling_edge_bps=50
    ):
        self.max_dangling_edge_bps = edge_budget(max_dangling_edge_bps)
        self.query_path = query_path or Path(socket_path).with_name("query.sock")
        self.enrich = enrich
        self.admin = Admin(socket_path, uid)
        self.log = log
        self._ready = not log.pending()

    @classmethod
    def for_source(
        cls,
        socket_path,
        directory,
        identity,
        *,
        index_identity,
        bootstrap=False,
        uid=None,
        query_path=None,
        enrich=None,
        max_dangling_edge_bps=50,
    ):
        """Bind only a fresh source directory or a previously provisioned one."""
        from .owner import OwnerStore

        edge_budget(max_dangling_edge_bps)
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
            source_identity=identity,
        )
        return cls(
            socket_path, log=log, uid=uid, query_path=query_path, enrich=enrich,
            max_dangling_edge_bps=max_dangling_edge_bps,
        )

    @property
    def ready(self):
        try:
            self._guard()
            if self.log.store.run(lambda db, epoch: db.execute(
                    "SELECT 1 FROM source_manifest WHERE blocked=1 LIMIT 1").fetchone()):
                return False
            gen = self._active()
            if gen is None:
                return self.log.through == -1 and not self.log.store.run(
                    lambda db, e: db.execute(
                        "SELECT 1 FROM writes WHERE op='begin' AND k='wire-v1' LIMIT 1"
                    ).fetchone()
                )
            build = self._build(gen)
            return not build.wire or self.log.binding(gen)[2] == wire_seq(self.log.through)
        except (TombstoneUnavailable, CoordinatorUnready, CoordinatorConflict, ValueError):
            return False

    @ready.setter
    def ready(self, value):
        self._ready = value

    def _guard(self):
        if not self._ready or self.log.pending() or self.log.recovering() is not None:
            raise CoordinatorUnready

    def _build(self, gen):
        receipts = self.log.receipts(gen, "begin")
        if not receipts:
            raise CoordinatorConflict
        body, result = receipts[0]
        wire = self.log.versioned(gen)
        if not wire and (body["schema"] == SCHEMA or not self.log.legacy(gen)):
            raise CoordinatorUnready
        binding = self.log.binding(gen)
        if wire and bool(binding) != bool(self.log.receipts(gen, "publish")):
            raise CoordinatorUnready
        last = self.log.store.run(
            lambda db, e: db.execute(
                "SELECT k FROM writes WHERE gen=? AND op IN ('delta','forward') AND reply IS NOT NULL ORDER BY id DESC LIMIT 1",
                (gen,),
            ).fetchone()
        )
        logical = int(last[0]) if last else 0
        if binding and binding[0] != logical:
            raise CoordinatorUnready
        if wire and not binding and not body["parent"]:
            queued = self.log.receipts(gen, "queue", latest=True)
            if queued:
                logical = queued[0][0]["revision"]
        return Build(
            gen,
            body["parent"],
            local_seq(body["base_seq"]) if wire else body["base_seq"],
            result["tx"],
            logical,
            binding[1] if binding else None,
            wire,
        )

    def _lease(self, gen, visible):
        return active_revision(self.query_path, self.admin.uid, gen, visible)

    def _active(self):
        row = self.log.store.run(
            lambda db, e: db.execute(
                "SELECT gen FROM writes WHERE op='publish' AND reply IS NOT NULL ORDER BY id DESC LIMIT 1"
            ).fetchone()
        )
        return row[0] if row else None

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
        wire = self.log.versioned(gen)
        physical = None
        events = None
        if op == "delta":
            events = body["events"]
            if reply["applied"] != len(events) or reply["visible"] != events[-1]["seq"] + int(
                not wire
            ):
                raise CoordinatorUnready
            if wire:
                events = [dict(e, seq=local_seq(e["seq"])) for e in events]
            if events[0]["seq"] != self.log.next_seq:
                if self.log.replay(events[0]["seq"], len(events)) != events:
                    raise SequenceGap
                events = None
        if wire and op in ("publish", "delta"):
            physical = self._lease(gen, reply["visible"])
            if op == "delta" and physical != body["rev"] + 1:
                raise CoordinatorUnready
        self.log.finish(reply, events, physical)
        self.ready = True
        return reply

    def _write(self, gen, op, key, body, forward=None):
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
        cached = self.log.record(gen, op, str(key), body, forward)
        if cached is not None:
            return cached
        self.ready = False
        try:
            reply = self.admin.call(op, body)
        except CoordinatorConflict:

            def discard(db, epoch):
                db.execute("DELETE FROM writes WHERE reply IS NULL")
                if forward:
                    db.execute("DELETE FROM writes WHERE gen=? AND op='forward' AND k=?", forward)

            self.log.store.run(discard, write=True)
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
            # Only unbound, non-v1 admin journals support the original local
            # staging protocol. Never negotiate an offset after a failed RPC.
            wire = schema == SCHEMA
            if self.log.owner and not wire:
                raise CoordinatorConflict
            if wire:
                if (
                    type(base_seq) is int
                    and base_seq == 0
                    and (parent is None or self.log.through == -1)
                ):
                    base_seq = -1
                base_seq = wire_seq(base_seq)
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
            if self.log.receipts(generation, "begin"):
                old = self._build(generation)
                if old.wire != wire:
                    raise CoordinatorConflict
            elif self._active() != parent:
                raise CoordinatorConflict
            elif wire:
                if parent is None:
                    if base_seq != 0:
                        raise SequenceGap
                elif base_seq != wire_seq(self.log.through):
                    raise SequenceGap
                else:
                    active = self._build(parent)
                    if not active.wire or self._flush(active) != base_seq:
                        raise CoordinatorUnready
            elif base_seq > max(0, self.log.through):
                raise SequenceGap
            self._write(generation, "begin", "wire-v1" if wire else "legacy-local", body)
            return self._build(generation)

    def batch(self, build, rows):
        gen = build.generation
        with PublishLock(self.log.directory):
            self._check(build)
            hashes = self._hashes(gen)
            result = len(hashes)

            def reject(row_index, field):
                return CoordinatorRejected(
                    "batch", 422, "schema", None, part=len(hashes), row_index=row_index, field=field
                )

            for part in iter_parts(rows, reject=reject):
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
            if build.wire:
                events = [
                    dict(e, doc=[canonical_doc(row) for row in e["doc"]] if e["doc"] else None)
                    for e in events
                ]
                if self._active() != gen:
                    if (
                        build.physical is not None
                        or build.parent != self._active()
                        or self.log.receipts(gen, "abort")
                    ):
                        raise CoordinatorConflict
                    if build.parent:
                        active = self._build(build.parent)
                        if revision <= build.revision:
                            if (
                                self._lease(active.generation, self.log.binding(build.parent)[2])
                                != active.physical
                            ):
                                raise CoordinatorConflict
                            return self._forward_reply(build, events, revision)
                        reply = self._send(active, events, active.revision + 1, (gen, revision))
                        build.revision = revision
                        return reply
                    wire_seq(events[-1]["seq"])
                    if len(encode(events)) > MAX_PART_BYTES - 2048:
                        raise ProjectionRefused("full_rebuild_required")
                    receipt = {"queued": len(events), "visible": 0}

                    def enqueue(db, epoch):
                        if revision <= build.revision:
                            prior = db.execute(
                                "SELECT body FROM writes WHERE gen=? AND op='queue' AND k=?",
                                (gen, str(revision)),
                            ).fetchone()
                            if not prior or json.loads(prior[0]) != intent:
                                raise CoordinatorConflict
                            return
                        self.log._append(db, epoch, events)
                        db.execute(
                            "INSERT INTO writes(gen,op,k,body,reply) VALUES(?,'queue',?,?,?)",
                            (gen, str(revision), encode(intent), encode(receipt)),
                        )

                    intent = {
                        "revision": revision,
                        "start": start,
                        "count": len(events),
                        "digest": sha256(encode(events)).hexdigest(),
                    }
                    self.log.store.run(enqueue, write=True)
                    build.revision = max(build.revision, revision)
                    return receipt
                return self._send(build, events, revision)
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

    def _forward_reply(self, build, events, revision):
        # Resolve only a committed parent receipt. Never turn a retry into a new RPC.
        row = self.log.store.run(
            lambda db, e: db.execute(
                """SELECT f.body,d.body,d.reply FROM writes f JOIN writes d
                   ON d.gen=? AND d.op='delta' AND d.k=CAST(f.reply AS TEXT)
                   WHERE f.gen=? AND f.op='forward' AND f.k=? AND d.reply IS NOT NULL""",
                (build.parent, build.generation, str(revision)),
            ).fetchone()
        )
        converted = [dict(event, seq=wire_seq(event["seq"])) for event in events]
        if (
            not row
            or json.loads(row[0]) != sha256(row[1]).hexdigest()
            or encode(json.loads(row[1])["events"]) != encode(converted)
        ):
            raise CoordinatorConflict
        return json.loads(row[2])

    def _send(self, build, events, revision, forward=None):
        gen = build.generation
        start = events[0]["seq"]
        check_events(events, start)
        logical, physical, visible = self.log.binding(gen)
        if (
            physical >= 2**63 - 1
            or build.physical != physical
            or self._lease(gen, visible) != physical
        ):
            raise CoordinatorConflict
        if revision <= logical:
            stored = self.log.store.run(
                lambda db, e: db.execute(
                    "SELECT body FROM writes WHERE gen=? AND op='delta' AND k=?",
                    (gen, str(revision)),
                ).fetchone()
            )
            if not stored:
                return self._forward_reply(build, events, revision)
            physical = json.loads(stored[0])["rev"]
        else:
            if revision != logical + 1 or wire_seq(start) != visible + 1:
                raise SequenceGap
            if start != self.log.next_seq:
                if self.log.replay(start, len(events)) != events:
                    raise SequenceGap
            else:
                deleted = set()
                for item in events:
                    key = item["key"]["kind"], item["key"]["id"]
                    if item["op"] == "delete":
                        deleted.add(key)
                    elif key in deleted or not self.log.store.allow_reappearance(
                        *key, self.log.instance
                    ):
                        raise CoordinatorConflict
        converted = [
            dict(
                e,
                seq=wire_seq(e["seq"]),
                doc=[canonical_doc(row) for row in e["doc"]] if e["doc"] else None,
            )
            for e in events
        ]
        body = {"gen": gen, "rev": physical, "from": wire_seq(start), "events": converted}
        if len(encode(body)) > MAX_PART_BYTES - 256:
            raise ProjectionRefused("full_rebuild_required")
        reply = self._write(gen, "delta", revision, body, forward)
        build.revision, build.physical, _ = self.log.binding(gen)
        return reply

    def _flush(self, active):
        """Called under the publication lock, including during crash recovery."""
        gen = active.generation
        _, rev, visible = self.log.binding(gen)
        target = wire_seq(self.log.through)
        if visible > target or self._lease(gen, visible) != rev:
            raise CoordinatorConflict
        while visible < target:
            queued = self.log.store.run(
                lambda db, e: db.execute(
                    "SELECT body FROM writes WHERE gen=? AND op='queue' AND k=?",
                    (gen, str(active.revision + 1)),
                ).fetchone()
            )
            limit = min(512, target - visible)
            if queued:
                intent = json.loads(queued[0])
                if intent["start"] == visible:
                    limit = intent["count"]
            events = self.log.replay(visible, limit)
            while len(events) > 1 and len(encode(events)) > MAX_PART_BYTES - 2048:
                events = events[: len(events) // 2]
            if (
                queued
                and intent["start"] == visible
                and sha256(encode(events)).hexdigest() != intent["digest"]
            ):
                raise CoordinatorUnready
            if not events or events[0]["seq"] != visible:
                raise SequenceGap
            visible = self._send(active, events, active.revision + 1)["visible"]
        return visible

    def _publish_wire(self, build, through, counts):
        gen = build.generation
        target = wire_seq(self.log.through)
        if type(through) is int and through == 0 and target == 0:
            through = -1
        if wire_seq(through) != target:
            raise SequenceGap
        active = self._active()
        if build.physical is not None:
            if active != gen:
                raise CoordinatorConflict
            prior = self.log.receipts(gen, "publish")[0][0]
            if prior["counts"] != counts:
                raise CoordinatorConflict
        else:
            if active != build.parent:
                raise CoordinatorConflict
            visible = self._flush(self._build(active)) if active else 0
            self._write(
                gen,
                "publish",
                0,
                {
                    "tx": build.tx,
                    "parent": active,
                    "through": visible,
                    "counts": counts,
                    "digest": chain_digest(self._hashes(gen)),
                },
            )
            build.revision, build.physical, _ = self.log.binding(gen)
        return {"gen": gen, "visible": self._flush(build)}

    def publish(self, build, *, through, counts):
        with PublishLock(self.log.directory):
            self._check(build)
            gen = build.generation
            loaded = self.log.manifest(gen)
            if loaded and (loaded[0]["tx"] != build.tx or loaded[1] != chain_digest(self._hashes(gen))):
                raise CoordinatorConflict
            if build.wire:
                if len(counts) != 3 or not all(map(unsigned, counts)):
                    raise ValueError("counts")
                return self._publish_wire(build, through, counts)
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

    def _abort_wire(self, build):
        from .owner import owner_fingerprint

        gen = build.generation
        if (
            not build.wire
            or not hex64(self.log.owner)
            or not valid_text(self.log.instance)
            or owner_fingerprint(self.log.source_identity, self.log.instance) != self.log.owner
            or self._build(gen) != build
        ):
            raise CoordinatorUnready
        [(begin, reply)] = self.log.receipts(gen, "begin")
        if (
            begin != dict(gen=gen, parent=build.parent, base_seq=wire_seq(build.base_seq),
                          schema=SCHEMA, owner=self.log.owner)
            or reply != {"tx": build.tx}
        ):
            raise CoordinatorUnready
        source_key = self.log.source_identity.source_key
        hashes = self._hashes(gen)
        digest = chain_digest(hashes)
        def scan(db):
            return db.execute(
                "SELECT data,chain FROM source_manifest WHERE gen=? AND blocked=1", (gen,)
            ).fetchone()

        def verified_scan(db, epoch):
            row = scan(db)
            if row is None:
                return None
            if row[1] != digest:
                raise CoordinatorConflict
            if row[0] is not None:
                data = json.loads(row[0])
                proof = data.get("proof", {})
                if (
                    data.get("generation") != gen
                    or data.get("owner") != self.log.owner
                    or data.get("tx") != build.tx
                    or data.get("source_key", proof.get("source_key")) != source_key
                    or proof.get("source_key", source_key) != source_key
                    or not isinstance(proof.get("scan"), str)
                    or not hex64(proof["scan"])
                ):
                    raise CoordinatorUnready
            return row

        self.log.store.run(verified_scan)
        cached = self.log.receipts(gen, "abort")
        if cached:
            [(intent, reply)] = cached
            if intent != {"tx": build.tx} or reply != {"aborted": True}:
                raise CoordinatorUnready
            self.log.finish_abort(build, reply, source_key)
            return True
        try:
            receipt = self.admin.call("abort", {"tx": build.tx})
        except CoordinatorUnready:
            # A lost or refused call may have reached Rust. Close without guessing.
            self.ready = False
            if self.log.pending() is None:
                self.log.record(gen, "abort", "0", {"tx": build.tx})
            raise
        if receipt != {"aborted": True}:
            raise CoordinatorUnready
        self.ready = False
        self.log.finish_abort(build, receipt, source_key)
        self.ready = True
        return True

    def abort(self, build):
        with PublishLock(self.log.directory):
            self._check(build)
            if build.wire:
                return self._abort_wire(build)
            if self.log.pending() is not None:
                raise CoordinatorUnready
            return self._write(build.generation, "abort", 0, {"tx": build.tx})["aborted"]

    def status(self, build):
        return self.admin.call("status", {"tx": build.tx})

    def _resolve(self, gen, op, body):
        if op in ("begin", "delta"):
            if op == "delta" and self.log.versioned(gen):
                binding = self.log.binding(gen)
                if (
                    not binding
                    or self._active() != gen
                    or binding[1:] != (body["rev"], local_seq(body["from"]))
                ):
                    raise CoordinatorUnready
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

    def _abort_reply(self, build, gen, raw, status):
        from .owner import owner_fingerprint

        tx = json.loads(raw)
        hashes = self._hashes(gen)
        digest = chain_digest(hashes)
        scan = self.log.manifest(gen)
        if self._build(gen) != build:
            raise CoordinatorConflict
        remote_state = status.get("state") if isinstance(status, dict) else None
        if (
            not hex64(self.log.owner)
            or not valid_text(self.log.instance)
            or owner_fingerprint(self.log.source_identity, self.log.instance) != self.log.owner
            or json.loads(encode(tx)) != {"tx": build.tx}
            or remote_state not in ("aborted", "building", "verified")
            or status != dict(next_part=len(hashes), digest=digest, state=remote_state)
            or self.log.receipts(gen, "abort")
            or self.log.receipts(gen, "publish")
            or not scan
            or scan[1] != digest
        ):
            raise CoordinatorConflict
        manifest = scan[0]
        proof = manifest.get("proof", {})
        source_key = self.log.source_identity.source_key
        if (
            manifest.get("owner") != self.log.owner
            or manifest.get("generation") != gen
            or manifest.get("tx") != build.tx
            or manifest.get("base") != build.base_seq
            or manifest.get("source_key", proof.get("source_key")) != source_key
            or proof.get("source_key", source_key) != source_key
            or not isinstance(proof.get("scan"), str)
            or not hex64(proof["scan"])
        ):
            raise CoordinatorUnready
        if remote_state == "aborted":
            return {"aborted": True}
        reply = self.admin.call("abort", {"tx": build.tx})
        if reply != {"aborted": True}:
            raise CoordinatorUnready
        return reply

    def recover(self, build=None):
        with PublishLock(self.log.directory):
            pending = self.log.pending()
            isolated = self.log.recovering()
            active = self._active()
            if pending:
                self.ready = False
            # A retired target has no authority to fence the current publisher.
            # Never clear a pending RPC, even when its generation looks stale.
            if active and not pending:

                def retired(gen):
                    return gen != active and (
                        self.log.receipts(gen, "publish")
                        or not (self.log.versioned(gen) or self.log.legacy(gen))
                    )

                if isolated and retired(isolated):
                    self.log.isolate(None)
                    isolated = None
                if build and retired(build.generation):
                    raise CoordinatorUnready
            self.ready = False
            try:
                if not pending and isolated and isolated != self._active() and not self._build(isolated).wire:
                    self.log.isolate(None)
                    isolated = None
                gen = (
                    pending[0]
                    if pending
                    else isolated or (build and build.generation) or self._active()
                )
                if not gen or (isolated and gen != isolated) or (build and build.generation != gen):
                    raise CoordinatorUnready
                self.log.isolate(gen)
                if not self.log.versioned(gen) and not self.log.legacy(gen):
                    raise CoordinatorUnready
                if pending:
                    gen, op, _, raw = pending
                    if build and build.generation != gen:
                        raise CoordinatorUnready
                    body = json.loads(raw)
                    actual = self._build(gen)
                    if op == "abort" and actual.wire:
                        if build is not None and actual != build:
                            raise CoordinatorConflict
                        # The persisted status must belong to this exact intent, not a name/tx alone.
                        state = self.admin.call("status", body)
                        reply = self._abort_reply(actual, gen, raw, state)
                        self.log.finish_abort(actual, reply, self.log.source_identity.source_key)
                    else:
                        self._resolve(gen, op, body)
                else:
                    # The fresh caller no longer owns the pending identity. Do not
                    # reinterpret its retry as a request for another generation.
                    if build and self._build(gen) != build:
                        raise CoordinatorConflict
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
                if actual.wire and status["state"] == "published":
                    if gen != self._active():
                        raise CoordinatorUnready
                    self._flush(actual)
                if build:
                    build.physical = actual.physical
                    build.revision = actual.revision
                self.log.isolate(None)
                self.ready = True
                return status["state"]
            except (CoordinatorConflict, TombstoneUnavailable, ValueError) as exc:
                raise CoordinatorUnready from exc

    def catch_up(self, build):
        """Replay only committed events since the pinned snapshot."""
        if build.wire:
            with PublishLock(self.log.directory):
                self._check(build)
                active = self._active()
                if active not in (build.generation, build.parent):
                    raise CoordinatorConflict
                if active:
                    self._flush(build if active == build.generation else self._build(active))
                return self.log.through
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

        def check_owner(identity):
            from .owner import OwnerChanged, owner_fingerprint

            if owner_fingerprint(identity, self.log.instance) != self.log.owner:
                raise OwnerChanged

        with PublishLock(self.log.directory):
            self._check(build)
            self.log.start_scan(build.generation)
        previous = self._hashes(build.generation)
        sent = 0
        async for part in source_parts(
            source, enrich=self.enrich, check_owner=check_owner if self.log.owner else None,
            max_dangling_edge_bps=self.max_dangling_edge_bps,
            save_manifest=lambda data: self.log.save_scan(
                build, dict(data, proof=source.source_proof())
            ),
        ):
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
        chain = chain_digest(self._hashes(build.generation))
        self.log.store.run(lambda db, epoch: db.execute(
            "UPDATE source_manifest SET chain=? WHERE gen=?", (chain, build.generation)), write=True)
        return counts

    def rollback(self, build, *, counts):
        """A freshly loaded historical snapshot must never reuse an active revision."""
        if self.log.receipts(build.generation, "publish"):
            raise CoordinatorConflict
        staged = self.log.manifest(build.generation)
        if staged and not staged[1]:
            raise CoordinatorUnready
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
            if keys and staged:
                history = self.log.store.run(lambda db, epoch: db.execute(
                    "SELECT gen FROM writes WHERE op='publish' AND reply IS NOT NULL").fetchall())
                manifests = [self.log.manifest(gen) for (gen,) in history]
                if not manifests or not all(manifests):
                    raise CoordinatorUnready
                published = set()
                for manifest, chain in manifests:
                    if not chain or manifest["source_key"] != staged[0]["source_key"]:
                        raise CoordinatorUnready
                    published.update((kind, ident) for _, kind, ident, state in manifest["states"]
                                     if state in ("C", "S", "V"))
                survivors = {(kind, ident) for _, kind, ident, _ in staged[0]["states"]}
                if survivors.intersection(keys):
                    raise CoordinatorConflict
                keys = [key for key in keys if key in published]
            if keys:
                events = [
                    {"seq": start + i, "key": {"kind": k, "id": ident}, "op": "delete", "doc": None}
                    for i, (k, ident) in enumerate(keys)
                ]
                self.log.store.run(lambda db, e: self.log._append(db, e, events), write=True)
        through = self.catch_up(build)
        return self.publish(build, through=through, counts=counts)
