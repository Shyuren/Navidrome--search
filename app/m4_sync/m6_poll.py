"""Opt-in M6 single-writer poller. One SQLite file per pinned source scope.

The caller seeds a verified full checkpoint and supplies the mounted projection
and independent shadow probe. Local seq starts at -1. Only Coordinator translates
events into wire space and owns leases, recovery and the Rust compact boundary.
"""

import json
import sqlite3
import time
from contextlib import closing, contextmanager
from dataclasses import replace
from hashlib import sha256

import httpx

from app.catalog_delta import batch_records, confirmed_inventory, manifest_difference, record_ref
from app.catalog_models import EntityRef
from app.m5_kb.m6_contract import (
    DELTA_BATCH_MAX,
    MAX_FULL_INVENTORY_AGE_HOURS,
    CandidatePlan,
    StagedDelta,
)

from app.sync_sources import CatalogDigest, Inventory, batch_digest

from .admin import wire_seq
from .docs import KINDS, MAX_PART_BYTES, ProjectionRefused, encode
from .docs import validate_projection as validate_projection
from .incremental import approved_deletions, events_for, inventory_matches, scan
from .isolation import Projection, evidence
from .m6_quarantine import NATIVE_D_MAX, QuarantineError, QuarantineFrozen, QuarantineSyncSource


def _digest(value):
    return sha256(encode(value)).hexdigest()


def _key(key):
    return key["kind"] + ":" + key["id"]


def _scope(cp):
    return (cp["source_instance"], cp["owner_fingerprint"], cp["proof"]["source_key"], 1)


# 按来源、owner、凭据和原生 D 集合逐项核对，任一漂移立刻冻结增量
def _identity(cp, source, gate):
    identity, proof = source.delta_identity()
    instance, owner, _, _ = _scope(cp)
    gate.verify_owner(identity)
    previous = gate.api_proof(cp["proof"])
    key = previous["source_key"]
    if (
        manifest_difference(previous, proof)
        or not all(
            (
                instance,
                owner,
                key,
                gate.user,
                gate.canonical_url,
                cp["epoch"],
                cp["kb_version"],
                cp["bindings_digest"],
                cp["proof"]["inventory_digest"],
            )
        )
        or gate.instance != instance
        or gate.owner_fingerprint != owner
        or identity.source_key != key
        or key != gate.api_key
        or proof["source_key"] != key
        or gate.user != identity.navidrome_user
        or gate.canonical_url != proof["canonical_url"]
        or len(gate.native_d_keys) != NATIVE_D_MAX
        or gate.native_d_keys != set(map(tuple, cp["native_d_keys"]))
        or gate.hidden_keys != gate.native_d_keys
    ):
        raise QuarantineFrozen("identity")
    gate.verify_identity(libraries=proof["libraries"])
    gate.verify_proof(cp["proof"], baseline=False)


# 用单行 checkpoint + 唯一 pending 索引保证单写者顺序推进，丢回执时按摘要原样重放
class Outbox:
    def __init__(self, path):
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS checkpoint(
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), body BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS outbox(
                digest TEXT PRIMARY KEY, expected BLOB, candidate BLOB, events BLOB,
                albums BLOB, state TEXT, receipt BLOB);
            CREATE UNIQUE INDEX IF NOT EXISTS one_pending ON outbox(state) WHERE state='pending';
            CREATE TABLE IF NOT EXISTS fences(kind TEXT,id TEXT,reason TEXT,PRIMARY KEY(kind,id));
        """)

    @contextmanager
    def write(self):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            yield self.db

    def current(self):
        row = self.db.execute("SELECT body FROM checkpoint").fetchone()
        return json.loads(row[0]) if row else None

    def check(self, cp):
        if self.current() != cp or cp.get("disabled") or cp.get("frozen"):
            raise QuarantineFrozen("checkpoint")

    def begin(self, cp):
        with self.write() as db:
            db.execute("INSERT OR IGNORE INTO checkpoint VALUES(1,?)", (encode(cp),))
            self.check(cp)
            if db.execute("SELECT 1 FROM outbox WHERE state='pending'").fetchone():
                raise QuarantineFrozen("pending")

    def freeze(self, reason, *, disabled=False, refs=()):
        with self.write() as db:
            old = self.current()
            old.update(frozen=True, reason=reason, disabled=disabled or old.get("disabled", False))
            db.execute("UPDATE checkpoint SET body=?", (encode(old),))
            db.executemany(
                "INSERT OR REPLACE INTO fences VALUES(?,?,?)",
                [(kind, ident, reason) for kind, ident in refs],
            )

    def readable(self, kind, ident):
        cp = self.current()
        return bool(
            cp
            and not cp.get("frozen")
            and not cp.get("disabled")
            and not self.db.execute(
                "SELECT 1 FROM fences WHERE kind=? AND id=?", (kind, ident)
            ).fetchone()
        )

    def pending(self):
        row = self.db.execute(
            "SELECT expected,candidate,events,albums,digest FROM outbox WHERE state='pending'"
        ).fetchone()
        if not row:
            return None
        old, new, events, albums = map(json.loads, row[:4])
        staged = _stage(old, new, events, albums)
        if staged.digest != row[4]:
            raise QuarantineFrozen("digest")
        return staged

    # 先把待发批次和删除围栏同事务落盘，避免发往 Rust 前崩溃导致已删实体重新可见
    def save(self, cp, new, events, albums):
        staged = _stage(cp, new, events, albums)
        with self.write() as db:
            self.check(cp)
            if not events:
                # Repeated no-op scans can have identical bytes, including H.
                db.execute("DELETE FROM outbox WHERE state='done' AND digest=?", (staged.digest,))
            db.execute(
                "INSERT INTO outbox VALUES(?,?,?,?,?,'pending',NULL)",
                (staged.digest, encode(cp), encode(new), encode(events), encode(albums)),
            )
            db.executemany(
                "INSERT OR REPLACE INTO fences VALUES(?,?,'delete')",
                [(e["key"]["kind"], e["key"]["id"]) for e in events if e["op"] == "delete"],
            )
        return staged

    # empty/shadow/receipt/checkpoint 多属可重试或待人工确认边界，保留旧水位不强行覆盖冻结原因
    def publish(self, coordinator, build, *, source, gate, shadow, snapshot_matches):
        try:
            return self._publish(
                coordinator,
                build,
                source=source,
                gate=gate,
                shadow=shadow,
                snapshot_matches=snapshot_matches,
            )
        except QuarantineError as exc:
            if exc.reason not in {"empty", "shadow", "receipt", "checkpoint"}:
                self.freeze(exc.reason)
            raise

    def _publish(self, coordinator, build, *, source, gate, shadow, snapshot_matches):
        """Replay the persisted body after Coordinator.recover on lost ACK.

        shadow(build, events, visible) must verify both indexes, including removed
        edges and the binding snapshot. False or an exception keeps the old H.
        """
        with self.write() as db:
            staged = self.pending()
            if staged is None:
                raise QuarantineFrozen("empty")
            old, new = map(
                json.loads,
                db.execute(
                    "SELECT expected,candidate FROM outbox WHERE digest=?", (staged.digest,)
                ).fetchone(),
            )
            self.check(old)
            _identity(old, source, gate)
            if gate.journal_identity is not None and (
                getattr(coordinator.log, "source_identity", None) != gate.journal_identity
            ):
                raise QuarantineFrozen("journal_identity")
            events = list(staged.events)
            if (
                not build.wire
                or build.generation != staged.generation
                or coordinator.log.instance != old["source_instance"]
                or coordinator.log.owner != old["owner_fingerprint"]
                or coordinator._active() != build.generation
            ):
                raise QuarantineFrozen("generation")
            gate.check_public_rows(r for e in events for r in e["doc"] or ())
            before = old["logical_rev"], old["physical_rev"], wire_seq(old["seq"])
            expected = new["logical_rev"], new["physical_rev"], wire_seq(new["seq"])
            if coordinator.log.binding(build.generation) not in (before, expected):
                raise QuarantineFrozen("revision")
            if snapshot_matches(old, json.loads(encode(events))) is not True:
                raise CandidateRequired(staged)
            visible = wire_seq(new["seq"])
            reply = {}
            if events:
                reply = coordinator.delta(build, events, revision=new["logical_rev"])
                if reply["applied"] != len(events) or reply["visible"] != visible:
                    raise QuarantineFrozen("receipt")
            # 必须等 Rust 回执、租约与影索引三处一致后才推进 checkpoint，否则旧水位不动
            if (
                coordinator.log.binding(build.generation) != expected
                or coordinator._lease(build.generation, visible) != expected[1]
                or shadow(build, events, visible) is not True
                or coordinator.log.binding(build.generation) != expected
            ):
                raise QuarantineFrozen("shadow")
            db.execute(
                "UPDATE outbox SET state='done',receipt=? WHERE digest=?",
                (encode(reply), staged.digest),
            )
            db.execute("UPDATE checkpoint SET body=?", (encode(new),))
            db.executemany(
                "DELETE FROM fences WHERE kind=? AND id=? AND reason='delete'",
                [(e["key"]["kind"], e["key"]["id"]) for e in events if e["op"] == "put"],
            )
            return staged


def _stage(old, new, events, albums):
    return StagedDelta(
        events,
        albums,
        (*_scope(old), new["updated_at"]),
        _digest([old, new, events, albums]),
        old["generation"],
        new["logical_rev"],
        new["seq"],
        old["epoch"],
    )


class CandidateRequired(ProjectionRefused):
    """An indivisible closure must be handed to T-27d, never partially sent."""

    def __init__(self, staged):
        self.staged = staged
        super().__init__("candidate_required")


def candidate_plan(staged, generation, *, kb_version, bindings_digest):
    if not generation or generation == staged.generation or not bindings_digest:
        raise ProjectionRefused("candidate")
    return CandidatePlan(
        generation,
        staged.generation,
        staged.affected_albums,
        staged.checkpoint,
        kb_version,
        bindings_digest,
        {"delta": staged.digest, "bindings": bindings_digest},
    )


# 两遍全量物理盘点：内容摘要与总数完全一致后，才允许后续增量凭它确认真删除
async def inventory_pair(source, gate):
    """Enumerate physical IDs twice; hash content before accepting absence."""
    wrapped = (
        source if isinstance(source, QuarantineSyncSource) else QuarantineSyncSource(source, gate)
    )
    if wrapped.gate is not gate:
        raise QuarantineFrozen("gate")
    gate.pass_reports.clear()
    passes = []
    expected = None
    for _ in range(2):
        await wrapped.probe_identity()
        _, identity = wrapped.delta_identity()
        wrapped.source._coverage_totals.clear()
        digest = CatalogDigest()
        ids = {k: [] for k in KINDS}
        observed = set()
        with closing(sqlite3.connect("")) as db:
            inventory = Inventory(db)
            async for batch in wrapped.iter_full_batches(expected_totals=expected):
                batch_digest(batch, digest)
                for record in batch_records(batch):
                    ref = record_ref(record)
                    ids[ref.kind].append(ref.upstream_id)
                    if record.library_id is not None:
                        observed.add(record.library_id)
                    inventory.add(ref.kind, ref.upstream_id, record.library_id)
            counts, signature = inventory.summary(gate.api_key, [1])
        await wrapped.probe_identity()
        if (
            identity != wrapped.delta_identity()[1]
            or observed != {1}
            or counts != wrapped.source._coverage_totals
            or any(counts[k] != len(ids[k]) or not ids[k] for k in KINDS)
        ):
            raise QuarantineFrozen("inventory_coverage")
        proof = dict(
            identity,
            observed_libraries=[1],
            counts=counts,
            authoritative_counts=counts,
            scan=digest.hexdigest(),
            inventory_digest=signature,
        )
        passes.append(dict(proof=proof, ids=ids))
        expected = counts
    gate.verify_two_pass()
    if passes[0] != passes[1]:
        raise QuarantineFrozen("inventory_drift")
    return tuple(passes)


def _inventory(delta, cp, passes, gate, now):
    """Each pass contains {proof, ids} from a complete physical enumeration."""
    first, second = passes
    if first != second:
        raise QuarantineFrozen("inventory_drift")
    ids, proof = first["ids"], first["proof"]
    if any(not ids[k] for k in KINDS):
        raise QuarantineFrozen("empty_inventory")
    manifest = dict(
        complete=True,
        stable=True,
        libraries=[1],
        source_key=gate.api_key,
        before=proof,
        after=second["proof"],
        ids=ids,
    )
    gate.verify_proof(proof, baseline=False)
    if proof.get("authoritative_counts", proof["counts"]) != proof[
        "counts"
    ] or not inventory_matches(manifest, cp["proof"]):
        raise QuarantineFrozen("inventory_digest")
    observed = {(record_ref(r).kind, record_ref(r).upstream_id) for r in delta.upserts}
    if any((k, i) not in observed for k in KINDS for i in set(ids[k]) - set(cp["ids"][k])):
        raise QuarantineFrozen("incomplete_inventory")
    removed = tuple(
        EntityRef(kind, ident)
        for kind in KINDS
        for ident in sorted(set(cp["ids"][kind]) - set(ids[kind]))
    )
    if any(gate._doc_key_leak(r.kind, r.upstream_id, 1) for r in removed):
        raise QuarantineFrozen("quarantine_drift")
    delta = replace(
        delta,
        tombstones=removed,
        watermark=dict(
            delta.watermark, inventory=manifest, ids=ids, last_full_inventory_at=now, proof=proof
        ),
    )
    if (
        not confirmed_inventory(delta, cp)
        or set(approved_deletions(delta, cp)) != set(removed)
        or any(record_ref(r).upstream_id not in ids[record_ref(r).kind] for r in delta.upserts)
    ):
        raise QuarantineFrozen("inventory")
    return delta


def _public(delta, source, gate, store):
    gate.begin_pass(full=False)
    try:
        records, edges = gate.filter_records(delta.upserts, delta.edges)
    finally:
        gate.abort_pass()
    projection = Projection(gate.api_key, evidence(source))
    public = []
    for row in records:
        ref = record_ref(row)
        key = (1, ref.kind, ref.upstream_id)
        if row.missing:
            if not gate._doc_key_leak(ref.kind, ref.upstream_id, 1):
                raise QuarantineFrozen("native_missing")
            continue
        if row.library_id is None and ref.kind == "artist":
            row = replace(row, library_id=1)
        item = projection.record(ref.kind, row)
        if key in gate.native_d_keys:
            if projection.states[key] != "D":
                raise QuarantineFrozen("native_d_drift")
            continue
        # 正常实体退化为隔离态（V->D）绝不发上游 delete，而是围栏关联边两端并冻结等整代重建
        if item is None:
            gate.hidden_keys.add(key)
            # Fence both endpoints of every old incident edge until a clean
            # generation is mounted. Never emit an upstream delete for V -> D.
            dependencies = store.current().get("dependencies", {})
            target = ref.kind + ":" + ref.upstream_id
            incident = {target, *dependencies.get(target, [])}
            incident.update(k for k, links in dependencies.items() if target in links)
            store.freeze("quarantine_transition", refs=[k.split(":", 1) for k in incident])
            raise QuarantineFrozen("quarantine_transition")
        if ref.kind == "song" and (1, "album", item.album_id) in gate.hidden_keys:
            item = replace(item, album_id=None, album="")
        public.append(item)
    return replace(delta, upserts=tuple(public), edges=edges), projection.aliases


def _changes(cp, proposed, enrich, aliases):
    signatures = dict(cp.get("signatures", {}))
    dependencies = dict(cp.get("dependencies", {}))
    previous = dependencies.copy()
    events = []
    changed = set()
    for event in events_for(proposed, cp, cp["seq"] + 1, enrich=enrich, isolation_aliases=aliases):
        key = _key(event["key"])
        rows = event["doc"]
        if rows:
            signature = _digest(rows)
            if signatures.get(key) == signature:
                continue
            signatures[key] = signature
            dependencies[key] = sorted({_key(edge["to"]) for row in rows for edge in row["edges"]})
        else:
            signatures.pop(key, None)
            dependencies.pop(key, None)
        changed.add(key)
        events.append(dict(event, seq=cp["seq"] + len(events) + 1))

    # Include both sides of moves and albums reached through changed artists.
    affected = set()
    deleted = {_key(e["key"]) for e in events if not e["doc"]}
    for graph in (previous, dependencies):
        for key, targets in graph.items():
            if key in changed or changed.intersection(targets):
                affected.update(x[6:] for x in (key, *targets) if x.startswith("album:"))
    # 已删实体若仍被存活实体引用，说明增量闭包不完整，整批拒发防止悬空边
    if any(deleted.intersection(targets) for targets in dependencies.values()):
        raise ProjectionRefused("incomplete_closure")
    affected.update(k[6:] for k in changed if k.startswith("album:"))
    new = dict(
        proposed.watermark,
        signatures=signatures,
        dependencies=dependencies,
        logical_rev=cp["logical_rev"] + bool(events),
        physical_rev=cp["physical_rev"] + bool(events),
        seq=cp["seq"] + len(events),
    )
    if "ids" in cp and "inventory" not in proposed.watermark:
        known = {k: set(cp["ids"][k]) for k in KINDS}
        for row in proposed.upserts:
            ref = record_ref(row)
            known[ref.kind].add(ref.upstream_id)
        new["ids"] = {k: sorted(v) for k, v in known.items()}
    new.pop("inventory", None)
    return new, events, sorted(affected)


async def poll(
    checkpoint,
    *,
    source,
    gate,
    store,
    deadline,
    enrich=None,
    inventory_passes=None,
    now=time.time,
    **options,
):
    """Stage one indivisible closure. Never split an oversized dependency graph."""
    cp = json.loads(encode(checkpoint))
    store.begin(cp)
    timestamp = now()
    if not 0 <= timestamp - cp["last_full_inventory_at"] < MAX_FULL_INVENTORY_AGE_HOURS * 3600:
        raise ProjectionRefused("inventory_due")
    try:
        _identity(cp, source, gate)
        if inventory_passes is True:
            inventory_passes = await inventory_pair(source, gate)
        window = dict(cp, proof=gate.api_proof(cp["proof"]))
        if inventory_passes is not None:
            # A shrink must first be proven by two matching physical inventories.
            if inventory_passes[0] != inventory_passes[1]:
                raise QuarantineFrozen("inventory_drift")
            window["proof"]["authoritative_counts"] = inventory_passes[0]["proof"]["counts"]
        # Filter once, after the source has proved all pages and the closure.
        raw = source.source if isinstance(source, QuarantineSyncSource) else source
        delta = await scan(raw, window, deadline, **options)
        if not delta.complete:
            reason = delta.watermark["reason"]
            if delta.watermark.get("disabled"):
                store.freeze("forbidden", disabled=True)
            elif reason.startswith("manifest_") or reason in (
                "library_evidence",
                "HTTPStatusError",
            ):
                store.freeze("authorization")
            raise ProjectionRefused(reason)
        _identity(cp, source, gate)
        if delta.library != (1,) or delta.source_identity != source.delta_identity()[0]:
            raise QuarantineFrozen("scope")
        if inventory_passes is not None:
            delta = _inventory(delta, window, inventory_passes, gate, timestamp)
        public, aliases = _public(delta, source, gate, store)

        def guarded(rows):
            gate.check_public_rows(rows)
            return enrich(rows) if enrich else rows

        new, events, albums = _changes(cp, public, guarded, aliases)
        if cp["proof"]["source_key"] != gate.api_key:
            new["proof"] = dict(
                new["proof"], source_key=gate.source_key, api_source_key=gate.api_key
            )
        if "ids" in new:
            new["proof"] = dict(
                new["proof"], authoritative_counts={k: len(new["ids"][k]) for k in KINDS}
            )
        gate.check_public_rows(row for event in events for row in event["doc"] or ())
        # 超过单批条数或帧字节上限时转整代候选构建，绝不把强依赖闭包拆成两批半发
        if len(events) > DELTA_BATCH_MAX or len(encode(events)) > MAX_PART_BYTES - 2048:
            raise CandidateRequired(_stage(cp, new, events, albums))
        staged = store.save(cp, new, events, albums)
        return staged, staged.affected_albums
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code in (401, 403):
            store.freeze("authorization", disabled=exc.response.status_code == 403)
        raise ProjectionRefused("inventory_http") from None
    except QuarantineError as exc:
        store.freeze(exc.reason)
        raise
