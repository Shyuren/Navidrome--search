import json
import sqlite3
import time
from dataclasses import replace

import httpx
import pytest
import pytest_asyncio

from app.catalog_models import ArtistEdge, ArtistProjection, SongProjection
from app.m4_sync.docs import ProjectionRefused, docs, encode
from app.m4_sync.m6_poll import Outbox, candidate_plan, inventory_pair, poll, validate_projection
from app.m4_sync.m6_quarantine import (
    EXPECTED_DECISION,
    QuarantineError,
    QuarantineGate,
    full_digest,
    id_digest,
)
from app.m4_sync.owner import owner_fingerprint
from app.sync_sources import Inventory, NavidromeApiSyncSource, SyncBatch
from tests.m6.fixtures.golden_v1 import GOLDEN_PROJECTION
from tests.test_m3_delta_api import NEW, STAMP, Api, Clock, song


def gate_for(source):
    identity, proof = source.delta_identity()
    key = identity.source_key

    def entry(kind, ident, raw):
        return dict(
            id_digest=id_digest(key, kind, ident), full_digest=full_digest(key, kind, ident, raw)
        )

    binding = dict(
        decision=EXPECTED_DECISION,
        library_id=1,
        source_key=key,
        songs=[entry("song", i, "Demo secret:" + "x" * 9) for i in ("x", "y")],
        artists=[entry("artist", "blank", " ")],
        expected_physical=dict(song=8, album=1, artist=2),
    )
    gate = QuarantineGate(
        binding,
        instance="local",
        user=identity.navidrome_user,
        source_key=key,
        canonical_url=proof["canonical_url"],
        owner_fingerprint=owner_fingerprint(identity, "local"),
    )
    gate.native_d_keys = {(1, "song", f"d{i}") for i in range(5)}
    gate.hidden_keys = gate.native_d_keys.copy()
    return gate


@pytest_asyncio.fixture
async def world(tmp_path):
    clock = Clock()

    class Pages(Api):
        async def __call__(self, request):
            kind = request.url.path.split("/")[-1]
            if kind == "album" and hasattr(self, "new_album"):
                return httpx.Response(200, json=[self.new_album], headers={"x-total-count": "1"})
            if self.mode in ("401", "404") and kind == "song":
                return httpx.Response(int(self.mode))
            if self.mode == "inventory" and kind in ("artist", "album"):
                item = dict(
                    id="a" if kind == "album" else "r", name="Test", libraryId=1, updatedAt=NEW
                )
                return httpx.Response(200, json=[item], headers={"x-total-count": "1"})
            return await super().__call__(request)

    api = Pages([song(1, albumId="a")], clock)
    api.libraries = [1]
    async with httpx.AsyncClient(transport=httpx.MockTransport(api), trust_env=False) as client:
        source = NavidromeApiSyncSource(
            "http://delta.test", "reader", "mock", client=client, page_size=250
        )
        await source.probe_identity()
        gate = gate_for(source)
        proof = dict(source.delta_identity()[1], observed_libraries=[1], inventory_digest="a" * 64)
        cp = dict(
            source_instance="local",
            owner_fingerprint=gate.owner_fingerprint,
            generation="a" * 32,
            epoch="epoch",
            kb_version="v1",
            bindings_digest="b" * 64,
            native_d_keys=list(map(list, sorted(gate.native_d_keys))),
            proof=proof,
            updated_at=STAMP,
            last_full_inventory_at=time.time(),
            logical_rev=0,
            physical_rev=1,
            seq=-1,
        )
        store = Outbox(tmp_path / "poll.db")
        try:
            yield (
                api,
                cp,
                dict(
                    source=source,
                    gate=gate,
                    store=store,
                    deadline=500,
                    clock=clock,
                    sleep=clock.sleep,
                ),
            )
        finally:
            store.db.close()


def test_gate_and_projection():
    source = NavidromeApiSyncSource("http://delta.test", "reader", "mock")
    source.authorized_libraries = [1]
    gate = gate_for(source)
    manual = tuple(SongProjection(i, "Demo secret:" + "x" * 9, library_id=1) for i in "xy")
    public = SongProjection("ok", "Music", library_id=1)
    artist = ArtistProjection("blank", " ", 1)
    edges = (ArtistEdge("blank", "ok", "song", "main", 1), ArtistEdge("ar", "x", "song", "main", 1))
    for _ in range(2):
        gate.begin_pass()
        batch = gate.filter_batch(
            SyncBatch(songs=manual, artists=(artist,), artist_edges=edges, complete=True)
        )
        assert all(r.missing for r in (*batch.songs, *batch.artists))
        assert not batch.artist_edges
        gate.end_pass(completed=True)
    assert gate.verify_two_pass()["missing_songs"] == 2
    for ident in ["x", "y", *(f"d{i}" for i in range(5))]:
        with pytest.raises(QuarantineError):
            gate.check_public_rows(docs([replace(public, song_id=ident)]))
    with pytest.raises(QuarantineError):
        gate.check_public_rows(docs([public], edges[:1]))
    with pytest.raises(QuarantineError):
        gate.filter_records([replace(manual[0], title="drift")])
    base = docs([public])[0]
    with pytest.raises(ValueError):  # fixture provenance is not a v1 wire source
        validate_projection(base, GOLDEN_PROJECTION.aliases, GOLDEN_PROJECTION.work_refs)
    refs = [dict(GOLDEN_PROJECTION.work_refs[0], source="kb")]
    projection = validate_projection(base, GOLDEN_PROJECTION.aliases, refs)
    assert projection.aliases and not base["aliases"]
    with pytest.raises(ValueError):
        validate_projection(base, ["https://invalid.test"], [])


@pytest.mark.asyncio
async def test_boundary(world):
    api, cp, args = world
    api.rows = [song(i, STAMP) for i in range(251)] + [
        song(252, "2026-12-01T11:54:58Z"),
        song(253, "2026-12-01T11:54:57Z"),
    ]
    staged, _ = await poll(cp, **args)
    assert len(staged.events) == 252
    assert [p[1] for p in api.pages] == [0, 250, 0, 250]
    assert args["store"].current() == cp


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode",
    [
        "401",
        "403",
        "404",
        "drift",
        "slow",
        "shrink",
        "revoked",
        "library",
        "expired",
        "owner",
        "hidden",
        "oversized",
        "missing_time",
    ],
)
async def test_refusal(world, mode):
    api, cp, args = world
    api.mode = mode
    if mode in ("drift", "oversized"):
        api.rows = [song(i) for i in range(513)]
    if mode == "slow":
        args["deadline"] = 20
    if mode == "shrink":
        cp["proof"]["authoritative_counts"] = dict(song=8, album=1, artist=2)
    if mode == "revoked":
        api.libraries = [2]
    if mode == "library":
        api.rows = [song(1, libraryId=2)]
    if mode == "expired":
        cp["last_full_inventory_at"] -= 72 * 3600
    if mode == "owner":
        cp["owner_fingerprint"] = "other"
    if mode == "hidden":
        cp["dependencies"] = {"song:s00001": ["album:a", "artist:ar"]}
        api.rows = [song(1, title="\x92Hidden")]
    with pytest.raises((ProjectionRefused, QuarantineError)):
        await poll(cp, **args)
    store = args["store"]
    assert store.current()["updated_at"] == STAMP and store.pending() is None
    if mode in ("hidden", "revoked", "library", "owner", "403"):
        assert not store.readable("song", "s00001")
    if mode == "hidden":
        assert store.db.execute("SELECT count(*) FROM fences").fetchone()[0] == 3
    if mode == "403":
        reopened = Outbox(store.db.execute("pragma database_list").fetchone()[2])
        assert reopened.current()["disabled"]
        reopened.db.close()


class Peer:
    def __init__(self, cp):
        self.log = self
        self.owner = cp["owner_fingerprint"]
        self.instance = cp["source_instance"]
        self.generation = cp["generation"]
        self.wire = True
        self.state = (0, 1, 0)
        self.calls = []

    def _active(self):
        return self.generation

    def binding(self, gen):
        return self.state

    def _lease(self, gen, visible):
        return self.state[1]

    def delta(self, build, events, *, revision):
        self.calls.append(encode([revision, events]))
        self.state = revision, revision + 1, events[-1]["seq"] + 1
        if len(self.calls) == 1:
            raise TimeoutError
        return dict(applied=len(events), visible=self.state[2])


@pytest.mark.asyncio
async def test_replay_rename_move(world):
    api, cp, args = world
    store = args["store"]
    peer = Peer(cp)
    staged, albums = await poll(cp, **args)
    assert albums == ("a",)
    assert (
        candidate_plan(staged, "next", kb_version="v2", bindings_digest="b" * 64).affected_albums
        == albums
    )

    def publish(ok=True):
        store.publish(
            peer,
            peer,
            source=args["source"],
            gate=args["gate"],
            shadow=lambda *_: ok,
            snapshot_matches=lambda *_: True,
        )

    with pytest.raises(TimeoutError):
        publish()
    with pytest.raises(QuarantineError):
        publish(False)
    assert store.current() == cp
    publish()
    assert len(set(peer.calls)) == 1 and store.current()["updated_at"].startswith(NEW[:-1])
    replay, _ = await poll(store.current(), **args)
    assert not replay.events
    publish()
    replay, _ = await poll(store.current(), **args)
    assert not replay.events
    publish()
    api.rows = [song(1, title="Changed", albumId="b")]
    moved, albums = await poll(store.current(), **args)
    assert albums == ("a", "b")
    doc = moved.events[0]["doc"][0]
    assert doc["name"] == "Changed" and [e["to"]["id"] for e in doc["edges"]] == ["b"]


@pytest.mark.asyncio
@pytest.mark.parametrize("drift", [True, False])
async def test_swap(world, drift):
    api, cp, args = world
    api.mode = "inventory"
    cp["ids"] = {"song": ["old"], "artist": ["r"], "album": ["a"]}
    ids = dict(cp["ids"], song=["s00001"])
    db = sqlite3.connect(":memory:")
    inventory = Inventory(db)
    for kind, values in ids.items():
        inventory.add(kind, values[0], 1)
    counts, digest = inventory.summary(cp["proof"]["source_key"], [1])
    db.close()
    proof = dict(cp["proof"], counts=counts, inventory_digest=digest, scan="stable")
    first = dict(proof=proof, ids=ids)
    if drift:
        with pytest.raises(QuarantineError):
            await poll(cp, inventory_passes=(first, dict(first, ids=cp["ids"])), **args)
        return
    staged, _ = await poll(cp, inventory_passes=(first, first), **args)
    deletion, put = [e for e in staged.events if e["key"]["kind"] == "song"]
    assert deletion["op"] == "delete" and deletion["doc"] is None
    assert not args["store"].readable("song", "old")
    assert put["key"]["id"] == "s00001"


@pytest.mark.asyncio
async def test_compaction(world, tmp_path, monkeypatch):
    from types import SimpleNamespace

    from app.m4_sync.coordinator import Coordinator, CoordinatorUnready, EventLog
    from app.m5_kb.runtime import Runtime
    from tests.m4.e2e import e2e_support as rust
    from tests.m5.t23.support import DOC, prepare

    api, cp, args = world
    settings, kb, bindings = prepare(tmp_path)
    bindings.close()
    kb.close()
    runtime = Runtime(settings)
    sidecar = rust.Sidecar(rust.require_sidecar(), tmp_path, owner=cp["owner_fingerprint"])
    enhanced = SimpleNamespace(query_path=sidecar.run_dir / "kb.sock")
    sidecar.extra_env.update(
        WORK_KB_ENABLED="true",
        WORK_KB_SOURCE_INSTANCE="local",
        WORK_KB_VERSION=settings.work_kb_version,
        WORK_KB_SNAPSHOT_DIR=str(tmp_path),
        WORK_KB_BINDINGS=settings.work_kb_bindings,
        WORK_KB_BASE_SOCKET=str(sidecar.query_path),
        WORK_KB_ENHANCED_SOCKET=str(enhanced.query_path),
    )
    cp.update(
        kb_version=settings.work_kb_version, bindings_digest=runtime.identity()["bindings_digest"]
    )
    store = args["store"]
    with sidecar:
        writer = Coordinator(
            sidecar.admin_path,
            log=EventLog(
                tmp_path / "events.log", instance_key="local", owner=cp["owner_fingerprint"]
            ),
        )
        build = writer.begin(
            cp["generation"], parent=None, base_seq=0, schema=rust.schema_hex(), owner=sidecar.owner
        )
        writer.batch(build, runtime.enrich([DOC]))
        writer.publish(build, through=0, counts=[1, 0, 0])
        cp["physical_rev"] = build.physical

        def verify(build, events, visible):
            bound = visible % 2 == 0
            for endpoint, query in [(sidecar, "Star" if bound else "Track"), (enhanced, "Series")]:
                lease = rust.acquire(endpoint, build.generation)
                try:
                    assert lease["seq"] == visible
                    result = rust.search(endpoint, lease, query=query, min_seq=visible)
                    assert [h["key"]["id"] for h in result["hits"]] == (
                        ["s"] if bound or endpoint is sidecar else []
                    )
                finally:
                    rust.release(endpoint, lease)
            return True

        bodies = []
        send = writer.admin.call

        def lose_ack(op, body):
            reply = send(op, body)
            if op == "delta":
                bodies.append(encode(body))
                if len(bodies) == 1:
                    raise CoordinatorUnready
            return reply

        monkeypatch.setattr(writer.admin, "call", lose_ack)
        for i in range(34):
            api.rows = [song(1, id="s", title="Star" if i % 2 else f"Track {i}", duration=182)]
            await poll(cp, enrich=runtime.enrich, **args)
            options = dict(
                source=args["source"],
                gate=args["gate"],
                shadow=verify,
                snapshot_matches=lambda old, events: old["bindings_digest"]
                == runtime.identity()["bindings_digest"],
            )
            if i == 0:
                with pytest.raises(CoordinatorUnready):
                    store.publish(writer, build, **options)
                assert store.current() == cp and store.pending()
                assert writer.recover(build) == "published"
                assert len(bodies) == 2 and bodies[0] == bodies[1]
            store.publish(writer, build, **options)
            cp = store.current()
            if i in (31, 32):
                heads = [json.loads(p.read_bytes()) for p in sidecar.data_dir.rglob("head.json")]
                assert [len(h["segments"]) for h in heads if "segments" in h] == [
                    32 if i == 31 else 1
                ]
                sidecar.restart()
                verify(build, [], i + 1)
    runtime.close()


@pytest.mark.asyncio
async def test_full_quarantine(world):
    from app.catalog_models import AlbumProjection
    from app.m4_sync.docs import source_parts
    from app.m4_sync.m6_quarantine import QuarantineSyncSource

    _, _, args = world
    gate, source = args["gate"], args["source"]
    gate.native_d_keys.clear()
    gate.hidden_keys.clear()

    async def batches(*, expected_totals=None):
        source._coverage_totals.update(gate.binding.expected_physical)
        songs = [SongProjection(i, "Demo secret:" + "x" * 9, library_id=1) for i in "xy"]
        songs.extend(SongProjection(f"d{i}", "\x92Hidden", library_id=1) for i in range(5))
        songs.append(SongProjection("public", "Public", library_id=1))
        yield SyncBatch(
            songs=tuple(songs),
            albums=(AlbumProjection("a", "Album", library_id=1),),
            artists=(ArtistProjection("blank", " ", 1), ArtistProjection("ar", "Name", 1)),
            artist_edges=(ArtistEdge("blank", "public", "song", "main", 1),),
            complete=True,
        )

    source.iter_full_batches = batches
    wrapped = QuarantineSyncSource(source, gate)
    manifests = []
    rows = [
        row
        async for part in source_parts(wrapped, save_manifest=manifests.append)
        for row in part.rows
    ]
    assert len(rows) == 3 and not any(row["edges"] for row in rows)
    assert gate.update_from_manifest(manifests[0])["total_quarantined"] == 8
    assert gate.check_public_rows(rows)["leaks"] == 0
    first, second = await inventory_pair(wrapped, gate)
    assert first == second and len(first["ids"]["song"]) == 8


@pytest.mark.asyncio
async def test_dual_journal_and_api(world):
    from app.catalog_models import SourceIdentity
    from app.m4_sync.m6_quarantine import QuarantineSyncSource

    _, cp, args = world
    gate = args["gate"]
    journal = SourceIdentity("catalog-sqlite")
    gate.journal_identity = journal
    gate.source_key = journal.source_key
    cp["owner_fingerprint"] = gate.owner_fingerprint = owner_fingerprint(journal, "local")
    cp["proof"].update(source_key=journal.source_key, api_source_key=gate.api_key)
    wrapped = QuarantineSyncSource(args["source"], gate)
    await wrapped.probe_identity()
    await poll(cp, **args)
    with pytest.raises(QuarantineError):
        gate.api_proof(dict(cp["proof"], api_source_key="other"))
    with pytest.raises(QuarantineError):
        gate.verify_identity(libraries=[1, 2])
    gate.journal_identity = SourceIdentity("wrong")
    with pytest.raises(QuarantineError):
        await wrapped.probe_identity()


@pytest.mark.asyncio
async def test_native_missing_counts(world):
    from app.m4_sync.m6_quarantine import validate_visible_counts

    _, _, args = world
    binding = replace(
        args["gate"].binding, expected_visible=dict(song=458099, album=72992, artist=89816)
    )
    physical = dict(song=458105, album=72993, artist=89817)
    missing = dict(song=66, album=19, artist=1)
    states = {"song:D": 4, "album:D": 1}
    counts = [458033, 72973, 89815]
    assert validate_visible_counts(counts, physical, missing, states, binding=binding) == counts
    with pytest.raises(QuarantineError):
        validate_visible_counts([458034, *counts[1:]], physical, missing, states, binding=binding)
    with pytest.raises(QuarantineError):
        validate_visible_counts(counts, physical, dict(missing, song=65), states, binding=binding)
