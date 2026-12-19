"""Exercise the durable journal, coordinator and shadow against a scripted admin peer."""

import asyncio
import json
import os
import subprocess
import sys
import threading
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from sync_world import FakeAdmin
from test_sync_rollback import mapping, watermark
from test_t25a_hotfix import begin
from test_t26_isolation import (
    COUNTS,
    Snapshot,
    assert_private,
    expected_rows,
    identities,
    raw_scan,
    snapshot_batch,
)

from app.catalog_delta import Delta
from app.catalog_models import ArtistEdge, ArtistProjection, EntityRef, SongProjection
from app.config import Settings
from app.m4_control import ControlUnavailable
from app.m4_control.catalog import Catalog
from app.m4_edge.wire import Pool
from app.m4_sync import shadow
from app.m4_sync.coordinator import (
    Coordinator,
    CoordinatorConflict,
    CoordinatorUnready,
    EventLog,
    SequenceGap,
)
from app.m4_sync.docs import ProjectionRefused, source_parts
from app.m4_sync.fence import PublishLock
from app.m4_sync.incremental import events_for
from app.sync_sources import SyncBatch
from tests.m4.e2e import e2e_support as rust


def coordinator(socket, root):
    return Coordinator(socket, log=EventLog(root / "events.log", instance_key="old"))


async def proof(step):
    source = Snapshot(snapshot_batch(step))
    await source.probe_identity()
    observed = await source.refresh_proof()
    assert observed["scan"] == raw_scan(source.batch)
    return observed


async def inventory_delta():
    observed = await proof(5)
    inventory = {
        "complete": True, "stable": True, "source_key": observed["source_key"],
        "libraries": [1], "before": observed, "after": dict(observed),
        "ids": {"song": [f"s{number}" for number in range(1, 8)],
                "album": ["bad", "ok"], "artist": ["ar"]},
    }
    delta = Delta(None, "prior", (1,), "api", (), (), (EntityRef("song", "s0"),),
                  {"inventory": inventory}, "", True)
    return delta, {"proof": await proof(4)}


@pytest.mark.parametrize("drift", ["partial", "unstable", "source", "libraries", "scan",
                                   "present", "duplicate", "short"])
async def test_only_stable_complete_absence_allows_deletion(drift):
    delta, current = await inventory_delta()
    inventory = delta.watermark["inventory"]
    songs = inventory["ids"]["song"]
    if drift == "partial":
        inventory["complete"] = False
    elif drift == "unstable":
        inventory["stable"] = False
    elif drift == "source":
        inventory["source_key"] = "other"
    elif drift == "libraries":
        inventory["libraries"] = [2]
    elif drift == "scan":
        inventory["after"]["scan"] = current["proof"]["scan"]
    elif drift == "present":
        songs[0] = "s0"
    elif drift == "duplicate":
        songs[0] = songs[1]
    else:
        songs.pop()
    with pytest.raises(ProjectionRefused, match="inventory"):
        list(events_for(delta, current, 0))


@pytest.mark.parametrize("kind", ["song", "album", "artist"])
@pytest.mark.parametrize("swap", [False, True])
async def test_deletion_inventory_matches_both_scans_and_manifest(kind, swap):
    delta, current = await inventory_delta()
    inventory = delta.watermark["inventory"]
    first, second = snapshot_batch(5), snapshot_batch(5)
    left, right = identities(first), identities(second)
    assert left == right and raw_scan(first) == raw_scan(second) == inventory["before"]["scan"]
    ids = inventory["ids"]
    assert {key: {(1, ident) for ident in values} for key, values in ids.items()} == left
    if swap:
        ids[kind][-1] = "unseen"
    assert {key: len(values) for key, values in ids.items()} == inventory["after"]["counts"]
    assert {key for key in ids if {(1, ident) for ident in ids[key]} != right[key]} == (
        {kind} if swap else set()
    )
    if swap:
        with pytest.raises(ProjectionRefused, match="inventory"):
            list(events_for(delta, current, 0))
    else:
        (event,) = events_for(delta, current, 0)
        assert event == {"seq": 0, "key": rust.key("song", "s0"), "op": "delete", "doc": None}


async def test_confirmed_deletion_reopens_with_instance_fence(tmp_path):
    delta, current = await inventory_delta()
    (event,) = events_for(delta, current, 0)
    assert event == {"key": rust.key("song", "s0"), "seq": 0, "op": "delete", "doc": None}
    path = tmp_path / "events.log"
    log = EventLog(path, instance_key="old")
    assert log.append([event]) == 0
    log.store.close()
    reopened = EventLog(path, instance_key="old")
    assert list(reopened.replay(0)) == [event] and reopened.store.epoch == 1
    assert not reopened.store.allow_reappearance("song", "s0", "old")
    assert reopened.store.allow_reappearance("song", "s0", "new")
    with pytest.raises(CoordinatorConflict):
        reopened.append([dict(event, seq=1, op="put", doc=[rust.doc("song", "s0", instance="old")])])
    assert reopened.through == 0 and reopened.store.epoch == 1


async def test_same_payload_retry_and_sequence_rejections(tmp_path):
    delta, current = await inventory_delta()
    events = list(events_for(delta, current, 0))
    with FakeAdmin(tmp_path) as admin:
        writer = coordinator(admin.path, tmp_path)
        build = begin(writer)
        result = writer.delta(build, events, revision=1)
        assert writer.delta(build, events, revision=1) == result == {"applied": 1, "visible": 1}
        with pytest.raises(CoordinatorConflict):
            writer.delta(build, [dict(events[0], key=rust.key("song", "s7"))], revision=1)
        with pytest.raises(SequenceGap):
            writer.delta(build, [dict(events[0], seq=2)], revision=2)
        assert len(admin.frames_for("/v1/delta")) == 1
        assert writer.log.through == 0 and writer.log.store.epoch == 1


async def test_six_replacements_reopen_each_prefix_against_fresh_graph(tmp_path, caplog):
    with FakeAdmin(tmp_path) as admin:
        parent = None
        for step in range(1, 7):
            writer = coordinator(admin.path, tmp_path)
            name = f"stage{step}"
            build = begin(writer, name, parent)
            source = Snapshot(snapshot_batch(step))
            try:
                counts = await writer.load(build, source)
            except ProjectionRefused as error:
                pytest.fail(f"replacement {step} rejected at {error.reason}")
            assert source.source_proof() == await proof(step)
            assert counts == COUNTS[step]
            if step == 5:
                delta, current = await inventory_delta()
                events = list(events_for(delta, current, writer.log.next_seq))
                assert writer.log.append(events) == 0
                assert writer.catch_up(build) == 0
            writer.publish(build, through=0, counts=counts)
            writer.log.store.close()
            reopened = coordinator(admin.path, tmp_path)
            assert reopened.recover(build) == "published" and reopened.ready
            expected = expected_rows(step)
            state = admin.txs[build.tx]
            assert state["parts"] == [(rust.part_sha(expected), expected)]
            assert state["digest"] == rust.chain_digest([rust.part_sha(expected)])
            assert reopened.log.store.epoch == int(step in (5, 6))
            assert reopened.log.store.allow_reappearance("song", "s0", "old") == (step < 5)
            assert len(admin.frames_for("/v1/delta")) == int(step in (5, 6))
            assert len(admin.frames_for("/v1/publish")) == step
            assert_private(json.dumps(expected, ensure_ascii=False) + caplog.text + repr(admin.frames))
            reopened.log.store.close()
            parent = name


@pytest.mark.parametrize("change", ["role", "classification", "identity"])
async def test_hidden_source_changes_invalidate_staged_receipts(tmp_path, change):
    batch = snapshot_batch(2)
    first = batch.songs[0]
    edge = batch.artist_edges[0]
    if change == "role":
        edge = replace(edge, role="featured")
    elif change == "classification":
        first = replace(first, title="Quartz token:synthetic")
    else:
        first = replace(first, song_id="r0")
        edge = replace(edge, entity_id="r0")
    changed = replace(batch, songs=(first, *batch.songs[1:]),
                      artist_edges=(edge, *batch.artist_edges[1:]))
    assert raw_scan(batch) != raw_scan(changed)
    with FakeAdmin(tmp_path) as admin:
        writer = coordinator(admin.path, tmp_path)
        build = begin(writer)
        try:
            assert await writer.load(build, Snapshot(batch)) == COUNTS[2]
        except ProjectionRefused as error:
            pytest.fail(f"could not stage verified graph ({error.reason})")
        writer.log.store.close()
        resumed = coordinator(admin.path, tmp_path)
        with pytest.raises((CoordinatorConflict, CoordinatorUnready, ProjectionRefused)):
            await resumed.load(build, Snapshot(changed))
        assert not admin.frames_for("/v1/publish")
        assert not resumed.log.store.tombstones()


async def test_rollback_after_scope_drift_cannot_reopen_prior_authority(tmp_path):
    with FakeAdmin(tmp_path) as admin:
        writer = coordinator(admin.path, tmp_path)
        active = begin(writer, "prior")
        counts = await writer.load(active, Snapshot(snapshot_batch(1)))
        writer.publish(active, through=0, counts=counts)
        build = begin(writer, "historical", "prior")
        with pytest.raises(ProjectionRefused):
            await writer.load(build, Snapshot(snapshot_batch(1), drift="scope"))
        writer.log.store.close()
        reopened = coordinator(admin.path, tmp_path)
        with pytest.raises((CoordinatorConflict, CoordinatorUnready, ProjectionRefused)):
            reopened.rollback(build, counts=counts)
        assert len(admin.frames_for("/v1/publish")) == 1 and not reopened.ready


def shared_batch(libraries):
    return SyncBatch(
        songs=tuple(SongProjection("same", "Twin", library_id=library) for library in libraries),
        artists=tuple(ArtistProjection("ar", "Solo", library) for library in (1, 2)),
        artist_edges=tuple(ArtistEdge("ar", "same", "song", "main" if library == 1 else "featured",
                                      library) for library in libraries), complete=True,
    )


async def shared_inventory():
    original = shared_batch((1, 2))
    survivor = shared_batch((2,))
    proofs = []
    for batch in (original, survivor, shared_batch((2,))):
        source = Snapshot(batch, (1, 2), True)
        await source.probe_identity()
        observed = await source.refresh_proof()
        assert observed["scan"] == raw_scan(batch)
        assert observed["counts"] == {"song": 1, "artist": 1, "album": 0}
        proofs.append(observed)
    assert proofs[0]["source_key"] == proofs[1]["source_key"]
    assert proofs[0] != proofs[1] == proofs[2]
    assert identities(original)["song"] - identities(survivor)["song"] == {(1, "same")}
    assert survivor.artist_edges == original.artist_edges[1:]
    return original, survivor


@pytest.mark.parametrize("history", ["shared_instance", "unknown"])
async def test_cross_library_ambiguous_fence_closes_before_delete_or_publish(tmp_path, history):
    original, survivor = await shared_inventory()
    with FakeAdmin(tmp_path) as admin:
        def reopen():
            return Coordinator(admin.path, log=EventLog(tmp_path / "events.log", instance_key="same"))

        writer = reopen()
        parent = None
        if history == "shared_instance":
            parent = "prior"
            prior = begin(writer, parent)
            counts = await writer.load(prior, Snapshot(original, (1, 2), True))
            assert counts == [2, 0, 2]
            rows = admin.txs[prior.tx]["parts"][0][1]
            assert rows[:2] == [
                rust.doc("song", "same", name="Twin", edges=[rust.edge("artist", "ar")]),
                rust.doc("song", "same", library="2", name="Twin",
                         edges=[rust.edge("artist", "ar", "featured")]),
            ]
            writer.publish(prior, through=0, counts=counts)
        published = len(admin.frames_for("/v1/publish"))
        with PublishLock(tmp_path) as lock:
            writer.log.store.confirm(lock=lock, kind="song", entity_id="same", instance_key="same", seq=0)
        writer.log.store.close()
        writer = reopen()
        try:
            build = begin(writer, "replacement", parent)
            counts = await writer.load(build, Snapshot(survivor, (1, 2), True))
            assert counts == [1, 0, 2]
            writer.rollback(build, counts=counts)
        except (CoordinatorConflict, CoordinatorUnready, ProjectionRefused):
            pass
        closed = not writer.ready
        writer.log.store.close()
        restarted = reopen()
        assert (len(admin.frames_for("/v1/delta")), len(admin.frames_for("/v1/publish")),
                restarted.log.through, restarted.log.store.epoch, closed, restarted.ready) == (
            0, published, -1, 1, True, False
        )
        assert not restarted.log.store.allow_reappearance("song", "same", "same")


async def test_real_cross_library_never_sent_instance_preserves_survivor(tmp_path):
    original, survivor = await shared_inventory()
    assert identities(original)["song"] == {(1, "same"), (2, "same")}
    with rust.Sidecar(rust.require_sidecar(), tmp_path) as sidecar:
        def reopen():
            return Coordinator(sidecar.admin_path, query_path=sidecar.query_path,
                               log=EventLog(tmp_path / "events.log", instance_key="lib1-old"))

        writer = reopen()
        parent = None
        for number in (1, 2):
            if number == 2:
                with PublishLock(tmp_path) as lock:
                    writer.log.store.confirm(lock=lock, kind="song", entity_id="same",
                                             instance_key="lib1-old", seq=0)
            build = writer.begin(str(number) * 32, parent=parent, base_seq=0,
                                 schema=rust.schema_hex(), owner=sidecar.owner)
            counts = await writer.load(build, Snapshot(survivor, (1, 2), True))
            assert counts == [1, 0, 2]
            (batch, _reply), = writer.log.receipts(build.generation, "batch")
            expected = [
                rust.doc("song", "same", name="Twin", library="2",
                         edges=[rust.edge("artist", "ar", "featured")]),
                rust.doc("artist", "ar", name="Solo"),
                rust.doc("artist", "ar", name="Solo", library="2"),
            ]
            assert batch["sha256"] == rust.part_sha(expected)
            writer.publish(build, through=0, counts=counts)
            parent = build.generation
            writer.log.store.close()
            sidecar.restart()
            writer = reopen()
            assert writer.recover(build) == "published" and writer.ready
            assert writer.log.through == -1 and writer.log.store.epoch == number - 1
            assert not writer.log.receipts(parent, "delta")
            for library in ("1", "2"):
                lease = rust.acquire(sidecar, parent)
                try:
                    assert lease["seq"] == 0
                    hits = rust.search(sidecar, lease, libraries=(library,), query="Twin")["hits"]
                    assert [(hit["key"], hit["library"]) for hit in hits] == (
                        [] if library == "1" else [(rust.key("song", "same"), "2")]
                    )
                finally:
                    rust.release(sidecar, lease)
        (fence,) = writer.log.store.tombstones()
        assert (fence.kind, fence.entity_id, fence.instance_key, fence.seq) == ("song", "same", "lib1-old", 0)
        assert not writer.log.store.visible(parent, "song", "same", instance_key="lib1-old")
        assert writer.log.store.visible(parent, "song", "same", instance_key="same")


@pytest.mark.parametrize("probe", ["survivor", "resurrection"])
async def test_shared_id_replacement_from_two_live_libraries(tmp_path, probe):
    original, survivor = await shared_inventory()
    instances = {"1": "lib1-old", "2": "lib2-live"}
    previous = None
    with rust.Sidecar(rust.require_sidecar(), tmp_path) as sidecar:
        for number, batch in enumerate((original, survivor), 1):
            libraries = (1, 2) if number == 1 else (2,)
            expected_ids = {"song": {(library, "same") for library in libraries},
                            "artist": {(1, "ar"), (2, "ar")}, "album": set()}
            source = Snapshot(batch, (1, 2), True)
            parts = [part async for part in source_parts(source, max_dangling_edge_bps=0)]
            repeated = Snapshot(shared_batch(libraries), (1, 2), True)
            await repeated.probe_identity()
            evidence = await repeated.refresh_proof()
            assert source.probes == 2 and source.source_proof() == evidence
            assert evidence["libraries"] == evidence["observed_libraries"] == [1, 2]
            assert evidence["scan"] == raw_scan(batch) == raw_scan(repeated.batch)
            assert identities(batch) == identities(repeated.batch) == expected_ids
            (part,) = parts
            expected = [rust.doc("song", "same", library=str(library), name="Twin",
                                 edges=[rust.edge("artist", "ar", "primary" if library == 1 else "featured")])
                        for library in libraries]
            expected.extend(rust.doc("artist", "ar", name="Solo", library=library) for library in instances)
            assert part.rows == expected
            rows = [dict(row, instance=instances[row["library"]]) if row["key"]["kind"] == "song"
                    else row for row in part.rows]
            writer = coordinator(sidecar.admin_path, tmp_path)
            if previous:
                assert previous["source_key"] == evidence["source_key"]
                assert previous["scan"] != evidence["scan"]
                assert identities(original)["song"] - expected_ids["song"] == {(1, "same")}
                with PublishLock(tmp_path) as lock:
                    writer.log.store.confirm(lock=lock, kind="song", entity_id="same",
                                             instance_key=instances["1"], seq=0)
            generation = str(number) * 32
            build = writer.begin(generation, parent=None if number == 1 else "1" * 32,
                                 base_seq=0, schema=rust.schema_hex(), owner=sidecar.owner)
            assert writer.batch(build, rows) == 1
            assert writer._hashes(generation) == [rust.part_sha(rows)]
            assert writer.publish(build, through=0, counts=[len(libraries), 0, 2]) == {
                "gen": generation, "visible": 0,
            }
            writer.log.store.close()
            sidecar.restart()
            sync = coordinator(sidecar.admin_path, tmp_path)
            assert sync.recover(build) == "published" and sync.ready
            assert sync.log.through == -1 and not sync.log.receipts(generation, "delta")
            assert sync.log.store.epoch == number - 1
            assert [(item.kind, item.entity_id, item.instance_key, item.seq)
                    for item in sync.log.store.tombstones()] == (
                [] if number == 1 else [("song", "same", "lib1-old", 0)]
            )
            for library, instance in instances.items():
                lease = rust.acquire(sidecar, generation)
                try:
                    assert lease["seq"] == 0 and lease["gen"] == generation
                    allowed = int(library) in libraries
                    hits = rust.search(sidecar, lease, libraries=(library,), query="Twin")["hits"]
                    assert [(hit["key"], hit["library"]) for hit in hits] == (
                        [(rust.key("song", "same"), library)] if allowed else []
                    )
                    assert sync.log.store.visible(generation, "song", "same", instance_key=instance) is allowed
                    if allowed:
                        assert rust.check(sidecar, lease, [("song", "same")])["valid"]
                finally:
                    rust.release(sidecar, lease)
                lease = rust.acquire(sidecar, generation)
                try:
                    artists = rust.search(sidecar, lease, libraries=(library,), kinds=("artist",), query="Solo")
                    assert [(hit["key"], hit["library"]) for hit in artists["hits"]] == [
                        (rust.key("artist", "ar"), library)
                    ]
                finally:
                    rust.release(sidecar, lease)
            sync.log.store.close()
            if number == 1:
                retired = rows[0]
            previous = evidence
        if probe == "resurrection":
            event = {"seq": 1, "key": retired["key"], "op": "put", "doc": [retired]}
            reply = rust.call(sidecar.admin_path, "/v1/delta", admin=True, gen=generation,
                              rev=lease["rev"], **{"from": 1}, events=[event])
            sidecar.restart()
            observed = []
            for library in instances:
                lease = rust.acquire(sidecar, generation)
                try:
                    hits = rust.search(sidecar, lease, libraries=(library,), query="Twin")["hits"]
                    observed.append((lease["seq"], [(hit["key"], hit["library"]) for hit in hits]))
                finally:
                    rust.release(sidecar, lease)
            assert (reply.status, observed) == (409, [(0, []), (0, [(rust.key("song", "same"), "2")])])


@pytest.mark.parametrize("history", ["published", "retired", "never", "unknown"])
async def test_rollback_must_not_create_wildcard_for_unseen_key(tmp_path, history):
    delta, current = await inventory_delta()
    (event,) = events_for(delta, current, 0)
    with FakeAdmin(tmp_path) as admin:
        writer = coordinator(admin.path, tmp_path)
        parent = None
        if history != "unknown":
            parent = "prior"
            prior = begin(writer, parent)
            step = 1 if history in ("published", "retired") else 6
            counts = await writer.load(prior, Snapshot(snapshot_batch(step)))
            writer.publish(prior, through=0, counts=counts)
            if history in ("retired", "never"):
                active = begin(writer, "hidden", parent)
                counts = await writer.load(active, Snapshot(snapshot_batch(6)))
                writer.publish(active, through=0, counts=counts)
                parent = "hidden"
        published = len(admin.frames_for("/v1/publish"))
        with PublishLock(writer.log.directory) as lock:
            writer.log.store.confirm(lock=lock, kind="song", entity_id=event["key"]["id"],
                                     instance_key="old", seq=0)
        writer.log.store.close()
        writer = coordinator(admin.path, tmp_path)
        assert not writer.log.store.allow_reappearance("song", "s0", "old")
        assert writer.log.through == -1 and writer.log.store.epoch == 1
        try:
            build = begin(writer, "rollback", parent)
            counts = await writer.load(build, Snapshot(snapshot_batch(6)))
            writer.rollback(build, counts=counts)
        except (CoordinatorUnready, CoordinatorConflict):
            assert history == "unknown" and not writer.ready
        frames = admin.frames_for("/v1/delta")
        if history == "unknown":
            assert not writer.ready and not admin.frames_for("/v1/publish")
        writer.log.store.close()
        writer = coordinator(admin.path, tmp_path)
        (fence,) = writer.log.store.tombstones()
        assert (fence.kind, fence.entity_id, fence.instance_key, fence.seq) == ("song", "s0", "old", 0)
        assert not writer.log.store.allow_reappearance("song", "s0", "old")
        assert writer.log.store.allow_reappearance("song", "s0", "new")
        if history in ("published", "retired"):
            assert [frame.json["events"] for frame in frames] == [[event]]
            assert writer.log.through == 0 and list(writer.log.replay(0)) == [event]
        else:
            assert not frames and writer.log.through == -1
            if history == "unknown":
                assert not writer.ready and not admin.frames_for("/v1/publish")
        if history != "unknown":
            assert writer.ready and len(admin.frames_for("/v1/publish")) == published + 1
        assert writer.log.store.epoch == 1


@pytest.mark.parametrize("drift", ["none", "source", "deletion", "scan", "revision", "watermark"])
def test_same_public_chain_is_insufficient_for_rollback(tmp_path, drift):
    assert expected_rows(3) == expected_rows(4)
    stale_scan, fixed_scan = (raw_scan(snapshot_batch(step)) for step in (3, 4))
    assert stale_scan != fixed_scan
    store = mapping(tmp_path, ("g1", 2, 5), ("g2", 2, 5))
    primary = watermark(shadow, value=fixed_scan)
    changes = {"none": {}, "source": {"source_key": "other"}, "deletion": {"deletion_epoch": 2},
               "scan": {"value": stale_scan}, "revision": {"revision": 1}, "watermark": {"seq": 4}}
    replica = watermark(shadow, generation="g2", **{"value": fixed_scan, **changes[drift]})
    assert shadow.rollback_ready(primary, replica, mapping=store) is (drift == "none")
    assert shadow.upgrade_allowed(primary, replica, mapping=store) is (drift == "none")


async def test_resume_cannot_replace_source_evidence_behind_identical_public_rows(tmp_path):
    with FakeAdmin(tmp_path) as admin:
        writer = coordinator(admin.path, tmp_path)
        build = begin(writer)
        batch = snapshot_batch(1)
        assert await writer.load(build, Snapshot(batch)) == COUNTS[1]
        assert await writer.load(build, Snapshot(batch)) == COUNTS[1]
        reordered = replace(batch, artist_edges=tuple(reversed(batch.artist_edges)))
        assert raw_scan(batch) != raw_scan(reordered)
        with pytest.raises((CoordinatorConflict, ProjectionRefused, CoordinatorUnready)):
            await writer.load(build, Snapshot(reordered))
        assert len(admin.frames_for("/v1/batch")) == 1 and not admin.frames_for("/v1/publish")


def interrupt_scan(socket, root, cut):
    writer = coordinator(socket, Path(root))

    class Interrupted(Snapshot):
        async def iter_full_batches(self, *, expected_totals=None):
            if (expected_totals is None) == (cut == "proof"):
                os._exit(81 if writer.ready else 82)
            yield self.batch

    asyncio.run(writer.load(begin(writer, "next", "prior"), Interrupted(snapshot_batch(2))))


@pytest.mark.parametrize("cut", ["proof", "projection"])
async def test_old_generation_is_disabled_before_scan_and_after_process_exit(tmp_path, cut):
    with FakeAdmin(tmp_path) as admin:
        writer = coordinator(admin.path, tmp_path)
        active = begin(writer, "prior")
        counts = await writer.load(active, Snapshot(snapshot_batch(1)))
        writer.publish(active, through=0, counts=counts)
        assert writer.ready
        writer.log.store.close()
        child = (
            'import sys\nsys.path.insert(0, "tests/m4/sync")\n'
            'from test_t26_recovery import interrupt_scan\ninterrupt_scan(*sys.argv[1:])'
        )
        result = await asyncio.to_thread(
            subprocess.run, [sys.executable, "-B", "-c", child, str(admin.path), str(tmp_path), cut],
            timeout=20, check=False,
        )
        assert result.returncode in (81, 82)
        reopened = coordinator(admin.path, tmp_path)
        assert not admin.frames_for("/v1/delta") and len(admin.frames_for("/v1/publish")) == 1
        assert (result.returncode, reopened.ready) == (82, False)


@pytest.mark.parametrize("fault", ["none", "digest", "aborted", "missing_part"])
async def test_lost_receipt_reconciles_status_without_second_publish(tmp_path, fault):
    with FakeAdmin(tmp_path) as admin:
        writer = coordinator(admin.path, tmp_path)
        build = begin(writer)
        counts = await writer.load(build, Snapshot(snapshot_batch(1)))
        admin.fail("/v1/publish", "drop_after", 1)
        with pytest.raises(CoordinatorUnready):
            writer.publish(build, through=0, counts=counts)
        state = admin.txs[build.tx]
        assert state["state"] == "published" and not writer.ready
        writer.log.store.close()
        admin.fail("/v1/status", "drop", 1)
        interrupted = coordinator(admin.path, tmp_path)
        with pytest.raises(CoordinatorUnready):
            interrupted.recover(build)
        assert not interrupted.ready and interrupted.log.pending()
        interrupted.log.store.close()
        attempts = len(admin.frames_for("/v1/status"))
        assert attempts
        state.update({"none": {}, "digest": {"digest": "0" * 64}, "aborted": {"state": "aborted"},
                      "missing_part": {"next_part": 0}}[fault])
        reopened = coordinator(admin.path, tmp_path)
        assert not reopened.ready
        if fault == "none":
            assert reopened.recover(build) == "published" and reopened.ready
        else:
            with pytest.raises(CoordinatorUnready):
                reopened.recover(build)
            assert not reopened.ready
        assert admin.frames_for("/v1/status")[attempts:]
        assert len(admin.frames_for("/v1/publish")) == 1


@pytest.mark.parametrize("fault", [
    "none", "active", "visible", "manifest_gen", "manifest_source", "manifest_scan",
    "manifest_missing", "shadow_gen", "shadow_rev", "shadow_seq", "shadow_missing",
])
async def test_wire_lost_receipt_reopens_only_matching_catalog(tmp_path, monkeypatch, fault):
    calls = []
    with rust.Sidecar(rust.require_sidecar(), tmp_path) as sidecar:
        writer = coordinator(sidecar.admin_path, tmp_path)
        generation = "a" * 32
        build = writer.begin(generation, parent=None, base_seq=0, schema=rust.schema_hex(),
                             owner=sidecar.owner)
        source = Snapshot(snapshot_batch(1))
        counts = await writer.load(build, source)
        assert build.wire and counts == COUNTS[1]
        proof_data = source.source_proof()
        assert proof_data == await proof(1)
        admin_type = type(writer.admin)
        call = admin_type.call

        def drop_receipt(admin, op, body):
            calls.append(op)
            reply = call(admin, op, body)
            if op == "publish":
                assert reply == {"gen": generation, "visible": 0}
                raise CoordinatorUnready
            return reply

        monkeypatch.setattr(admin_type, "call", drop_receipt)
        with pytest.raises(CoordinatorUnready):
            writer.publish(build, through=0, counts=counts)
        assert writer.log.pending()[:2] == (generation, "publish") and not writer.ready
        lease = rust.acquire(sidecar, generation)
        rust.release(sidecar, lease)
        assert lease["seq"] == 0
        primary = {"generation": generation, "revision": lease["rev"], "seq": 0, "deletion_epoch": 0,
                   "source_key": proof_data["source_key"], "digest": raw_scan(snapshot_batch(1))}
        local = ("sqlite1", "c" * 32, 0)
        replica = dict(primary, generation=local[0], revision=local[1])
        evidence = {"sidecar": primary, "sqlite": replica}
        if fault == "manifest_gen":
            primary["generation"] = "b" * 32
        elif fault == "manifest_source":
            primary["source_key"] = "another-source"
        elif fault == "manifest_scan":
            primary["digest"] = raw_scan(snapshot_batch(6))
        elif fault == "manifest_missing":
            del evidence["sidecar"]
        elif fault == "shadow_gen":
            replica["generation"] = "sqlite2"
        elif fault == "shadow_rev":
            replica["revision"] = "d" * 32
        elif fault == "shadow_seq":
            replica["seq"] = 1
        elif fault == "shadow_missing":
            del evidence["sqlite"]
        (tmp_path / "rollback.json").write_text(json.dumps(evidence))
        writer.log.store.close()
        if fault == "active":
            rust.build_generation(sidecar, expected_rows(1), gen="b" * 32, parent=generation)
        elif fault == "visible":
            rust.assert_ok(rust_write(sidecar, generation, "put", "s0"))
        sidecar.restart()
        ready = rust.readyz(sidecar)
        assert ready["gen"] == ("b" * 32 if fault == "active" else generation)
        assert ready["seq"] == int(fault == "visible") and ready["ready"]
        observations = []
        for _attempt in range(2):
            sync = coordinator(sidecar.admin_path, tmp_path)
            status = sync.status(build)
            assert status["state"] == "published" and status["next_part"] == 1
            assert status["digest"] == rust.chain_digest(sync._hashes(generation))
            catalog = Catalog.__new__(Catalog)
            catalog.root, catalog.sync, catalog.query = tmp_path, sync, Pool(sidecar.query_path)
            catalog.guard, catalog.last, catalog.shadow_required = threading.RLock(), None, True
            catalog.sqlite = SimpleNamespace(source_identity=source.delta_identity()[0])
            catalog.local = lambda: local
            try:
                if fault == "none":
                    assert catalog.observe("sidecar")[:3] == (generation, lease["rev"], 0)
                    assert sync.ready and catalog.proven() and not sync.log.pending()
                    assert sync.log.binding(generation)[1:] == (lease["rev"], 0)
                else:
                    try:
                        catalog.observe("sidecar")
                    except (ControlUnavailable, CoordinatorUnready):
                        opened = False
                    else:
                        opened = True
                    observations.append((opened, sync.ready, catalog.proven()))
            finally:
                assert calls.count("publish") == 1
                catalog.query.close()
                sync.log.store.close()
        if fault != "none":
            assert observations == [(False, False, False)] * 2


@pytest.mark.parametrize("fault", ["none", "paired_scan", "shadow_lag"])
async def test_lost_receipt_with_persisted_shadow(tmp_path, monkeypatch, fault):
    sidecar = rust.Sidecar(rust.require_sidecar(), tmp_path)
    settings = Settings(navidrome_url="http://nav.example", navidrome_user="fixture",
                        index_db_path=str(tmp_path / "index.db"), m3_delta_enabled=True,
                        ai_alias_cache_path=str(tmp_path / "aliases.db"),
                        search_sidecar_socket=str(sidecar.query_path))
    initial = Catalog(tmp_path, settings)
    identity = initial.sqlite.source_identity

    class BoundSnapshot(Snapshot):
        def delta_identity(self):
            _, data = super().delta_identity()
            return identity, dict(data, source_key=identity.source_key, id_generation=identity.source_key)

    writer = initial.bind(bootstrap=True)
    sidecar.owner = writer.log.owner
    parent, generation = "9" * 32, "a" * 32
    rows = expected_rows(1)
    digest = rust.chain_digest([rust.part_sha(rows)])
    scan = raw_scan(snapshot_batch(1))
    with sidecar:
        prior = writer.begin(parent, parent=None, base_seq=0, schema=rust.schema_hex(), owner=sidecar.owner)
        counts = await writer.load(prior, BoundSnapshot(snapshot_batch(1)))
        assert writer.publish(prior, through=0, counts=counts) == {"gen": parent, "visible": 0}
        event = {"seq": 0, "op": "put", "key": rows[0]["key"], "doc": [rows[0]]}
        writer.delta(prior, [event], revision=1)
        assert writer.log.through == 0 and rust.readyz(sidecar)["seq"] == 1
        build = writer.begin(generation, parent=parent, base_seq=0, schema=rust.schema_hex(), owner=sidecar.owner)
        source = BoundSnapshot(snapshot_batch(1))
        assert await writer.load(build, source) == counts
        proof_data = source.source_proof()
        assert proof_data["scan"] == scan and writer._hashes(generation) == [rust.part_sha(rows)]
        anchor = {"tx": build.tx, "gen": generation, "through": 1, "digest": digest, "scan": scan}
        shadow_seq = 0 if fault == "shadow_lag" else 1
        stage = initial.sqlite.begin_generation(identity)
        try:
            stage.prepare(dict(proof_data, intent=anchor))
            stage.apply_batch(source.batch)
            stage.reconcile()
            stage.record_proof(proof_data, "api", {}, delta_checkpoint={})
            stage.verify()
            initial.sqlite.publish_generation(stage)
        finally:
            stage.release()
        seed = initial.sqlite.delta_checkpoint()
        delta = Delta(identity, seed["generation"], (1,), "api", (), (), (),
                      {"revision": seed["revision"], "updated_at": "2026-01-01T00:00:00Z"}, scan, True)
        checkpoint = shadow.apply(initial.sqlite, delta, seed["generation"],
                                  mapping=mapping(tmp_path), seq=shadow_seq, first_seq=0)
        local = checkpoint["generation"], checkpoint["revision"]
        assert checkpoint["delta_base_generation"] == seed["generation"] != local[0]
        assert checkpoint["proof"]["intent"] == anchor and checkpoint["proof"]["scan"] == scan
        admin_type = type(writer.admin)
        call = admin_type.call
        publishes = []

        def drop_receipt(admin, op, body):
            if op != "publish":
                return call(admin, op, body)
            pending = writer.log.pending()
            assert pending[:2] == (generation, "publish") and json.loads(pending[3]) == body
            assert (body["tx"], body["parent"], body["through"], body["digest"], body["counts"]) == (
                build.tx, parent, 1, digest, counts,
            )
            publishes.append(body)
            assert call(admin, op, body) == {"gen": generation, "visible": 1}
            raise CoordinatorUnready

        monkeypatch.setattr(admin_type, "call", drop_receipt)
        with pytest.raises(CoordinatorUnready):
            writer.publish(build, through=0, counts=counts)
        assert len(publishes) == 1 and not writer.ready and writer.log.pending()[:2] == (generation, "publish")
        initial.close()
        sidecar.restart()
        lease = rust.acquire(sidecar, generation)
        rust.release(sidecar, lease)
        assert (lease["gen"], lease["seq"]) == (generation, 1)
        claimed = raw_scan(snapshot_batch(6)) if fault == "paired_scan" else scan
        primary = {"generation": generation, "revision": lease["rev"], "seq": 1, "deletion_epoch": 0,
                   "source_key": identity.source_key, "digest": claimed}
        replica = dict(primary, generation=local[0], revision=local[1])
        (tmp_path / "rollback.json").write_text(json.dumps({"sidecar": primary, "sqlite": replica}))
        observations = []
        for _restart in range(2):
            catalog = Catalog(tmp_path, settings)
            try:
                sync = catalog.bind()
                status = sync.status(build)
                assert (status["state"], status["digest"]) == ("published", digest)
                store = mapping(tmp_path)
                actual = shadow.recover(catalog.sqlite, mapping=store)
                assert actual == checkpoint and catalog.local() == (*local, 0)
                assert store.logical(*local) == shadow_seq and store.physical(shadow_seq) == local
                assert store.physical(1) == (None if fault == "shadow_lag" else local)
                assert (claimed != actual["proof"]["scan"], shadow_seq < lease["seq"]) == (
                    fault == "paired_scan", fault == "shadow_lag",
                )
                try:
                    result = catalog.observe("sidecar")
                except (ControlUnavailable, CoordinatorUnready):
                    opened = False
                else:
                    assert result[:3] == (generation, lease["rev"], 1)
                    opened = True
                observations.append((opened, sync.ready, catalog.proven()))
            finally:
                catalog.close()
        assert len(publishes) == 1
        assert observations == [(fault == "none",) * 3] * 2


def rust_write(sidecar, generation, op, instance=None):
    lease = rust.acquire(sidecar, generation)
    seq = lease["seq"] + 1
    rust.release(sidecar, lease)
    rows = None if op == "delete" else [rust.doc("song", "s0", name="Quartz", instance=instance)]
    event = {"seq": seq, "key": rust.key("song", "s0"), "op": op, "doc": rows}
    return rust.call(sidecar.admin_path, "/v1/delta", admin=True, gen=generation, rev=lease["rev"],
                     **{"from": seq}, events=[event])


@pytest.mark.parametrize("history", ["published", "retired", "never", "wildcard"])
def test_real_sidecar_instance_fences_after_restart(tmp_path, history):
    with rust.Sidecar(rust.require_sidecar(), tmp_path) as sidecar:
        rows = [rust.doc("song", "s7", name="Twin")]
        if history in ("published", "retired"):
            rows.append(rust.doc("song", "s0", name="Quartz", instance="old"))
        generation, _, _, published = rust.build_generation(sidecar, rows)
        if history == "retired":
            generation, _, _, published = rust.build_generation(sidecar, rows[:1], parent=generation)
            sidecar.restart()
        if history != "never":
            rust.assert_ok(rust_write(sidecar, generation, "delete"))
        sidecar.restart()
        lease = rust.acquire(sidecar, generation)
        try:
            assert lease["seq"] == published["visible"] + int(history != "never")
            assert rust.search(sidecar, lease, query="Quartz")["hits"] == []
        finally:
            rust.release(sidecar, lease)
        if history != "never":
            assert rust_write(sidecar, generation, "put", "old").status == 409
        reply = rust_write(sidecar, generation, "put", "new")
        if history == "wildcard":
            assert reply.status == 409
        else:
            rust.assert_ok(reply)
        sidecar.restart()
        lease = rust.acquire(sidecar, generation)
        try:
            hits = rust.search(sidecar, lease, query="Quartz")["hits"]
            assert lease["seq"] == published["visible"] + int(history != "never") + int(history != "wildcard")
            assert [hit["key"]["id"] for hit in hits] == ([] if history == "wildcard" else ["s0"])
        finally:
            rust.release(sidecar, lease)


# Only populate a new synthetic DB. Both production readers consume that same snapshot.
async def joint_source(root, index):
    from test_t26_isolation import DISPLAY, NAMES, approval

    from app.catalog_build import create_builder
    from tests.test_m3_delta_db import make_source

    _, db = make_source(root, count=1)
    try:
        with db:
            db.executescript("""
                ALTER TABLE library RENAME TO old_library;
                CREATE TABLE library(id,name);
                INSERT INTO library SELECT id,name FROM old_library;
                DROP TABLE old_library;
            """)
            if index == 6:
                db.execute("UPDATE album SET name=?", (NAMES[index],))
                db.execute("UPDATE media_file SET album=?", (NAMES[index],))
            elif index >= 0:
                db.execute("UPDATE media_file SET title=?", (NAMES[index],))
    finally:
        db.close()
    path = root / "navidrome.db"
    settings = Settings(navidrome_url="http://delta.test", navidrome_user="indexer",
                        navidrome_db_path=str(path), index_db_path=str(root / "index.db"))
    builder = create_builder(settings)
    owner = (await builder.source.probe_identity())[0].source_key
    ident = "a1" if index == 6 else "s00000"
    records = [] if index < 0 else [approval(owner, index, ident)]
    builder.source.verified_names = records
    terms = ["旧日星辰"] if index < 0 else [DISPLAY[index]]
    if index in (1, 2, 3, 6):
        terms.append("QuartzEcho")
    if index in (4, 5):
        terms.extend(records[0]["aliases"])
    return builder, path, owner, records, ident, terms


def sqlite_results(backend, kind, term, library=1):
    from app.catalog_models import SearchRequest

    result = backend.search_ids(SearchRequest(term, kind=kind, library_ids=(library,)))
    return [hit.entity_id for hit in result.hits]


@pytest.mark.parametrize("index", range(-1, 7))
async def test_physical_sqlite_safe_fts(tmp_path, index, caplog):
    from hashlib import sha256

    builder, path, owner, _, ident, terms = await joint_source(tmp_path, index)
    before = sha256(path.read_bytes()).digest()
    await builder.build()
    assert builder.backend.delta_checkpoint()["proof"]["source_key"] == owner
    kind = "album" if index == 6 else "song"
    with builder.backend.read_lease() as lease:
        rows = lease.connection.execute(
            "SELECT kind,upstream_id,name FROM catalog_entity ORDER BY kind"
        ).fetchall()
        assert_private(json.dumps([list(row) for row in rows], ensure_ascii=False) + caplog.text)
        assert (kind, ident, terms[0]) in [tuple(row) for row in rows]
        assert len(rows) == 3 and lease.manifest.verified
        catalog = lease.scope.directory / lease.generation_id / "catalog.db"
        for file in catalog.parent.glob("catalog.db*"):
            assert b"Canary" not in file.read_bytes()
    for term in terms:
        assert sqlite_results(builder.backend, kind, term) == [ident]
        assert sqlite_results(builder.backend, kind, term, 2) == []
    if index == 6:
        assert sqlite_results(builder.backend, "song", "旧日星辰") == ["s00000"]
    assert sha256(path.read_bytes()).digest() == before


@pytest.mark.parametrize("index", range(-1, 7))
async def test_same_source_import_rust_sqlite_restart(tmp_path, index, caplog):
    from hashlib import sha256

    from app.catalog_build import create_builder

    builder, path, owner, records, ident, terms = await joint_source(tmp_path, index)
    before = sha256(path.read_bytes()).digest()
    policy = tmp_path / "verified.json"
    policy.write_text(json.dumps(records))
    kind = "album" if index == 6 else "song"
    binary = Path(os.getenv("IMPORTER_BIN", "/root/.cache/m4-cargo-target/debug/importer"))
    assert binary.is_file(), "build the real importer before acceptance"
    generation = "c" * 32
    with rust.Sidecar(rust.require_sidecar(), tmp_path / "rust", owner=owner) as side:
        tx = rust.begin(side, generation)
        proc = await asyncio.to_thread(
            subprocess.run, [binary, path, tx, owner, "512"], check=False,
            capture_output=True, timeout=20, env=dict(os.environ, VERIFIED_NAMES_PATH=str(policy)),
        )
        assert sha256(path.read_bytes()).digest() == before
        assert_private((proc.stdout + proc.stderr).decode())
        if proc.returncode:
            assert not proc.stdout
            pytest.fail("real importer refused the verified snapshot before emitting a batch")
        frame, chain = map(json.loads, proc.stdout.splitlines())
        assert frame["tx"] == tx and frame["part"] == 0
        assert frame["sha256"] == rust.part_sha(frame["rows"])
        assert chain["digest"] == rust.chain_digest([frame["sha256"]])
        (target,) = [row for row in frame["rows"] if row["key"] == rust.key(kind, ident)]
        assert (target["name"], target["library"], target["instance"]) == (terms[0], "1", ident)
        assert target["aliases"] == terms[1:]
        assert_private(json.dumps(frame, ensure_ascii=False))
        reply = rust.uds_request(side.admin_path, "POST", "/v1/batch", frame)
        assert rust.assert_ok(reply)["rid"] == frame["rid"]
        rust.publish(side, tx, [frame["sha256"]], counts=(1, 1, 1))
        await builder.build()
        cp = builder.backend.delta_checkpoint()
        assert cp["proof"]["source_key"] == owner
        mapping = shadow.ShadowMapping(tmp_path / "map.db")
        mapping.record(cp["generation"], cp["revision"], 0)
        for restart in (False, True):
            if restart:
                side.restart()
                builder = create_builder(builder.settings)
                mapping = shadow.ShadowMapping(tmp_path / "map.db")
            assert shadow.recover(builder.backend, mapping=mapping) == cp
            assert rust.readyz(side)["gen"] == generation
            probes = [(kind, term, [ident]) for term in terms]
            if index == 6:
                probes.append(("song", "旧日星辰", ["s00000"]))
            if 0 <= index < 6:
                probes.append(("song", "旧日星辰", []))
            for category, term, expected in probes:
                lease = rust.acquire(side, generation)
                try:
                    assert lease["seq"] == 0
                    if not restart:
                        mapping.record(generation, lease["rev"], 0)
                    assert mapping.logical(generation, lease["rev"]) == mapping.logical(
                        cp["generation"], cp["revision"]) == 0
                    hits = rust.search(side, lease, query=term, kinds=(category,))["hits"]
                    assert [(h["library"], h["key"]) for h in hits] == [
                        ("1", rust.key(category, key)) for key in expected]
                    assert sqlite_results(builder.backend, category, term) == expected
                finally:
                    rust.assert_ok(rust.release(side, lease))
        assert_private(caplog.text)
        assert sha256(path.read_bytes()).digest() == before


async def test_real_sidecar_keeps_each_compatible_id_and_drops_old_aliases(tmp_path):
    with rust.Sidecar(rust.require_sidecar(), tmp_path) as side:
        parent = None
        for step in (2, 6):
            source = Snapshot(snapshot_batch(step))
            try:
                (part,) = [p async for p in source_parts(source, max_dangling_edge_bps=0)]
            except ProjectionRefused:
                pytest.fail("cannot build a searchable verified graph")
            assert part.rows == expected_rows(step)
            generation, _, _, _ = rust.build_generation(side, part.rows, parent=parent)
            side.restart()
            for kind, term, ids in [
                ("song", "Quartz Echo", ["s1", "s2", "s3"]),
                ("song", "QuartzEcho", ["s1", "s2", "s3"]),
                ("album", "QuartzEcho", ["bad"]),
                ("album", "Quartz Echo", ["bad"]),
                ("song", "Dawn", ["s4"]),
                ("song", "Dusk", []),
                ("song", "Twin", ["s6", "s7"]),
                ("song", "Clean4", []),
            ]:
                expected = ids
                if step == 6 and term != "Twin":
                    expected = ["s4"] if term == "Clean4" else []
                lease = rust.acquire(side, generation)
                try:
                    hits = rust.search(side, lease, kinds=(kind,), query=term)["hits"]
                    if step == 6 and term == "Clean4":
                        # The literal match ranks ahead of legitimate fuzzy Clean* neighbors.
                        assert hits and hits[0]["key"] == rust.key("song", "s4")
                        assert all(h["library"] == "1" and h["key"]["kind"] == "song"
                                   and h["key"]["id"] in {"s1", "s2", "s3", "s4", "s5"}
                                   for h in hits)
                    else:
                        assert sorted((h["library"], h["key"]["kind"], h["key"]["id"])
                                      for h in hits) == [("1", kind, ident) for ident in expected]
                finally:
                    rust.assert_ok(rust.release(side, lease))
            parent = generation
