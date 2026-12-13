"""Locked M4 T-16 coordinator write state machine, idempotency and recovery.

Frozen contract
---------------
``coordinator.Coordinator(socket_path, log=...)`` is the only writer. It speaks
the admin v1 routes over the configured UDS with ``budget_ms <= 5000``, a fresh
32-hex ``rid`` per RPC and integer ``rev``/``from``/``applied``/``visible``/
``next_part``.

* ``EventLog`` assigns monotonic seq durably: ``through`` is the last fsynced
  seq (``-1`` when empty), ``next_seq`` is ``through + 1``, appending a gap
  raises ``SequenceGap`` and changes nothing.
* ``begin`` is idempotent per generation; the same generation with different
  parent/base_seq raises ``CoordinatorConflict`` without a second RPC.
* ``batch`` splits rows with the shared encoder, sends contiguous parts and
  replays an identical call from memory without resending. A lost reply is
  resolved by ``status``: an applied part is never assumed lost and resent.
* ``delta`` CAS-checks the expected revision: a skip raises ``SequenceGap``, a
  different payload under the same revision raises ``CoordinatorConflict``
  without an RPC, an admin 409 raises ``CoordinatorConflict`` and changes
  neither the log nor the build revision. An exact duplicate replays the
  original reply.
* ``publish`` only accepts the contiguous ``through`` already in the log and
  the chain digest of the sent parts; a conflict is reported, never retried as
  if it succeeded.
* A crash between publish and its reply leaves a durable intent. ``recover``
  reconciles it with ``status``; ``published`` is accepted without a second
  publish. An unverifiable status raises ``CoordinatorUnready``, sets
  ``ready`` false and never infers success.
"""

import hashlib

import pytest
from sync_world import FakeAdmin, assert_frame_discipline, compact

GENERATION = "g-20261213"
SCHEMA = "ab" * 32
OWNER = "cd" * 32


def coordinator_module():
    import importlib

    return importlib.import_module("app.m4_sync.coordinator")


def make_log(tmp_path):
    return coordinator_module().EventLog(tmp_path / "events.log")


def make_coordinator(admin, tmp_path):
    return coordinator_module().Coordinator(str(admin.path), log=make_log(tmp_path))


def doc(ident, name="夜曲"):
    return {
        "key": {"kind": "song", "id": ident}, "library": "1", "instance": ident,
        "name": name, "aliases": [], "genres": [], "year": None, "duration_ms": None,
        "version": "unknown", "mbid": None, "isrc": None, "edges": [],
    }


def rows(count=2):
    return [doc(f"s{index}") for index in range(count)]


def events(start, count=2):
    return [{"seq": start + index, "key": {"kind": "song", "id": f"s{start + index}"},
             "op": "delete", "doc": None} for index in range(count)]


def begin(coordinator):
    return coordinator.begin(GENERATION, parent=None, base_seq=0, schema=SCHEMA, owner=OWNER)


def test_begin_is_idempotent_per_generation(tmp_path):
    with FakeAdmin(tmp_path) as admin:
        coordinator = make_coordinator(admin, tmp_path)
        assert coordinator.ready is True
        first = begin(coordinator)
        second = begin(coordinator)
        assert second == first
        assert first.generation == GENERATION and first.base_seq == 0
        assert len(admin.frames_for("/v1/begin")) == 1
        with pytest.raises(coordinator.CoordinatorConflict):
            coordinator.begin(GENERATION, parent=None, base_seq=3, schema=SCHEMA, owner=OWNER)
        assert len(admin.frames_for("/v1/begin")) == 1
        assert_frame_discipline(admin.frames)


def test_batch_hashes_parts_and_replays_identical_calls(tmp_path):
    with FakeAdmin(tmp_path) as admin:
        coordinator = make_coordinator(admin, tmp_path)
        build = begin(coordinator)
        payload = rows(2)
        assert coordinator.batch(build, payload) == 1
        assert coordinator.batch(build, payload) == 1
        assert len(admin.frames_for("/v1/batch")) == 1
        frame = admin.frames_for("/v1/batch")[0]
        assert frame.json["part"] == 0
        assert frame.json["sha256"] == hashlib.sha256(compact(payload).encode()).hexdigest()
        assert_frame_discipline(admin.frames)


def test_lost_batch_reply_is_confirmed_not_double_counted(tmp_path):
    with FakeAdmin(tmp_path) as admin:
        coordinator = make_coordinator(admin, tmp_path)
        build = begin(coordinator)
        admin.fail("/v1/batch", "drop_after", 1)
        payload = rows(2)
        assert coordinator.batch(build, payload) == 1
        sent = admin.frames_for("/v1/batch")
        assert sent, "the part must have reached the admin"
        assert {frame.json["part"] for frame in sent} == {0}
        assert {frame.json["sha256"] for frame in sent} == {
            hashlib.sha256(compact(payload).encode()).hexdigest()}
        assert admin.frames_for("/v1/status"), "an unacknowledged part requires status"
        assert coordinator.batch(build, rows(1)) == 2
        assert_frame_discipline(admin.frames)


def test_delta_rejects_skips_and_payload_conflicts(tmp_path):
    with FakeAdmin(tmp_path) as admin:
        coordinator = make_coordinator(admin, tmp_path)
        build = begin(coordinator)
        with pytest.raises(coordinator.SequenceGap):
            coordinator.delta(build, events(0), revision=2)
        assert admin.frames_for("/v1/delta") == []

        applied = coordinator.delta(build, events(0), revision=1)
        assert applied == {"applied": 2, "visible": 2}
        assert build.revision == 1
        assert coordinator.log.through == 1
        assert len(admin.frames_for("/v1/delta")) == 1

        assert coordinator.delta(build, events(0), revision=1) == applied
        assert len(admin.frames_for("/v1/delta")) == 1

        with pytest.raises(coordinator.CoordinatorConflict):
            coordinator.delta(build, events(0, 1), revision=1)
        assert len(admin.frames_for("/v1/delta")) == 1

        admin.fail("/v1/delta", "conflict", 1)
        with pytest.raises(coordinator.CoordinatorConflict):
            coordinator.delta(build, events(2), revision=2)
        assert build.revision == 1 and coordinator.log.through == 1
        assert_frame_discipline(admin.frames)


def test_event_log_is_monotonic_durable_and_never_skips(tmp_path):
    coordinator = coordinator_module()
    log = coordinator.EventLog(tmp_path / "events.log")
    assert log.through == -1 and log.next_seq == 0
    assert log.append(events(0)) == 1
    with pytest.raises(coordinator.SequenceGap):
        log.append(events(3, 1))
    assert log.through == 1
    assert [event["seq"] for event in log.replay(0)] == [0, 1]

    reopened = coordinator.EventLog(tmp_path / "events.log")
    assert reopened.through == 1
    assert [event["seq"] for event in reopened.replay(1)] == [1]
    assert reopened.append([events(2, 1)[0]]) == 2
    assert reopened.next_seq == 3


def test_publish_requires_contiguous_through_and_the_sent_digest(tmp_path):
    with FakeAdmin(tmp_path) as admin:
        coordinator = make_coordinator(admin, tmp_path)
        build = begin(coordinator)
        coordinator.batch(build, rows(2))
        coordinator.delta(build, events(0), revision=1)

        with pytest.raises(ValueError):
            coordinator.publish(build, through=0, counts=[2, 0, 0])
        assert admin.frames_for("/v1/publish") == []

        result = coordinator.publish(build, through=1, counts=[2, 0, 0])
        assert result["gen"] == GENERATION and result["visible"] == 1
        publish = admin.frames_for("/v1/publish")[0]
        state = admin.txs[build.tx]
        assert publish.json["digest"] == state["digest"]
        assert publish.json["counts"] == [2, 0, 0]
        assert publish.json["through"] == 1
        assert_frame_discipline(admin.frames)


def test_crash_after_publish_recovers_from_the_durable_intent(tmp_path):
    with FakeAdmin(tmp_path) as admin:
        coordinator = make_coordinator(admin, tmp_path)
        build = begin(coordinator)
        coordinator.batch(build, rows(2))
        coordinator.delta(build, events(0), revision=1)
        admin.fail("/v1/publish", "drop_after", 1)
        try:
            result = coordinator.publish(build, through=1, counts=[2, 0, 0])
        except coordinator.CoordinatorUnready:
            assert coordinator.ready is False
        else:
            assert result["gen"] == GENERATION
        assert len(admin.frames_for("/v1/publish")) == 1

        recovered = make_coordinator(admin, tmp_path)
        assert recovered.recover(build) == "published"
        assert recovered.ready is True
        assert len(admin.frames_for("/v1/publish")) == 1
        assert_frame_discipline(admin.frames)


def test_unverifiable_recovery_isolates_instead_of_claiming_success(tmp_path):
    with FakeAdmin(tmp_path) as admin:
        coordinator = make_coordinator(admin, tmp_path)
        build = begin(coordinator)
        coordinator.batch(build, rows(2))
        coordinator.delta(build, events(0), revision=1)
        admin.fail("/v1/publish", "drop_after", 1)
        admin.fail("/v1/status", "drop", 2)
        try:
            coordinator.publish(build, through=1, counts=[2, 0, 0])
        except coordinator.CoordinatorUnready:
            pass
        before = len(admin.frames_for("/v1/publish"))
        assert before >= 1
        with pytest.raises(coordinator.CoordinatorUnready):
            coordinator.recover(build)
        assert coordinator.ready is False
        assert len(admin.frames_for("/v1/publish")) == before
        assert admin.txs[build.tx]["state"] == "published"


def test_abort_and_status_share_the_same_tx(tmp_path):
    with FakeAdmin(tmp_path) as admin:
        coordinator = make_coordinator(admin, tmp_path)
        build = begin(coordinator)
        assert coordinator.abort(build) is True
        assert coordinator.status(build)["state"] == "aborted"
        assert len(admin.frames_for("/v1/abort")) == 1
        assert len(admin.frames_for("/v1/status")) == 1
        assert_frame_discipline(admin.frames)
