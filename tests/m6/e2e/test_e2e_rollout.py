"""M6 T-27d end-to-end rollout, switch, rollback and fault-injection tests."""

from __future__ import annotations

import threading
import time
from dataclasses import replace

import pytest

from app.m5_kb.m6_contract import CandidatePlan
from app.m5_kb.runtime import Refused
from app.m6_rollout import (
    BreakerConfig,
    CandidateRejected,
    CircuitOpen,
    ReconcileDrift,
    ReconciliationScheduler,
    RollbackRefused,
    RolloutError,
    RolloutRouter,
    verify_candidate,
)
from tests.m6.e2e.support import (
    NEW_ALBUM_KEY,
    NEW_DOC,
    NEW_ROWS,
    NEW_WORK_ID,
    artifact_from_snapshot,
    build_snapshot,
    make_delta,
    make_harness,
    new_album_delta,
    new_seed,
)
from tests.m6.fixtures import golden_v1 as golden

ULTRAMAN_NAMES = golden.L1_ROOTS_GOLDEN[0]["variants"]


def test_new_ost_album_automates_rollout_and_trilingual_authorized_search(tmp_path, record_property):
    harness = make_harness(tmp_path)
    harness.poller.enqueue(new_album_delta())
    started = time.monotonic()
    outcome = harness.engine.run_cycle()
    elapsed = time.monotonic() - started

    assert outcome.status == "switched"
    assert outcome.generation and outcome.generation != "gen-base"
    assert outcome.router_stage == "100"
    assert outcome.poll_seconds >= 0.0
    assert outcome.build_seconds >= 0.0
    assert outcome.verify_seconds >= 0.0
    assert outcome.switch_seconds <= 3.0
    assert outcome.first_response_seconds >= 0.0
    for field in ("poll_seconds", "build_seconds", "verify_seconds", "switch_seconds"):
        record_property(field, getattr(outcome, field))
    assert elapsed < 3.0
    assert harness.runtime.active_generation() == outcome.generation
    assert harness.engine.active_generation() == outcome.generation
    assert harness.discovery.calls
    assert harness.binder.resolve_calls
    assert harness.binder.build_calls
    assert harness.source.calls

    # The single automatic cycle traversed every staged rollout tier.
    switch_events = [event for event in harness.engine.events if event["event"] == "switch"]
    assert len(switch_events) == 1
    assert switch_events[0]["stages"] == ["shadow", "1", "10", "100"]

    # Original album title, song name, and zh/ja/en work names are searchable.
    queries = (
        "奥特曼 电视原声带",
        "光之主题",
        *ULTRAMAN_NAMES,
    )
    response_started = time.monotonic()
    for query in queries:
        response = harness.engine.search_response(query, request_key="authorized-user")
        if query == queries[0]:
            record_property("cycle_to_authorized_seconds", time.monotonic() - started)
        assert response.authorized is True
        assert response.accepted is True
        assert response.generation == outcome.generation
        assert response.count == 1
        assert response.rows[0]["key"]["id"] == "ultraman-theme"
        assert response.rows[0]["works"][0]["work_id"] == NEW_WORK_ID
    first_authorized = time.monotonic() - response_started
    assert first_authorized >= 0.0

    # Baseline content remains searchable and unauthorized reads are refused.
    baseline = harness.engine.search_response("Star")
    assert baseline.rows and baseline.rows[0]["key"]["id"] == "star"
    with pytest.raises(RolloutError, match="unauthorized"):
        harness.engine.search_response("光之主题", authorized=False)
    with pytest.raises(RolloutError, match="unauthorized"):
        harness.engine.search_response("Star", authorized=False)
    assert baseline.generation == outcome.generation


def test_new_album_not_searchable_before_switch_and_staged_percentages(tmp_path):
    harness = make_harness(tmp_path, auto_promote=False)
    harness.poller.enqueue(new_album_delta())
    outcome = harness.engine.run_cycle()
    assert outcome.status == "staged"
    candidate = outcome.candidate
    assert candidate is not None
    candidate_generation = candidate.generation
    assert harness.runtime.active_generation() == "gen-base"

    # Shadow mode keeps all production traffic on the old generation.
    assert harness.engine.router.choose_generation("user-1") == "gen-base"
    harness.engine.router.observe_poll()
    harness.engine.router.observe_probe(authorized=True, ok=True, latency=0.01)
    harness.engine.router.advance()
    assert harness.engine.router.stage == "1"
    assert harness.engine.router.choose_generation("user-1") in {
        "gen-base",
        candidate_generation,
    }

    # Without a fresh complete poll and authorized probe the router will not advance.
    with pytest.raises(RolloutError, match="stage_not_ready"):
        harness.engine.router.advance()

    keys = [f"request-{index}" for index in range(4000)]
    tier_one = sum(
        harness.engine.router.choose_generation(key) == candidate_generation for key in keys
    )
    assert 10 <= tier_one <= 90

    harness.engine.router.observe_poll()
    harness.engine.router.observe_probe(authorized=True, ok=True, latency=0.01)
    candidate_page = harness.engine.search_response(
        "奥特曼",
        request_key=next(
            key
            for key in keys
            if harness.engine.router.choose_generation(key) == candidate_generation
        ),
    )
    assert candidate_page.generation == candidate_generation
    assert candidate_page.rows
    old_page = harness.engine.search_response(
        "奥特曼",
        request_key=next(
            key
            for key in keys
            if harness.engine.router.choose_generation(key) == "gen-base"
        ),
    )
    assert old_page.generation == "gen-base"
    assert old_page.rows == ()

    harness.engine.router.advance()
    assert harness.engine.router.stage == "10"
    tier_ten = sum(
        harness.engine.router.choose_generation(key) == candidate_generation for key in keys
    )
    assert 250 <= tier_ten <= 550
    assert tier_ten > tier_one

    # The 100% transition performs the short serial activation.
    harness.engine._set_rollback_ready("gen-base", candidate_generation)
    harness.engine.router.observe_poll()
    harness.engine.router.observe_probe(authorized=True, ok=True, latency=0.01)
    switched = harness.engine.router.advance(timeout=3.0)
    assert switched is not None
    assert switched.router_stage == "100"
    assert harness.engine.router.stage == "100"
    assert harness.runtime.active_generation() == candidate_generation
    assert harness.engine.router.choose_generation("any-user") == candidate_generation


def test_request_generation_pinning_and_old_epoch_rejection(tmp_path):
    harness = make_harness(tmp_path, auto_promote=False)
    harness.poller.enqueue(new_album_delta())
    outcome = harness.engine.run_cycle()
    candidate = outcome.candidate
    assert candidate is not None

    old_ticket = harness.runtime.begin_request("")
    old_rows = harness.runtime.enrich([NEW_DOC], ticket=old_ticket)
    assert "works" not in old_rows[0]
    assert harness.runtime.finish_request(old_ticket) is True

    pinned_ticket = harness.runtime.begin_request("", generation=candidate.generation)
    pinned_rows = harness.runtime.enrich([NEW_DOC], ticket=pinned_ticket)
    assert pinned_rows[0]["works"][0]["work_id"] == NEW_WORK_ID
    assert harness.runtime.finish_request(pinned_ticket) is True

    in_flight = harness.runtime.begin_request("")
    assert harness.runtime.enrich([NEW_DOC], ticket=in_flight) == [NEW_DOC]

    harness.engine._set_rollback_ready("gen-base", candidate.generation)
    activated = []

    def switch():
        activated.append(
            harness.runtime.activate_generation(
                candidate.generation,
                rollback_ready=harness.engine.router.rollback_ready_ok,
                timeout=3.0,
            )
        )

    thread = threading.Thread(target=switch)
    thread.start()
    deadline = time.monotonic() + 2.0
    while not harness.runtime._switching and time.monotonic() < deadline:
        time.sleep(0.001)
    assert harness.runtime._switching is True
    # The old-epoch request completes while activation waits to drain it.
    assert harness.runtime.finish_request(in_flight) is True
    thread.join(3.0)
    assert not thread.is_alive()
    assert activated and activated[0].seconds <= 3.0
    assert activated[0].drained_old == 1
    with pytest.raises(Refused, match="late_epoch"):
        harness.runtime.enrich([NEW_DOC], ticket=in_flight)
    fresh = harness.runtime.begin_request("")
    assert harness.runtime.enrich([NEW_DOC], ticket=fresh)[0]["works"][0][
        "work_id"
    ] == NEW_WORK_ID
    assert harness.runtime.finish_request(fresh) is True


@pytest.mark.parametrize("point", ["pending", "after_index_commit", "pre_switch"])
def test_fault_before_switch_keeps_old_generation_available_and_retry_succeeds(tmp_path, point):
    def failing_hook(**_kwargs):
        raise RolloutError(point)

    harness = make_harness(tmp_path, fault={point: failing_hook})
    harness.poller.enqueue(new_album_delta())

    outcome = harness.engine.run_cycle()
    assert outcome.status == "failed"
    assert outcome.error == point
    assert harness.engine.active_generation() == "gen-base"
    assert harness.runtime.active_generation() == "gen-base"
    assert harness.engine.search_response("Star").count == 1
    assert harness.engine.search_response("奥特曼").count == 0
    assert NEW_ALBUM_KEY in harness.engine.queue.pending_keys()

    harness.engine.fault = None
    retry = harness.engine.run_cycle()
    assert retry.status == "switched"
    assert retry.generation != "gen-base"
    assert harness.runtime.active_generation() == retry.generation
    assert harness.engine.search_response("奥特曼").count == 1
    for name in ULTRAMAN_NAMES:
        assert harness.engine.search_response(name).count == 1


def test_append_failure_catches_up_and_rebuilds_without_interruption(tmp_path):
    holder = {}

    def append_failure(**_kwargs):
        harness = holder["harness"]
        assert harness.engine.active_generation() == "gen-base"
        assert harness.runtime.active_generation() == "gen-base"
        assert harness.engine.search_response("Star").count == 1
        assert harness.engine.search_response("奥特曼").count == 0
        raise RolloutError("append_failed_injected")

    harness = make_harness(tmp_path, fault={"append": append_failure})
    holder["harness"] = harness
    harness.poller.enqueue(new_album_delta(("cp", 1)))
    harness.poller.enqueue(make_delta(("cp", 2), revision=2))

    outcome = harness.engine.run_cycle()
    assert outcome.status == "switched"
    assert any(event["event"] == "append_failed" for event in harness.engine.events)
    assert any(event["event"] == "catch_up_rebuild" for event in harness.engine.events)
    assert len(harness.binder.build_calls) >= 2
    assert harness.runtime.active_generation() == outcome.generation
    assert harness.engine.search_response("奥特曼").count == 1
    assert harness.engine.search_response("Star").count == 1


def test_post_switch_circuit_breaker_rolls_back_within_three_seconds(tmp_path, record_property):
    holder = {}

    def post_switch_fault(**_kwargs):
        harness = holder["harness"]
        # Simulate an observed isolation leak/wrong binding on the new generation.
        harness.engine.router.record_outcome(leak=True, trigger_rollback=False)
        raise CircuitOpen("isolation_leak")

    harness = make_harness(tmp_path, fault={"post_switch": post_switch_fault})
    holder["harness"] = harness
    harness.poller.enqueue(new_album_delta())

    started = time.monotonic()
    outcome = harness.engine.run_cycle()
    elapsed = time.monotonic() - started

    assert outcome.status == "rolled_back"
    assert outcome.error == "isolation_leak"
    assert outcome.candidate is not None
    assert outcome.candidate.generation == "gen-base"
    assert harness.engine.active_generation() == "gen-base"
    assert harness.runtime.active_generation() == "gen-base"
    assert harness.engine.last_rollback is not None
    rollback = harness.engine.last_rollback
    assert rollback.generation == "gen-base"
    record_property("rollback_seconds", rollback.timing.seconds)
    assert rollback.timing.seconds <= 3.0
    assert elapsed <= 3.0
    assert harness.engine.search_response("Star").count == 1
    assert harness.engine.search_response("奥特曼").count == 0
    assert harness.engine.search_response("光之主题").count == 0
    assert any(event["event"] == "rollback" for event in harness.engine.events)


def test_deletion_fence_never_rewinds_and_fail_closed_without_safe_copy(tmp_path):
    harness = make_harness(tmp_path)
    candidate_snapshot = build_snapshot(tmp_path / "fenced-candidate", include_new=True)
    candidate = artifact_from_snapshot(
        candidate_snapshot,
        "gen-fence",
        base_generation="gen-base",
        revision=2,
        seq=1,
        deletion_fence=1,
    )
    harness.engine.verified["gen-fence"] = candidate

    # A higher deletion fence candidate cannot treat the lower-fence old copy as
    # a safe rollback target before switch.
    assert harness.engine._rollback_ready_ok("gen-base", "gen-fence") is False
    harness.runtime.stage_generation(harness.engine._spec(candidate))
    activated = harness.runtime.activate_generation("gen-fence")
    assert activated.seconds <= 3.0
    assert harness.runtime.active_generation() == "gen-fence"

    harness.engine.router.old_generation = "gen-fence"
    harness.engine.router.rollback_generation = "gen-base"
    with pytest.raises(RollbackRefused):
        harness.engine.router.rollback(
            "deletion_fence_regression",
            target="gen-base",
            timeout=3.0,
        )
    assert harness.engine.router.fail_closed is True
    with pytest.raises(Refused, match="fail_closed"):
        harness.runtime.enrich([NEW_DOC])
    with pytest.raises(CircuitOpen, match="fail_closed"):
        harness.engine.router.begin_request("", request_key="after-fail-closed")
    with pytest.raises(CircuitOpen, match="fail_closed"):
        harness.engine.router.choose_generation("after-fail-closed")


def test_stale_evidence_rebuilds_candidate_before_switch(tmp_path):
    holder = {}

    def mutate_source(**_kwargs):
        harness = holder["harness"]
        if harness.source.state.member_digest != "fresh-member-digest":
            harness.source.state = replace(
                harness.source.state,
                member_digest="fresh-member-digest",
                source_rev="rev-2",
            )

    harness = make_harness(tmp_path, fault={"after_index_commit": mutate_source})
    holder["harness"] = harness
    harness.poller.enqueue(new_album_delta())

    outcome = harness.engine.run_cycle()
    assert outcome.status == "switched"
    assert len(harness.binder.build_calls) >= 2
    assert harness.engine.queue.stale_rebuilds >= 1
    assert any(event["event"] == "stale_evidence" for event in harness.engine.events)
    assert harness.runtime.active_generation() == outcome.generation
    assert harness.engine.search_response("奥特曼").count == 1


def test_revoked_authorization_cancels_pending_candidate_and_keeps_old_available(tmp_path):
    holder = {}

    def revoke(**_kwargs):
        harness = holder["harness"]
        harness.source.state = replace(harness.source.state, authorized=False)

    harness = make_harness(tmp_path, fault={"after_index_commit": revoke})
    holder["harness"] = harness
    harness.poller.enqueue(new_album_delta())

    outcome = harness.engine.run_cycle()
    assert outcome.status == "idle"
    assert harness.engine.active_generation() == "gen-base"
    assert harness.runtime.active_generation() == "gen-base"
    assert harness.engine.search_response("Star").count == 1
    assert harness.engine.search_response("奥特曼").count == 0
    assert NEW_ALBUM_KEY not in harness.engine.queue.pending_keys()
    assert len(harness.binder.build_calls) == 1


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("ambiguity", 1, "ambiguity"),
        ("isolation_leaks", 1, "isolation_leak"),
        ("cross_library", 1, "cross_library"),
        ("dangling_edges", 1, "dangling_edges"),
        ("work_coverage_missing", 1, "work_coverage_missing"),
        ("dual_index_consistent", False, "dual_index_inconsistent"),
        ("dual_index_tuples", {}, "dual_index_tuple_missing"),
        ("shadow_consistent", False, "shadow_mismatch"),
    ],
)
def test_candidate_verifier_rejects_unsafe_candidates(tmp_path, field, value, reason):
    snapshot = build_snapshot(tmp_path / f"bad-{field}", include_new=True)
    artifact = artifact_from_snapshot(
        snapshot,
        f"gen-bad-{field}",
        base_generation="gen-base",
        revision=2,
        seq=1,
        **{field: value},
    )
    with pytest.raises(CandidateRejected, match=reason):
        verify_candidate(artifact)


def test_candidate_verifier_rejects_digest_tuple_and_isolation_leak(tmp_path):
    snapshot = build_snapshot(tmp_path / "bad-digests", include_new=True)
    artifact = artifact_from_snapshot(
        snapshot,
        "gen-bad-digest",
        base_generation="gen-base",
        revision=2,
        seq=1,
    )
    with pytest.raises(CandidateRejected, match="bindings_digest_mismatch"):
        verify_candidate(
            artifact,
            digests={"bindings": "0" * 64},
        )
    expected_tuple = artifact.tuple.as_tuple()
    with pytest.raises(CandidateRejected, match="tuple_mismatch"):
        verify_candidate(artifact, expected_tuple=("other", *expected_tuple[1:]))
    mismatched = artifact_from_snapshot(
        snapshot,
        "gen-bad-dual",
        base_generation="gen-base",
        revision=2,
        seq=1,
        dual_index_tuples={
            "candidate": expected_tuple,
            "shadow": ("other", *expected_tuple[1:]),
        },
    )
    with pytest.raises(CandidateRejected, match="dual_index_tuple_mismatch"):
        verify_candidate(mismatched)
    watermark = artifact_from_snapshot(
        snapshot,
        "gen-bad-watermark",
        base_generation="gen-base",
        revision=2,
        seq=1,
        metadata={"watermark_consistent": False},
    )
    with pytest.raises(CandidateRejected, match="watermark_mismatch"):
        verify_candidate(watermark)

    # Engine verification rejects unsafe isolation state before any staging/switch.
    harness = make_harness(tmp_path / "engine")
    leaked = artifact_from_snapshot(
        snapshot,
        "gen-leak",
        base_generation="gen-base",
        revision=2,
        seq=1,
        isolation_leaks=1,
    )
    with pytest.raises(CandidateRejected, match="isolation_leak"):
        harness.engine._stage_candidate(leaked)
    assert harness.runtime.active_generation() == "gen-base"
    assert not harness.runtime.has_generation("gen-leak")


def test_explicit_consume_build_verify_switch_pipeline(tmp_path):
    harness = make_harness(tmp_path)
    plan = CandidatePlan(
        generation="gen-plan-pipeline",
        base_generation="gen-base",
        affected_albums=(NEW_ALBUM_KEY,),
        checkpoint=("cp", 1),
        kb_version="v1",
    )
    keys = harness.engine.consume(plan)
    assert keys == (NEW_ALBUM_KEY,)
    assert harness.engine.queue.pending_keys() == (NEW_ALBUM_KEY,)

    artifact = harness.engine.build_candidate()
    assert artifact.generation == "gen-plan-pipeline"
    verified_tuple = harness.engine.verify(
        artifact, artifact.tuple.as_tuple(), artifact.digests
    )
    assert verified_tuple == artifact.tuple
    assert harness.runtime.active_generation() == "gen-base"

    switched = harness.engine.switch(artifact)
    assert switched.candidate.generation == "gen-plan-pipeline"
    assert switched.router_stage == "100"
    assert switched.timing.seconds <= 3.0
    assert harness.runtime.active_generation() == "gen-plan-pipeline"
    assert harness.engine.queue.pending_keys() == ()
    assert harness.engine.search_response("奥特曼").count == 1
    for name in ULTRAMAN_NAMES:
        assert harness.engine.search_response(name).count == 1
    assert any(
        event["event"] == "switch"
        and event["generation"] == "gen-plan-pipeline"
        for event in harness.engine.events
    )


def test_deletion_event_cancels_pending_task_and_fails_closed_without_safe_copy(
    tmp_path,
):
    harness = make_harness(tmp_path)
    harness.poller.enqueue(new_album_delta(("cp", 1)))
    first = harness.engine.run_cycle()
    assert first.status == "switched"
    assert harness.engine.search_response("奥特曼").count == 1

    # Enqueue a pending task then immediately supersede it with a deletion event.
    harness.engine.consume(["another:1:album"])
    assert "another:1:album" in harness.engine.queue.pending_keys()
    deletion = make_delta(
        ("cp", 2),
        affected=(),
        events=({"op": "delete", "album_key": NEW_ALBUM_KEY},),
    )
    harness.poller.enqueue(deletion)
    outcome = harness.engine.run_cycle()
    assert harness.engine.queue.deletion_version >= 1
    assert NEW_ALBUM_KEY in harness.engine.queue.deleted_keys
    assert outcome.status == "failed"
    assert outcome.error == "rollback_not_ready"
    assert harness.engine.router.fail_closed is True
    assert harness.runtime.active_generation() is None
    assert harness.engine.active_generation() == ""
    assert any(
        event["event"] == "fail_closed"
        and event["reason"] == "deletion_fence_no_safe_copy"
        for event in harness.engine.events
    )
    with pytest.raises(Refused, match="fail_closed"):
        harness.runtime.enrich([NEW_DOC])
    with pytest.raises((CircuitOpen, RolloutError), match="fail_closed"):
        harness.engine.search_response("奥特曼")


def test_reconciliation_scheduler_daily_window_and_drift_background(tmp_path):
    HOUR = 3600.0
    now = 1000.0 * HOUR
    scheduler = ReconciliationScheduler(
        last_full_at=now - 25.0 * HOUR,
        clock=lambda: now,
        background=False,
    )
    assert scheduler.due() is True
    assert scheduler.may_incremental() is True

    harness = make_harness(tmp_path)
    artifact = harness.engine.adopt_baseline(harness.baseline_artifact)
    # adopt_baseline returns tuple; retrieve verified baseline artifact.
    baseline = harness.engine.verified["gen-base"]
    report = scheduler.schedule(baseline)
    assert report is not None and report.ok is True
    assert scheduler.last_full_at == now
    assert scheduler.due() is False

    # 72-hour hard window blocks incremental polling before drift handling.
    harness.engine.reconciler.last_full_at = 0.0
    harness.engine.reconciler.clock = lambda: 73.0 * HOUR
    with pytest.raises(ReconcileDrift, match="full_inventory_expired"):
        harness.engine.run_cycle()
    assert artifact == baseline.tuple

    triggered = threading.Event()
    captured = []

    def full_run(drift_report):
        captured.append(drift_report)
        triggered.set()

    drift_scheduler = ReconciliationScheduler(
        last_full_at=now - HOUR,
        clock=lambda: now,
        trigger_full=full_run,
        background=True,
    )
    drift_report = drift_scheduler.reconcile(
        baseline,
        now=now,
        expected_counts={"albums": 99, "songs": 1, "artists": 1},
    )
    assert drift_report.ok is False
    assert drift_report.full_required is True
    assert drift_report.full_triggered is True
    assert "count_mismatch:albums" in drift_report.drifts
    assert triggered.wait(2.0)
    assert captured and captured[0].drifts == drift_report.drifts
    assert drift_scheduler.pending_full is True
    assert drift_scheduler.last_full_at == now - HOUR


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        ({"wrong_binding": True}, "wrong_binding"),
        ({"leak": True}, "isolation_leak"),
        ({"cross_library": True}, "cross_library"),
        ({"sequence_mismatch": True}, "sequence_mismatch"),
        ({"latency": 2.0}, "latency"),
    ],
)
def test_circuit_breakers_trip_per_fault_budget(kwargs, expected):
    router = RolloutRouter(auto_rollback=False)
    router.old_generation = "gen-base"
    router.candidate_generation = "gen-candidate"
    router.stage = "10"
    assert router.record_outcome(trigger_rollback=False, **kwargs) is False
    assert router.breaker_tripped is True
    assert router.last_trip == expected
    assert router.choose_generation("user-key") == "gen-base"


def test_error_rate_breaker_stops_rollout_after_sustained_errors():
    router = RolloutRouter(
        auto_rollback=False,
        breaker=BreakerConfig(
            error_trip_count=99,
            min_samples=4,
            max_error_rate=0.2,
            window=8,
        ),
    )
    router.old_generation = "gen-base"
    router.candidate_generation = "gen-candidate"
    router.stage = "10"
    for _ in range(2):
        assert router.record_outcome(ok=True, latency=0.01, trigger_rollback=False)
    assert router.record_outcome(
        ok=False, reason="error", latency=0.01, trigger_rollback=False
    )
    assert not router.record_outcome(
        ok=False, reason="error", latency=0.01, trigger_rollback=False
    )
    assert router.breaker_tripped is True
    assert router.last_trip == "error"
    assert router.choose_generation("user-key") == "gen-base"


def test_new_seed_keeps_sensitive_public_title_outbound(tmp_path):
    # Sanity: golden fixture root data stays synthetic and local-only.
    seed = new_seed()
    assert seed.egress_reason() is None
    state_rows = list(NEW_ROWS)
    assert any(row.get("kind") == "alias" for row in state_rows)


def test_explicit_switch_rolls_back_on_failed_final_probe(tmp_path):
    harness = make_harness(tmp_path)
    engine = harness.engine
    harness.poller.enqueue(new_album_delta())
    engine.poll()
    artifact = engine.build_candidate()
    probe = engine.probe

    def final_failure(candidate):
        if engine.router.stage == "100":
            return {"ok": True}  # No authorization evidence.
        return probe(candidate)

    engine.probe = final_failure
    with pytest.raises(RolloutError, match="unauthorized_probe"):
        engine.switch(artifact)
    assert engine.active_generation() == "gen-base"
    assert engine.search_response("Star", record=False).count == 1
    assert not harness.runtime._tickets
    assert not engine.router._tickets


def test_missing_probe_and_expired_inventory_block_rollout(tmp_path):
    harness = make_harness(tmp_path)
    engine = harness.engine
    harness.poller.enqueue(new_album_delta())
    engine.probe = None
    assert engine.run_cycle().error == "authorization_probe_missing"
    assert engine.active_generation() == "gen-base"
    engine.reconciler.clock = lambda: 72 * 3600
    engine.reconciler.last_full_at = 0
    with pytest.raises(ReconcileDrift):
        engine.build_candidate()
    engine.reconciler.last_full_at = None
    with pytest.raises(ReconcileDrift):
        engine.run_cycle()


def test_router_drains_requests_during_automatic_switch(tmp_path):
    harness = make_harness(tmp_path)
    harness.poller.enqueue(new_album_delta())
    engine = harness.engine
    ticket = engine.router.begin_request()
    worker = threading.Thread(target=engine.run_cycle)
    worker.start()
    deadline = time.monotonic() + 2
    while not harness.runtime._switching and time.monotonic() < deadline:
        time.sleep(0.001)
    assert harness.runtime._switching
    assert engine.router.finish_request(ticket)
    worker.join(3)
    assert not worker.is_alive()
    assert engine.last_outcome.status == "switched"


def test_stale_plan_and_active_bindings_alias_are_refused(tmp_path):
    harness = make_harness(tmp_path)
    with pytest.raises(CandidateRejected, match="base_generation_mismatch"):
        harness.engine.consume(CandidatePlan(base_generation="stale"))
    spec = harness.engine._spec(harness.baseline_artifact)
    with pytest.raises(Refused, match="active_bindings"):
        harness.runtime.stage_generation(replace(spec, generation="alias"))
    assert harness.engine.search_response("Star").count == 1
