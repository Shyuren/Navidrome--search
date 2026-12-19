"""Automatic candidate rollout engine for M6 T-27d."""

from __future__ import annotations

import contextlib
import time
from collections.abc import Mapping
from dataclasses import dataclass, replace
from hashlib import sha256

from app.m5_kb.m6_contract import CandidatePlan

from .models import (
    AlbumState,
    CandidateArtifact,
    CandidateBuildRequest,
    CandidateRejected,
    CircuitOpen,
    RollbackOutcome,
    RolloutError,
    RolloutOutcome,
    RolloutTuple,
    SearchResponse,
    SwitchOutcome,
    coerce_artifact,
    coerce_state,
)
from .queue import RolloutQueue
from .reconcile import ReconciliationScheduler
from .router import RolloutRouter
from .verifier import CandidateVerifier


@dataclass(frozen=True)
class PollResult:
    delta: object | None
    is_new: bool
    seconds: float
    checkpoint: object | None
    changed: bool = False


class _RebuildNeeded(Exception):
    def __init__(self, reason: str = "rebuild"):
        self.reason = reason
        super().__init__(reason)


class RolloutEngine:
    """Consume poll batches, build/verify candidates, promote staged and roll back.

    T-27a discovery, T-27b binding/build and T-27c polling are injected through
    structural protocols so tests can record calls with deterministic stubs and
    production can substitute the real implementations.
    """

    def __init__(
        self,
        *,
        runtime=None,
        poller=None,
        discovery=None,
        binder=None,
        builder=None,
        source=None,
        queue: RolloutQueue | None = None,
        router: RolloutRouter | None = None,
        verifier: CandidateVerifier | None = None,
        reconciler: ReconciliationScheduler | None = None,
        clock=time.monotonic,
        fault=None,
        probe=None,
        max_build_attempts: int = 4,
        max_stale_rebuilds: int = 8,
        auto_promote: bool = True,
        fail_closed_without_rollback: bool = False,
    ):
        self.runtime = runtime
        self.poller = poller
        self.discovery = discovery
        self.binder = binder
        self.source = source
        self.builder = builder if builder is not None else binder
        self.queue = queue if queue is not None else RolloutQueue()
        self.verifier = verifier if verifier is not None else CandidateVerifier()
        self.router = router if router is not None else RolloutRouter(runtime, clock=clock)
        self.router.runtime = runtime
        self.reconciler = (
            reconciler
            if reconciler is not None
            else ReconciliationScheduler()
        )
        self.clock = clock
        self.fault = fault
        self.probe = probe
        self.max_build_attempts = max(1, int(max_build_attempts))
        self.max_stale_rebuilds = max(1, int(max_stale_rebuilds))
        self.auto_promote = auto_promote
        self.fail_closed_without_rollback = fail_closed_without_rollback
        self.deletion_fence = 0
        self._built_deletion_fence = 0
        self.verified: dict[str, CandidateArtifact] = {}
        self.active_artifact: CandidateArtifact | None = None
        self.rollback_artifact: CandidateArtifact | None = None
        self.latest_checkpoint = None
        self.latest_plan: CandidatePlan | None = None
        self.latest_delta = None
        self._seen_deltas: set = set()
        self._staged_generation = ""
        self._pending_build: dict[str, object] | None = None
        self._promotion_basis: dict[str, object] = {}
        self._build_seq = 0
        self._rebuild_count = 0
        self._stale_rebuild_count = 0
        self.last_poll_seconds = 0.0
        self.last_build_seconds = 0.0
        self.last_verify_seconds = 0.0
        self.last_switch_seconds = 0.0
        self.last_promote_seconds = 0.0
        self.last_rollback: RollbackOutcome | None = None
        self.last_outcome: RolloutOutcome | None = None
        self.last_error = ""
        self.events: list[dict] = []
        self.router._adopt_runtime()
        active = self.router.old_generation
        if active and runtime is not None:
            self.active_artifact = self.verified.get(active)

    # ------------------------------------------------------------------ events
    def _record(self, name: str, **fields):
        entry = {"event": name}
        entry.update(fields)
        self.events.append(entry)

    def _fault_aliases(self, point: str) -> tuple[str, ...]:
        aliases = {
            "pending": ("pending", "queued"),
            "after_index_commit": (
                "after_index_commit",
                "index_commit",
                "after_build",
                "after_commit",
            ),
            "append": ("append", "catch_up", "replay"),
            "pre_switch": ("pre_switch", "before_switch"),
            "post_switch": ("post_switch", "after_switch"),
            "probe": ("probe",),
        }
        return aliases.get(point, (point,))

    def _fault(self, point: str, **context):
        if self.fault is None:
            return None
        if isinstance(self.fault, Mapping):
            for name in self._fault_aliases(point):
                hook = self.fault.get(name)
                if hook is not None:
                    return hook(**context)
            return None
        return self.fault(point, **context)

    # ------------------------------------------------------------------- queue
    def consume(
        self,
        item=None,
        *,
        affected_albums=None,
        plan=None,
        events=(),
        deletions=(),
        seeds=(),
    ) -> tuple[str, ...]:
        if item is None and plan is not None:
            item = plan
        if item is None and affected_albums is not None:
            item = affected_albums
        supplied = item.get("plan") if isinstance(item, Mapping) else item
        if isinstance(supplied, CandidatePlan) and supplied.base_generation:
            if supplied.base_generation != self.active_generation():
                raise CandidateRejected("base_generation_mismatch")
        keys = self.queue.consume(
            item,
            events=events,
            deletions=deletions,
            seeds=seeds,
        )
        if isinstance(item, CandidatePlan):
            self.latest_plan = item
            if item.checkpoint is not None:
                self.latest_checkpoint = item.checkpoint
        elif isinstance(item, Mapping):
            raw_plan = item.get("plan")
            if isinstance(raw_plan, CandidatePlan):
                self.latest_plan = raw_plan
            if item.get("checkpoint") is not None:
                self.latest_checkpoint = item["checkpoint"]
        if getattr(item, "checkpoint", None) is not None:
            self.latest_checkpoint = item.checkpoint
        if deletions or self.queue.deletion_version > self.deletion_fence:
            self._bump_deletion_fence()
        return keys

    def _bump_deletion_fence(self, floor: int = 0) -> int:
        self.deletion_fence = max(
            self.deletion_fence,
            self.queue.deletion_version,
            int(floor or 0),
        )
        return self.deletion_fence

    def _delta_signature(self, delta) -> tuple | None:
        if delta is None:
            return None
        checkpoint = getattr(delta, "checkpoint", None)
        digest = getattr(delta, "digest", "")
        generation = getattr(delta, "generation", "")
        revision = getattr(delta, "revision", None)
        seq = getattr(delta, "seq", None)
        affected = getattr(delta, "affected_albums", None)
        events = getattr(delta, "events", None)
        if not any(
            value not in (None, "", (), [])
            for value in (checkpoint, digest, generation, revision, seq, affected, events)
        ):
            return None
        return (
            repr(checkpoint),
            digest,
            generation,
            revision,
            seq,
            tuple(str(key) for key in (affected or ())),
            len(events or ()),
        )

    def _poll_once(self, checkpoint=None) -> PollResult:
        started = self.clock()
        if self.poller is None:
            self.last_poll_seconds = self.clock() - started
            return PollResult(None, False, self.last_poll_seconds, checkpoint)
        target = self.latest_checkpoint if checkpoint is None else checkpoint
        delta = self.poller.poll(target)
        elapsed = self.clock() - started
        self.last_poll_seconds = elapsed
        if delta is None:
            return PollResult(None, False, elapsed, target)
        signature = self._delta_signature(delta)
        if signature is not None and signature in self._seen_deltas:
            return PollResult(delta, False, elapsed, getattr(delta, "checkpoint", target))
        if signature is not None:
            self._seen_deltas.add(signature)
        before_fence = self.deletion_fence
        self.consume(delta)
        changed = bool(self.queue) or self.deletion_fence > before_fence
        self.latest_delta = delta
        if getattr(delta, "checkpoint", None) is not None:
            self.latest_checkpoint = delta.checkpoint
        return PollResult(delta, True, elapsed, self.latest_checkpoint, changed)

    def poll(self, checkpoint=None):
        result = self._poll_once(checkpoint)
        return result.delta if result.is_new else None

    # -------------------------------------------------------------- source CAS
    def _lookup(self, key: str) -> AlbumState | None:
        if self.source is None:
            return None
        try:
            raw = self.source.lookup(key)
        except Exception:  # noqa: BLE001
            return None
        if raw is None:
            return None
        state = coerce_state(raw, key)
        if not state.album_key:
            state = replace(state, album_key=key)
        return state

    def _seed_for(self, key: str, task, state: AlbumState | None):
        if state is not None and state.seed is not None:
            return state.seed
        if task is not None and task.seed is not None:
            return task.seed
        return None

    def _state_fingerprint(self, state: AlbumState | None):
        if state is None:
            return None
        return (
            state.member_digest,
            state.source_rev,
            state.authorized,
            state.deleted,
            state.seed,
            state.members,
        )

    def _task_fingerprint(self, task):
        if task is None:
            return None
        return (
            task.member_digest,
            task.source_rev,
            task.authorized,
            task.seed,
            task.attempts,
        )

    # ------------------------------------------------------------- build scope
    def _plan_for(self, keys: tuple[str, ...], deletions: tuple[str, ...]) -> CandidatePlan:
        base_plan = self.latest_plan
        base_generation = (
            self.active_artifact.generation if self.active_artifact is not None else ""
        )
        self._build_seq += 1
        planned = base_plan.generation if base_plan is not None else ""
        if (
            not planned
            or planned in self.verified
            or planned == base_generation
            or planned == self._staged_generation
        ):
            seed = "|".join(
                [
                    base_generation,
                    ",".join(keys),
                    ",".join(deletions),
                    repr(self.latest_checkpoint),
                    str(self._build_seq),
                ]
            )
            planned = "gen-" + sha256(seed.encode("utf-8")).hexdigest()[:16]
        digests = dict(base_plan.digests) if base_plan is not None else {}
        return CandidatePlan(
            generation=planned,
            base_generation=base_generation or (
                base_plan.base_generation if base_plan is not None else ""
            ),
            affected_albums=keys,
            checkpoint=self.latest_checkpoint,
            kb_version=base_plan.kb_version if base_plan is not None else "",
            bindings_digest=base_plan.bindings_digest if base_plan is not None else "",
            digests=digests,
        )

    def _prepare_task(self, key: str):
        task = self.queue.task(key)
        state = self._lookup(key)
        if state is not None:
            if state.deleted:
                self.queue.cancel(key, deletion=True, reason="source_deleted")
                self._bump_deletion_fence()
                return None, None, None, None
            if not state.authorized:
                self.queue.cancel(key, deletion=False, reason="source_unauthorized")
                return None, None, None, None
            if task is not None and task.member_digest and (
                task.member_digest != state.member_digest
                or (task.source_rev and task.source_rev != state.source_rev)
            ):
                self.queue.mark_stale(key, "evidence_outdated")
                self.queue.refresh(key, state)
                self._stale_rebuild_count += 1
                task = self.queue.task(key)
        seed = self._seed_for(key, task, state)
        members = state.members if state is not None else ()
        facts = None
        decision = None
        if seed is not None:
            egress = seed.egress_reason() if hasattr(seed, "egress_reason") else None
            if egress:
                self.queue.drop(key, "egress_blocked")
                self._record("egress_blocked", key=key, reason=egress)
                return None, None, None, None
            if self.discovery is not None:
                facts = self.discovery.discover(seed)
                if (
                    facts is not None
                    and self.binder is not None
                    and hasattr(self.binder, "resolve_album")
                    and getattr(facts, "reason", "") in ("", "candidate")
                ):
                    decision = self.binder.resolve_album(facts, seed, members)
        return task, state, seed, (facts, decision)

    def _build_once(self, keys: tuple[str, ...], deletions: tuple[str, ...]):
        tasks: dict[str, object] = {}
        states: dict[str, AlbumState | None] = {}
        seeds: list = []
        facts_list: list = []
        decisions: list = []
        for key in keys:
            task, state, seed, resolved = self._prepare_task(key)
            if task is None and state is None:
                continue
            tasks[key] = task
            states[key] = state
            if seed is not None:
                seeds.append(seed)
            if resolved is not None:
                facts, decision = resolved
                if facts is not None:
                    facts_list.append(facts)
                if decision is not None:
                    decisions.append(decision)
        if not tasks and not deletions:
            return None, tasks, states
        plan = self._plan_for(tuple(tasks), deletions)
        request = CandidateBuildRequest(
            plan=plan,
            albums=tuple(tasks),
            seeds=tuple(seeds),
            facts=tuple(facts_list),
            decisions=tuple(decisions),
            checkpoint=self.latest_checkpoint,
            digests=dict(plan.digests),
            deletions=deletions,
            deletion_fence=self.deletion_fence,
        )
        if self.builder is None or not hasattr(self.builder, "build_candidate"):
            raise RolloutError("builder_missing")
        artifact = coerce_artifact(self.builder.build_candidate(request))
        return artifact, tasks, states

    def _verify_artifact(self, artifact: CandidateArtifact, plan: CandidatePlan | None):
        expected_digests = dict(plan.digests) if plan is not None else None
        identity = self.verify(artifact, None, expected_digests)
        if plan is not None:
            if plan.generation and artifact.generation != plan.generation:
                raise CandidateRejected("generation_mismatch")
            if (
                plan.kb_version
                and plan.kb_version != "v1"
                and artifact.kb_version != plan.kb_version
            ):
                raise CandidateRejected("kb_version_mismatch")
            if plan.bindings_digest and artifact.bindings_digest != plan.bindings_digest:
                raise CandidateRejected("bindings_digest_mismatch")
        return identity

    def verify(self, candidate, expected_tuple=None, digests=None) -> RolloutTuple:
        return self.verifier.verify(candidate, expected_tuple, digests)

    # ----------------------------------------------------------- reconciliation
    def reconcile(self, candidate=None, **checks):
        artifact = candidate if candidate is not None else self.active_artifact
        if artifact is None:
            raise RolloutError("no_candidate")
        artifact = coerce_artifact(artifact)
        checks.setdefault("deletion_fence", self.deletion_fence)
        report = self.reconciler.reconcile(artifact, **checks)
        return report

    # ------------------------------------------------------------------ staging
    def _spec(self, artifact: CandidateArtifact):
        from app.m5_kb.runtime import GenerationSpec

        return GenerationSpec(
            generation=artifact.generation,
            revision=artifact.revision,
            seq=artifact.seq,
            kb_version=artifact.kb_version,
            bindings_digest=artifact.bindings_digest,
            dictionary_digest=artifact.dictionary_digest,
            snapshot_dir=artifact.snapshot_dir,
            bindings_path=artifact.bindings_path,
            deletion_fence=max(artifact.deletion_fence, self.deletion_fence),
            epoch=artifact.epoch,
            source_instance=artifact.source_instance,
        )

    def adopt_baseline(self, candidate, *, plan=None) -> RolloutTuple:
        artifact = coerce_artifact(candidate)
        identity = self._verify_artifact(artifact, plan)
        if self.runtime is not None:
            spec = self._spec(artifact)
            if self.runtime.active_generation():
                if self.runtime.active_generation() != artifact.generation:
                    raise RolloutError("already_active")
            elif self.runtime.has_generation(artifact.generation):
                raise RolloutError("generation_conflict")
            else:
                self.runtime.adopt_generation(spec)
        self.verified[artifact.generation] = artifact
        self.active_artifact = artifact
        self.rollback_artifact = None
        self.deletion_fence = max(self.deletion_fence, artifact.deletion_fence)
        self.router.old_generation = artifact.generation
        self.router.rollback_generation = artifact.generation
        self.router.epoch = getattr(self.runtime, "epoch", self.router.epoch)
        return identity

    def _stage_candidate(self, artifact: CandidateArtifact) -> RolloutTuple:
        identity = self._verify_artifact(artifact, self.latest_plan)
        if self.runtime is not None:
            self.runtime.stage_generation(self._spec(artifact))
        self._staged_generation = artifact.generation
        old = self.active_generation()
        if old and not self.router.old_generation:
            self.router.old_generation = old
        self.router.enter_candidate(artifact, verify_tuple=identity.as_tuple())
        return identity

    def active_generation(self) -> str:
        if self.runtime is not None:
            active = self.runtime.active_generation()
            return active or ""
        return self.active_artifact.generation if self.active_artifact is not None else ""

    def _discard_staged(self) -> None:
        generation = self._staged_generation
        if not generation:
            return
        active = self.active_generation()
        if generation != active:
            if self.runtime is not None:
                with contextlib.suppress(Exception):
                    self.runtime.discard_generation(generation)
            if self.router.candidate_generation == generation:
                self.router.candidate_generation = ""
                self.router.candidate = None
        self._staged_generation = ""

    def _rollback_ready_ok(
        self,
        old_generation: str,
        new_generation: str,
        candidate=None,
    ) -> bool:
        if not old_generation:
            return self.active_artifact is None
        if old_generation == new_generation:
            return False
        old = self.verified.get(old_generation)
        if old is None:
            return False
        try:
            self.verify(old)
        except Exception:  # noqa: BLE001
            return False
        if candidate is None:
            candidate = self.verified.get(new_generation)
        if candidate is None:
            candidate = self.router.candidate
        if candidate is not None:
            if (old.seq != candidate.seq or old.epoch != candidate.epoch
                    or old.source_instance != candidate.source_instance):
                return False
            candidate_fence = max(
                int(candidate.deletion_fence or 0),
                int(self.deletion_fence or 0),
            )
            if int(old.deletion_fence or 0) < candidate_fence:
                return False
        if self.runtime is None:
            return True
        return bool(self.runtime.has_generation(old_generation))

    def _set_rollback_ready(
        self,
        old_generation: str,
        new_generation: str,
        candidate=None,
    ) -> None:
        if candidate is None:
            candidate = self.verified.get(new_generation)
        self.router.rollback_ready = (
            lambda: self._rollback_ready_ok(old_generation, new_generation, candidate)
        )

    def _require_rollback_ready(self, old_generation: str, artifact: CandidateArtifact) -> None:
        self._set_rollback_ready(old_generation, artifact.generation, artifact)
        if self.router.rollback_ready_ok():
            return
        old = self.verified.get(old_generation)
        if old is not None:
            candidate_fence = max(
                int(artifact.deletion_fence or 0),
                int(self.deletion_fence or 0),
            )
            if int(old.deletion_fence or 0) < candidate_fence:
                self._record(
                    "fail_closed",
                    reason="deletion_fence_no_safe_copy",
                    old_generation=old_generation,
                    candidate_generation=artifact.generation,
                )
                self.router.enter_fail_closed()
        raise RolloutError("rollback_not_ready")

    # -------------------------------------------------------------------- probe
    def _run_probe(self, artifact: CandidateArtifact) -> dict:
        if self.probe is None:
            raise RolloutError("authorization_probe_missing")
        started = self.clock()
        result = self.probe(artifact)
        elapsed = self.clock() - started
        if not isinstance(result, dict) or result.get("authorized") is not True:
            raise RolloutError("unauthorized_probe")
        payload = dict(result)
        payload["ok"] = result.get("ok") is True
        payload.setdefault("latency", elapsed)
        payload.setdefault("reason", "" if payload["ok"] else "probe_failed")
        return payload

    def _observe_stage(self, artifact: CandidateArtifact, *, stage_label: str) -> None:
        if self.poller is None:
            raise RolloutError("poller_missing")
        polled = self._poll_once()
        if polled.is_new and polled.changed and polled.delta is not None:
            self._catch_up(artifact, polled.delta)
        needs_rebuild = self.deletion_fence > self._built_deletion_fence
        if not needs_rebuild:
            for key in self.queue.pending_keys():
                if key not in self._promotion_basis:
                    needs_rebuild = True
                    break
                if self._task_fingerprint(self.queue.task(key)) != (
                    self._promotion_basis[key]
                ):
                    needs_rebuild = True
                    break
        if needs_rebuild:
            raise _RebuildNeeded("catch_up_pending")
        self.router.observe_poll(self.latest_checkpoint)
        outcome = self._run_probe(artifact)
        if (
            not outcome.get("authorized", True)
            or not outcome.get("ok", True)
            or outcome.get("wrong_binding")
            or outcome.get("leak")
            or outcome.get("cross_library")
            or outcome.get("sequence_mismatch")
        ):
            reason = (
                outcome.get("reason")
                or ("unauthorized" if not outcome.get("authorized", True) else "")
                or "probe_failed"
            )
            self.router.record_outcome(
                authorized=bool(outcome.get("authorized", True)),
                wrong_binding=bool(outcome.get("wrong_binding")),
                leak=bool(outcome.get("leak")),
                cross_library=bool(outcome.get("cross_library")),
                sequence_mismatch=bool(outcome.get("sequence_mismatch")),
                ok=False,
                reason=str(reason),
                trigger_rollback=False,
            )
            raise CircuitOpen(self.router.last_trip or str(reason))
        self.router.observe_probe(
            authorized=True,
            ok=True,
            latency=float(outcome.get("latency", 0.0)),
            reason="",
        )
        if self.router.breaker_tripped:
            raise CircuitOpen(self.router.last_trip or "circuit_open")
        self._record(
            "probe",
            stage=str(stage_label),
            generation=artifact.generation,
            latency=float(outcome.get("latency", 0.0)),
        )

    def _catch_up(self, artifact: CandidateArtifact, delta) -> None:
        try:
            self._fault("append", artifact=artifact, delta=delta)
        except Exception as exc:  # noqa: BLE001
            self._record("append_failed", reason=getattr(exc, "reason", "append"))
            raise _RebuildNeeded("append_failed") from None
        catch_up = None
        for name in ("catch_up", "apply_delta", "replay"):
            method = getattr(self.builder, name, None)
            if callable(method):
                catch_up = method
                break
        if catch_up is None:
            raise _RebuildNeeded("catch_up_rebuild")
        try:
            try:
                updated = catch_up(artifact, delta)
            except TypeError:
                updated = catch_up(candidate=artifact, delta=delta)
        except Exception as exc:  # noqa: BLE001
            self._record("append_failed", reason=getattr(exc, "reason", "append"))
            raise _RebuildNeeded("append_failed") from None
        if updated is None:
            raise _RebuildNeeded("catch_up_rebuild")
        updated_artifact = coerce_artifact(updated)
        self._verify_artifact(updated_artifact, self.latest_plan)
        self._stale_rebuild_count += 1
        raise _RebuildNeeded("catch_up_updated")

    # ---------------------------------------------------------------- promotion
    def _promote(self, artifact: CandidateArtifact, *, on_activated=None, timeout=3.0):
        promote_started = self.clock()
        activated = False
        switch_timing = None
        first_response = None
        old_generation = self.active_generation()
        if not self._promotion_basis:
            basis = {}
            for key in self.queue.pending_keys():
                task = self.queue.task(key)
                if task is not None:
                    basis[key] = self._task_fingerprint(task)
            self._promotion_basis = basis
        self.reconciler.require_incremental_allowed()
        self._require_rollback_ready(old_generation, artifact)
        self._fault("pre_switch", artifact=artifact)
        self._stage_candidate(artifact)
        stages_seen = [self.router.stage]
        while True:
            stage = self.router.stage
            self._observe_stage(artifact, stage_label=stage)
            outcome = self.router.advance(timeout=min(timeout, 3.0))
            if outcome is not None:
                activated = True
                switch_timing = outcome.timing
                self._fault("post_switch", artifact=artifact, outcome=outcome)
                if on_activated is not None:
                    on_activated(artifact)
                # The 100% stage must itself observe one poll and authorized probe.
                self._observe_stage(artifact, stage_label="100")
                stages_seen.append("100")
                probe_events = [
                    event
                    for event in self.events
                    if event.get("event") == "probe"
                    and event.get("generation") == artifact.generation
                    and event.get("stage") == "100"
                ]
                if probe_events:
                    first_response = max(0.0, self.clock() - promote_started)
                break
            stages_seen.append(self.router.stage)
        self.last_promote_seconds = self.clock() - promote_started
        if switch_timing is not None and hasattr(switch_timing, "seconds"):
            self.last_switch_seconds = float(switch_timing.seconds)
        else:
            self.last_switch_seconds = self.last_promote_seconds
        return {
            "activated": activated,
            "stages": tuple(stages_seen),
            "timing": switch_timing,
            "first_response_seconds": first_response or 0.0,
            "old_generation": old_generation,
        }

    # ------------------------------------------------------------------ rollback
    def rollback(
        self,
        reason: str = "",
        *,
        safe_probe=None,
        timeout: float = 3.0,
        target: str | None = None,
    ) -> RollbackOutcome:
        try:
            outcome = self.router.rollback(
                reason,
                safe_probe=safe_probe,
                timeout=min(timeout, 3.0),
                target=target,
            )
        except Exception:
            self.last_error = getattr(self.router, "last_trip", "") or reason or "rollback_failed"
            if self.fail_closed_without_rollback and self.runtime is not None:
                with contextlib.suppress(Exception):
                    self.runtime.fail_closed()
            raise
        self.last_rollback = outcome
        restored = self.verified.get(outcome.generation)
        if restored is not None:
            self.active_artifact = restored
            self.rollback_artifact = None
        self._record(
            "rollback",
            generation=outcome.generation,
            reason=outcome.reason or reason,
        )
        return outcome

    def _sync_active(self) -> None:
        active = self.active_generation()
        if active and active in self.verified:
            self.active_artifact = self.verified[active]

    # ------------------------------------------------------------------- cycle
    def _complete_tasks(self, artifact: CandidateArtifact, tasks, states) -> None:
        for key, task in tasks.items():
            state = self._lookup(key)
            if state is None:
                state = states.get(key)
            if state is None and task is not None:
                state = AlbumState(
                    key,
                    seed=task.seed,
                    member_digest=task.member_digest,
                    authorized=task.authorized,
                    deleted=False,
                    source_rev=task.source_rev,
                )
            if state is None:
                continue
            if state.deleted:
                self.queue.cancel(key, deletion=True, reason="deleted_at_completion")
                self._bump_deletion_fence()
                continue
            if not state.authorized:
                self.queue.cancel(key, deletion=False, reason="unauthorized_at_completion")
                continue
            seed = state.seed or (task.seed if task is not None else None)
            status = self.queue.complete(
                key,
                member_digest=state.member_digest,
                authorized=state.authorized,
                deleted=False,
                source_rev=state.source_rev,
                seed=seed,
            )
            if status == "stale":
                self._stale_rebuild_count += 1
                self._record("stale_completion", key=key)

    def _rows_for(self, generation: str) -> tuple:
        artifact = self.verified.get(generation)
        if artifact is None and self.router.candidate_generation == generation:
            artifact = self.router.candidate
        if artifact is None:
            return ()
        rows = artifact.metadata.get("rows")
        if rows is None:
            rows = artifact.metadata.get("docs", ())
        return tuple(rows or ())

    def _docs_for(self, query: str, rows, work_ids) -> list[dict]:
        terms = [part.casefold() for part in str(query).split() if part.strip()]
        matched = []
        for doc in rows:
            if any(work["work_id"] in work_ids for work in doc.get("works", ())):
                matched.append(doc)
                continue
            names = [doc.get("name"), doc.get("album")]
            names.extend(doc.get("aliases", ()) or ())
            for work in doc.get("works", ()) or ():
                names.append(work.get("title"))
                names.extend(work.get("aliases", ()) or ())
            haystack = "\n".join(
                str(name).casefold() for name in names if name
            )
            if terms and all(term in haystack for term in terms):
                matched.append(doc)
        return matched

    def search_response(
        self,
        query: str,
        *,
        request_key: str = "",
        authorized: bool = True,
        library: int | str | None = None,
        generation: str | None = None,
        rows=None,
        record: bool = True,
    ) -> SearchResponse:
        """Authorized cross-entry read pinned to one generation/epoch ticket."""
        if not authorized:
            raise RolloutError("unauthorized")
        if self.runtime is None:
            raise RolloutError("runtime_missing")
        started = self.clock()
        ticket = self.router.begin_request(
            "",
            request_key=request_key,
            generation=generation,
            authorized=authorized,
        )
        actual_generation = ticket.generation or self.active_generation()
        try:
            candidate_rows = (
                tuple(rows)
                if rows is not None
                else self._rows_for(actual_generation)
            )
            enriched = self.runtime.enrich(list(candidate_rows), ticket=ticket)
            if library is not None:
                enriched = [
                    row
                    for row in enriched
                    if str(row.get("library", "")) == str(library)
                ]
            work_ids = self.runtime.work_ids_for_query(query, ticket=ticket)
            hits = self._docs_for(query, enriched, work_ids)
        except Exception as exc:
            self.router.finish_request(
                ticket, latency=self.clock() - started, record=record,
                reason=getattr(exc, "reason", "") or "search_failed", ok=False,
            )
            raise
        elapsed = self.clock() - started
        accepted = self.router.finish_request(ticket, latency=elapsed, record=record)
        if not accepted:
            raise RolloutError("late_epoch")
        stage = "old"
        if actual_generation and actual_generation == self.router.candidate_generation:
            stage = self.router.stage
        return SearchResponse(
            query=str(query),
            rows=tuple(hits),
            generation=actual_generation,
            epoch=ticket.epoch,
            authorized=True,
            accepted=accepted,
            stage=stage,
            latency=elapsed,
        )

    def search(
        self,
        query: str,
        *,
        request_key: str = "",
        authorized: bool = True,
        library: int | str | None = None,
        rows=None,
    ) -> list[dict]:
        response = self.search_response(
            query,
            request_key=request_key,
            authorized=authorized,
            library=library,
            rows=rows,
        )
        return list(response.rows)

    def build_candidate(
        self,
        affected=None,
        *,
        affected_albums=None,
        plan=None,
        events=(),
        deletions=(),
        seeds=(),
    ):
        """Consume optional affected albums and return a verified staged candidate."""
        self.reconciler.require_incremental_allowed()
        if affected is None and plan is not None:
            affected = plan
        if affected is None and affected_albums is not None:
            affected = affected_albums
        if affected is not None or events or deletions or seeds:
            self.consume(affected, events=events, deletions=deletions, seeds=seeds)
        artifact = None
        tasks = {}
        states = {}
        for _ in range(self.max_build_attempts + self.max_stale_rebuilds + 2):
            keys = self.queue.pending_keys()
            deletions_now = tuple(sorted(self.queue.deleted_keys))
            artifact, tasks, states = self._build_once(keys, deletions_now)
            if artifact is None:
                raise RolloutError("no_candidate")
            self._verify_artifact(artifact, self.latest_plan)
            if not self._check_completion_cas(artifact, tasks, states):
                break
            if self._stale_rebuild_count > self.max_stale_rebuilds:
                raise RolloutError("stale_rebuild_limit")
        else:
            raise RolloutError("stale_rebuild_limit")
        self._pending_build = {
            "artifact": artifact,
            "tasks": tasks,
            "states": states,
        }
        self.verified[artifact.generation] = artifact
        self._built_deletion_fence = max(self._built_deletion_fence, self.deletion_fence)
        self.router.rollback_ready = (
            lambda: self._rollback_ready_ok(
                self.active_generation(), artifact.generation, artifact
            )
        )
        return artifact

    def switch(self, candidate=None, *, timeout: float = 3.0):
        """Promote an explicit candidate or run the current queue to switch."""
        if candidate is None:
            return self.run_cycle(auto_promote=True)
        artifact = coerce_artifact(candidate)
        self._verify_artifact(artifact, self.latest_plan)
        old_generation = self.active_generation()
        try:
            promotion = self._promote(artifact, on_activated=None, timeout=timeout)
        except Exception:
            if old_generation != artifact.generation and self.active_generation() == artifact.generation:
                self.rollback("switch_failed")
            self._discard_staged()
            raise
        finally:
            self._promotion_basis = {}
        self.verified[artifact.generation] = artifact
        old_artifact = self.verified.get(old_generation)
        self.rollback_artifact = old_artifact
        self.active_artifact = artifact
        self._staged_generation = ""
        self._built_deletion_fence = max(self._built_deletion_fence, self.deletion_fence)
        pending = self._pending_build
        if pending and pending.get("artifact") is artifact:
            self._complete_tasks(artifact, pending["tasks"], pending["states"])
        else:
            tasks = {
                key: self.queue.task(key) for key in self.queue.pending_keys()
            }
            self._complete_tasks(artifact, tasks, {})
        self._pending_build = None
        self.latest_plan = None
        self._record(
            "switch",
            generation=artifact.generation,
            previous=old_generation,
            stages=list(promotion["stages"]),
        )
        return SwitchOutcome(
            artifact,
            promotion.get("timing"),
            old_generation,
            self.router.stage,
        )

    def _base_target_dir(self, artifact: CandidateArtifact) -> str:
        return artifact.snapshot_dir

    def run_cycle(
        self,
        checkpoint=None,
        *,
        auto_promote: bool | None = None,
        raise_on_error: bool = False,
    ) -> RolloutOutcome:
        auto_promote = self.auto_promote if auto_promote is None else auto_promote
        self.reconciler.require_incremental_allowed()
        poll_seconds = 0.0
        build_seconds = 0.0
        verify_seconds = 0.0
        keys_processed: tuple[str, ...] = ()
        error = ""
        status = "idle"
        candidate = None
        promotion = None
        attempt_built_before = self._built_deletion_fence
        try:
            polled = self._poll_once(checkpoint)
            poll_seconds = polled.seconds
            if not self.queue and not self._deletion_needs_build():
                outcome = RolloutOutcome(
                    status="idle",
                    poll_seconds=poll_seconds,
                    generation=self.active_generation(),
                    router_stage=self.router.stage,
                )
                self.last_outcome = outcome
                return outcome
            for _attempt in range(self.max_build_attempts + self.max_stale_rebuilds + 2):
                keys = self.queue.pending_keys()
                deletions = tuple(sorted(self.queue.deleted_keys))
                build_started = self.clock()
                artifact, tasks, states = self._build_once(keys, deletions)
                build_seconds = self.clock() - build_started
                self.last_build_seconds = build_seconds
                if artifact is None:
                    candidate = None
                    if not self.queue:
                        break
                    continue
                candidate = artifact
                keys_processed = tuple(tasks)
                self._fault("pending", artifact=artifact, keys=tuple(tasks))
                verify_started = self.clock()
                self._verify_artifact(artifact, self.latest_plan)
                verify_seconds = self.clock() - verify_started
                self.last_verify_seconds = verify_seconds
                self._fault("after_index_commit", artifact=artifact, keys=tuple(tasks))
                stale = self._check_completion_cas(artifact, tasks, states)
                if stale:
                    self._rebuild_count += 1
                    self._stale_rebuild_count += 1
                    if self._rebuild_count > self.max_stale_rebuilds:
                        raise RolloutError("stale_rebuild_limit")
                    continue
                attempt_built_before = self._built_deletion_fence
                self._built_deletion_fence = max(
                    self._built_deletion_fence, self.deletion_fence
                )
                if not auto_promote:
                    self._verify_artifact(artifact, self.latest_plan)
                    self._stage_candidate(artifact)
                    self.verified[artifact.generation] = artifact
                    status = "staged"
                    break
                activated_artifact: list[CandidateArtifact] = []
                old_generation = self.active_generation()
                self._promotion_basis = {
                    key: self._task_fingerprint(task) for key, task in tasks.items()
                }
                try:
                    promotion = self._promote(
                        artifact,
                        on_activated=lambda item, bucket=activated_artifact: bucket.append(item),
                    )
                except _RebuildNeeded as exc:
                    if (
                        self.router.stage == "100"
                        and self.active_generation() == artifact.generation
                    ):
                        raise RolloutError("post_switch_catch_up") from None
                    self._discard_staged()
                    self._built_deletion_fence = attempt_built_before
                    self.router.stage = "shadow"
                    self.router.candidate_generation = ""
                    self.router.candidate = None
                    self.router._poll_observed = 0
                    self.router._probe_observed = 0
                    self._rebuild_count += 1
                    self._record("catch_up_rebuild", reason=exc.reason)
                    if self._rebuild_count > self.max_stale_rebuilds:
                        raise RolloutError("rebuild_limit") from None
                    continue
                if activated_artifact:
                    candidate = activated_artifact[0]
                    self.verified[candidate.generation] = candidate
                    old_artifact = self.verified.get(old_generation)
                    self.rollback_artifact = old_artifact
                    self.active_artifact = candidate
                    self._staged_generation = ""
                    self._complete_tasks(candidate, tasks, states)
                    self._built_deletion_fence = max(
                        self._built_deletion_fence, self.deletion_fence
                    )
                    self._pending_build = None
                    self.latest_plan = None
                    self._record(
                        "switch",
                        generation=candidate.generation,
                        previous=old_generation,
                        stages=list(promotion["stages"]),
                    )
                    status = "switched"
                    break
                raise RolloutError("switch_not_activated")
            self._promotion_basis = {}
            if status == "idle" and candidate is not None:
                status = "built"
            outcome = RolloutOutcome(
                status=status,
                poll_seconds=poll_seconds,
                build_seconds=build_seconds,
                verify_seconds=verify_seconds,
                switch_seconds=self.last_switch_seconds,
                promote_seconds=self.last_promote_seconds,
                first_response_seconds=(
                    promotion["first_response_seconds"] if promotion else 0.0
                ),
                candidate=candidate,
                generation=self.active_generation(),
                router_stage=self.router.stage,
                keys=keys_processed,
                error=error,
            )
            self.last_outcome = outcome
            return outcome
        except Exception as exc:
            reason = getattr(exc, "reason", "") or type(exc).__name__.casefold()
            self.last_error = str(reason)
            rolled_back = False
            active_now = self.active_generation()
            candidate_gen = candidate.generation if candidate is not None else ""
            activated = bool(
                candidate_gen
                and active_now == candidate_gen
                and (self.rollback_artifact is not None or self.router.rollback_generation)
            )
            if activated and not self.router.fail_closed:
                try:
                    if not self.router.breaker_tripped:
                        self.router.trip(str(reason), trigger_rollback=False)
                    self.rollback(str(reason))
                    rolled_back = True
                    if candidate_gen and candidate_gen != self.active_generation():
                        if self.runtime is not None:
                            with contextlib.suppress(Exception):
                                self.runtime.discard_generation(candidate_gen)
                        self._staged_generation = ""
                        self.router.candidate_generation = ""
                        self.router.candidate = None
                except Exception as rollback_exc:  # noqa: BLE001
                    self.last_error = (
                        getattr(rollback_exc, "reason", "") or self.last_error
                    )
            else:
                self._discard_staged()
                self._built_deletion_fence = attempt_built_before
                self.router.candidate_generation = ""
                self.router.candidate = None
                if not self.router.fail_closed:
                    self.router.stage = "shadow"
                    self.router._poll_observed = 0
                    self.router._probe_observed = 0
                    self.router._broken = ""
            if rolled_back:
                self._built_deletion_fence = attempt_built_before
            self._sync_active()
            outcome = RolloutOutcome(
                status="rolled_back" if rolled_back else "failed",
                poll_seconds=poll_seconds,
                build_seconds=build_seconds,
                verify_seconds=verify_seconds,
                switch_seconds=self.last_switch_seconds,
                promote_seconds=self.last_promote_seconds,
                candidate=candidate if not rolled_back else self.active_artifact,
                generation=self.active_generation(),
                router_stage=self.router.stage,
                keys=keys_processed,
                error=str(reason or self.last_error),
            )
            self.last_outcome = outcome
            if raise_on_error:
                raise
            return outcome

    def _deletion_needs_build(self) -> bool:
        floor = self._built_deletion_fence
        if self.active_artifact is not None:
            floor = max(floor, self.active_artifact.deletion_fence)
        return self.deletion_fence > floor

    def _check_completion_cas(self, artifact, tasks, states) -> bool:
        stale = False
        for key, task in tasks.items():
            current = self.queue.task(key)
            if current is None:
                # A deletion or quarantine canceled the task while building.
                if self.queue.deletion_version > self.deletion_fence:
                    self._bump_deletion_fence()
                stale = True
                continue
            if self._task_fingerprint(current) != self._task_fingerprint(task):
                self.queue.mark_stale(key, "completion_evidence_changed")
                stale = True
            state = self._lookup(key)
            if state is not None:
                if state.deleted or not state.authorized:
                    if state.deleted:
                        self.queue.cancel(key, deletion=True, reason="completion_deleted")
                        self._bump_deletion_fence()
                    else:
                        self.queue.cancel(key, deletion=False, reason="completion_unauthorized")
                    stale = True
                    continue
                if self._state_fingerprint(state) != self._state_fingerprint(states.get(key)):
                    self.queue.mark_stale(key, "completion_state_changed")
                    self.queue.refresh(key, state)
                    stale = True
            elif states.get(key) is not None:
                stale = True
        if stale:
            self._record("stale_evidence", generation=artifact.generation)
            self._staged_generation = ""
        return stale

    def reconcile_cycle(self, *, now=None, **checks):
        candidate = self.active_artifact
        if candidate is None:
            raise RolloutError("no_candidate")
        return self.reconciler.schedule(candidate, now=now, **checks)


# Friendly aliases for callers that import the engine under a rollout name.
AutoRollout = RolloutEngine
CandidateRollout = RolloutEngine
RolloutManager = RolloutEngine
