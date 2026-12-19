"""Staged candidate router, circuit breakers, request pinning and rollback."""

from __future__ import annotations

import contextlib
import hashlib
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

from .models import (
    CandidateArtifact,
    CircuitOpen,
    RollbackOutcome,
    RollbackRefused,
    RolloutError,
    SwitchOutcome,
    coerce_artifact,
)

STAGES = ("shadow", "1", "10", "100")
STAGE_ALIASES = {
    "shadow": "shadow",
    "0": "shadow",
    "0%": "shadow",
    "1": "1",
    "1%": "1",
    "10": "10",
    "10%": "10",
    "100": "100",
    "100%": "100",
}
_NAMED_FAILURES = {
    "wrong_binding": "wrong_binding",
    "binding": "wrong_binding",
    "mismatch": "wrong_binding",
    "leak": "isolation_leak",
    "isolation_leak": "isolation_leak",
    "cross_library": "cross_library",
    "sequence": "sequence_mismatch",
    "sequence_mismatch": "sequence_mismatch",
    "seq": "sequence_mismatch",
    "error": "error",
    "latency": "latency",
    "timeout": "latency",
}


def normalize_stage(stage: str) -> str:
    value = STAGE_ALIASES.get(str(stage).strip().casefold())
    if value is None:
        raise RolloutError("stage")
    return value


def stage_percent(stage: str) -> int:
    normalized = normalize_stage(stage)
    return {"shadow": 0, "1": 1, "10": 10, "100": 100}[normalized]


@dataclass(frozen=True)
class RouterTicket:
    number: int
    epoch: int
    generation: str
    entry: str
    authorized: bool = True
    request_key: str = ""
    candidate: bool = False


@dataclass(frozen=True)
class BreakerConfig:
    max_latency_seconds: float = 1.0
    max_error_rate: float = 0.2
    error_trip_count: int = 3
    min_samples: int = 4
    window: int = 64
    rollback_timeout: float = 3.0


class RolloutRouter:
    """Route pinned requests to old/candidate generations with staged rollout.

    ``shadow`` leaves production on the old generation while probes exercise the
    candidate.  The ``1`` and ``10`` stages pin a deterministic percentage of
    requests to the candidate generation without changing the active slot.  At
    ``100`` the runtime performs the short serial activation, retaining the old
    verified generation for rollback.
    """

    def __init__(
        self,
        runtime=None,
        *,
        clock=time.monotonic,
        breaker: BreakerConfig | None = None,
        auto_rollback: bool = True,
        activate_hook: Callable | None = None,
        rollback_hook: Callable | None = None,
        fail_closed_hook: Callable | None = None,
    ):
        self.runtime = runtime
        self.clock = clock
        self.breaker = breaker or BreakerConfig()
        self.auto_rollback = auto_rollback
        self._activate_hook = activate_hook
        self._rollback_hook = rollback_hook
        self._fail_closed_hook = fail_closed_hook
        self._condition = threading.Condition(threading.RLock())
        self._next = 0
        self._tickets: dict[int, RouterTicket] = {}
        self._ticket_lock = threading.Lock()
        self._runtime_tickets: dict[int, object] = {}
        self.epoch = 0
        self.stage = "shadow"
        self.old_generation = ""
        self.candidate_generation = ""
        self.candidate: CandidateArtifact | None = None
        self.rollback_generation = ""
        self._poll_observed = 0
        self._probe_observed = 0
        self._stage_entered = clock()
        self._latencies: list[float] = []
        self._errors: list[str] = []
        self._samples = 0
        self._broken = ""
        self._fail_closed = False
        self._rolling_back = False
        self.rollback_ready: Callable[[], bool] | bool = True
        self.last_trip = ""
        self.trip_count = 0
        self.stage_history: list[str] = []
        self._adopt_runtime()

    def _adopt_runtime(self):
        if self.runtime is None:
            return
        active = self.runtime.active_generation()
        if active:
            self.old_generation = active
            self.rollback_generation = active
            self.epoch = getattr(self.runtime, "epoch", self.epoch)

    @property
    def active_generation(self) -> str:
        if self.runtime is not None:
            active = self.runtime.active_generation()
            if active:
                return active
        if self.stage == "100" and self.candidate_generation:
            return self.candidate_generation
        return self.old_generation

    @property
    def breaker_tripped(self) -> bool:
        return bool(self._broken)

    @property
    def fail_closed(self) -> bool:
        return self._fail_closed

    @property
    def poll_observed(self) -> int:
        return self._poll_observed

    @property
    def probe_observed(self) -> int:
        return self._probe_observed

    @property
    def stage_ready(self) -> bool:
        return self._poll_observed >= 1 and self._probe_observed >= 1

    @property
    def observations(self) -> dict:
        return {
            "stage": self.stage,
            "poll": self._poll_observed,
            "probe": self._probe_observed,
            "samples": self._samples,
            "errors": list(self._errors),
            "broken": self._broken,
        }

    def enter_candidate(self, candidate, *, verify_tuple=None) -> None:
        artifact = coerce_artifact(candidate)
        with self._condition:
            if self._fail_closed:
                raise CircuitOpen("fail_closed")
            if verify_tuple is not None and tuple(verify_tuple) != artifact.tuple.as_tuple():
                raise RolloutError("tuple_mismatch")
            self._adopt_runtime()
            if not self.old_generation:
                self.old_generation = artifact.base_generation
            self.candidate = artifact
            self.candidate_generation = artifact.generation
            if self.old_generation == artifact.generation:
                self.old_generation = artifact.base_generation or ""
            self.rollback_generation = self.old_generation
            self.stage = "shadow"
            self._stage_entered = self.clock()
            self._poll_observed = 0
            self._probe_observed = 0
            self._broken = ""
            self._errors.clear()
            self._latencies.clear()
            self._samples = 0
            self.stage_history = ["shadow"]

    def observe_poll(self, checkpoint=None) -> None:
        with self._condition:
            if self._fail_closed:
                raise CircuitOpen("fail_closed")
            if self.candidate_generation:
                self._poll_observed += 1

    def observe_probe(
        self,
        *,
        authorized: bool = True,
        ok: bool = True,
        latency: float = 0.0,
        reason: str = "",
        generation: str | None = None,
    ) -> bool:
        target = generation or self.candidate_generation
        with self._condition:
            if self._fail_closed:
                return False
            if self.candidate_generation and target == self.candidate_generation:
                if not authorized:
                    self._trip_locked("unauthorized")
                    return False
                if not ok:
                    self._trip_locked("probe_failed")
                    return False
                self._record_locked(latency=latency, error=None)
                if self._broken:
                    return False
                self._probe_observed += 1
                return True
            self._record_locked(latency=latency, error=None if ok else (reason or "error"))
            return not self._broken

    def _normalize_failure(self, reason: str) -> str:
        value = str(reason or "error").strip().casefold()
        return _NAMED_FAILURES.get(value, value or "error")

    def _record_locked(
        self,
        *,
        latency: float = 0.0,
        error: str | None = None,
        hard: str | None = None,
    ) -> None:
        self._samples += 1
        try:
            latency = float(latency or 0.0)
        except (TypeError, ValueError):
            latency = 0.0
        self._latencies.append(latency)
        if len(self._latencies) > self.breaker.window:
            del self._latencies[: -self.breaker.window]
        if latency > self.breaker.max_latency_seconds:
            self._trip_locked("latency")
            return
        if hard:
            self._trip_locked(self._normalize_failure(hard))
            return
        if error:
            normalized = self._normalize_failure(error)
            self._errors.append(normalized)
            if len(self._errors) > self.breaker.window:
                del self._errors[: -self.breaker.window]
            hard_reasons = {
                "wrong_binding",
                "isolation_leak",
                "cross_library",
                "sequence_mismatch",
            }
            if normalized in hard_reasons:
                self._trip_locked(normalized)
                return
            if len(self._errors) >= max(1, self.breaker.error_trip_count):
                self._trip_locked(normalized)
                return
            if (
                self._samples >= self.breaker.min_samples
                and len(self._errors) / max(1, self._samples)
                > self.breaker.max_error_rate
            ):
                self._trip_locked(normalized)

    def record_outcome(
        self,
        *,
        stage: str | None = None,
        reason: str = "",
        latency: float = 0.0,
        wrong_binding: bool = False,
        leak: bool = False,
        cross_library: bool = False,
        sequence_mismatch: bool = False,
        authorized: bool = True,
        ok: bool = True,
        trigger_rollback: bool = True,
    ) -> bool:
        """Record one observed request/probe outcome; return False if it tripped."""
        with self._condition:
            if self._fail_closed:
                return False
            if not authorized:
                self._trip_locked("unauthorized")
            elif wrong_binding:
                self._trip_locked("wrong_binding")
            elif leak:
                self._trip_locked("isolation_leak")
            elif cross_library:
                self._trip_locked("cross_library")
            elif sequence_mismatch:
                self._trip_locked("sequence_mismatch")
            else:
                self._record_locked(
                    latency=latency, error=None if ok else (reason or "error")
                )
            tripped = bool(self._broken)
        if tripped and trigger_rollback and self.auto_rollback:
            try:
                self.rollback(self._broken)
            except RolloutError:
                return False
        return not tripped

    def trip(self, reason: str, *, trigger_rollback: bool = True) -> str:
        with self._condition:
            self._trip_locked(self._normalize_failure(reason))
            normalized = self._broken
        if trigger_rollback and self.auto_rollback:
            try:
                self.rollback(normalized)
            except RolloutError:
                pass
        return normalized

    def _trip_locked(self, reason: str) -> None:
        if not self._broken:
            self._broken = reason
            self.last_trip = reason
            self.trip_count += 1
            self._condition.notify_all()

    def choose_generation(self, request_key: str = "") -> str:
        with self._condition:
            if self._fail_closed:
                raise CircuitOpen("fail_closed")
            if not self.candidate_generation or self.stage == "shadow":
                return self.old_generation
            if self._broken:
                return self.old_generation
            if self.stage == "100":
                return self.candidate_generation
            percent = stage_percent(self.stage)
            if not request_key:
                return self.old_generation
            bucket = int.from_bytes(
                hashlib.sha256(str(request_key).encode("utf-8")).digest()[:4], "big"
            ) % 10000
            if bucket < percent * 100:
                return self.candidate_generation
            return self.old_generation

    def select_stage(self, request_key: str = "") -> str:
        """Return the effective canary stage for routing decisions."""
        with self._condition:
            if not self.candidate_generation or self.stage == "shadow":
                return "old"
            if self._broken or self._fail_closed:
                return "old"
            generation = self.choose_generation(request_key)
            if self.stage == "100":
                return "candidate" if generation == self.candidate_generation else "old"
            if generation == self.candidate_generation:
                return self.stage
            return "old"

    def begin_request(
        self,
        original: str = "",
        *,
        request_key: str = "",
        generation: str | None = None,
        authorized: bool = True,
        entry: str | None = None,
    ):
        with self._condition:
            if self._fail_closed:
                raise CircuitOpen("fail_closed")
            if not authorized:
                raise RolloutError("unauthorized")
            chosen = generation if generation is not None else self.choose_generation(request_key)
            if chosen is None:
                chosen = ""
            if self.runtime is not None:
                runtime_ticket = self.runtime.begin_request(
                    original,
                    generation=chosen or None,
                    entry=entry,
                )
                if not isinstance(runtime_ticket, RouterTicket):
                    ticket = RouterTicket(
                        number=runtime_ticket.number,
                        epoch=runtime_ticket.epoch,
                        generation=getattr(runtime_ticket, "generation", "") or chosen,
                        entry=runtime_ticket.entry,
                        authorized=authorized,
                        request_key=request_key,
                        candidate=bool(chosen)
                        and chosen == self.candidate_generation,
                    )
                    with self._ticket_lock:
                        self._runtime_tickets[ticket.number] = runtime_ticket
                else:
                    ticket = runtime_ticket
                self._tickets[ticket.number] = ticket
                return ticket
            self._next += 1
            ticket = RouterTicket(
                self._next,
                self.epoch,
                chosen,
                entry or (self.stage if chosen == self.candidate_generation else "old"),
                authorized,
                request_key,
                bool(chosen) and chosen == self.candidate_generation,
            )
            self._tickets[ticket.number] = ticket
            return ticket

    def finish_request(
        self,
        ticket,
        *,
        latency: float = 0.0,
        reason: str = "",
        wrong_binding: bool = False,
        leak: bool = False,
        cross_library: bool = False,
        sequence_mismatch: bool = False,
        ok: bool = True,
        trigger_rollback: bool = True,
        record: bool = True,
    ) -> bool:
        # Activation holds the routing lock while runtime drains old requests.
        if self.runtime is not None:
            with self._ticket_lock:
                runtime_ticket = self._runtime_tickets.pop(ticket.number, ticket)
            accepted = self.runtime.finish_request(runtime_ticket)
        else:
            accepted = ticket.epoch == self.epoch
        with self._condition:
            valid = (
                self._tickets.pop(ticket.number, None) == ticket
                and accepted and not self._fail_closed
            )
        if not record:
            return valid
        if valid and (
            ticket.candidate
            or (ticket.generation and ticket.generation == self.candidate_generation)
        ):
            self.record_outcome(
                reason=reason,
                latency=latency,
                wrong_binding=wrong_binding,
                leak=leak,
                cross_library=cross_library,
                sequence_mismatch=sequence_mismatch,
                ok=ok,
                trigger_rollback=trigger_rollback,
            )
        return valid

    def can_advance(self) -> bool:
        with self._condition:
            return (
                not self._fail_closed
                and not self._broken
                and bool(self.candidate_generation)
                and self.rollback_ready_ok()
                and self._poll_observed >= 1
                and self._probe_observed >= 1
            )

    def rollback_ready_ok(self) -> bool:
        if not self.rollback_generation:
            return False
        if callable(self.rollback_ready):
            try:
                return bool(self.rollback_ready())
            except Exception:  # noqa: BLE001
                return False
        return bool(self.rollback_ready)

    def next_stage(self) -> str:
        index = STAGES.index(normalize_stage(self.stage))
        if index + 1 >= len(STAGES):
            return "100"
        return STAGES[index + 1]

    def advance(self, *, timeout: float = 3.0) -> SwitchOutcome | None:
        """Advance one observation-qualified stage; activate at 100%."""
        with self._condition:
            if self._fail_closed:
                raise CircuitOpen("fail_closed")
            if self._broken:
                raise RolloutError(self._broken)
            if not self.can_advance():
                raise RolloutError("stage_not_ready" if self.candidate_generation else "no_candidate")
            current = normalize_stage(self.stage)
            nxt = self.next_stage()
            if nxt == "100" and current != "100":
                timing = self._activate(timeout=timeout)
                self.stage = "100"
                self.stage_history.append("100")
                self._poll_observed = 0
                self._probe_observed = 0
                self._stage_entered = self.clock()
                return SwitchOutcome(
                    self.candidate,
                    timing,
                    self.rollback_generation,
                    "100",
                )
            self.stage = nxt
            self.stage_history.append(nxt)
            self._poll_observed = 0
            self._probe_observed = 0
            self._stage_entered = self.clock()
            return None

    def _activate(self, *, timeout: float = 3.0, safe_probe=None):
        command = self.clock()
        if self._activate_hook is not None:
            timing = self._activate_hook(
                self.candidate_generation,
                rollback_ready=self.rollback_ready_ok,
                timeout=timeout,
            )
            self.epoch = self.epoch + 1
        elif self.runtime is not None:
            timing = self.runtime.activate_generation(
                self.candidate_generation,
                rollback_ready=self.rollback_ready_ok,
                timeout=timeout,
            )
            self.epoch = getattr(self.runtime, "epoch", self.epoch + 1)
        else:
            self.epoch += 1
            timing = {"command": command, "completed": self.clock(), "drained_old": 0}
        previous = self.old_generation
        self.old_generation = self.candidate_generation
        self.rollback_generation = previous
        return timing

    def discard_candidate(self, generation: str | None = None) -> None:
        generation = generation or self.candidate_generation
        with self._condition:
            if generation == self.old_generation or generation == self.active_generation:
                raise RolloutError("generation_in_use")
            if self.runtime is not None:
                try:
                    self.runtime.discard_generation(generation)
                except Exception:  # noqa: BLE001
                    raise RolloutError("generation_in_use") from None
            if generation == self.candidate_generation:
                self.candidate_generation = ""
                self.candidate = None

    def rollback(
        self,
        reason: str = "",
        *,
        safe_probe=None,
        timeout: float | None = None,
        target: str | None = None,
    ) -> RollbackOutcome:
        timeout = self.breaker.rollback_timeout if timeout is None else min(timeout, 3.0)
        command = self.clock()
        deadline = command + timeout
        with self._condition:
            if self._rolling_back:
                raise RollbackRefused("rollback_in_progress")
            target = target or self.rollback_generation or self.old_generation
            current = self.active_generation
            if (not target or target == current or target != self.rollback_generation
                    or not self.rollback_ready_ok()):
                self._fail_closed_locked()
                raise RollbackRefused("rollback_not_ready")
            self._rolling_back = True
            self._broken = self._broken or self._normalize_failure(reason)
        try:
            if self.runtime is not None:
                timing = self.runtime.rollback_generation(
                    target,
                    safe_probe=safe_probe,
                    timeout=timeout,
                )
            elif self._rollback_hook is not None:
                timing = self._rollback_hook(
                    target,
                    safe_probe=safe_probe,
                    timeout=timeout,
                )
            else:
                if self.clock() > deadline:
                    raise RollbackRefused("rollback_timeout")
                timing = {
                    "command": command,
                    "completed": self.clock(),
                    "drained_old": 0,
                }
        except Exception as exc:  # noqa: BLE001
            with self._condition:
                self._fail_closed_locked()
                self._rolling_back = False
            raise RollbackRefused(
                getattr(exc, "reason", "rollback_failed")
            ) from None
        elapsed = self.clock() - command
        if elapsed > timeout or self.clock() > deadline:
            with self._condition:
                self._fail_closed_locked()
                self._rolling_back = False
            raise RollbackRefused("rollback_timeout")
        with self._condition:
            self.epoch = (
                getattr(self.runtime, "epoch", self.epoch + 1)
                if self.runtime is not None
                else self.epoch + 1
            )
            self.old_generation = target
            self.rollback_generation = target
            self.stage = "shadow"
            self._stage_entered = self.clock()
            self._poll_observed = 0
            self._probe_observed = 0
            self._broken = ""
            self._rolling_back = False
            self._condition.notify_all()
        return RollbackOutcome(target, timing, str(self.last_trip or reason))

    def _fail_closed_locked(self) -> None:
        self._fail_closed = True
        self._broken = self._broken or "fail_closed"
        if self.runtime is not None:
            with contextlib.suppress(Exception):
                self.runtime.fail_closed()
        if self._fail_closed_hook is not None:
            with contextlib.suppress(Exception):
                self._fail_closed_hook()
        self._condition.notify_all()

    def enter_fail_closed(self) -> None:
        with self._condition:
            self._fail_closed_locked()

    def snapshot(self) -> dict:
        with self._condition:
            return {
                "stage": self.stage,
                "old_generation": self.old_generation,
                "candidate_generation": self.candidate_generation,
                "rollback_generation": self.rollback_generation,
                "active_generation": self.active_generation,
                "epoch": self.epoch,
                "poll_observed": self._poll_observed,
                "probe_observed": self._probe_observed,
                "broken": self._broken,
                "fail_closed": self._fail_closed,
                "rollback_ready": self.rollback_ready_ok(),
                "stage_history": list(self.stage_history),
                "samples": self._samples,
                "errors": len(self._errors),
            }
