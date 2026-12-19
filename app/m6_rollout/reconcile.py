"""Daily and 72-hour full reconciliation scheduling for M6 rollout."""

from __future__ import annotations

import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass, field

from .models import CandidateArtifact, ReconcileDrift, coerce_artifact
from .verifier import verify_candidate

HOUR = 3600.0
DEFAULT_FULL_INTERVAL_HOURS = 24.0
DEFAULT_MAX_FULL_AGE_HOURS = 72.0
COUNT_KINDS = ("albums", "songs", "artists")


@dataclass(frozen=True)
class ReconcileReport:
    checked_at: float
    ok: bool
    age_hours: float | None
    full_required: bool
    full_triggered: bool = False
    drifts: tuple[str, ...] = ()
    blockers: tuple[str, ...] = ()
    counts: Mapping[str, int] = field(default_factory=dict)
    expected_counts: Mapping[str, int] = field(default_factory=dict)
    digest: str = ""

    def to_dict(self) -> dict:
        return {
            "checked_at": self.checked_at,
            "ok": self.ok,
            "age_hours": self.age_hours,
            "full_required": self.full_required,
            "full_triggered": self.full_triggered,
            "drifts": list(self.drifts),
            "blockers": list(self.blockers),
            "counts": dict(self.counts),
            "expected_counts": dict(self.expected_counts),
            "digest": self.digest,
        }


def _int_counts(value) -> dict[str, int]:
    if not isinstance(value, Mapping):
        return {}
    result = {}
    for key, raw in value.items():
        if isinstance(raw, bool) or not isinstance(raw, int):
            continue
        result[str(key)] = raw
    return result


class ReconciliationScheduler:
    """Check daily full inventory and refuse incremental work after 72 hours.

    A successful full reconciliation advances ``last_full_at`` only after every
    count, signature, isolation, edge, coverage, ambiguity, deletion fence and
    dual-index/shadow check passes.  Any drift triggers a background full run
    and leaves the previous successful timestamp untouched.
    """

    def __init__(
        self,
        *,
        last_full_at: float | None = None,
        clock=time.time,
        full_interval_hours: float = DEFAULT_FULL_INTERVAL_HOURS,
        max_age_hours: float = DEFAULT_MAX_FULL_AGE_HOURS,
        trigger_full=None,
        background: bool = True,
        count_kinds: tuple[str, ...] = COUNT_KINDS,
    ):
        self.clock = clock
        self.last_full_at = last_full_at
        self.full_interval_seconds = float(full_interval_hours) * HOUR
        self.max_age_seconds = min(
            float(max_age_hours) * HOUR,
            DEFAULT_MAX_FULL_AGE_HOURS * HOUR,
        )
        self.trigger_full = trigger_full
        self.background = background
        self.count_kinds = tuple(count_kinds)
        self.pending_full = False
        self.full_runs = 0
        self.drift_runs = 0
        self.last_report: ReconcileReport | None = None
        self.last_full_digest = ""
        self._lock = threading.RLock()

    def age_seconds(self, now: float | None = None) -> float | None:
        now = self.clock() if now is None else float(now)
        if self.last_full_at is None:
            return None
        return max(0.0, now - self.last_full_at)

    def age_hours(self, now: float | None = None) -> float | None:
        age = self.age_seconds(now)
        return None if age is None else age / HOUR

    def due(self, now: float | None = None) -> bool:
        with self._lock:
            age = self.age_seconds(now)
            return age is None or age >= self.full_interval_seconds

    def may_incremental(self, now: float | None = None) -> bool:
        with self._lock:
            age = self.age_seconds(now)
            return age is not None and age < self.max_age_seconds

    def incremental_block_reason(self, now: float | None = None) -> str:
        with self._lock:
            age = self.age_seconds(now)
            if age is None:
                return "full_inventory_missing"
            if age >= self.max_age_seconds:
                return "full_inventory_expired"
            return ""

    def require_incremental_allowed(self, now: float | None = None) -> None:
        reason = self.incremental_block_reason(now)
        if reason:
            raise ReconcileDrift(reason)

    def record_full(
        self,
        *,
        now: float | None = None,
        ok: bool = True,
        digest: str = "",
    ) -> None:
        with self._lock:
            self.full_runs += 1
            if ok:
                self.last_full_at = self.clock() if now is None else float(now)
                self.last_full_digest = str(digest or "")
                self.pending_full = False

    def _check_candidate(
        self,
        artifact: CandidateArtifact,
        *,
        expected_counts: Mapping | None,
        deletion_fence: int | None,
        inventory_digest: str | None,
        storage_counts: Mapping | None,
        expected_storage_counts: Mapping | None,
    ) -> tuple[list[str], dict[str, int], dict[str, int]]:
        drifts: list[str] = []
        try:
            verify_candidate(artifact)
        except Exception as exc:  # noqa: BLE001
            drifts.append(getattr(exc, "reason", "candidate_invalid"))
        counts = _int_counts(artifact.counts)
        expected_source = expected_counts
        if expected_source is None:
            expected_source = artifact.metadata.get("expected_counts")
        expected = _int_counts(expected_source)
        if expected:
            for kind, value in expected.items():
                if counts.get(kind) != value:
                    drifts.append(f"count_mismatch:{kind}")
            for kind in self.count_kinds:
                if kind in expected and kind not in counts:
                    drifts.append(f"count_missing:{kind}")
        for kind in self.count_kinds:
            if kind in counts and counts[kind] < 0:
                drifts.append(f"count_negative:{kind}")
        if storage_counts is not None:
            observed = _int_counts(storage_counts)
            target = (
                _int_counts(expected_storage_counts)
                if expected_storage_counts is not None
                else observed
            )
            for kind, value in target.items():
                if observed.get(kind) != value:
                    drifts.append(f"storage_count_mismatch:{kind}")
        if artifact.isolation_leaks:
            drifts.append("isolation_leak")
        if artifact.dangling_edges:
            drifts.append("dangling_edges")
        if artifact.ambiguity:
            drifts.append("ambiguity")
        if artifact.cross_library:
            drifts.append("cross_library")
        if artifact.work_coverage_missing:
            drifts.append("work_coverage_missing")
        if not artifact.dual_index_consistent:
            drifts.append("dual_index_inconsistent")
        if not artifact.shadow_consistent:
            drifts.append("shadow_mismatch")
        if artifact.metadata.get("watermark_consistent") is False:
            drifts.append("watermark_mismatch")
        if artifact.metadata.get("deletion_rewound") is True:
            drifts.append("deletion_fence_rewound")
        if artifact.metadata.get("signature_failed") is True:
            drifts.append("signature_failed")
        if artifact.metadata.get("shadow_mismatch") is True:
            drifts.append("shadow_mismatch")
        if deletion_fence is not None and artifact.deletion_fence < int(deletion_fence):
            drifts.append("deletion_fence_rewound")
        if inventory_digest:
            actual_digest = str(
                artifact.metadata.get("inventory_digest")
                or artifact.digests.get("inventory", "")
            )
            if actual_digest != str(inventory_digest):
                drifts.append("inventory_digest_mismatch")
        return drifts, counts, expected

    def reconcile(
        self,
        candidate,
        *,
        now: float | None = None,
        expected_counts: Mapping | None = None,
        deletion_fence: int | None = None,
        inventory_digest: str | None = None,
        storage_counts: Mapping | None = None,
        expected_storage_counts: Mapping | None = None,
        record_success: bool = True,
    ) -> ReconcileReport:
        now = self.clock() if now is None else float(now)
        artifact = coerce_artifact(candidate)
        drifts, counts, expected = self._check_candidate(
            artifact,
            expected_counts=expected_counts,
            deletion_fence=deletion_fence,
            inventory_digest=inventory_digest,
            storage_counts=storage_counts,
            expected_storage_counts=expected_storage_counts,
        )
        with self._lock:
            age = self.age_hours(now)
            if not drifts:
                if record_success:
                    self.last_full_at = now
                    self.last_full_digest = str(
                        artifact.metadata.get("inventory_digest")
                        or artifact.digests.get("inventory", "")
                    )
                    self.full_runs += 1
                self.pending_full = False
                report = ReconcileReport(
                    checked_at=now,
                    ok=True,
                    age_hours=age,
                    full_required=False,
                    full_triggered=False,
                    counts=counts,
                    expected_counts=expected,
                    digest=self.last_full_digest,
                )
                self.last_report = report
                return report
            self.drift_runs += 1
            self.pending_full = True
            report = ReconcileReport(
                checked_at=now,
                ok=False,
                age_hours=age,
                full_required=True,
                full_triggered=False,
                drifts=tuple(dict.fromkeys(drifts)),
                counts=counts,
                expected_counts=expected,
            )
            callback = self.trigger_full
            self.last_report = report
        triggered = False
        if callback is not None:
            if self.background:
                thread = threading.Thread(
                    target=callback,
                    args=(report,),
                    name="m6-reconcile-full",
                    daemon=True,
                )
                thread.start()
            else:
                callback(report)
            triggered = True
        if triggered:
            report = ReconcileReport(
                **{**report.to_dict(), "full_triggered": True, "drifts": report.drifts}
            )
            with self._lock:
                self.last_report = report
        return report

    def schedule(
        self,
        candidate,
        *,
        now: float | None = None,
        **checks,
    ) -> ReconcileReport | None:
        """Run reconciliation only when a daily full check is due."""
        now = self.clock() if now is None else float(now)
        if not self.due(now):
            return None
        return self.reconcile(candidate, now=now, **checks)
