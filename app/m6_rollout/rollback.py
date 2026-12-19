"""Rollback facade for callers that separate switch and rollback control."""

from __future__ import annotations

from .engine import RolloutEngine
from .models import RollbackOutcome
from .router import RolloutRouter


class RollbackManager:
    """Thin facade over the router/runtime rollback path."""

    def __init__(self, engine: RolloutEngine):
        self.engine = engine

    @property
    def router(self) -> RolloutRouter:
        return self.engine.router

    def ready(self) -> bool:
        target = self.router.rollback_generation or self.router.old_generation
        current = self.engine.active_generation()
        if not target or target == current:
            return self.router.rollback_ready_ok()
        return self.engine._rollback_ready_ok(target, current)

    def rollback(
        self,
        reason: str = "",
        *,
        safe_probe=None,
        timeout: float = 3.0,
        target: str | None = None,
    ) -> RollbackOutcome:
        return self.engine.rollback(
            reason,
            safe_probe=safe_probe,
            timeout=timeout,
            target=target,
        )
