"""M6 自动候选代次发布（rollout）子包。

串联轮询（Poller）、受影响专辑队列（RolloutQueue）、候选构建与独立门禁校验
（CandidateVerifier）、分阶段灰度路由与熔断回滚（RolloutRouter）及周期全量对账。
"""

from .engine import (
    AutoRollout,
    CandidateRollout,
    PollResult,
    RolloutEngine,
    RolloutManager,
)
from .models import (
    AlbumEvent,
    AlbumState,
    BuildOutcome,
    CandidateArtifact,
    CandidateBuildRequest,
    CandidateRejected,
    CircuitOpen,
    ReconcileDrift,
    RollbackOutcome,
    RollbackRefused,
    RolloutError,
    RolloutOutcome,
    RolloutTuple,
    SearchResponse,
    SwitchOutcome,
    album_key,
)
from .protocols import (
    AlbumBinder,
    AlbumSource,
    CandidateBuilder,
    Discovery,
    Poller,
)
from .queue import QueuedTask, RolloutQueue
from .reconcile import ReconcileReport, ReconciliationScheduler
from .router import BreakerConfig, RolloutRouter, RouterTicket
from .verifier import CandidateVerifier, verify_candidate

__all__ = [
    "AlbumBinder",
    "AlbumEvent",
    "AlbumSource",
    "AlbumState",
    "AutoRollout",
    "BreakerConfig",
    "BuildOutcome",
    "CandidateArtifact",
    "CandidateBuildRequest",
    "CandidateBuilder",
    "CandidateRejected",
    "CandidateRollout",
    "CandidateVerifier",
    "CircuitOpen",
    "Discovery",
    "PollResult",
    "Poller",
    "QueuedTask",
    "ReconcileDrift",
    "ReconcileReport",
    "ReconciliationScheduler",
    "RollbackOutcome",
    "RollbackRefused",
    "RolloutEngine",
    "RolloutError",
    "RolloutManager",
    "RolloutOutcome",
    "RolloutQueue",
    "RolloutRouter",
    "RolloutTuple",
    "RouterTicket",
    "SearchResponse",
    "SwitchOutcome",
    "album_key",
    "verify_candidate",
]
