"""Shared rollout value objects and sanitized error codes for M6 T-27d."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from app.m5_kb.m6_contract import (
    AlbumDecision,
    AlbumSeed,
    CandidatePlan,
    FactSet,
)


class RolloutError(ValueError):
    """Base rollout failure with a sanitized reason code."""

    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


class CandidateRejected(RolloutError):
    pass


class SwitchRefused(RolloutError):
    pass


class RollbackRefused(RolloutError):
    pass


class CircuitOpen(RolloutError):
    pass


class ReconcileDrift(RolloutError):
    pass


def album_key(seed: AlbumSeed) -> str:
    return f"{seed.instance}:{seed.library}:{seed.album_id}"


@dataclass(frozen=True)
class RolloutTuple:
    """Frozen candidate generation identity checked before any switch."""

    generation: str
    revision: int | str
    seq: int
    kb_version: str
    bindings_digest: str
    dictionary_digest: str

    def as_tuple(self) -> tuple:
        return (
            self.generation,
            self.revision,
            self.seq,
            self.kb_version,
            self.bindings_digest,
            self.dictionary_digest,
        )

    def to_dict(self) -> dict:
        return {
            "generation": self.generation,
            "revision": self.revision,
            "seq": self.seq,
            "kb_version": self.kb_version,
            "bindings_digest": self.bindings_digest,
            "dictionary_digest": self.dictionary_digest,
        }


@dataclass(frozen=True)
class CandidateArtifact:
    """Output of T-27b immutable candidate build consumed by verification."""

    tuple: RolloutTuple
    snapshot_dir: str
    bindings_path: str
    digests: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    counts: Mapping[str, int] = field(default_factory=lambda: MappingProxyType({}))
    ambiguity: int = 0
    isolation_leaks: int = 0
    cross_library: int = 0
    dangling_edges: int = 0
    work_coverage_missing: int = 0
    dual_index_consistent: bool = False
    shadow_consistent: bool = True
    dual_index_tuples: Mapping[str, object] = field(
        default_factory=lambda: MappingProxyType({})
    )
    deletion_fence: int = 0
    epoch: str = ""
    source_instance: str = ""
    metadata: Mapping[str, object] = field(
        default_factory=lambda: MappingProxyType({})
    )

    def __post_init__(self):
        object.__setattr__(self, "digests", MappingProxyType(dict(self.digests)))
        object.__setattr__(self, "counts", MappingProxyType(dict(self.counts)))
        object.__setattr__(
            self,
            "dual_index_tuples",
            MappingProxyType(dict(self.dual_index_tuples)),
        )
        object.__setattr__(self, "metadata", MappingProxyType(dict(self.metadata)))

    @property
    def generation(self) -> str:
        return self.tuple.generation

    @property
    def revision(self) -> int | str:
        return self.tuple.revision

    @property
    def seq(self) -> int:
        return self.tuple.seq

    @property
    def kb_version(self) -> str:
        return self.tuple.kb_version

    @property
    def bindings_digest(self) -> str:
        return self.tuple.bindings_digest

    @property
    def dictionary_digest(self) -> str:
        return self.tuple.dictionary_digest

    @property
    def base_generation(self) -> str:
        value = self.metadata.get("base_generation", "")
        return str(value) if value is not None else ""


@dataclass(frozen=True)
class AlbumState:
    """Authoritative source state used for build completion CAS checks."""

    album_key: str
    seed: AlbumSeed | None = None
    member_digest: str = ""
    authorized: bool = True
    deleted: bool = False
    source_rev: str = ""
    members: tuple = ()


@dataclass(frozen=True)
class AlbumEvent:
    """One affected-album or deletion event from the incremental queue."""

    album_key: str
    seed: AlbumSeed | None = None
    member_digest: str = ""
    authorized: bool = True
    deleted: bool = False
    source_rev: str = ""


@dataclass(frozen=True)
class CandidateBuildRequest:
    plan: CandidatePlan
    albums: tuple[str, ...]
    seeds: tuple[AlbumSeed, ...]
    facts: tuple[FactSet, ...]
    decisions: tuple[AlbumDecision, ...]
    checkpoint: tuple | None = None
    digests: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    deletions: tuple[str, ...] = ()
    deletion_fence: int = 0


@dataclass(frozen=True)
class BuildOutcome:
    candidate: CandidateArtifact
    albums: tuple[str, ...]
    rebuilt: int = 0


@dataclass(frozen=True)
class SwitchOutcome:
    candidate: CandidateArtifact
    timing: object
    previous_generation: str = ""
    router_stage: str = "shadow"


@dataclass(frozen=True)
class RollbackOutcome:
    generation: str
    timing: object
    reason: str = ""


@dataclass(frozen=True)
class SearchResponse:
    query: str
    rows: tuple = ()
    generation: str = ""
    epoch: int = 0
    authorized: bool = True
    accepted: bool = True
    stage: str = "old"
    latency: float = 0.0

    @property
    def count(self) -> int:
        return len(self.rows)


@dataclass(frozen=True)
class RolloutOutcome:
    status: str
    poll_seconds: float = 0.0
    build_seconds: float = 0.0
    verify_seconds: float = 0.0
    switch_seconds: float = 0.0
    promote_seconds: float = 0.0
    first_response_seconds: float = 0.0
    candidate: CandidateArtifact | None = None
    generation: str = ""
    router_stage: str = "shadow"
    keys: tuple[str, ...] = ()
    error: str = ""


def _get(value, *names, default=None):
    if isinstance(value, Mapping):
        for name in names:
            if name in value:
                return value[name]
        return default
    for name in names:
        if hasattr(value, name):
            return getattr(value, name)
    return default


def coerce_tuple(value) -> RolloutTuple:
    if isinstance(value, RolloutTuple):
        return value
    if isinstance(value, RolloutTuple.__class__):
        raise TypeError("tuple")
    if isinstance(value, (tuple, list)):
        if len(value) != 6:
            raise RolloutError("tuple_shape")
        return RolloutTuple(*value)
    if isinstance(value, Mapping) or hasattr(value, "generation"):
        return RolloutTuple(
            str(_get(value, "generation", "gen", default="")),
            _get(value, "revision", "rev", default=0),
            _get(value, "seq", default=0),
            str(_get(value, "kb_version", "version", default="")),
            str(_get(value, "bindings_digest", default="")),
            str(_get(value, "dictionary_digest", default="")),
        )
    raise RolloutError("tuple_shape")


def coerce_artifact(value) -> CandidateArtifact:
    if isinstance(value, CandidateArtifact):
        return value
    if isinstance(value, Mapping) or hasattr(value, "tuple") or hasattr(value, "generation"):
        raw_tuple = _get(value, "tuple", default=None)
        if isinstance(raw_tuple, RolloutTuple):
            identity = raw_tuple
        elif raw_tuple is not None:
            identity = coerce_tuple(raw_tuple)
        else:
            identity = coerce_tuple(value)
        digests = _get(value, "digests", "digest_map", default={}) or {}
        counts = _get(value, "counts", default={}) or {}
        tuples = _get(
            value, "dual_index_tuples", "index_tuples", default={}
        ) or {}
        metadata = _get(value, "metadata", "meta", default={}) or {}
        return CandidateArtifact(
            identity,
            str(_get(value, "snapshot_dir", "snapshot", default="")),
            str(_get(value, "bindings_path", "bindings", default="")),
            digests=digests,
            counts=counts,
            ambiguity=_get(value, "ambiguity", "ambiguities", default=0),
            isolation_leaks=_get(value, "isolation_leaks", default=0),
            cross_library=_get(value, "cross_library", default=0),
            dangling_edges=_get(value, "dangling_edges", default=0),
            work_coverage_missing=_get(value, "work_coverage_missing", default=0),
            dual_index_consistent=bool(
                _get(value, "dual_index_consistent", default=False)
            ),
            shadow_consistent=bool(_get(value, "shadow_consistent", default=True)),
            dual_index_tuples=tuples,
            deletion_fence=_get(value, "deletion_fence", default=0),
            epoch=str(_get(value, "epoch", default="")),
            source_instance=str(_get(value, "source_instance", default="")),
            metadata=metadata,
        )
    raise RolloutError("artifact")


def coerce_state(value, key: str = "") -> AlbumState:
    if isinstance(value, AlbumState):
        return value
    if isinstance(value, AlbumSeed):
        return AlbumState(
            key or album_key(value),
            seed=value,
            member_digest=value.member_digest,
            authorized=True,
            deleted=False,
            source_rev=value.source_rev,
        )
    if isinstance(value, AlbumEvent):
        return AlbumState(
            value.album_key,
            value.seed,
            value.member_digest,
            value.authorized,
            value.deleted,
            value.source_rev,
        )
    if isinstance(value, Mapping) or value is not None:
        seed = _get(value, "seed", default=None)
        state_seed = seed if isinstance(seed, AlbumSeed) else None
        album_id = str(_get(value, "album_key", "key", default=key))
        return AlbumState(
            album_id,
            state_seed,
            str(_get(value, "member_digest", default="")),
            bool(_get(value, "authorized", default=True)),
            bool(_get(value, "deleted", default=False)),
            str(_get(value, "source_rev", default="")),
            tuple(_get(value, "members", default=()) or ()),
        )
    return AlbumState(key)
