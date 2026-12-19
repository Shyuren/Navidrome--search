"""Dependency-injected seams for T-27a discovery, T-27b build and T-27c poll."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from app.m5_kb.m6_contract import AlbumDecision, AlbumSeed, FactSet

from .models import AlbumState, CandidateArtifact, CandidateBuildRequest


@runtime_checkable
class Discovery(Protocol):
    """T-27a public-work discovery interface."""

    def discover(self, seed: AlbumSeed) -> FactSet: ...


@runtime_checkable
class AlbumBinder(Protocol):
    """T-27b album binding plus immutable candidate build interface."""

    def resolve_album(
        self,
        facts: FactSet,
        seed: AlbumSeed,
        members: tuple = (),
    ) -> AlbumDecision: ...

    def build_candidate(self, request: CandidateBuildRequest) -> CandidateArtifact: ...


@runtime_checkable
class CandidateBuilder(Protocol):
    """Build-only T-27b adapter when resolution is injected separately."""

    def build_candidate(self, request: CandidateBuildRequest) -> CandidateArtifact: ...


@runtime_checkable
class AlbumSource(Protocol):
    """Authoritative source state used for CAS before/after candidate builds."""

    def lookup(self, album_key: str) -> AlbumState | None: ...


@runtime_checkable
class Poller(Protocol):
    """T-27c incremental poller interface used by the automatic cycle."""

    def poll(self, checkpoint=None): ...
