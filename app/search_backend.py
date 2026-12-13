"""Backend interfaces and the shared configuration/factory registry."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterable
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from app.catalog_models import (
    AlbumProjection,
    ArtistEdge,
    ArtistProjection,
    CandidateSet,
    GenerationManifest,
    SearchRequest,
    SongProjection,
    SourceIdentity,
)

if TYPE_CHECKING:
    from app.config import Settings
    from app.query_work import QueryBudget


class CatalogBuildSession(Protocol):
    def apply_batch(self, batch) -> None: ...
    def upsert_songs(self, songs: Iterable[SongProjection]) -> None: ...
    def upsert_albums(self, albums: Iterable[AlbumProjection]) -> None: ...
    def upsert_artists(self, artists: Iterable[ArtistProjection]) -> None: ...
    def upsert_edges(self, edges: Iterable[ArtistEdge]) -> None: ...
    def verify(self) -> GenerationManifest: ...
    def prepare(self, proof) -> None: ...
    def reconcile(self, aliases) -> None: ...
    def record_proof(self, proof, source_kind, capabilities, *, delta_checkpoint=None) -> None: ...
    def release(self) -> None: ...
    def abort(self) -> None: ...


class SearchBackend(Protocol):
    def begin_generation(self, source_identity: SourceIdentity) -> CatalogBuildSession: ...
    def resume_generation(self, stage_id) -> tuple[CatalogBuildSession, dict, dict]: ...
    def publish_generation(self, session: CatalogBuildSession) -> GenerationManifest: ...
    def rollback_generation(self) -> GenerationManifest: ...
    def active_manifest(self) -> GenerationManifest | None: ...
    def search_candidates(self, request: SearchRequest) -> CandidateSet: ...
    def search_ids(self, request: SearchRequest, *, budget: QueryBudget | None = None
                   ) -> CandidateSet: ...
    def mark_deleted(self, kind: str, entity_id: str) -> None: ...


def _sqlite(settings: Settings) -> SearchBackend:
    from app.sqlite_backend import SQLiteSearchBackend

    path = Path(settings.index_db_path).resolve()
    local = str(Path(settings.navidrome_db_path).resolve()) if settings.navidrome_db_path else ""
    upstream = (settings.navidrome_url.rstrip("/"), settings.navidrome_user, local)
    source = SourceIdentity(hashlib.sha256(json.dumps(upstream).encode()).hexdigest())
    return SQLiteSearchBackend(path.with_name(path.name + ".generations-v5"), source,
                               index_path=path,
                               legacy_directory=path.with_name(path.name + ".generations"))


_FACTORIES: dict[str, Callable[[Settings], SearchBackend]] = {"sqlite": _sqlite}


def register_search_backend(name: str, factory: Callable[[Settings], SearchBackend]) -> None:
    if not isinstance(name, str) or not name or name != name.strip() or not callable(factory):
        raise ValueError("A backend requires a nonblank name and a callable factory")
    _FACTORIES[name] = factory


def _backend_factory(name: str) -> Callable[[Settings], SearchBackend]:
    if name == "tantivy_sidecar":
        from app.m4_edge import TantivySidecarBackend

        return TantivySidecarBackend
    try:
        return _FACTORIES[name]
    except (KeyError, TypeError):
        raise ValueError(f"Unregistered search backend: {name!r}") from None


def create_search_backend(settings: Settings) -> SearchBackend:
    return _backend_factory(settings.search_backend)(settings)


@contextmanager
def sqlite_commit_guard(reader, candidates):
    """Pin the verified SQLite generation until response encoding completes."""
    from app.query_work import QueryBudget
    from app.search_recall import RecallControl
    from app.sqlite_backend import _directory_lock

    catalogs = tuple(c.catalog for c in candidates if hasattr(c, "catalog"))
    if not catalogs:
        yield
        return
    source = reader.source_identity
    location = reader._scope()
    if location is None:
        raise ValueError("Source unavailable")
    with (_directory_lock(location.directory, exclusive=False, wait=False),
          reader.read_lease(control=RecallControl(QueryBudget())) as lease):
        if (reader.source_identity != source or not lease.manifest
                or not lease.manifest.verified or lease.manifest.source_identity != source
                or any(c.source != source for c in candidates if hasattr(c, "catalog"))
                or any((c.generation_id, c.revision) !=
                       (lease.generation_id, lease.revision) for c in catalogs)):
            raise ValueError("Catalog changed")
        for candidate in candidates:
            row = lease.connection.execute(
                "SELECT missing FROM catalog_entity WHERE kind=? AND upstream_id=?",
                (candidate.kind, candidate.id)).fetchone()
            if row is None or row[0] or lease.deletion(candidate.kind, candidate.id) is not None:
                raise ValueError("Candidate unavailable")
        yield
