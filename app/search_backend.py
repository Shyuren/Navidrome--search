"""Backend interfaces and the shared configuration/factory registry."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterable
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
    def abort(self) -> None: ...


class SearchBackend(Protocol):
    def begin_generation(self, source_identity: SourceIdentity) -> CatalogBuildSession: ...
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
    try:
        return _FACTORIES[name]
    except (KeyError, TypeError):
        raise ValueError(f"Unregistered search backend: {name!r}") from None


def create_search_backend(settings: Settings) -> SearchBackend:
    return _backend_factory(settings.search_backend)(settings)
