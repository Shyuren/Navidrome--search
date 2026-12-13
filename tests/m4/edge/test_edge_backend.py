"""Locked T-17 backend factory, protocol and default-SQLite isolation tests.

Frozen contract
---------------
``SEARCH_BACKEND=sqlite`` stays the default and must start and serve with no
Rust binary, no sidecar socket and no ``app.m4_edge`` import.

``SEARCH_BACKEND=tantivy_sidecar`` is resolved by the existing configuration
factory (``app.config.Settings`` -> ``app.search_backend.create_search_backend``)
to ``app.m4_edge.TantivySidecarBackend``. Importing ``app.m4_edge`` registers
that name; any other unknown value keeps failing at ``Settings(...)`` so a
typo can never silently fall back to SQLite.

The backend implements ``SearchBackend`` plus the catalog extension surface the
builder already consumes::

    begin_generation(source_identity) -> session
    publish_generation(session) -> GenerationManifest
    rollback_generation() -> GenerationManifest
    active_manifest() -> GenerationManifest | None
    search_candidates(request) / search_ids(request, *, budget=None)
    mark_deleted(kind, entity_id)
    resume_generation(stage_id) -> (session, staged_proof, cursor)
    rank(candidates, accepted) -> RankedSet
    status() -> {"ready": bool}
    close()

    session.apply_batch / upsert_songs / upsert_albums / upsert_artists /
    upsert_edges / prepare / reconcile / record_proof / verify / abort / release

Construction opens no socket: the Edge lifespan only wires a lazy client, so a
missing ``/run/nd-search`` directory is not a startup failure.
"""

import importlib

import httpx
import pytest
from edge_uds import FakeSidecar, assert_transport_discipline
from edge_world import Upstream, World, make_settings


def edge():
    return importlib.import_module("app.m4_edge")


def backend_for(tmp_path, sidecar, **overrides):
    return edge().TantivySidecarBackend(make_settings(tmp_path, sidecar, **overrides))


async def test_default_sqlite_starts_and_serves_without_rust_or_socket(tmp_path):
    """Baseline guard: the frozen SQLite backend keeps working untouched."""
    from app.config import Settings
    from app.proxy import create_app
    from app.search_backend import create_search_backend

    settings = Settings(navidrome_url="http://upstream",
                        index_db_path=str(tmp_path / "index.db"),
                        ai_alias_cache_path=str(tmp_path / "aliases.db"))
    assert settings.search_backend == "sqlite"
    backend = create_search_backend(settings)
    assert type(backend).__name__ == "SQLiteSearchBackend"
    assert not (tmp_path / "query.sock").exists()

    upstream = Upstream(World())
    app = create_app(settings, transport=httpx.MockTransport(upstream))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://proxy") as client:
        health = await client.get("/healthz")
        assert health.status_code == 200
        searched = await client.get("/api/song", params={"title": "晴天"})
        assert searched.status_code == 200
        assert [row["id"] for row in searched.json()] == ["baseline-song"]
    assert [kind for kind, _ in upstream.baseline_reads] == ["song"]


def test_unknown_backend_is_still_fail_closed(tmp_path):
    edge()
    from app.config import Settings

    with pytest.raises(ValueError):
        Settings(navidrome_url="http://upstream",
                 index_db_path=str(tmp_path / "index.db"),
                 ai_alias_cache_path=str(tmp_path / "aliases.db"),
                 search_backend="tantivy_sidecars")


def test_factory_resolves_the_registered_sidecar_backend(tmp_path):
    module = edge()
    from app.search_backend import create_search_backend

    with FakeSidecar(tmp_path) as sidecar:
        backend = create_search_backend(make_settings(tmp_path, sidecar))
        assert isinstance(backend, module.TantivySidecarBackend)

        status = backend.status()
        assert status["ready"] is True
        assert [frame.target for frame in sidecar.frames] == ["/readyz"]
        assert_transport_discipline(sidecar.frames)
        backend.close()


def test_backend_and_build_session_expose_the_frozen_protocol(tmp_path):
    edge()
    from app.catalog_models import SourceIdentity

    with FakeSidecar(tmp_path) as sidecar:
        backend = backend_for(tmp_path, sidecar)
        assert backend.source_identity is not None
        for name in ("begin_generation", "publish_generation", "rollback_generation",
                     "active_manifest", "search_candidates", "search_ids", "mark_deleted",
                     "resume_generation", "rank", "status", "close"):
            assert callable(getattr(backend, name)), name
        session = backend.begin_generation(SourceIdentity("source-key"))
        for name in ("apply_batch", "upsert_songs", "upsert_albums", "upsert_artists",
                     "upsert_edges", "prepare", "reconcile", "record_proof", "verify",
                     "abort", "release"):
            assert callable(getattr(session, name)), name
        assert [frame.target for frame in sidecar.frames] == ["/v1/begin"]
        assert_transport_discipline(sidecar.frames)
        session.abort()
        assert sidecar.frames_for("/v1/abort")
        backend.close()


def test_resume_generation_returns_the_builder_triple(tmp_path):
    module = edge()

    with FakeSidecar(tmp_path) as sidecar:
        sidecar.reply("/v1/status", lambda frame: {
            "v": 1, "rid": frame.rid, "next_part": 2, "digest": "ab" * 32,
            "state": "verified"})
        backend = module.TantivySidecarBackend(make_settings(tmp_path, sidecar))
        resumed = backend.resume_generation("stage-7")
        assert isinstance(resumed, tuple) and len(resumed) == 3
        session, staged_proof, cursor = resumed
        assert isinstance(staged_proof, dict) and isinstance(cursor, dict)
        assert callable(getattr(session, "apply_batch", None))
        assert sidecar.frames_for("/v1/status")
        session.release()
        backend.close()


async def test_missing_socket_is_not_a_startup_failure(tmp_path):
    """A stopped sidecar must degrade to the original entry, never block boot."""
    from edge_world import edge_client

    module = edge()
    with FakeSidecar(tmp_path) as sidecar:
        backend = module.TantivySidecarBackend(make_settings(
            tmp_path, sidecar, search_sidecar_socket=str(tmp_path / "absent" / "query.sock")))
        assert backend is not None
        backend.close()

        upstream = Upstream(World())
        async with edge_client(tmp_path, sidecar, upstream,
                               search_sidecar_socket=str(tmp_path / "absent" / "query.sock")
                               ) as (client, _app):
            assert (await client.get("/healthz")).status_code == 200
            searched = await client.get("/api/song", params={
                "title": "晴天", "library_id": "1"})
            assert searched.status_code == 200
            assert [row["id"] for row in searched.json()] == ["baseline-song"]
        assert upstream.baseline_reads
