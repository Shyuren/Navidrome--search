"""Locked T-17 UDS v1 call surface, authorization gate and build-session tests.

Frozen contract
---------------
``TantivySidecarBackend`` is a sync ``SearchBackend``: every public method is a
blocking call that returns a model object or degrades to
``CandidateSet(stop_reason="unavailable")``. It never raises into an entry and
never stitches a second backend into a failed read.

Transport: plain HTTP/1.1 over the configured Linux UDS, one frame per RPC,
``Host: localhost`` plus ``Content-Type``/``Content-Length`` only. No caller
header, query string, credential, entity payload or rid reuse crosses the
socket. Envelope: ``{v: 1, rid: 32 lowercase hex, budget_ms: int}``.

Ranking gate: ``rank(candidates, accepted)`` accepts
``(hit index, proof indices, primary_complete)`` triples drawn only from the
one search result for the lease, sends ``Accepted {hit, proof,
primary_complete}`` and returns ``RankedSet``. A duplicate, out-of-range or
never-seen index in the reply, and an acceptance outside the candidate window,
are rejected instead of applied.
"""

import importlib

import pytest
from edge_uds import (
    HEX64,
    FakeSidecar,
    assert_no_caller_data,
    assert_transport_discipline,
    envelope_of,
)


def edge():
    return importlib.import_module("app.m4_edge")


def backend_for(tmp_path, sidecar, **overrides):
    return edge().TantivySidecarBackend(make_settings(tmp_path, sidecar, **overrides))


def make_settings(tmp_path, sidecar, **overrides):
    from edge_world import make_settings as build

    return build(tmp_path, sidecar, **overrides)


def search_request(kind="song", query="晴天", limit=20, library_ids=(1,)):
    from app.catalog_models import SearchRequest

    return SearchRequest(query, kind=kind, limit=limit, library_ids=library_ids)


def test_search_acquires_one_lease_and_decodes_hits(tmp_path):
    module = edge()
    from app.catalog_models import CandidateSet

    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1, score=42, lane="literal", span=(0, 2))
        sidecar.hit("song", "s2", library=1, score=11, lane="pinyin")
        backend = module.TantivySidecarBackend(make_settings(tmp_path, sidecar))

        result = backend.search_ids(search_request())
        assert isinstance(result, CandidateSet)
        assert [hit.entity_id for hit in result.hits] == ["s1", "s2"]
        assert {hit.library_id for hit in result.hits} == {1}
        assert result.hits[0].evidence[0].route == "literal"
        assert result.hits[0].evidence[0].span == (0, 2)
        assert result.generation_id and result.revision

        assert [frame.target for frame in sidecar.frames] == [
            "/v1/acquire", "/v1/search", "/v1/release"]
        assert_transport_discipline(sidecar.frames)
        search = envelope_of(sidecar.frames_for("/v1/search")[0])
        assert search["libraries"] == ["1"]
        assert search["kinds"] == ["song"]
        assert search["q"] == "晴天"
        assert search["limit"] == 20
        assert search["min_seq"] <= 1
        # One acquire fixes the lease used by search and release.
        acquire = envelope_of(sidecar.frames_for("/v1/acquire")[0])
        assert acquire["gen"]
        assert search["lease"] == "lease-1"
        backend.close()


def test_search_never_forwards_caller_context_to_the_sidecar(tmp_path):
    module = edge()

    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        backend = module.TantivySidecarBackend(make_settings(tmp_path, sidecar))
        backend.search_ids(search_request(query="秘密查询"))
        assert_no_caller_data(sidecar.frames, "Bearer caller-A",
                             "session=caller-secret", "s1")
        # The query itself is the one caller value the closed wire must carry.
        assert envelope_of(sidecar.frames_for("/v1/search")[0])["q"] == "秘密查询"
        for frame in sidecar.frames:
            names = {name for name, _ in frame.headers}
            assert names <= {"host", "content-type", "content-length", "connection"}
            assert "?" not in frame.target
        backend.close()


def test_rank_sends_only_verified_indices_and_returns_order(tmp_path):
    module = edge()
    from app.catalog_models import RankedSet

    with FakeSidecar(tmp_path) as sidecar:
        for ident in ("s1", "s2", "s3"):
            sidecar.hit("song", ident, library=1)
        sidecar.order = [2, 0]
        backend = module.TantivySidecarBackend(make_settings(tmp_path, sidecar))
        candidates = backend.search_candidates(search_request(limit=3))

        ranked = backend.rank(candidates, [(0, (0,), True), (2, (), False)])
        assert isinstance(ranked, RankedSet)
        assert [ref.upstream_id for ref in ranked.ids] == ["s3", "s1"]
        assert ranked.folded_count == 0
        frame = sidecar.frames_for("/v1/rank")[-1]
        assert frame.json["accepted"] == [
            {"hit": 0, "proof": [0], "primary_complete": True},
            {"hit": 2, "proof": [], "primary_complete": False},
        ]
        assert_transport_discipline(sidecar.frames)
        backend.close()


@pytest.mark.parametrize("order", [[0, 0], [0, 3], [-1], [0, 1, 2]])
def test_rank_rejects_a_reply_that_is_not_a_unique_subset(tmp_path, order):
    module = edge()

    with FakeSidecar(tmp_path) as sidecar:
        for ident in ("s1", "s2"):
            sidecar.hit("song", ident, library=1)
        sidecar.order = order
        backend = module.TantivySidecarBackend(make_settings(tmp_path, sidecar))
        candidates = backend.search_candidates(search_request(limit=2))
        with pytest.raises(ValueError):
            backend.rank(candidates, [(0, (0,), True)])
        backend.close()


def test_rank_rejects_acceptance_it_never_issued(tmp_path):
    module = edge()

    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        backend = module.TantivySidecarBackend(make_settings(tmp_path, sidecar))
        candidates = backend.search_candidates(search_request(limit=1))
        before = len(sidecar.frames_for("/v1/rank"))
        with pytest.raises(ValueError):
            backend.rank(candidates, [(7, (0,), True)])
        assert len(sidecar.frames_for("/v1/rank")) == before
        backend.close()


def test_build_session_hashes_parts_and_publishes_counts(tmp_path):
    module = edge()
    from app.catalog_models import AlbumProjection, ArtistProjection, SongProjection, SourceIdentity

    with FakeSidecar(tmp_path) as sidecar:
        backend = module.TantivySidecarBackend(make_settings(tmp_path, sidecar))
        session = backend.begin_generation(SourceIdentity("source-key"))
        begin = envelope_of(sidecar.frames_for("/v1/begin")[0], max_budget=5000)
        assert HEX64.fullmatch(begin["owner"])
        assert HEX64.fullmatch(begin["schema"])
        assert begin["parent"] is None
        assert type(begin["base_seq"]) is int
        session.prepare({"source_key": "source-key", "libraries": [1],
                         "counts": {"song": 1, "album": 1, "artist": 1},
                         "scan": "0" * 64})

        session.upsert_songs([SongProjection("s1", "晴天", library_id=1)])
        session.upsert_albums([AlbumProjection("a1", "叶惠美", library_id=1)])
        session.upsert_artists([ArtistProjection("ar1", "周杰伦", library_id=1)])
        batches = [frame.json for frame in sidecar.frames_for("/v1/batch")]
        assert batches
        assert [batch["part"] for batch in batches] == list(range(len(batches)))
        assert all(HEX64.fullmatch(batch["sha256"]) for batch in batches)
        assert all(1 <= len(batch["rows"]) <= 2048 for batch in batches)

        manifest = session.verify()
        assert manifest.verified is True
        assert (manifest.song_count, manifest.album_count, manifest.artist_count) == (1, 1, 1)
        published = backend.publish_generation(session)
        assert published.generation_id == "gen-2"
        body = sidecar.published
        assert body["counts"] == [1, 1, 1]
        assert body["parent"] is None
        assert type(body["through"]) is int
        assert_transport_discipline(sidecar.frames)
        backend.close()


def test_mark_deleted_and_manifest_calls_stay_inside_the_wire(tmp_path):
    module = edge()
    from app.catalog_models import GenerationManifest

    with FakeSidecar(tmp_path) as sidecar:
        backend = module.TantivySidecarBackend(make_settings(tmp_path, sidecar))
        backend.mark_deleted("song", "s1")
        manifest = backend.active_manifest()
        assert manifest is None or isinstance(manifest, GenerationManifest)
        assert_transport_discipline(sidecar.frames)
        backend.close()


@pytest.mark.parametrize("failure", ["status", "drop", "unreachable"])
def test_transport_failure_degrades_to_unavailable(tmp_path, failure):
    module = edge()

    with FakeSidecar(tmp_path) as sidecar:
        backend = module.TantivySidecarBackend(make_settings(tmp_path, sidecar))
        if failure == "status":
            sidecar.fail("/v1/search", status=503)
        if failure == "drop":
            sidecar.drop("/v1/search")
        if failure == "unreachable":
            sidecar.stop()
        result = backend.search_ids(search_request())
        assert result.hits == ()
        assert result.generation_id is None
        assert result.stop_reason == "unavailable"
        backend.close()
