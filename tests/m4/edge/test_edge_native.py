"""Locked T-17 Native entry tests: 0.64.2 wire, ACL and final batch proof.

The real proxy handler runs; only the sidecar (fake UDS) and Navidrome (mock
HTTP transport) are double. Frozen behaviour::

    * an explicit ``library_id`` (or 0.64.2 ``_filters``) is the only provable
      scope; the same scope is sent to ``/v1/search`` and the caller's original
      header/query set is forwarded to the caller-only upstream read.
    * ``_start >= 64`` bypasses the enhancement before any RPC.
    * the candidate probe is 65 rows and every online batch is 64 IDs.
    * 401/403 are returned verbatim and never replaced by an empty page.
    * private user state (starred/userRating/playCount and unknown extension
      fields) always comes from the online response, never from the index.
    * an empty complete candidate set probes keepalive only without an explicit
      library; with one it falls back to the original query.
    * a changed final batch/relation proof drops the whole enhancement: the
      caller gets the untouched baseline page and no stale partial rows.
"""

import importlib
import json

import pytest
from edge_uds import FakeSidecar, assert_no_caller_data, assert_transport_discipline
from edge_world import Upstream, World, edge_client


def edge():
    return importlib.import_module("app.m4_edge")


def native_params(**extra):
    params = {"title": "晴天", "_start": "0", "_end": "2"}
    params.update(extra)
    return params


async def test_explicit_library_scopes_index_and_returns_only_authorized_rows(
        tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    world = World(allowed=(1, 2))
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        sidecar.hit("song", "s2", library=2)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/api/song", params=native_params(library_id="1"))

        assert response.status_code == 200
        rows = response.json()
        assert [row["id"] for row in rows] == ["s1"]
        assert rows[0]["musicFolderId"] == "1"

        search = sidecar.frames_for("/v1/search")[0]
        assert search.json["libraries"] == ["1"]
        assert search.json["kinds"] == ["song"]
        rank_frames = sidecar.frames_for("/v1/rank")
        if rank_frames:
            # Only the candidate verified inside the explicit library scope may rank.
            assert all(item["hit"] == 0 for item in rank_frames[-1].json["accepted"])
        # A cross-library candidate never becomes an online read.
        assert upstream.id_batches
        for kind, ids in upstream.id_batches:
            assert kind == "song"
            assert ids == ("s1",)
        query_frames = [frame for frame in sidecar.frames
                        if frame.target in {"/v1/acquire", "/v1/search", "/v1/rank"}]
        assert_no_caller_data(query_frames, "Bearer caller-A",
                             "session=caller-secret", "s1")
        assert_transport_discipline(sidecar.frames)


async def test_offset_64_bypasses_before_any_rpc(tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    upstream = Upstream(World())
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/api/song", params=native_params(
                library_id="1", _start="64", _end="84"))
        assert response.status_code == 200
        assert sidecar.frames == []
        assert upstream.baseline_reads[-1][0] == "song"
        assert [row["id"] for row in response.json()] == ["baseline-song"]


async def test_candidate_probe_is_65_rows(tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    upstream = Upstream(World())
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            await client.get("/api/song", params=native_params(
                library_id="1", _start="0", _end="100"))
        assert sidecar.frames_for("/v1/search")[0].json["limit"] == 65


@pytest.mark.parametrize("status", [401, 403])
async def test_upstream_auth_terminal_status_is_preserved(tmp_path, monkeypatch, status):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    world = World()
    world.native_status = status
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/api/song", params=native_params(library_id="1"))
        assert response.status_code == status


async def test_explicit_sort_keeps_upstream_order(tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    upstream = Upstream(World())
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s9", library=1)
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/api/song", params=native_params(
                library_id="1", _sort="title", _order="DESC", _start="0", _end="5"))
        assert [row["id"] for row in response.json()] == ["s9", "s1"]


async def test_user_private_fields_come_from_the_online_row(tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    world = World()
    world.rows["song"][0].update(playCount=99, userRating=1, starred="2025-05-05T00:00:00Z",
                                 extension={"caller": "A"})
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/api/song", params=native_params(library_id="1"))
        row = response.json()[0]
        assert row["playCount"] == 99
        assert row["userRating"] == 1
        assert row["starred"] == "2025-05-05T00:00:00Z"
        assert row["extension"] == {"caller": "A"}


async def test_singular_filter_is_mirrored_for_0642_expansion(tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    upstream = Upstream(World())
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/api/song", params=native_params(
                filter=json.dumps({"library_id": 1})))
        assert response.status_code == 200
        assert sidecar.frames_for("/v1/search")[0].json["libraries"] == ["1"]
        params = upstream.calls[-1].url.params
        assert json.loads(params.get("filter")) == {"library_id": 1}


async def test_empty_complete_without_explicit_library_probes_keepalive(tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    world = World()
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as sidecar:
        async with edge_client(tmp_path, sidecar, upstream,
                               m3_library_ids=frozenset({1, 2})) as (client, _app):
            response = await client.get("/api/song", params=native_params())
        assert response.status_code == 200
        assert response.json() == []
        assert world.keepalives == 1
        assert upstream.baseline_reads == []


async def test_empty_complete_with_explicit_library_falls_back(tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    world = World()
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as sidecar:
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/api/song", params=native_params(library_id="1"))
        assert response.status_code == 200
        assert world.keepalives == 0
        assert upstream.baseline_reads[-1][0] == "song"
        assert [row["id"] for row in response.json()] == ["baseline-song"]


async def test_implicit_scope_still_sends_a_non_empty_published_scope(tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    upstream = Upstream(World())
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream,
                               m3_library_ids=frozenset({1, 2})) as (client, _app):
            response = await client.get("/api/song", params=native_params())
        assert [row["id"] for row in response.json()] == ["s1"]
        libraries = sidecar.frames_for("/v1/search")[0].json["libraries"]
        assert libraries and all(value.isdigit() for value in libraries)


async def test_id_batches_never_exceed_64(tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    upstream = Upstream(World())
    with FakeSidecar(tmp_path) as sidecar:
        for index in range(70):
            sidecar.hit("song", f"x{index}", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            await client.get("/api/song", params=native_params(library_id="1"))
        assert upstream.id_batches
        assert all(len(ids) <= 64 for _kind, ids in upstream.id_batches)


async def test_changed_final_batch_drops_the_whole_enhancement(tmp_path, monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    upstream = Upstream(World())

    def changed(kind, rows):
        return [{**row, "artistId": "ar-other",
                 "artists": [{"id": "ar-other", "role": "main"}],
                 "albumId": "a-changed"} for row in rows]

    upstream.second_batch = changed
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1, role="main", relation="ar1",
                    related={"kind": "artist", "id": "ar1"})
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/api/song", params=native_params(library_id="1"))
        assert len(upstream.id_batches) >= 2, "a final batch proof must re-read"
        assert [row["id"] for row in response.json()] == ["baseline-song"]
        assert "s1" not in [row["id"] for row in response.json()]
