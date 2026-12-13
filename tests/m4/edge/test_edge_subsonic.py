"""Locked T-17 Subsonic entry tests: scope authority, formats and stock limits.

The real Subsonic dispatch runs with the sidecar as candidate reader and the
mock Navidrome as the online verifier. Frozen behaviour::

    * ``getMusicFolders`` is always the first hop; an empty result never queries
      the sidecar and renders an empty successful envelope.
    * one ``/v1/acquire`` fixes one lease; one ``/v1/search`` asks for the three
      candidate kinds at once with the caller's allowed library IDs.
    * JSON/XML, GET/POST and ``.view``/bare paths all reach the same flow.
    * a strict subset (``musicFolderId``) without a batch capability leaves
      ``search2``/``search3`` untouched and turns the legacy ``search`` into a
      controlled protocol error.
    * stock verification is bounded to 24 online object reads.
    * a final authorization change, an invalid/stale/epoch-drifted
      ``/v1/check`` or a tombstone drops the whole enhancement: no partial page
      and no AI enqueue.
"""

import importlib
import json

import pytest
from edge_uds import FakeSidecar, assert_transport_discipline
from edge_world import Upstream, World, edge_client


def edge():
    return importlib.import_module("app.m4_edge")


def params(**extra):
    values = {"u": "caller", "t": "token", "s": "salt", "c": "client",
              "v": "1.16.1", "f": "json", "query": "晴天"}
    values.update(extra)
    return values


def body_of(response):
    assert response.status_code == 200
    return response.json()["subsonic-response"]


def watch_enqueue(monkeypatch):
    from app.subsonic_runtime import Runtime

    calls = []
    monkeypatch.setattr(Runtime, "enqueue", lambda self, event: calls.append(event))
    return calls


def prepare(monkeypatch):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")


async def test_search3_acquires_three_kinds_and_returns_authorized_rows(
        tmp_path, monkeypatch):
    prepare(monkeypatch)
    world = World(allowed=(1,))
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        sidecar.hit("album", "a1", library=1)
        sidecar.hit("artist", "ar1", library=1)
        sidecar.hit("song", "s2", library=2)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/rest/search3.view", params=params())

        root = body_of(response)
        assert root["status"] == "ok"
        groups = root["searchResult3"]
        assert [row["id"] for row in groups["song"]] == ["s1"]
        assert [row["id"] for row in groups["album"]] == ["a1"]
        assert [row["id"] for row in groups["artist"]] == ["ar1"]
        assert groups["song"][0]["starred"] == "2024-01-02T03:04:05Z"
        assert groups["song"][0]["userRating"] == 5
        assert groups["song"][0]["playCount"] == 7

        assert len(sidecar.frames_for("/v1/acquire")) == 1
        searches = sidecar.frames_for("/v1/search")
        assert len(searches) == 1
        assert set(searches[0].json["kinds"]) == {"song", "album", "artist"}
        assert searches[0].json["libraries"] == ["1"]
        assert len(sidecar.frames_for("/v1/rank")) <= 1
        assert upstream.calls[0].url.path.endswith("getMusicFolders.view"), \
            "authorization is the first hop"
        assert_transport_discipline(sidecar.frames)


async def test_empty_music_folders_never_query_the_sidecar(tmp_path, monkeypatch):
    prepare(monkeypatch)
    world = World()
    world.folder_plan = [()]
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/rest/search3", params=params())
        root = body_of(response)
        assert root["status"] == "ok"
        assert sidecar.frames == []
        assert upstream.object_reads == []


@pytest.mark.parametrize("fmt", ["json", "xml"])
@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("suffix", ["", ".view"])
async def test_formats_methods_and_paths_share_one_flow(tmp_path, monkeypatch,
                                                        fmt, method, suffix):
    prepare(monkeypatch)
    upstream = Upstream(World())
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            values = params(f=fmt, songCount="5", albumCount="0", artistCount="0")
            path = f"/rest/search3{suffix}"
            if method == "GET":
                response = await client.get(path, params=values)
            else:
                response = await client.post(path, data=values)
        assert response.status_code == 200
        assert b"s1" in response.content
        assert sidecar.frames_for("/v1/search")


@pytest.mark.parametrize("op", ["search2", "search3"])
async def test_strict_subset_without_batch_is_bypassed(tmp_path, monkeypatch, op):
    prepare(monkeypatch)
    world = World(allowed=(1, 2))
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get(f"/rest/{op}", params=params(musicFolderId="1"))
        assert response.status_code == 200
        assert sidecar.frames == []
        assert upstream.baseline_reads[-1][0] == op
        assert "baseline-song" in response.text


async def test_strict_subset_turns_legacy_search_into_a_controlled_error(
        tmp_path, monkeypatch):
    prepare(monkeypatch)
    world = World(allowed=(1, 2))
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/rest/search", params=params(
                musicFolderId="1", any="晴天"))
        root = body_of(response)
        assert root["status"] == "failed"
        assert root["error"]["code"] == 0
        assert sidecar.frames == []


async def test_stock_object_reads_are_capped_at_24(tmp_path, monkeypatch):
    prepare(monkeypatch)
    upstream = Upstream(World())
    with FakeSidecar(tmp_path) as sidecar:
        for index in range(30):
            sidecar.hit("song", f"x{index}", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/rest/search3", params=params(
                songCount="20", albumCount="0", artistCount="0"))
        assert len(upstream.object_reads) <= 24
        assert len(body_of(response)["searchResult3"]["song"]) <= 20


async def test_final_authorization_change_drops_the_enhancement(tmp_path, monkeypatch):
    prepare(monkeypatch)
    calls = watch_enqueue(monkeypatch)
    world = World(allowed=(1,))
    world.folder_plan = [(1,), (2,)]
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/rest/search3", params=params())
        root = body_of(response)
        text = json.dumps(root, ensure_ascii=False)
        if root["status"] == "ok":
            assert "s1" not in text, "a revoked request leaked a partial page"
            assert "baseline-song" in text, "the untouched baseline page is the only ok"
        else:
            assert root["error"]["code"] == 0
            assert "searchResult3" not in root
        assert calls == [], "AI must never enqueue after a failed commit"


@pytest.mark.parametrize("check", ["invalid", "stale", "epoch"])
async def test_invalid_check_reply_drops_the_enhancement(tmp_path, monkeypatch, check):
    prepare(monkeypatch)
    calls = watch_enqueue(monkeypatch)
    upstream = Upstream(World())
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)

        def reply(frame):
            base = {"v": 1, "rid": frame.rid, "valid": True, "epoch": 1}
            if check == "invalid":
                return {**base, "valid": False}
            if check == "epoch":
                return {**base, "epoch": 9}
            return {"v": 1, "rid": frame.rid, "error": "stale"}

        if check == "stale":
            sidecar.reply("/v1/check", reply, status=409)
        else:
            sidecar.reply("/v1/check", reply)
        async with edge_client(tmp_path, sidecar, upstream) as (client, _app):
            response = await client.get("/rest/search3", params=params())
        root = body_of(response)
        text = json.dumps(root, ensure_ascii=False)
        assert sidecar.frames_for("/v1/check"), "the commit guard must call /v1/check"
        if root["status"] == "ok":
            assert "s1" not in text
            assert "baseline-song" in text
        else:
            assert root["error"]["code"] == 0
        assert calls == []
