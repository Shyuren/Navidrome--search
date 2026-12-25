"""WAN search pagination through the real proxy with isolated UDS and HTTP peers."""

from xml.etree import ElementTree as ET

import httpx
import pytest

from tests.m4.edge.edge_uds import FakeSidecar
from tests.m4.edge.edge_world import CREDS, NAMESPACE, Upstream, World, edge_client, song_row


def rank_accepted(peer):
    peer.reply("/v1/rank", lambda frame: {
        "v": 1, "rid": frame.rid, "folded": [],
        "order": [row["hit"] for row in frame.json["accepted"]],
    })


@pytest.fixture(autouse=True)
def wan(monkeypatch):
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    monkeypatch.setenv("M3_DEPLOYMENT_PROFILE", "wan")


@pytest.mark.parametrize("op", ["search2", "search3"])
@pytest.mark.parametrize("count,offset,total", [
    (24, 0, 70), (25, 0, 70), (20, 5, 70), (50, 0, 70), (100, 0, 58),
    (20, 42, 70), (20, 40, 70), (50, 50, 58),
])
async def test_pages(tmp_path, op, count, offset, total):
    ids = [f"s{i}" for i in range(total)]
    upstream = Upstream(World(rows={"song": [song_row(i) for i in ids]}))
    with FakeSidecar(tmp_path) as peer:
        for ident in ids:
            peer.hit("song", ident)
        peer.hit("artist", "ar1").hit("album", "a1").hit("song", "private", library=2)
        rank_accepted(peer)
        if count == 100:
            peer.reply("/v1/search", lambda frame: {
                "v": 1, "rid": frame.rid, "gen": "gen-1", "rev": 1,
                "seq": 1, "hits": peer.hits, "cut": ["soft", "forms"],
            })
        async with edge_client(tmp_path, peer, upstream, search_enhancement_timeout_seconds=5) as (client, _):
            response = await client.get("/rest/" + op, params={
                **CREDS, "query": "晴天", "f": "json", "songCount": count,
                "songOffset": offset, "artistCount": 100, "albumCount": 100,
            })
        assert not upstream.baseline_reads
        assert len(upstream.object_reads) == min(total, offset + count + 2, 62) + 2
        group = response.json()["subsonic-response"]["searchResult" + op[-1]]
        assert [r["id"] for r in group["song"]] == ids[offset:offset + count]
        assert [r["id"] for r in group["album"]] == ["a1"]
        assert [r["id"] for r in group["artist"]] == ["ar1"]
        assert len(upstream.object_reads) <= 64
        assert ("song", "private") not in upstream.object_reads
        assert "no-store" in response.headers["cache-control"]


@pytest.mark.parametrize("op", ["search2", "search3"])
@pytest.mark.parametrize("mode", ["get", "empty", "form"])
async def test_xml(tmp_path, op, mode):
    upstream = Upstream()
    with FakeSidecar(tmp_path) as peer:
        peer.hit("song", "s1").hit("album", "a1").hit("artist", "ar1")
        async with edge_client(tmp_path, peer, upstream, search_enhancement_timeout_seconds=5) as (client, _):
            params = {**CREDS, "query": "晴天", "musicFolderId": "1", "f": "xml"}
            path = "/rest/" + op + ".view"
            if mode == "get":
                response = await client.get(path, params=params)
            elif mode == "form":
                response = await client.post(path, data=params)
            else:
                response = await client.post(path, params=params)
        assert not upstream.baseline_reads
        ns = "{" + NAMESPACE + "}"
        root = ET.fromstring(response.content)
        group = root.find(ns + "searchResult" + op[-1])
        assert [(node.tag, node.get("id")) for node in group] == [
            (ns + "artist", "ar1"), (ns + "album", "a1"), (ns + "song", "s1"),
        ]
        assert group[2].get("isDir") == "false"
        if op == "search2":
            assert group[1].get("isDir") == "true" and group[1].get("title")
        else:
            assert group[1].get("name")


@pytest.mark.parametrize("case", ["dense", "quota", "proof", "timeout", "denied", "folder", "bad"])
async def test_fail_closed(tmp_path, case):
    ids = [f"s{i}" for i in range(101 if case == "dense" else 28)]
    rows = [song_row(i) for i in ids]
    if case == "proof":
        for row in rows[:4]:
            row.pop("musicFolderId")
    upstream = Upstream(World(rows={"song": rows}))

    def transport(request):
        if request.url.path.endswith("getSong.view") and request.url.params.get("id") == "s2":
            if case == "timeout":
                raise httpx.ReadTimeout("isolated")
            if case == "denied":
                return httpx.Response(403, content=b"denied")
        return upstream(request)

    with FakeSidecar(tmp_path) as peer:
        for ident in ids:
            peer.hit("song", ident)
        rank_accepted(peer)
        if case == "quota":
            peer.reply("/v1/search", lambda frame: {
                "v": 1, "rid": frame.rid, "gen": "gen-1", "rev": 1,
                "seq": 1, "hits": peer.hits, "cut": ["quota"],
            })
        params = {**CREDS, "query": "晴天", "f": "json", "songOffset": 5,
                  "songCount": 100 if case == "dense" else 20,
                  "musicFolderId": 2 if case == "folder" else 1}
        if case == "bad":
            params["songOffset"] = -1
        async with edge_client(tmp_path, peer, transport, search_enhancement_timeout_seconds=5) as (client, _):
            response = await client.post("/rest/search3", params=params)
        if case in {"folder", "bad", "denied"}:
            assert not upstream.baseline_reads
            if case == "folder":
                assert response.json()["subsonic-response"]["error"]["code"] == 70
            else:
                assert response.status_code == (400 if case == "bad" else 403)
            return
        if case == "proof":
            assert not upstream.baseline_reads
            root = response.json()["subsonic-response"]
            assert root["status"] == "failed" and root["error"]["code"] == 0
            assert "searchResult3" not in root
            (rank,) = peer.frames_for("/v1/rank")
            assert [r["hit"] for r in rank.json["accepted"]] == list(range(4, 27))
            return
        assert len(upstream.baseline_reads) == 1
        assert upstream.calls[-1].method == "POST"
        assert dict(upstream.calls[-1].url.params) == {k: str(v) for k, v in params.items()}
        group = response.json()["subsonic-response"]["searchResult3"]
        assert [r["id"] for r in group["song"]] == ["baseline-song"]
        if case in {"dense", "quota"}:
            assert not upstream.object_reads
        else:
            assert 0 < len(upstream.object_reads) < 27


@pytest.mark.parametrize("headers,body", [
    ({}, b"query=ignored"),
    ({"content-type": "application/json"}, b""),
    ({"content-type": "application/x-www-form-urlencoded-bad"}, b"query=ignored"),
    ({"content-encoding": "gzip"}, b""),
    ({"content-encoding": "gzip", "content-type": "application/x-www-form-urlencoded"}, b"x"),
])
async def test_unsupported_post(tmp_path, headers, body):
    upstream = Upstream()
    with FakeSidecar(tmp_path) as peer:
        async with edge_client(tmp_path, peer, upstream) as (client, _):
            await client.post("/rest/search2", params={**CREDS, "query": "晴天", "f": "json"},
                              headers=headers, content=body)
        assert not upstream.folder_reads and not upstream.object_reads
        assert len(upstream.baseline_reads) == 1
        assert upstream.calls[-1].content == body
