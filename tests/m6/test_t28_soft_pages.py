"""Compare complete ordered groups through the Edge with isolated HTTP and UDS peers."""

from xml.etree import ElementTree as ET

import pytest

from tests.m4.edge import edge_world
from tests.m4.edge.edge_uds import FakeSidecar
from tests.m4.edge.edge_world import CREDS, NAMESPACE, Upstream, World, edge_client, song_row


@pytest.mark.parametrize("op", ["search2", "search3"])
@pytest.mark.parametrize("album", ["a9", "a1"])
async def test_authorized_groups_match_across_formats_and_pages(tmp_path, monkeypatch, op, album):
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    monkeypatch.setenv("M3_DEPLOYMENT_PROFILE", "wan")
    songs = [f"s{n}" for n in range(34)]
    upstream = Upstream(World(rows={"song": [song_row(s, album_id=album) for s in songs]}))
    nested = []
    if album == "a1":
        serialize = edge_world.serialize

        def album_response(group, fmt):
            if "album" in group and "song" in group:
                from app.subsonic_codec import serialize as encode

                assert [row["id"] for row in group["song"]] == songs
                group = {"album": {**group["album"], "song": group["song"]}}
                nested.append(fmt)
                return encode(edge_world.meta(), group, fmt, {"album": "AlbumID3", "song": "song"})
            return serialize(group, fmt)

        monkeypatch.setattr(edge_world, "serialize", album_response)
    with FakeSidecar(tmp_path) as peer:
        peer.hit("artist", "ar1").hit("song", "private", library=2).hit("album", "a1")
        for song in songs:
            peer.hit("song", song)
        peer.reply("/v1/rank", lambda frame: {
            "v": 1, "rid": frame.rid, "folded": [],
            "order": [row["hit"] for row in frame.json["accepted"]],
        })
        async with edge_client(tmp_path, peer, upstream, search_enhancement_timeout_seconds=5) as (client, _):
            for count, offset in [(100, 0), (25, 0), (20, 5), (20, 20), (50, 0)]:
                expected = {"artist": ["ar1"], "album": ["a1"], "song": songs[offset:offset + count]}
                for fmt in ("json", "xml"):
                    response = await client.get("/rest/" + op, params={
                        **CREDS, "query": "晴天", "f": fmt, "songCount": count,
                        "songOffset": offset, "artistCount": 10, "albumCount": 10,
                    })
                    assert response.status_code == 200
                    assert "no-store" in response.headers["cache-control"]
                    group = "searchResult" + op[-1]
                    if fmt == "json":
                        items = response.json()["subsonic-response"][group]
                        assert {k: [r["id"] for r in items[k]] for k in expected} == expected
                    else:
                        ns = "{" + NAMESPACE + "}"
                        nodes = ET.fromstring(response.content).find(ns + group)
                        assert nodes is not None
                        assert [(n.tag, n.get("id")) for n in nodes] == [
                            (ns + kind, value) for kind, values in expected.items() for value in values
                        ]
        assert not upstream.baseline_reads
        assert len(peer.frames_for("/v1/rank")) == 10
        assert ("song", "private") not in upstream.object_reads
        if album == "a1":
            assert "xml" in nested
