"""A shared quota is insufficient proof of exhaustion for sparse groups."""

import pytest

from tests.m4.edge.edge_uds import FakeSidecar
from tests.m4.edge.edge_world import CREDS, Upstream, World, album_row, edge_client, song_row
from tests.m6.test_client_edge import rank_accepted


@pytest.mark.parametrize("case", ["complete", "still_cut", "dense", "drift", "missing"])
async def test_mixed_quota(tmp_path, monkeypatch, case):
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    monkeypatch.setenv("M3_DEPLOYMENT_PROFILE", "wan")
    ids = [f"s{i}" for i in range(64 if case == "dense" else 32)]
    upstream = Upstream(World(rows={
        "song": [song_row(i) for i in ids], "album": [album_row("a1")],
    }))
    with FakeSidecar(tmp_path) as peer:
        for ident in ids:
            peer.hit("song", ident)
        peer.hit("album", "a1")
        rank_accepted(peer)

        def search(frame):
            kinds = frame.json["kinds"]
            mixed = "song" in kinds and "album" in kinds
            hits = [hit for hit in peer.hits if hit["key"]["kind"] in kinds]
            if case == "missing" and kinds == ["song"]:
                hits = hits[1:]
            if mixed:
                hits = hits[:28] + hits[-1:]
            return {
                "v": 1, "rid": frame.rid, "gen": "gen-1", "rev": 1,
                "seq": 2 if case == "drift" and not mixed else 1, "hits": hits,
                "cut": ["quota"] if mixed or case == "still_cut" else [],
            }

        peer.reply("/v1/search", search)
        async with edge_client(tmp_path, peer, upstream, search_enhancement_timeout_seconds=5) as (client, _):
            response = await client.get("/rest/search3", params={
                **CREDS, "query": "musical", "f": "json", "songCount": 100,
                "albumCount": 100, "artistCount": 100,
            })
        if case != "complete":
            assert len(upstream.baseline_reads) == 1
            assert not upstream.object_reads
            return
        assert not upstream.baseline_reads
        group = response.json()["subsonic-response"]["searchResult3"]
        assert [v["id"] for v in group["song"]] == ids
        assert [v["id"] for v in group["album"]] == ["a1"]
        assert len(upstream.object_reads) == 33
        assert len(peer.frames_for("/v1/check")) == 2
