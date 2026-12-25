"""Native must not publish a short prefix as an exhausted catalog."""

import pytest

from tests.m4.edge.edge_uds import FakeSidecar, assert_transport_discipline
from tests.m4.edge.edge_world import Upstream, World, edge_client, song_row


@pytest.mark.parametrize("cut", [[], ["soft"], ["forms"], ["quota"], ["soft", "quota"], ["hard"]])
async def test_native_sparse_catalog(tmp_path, monkeypatch, cut):
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    ids = ["literal", "bound", "late"]
    upstream = Upstream(World(rows={"song": [song_row(i) for i in ids]}))
    observed = []
    with FakeSidecar(tmp_path) as peer:
        for ident, lane, mask in zip(ids, ["literal", "work_kb", "longtail"], [1, 32, 16]):
            peer.hit("song", ident, lane=lane)
            peer.hits[-1]["mask"] = mask

        def search(frame):
            return {
                "v": 1, "rid": frame.rid, "gen": "gen-1", "rev": 1, "seq": 1,
                "hits": peer.hits[:-1] if cut else peer.hits, "cut": cut,
            }

        peer.reply("/v1/search", search)
        async with edge_client(tmp_path, peer, upstream, m3_library_ids=frozenset({1})) as (
            client, app,
        ):
            reader = app.state.m4_backend
            original = reader.search_candidates

            def capture(*args, **kwargs):
                result = original(*args, **kwargs)
                if result.generation_id:
                    snap = reader.snapshot(result)
                    observed.append((snap.cut, result.truncated, result.stop_reason))
                return result

            monkeypatch.setattr(reader, "search_candidates", capture)
            params = {"title": "drizzle", "_start": "0", "_end": "100"}
            response = await client.get("/api/song", params=params)
            assert not reader.pending

        assert_transport_discipline(peer.frames)
        assert len(peer.frames_for("/v1/search")) == len(peer.frames_for("/v1/release")) == 1
        assert response.status_code == 200
        actual = [row["id"] for row in response.json()]
        if cut == ["hard"]:
            assert not observed and not upstream.id_batches
        else:
            assert observed == [(frozenset(cut), bool(cut), "cap" if cut else "complete")]
            # Both online reads are complete even when recall lost the last ID.
            assert upstream.id_batches == [("song", tuple(ids[:-1] if cut else ids))] * 2
            assert len(peer.frames_for("/v1/rank")) == 1
        if cut:
            assert actual == ["baseline-song"]
            assert upstream.baseline_reads == [("song", tuple(params.items()))]
            assert not peer.frames_for("/v1/check")
        else:
            assert actual == ids
            assert not upstream.baseline_reads
            assert response.headers["x-total-count"] == str(len(ids))
            assert response.headers["cache-control"] == "private, no-store"
            assert len(peer.frames_for("/v1/check")) == 1
