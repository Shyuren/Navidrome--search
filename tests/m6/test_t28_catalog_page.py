"""Mixed quota recovery must be feasible even before taking new leases."""

import pytest

from tests.m4.edge.edge_uds import FakeSidecar
from tests.m4.edge.edge_world import CREDS, Upstream, World, album_row, edge_client, song_row
from tests.m6.test_client_edge import rank_accepted


@pytest.mark.parametrize('offset,count,reads,searches', [
    (0, 24, 64, 3), (0, 25, 0, 1), (1, 24, 0, 1), (0, 100, 0, 1),
])
async def test_mixed_lower_bound(tmp_path, monkeypatch, offset, count, reads, searches):
    monkeypatch.setenv('M3_STOCK_VERIFIED_VERSION', '0.64.2')
    monkeypatch.setenv('M3_DEPLOYMENT_PROFILE', 'wan')
    songs = [f's{i}' for i in range(26)]
    albums = [f'a{i}' for i in range(40)]
    upstream = Upstream(World(rows={
        'song': [song_row(i) for i in songs],
        'album': [album_row(i) for i in albums],
    }))
    with FakeSidecar(tmp_path) as peer:
        for kind, ids in [('song', songs), ('album', albums)]:
            for ident in ids:
                peer.hit(kind, ident)
        rank_accepted(peer)

        def search(frame):
            kinds = frame.json['kinds']
            return {
                'v': 1, 'rid': frame.rid, 'gen': 'gen-1', 'rev': 1, 'seq': 1,
                'hits': [h for h in peer.hits if h['key']['kind'] in kinds],
                'cut': ['quota'] if len(kinds) == 3 else [],
            }

        peer.reply('/v1/search', search)
        async with edge_client(tmp_path, peer, upstream, search_enhancement_timeout_seconds=5) as (client, _):
            response = await client.get('/rest/search3', params={
                **CREDS, 'query': 'ライダー', 'f': 'json', 'songCount': count,
                'songOffset': offset, 'albumCount': 100, 'artistCount': 100,
            })
        assert len(peer.frames_for('/v1/search')) == searches
        assert len(upstream.object_reads) == reads
        assert len(upstream.baseline_reads) == int(not reads)
        if reads:
            group = response.json()['subsonic-response']['searchResult3']
            assert [row['id'] for row in group['song']] == songs[:count]
            assert [row['id'] for row in group['album']] == albums
