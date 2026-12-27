"""Offline Wikidata transport, local pair verification and strict Edge leases."""

import json
from contextlib import closing
from urllib.parse import parse_qs

import httpx
import pytest
from edge_world import make_settings
from test_edge_aliases import StrictSidecar

from app.catalog_models import SearchRequest
from app.m4_edge import TantivySidecarBackend
from app.query_aliases import ForeignAliases, QueryExpander
from scripts.m5 import mine_foreign_aliases as miner


def binding(lookup, name, artist=None):
    row = {"item": {"value": "http://www.wikidata.org/entity/Q1"},
           "lookup": {"value": lookup},
           "name": {"xml:lang": "zh-hant", "value": name}}
    if artist:
        row["artist"] = {"value": artist}
    return row


def test_mining_and_replay(tmp_path):
    parts = tmp_path / "parts"
    parts.mkdir()
    ref = {"kind": "artist", "id": "private-artist"}
    song = dict(key=dict(kind="song", id="private-song"), library=1,
                edges=[dict(to=ref, role="primary")])
    (parts / "a.json").write_text(json.dumps({"rows": [
        dict(song, name="Hotel California"), dict(song, name="Another Song"),
        dict(song, name="First Love"), dict(song, name="Wrong", library=2),
        dict(title="另一首歌", artist="本地歌手"), dict(title="Other", artist="Other Artist")
    ]}))
    (parts / "b.json").write_text(json.dumps([
        dict(key=ref, library=1, name="Eagles"), dict(key=ref, library=2, name="Other Artist")
    ]))
    calls, delays = [], []

    def respond(request):
        assert request.method == "POST" and str(request.url) == miner.wikidata.URL
        assert request.headers["user-agent"] == "offline-test"
        query, = parse_qs(request.content.decode())["query"]
        calls.append(query)
        assert "private-" not in query and "skos:altLabel" in query
        if len(calls) == 1:
            return httpx.Response(429, headers={"Retry-After": "5"})
        if "P175" in query:
            data = [binding("Hotel California", "加州旅館（歌曲）", "Eagles"),
                    binding("Another Song", "另一首歌 (單曲)", "Eagles"),
                    binding("First Love", "初戀", "Eagles"),
                    binding("Wrong", "错误匹配", "Eagles"),
                    binding("Other", "错误匹配", "Eagles"),
                    binding("Absent", "外部曲目", "Eagles")]
        else:
            assert "P434" in query and query.index("Eagles") < query.index("Other Artist")
            data = [binding("Eagles", "老鷹樂隊 (樂隊)"), binding("Absent", "外部歌手")]
        return httpx.Response(200, json={"results": {"bindings": data}})

    root = tmp_path / "cache"
    with httpx.Client(transport=httpx.MockTransport(respond),
                      headers={"User-Agent": "offline-test"}) as client:
        result = miner.mine(parts, miner.cache.PublicRequests(root, client, sleep=delays.append))
    assert len(calls) == 3 and 5 in delays
    assert result == miner.mine(parts, miner.cache.PublicRequests(root))
    assert result["artists"] == {"Eagles": ["老鹰乐队"]}
    assert result["songs"] == {"Hotel California": ["加州旅馆"]}
    assert result["ambiguous_songs"] == {
        alias: [dict(title=title, artist="Eagles", artist_aliases=["老鹰乐队"])]
        for alias, title in [("初恋", "First Love"), ("另一首歌", "Another Song")]
    }
    assert "private-" not in json.dumps(result)
    assert all(b"private-" not in path.read_bytes() for path in root.iterdir())


def test_utf8_batches_and_noise(monkeypatch):
    queries = []
    monkeypatch.setattr(miner.wikidata, "_query", lambda _, q: queries.append(q) or [])
    names = [f"A{i}" + "字" * 250 for i in range(40)]
    assert not list(miner.rows(None, names))
    assert len(queries) > 1 and all(len(q.encode()) <= 16384 for q in queries)
    assert all(any(name in q for q in queries) for name in names)
    assert not any(map(miner.clean, ["歌曲", "樂隊", "A心", "未名（电影）"]))


@pytest.mark.parametrize("term,target,kind", [
    ("加州旅馆", "Hotel California", "song"), ("Bohemian Rhapsody", "波西米亚狂想曲", "song"),
    ("老鷹樂隊", "Eagles", "artist"), ("Eagles", "老鹰乐队", "artist"),
    ("中岛美雪", "中島みゆき", "artist"), ("江南风格", "강남스타일", "song"),
    ("初恋 宇多田光", "First Love 宇多田ヒカル", "song"),
    ("青鳥 生物股長", "ブルーバード いきものがかり", "song"),
    ("宇多田光 初戀", "First Love 宇多田ヒカル", "song"),
])
def test_foreign_plan(term, target, kind):
    expander = QueryExpander(None, None, None)
    assert (target, kind) in expander.plan(term, [kind])
    assert not expander.plan(term, ["album"])
    assert not expander.plan("青鸟 宇多田光", ["song"])


def test_optional_hot_reload(tmp_path):
    path = tmp_path / "foreign.json"
    expander = QueryExpander(None, None, None)
    expander.foreign = ForeignAliases(path)
    assert not expander.plan("新译名", ["song"])
    assert expander.plan("四海一家", ["song"])
    path.write_text(json.dumps({"songs": {"New": ["新译名"]}}))
    assert expander.plan("新译名", ["song"]) == [("New", "song")]
    path.write_text("{")
    assert expander.plan("新译名", ["song"]) == [("New", "song")]
    path.unlink()
    assert not expander.plan("新译名", ["song"])


@pytest.mark.parametrize("term,extra", [
    ("初恋", "First Love"), ("青鸟", "ブルーバード"), ("普通查询", None),
])
def test_native_first_and_rpc_count(tmp_path, term, extra):
    with StrictSidecar(tmp_path, term) as peer, closing(
        TantivySidecarBackend(make_settings(tmp_path, peer))
    ) as backend:
        peer.add(term, "native")
        if extra:
            peer.add(extra, "foreign")
        result = backend.search_candidates(SearchRequest(term, (1,)))
        expected = ["native", "foreign"] if extra else ["native"]
        assert [h.entity_id for h in result.hits] == expected
        ranked = backend.rank(result, [(i, (0,), False) for i in reversed(range(len(expected)))])
        assert [r.upstream_id for r in ranked.ids] == expected
        backend.release(result)
        assert list(peer.used.values()) == ([extra, term] if extra else [term])
        peer.assert_closed()


def test_same_title_different_artists_share_long_alias(tmp_path, monkeypatch):
    alias = "共享长译名"
    singers = {"Singer A": "歌手甲", "Singer B": "歌手乙"}
    (tmp_path / "parts.json").write_text(json.dumps([
        dict(title="Same Song", artist=artist) for artist in singers
    ]))

    def query(source, sparql):
        if "P175" in sparql:
            return [binding("Same Song", alias, artist) for artist in singers]
        return [binding(artist, name) for artist, name in singers.items()]

    monkeypatch.setattr(miner.wikidata, "_query", query)
    result = miner.mine(tmp_path, None)
    assert result["songs"] == {}
    assert result["ambiguous_songs"] == {
        alias: [dict(title="Same Song", artist=artist, artist_aliases=[name])
                for artist, name in singers.items()]
    }

    path = tmp_path / "foreign.json"
    path.write_text(json.dumps(result))
    expander = QueryExpander(None, None, None)
    expander.foreign = ForeignAliases(path)
    for artist, name in singers.items():
        assert expander.plan(f"{alias} {name}", ["song"]) == [(f"Same Song {artist}", "song")]
