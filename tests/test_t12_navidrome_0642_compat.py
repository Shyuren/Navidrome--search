"""Navidrome 0.64.2 native wire contracts."""

import json

import httpx
import pytest

from app.catalog_build import CatalogBuilder
from app.catalog_delta import apply_delta, scan_delta
from app.config import Settings
from app.sync_sources import NavidromeApiSyncSource, role_edges, song_projection
from tests.test_m3_delta_api import NEW, STAMP, Api, Clock, song
from tests.test_m3_delta_db import ids
from tests.test_t06_native_ids import ids_client, response, rows

GENRES = [{"id": "4H0KjnlS2ob9nKLL0zHOqB", "name": "Pop"}, {"name": "Mandopop"}]


@pytest.mark.parametrize(("genres", "expected"), [
    (GENRES, ("Pop", "Mandopop")),
    ([*GENRES, {"name": " Pop "}], ("Pop", "Mandopop")),
    ("Rock", ("Rock",)), ([" Rock ", "Rock"], ("Rock",)), (None, ("Jazz",)),
])
def test_genres(genres, expected):
    row = song(1, genres=genres, genre="Jazz", participants={"artist": [{"id": "x"}]})
    assert song_projection(row).genres == expected
    assert not role_edges(row, "song")
    assert song_projection(song(0, genres=None)).genres == ()


@pytest.mark.parametrize("genres", [
    [{}], [{"name": " "}], [{"name": 1}], [{"name": ["Pop"]}],
    [{"name": "a", "id": 7}], [{"name": "a", "id": " "}],
    [{"name": "a", "id": "a"*256}], [{"name": "a", "path": "x"}],
    [{"name": "a"*256}], ["a"]*33, ["a", *GENRES], [*GENRES, "a"],
    {"name": "a"}, [["a"]], [None],
])
def test_invalid_genres(genres):
    with pytest.raises(ValueError):
        song_projection(song(1, genres=genres))


async def test_full_and_delta(tmp_path):
    clock = Clock()
    api = Api([song(0, STAMP, genres=GENRES, title="晴天")], clock)
    settings = Settings(navidrome_url="http://delta.test", navidrome_user="indexer",
                        navidrome_password="fixture", index_db_path=str(tmp_path / "index.db"))
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as client:
        builder = CatalogBuilder(settings, client=client)
        manifest = await builder.build()
        backend = builder.backend
        assert manifest.verified and ids(backend, "晴天") == {"s00000"}
        assert [p[3] for p in api.pages] == ["created_at"] * 3
        with backend.read_lease() as lease:
            raw = lease.connection.execute(
                "SELECT genres FROM catalog_entity WHERE kind='song'").fetchone()[0]
            assert json.loads(raw) == ["Pop", "Mandopop"]
        cp = backend.delta_checkpoint()
        api.rows = [song(0, NEW, genres=GENRES[::-1], title="晴空轨迹")]
        delta = await scan_delta(builder.source, cp, 60, clock=clock, sleep=clock.sleep)
        assert delta.complete and delta.upserts[0].genres == ("Mandopop", "Pop")
        apply_delta(backend, delta, cp["generation"])
        assert ids(backend, "晴空轨迹") == {"s00000"}


@pytest.mark.parametrize("failure", [None, "created", "both"])
async def test_deep_sort_and_coverage(failure):
    calls = []
    kinds = ("song", "album", "artist")

    def handler(request):
        params = request.url.params
        kind = request.url.path.split("/")[-1]
        sort, start = params.get("_sort"), int(params["_start"])
        calls.append((kind, sort, start))
        assert params["_order"] == "ASC"
        if start >= 100000 and (sort == "created_at" and failure or
                                sort == "id" and failure == "both"):
            return httpx.Response(500, json={"error": "ambiguous column name: id"})
        order = "abcd" if sort == "id" else "cdab"
        page = [{"id": key, "createdAt": str("cdab".index(key)), "genres": GENRES,
                 "name": key, "title": key} for key in order[start//50000:][:2]]
        return httpx.Response(200, json=page, headers={"X-Total-Count": "4"})

    class ScaledSource(NavidromeApiSyncSource):
        # Represent each 50k-row span with one fixture row on the wire.
        async def _page(self, client, start, sort, kind="song"):
            return await super()._page(client, start * 50000, sort, kind)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        source = ScaledSource("http://fixture", "user", "fixture", client=client, page_size=2)
        source.authorized_libraries = [1]
        source.token = "token"
        proof = await source.refresh_proof()
        assert proof["counts"] == proof["authoritative_counts"] == dict.fromkeys(kinds, 4)
        batches = [batch async for batch in source.iter_full_batches()]
        assert batches[-1].complete
        for kind in kinds:
            found = [getattr(row, kind + "_id") for batch in batches
                     for row in getattr(batch, kind + "s")]
            assert sorted(found) == list("abcd")
            sorts = ["created_at"] + (["id"] if failure else [])
            if failure == "both":
                sorts.append(None)
            assert [(s, n) for k, s, n in calls if k == kind] == [
                (s, n) for s in sorts for n in (0, 100000)] * 2


@pytest.mark.parametrize("key", ["_filters", "filter", "_filter"])
@pytest.mark.parametrize("start", [0, 64])
async def test_filter_strings(key, start):
    restrictions = {"year": "2024", "starred": "true"}
    envelope = {"title": "qt", **restrictions}
    seen = []

    def upstream(request):
        seen.append(request.url.params)
        return response([rows("song")[0]])

    async with ids_client(upstream) as (client, _, _):
        await client.get("/api/song", params={key: json.dumps(envelope), "_start": start,
                                              "_end": start + 1})
    assert len(seen) == 1
    for name in {key, "_filters"}:
        assert json.loads(seen[0][name]) == (envelope if start else restrictions)


async def test_text_only_alias_on_fallback():
    seen = []

    def upstream(request):
        seen.append(request.url.params)
        return response([])

    async with ids_client(upstream) as (client, _, _):
        await client.get("/api/song", params={"filter": '{"title":"qt"}', "_start": 64, "_end": 65})
    assert json.loads(seen[0]["_filters"]) == {"title": "qt"}


async def test_resume_checks_boundary_and_keeps_id_order():
    calls = []
    data = [{"id": "a", "createdAt": "2"}, {"id": "b", "createdAt": "1"}]

    def handler(request):
        params = request.url.params
        start = int(params["_start"])
        calls.append((params["_sort"], start))
        return httpx.Response(200, json=data[start:start+1], headers={"X-Total-Count": "2"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        source = NavidromeApiSyncSource("http://fixture", "user", "fixture", client=client,
                                        page_size=1)
        source.token = "token"
        stream = source.iter_full_batches({"kind": "artist", "sort": "id"})
        first = await anext(stream)
        await stream.aclose()
        rest = [batch async for batch in source.iter_full_batches(first.checkpoint)]
        assert rest[-1].complete and rest[0].artists[0].artist_id == "b"
        assert calls == [("id", 0), ("id", 0), ("id", 1)]
        data[0]["name"] = "changed"
        with pytest.raises(ValueError, match="boundary changed"):
            await anext(source.iter_full_batches(first.checkpoint))


@pytest.mark.parametrize("fields", [
    {"genres": None, "genre": ""}, {"genres": None, "genre": "   "},
    {"genre": ""}, {"genre": "   "}, {},
    {"genres": "", "genre": "Jazz"}, {"genres": "   ", "genre": "Jazz"},
])
async def test_no_genre_full_and_delta(tmp_path, fields):
    clock = Clock()
    row = song(0, STAMP, **fields)
    assert song_projection(row).genres == ()
    api = Api([row], clock)
    settings = Settings(navidrome_url="http://delta.test", navidrome_user="indexer",
                        navidrome_password="fixture", index_db_path=str(tmp_path / "index.db"))
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as client:
        builder = CatalogBuilder(settings, client=client)
        manifest = await builder.build()
        assert manifest.verified
        backend = builder.backend
        with backend.read_lease() as lease:
            raw = lease.connection.execute(
                "SELECT genres FROM catalog_entity WHERE kind='song'").fetchone()[0]
            assert json.loads(raw) == []
        cp = backend.delta_checkpoint()
        api.rows = [song(0, NEW, title="晴空轨迹", **fields)]
        delta = await scan_delta(builder.source, cp, 60, clock=clock, sleep=clock.sleep)
        assert delta.complete and delta.upserts[0].genres == ()
        apply_delta(backend, delta, cp["generation"])
        assert ids(backend, "晴空轨迹") == {"s00000"}


@pytest.mark.parametrize("genres", [[{"id": "g1", "name": ""}], [""]])
def test_empty_genre_member_rejected(genres):
    with pytest.raises(ValueError, match="Invalid genre name"):
        song_projection(song(0, genres=genres))


_NANO = ["2024-06-01T12:00:58" + suffix for suffix in (
    "Z", ".1Z", ".5776Z", ".577672687Z", ".577672688Z",
)]


async def _nano_full(rows, size, resume=False):
    async with httpx.AsyncClient(transport=httpx.MockTransport(Api(rows, Clock()))) as client:
        source = NavidromeApiSyncSource("http://fixture", "user", "fixture", client=client,
                                        page_size=size)
        source.token = "token"
        stream = source.iter_full_batches()
        first = await anext(stream)
        if resume:
            await stream.aclose()
            stream = source.iter_full_batches(first.checkpoint)
        return [first] + [batch async for batch in stream]


@pytest.mark.parametrize("size,resume", [(5, False), (3, False), (3, True), (1, False)])
async def test_nano_full_and_resume(size, resume):
    rows = [song(5-i, stamp, createdAt=stamp) for i, stamp in enumerate(_NANO)]
    batches = await _nano_full(rows, size, resume)
    assert [s.song_id for b in batches for s in b.songs] == [row["id"] for row in rows]
    assert batches[-1].checkpoint["updated_at"] == _NANO[-1]


@pytest.mark.parametrize("equivalent", [
    "2024-06-01T12:00:58.577600000+00:00",
    "2024-06-01 20:00:58.5776+08:00",
    "2024-06-01T08:30:58.5776-03:30",
])
async def test_nano_equal_instant_uses_id(equivalent):
    rows = [song(1, createdAt=_NANO[2]), song(2, createdAt=equivalent)]
    await _nano_full(rows, 1)
    with pytest.raises(ValueError, match="ordering"):
        await _nano_full(rows[::-1], 1, True)


@pytest.mark.parametrize("size", [1, 2])
async def test_nano_reject_one_ns_backwards(size):
    with pytest.raises(ValueError, match="ordering"):
        await _nano_full([song(1, createdAt=_NANO[4]), song(2, createdAt=_NANO[3])], size)


@pytest.mark.parametrize("bad", ["invalid", _NANO[4][:-1] + "0Z", "2024-02-30T12:00:58Z",
                                 "2024-06-01T12:00:58+08:60"])
async def test_nano_invalid_timestamp(bad):
    with pytest.raises(ValueError, match="invalid_timestamp"):
        await _nano_full([song(1, createdAt=bad)], 1)


async def test_nano_delta_watermark_and_incremental_cutoff():
    from app.catalog_delta import newest_delta_stamp
    from tests.test_m3_delta_api import scan

    high = "2024-06-01T14:00:58.577672688+02:00"
    stamps = [high, *_NANO[3::-1]]
    assert newest_delta_stamp(_NANO[3], stamps) == high
    clock = Clock()
    api = Api([song(i, stamp) for i, stamp in enumerate(stamps)], clock)
    cp = {"generation": "g1", "revision": "r1", "updated_at": _NANO[3]}
    delta = await scan(api, clock, checkpoint=cp)
    assert delta.complete and delta.watermark["updated_at"] == high
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as client:
        source = NavidromeApiSyncSource("http://fixture", "user", "fixture", client=client)
        source.token = "token"
        batches = [b async for b in source.iter_incremental_batches(cp)]
        assert [s.song_id for b in batches for s in b.songs] == ["s00000"]
        assert batches[-1].checkpoint["updated_at"] == high


@pytest.mark.parametrize("bad", ["", None, "123"])
async def test_nano_reject_mixed_created_order(bad):
    with pytest.raises(ValueError):
        await _nano_full([song(1, createdAt=bad), song(2, createdAt=_NANO[0])], 1)


async def test_nano_delta_rejects_ascending_ns():
    from tests.test_m3_delta_api import scan

    clock = Clock()
    api = Api([song(1, _NANO[3]), song(2, _NANO[4])], clock)
    delta = await scan(api, clock, checkpoint={"updated_at": _NANO[2]})
    assert not delta.complete and delta.watermark["updated_at"] == _NANO[2]
