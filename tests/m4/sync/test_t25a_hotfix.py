import json
from dataclasses import replace
from pathlib import Path

import httpx
import pytest
from sync_world import FakeAdmin, api_sections

from app.catalog_models import AlbumProjection, ArtistEdge, ArtistProjection, SongProjection
from app.m4_edge import wire
from app.m4_sync import docs
from app.m4_sync.admin import Admin, CoordinatorConflict, CoordinatorRejected, CoordinatorUnready
from app.m4_sync.coordinator import Coordinator, EventLog
from app.sync_sources import (
    CatalogDigest,
    NavidromeApiSyncSource,
    SyncBatch,
    SyncCapabilities,
    batch_digest,
)


@pytest.mark.parametrize(
    "value,allowed", json.loads(Path(__file__).with_name("t25a_public_text.json").read_text())
)
def test_public_text(value, allowed):
    record = SongProjection("row", value, library_id=1)
    if allowed:
        (row,) = docs.docs([record])
        assert json.loads(wire.encode(row))["name"] == value
    else:
        with pytest.raises(docs.ProjectionRefused):
            docs.docs([record])
        with pytest.raises(ValueError):
            wire.validate(value, wire.DEFS["Name"])


def begin(writer, gen="new", parent=None):
    return writer.begin(gen, parent=parent, base_seq=0, schema="a" * 64, owner="b" * 64)


def test_admin_errors(tmp_path, monkeypatch):
    with FakeAdmin(tmp_path) as server:
        admin = Admin(server.path)
        request = {"tx": "stage"}
        for status, error in [(400, "invalid"), (403, "denied"), (413, "size"), (422, "schema")]:
            for echo in (True, False):

                def reply(target, envelope, echo=echo, status=status, error=error):
                    rid = envelope["rid"] if echo else None
                    return status, {"v": 1, "rid": rid, "error": error}

                monkeypatch.setattr(server, "_route", reply)
                with pytest.raises(CoordinatorRejected) as caught:
                    admin.call("status", request)
                problem = caught.value
                assert (problem.status_code, problem.error) == (status, error)
                assert problem.request_id == server.frames[-1].rid

        for status, payload in [
            (422, {"v": 1, "rid": "wrong", "error": "schema"}),
            (422, {"v": 1, "error": "schema"}),
            (422, {"v": True, "rid": None, "error": "schema"}),
            (400, {"v": 1, "rid": None, "error": "schema"}),
            (403, {"v": 1, "rid": None, "error": "denied", "extra": "private"}),
            (409, {"v": 1, "rid": None, "error": "conflict"}),
            (200, {"v": 1, "rid": None, "aborted": True}),
            (504, {"v": 1, "rid": None, "error": "deadline"}),
            (429, {"v": 1, "rid": None, "error": "busy"}),
        ]:
            monkeypatch.setattr(server, "_route", lambda *_, result=(status, payload): result)
            with pytest.raises(CoordinatorUnready) as caught:
                admin.call("abort", request)
            assert caught.value.status_code == (429 if status == 429 else None)
            assert "private" not in str(caught.value)
        server.fail("/v1/abort", "conflict")
        with pytest.raises(CoordinatorConflict):
            admin.call("abort", request)
        for status, error in [(429, "busy"), (504, "deadline")]:

            def retryable(target, envelope, status=status, error=error):
                return status, {"v": 1, "rid": envelope["rid"], "error": error}

            monkeypatch.setattr(server, "_route", retryable)
            with pytest.raises(CoordinatorUnready) as caught:
                admin.call("abort", request)
            assert caught.value.status_code == (429 if status == 429 else None)
        monkeypatch.setattr("sync_world.compact", lambda _: '{"private":')
        with pytest.raises(CoordinatorUnready) as caught:
            admin.call("abort", request)
        assert caught.value.status_code is None and "private" not in repr(caught.value)


def test_batch_refusal_and_recovery(tmp_path, monkeypatch, caplog):
    with FakeAdmin(tmp_path) as server:
        path = tmp_path / "events.log"
        writer = Coordinator(server.path, log=EventLog(path))
        active = begin(writer, "old")
        rows = docs.docs([SongProjection("row", "private-title", library_id=1)])
        writer.batch(active, rows)
        writer.publish(active, through=0, counts=[1, 0, 0])
        build = begin(writer, parent="old")
        with pytest.raises(CoordinatorRejected) as caught:
            writer.batch(build, [rows[0], dict(rows[0], name="password=private-value")])
        problem = caught.value
        assert (problem.part, problem.row_index, problem.field) == (0, 1, "name")
        assert not writer.log.pending() and len(server.frames_for("/v1/batch")) == 1
        reject = (422, {"v": 1, "rid": None, "error": "schema"})
        with monkeypatch.context() as patch:
            patch.setattr(server, "_batch", lambda _: reject)
            with pytest.raises(CoordinatorRejected) as caught:
                writer.batch(build, rows)
            remote = caught.value
            assert (remote.op, remote.part, remote.row_index, remote.field) == ("batch", 0, None, None)
            assert "private" not in caplog.text + repr(problem) + repr(remote)
            assert not server.frames_for("/v1/status")
            assert len(server.frames_for("/v1/batch")) == 2
            writer = Coordinator(server.path, log=EventLog(path))
            with pytest.raises(CoordinatorRejected):
                writer.recover(build)
            assert len(server.frames_for("/v1/batch")) == 3
            assert writer.log.pending() and not writer.log.receipts("new", "batch")
            assert not writer.ready and writer._active() == "old"
            assert writer.status(active)["state"] == "published"
            server.txs[build.tx]["digest"] = "0" * 64
            with pytest.raises(CoordinatorUnready):
                writer.recover(build)
            assert len(server.frames_for("/v1/batch")) == 3
        server.txs[build.tx]["digest"] = docs.chain_digest([])
        assert writer.recover(build) == "building"
        assert not writer.log.pending() and len(writer.log.receipts("new", "batch")) == 1


async def collect(source, **options):
    return [part async for part in docs.source_parts(source, **options)]


async def test_single_folder_raw_proof():
    sections = api_sections()
    del sections["artist"][0]["libraryId"]
    probes = []

    def handler(request):
        kind = request.url.path.rsplit("/", 1)[1]
        if kind == "getMusicFolders.view":
            probes.append(kind)
            folders = {"musicFolder": [{"id": 1}]}
            return httpx.Response(
                200, json={"subsonic-response": {"status": "ok", "musicFolders": folders}}
            )
        if kind == "login":
            return httpx.Response(200, json={"token": "fixture"})
        page = sections[kind]
        return httpx.Response(200, json=page, headers={"x-total-count": str(len(page))})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        source = NavidromeApiSyncSource("http://nav.example", "fixture", "fixture", client=client)
        first = await collect(source)
        assert first == await collect(source)
        assert len(probes) == 4
        digest = CatalogDigest()
        async for batch in source.iter_full_batches():
            batch_digest(batch, digest)
            assert all(artist.library_id is None for artist in batch.artists)
        assert digest.hexdigest() == source.source_proof()["scan"]
    rows = first[0].rows
    assert len(rows) == 5 and rows[-1]["key"] == {"kind": "artist", "id": "ar1"}
    assert {row["library"] for row in rows} == {"1"}
    assert all(edge["to"] in [row["key"] for row in rows] for row in rows for edge in row["edges"])


class Snapshot(NavidromeApiSyncSource):
    def __init__(self, batch, folders=(1,), membership=False, drift=None):
        super().__init__("http://nav.example", "fixture", "fixture")
        self.batch = batch
        self.folders = folders
        self.membership = membership
        self.drift = drift
        self.probes = 0

    async def probe_identity(self):
        self.probes += 1
        self.authorized_libraries = list(self.folders)
        membership = self.membership
        if self.probes == 2:
            if self.drift == "probe":
                raise RuntimeError("probe failed")
            if self.drift == "key":
                self.username = "changed"
            if self.drift == "scope":
                self.authorized_libraries.append(2)
            if self.drift == "capabilities":
                membership = not membership
        return self.delta_identity()[0], SyncCapabilities(library_artist=membership)

    async def refresh_proof(self):
        proof = await super().refresh_proof()
        if self.drift == "proof":
            proof["libraries"].append(2)
        if self.drift == "scan":
            proof["scan"] = "0" * 64
        return proof

    async def iter_full_batches(self, *, expected_totals=None):
        yield self.batch


@pytest.mark.parametrize("drift", ["probe", "key", "scope", "capabilities", "proof", "scan"])
async def test_probe_drift(drift):
    batch = SyncBatch(artists=(ArtistProjection("ar", "name"),), complete=True)
    with pytest.raises(docs.ProjectionRefused):
        await collect(Snapshot(batch, drift=drift))


@pytest.mark.parametrize(
    "folders,capability,explicit,expected",
    [
        ((), False, [None], None),
        ((True,), False, [None], None),
        ((1, 2), False, [None], None),
        ((1,), True, [None], None),
        ((1,), False, [2], None),
        ((1, 2), True, [1, 2], ["1", "2"]),
        ((1, 2), False, [None, 2], ["2"]),
        ((1,), False, [1], ["1"]),
        ((1,), False, [None], ["1"]),
    ],
)
async def test_membership(folders, capability, explicit, expected):
    artists = tuple(ArtistProjection("ar", "name", library) for library in explicit)
    batch = SyncBatch(artists=(*artists, ArtistProjection("gone", "", missing=True)), complete=True)
    source = Snapshot(batch, folders, capability)
    if expected is None:
        with pytest.raises(docs.ProjectionRefused):
            await collect(source)
    else:
        (part,) = await collect(source)
        assert [row["library"] for row in part.rows] == expected
        assert all(row["key"]["id"] == "ar" for row in part.rows)


def album_links(count, *, cross=False, separate=False):
    songs = tuple(
        SongProjection(
            f"song{index}", "private-title", library_id=2 if separate and not index else 1,
            album_id="album" if index else "lost",
        )
        for index in range(count)
    )
    albums = (AlbumProjection("album", "name", library_id=1),)
    if cross:
        albums += (AlbumProjection("lost", "name", library_id=2),)
    return SyncBatch(songs=songs, albums=albums, complete=True)


@pytest.mark.parametrize("count,bps", [(200, 50), (201, 50), (400, 25), (0, 0)])
async def test_boundary(count, bps):
    (part,) = await collect(Snapshot(album_links(count)), max_dangling_edge_bps=bps)
    assert len(part.rows) == count + 1
    assert sum(len(row["edges"]) for row in part.rows) == max(0, count - 1)
    assert part.sha256 == docs.part_sha256(part.rows)


@pytest.mark.parametrize("bps", [-1, 51, True, 1.5, None])
async def test_invalid_budget(bps):
    with pytest.raises(ValueError):
        await collect(Snapshot(album_links(1)), max_dangling_edge_bps=bps)
    with pytest.raises(ValueError):
        Coordinator("admin.sock", log=None, max_dangling_edge_bps=bps)


@pytest.mark.parametrize(
    "batch,bps",
    [
        (album_links(199), 50),
        (album_links(200), 0),
        (album_links(200, cross=True), 50),
        (album_links(200, separate=True), 50),
        (replace(album_links(200), complete=False), 50),
        (replace(album_links(400), artist_edges=(ArtistEdge("lost", "album", "album", "main", 1),)), 50),
        (replace(album_links(400), artist_edges=(ArtistEdge("", "song0", "song", "main", 1),)), 50),
        (replace(album_links(400), artist_edges=(ArtistEdge("ar", "song0", "song", "bogus", 1),)), 50),
        (replace(album_links(400), artist_edges=(ArtistEdge("ar", "song0", "song", "main", 2),)), 50),
    ],
)
async def test_refuse_before_first_part(batch, bps, monkeypatch):
    monkeypatch.setattr(docs, "MAX_PART_ROWS", 10)
    with pytest.raises(docs.ProjectionRefused):
        await anext(docs.source_parts(Snapshot(batch, (1, 2)), max_dangling_edge_bps=bps))


async def test_mixed_targets_keep_rows_and_order(caplog):
    base = album_links(401)
    links = (
        ArtistEdge("ar", "song0", "song", "featured", 1),
        ArtistEdge("ar", "song0", "song", "main", 1),
        ArtistEdge("absent", "song0", "song", "featured", 1),
    )
    batch = replace(base, artists=(ArtistProjection("ar", "name"),), artist_edges=links * 2)
    with caplog.at_level("INFO", logger=docs.__name__):
        (part,) = await collect(Snapshot(batch))
    assert len(caplog.records) == 1
    summary = caplog.records[0]
    assert (summary.total_edges, summary.dropped_edges, summary.affected_rows) == (404, 2, 1)
    assert summary.missing_by_kind == {"song->album": 1, "song->artist": 1}
    assert "song0" not in caplog.text and "private-title" not in caplog.text
    assert len(part.rows) == 403
    assert [edge["role"] for edge in part.rows[0]["edges"]] == ["featured", "primary"]
    assert all(edge["to"]["id"] == "ar" for edge in part.rows[0]["edges"])
    (again,) = await collect(Snapshot(batch))
    assert docs.chain_digest([part.sha256]) == docs.chain_digest([again.sha256])


async def test_load_budget_and_publication(tmp_path, monkeypatch):
    monkeypatch.setattr(docs, "MAX_PART_ROWS", 50)
    with FakeAdmin(tmp_path) as server:
        log = EventLog(tmp_path / "events.log")
        strict = Coordinator(server.path, log=log, max_dangling_edge_bps=0)
        build = begin(strict)
        with pytest.raises(docs.ProjectionRefused, match="relation"):
            await strict.load(build, Snapshot(album_links(200)))
        assert not server.frames_for("/v1/batch")
        writer = Coordinator(server.path, log=log)
        counts = await writer.load(build, Snapshot(album_links(200)))
        assert counts == [200, 1, 0]
        assert await writer.load(build, Snapshot(album_links(200))) == counts
        assert len(server.frames_for("/v1/batch")) == 5
        assert writer.publish(build, through=0, counts=counts)["gen"] == "new"


@pytest.mark.parametrize(
    "title,expected",
    [
        ("甲乙丙\n", "甲乙丙"),
        ("甲乙丙\r", "甲乙丙"),
        ("甲乙丙\r\n", "甲乙丙"),
        (" 甲 乙丙  \n\r\n", " 甲 乙丙  "),
        ("甲\u3000\n", "甲\u3000"),
        ("甲乙丙 ", "甲乙丙 "),
        ("", ""),
        ("   ", "   "),
        ("甲" * 1365 + "\n", "甲" * 1365),
    ],
)
def test_title_eol_song_name(title, expected):
    song = SongProjection("row", title, library_id=1)
    (row,) = docs.docs([song])
    assert row["name"] == expected
    assert song.title == title
    wire.validate(row["name"], wire.DEFS["Name"])


@pytest.mark.parametrize(
    "title",
    [
        None,
        123,
        b"abc\n",
        "\n",
        "\r\n\n",
        "  \r\n",
        "\u3000\n",
        "甲\t",
        "甲\t\n",
        "甲\x00\r",
        "甲\x7f\n",
        "甲\x85\n",
        "token=fixture\n",
        "甲" * 1365 + "\r\n",
        "a" * 4097,
    ],
)
def test_title_eol_invalid_song_still_refused(title):
    with pytest.raises(docs.ProjectionRefused, match="^name$"):
        docs.docs([SongProjection("row", title, library_id=1)])


def test_title_eol_only_at_song_projection():
    title = "甲乙丙\n"
    for entity in (AlbumProjection, ArtistProjection):
        (projected,) = docs.docs([entity("row", title, library_id=1)])
        assert projected["name"] == "甲乙丙"
    assert docs.docs([SongProjection("gone", "\n", library_id=1, missing=True)]) == []
    (row,) = docs.docs([SongProjection("row", "甲乙丙", library_id=1)])
    with pytest.raises(docs.ProjectionRefused, match="^name$"):
        docs.validate({**row, "name": title})
    with pytest.raises(ValueError):
        wire.validate(title, wire.DEFS["Name"])


async def test_title_eol_full_page_and_incremental_proof():
    from hashlib import sha256

    from app.catalog_delta import Delta
    from app.m4_sync.incremental import events_for

    songs = tuple(
        SongProjection(f"s{index:03d}", "甲乙丙\n" if index == 350 else "邻曲", library_id=1)
        for index in range(1, 501)
    )
    batch = SyncBatch(songs=songs, complete=True)
    source = Snapshot(batch)
    original = CatalogDigest()
    batch_digest(batch, original)
    (part,) = await collect(source)
    proof = source.source_proof()
    delta = Delta(None, "g1", (1,), "api", songs, (), (), {}, "", True)
    events = list(events_for(delta, {"proof": proof}, 1))
    assert len(events) == len(part.rows) == proof["counts"]["song"] == 500
    assert [event["doc"] for event in events] == [[row] for row in part.rows]
    assert part.rows[349]["key"] == {"kind": "song", "id": "s350"}
    assert part.rows[349]["name"] == "甲乙丙"
    assert songs[349].title == "甲乙丙\n" and not songs[349].missing
    after = CatalogDigest()
    batch_digest(batch, after)
    assert after.hexdigest() == proof["scan"] == original.hexdigest()
    clean = (*songs[:349], replace(songs[349], title="甲乙丙"), *songs[350:])
    normalized = CatalogDigest()
    batch_digest(replace(batch, songs=clean), normalized)
    assert normalized.hexdigest() != proof["scan"]
    payload = json.dumps(docs.docs(clean), ensure_ascii=False, separators=(",", ":")).encode()
    assert sha256(payload).hexdigest() == part.sha256 == docs.part_sha256(part.rows)


@pytest.mark.parametrize(
    "title,expected",
    [
        ("\n甲", "甲"),
        ("甲\n乙\n", "甲 乙"),
        ("甲\r乙", "甲 乙"),
        ("甲\n ", "甲  "),
        ("\r\n\r甲\r\n乙\n\r\n丙\r\n", "甲 乙 丙"),
        ("  甲 \n \r乙\u3000\n", "  甲    乙\u3000"),
        ("甲" * 1364 + "\r\nAB", "甲" * 1364 + " AB"),
    ],
)
def test_title_inline_song_projection_only(title, expected):
    song = SongProjection("row", title, library_id=1)
    (row,) = docs.docs([song])
    assert row["name"] == expected and song.title == title
    wire.validate(row, wire.DEFS["Doc"])
    raw = dict(row, name=title)
    with pytest.raises(docs.ProjectionRefused, match="^name$"):
        docs.validate(raw)
    with pytest.raises(ValueError):
        wire.validate(raw, wire.DEFS["Doc"])
    with pytest.raises(ValueError):
        wire.validate(title, wire.DEFS["Name"])


@pytest.mark.parametrize(
    "title",
    [
        "\r \n\u3000\r",
        "甲\n\t乙",
        "甲\x00\r\n乙",
        "\n甲\v乙",
        "甲\n乙\x7f",
        "甲\n\x85乙",
        "甲" * 1364 + "\r\n乙",
        "token=fixture\n甲",
        "甲\r\npassword=fixture",
        "甲\nBearer\rfixture",
        "甲\rBasic\nYTpi",
        "甲\n?%75=fixture",
        "甲\nu=fixture",
        "甲\r\n t=fixture\n乙",
    ],
)
def test_title_inline_invalid_song_still_refused(title):
    with pytest.raises(docs.ProjectionRefused, match="^name$"):
        docs.docs([SongProjection("row", title, library_id=1)])


def test_title_inline_other_fields_and_missing():
    title = "甲\n乙"
    for entity in (AlbumProjection, ArtistProjection):
        (projected,) = docs.docs([entity("row", title, library_id=1)])
        assert projected["name"] == "甲 乙"
    song = SongProjection("row", title, library_id=1, genres=(title,))
    with pytest.raises(docs.ProjectionRefused, match="^genres$"):
        docs.docs([song])
    assert docs.docs([replace(song, missing=True)]) == []


async def test_title_inline_full_page_and_incremental_proof():
    from hashlib import sha256

    from app.catalog_delta import Delta
    from app.m4_sync.incremental import events_for

    left, right = "甲" * 10 + "a" * 13, "乙" * 10 + "b" * 8
    inline = left + "\n" + right
    assert (len(left), len(right), len(inline), len(inline.encode())) == (23, 18, 42, 82)
    titles = {350: "甲乙丙\n", 366: inline}
    songs = tuple(
        SongProjection(f"s{index:03d}", titles.get(index, "邻曲"), library_id=1)
        for index in range(1, 501)
    )
    batch = SyncBatch(songs=songs, complete=True)
    original = CatalogDigest()
    batch_digest(batch, original)
    source = Snapshot(batch)
    (part,) = await collect(source)
    proof = source.source_proof()
    delta = Delta(None, "g1", (1,), "api", songs, (), (), {}, "", True)
    events = list(events_for(delta, {"proof": proof}, 1))
    assert len(events) == len(part.rows) == proof["counts"]["song"] == 500
    assert [event["doc"] for event in events] == [[row] for row in part.rows]
    expected = {350: "甲乙丙", 366: left + " " + right}
    for index, (song, row) in enumerate(zip(songs, part.rows, strict=True), 1):
        assert not song.missing and song.title == titles.get(index, "邻曲")
        assert row["key"] == {"kind": "song", "id": song.song_id}
        assert row["name"] == expected.get(index, "邻曲")
    after = CatalogDigest()
    batch_digest(batch, after)
    assert after.hexdigest() == proof["scan"] == original.hexdigest()
    changed = list(songs)
    changed[365] = replace(songs[365], title=expected[366])
    normalized = CatalogDigest()
    batch_digest(replace(batch, songs=tuple(changed)), normalized)
    assert normalized.hexdigest() != proof["scan"]
    changed[349] = replace(songs[349], title=expected[350])
    payload = json.dumps(docs.docs(changed), ensure_ascii=False, separators=(",", ":")).encode()
    assert sha256(payload).hexdigest() == part.sha256 == docs.part_sha256(part.rows)


def test_field_preflight_genre_array_and_wire():
    genres = ("  原  值  ", "甲 \r\n 乙", "甲   乙", "丙\r\n\r\n丁", "戊\r\n己\r\n庚")
    song = SongProjection("sample", "标题", library_id=1, genres=genres)
    (row,) = docs.docs([song])
    assert row["genres"] == ["  原  值  ", "甲   乙", "甲   乙", "丙 丁", "戊 己 庚"]
    assert song.genres == genres
    wire.validate(row, wire.DEFS["Doc"])
    raw = dict(row, genres=list(genres))
    with pytest.raises(docs.ProjectionRefused, match="^genres$"):
        docs.validate(raw)
    with pytest.raises(ValueError):
        wire.validate(raw, wire.DEFS["Doc"])
    assert docs.docs([replace(song, missing=True)]) == []


@pytest.mark.parametrize(
    "bad",
    [
        None,
        b"a\r\nb",
        "\r\n",
        " \r\n\u3000",
        "\r\n甲",
        "乙\r\n",
        "甲\n乙",
        "甲\r乙",
        "甲\t乙",
        "甲\r\n乙\n丙",
        "甲\r\n乙\t丙",
        "甲\r\n\x00乙",
        "甲\x7f\r\n乙",
        "甲\r\n\x92乙",
        "甲\r\nu=fixture",
        "甲\r\ntoken=fixture",
        "Bearer\r\nfixture",
        "甲\r\n?%75=fixture",
        "甲" * 253 + "\r\n乙",
        "甲" * 1364 + "\r\n乙",
    ],
)
def test_field_preflight_invalid_element_refuses_whole_record(bad):
    song = SongProjection("sample", "标题", library_id=1, genres=("甲\r\n乙", bad, "丙"))
    with pytest.raises(docs.ProjectionRefused, match="^genres$"):
        docs.docs([song])


def test_field_preflight_raw_limits():
    genre = "甲" * 252 + "\r\n乙"
    title = "甲" * 1364 + "\r\nAB"
    assert len(genre) == 255 and len(title.encode()) == 4096
    song = SongProjection("sample", title, library_id=1, genres=(genre,) * 64)
    (row,) = docs.docs([song])
    assert row["genres"] == ["甲" * 252 + " 乙"] * 64
    assert row["name"] == "甲" * 1364 + " AB"
    with pytest.raises(docs.ProjectionRefused, match="^genres$"):
        docs.docs([replace(song, genres=song.genres + ("额外",))])
    with pytest.raises(docs.ProjectionRefused, match="^name$"):
        docs.docs([replace(song, title=title + "C")])


@pytest.mark.parametrize(
    "entity,name",
    [
        (SongProjection, "\x92甲"),
        (SongProjection, "甲\x10\x10\x10乙"),
        (SongProjection, "甲\x8d 乙"),
        (SongProjection, "甲\x92乙"),
        (SongProjection, "password=fixture"),
        (AlbumProjection, "甲 \x90乙"),
    ],
)
def test_field_preflight_unresolved_names(entity, name):
    with pytest.raises(docs.ProjectionRefused, match="^name$"):
        docs.docs([entity("sample", name, library_id=1)])


async def test_field_preflight_full_and_incremental_proof():
    from hashlib import sha256

    from app.catalog_delta import Delta
    from app.m4_sync.incremental import events_for
    from app.sync_sources import song_projection

    raw = "甲abc\r\n乙defg"
    assert (len(raw), len(raw.encode())) == (11, 15)
    songs = tuple(
        song_projection(
            {
                "id": f"s{index:03d}",
                "title": "标题",
                "libraryId": 1,
                "genres": [{"name": raw if 73 <= index <= 86 else "原值"}],
            }
        )
        for index in range(1, 501)
    )
    batch = SyncBatch(songs=songs, complete=True)
    before = CatalogDigest()
    batch_digest(batch, before)
    source = Snapshot(batch)
    (part,) = await collect(source)
    proof = source.source_proof()
    delta = Delta(None, "g1", (1,), "api", songs, (), (), {}, "", True)
    events = list(events_for(delta, {"proof": proof}, 1))
    assert len(events) == len(part.rows) == proof["counts"]["song"] == 500
    assert [event["doc"] for event in events] == [[row] for row in part.rows]
    expected = []
    for index, song in enumerate(songs, 1):
        affected = 73 <= index <= 86
        assert song.genres == ((raw if affected else "原值"),)
        expected.append(replace(song, genres=(("甲abc 乙defg" if affected else "原值"),)))
    assert part.rows == docs.docs(expected)
    after, normalized = CatalogDigest(), CatalogDigest()
    batch_digest(batch, after)
    batch_digest(replace(batch, songs=tuple(expected)), normalized)
    assert before.hexdigest() == proof["scan"] == after.hexdigest() != normalized.hexdigest()
    payload = json.dumps(part.rows, ensure_ascii=False, separators=(",", ":")).encode()
    assert sha256(payload).hexdigest() == part.sha256 == docs.part_sha256(part.rows)


@pytest.mark.parametrize(
    "entity,name,expected",
    [
        (AlbumProjection, "甲\n", "甲"),
        (ArtistProjection, "甲\n乙\n丙", "甲 乙 丙"),
    ],
)
def test_album_artist_preflight_names(entity, name, expected):
    record = entity("sample", name, library_id=1)
    (row,) = docs.docs([record])
    assert row["name"] == expected and record.name == name
    wire.validate(row, wire.DEFS["Doc"])
    raw = dict(row, name=name)
    with pytest.raises(docs.ProjectionRefused, match="^name$"):
        docs.validate(raw)
    with pytest.raises(ValueError):
        wire.validate(raw, wire.DEFS["Doc"])
    with pytest.raises(ValueError):
        wire.validate(name, wire.DEFS["Name"])


@pytest.mark.parametrize("entity", [AlbumProjection, ArtistProjection])
@pytest.mark.parametrize(
    "name,expected",
    [
        (" 甲  乙\u3000", " 甲  乙\u3000"),
        ("甲\r乙", "甲 乙"),
        ("\r\n甲 \n\r\n 乙\r丙\r\n", "甲   乙 丙"),
        ("甲" * 1364 + "\r\nAB", "甲" * 1364 + " AB"),
    ],
)
def test_album_artist_public_name(entity, name, expected):
    record = entity("sample", name, library_id=1)
    (row,) = docs.docs([record])
    assert row["name"] == expected and record.name == name
    assert docs.docs([replace(record, missing=True)]) == []


@pytest.mark.parametrize("entity", [AlbumProjection, ArtistProjection])
@pytest.mark.parametrize(
    "name",
    [
        "\r\n",
        " \n\u3000\r",
        "甲\t\n乙",
        "甲\x00\r乙",
        "甲\r\n\x7f乙",
        "甲\n\x90乙",
        "甲\r\nu=fixture",
        "token=fixture\n甲",
        "甲\nBearer\rfixture",
        "甲" * 1364 + "\r\nABC",
    ],
)
def test_album_artist_invalid_name_refuses_batch(entity, name):
    with pytest.raises(docs.ProjectionRefused, match="^name$"):
        docs.docs([entity("valid", "邻项", library_id=1), entity("bad", name, library_id=1)])


async def test_album_artist_full_and_incremental_proof():
    from hashlib import sha256

    from app.catalog_delta import Delta
    from app.m4_sync.incremental import events_for
    from app.sync_sources import album_projection, artist_projection

    album_name = "甲" * 10 + "\n"
    lines = [
        ["甲" * 5, "a" * 10, "b" * 9],
        ["乙" * 5 + "a" * 9] * 36 + ["丙" * 5 + "b" * 16],
        ["丁" * 9, "c" * 13, "d" * 13],
        ["戊" * 5 + "ab"] * 5 + ["己" * 5],
    ]
    names = [album_name, *("\n".join(parts) for parts in lines)]
    expected = ["甲" * 10, *(" ".join(parts) for parts in lines)]
    assert [(len(name), len(name.encode())) for name in names] == [
        (11, 31),
        (26, 36),
        (561, 931),
        (37, 55),
        (45, 105),
    ]
    album = album_projection({"id": "album", "name": album_name, "libraryId": 1})
    artists = tuple(
        artist_projection({"id": f"artist{index}", "name": name, "libraryId": 1})
        for index, name in enumerate(names[1:])
    )
    batch = SyncBatch(albums=(album,), artists=artists, complete=True)
    before = CatalogDigest()
    batch_digest(batch, before)
    source = Snapshot(batch)
    (part,) = await collect(source)
    proof = source.source_proof()
    assert proof["counts"] == {"song": 0, "album": 1, "artist": 4}
    records = (album, *artists)
    delta = Delta(None, "g1", (1,), "api", records[::-1], (), (), {}, "", True)
    events = list(events_for(delta, {"proof": proof}, 1))
    assert [event["seq"] for event in events] == [1, 2, 3, 4, 5]
    assert [event["doc"] for event in events] == [[row] for row in part.rows]
    assert [row["name"] for row in part.rows] == expected
    assert [record.name for record in records] == names
    for event, row, name in zip(events, part.rows, names, strict=True):
        assert event["op"] == "put" and event["key"] == row["key"]
        wire.validate(row, wire.DEFS["Doc"])
        raw = dict(row, name=name)
        with pytest.raises(docs.ProjectionRefused, match="^name$"):
            docs.validate(raw)
        with pytest.raises(ValueError):
            wire.validate(raw, wire.DEFS["Doc"])
    clean = tuple(
        replace(record, name=name) for record, name in zip(records, expected, strict=True)
    )
    assert part.rows == docs.docs(clean)
    after, normalized = CatalogDigest(), CatalogDigest()
    batch_digest(batch, after)
    batch_digest(replace(batch, albums=clean[:1], artists=clean[1:]), normalized)
    assert before.hexdigest() == proof["scan"] == after.hexdigest() != normalized.hexdigest()
    payload = json.dumps(part.rows, ensure_ascii=False, separators=(",", ":")).encode()
    assert sha256(payload).hexdigest() == part.sha256 == docs.part_sha256(part.rows)
