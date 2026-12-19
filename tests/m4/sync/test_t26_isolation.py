"""Full source proofs versus the independently specified public graph."""

import json
from dataclasses import asdict, replace
from hashlib import sha256

import pytest
from sync_world import FakeAdmin
from test_t25a_hotfix import Snapshot as RawSnapshot
from test_t25a_hotfix import begin

from app.catalog_models import AlbumProjection, ArtistEdge, ArtistProjection, SongProjection
from app.m4_edge import wire
from app.m4_sync import docs
from app.m4_sync.coordinator import Coordinator, EventLog
from app.sync_sources import SyncBatch
from tests.m4.e2e.e2e_support import chain_digest, doc, edge, part_sha

NAMES = (
    "\x92Quartz", "Quartz\x10\x10\x10Echo", "Quartz\x8d Echo", "Quartz\x92Echo",
    "CanaryOne token:fixture", "CanaryTwo password:fixture", "Quartz \x90Echo",
)
SHAPES = ("lead92", "inner10x3", "inner8d-space", "inner92", "private", "private", "space-90")
DISPLAY = ("Quartz", "Quartz Echo", "Quartz Echo", "Quartz Echo", "Aurora", "Nebula", "Quartz Echo")
STATES = {
    1: "VVVVVVVVVVV",
    2: "CCCCSPVVCVV",
    3: "CCCCSPVVVVV",
    4: "CCCCSPVVVVV",
    5: "-CCCSPVVVVV",
    6: "-VVVVVVVVVV",
}
COUNTS = {1: [8, 2, 1], 2: [7, 2, 1], 3: [7, 2, 1], 4: [7, 2, 1], 5: [6, 2, 1], 6: [7, 2, 1]}


def approval(owner, index, ident):
    record = {"source_key": owner, "library": 1, "kind": "album" if index == 6 else "song",
                  "id": ident, "instance": ident, "shape": SHAPES[index]}
    if index in (4, 5):
        record.update(display=DISPLAY[index], aliases=[("Dawn" if index == 4 else "Dusk")])
    return record


class Snapshot(RawSnapshot):
    """Trusted fixture input, independent of source titles and query text."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.authorized_libraries = list(self.folders)
        owner = self.delta_identity()[0].source_key
        self.verified_names = [approval(owner, i, f"s{i}") for i in range(5)]
        self.verified_names.append(approval(owner, 6, "bad"))


def projected(index, ident, edges=()):
    aliases = {0: [], 4: ["Dawn"], 5: ["Dusk"]}.get(index, ["QuartzEcho"])
    return doc("album" if index == 6 else "song", ident, name=DISPLAY[index],
               edges=edges, aliases=aliases)


def assert_private(text):
    for marker in ("CanaryOne", "CanaryTwo", "fixture", *NAMES):
        if marker in text:
            pytest.fail("unprojected metadata escaped the trust boundary")


def snapshot_batch(step):
    titles = [f"Clean{number}" for number in range(6)] if step in (1, 6) else list(NAMES[:6])
    copy = NAMES[6] if step in (2, 3) else "Disc2"
    songs = tuple(
        SongProjection(
            f"s{number}", title, artist="Solo", library_id=1,
            album=copy if number == 6 else "Disc", album_id="bad" if number == 6 else "ok",
        )
        for number, title in enumerate([*titles, "Twin", "Twin"])
        if number or step < 5
    )
    albums = (
        AlbumProjection("bad", NAMES[6] if step == 2 else "Disc2", library_id=1),
        AlbumProjection("ok", "Disc", library_id=1),
    )
    links = tuple(ArtistEdge("ar", row.song_id, "song", "main", 1) for row in songs) + tuple(
        ArtistEdge("ar", row.album_id, "album", "main", 1) for row in albums
    )
    return SyncBatch(songs, albums, (ArtistProjection("ar", "Solo", 1),), links, complete=True)


def raw_scan(*pages):
    state = bytes(32)
    for batch in pages:
        for kind, rows in (("song", batch.songs), ("album", batch.albums),
                           ("artist", batch.artists), ("edge", batch.artist_edges)):
            for row in rows:
                payload = json.dumps([kind, asdict(row)], sort_keys=True).encode()
                state = sha256(state + payload).digest()
    return state.hex()


def expected_rows(step):
    credit = edge("artist", "ar")
    songs = [
        doc("song", f"s{number}", name=f"Clean{number}" if number < 6 else "Twin",
            edges=[edge("album", "bad" if number == 6 else "ok", "album"), credit])
        for number in range(8)
    ]
    graph = [*songs, doc("album", "bad", name="Disc2", edges=[credit]),
             doc("album", "ok", name="Disc", edges=[credit]), doc("artist", "ar", name="Solo")]
    result = []
    for i, (row, state) in enumerate(zip(graph, STATES[step], strict=True)):
        if state == "V":
            result.append(row)
        elif state in ("C", "S"):
            result.append(projected(6 if i == 8 else i, row["key"]["id"], row["edges"]))
    return result


async def project(source):
    try:
        return [part async for part in docs.source_parts(source, max_dangling_edge_bps=0)]
    except docs.ProjectionRefused as error:
        pytest.fail(f"eligible source rejected before safe projection ({error.reason})")


@pytest.mark.parametrize("step", STATES)
async def test_full_proof_and_exact_public_graph(step):
    batch = snapshot_batch(step)
    source = Snapshot(batch)
    await source.probe_identity()
    proof = await source.refresh_proof()
    assert proof["scan"] == raw_scan(batch)
    assert proof["counts"] == {"song": 8 if step < 5 else 7, "album": 2, "artist": 1}
    expected = expected_rows(step)
    (part,) = await project(source)
    assert source.source_proof() == proof
    assert part.rows == expected
    assert part.sha256 == part_sha(expected)
    assert docs.chain_digest([part.sha256]) == chain_digest([part_sha(expected)])
    assert len(part.rows) == (11, 10, 10, 10, 9, 10)[step - 1]
    assert sum(len(row["edges"]) for row in part.rows) == (18, 16, 16, 16, 14, 16)[step - 1]
    for row in part.rows:
        wire.validate(row, wire.DEFS["Doc"])


@pytest.mark.parametrize("step", STATES)
async def test_coordinator_counts_only_delivered_instances(tmp_path, step, caplog):
    with FakeAdmin(tmp_path) as admin:
        writer = Coordinator(admin.path, log=EventLog(tmp_path / "events.log"))
        build = begin(writer)
        try:
            counts = await writer.load(build, Snapshot(snapshot_batch(step)))
        except docs.ProjectionRefused as error:
            assert not admin.frames_for("/v1/batch")
            pytest.fail(f"full replacement aborted at {error.reason}")
        assert counts == COUNTS[step]
        writer.publish(build, through=0, counts=counts)
        (delivery,) = admin.frames_for("/v1/batch")
        assert delivery.json["rows"] == expected_rows(step)
        (publish,) = admin.frames_for("/v1/publish")
        assert publish.json["counts"] == counts
        assert not admin.frames_for("/v1/delta")
        assert not writer.log.store.tombstones()
        assert_private(caplog.text + json.dumps(delivery.json, ensure_ascii=False))


@pytest.mark.parametrize("index", range(8))
async def test_only_projected_text_reaches_enrichment(index, caplog):
    name = (*NAMES, "Clear")[index]
    good = SongProjection("good", "Twin", library_id=1)
    bad = AlbumProjection("bad", name, library_id=1) if index == 6 else replace(
        good, song_id="bad", title=name
    )
    batch = SyncBatch((good,), (bad,), complete=True) if index == 6 else SyncBatch(
        (bad, good), complete=True
    )
    if index < 7:
        with pytest.raises(docs.ProjectionRefused, match="name"):
            docs.docs([bad])
        with pytest.raises(ValueError):
            wire.validate(name, wire.DEFS["Name"])
    assert wire.has_credentials(name) == (index in (4, 5))
    seen = []

    def enrich(rows):
        assert_private(json.dumps(rows, ensure_ascii=False))
        seen.extend(row["key"]["id"] for row in rows)
        return rows

    source = Snapshot(batch)
    source.verified_names = [] if index == 7 else [approval(source.delta_identity()[0].source_key, index, "bad")]
    try:
        parts = [part async for part in docs.source_parts(source, enrich=enrich)]
    except docs.ProjectionRefused as error:
        assert "Quartz" not in repr(error) + caplog.text
        pytest.fail("one approved exception suppressed a valid sibling")
    expected = [doc("song", "good", name="Twin")]
    if index != 7:
        expected.insert(int(index == 6), projected(index, "bad"))
    else:
        expected.insert(0, doc("song", "bad", name="Clear"))
    assert seen == [row["key"]["id"] for row in expected]
    assert [row for part in parts for row in part.rows] == expected


@pytest.mark.parametrize("step", [1, 2, 3, 4, 5, 6])
async def test_reordered_pages_keep_role_edges_and_raw_proof(step):
    batch = snapshot_batch(step)
    pages = (
        SyncBatch(albums=batch.albums, artists=batch.artists, artist_edges=batch.artist_edges[-2:]),
        SyncBatch(songs=batch.songs, artist_edges=batch.artist_edges[:-2], complete=True),
    )

    class Pages(Snapshot):
        async def iter_full_batches(self, *, expected_totals=None):
            for page in pages:
                yield page

    source = Pages(batch)
    (part,) = await project(source)
    assert part.rows == expected_rows(step)
    assert source.source_proof()["scan"] == raw_scan(*pages)
    assert source.source_proof()["scan"] != raw_scan(batch)


async def test_old_album_copy_preserves_independent_twin():
    clean = snapshot_batch(1)
    stale = replace(clean, songs=(*clean.songs[:6], snapshot_batch(3).songs[6], clean.songs[7]))
    assert raw_scan(stale) != raw_scan(clean)
    (fixed,) = await project(Snapshot(clean))
    (old,) = await project(Snapshot(stale))
    assert fixed.rows == expected_rows(1)
    assert old.rows == fixed.rows


async def test_cross_library_distinct_id_and_roles():
    songs = (SongProjection("same", NAMES[0], library_id=1),
             SongProjection("same", "Twin", library_id=2))
    artists = tuple(ArtistProjection("ar", "Solo", library) for library in (1, 2))
    credits = tuple(ArtistEdge("ar", "same", "song", role, library)
                    for library in (1, 2) for role in ("featured", "main"))
    source = Snapshot(SyncBatch(songs, (), artists, credits, complete=True), (1, 2), True)
    source.verified_names = [approval(source.delta_identity()[0].source_key, 0, "same")]
    (part,) = await project(source)
    assert source.source_proof()["counts"] == {"song": 1, "album": 0, "artist": 1}
    assert part.rows == [
        projected(0, "same", [edge("artist", "ar", "featured"), edge("artist", "ar")]),
        doc("song", "same", library="2", name="Twin",
            edges=[edge("artist", "ar", "featured"), edge("artist", "ar")]),
        doc("artist", "ar", name="Solo"), doc("artist", "ar", name="Solo", library="2"),
    ]


@pytest.mark.parametrize("title", [
    "\x8dQuartz", "Quartz\x92", "A\x10\x10B", "A\x10\x10\x10\x10B", "A\x90B",
    "A\x8dB\x92C", "\x92", "\x92A token:fixture", "A password:one token:two",
    "A token=fixture", "A secret:fixture", "A\x00B", "A" * 4097,
])
async def test_unapproved_shape_rejects_before_first_part(title, monkeypatch):
    monkeypatch.setattr(docs, "MAX_PART_ROWS", 1)
    batch = SyncBatch((SongProjection("first", "Safe", library_id=1),
                       SongProjection("last", title, library_id=1)), complete=True)
    with pytest.raises(docs.ProjectionRefused):
        await anext(docs.source_parts(Snapshot(batch)))


@pytest.mark.parametrize("drift", ["scope", "key", "capabilities", "proof", "scan"])
async def test_proof_drift_never_emits_a_part(drift):
    with pytest.raises(docs.ProjectionRefused):
        await anext(docs.source_parts(Snapshot(snapshot_batch(1), drift=drift)))


def identities(batch):
    return {
        kind: {(row.library_id, getattr(row, kind + "_id")) for row in getattr(batch, kind + "s")}
        for kind in ("song", "album", "artist")
    }


@pytest.mark.parametrize("kind", ["song", "album", "artist"])
@pytest.mark.parametrize("swap", [False, True])
async def test_two_pass_equal_counts_require_same_ids(tmp_path, kind, swap):
    first = SyncBatch((SongProjection("s1", "Twin", library_id=1),),
                      (AlbumProjection("a1", "Disc", library_id=1),),
                      (ArtistProjection("ar", "Solo", 1),), complete=True)
    field = kind + "s"
    (row,) = getattr(first, field)
    changed = replace(row, **{kind + "_id": "replacement"}) if swap else replace(row)
    second = replace(first, **{field: (changed,)})
    observed = []

    class TwoPass(Snapshot):
        async def iter_full_batches(self, *, expected_totals=None):
            batch = first if not observed else second
            observed.append(identities(batch))
            yield batch

    with FakeAdmin(tmp_path) as admin:
        writer = Coordinator(admin.path, log=EventLog(tmp_path / "events.log", instance_key="old"))
        source = TwoPass(first)
        build = begin(writer)
        if swap:
            with pytest.raises(docs.ProjectionRefused):
                await writer.load(build, source)
            assert not admin.frames_for("/v1/batch")
        else:
            assert await writer.load(build, source) == [1, 1, 1]
            (part,) = admin.frames_for("/v1/batch")
            assert {(item["key"]["kind"], int(item["library"]), item["key"]["id"])
                    for item in part.json["rows"]} == {
                (category, library, ident) for category, keys in identities(first).items()
                for library, ident in keys
            }
        assert not admin.frames_for("/v1/publish")
        assert observed == [identities(first), identities(second)]
        left, right = observed
        assert {category for category in left if left[category] != right[category]} == (
            {kind} if swap else set()
        )
        assert all(len(left[category]) == len(right[category]) == 1 for category in left)
        assert source.source_proof()["scan"] == raw_scan(first)
        assert (raw_scan(first) != raw_scan(second)) is swap


@pytest.mark.parametrize("index", range(7))
@pytest.mark.parametrize("drift", ["missing", "source_key", "library", "kind", "id", "instance", "shape"])
async def test_approval_is_not_transferable(index, drift):
    good = SongProjection("twin", "Twin", library_id=1)
    if index == 6:
        batch = SyncBatch((good,), (AlbumProjection("target", NAMES[index], library_id=1),),
                          complete=True)
    else:
        batch = SyncBatch((replace(good, song_id="target", title=NAMES[index]), good), complete=True)
    source = Snapshot(batch)
    record = approval(source.delta_identity()[0].source_key, index, "target")
    changes = {"source_key": "a" * 64, "library": 2, "kind": "artist", "id": "other",
                   "instance": "retired", "shape": "inner92" if index != 3 else "lead92"}
    source.verified_names = [] if drift == "missing" else [dict(record, **{drift: changes[drift]})]
    (part,) = await project(source)
    assert part.rows == [doc("song", "twin", name="Twin")]


@pytest.mark.parametrize("i", [4, 5])
@pytest.mark.parametrize("bad", ["missing", "unsafe_alias", "unsafe_display", "blank", "valid"])
async def test_separate_private_evidence(i, bad, caplog):
    rows = tuple(SongProjection(f"s{n}", NAMES[n], library_id=1) for n in (4, 5))
    source = Snapshot(SyncBatch((*rows, SongProjection("z", "Twin", library_id=1)), complete=True))
    evidence = approval(source.delta_identity()[0].source_key, i, f"s{i}")
    if bad == "unsafe_alias":
        evidence["aliases"] = [NAMES[4]]
    if bad == "unsafe_display":
        evidence["display"] = NAMES[5]
    if bad == "blank":
        evidence["display"] = " "
    source.verified_names = [] if bad == "missing" else [evidence]
    (part,) = await project(source)
    assert_private(caplog.text + json.dumps(part.rows, ensure_ascii=False))
    expected = [doc("song", "z", name="Twin")]
    if bad == "valid":
        expected.insert(0, projected(i, f"s{i}"))
    assert part.rows == expected


@pytest.mark.parametrize("index,value", [
    (0, "\x92"), (1, "A\x10\x10B"), (2, "A\x8dB"), (3, "A\x92B\x92C"),
    (3, "A\x92B token:fixture"), (6, "A\x90B"), (6, "A \x90B\x8d C"),
])
async def test_approved_identity_does_not_excuse_changed_shape(index, value):
    batch = snapshot_batch(1)
    if index == 6:
        batch = replace(batch, albums=(replace(batch.albums[0], name=value), batch.albums[1]))
    else:
        songs = list(batch.songs)
        songs[index] = replace(songs[index], title=value)
        batch = replace(batch, songs=tuple(songs))
    with pytest.raises(docs.ProjectionRefused):
        await anext(docs.source_parts(Snapshot(batch)))
