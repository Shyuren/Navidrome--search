"""Real ASGI dispatch with synthetic HTTP data and a scripted v1 UDS peer."""

import json
from dataclasses import asdict, replace
from hashlib import sha256
from xml.etree import ElementTree

import pytest
from edge_uds import FakeSidecar
from edge_world import Upstream, World, album_row, edge_client, song_row
from test_edge_backend import backend_for
from test_edge_subsonic import params, prepare, watch_enqueue

from app.catalog_models import SongProjection
from app.sync_sources import SyncBatch

ENTRIES = ["native", "search2-json", "search2-xml", "search3-json", "search3-xml"]
OLD = "Quartz \x90Echo"
SENSITIVE = "Quartz token:fixture"


def twins():
    return World(rows={"song": [
        song_row("s6", title="Twin", album="Disc2", album_id="bad"),
        song_row("s7", title="Twin", album="Disc", album_id="ok"),
    ]})


async def request(client, entry, offset=0, count=2):
    if entry == "native":
        return await client.get("/api/song", params={
            "title": "Twin", "library_id": "1", "_start": offset, "_end": offset + count,
        })
    method, fmt = entry.split("-")
    return await client.get(f"/rest/{method}.view", params=params(
        f=fmt, query="Twin", songOffset=str(offset), songCount=str(count),
        albumCount="0", artistCount="0",
    ))


def songs(response, entry):
    assert response.status_code == 200
    if entry == "native":
        rows = response.json()
        assert isinstance(rows, list)
        return rows
    group = "searchResult" + entry[6]
    if entry.endswith("json"):
        root = response.json()["subsonic-response"]
        assert root["status"] == "ok" and "error" not in root
        return root[group].get("song", [])
    root = ElementTree.fromstring(response.content)
    assert root.tag.split("}")[-1] == "subsonic-response"
    assert root.attrib["status"] == "ok" and root.find("{*}error") is None
    children = root.find("{*}" + group)
    assert children is not None
    rows = [row for row in children if row.tag.split("}")[-1] in ("song", "Child")]
    assert all(row.get("isDir") == "false" for row in rows)
    assert all(row in rows or row.get("isDir") != "false" for row in children)
    return [row.attrib for row in rows]


def original_request(upstream, entry):
    (operation, pairs), = upstream.baseline_reads
    if entry == "native":
        assert operation == "song"
        expected = {"title": "Twin", "library_id": "1", "_start": "0", "_end": "2"}
    else:
        method, fmt = entry.split("-")
        assert operation == method
        expected = params(f=fmt, query="Twin", songOffset="0", songCount="2",
                          albumCount="0", artistCount="0")
    assert sorted(pairs) == sorted(expected.items())


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("same_id", [False, True])
async def test_mixed_library_candidates_reach_authorization(tmp_path, monkeypatch, entry, same_id):
    prepare(monkeypatch)
    watch_enqueue(monkeypatch)
    world = twins()
    denied = "s7" if same_id else "s6"
    world.rows["song"][0] = song_row(denied, title="Twin", library=2, album="PrivateDisc")
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as peer:
        peer.hit("song", denied, library=2)
        peer.hit("song", "s7", library=1)
        peer.reply("/v1/rank", lambda frame: {
            "v": 1, "rid": frame.rid, "folded": [],
            "order": [item["hit"] for item in frame.json["accepted"]],
        })
        async with edge_client(tmp_path, peer, upstream) as (client, _app):
            response = await request(client, entry)
        (search,) = peer.frames_for("/v1/search")
        assert search.json["libraries"] == ["1"] and search.json["limit"] >= 2
        (row,) = songs(response, entry)
        assert (row["id"], row["title"], row["album"]) == ("s7", "Twin", "Disc")
        assert "PrivateDisc" not in response.text and not upstream.baseline_reads
        (rank,) = peer.frames_for("/v1/rank")
        assert [item["hit"] for item in rank.json["accepted"]] == [1]
        assert len(peer.frames_for("/v1/check")) == 1
        if entry == "native":
            assert response.headers["x-total-count"] == "1" and row["musicFolderId"] == "1"
            assert upstream.id_batches and set(upstream.id_batches) == {("song", ("s7",))}
        else:
            assert upstream.object_reads and set(upstream.object_reads) == {("song", "s7")}
            assert upstream.folder_reads[-1] == (1,)


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("visible", [("s7",), ("s6", "s7")])
async def test_clean_graph_ranking_window_and_total(tmp_path, monkeypatch, entry, visible):
    prepare(monkeypatch)
    watch_enqueue(monkeypatch)
    upstream = Upstream(twins())
    with FakeSidecar(tmp_path) as peer:
        for ident in visible:
            peer.hit("song", ident)
        async with edge_client(tmp_path, peer, upstream) as (client, _app):
            for offset, count in [(0, 2), (len(visible) - 1, 1)]:
                response = await request(client, entry, offset, count)
                page = songs(response, entry)
                assert tuple(row["id"] for row in page) == visible[offset:offset + count]
                assert all(row["title"] == "Twin" for row in page)
                if entry == "native":
                    assert int(response.headers["x-total-count"]) == len(visible)
        assert not upstream.baseline_reads
        assert len(peer.frames_for("/v1/check")) == 2
        assert all(frame.json["libraries"] == ["1"] for frame in peer.frames_for("/v1/search"))


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("field,value", [
    ("album", SENSITIVE), ("title", "\x92Quartz"),
    ("artist", SENSITIVE), ("albumArtist", OLD),
])
async def test_unverifiable_hydration_cannot_reuse_mixed_page(tmp_path, monkeypatch, caplog, entry, field, value):
    prepare(monkeypatch)
    queued = watch_enqueue(monkeypatch)
    world = twins()
    world.rows["song"][0][field] = value
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as peer:
        peer.hit("song", "s7")
        peer.hit("song", "s6")
        async with edge_client(tmp_path, peer, upstream) as (client, _app):
            response = await request(client, entry)
        assert peer.frames_for("/v1/search") and (upstream.id_batches or upstream.object_reads)
        assert "Quartz" not in caplog.text + repr(peer.frames) + repr(queued)
        assert not queued
        no_leak(response, peer, upstream, queued, caplog)
        assert "Quartz" not in response.text
        assert [row["id"] for row in songs(response, entry)] == ["baseline-song"]
        assert len(upstream.baseline_reads) == 1
        original_request(upstream, entry)


@pytest.mark.parametrize("entry", ENTRIES)
async def test_unavailable_search_returns_original_authorized_copy(tmp_path, monkeypatch, entry):
    prepare(monkeypatch)
    queued = watch_enqueue(monkeypatch)
    world = twins()
    world.search_rows["song"] = [song_row("original", title="Original", album=OLD)]
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as peer:
        peer.fail("/v1/search", status=503)
        async with edge_client(tmp_path, peer, upstream) as (client, _app):
            response = await request(client, entry)
        (row,) = songs(response, entry)
        assert (row["id"], row["title"], row["album"]) == ("original", "Original", OLD)
        (_, query), = upstream.baseline_reads
        assert dict(query)["title" if entry == "native" else "query"] == "Twin"
        original_request(upstream, entry)
        assert len(peer.frames_for("/v1/search")) == 1
        assert not peer.frames_for("/v1/check") and not queued


@pytest.mark.parametrize("status", [401, 403])
async def test_native_forbidden_is_terminal_and_large_window_passes_through(tmp_path, monkeypatch, status):
    prepare(monkeypatch)
    world = twins()
    world.search_rows["song"] = [song_row("original", title="Original")]
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as peer:
        peer.hit("song", "s6")
        async with edge_client(tmp_path, peer, upstream) as (client, _app):
            response = await request(client, "native", offset=64)
            assert songs(response, "native") == world.search_rows["song"] and not peer.frames
            assert dict(upstream.baseline_reads[0][1])["_start"] == "64"
            world.native_status = status
            denied = await request(client, "native")
            assert denied.status_code == status and denied.json() == {"error": "denied"}
            assert len(upstream.baseline_reads) == 1 and len(peer.frames_for("/v1/search")) == 1


def failed_search(response, entry, code):
    assert response.status_code == 200
    if entry.endswith("json"):
        root = response.json()["subsonic-response"]
        assert root["status"] == "failed" and root["error"]["code"] == code
        assert "searchResult" + entry[6] not in root
    else:
        root = ElementTree.fromstring(response.content)
        assert root.tag.split("}")[-1] == "subsonic-response" and root.get("status") == "failed"
        assert root.find("{*}error").get("code") == str(code)
        assert root.find("{*}searchResult" + entry[6]) is None


@pytest.mark.parametrize("entry", ENTRIES[1:])
@pytest.mark.parametrize("phase", ["before", "hydrate", "final"])
async def test_directory_revocation_and_reauthorization(tmp_path, monkeypatch, entry, phase):
    prepare(monkeypatch)
    queued = watch_enqueue(monkeypatch)
    world = twins()
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as peer:
        def scope():
            if phase == "before" or (phase == "hydrate" and upstream.object_reads):
                return ()
            if phase == "final" and peer.frames_for("/v1/rank"):
                return ()
            return (1,)

        monkeypatch.setattr(world, "folders", scope)
        peer.hit("song", "s7")
        async with edge_client(tmp_path, peer, upstream) as (client, _app):
            response = await request(client, entry)
            assert "s7" not in response.text and not upstream.baseline_reads and not queued
            assert not peer.frames_for("/v1/check")
            if phase == "before":
                assert songs(response, entry) == []
                assert not peer.frames and not upstream.object_reads
            elif phase == "hydrate":
                assert upstream.object_reads and not peer.frames_for("/v1/rank")
                failed_search(response, entry, 0)
            else:
                assert peer.frames_for("/v1/rank") and upstream.folder_reads[-1] == ()
                failed_search(response, entry, 70)
            monkeypatch.setattr(world, "folders", lambda: (1,))
            restored = await request(client, entry)
            assert [row["id"] for row in songs(restored, entry)] == ["s7"]
            assert len(peer.frames_for("/v1/check")) == 1
            assert not upstream.baseline_reads


@pytest.mark.parametrize("entry", ENTRIES)
async def test_final_epoch_change_discards_page(tmp_path, monkeypatch, entry):
    prepare(monkeypatch)
    queued = watch_enqueue(monkeypatch)
    upstream = Upstream(twins())
    with FakeSidecar(tmp_path) as peer:
        peer.hit("song", "s6")
        peer.hit("song", "s7")
        peer.reply("/v1/check", lambda frame: {
            "v": 1, "rid": frame.rid, "valid": True, "epoch": 9,
        })
        async with edge_client(tmp_path, peer, upstream) as (client, _app):
            response = await request(client, entry)
        assert len(peer.frames_for("/v1/check")) == 1 and not queued
        assert all(ident not in response.text for ident in ("s6", "s7"))
        assert response.status_code == 200
        if entry == "native":
            assert [row["id"] for row in songs(response, entry)] == ["baseline-song"]
            original_request(upstream, entry)
        else:
            assert not upstream.baseline_reads
            failed_search(response, entry, 0)


def assert_local_path(peer, upstream, entry, phase):
    if entry != "native":
        assert set(upstream.folder_reads) == {(1,)}
    if phase == "local_scope":
        assert not peer.frames and not upstream.id_batches and not upstream.object_reads
        return
    (search,) = peer.frames_for("/v1/search")
    assert (search.json["q"], search.json["libraries"], search.json["kinds"]) == ("Twin", ["1"], ["song"])
    (ranked,) = peer.frames_for("/v1/rank")
    assert [item["hit"] for item in ranked.json["accepted"]] == [0]
    if entry == "native":
        assert upstream.id_batches == [("song", ("s7",))] * 2
    else:
        assert upstream.folder_reads[:2] == [(1,), (1,)] and set(upstream.object_reads) == {("song", "s7")}
    if phase == "local_deleted":
        assert not peer.frames_for("/v1/check")
    else:
        (checked,) = peer.frames_for("/v1/check")
        assert checked.json["refs"] == [{"kind": "album", "id": "ok"}, {"kind": "artist", "id": "ar1"},
                                        {"kind": "song", "id": "s7"}]


def assert_local_response(response, upstream, entry, expected):
    if expected == "original":
        original_request(upstream, entry)
        (row,) = songs(response, entry)
        assert (row["id"], row["title"], row["album"]) == ("original", "Original", "Allowed")
        assert "s7" not in response.text
    elif expected == "denied":
        assert not upstream.baseline_reads and "s7" not in response.text and "original" not in response.text
        failed_search(response, entry, 0)
    else:
        assert not upstream.baseline_reads
        (row,) = songs(response, entry)
        assert (row["id"], row["title"], row["album"]) == ("s7", "Twin", "Disc")


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("phase,native,subsonic", [
    ("allowed", "enhanced", "enhanced"),
    ("local_scope", "original", "original"),
    ("local_deleted", "original", "denied"),
    ("local_epoch", "original", "denied"),
])
async def test_local_eligibility_with_upstream_authorized(tmp_path, monkeypatch, entry, phase, native, subsonic):
    prepare(monkeypatch)
    queued = watch_enqueue(monkeypatch)
    expected = native if entry == "native" else subsonic
    libraries = frozenset({2} if phase == "local_scope" else {1})
    world = twins()
    world.search_rows["song"] = [song_row("original", title="Original", album="Allowed")]
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as peer:
        peer.hit("song", "s7", library=1)
        local = backend_for(tmp_path, peer, m3_library_ids=libraries)
        changes = []

        def rank(frame):
            if phase == "local_deleted":
                with local.db(write=True) as db:
                    db.execute("INSERT INTO deleted VALUES(?,?,?)", ("song", "s7", 1))
                changes.append("deleted")
            return {"v": 1, "rid": frame.rid, "folded": [], "order": [0]}

        def check(frame):
            if phase == "local_epoch":
                changes.append(proxy.state.m3_epoch)
                proxy.state.m3_epoch = 2
            return {"v": 1, "rid": frame.rid, "valid": True, "epoch": 1}

        peer.reply("/v1/rank", rank)
        peer.reply("/v1/check", check)
        try:
            async with edge_client(tmp_path, peer, upstream, m3_library_ids=libraries) as (client, proxy):
                assert proxy.state.m3_epoch == 1 and world.allowed == (1,)
                response = await request(client, entry)
                assert proxy.state.m3_epoch == (2 if phase == "local_epoch" else 1)
            if phase == "local_deleted":
                with local.db() as db:
                    assert db.execute("SELECT kind,id,seq FROM deleted").fetchall() == [("song", "s7", 1)]
        finally:
            local.close()
        assert changes == {"local_deleted": ["deleted"], "local_epoch": [1]}.get(phase, [])
        assert world.allowed == (1,) and not queued
        assert_local_path(peer, upstream, entry, phase)
        assert_local_response(response, upstream, entry, expected)


@pytest.mark.parametrize("case", ["unique", "ambiguous", "stale", "replaced_id", "cross_library"])
def test_catalog_alias_binding_and_source_identity(tmp_path, case):
    aliases = tmp_path / "aliases.json"
    aliases.write_text(json.dumps({"songs": {"Twin": ["Frost"]}}))
    safe = SongProjection("s7", "Twin", album="Disc", library_id=1)
    other = replace(safe, song_id="s6", album=OLD if case == "stale" else "Disc2")
    if case == "cross_library":
        other = replace(safe, library_id=2)
    records = (safe,) if case == "unique" else (other, safe)
    scan = bytes(32)
    for row in records:
        scan = sha256(scan + json.dumps(["song", asdict(row)], sort_keys=True).encode()).digest()
    with FakeSidecar(tmp_path) as peer:
        backend = backend_for(tmp_path, peer)
        session = backend.begin_generation(backend.source_identity)
        proof = {
            "source_key": backend.source_identity.source_key, "scan": scan.hex(),
            "libraries": sorted({row.library_id for row in records}),
            "counts": {"song": len({row.song_id for row in records}), "album": 0, "artist": 0},
        }
        try:
            session.prepare(proof)
            if case == "replaced_id":
                records = (replace(other, song_id="unseen"), safe)
            try:
                session.apply_batch(SyncBatch(songs=records, complete=True))
                session.reconcile(aliases)
                session.record_proof(proof, "api", {})
                session.verify()
            except ValueError:
                if case != "replaced_id":
                    raise
                assert not peer.frames_for("/v1/batch")
                return
            assert case != "replaced_id", "equal counts masked a different source ID set"
            rows = [doc for frame in peer.frames_for("/v1/batch") for doc in frame.json["rows"]]
            expected = [("1", "s7")]
            if case == "cross_library":
                expected.append(("2", "s7"))
            if case in ("ambiguous", "stale"):
                expected.insert(0, ("1", "s6"))
            assert sorted((doc["library"], doc["key"]["id"]) for doc in rows) == expected
            for doc in rows:
                assert ("Frost" in doc["aliases"]) == (case in ("unique", "cross_library"))
            assert "Quartz" not in repr(peer.frames)
        finally:
            session.release()
            backend.close()


# The fixture supplies identity evidence, never a pre-sanitized HTTP response.
CASES = [
    ("clean", "song", "Clean", "Clean", "Clean"),
    ("clean", "album", "Clean", "Clean", "Clean"),
    ("lead92", "song", "\x92Quartz", "Quartz", "Quartz"),
    ("inner10x3", "song", "Cloud\x10\x10\x10River", "Cloud River", "CloudRiver"),
    ("inner8d-space", "song", "Rain\x8d Field", "Rain Field", "RainField"),
    ("inner92", "song", "North\x92Wind", "North Wind", "NorthWind"),
    ("space-90", "album", OLD, "Quartz Echo", "QuartzEcho"),
    ("private", "song", "CanaryOne token:fixture", "Aurora", "Dawn"),
    ("private", "song", "CanaryTwo password:fixture", "Nebula", "Dusk"),
    ("private", "song", "CanaryOne token:fixture", "Aurora", "Verified Singer"),
    ("private", "song", "CanaryTwo password:fixture", "Nebula", "Verified Record"),
]


async def lookup(client, entry, kind, term):
    if entry == "native":
        return await client.get("/api/" + kind, params={
            "title" if kind == "song" else "name": term, "library_id": "1",
            "_start": "0", "_end": "2",
        })
    method, fmt = entry.split("-")
    return await client.get(f"/rest/{method}.view", params=params(
        f=fmt, query=term, songCount="2" if kind == "song" else "0",
        albumCount="2" if kind == "album" else "0", artistCount="0",
    ))


def one_result(response, entry, kind):
    assert response.status_code == 200
    if entry == "native":
        assert response.headers["x-total-count"] == "1"
        (row,) = response.json()
    elif kind == "song":
        (row,) = songs(response, entry)
    elif entry.endswith("json"):
        root = response.json()["subsonic-response"]
        assert root["status"] == "ok" and "error" not in root
        (row,) = root["searchResult" + entry[6]]["album"]
    else:
        root = ElementTree.fromstring(response.content)
        assert root.get("status") == "ok" and root.find("{*}error") is None
        (item,) = root.find("{*}searchResult" + entry[6])
        assert item.tag.split("}")[-1] in ("album", "AlbumID3", "Child")
        row = item.attrib
    return row


def evidence(reader, ident, kind, shape, **extra):
    return dict(source_key=reader.source_identity.source_key, library=1, kind=kind,
                id=ident, instance=ident, shape=shape, generation="gen-1", revision=1,
                seq=1, epoch=1, **extra)


def no_leak(response, peer, upstream, queued, caplog):
    text = response.text + repr(peer.frames) + repr(queued) + caplog.text
    text += "".join(str(call.url) for call in upstream.calls)
    if any(marker in text for marker in ("CanaryOne", "CanaryTwo", "fixture", "PrivateDisc",
                                         "token:fixture", "password:fixture")):
        pytest.fail("sensitive or unauthorized metadata escaped")
    for char in "\x92\x90\x10\x8d":
        assert char not in text and f"\\u{ord(char):04x}" not in text.lower()


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("case,term", [
    (i, term) for i, (_, _, _, display, alias) in enumerate(CASES)
    for term in dict.fromkeys([display, alias])
], ids=lambda x: str(x))
async def test_verified_hydration(tmp_path, monkeypatch, caplog, entry, case, term):
    prepare(monkeypatch)
    queued = watch_enqueue(monkeypatch)
    shape, kind, raw, display, alias = CASES[case]
    ident = "item" + str({9: 7, 10: 8}.get(case, case))
    row = song_row(ident, title=raw) if kind == "song" else album_row(ident, name=raw)
    if case == 9:
        row["artist"] = alias
    if case == 10:
        row["album"] = alias
    upstream = Upstream(World(rows={kind: [row]}))
    with FakeSidecar(tmp_path) as peer:
        peer.hit(kind, ident)
        async with edge_client(tmp_path, peer, upstream) as (client, proxy):
            reader = proxy.state.m4_backend
            extra = {"display": display, "aliases": [alias]} if shape == "private" else {}
            reader.verified_names = ([] if shape == "clean" else
                                     [evidence(reader, ident, kind, shape, **extra)])
            response = await lookup(client, entry, kind, term)
        (search,) = peer.frames_for("/v1/search")
        assert search.json["q"] == term and search.json["libraries"] == ["1"]
        assert not upstream.baseline_reads, "fallback is not enhanced recall"
        if entry == "native":
            assert upstream.id_batches and set(upstream.id_batches) == {(kind, (ident,))}
            assert all(req.headers.get("x-nd-authorization") == "Bearer caller-A"
                       for req in upstream.calls if "id" in req.url.params)
        else:
            assert upstream.object_reads and set(upstream.object_reads) == {(kind, ident)}
            assert upstream.folder_reads[-1] == (1,)
            assert all(req.url.params.get("u") == "caller" for req in upstream.calls)
        no_leak(response, peer, upstream, queued, caplog)
        result = one_result(response, entry, kind)
        field = "title" if kind == "song" or entry.startswith("search2") else "name"
        assert (result["id"], result[field]) == (ident, display)
        assert len(peer.frames_for("/v1/rank")) == len(peer.frames_for("/v1/check")) == 1


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("fixed", [False, True])
async def test_album_copy_does_not_hide_normal_song(tmp_path, monkeypatch, caplog, entry, fixed):
    prepare(monkeypatch)
    queued = watch_enqueue(monkeypatch)
    world = twins()
    world.rows["song"][0].update(album=OLD, sortAlbumName=OLD,
                                 albums=[{"id": "bad", "name": OLD}])
    world.rows["album"] = [album_row("bad", name="Disc2" if fixed else OLD)]
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as peer:
        peer.hit("song", "s6")
        peer.hit("song", "s7")
        async with edge_client(tmp_path, peer, upstream) as (client, proxy):
            reader = proxy.state.m4_backend
            reader.verified_names = [evidence(reader, "bad", "album", "space-90",
                                              current_name="Disc2" if fixed else "Quartz Echo")]
            response = await request(client, entry)
        no_leak(response, peer, upstream, queued, caplog)
        first, second = songs(response, entry)
        assert [(r["id"], r["title"]) for r in (first, second)] == [("s6", "Twin"), ("s7", "Twin")]
        assert first.get("album") in (None, "Disc2" if fixed else "Quartz Echo")
        assert second["album"] == "Disc"
        assert not upstream.baseline_reads and len(peer.frames_for("/v1/check")) == 1


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("fault", ["missing", "revoked", "wrong_id", "old_generation", "unavailable"])
async def test_private_lookup_fails_closed(tmp_path, monkeypatch, caplog, entry, fault):
    prepare(monkeypatch)
    queued = watch_enqueue(monkeypatch)
    row = song_row("p5", title=CASES[7][2])
    world = World(rows={"song": [row]})
    world.search_rows["song"] = [row]
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as peer:
        peer.hit("song", "p5")
        if fault == "unavailable":
            peer.fail("/v1/search", status=503)
        async with edge_client(tmp_path, peer, upstream) as (client, proxy):
            reader = proxy.state.m4_backend
            record = evidence(reader, "p5", "song", "private", display="Aurora", aliases=["Dawn"])
            if fault == "wrong_id":
                record.update(id="p6", instance="p6")
            if fault == "old_generation":
                record.update(generation="gen-0")
            reader.verified_names = [] if fault == "missing" else [record]
            if fault == "revoked":
                first = await lookup(client, entry, "song", "Dawn")
                no_leak(first, peer, upstream, queued, caplog)
                assert one_result(first, entry, "song")["title"] == "Aurora"
                assert peer.frames_for("/v1/check") and not upstream.baseline_reads
                reader.verified_names = []
            response = await lookup(client, entry, "song", "Dawn")
        no_leak(response, peer, upstream, queued, caplog)
        assert peer.frames_for("/v1/search")
        assert "p5" not in response.text and "Aurora" not in response.text
        assert not queued
        if response.status_code == 200:
            assert songs(response, entry) == []
        else:
            assert response.status_code == 503


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("case", [7, 8])
async def test_ordinary_query_mixed_private_fallback(tmp_path, monkeypatch, caplog, entry, case):
    prepare(monkeypatch)
    queued = watch_enqueue(monkeypatch)
    world = twins()
    world.search_rows["song"] = [
        song_row("original", title="Twin"),
        song_row("private-id", title=CASES[case][2], album="Twin"),
    ]
    upstream = Upstream(world)
    with FakeSidecar(tmp_path) as peer:
        peer.fail("/v1/search", status=503)
        async with edge_client(tmp_path, peer, upstream) as (client, _app):
            response = await request(client, entry)
        (search,) = peer.frames_for("/v1/search")
        assert search.json["q"] == "Twin"
        original_request(upstream, entry)
        assert not peer.frames_for("/v1/check") and not queued
        no_leak(response, peer, upstream, queued, caplog)
        assert "private-id" not in response.text
        if response.status_code == 200:
            page = songs(response, entry)
            assert [(r["id"], r["title"]) for r in page] in ([], [("original", "Twin")])
            if entry == "native":
                assert int(response.headers["x-total-count"]) == len(page)
        else:
            assert response.status_code == 503


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("phase", ["rank", "check"])
async def test_private_evidence_revoked_in_flight(tmp_path, monkeypatch, caplog, entry, phase):
    prepare(monkeypatch)
    queued = watch_enqueue(monkeypatch)
    row = song_row("p5", title=CASES[7][2])
    world = World(rows={"song": [row]})
    world.search_rows["song"] = [row]
    upstream = Upstream(world)
    cuts = []
    with FakeSidecar(tmp_path) as peer:
        peer.hit("song", "p5")
        async with edge_client(tmp_path, peer, upstream) as (client, proxy):
            reader = proxy.state.m4_backend
            record = evidence(reader, "p5", "song", "private", display="Aurora", aliases=["Dawn"])
            reader.verified_names = [record]

            def revoke(frame):
                cuts.append((frame.target, bool(upstream.id_batches or upstream.object_reads),
                             reader.verified_names == [record]))
                reader.verified_names = []
                if phase == "rank":
                    return {"v": 1, "rid": frame.rid, "folded": [], "order": [0]}
                return {"v": 1, "rid": frame.rid, "valid": True, "epoch": 1}

            peer.reply("/v1/" + phase, revoke)
            response = await lookup(client, entry, "song", "Dawn")
            assert cuts == [("/v1/" + phase, True, True)]
            assert reader.verified_names == [] and proxy.state.m3_epoch == 1
        (search,) = peer.frames_for("/v1/search")
        assert search.json["q"] == "Dawn" and search.json["libraries"] == ["1"]
        (rank,) = peer.frames_for("/v1/rank")
        assert [item["hit"] for item in rank.json["accepted"]] == [0]
        no_leak(response, peer, upstream, queued, caplog)
        assert "p5" not in response.text and "Aurora" not in response.text and not queued
        if response.status_code == 200:
            assert songs(response, entry) == []
        else:
            assert response.status_code == 503
