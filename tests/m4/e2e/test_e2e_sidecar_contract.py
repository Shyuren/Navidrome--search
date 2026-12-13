"""Locked T-18 E2E: real Rust binary against the frozen Python Edge.

Every test here starts the compiled ``search-sidecar serve`` binary, speaks the
private Linux UDS v1 transport and then drives the real ``app.m4_edge`` catalog
backend / proxy entries.  The Rust build is never triggered from the locked
suite; a missing binary fails cleanly with the T-18 message from
``e2e_support.require_sidecar``.

Frozen outcomes::

    * ``query.sock``/``admin.sock`` are 0660 inside a 0750 run directory and the
      server's real ``SO_PEERCRED`` UID is checked against the allowlist.
    * ``begin -> batch -> publish -> acquire -> search -> rank -> check ->
      release`` works over the real sockets with integer ``rev``/``seq``/``epoch``
      and the single-batch chain digest ``sha256(bytes.fromhex(part_sha))``.
    * ``/readyz`` never reports an unpublished generation and ``/metrics`` keeps
      labels to method/kind/outcome/lane (no entity, query or request id).
    * optional M5 projection fields (``works``/``credits``/``embedding_ref``)
      and ``semantic_mode`` are accepted and never change authorization.
    * the Python ``TantivySidecarBackend`` plus the six entries return only the
      caller-authorized, hydrated rows; user-private fields stay online.
"""

import json
import os
import re
import secrets
import socket
import subprocess

from e2e_control import edge_fixtures
from e2e_support import (
    ADMIN_BUDGET_MS,
    LABEL_ENUMS,
    QUERY_BUDGET_MS,
    Sidecar,
    acquire,
    assert_ok,
    begin,
    build_generation,
    call,
    chain_digest,
    check,
    doc,
    edge,
    key,
    metrics,
    metrics_labels,
    part_sha,
    peer_credentials,
    publish,
    rank,
    readyz,
    release,
    require_sidecar,
    schema_hex,
    search,
    send_batch,
    sidecar_owner_for,
)

HEX64 = re.compile(r"[0-9a-f]{64}")


def test_serve_creates_private_sockets_and_real_peercred(sidecar):
    sidecar.assert_sockets()
    pid, uid, gid = peer_credentials(sidecar.query_path)
    assert pid == sidecar.proc.pid, "client view of SO_PEERCRED must be the server"
    assert uid == os.geteuid() and gid >= 0
    assert sidecar.proc.poll() is None


def test_foreign_uid_is_denied_by_peercred(tmp_path):
    foreign = str(os.geteuid() + 1)
    process = Sidecar(require_sidecar(), tmp_path, uid_allowlist=foreign)
    process.start(wait_ready=False)
    try:
        request = (
            b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
            b"Content-Length: 0\r\n\r\n"
        )
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(3.0)
            sock.connect(str(process.query_path))
            sock.sendall(request)
            data = sock.recv(4096)
        if data:
            status = data.split(b"\r\n", 1)[0]
            assert b" 403 " in status, f"foreign peer must be denied, got {status!r}"
        else:
            assert data == b"", "foreign peer must be closed or denied"
    finally:
        process.close()


def test_readyz_is_unready_before_publish_and_metrics_stay_low_cardinality(sidecar):
    state = readyz(sidecar)
    assert state["v"] == 1
    assert state["ready"] is False and state["reason"] != "ok" and state["gen"] is None
    assert type(state["seq"]) is int and type(state["lag_ms"]) is int
    assert HEX64.fullmatch(state["schema"])

    reply = metrics(sidecar)
    assert reply.status == 200
    assert reply.headers["content-type"].startswith("text/plain")
    assert "version=0.0.4" in reply.headers["content-type"]
    assert "# TYPE sidecar_up gauge" in reply.text.splitlines()
    assert "# TYPE sidecar_requests_total counter" in reply.text.splitlines()
    families = {}
    for name, labels, _value in metrics_labels(reply.text):
        families[name] = families.get(name, 0) + 1
        assert set(labels) <= set(LABEL_ENUMS) | {"le"}, labels
        for label, value in labels.items():
            if label in LABEL_ENUMS:
                assert value in LABEL_ENUMS[label], (label, value)
        assert not re.search(r"([0-9a-f]{32}|晴天|/v1/)", reply.text)
    assert families and max(families.values()) <= 4096, "label cardinality must stay bounded"


def test_write_and_query_cycle_over_the_real_sockets(sidecar):
    gen = "gen" + secrets.token_hex(8)
    tx = begin(sidecar, gen)
    assert begin(sidecar, gen) == tx, "begin is idempotent per generation"

    foreign = call(
        sidecar.admin_path, "/v1/begin", admin=True, gen="gen" + secrets.token_hex(8),
        parent=None, base_seq=0, schema=schema_hex(), owner=secrets.token_hex(32))
    assert foreign.status == 403, "a generation must carry the data directory owner"

    first = send_batch(sidecar, tx, 0, [
        doc("song", "s1", name="晴天", edges=[edge("album", "a1")]),
    ])
    second = send_batch(sidecar, tx, 1, [
        doc("album", "a1", name="叶惠美"),
        doc("artist", "ar1", name="周杰伦"),
    ])
    published = publish(sidecar, tx, [first, second], counts=(1, 1, 1))
    assert published["gen"] == gen and type(published["visible"]) is int

    status = assert_ok(call(sidecar.admin_path, "/v1/status", admin=True, tx=tx))
    assert status["state"] == "published" and status["next_part"] == 2
    assert status["digest"] == chain_digest([first, second])

    state = readyz(sidecar)
    assert state["ready"] is True and state["reason"] == "ok" and state["gen"] == gen

    over_budget = call(sidecar.query_path, "/v1/acquire", gen=gen,
                       budget_ms=QUERY_BUDGET_MS + 1)
    # The wire accepts U. The server clamps the effective deadline to 100 ms.
    lease = assert_ok(over_budget)
    assert lease["gen"] == gen and lease["lease"]
    for field in ("rev", "seq", "ttl_ms"):
        assert type(lease[field]) is int and lease[field] >= 0
    assert lease["ttl_ms"] > 0

    found = search(sidecar, lease)
    assert (found["gen"], found["rev"]) == (lease["gen"], lease["rev"])
    assert type(found["seq"]) is int
    ids = [hit["key"]["id"] for hit in found["hits"]]
    assert ids and "s1" in ids
    assert all(hit["library"] == "1" for hit in found["hits"])
    hit = found["hits"][0]
    assert hit["evidence"] and all(
        type(item["start"]) is int and type(item["end"]) is int for item in hit["evidence"])

    accepted = [{"hit": index, "proof": [0], "primary_complete": True}
                for index, _hit in enumerate(found["hits"])]
    ordered = rank(sidecar, lease, accepted)
    assert set(ordered["order"]) <= set(range(len(found["hits"])))
    for pair in ordered["folded"]:
        assert pair["kept"] in ordered["order"] and pair["dropped"] not in ordered["order"]

    verified = check(sidecar, lease, [("song", "s1")])
    assert verified["valid"] is True and type(verified["epoch"]) is int

    assert release(sidecar, lease).json["released"] in (True, False)
    assert release(sidecar, lease).status == 200, "release stays idempotent"


def test_invalid_batches_and_publish_conflicts_are_bounded(sidecar):
    tx = begin(sidecar, "gen" + secrets.token_hex(8))
    rows = [doc("song", "s1")]

    wrong_sha = call(sidecar.admin_path, "/v1/batch", admin=True, tx=tx, part=0,
                     sha256="0" * 64, rows=rows)
    assert wrong_sha.status == 422, wrong_sha.text

    gap = call(sidecar.admin_path, "/v1/batch", admin=True, tx=tx, part=3,
               sha256=part_sha(rows), rows=rows)
    assert gap.status == 409, gap.text

    digest = send_batch(sidecar, tx, 0, rows)
    assert digest == part_sha(rows)
    conflict = call(sidecar.admin_path, "/v1/publish", admin=True, tx=tx, parent=None,
                    through=0, counts=[1, 0, 0], digest="0" * 64)
    assert conflict.status == 409, conflict.text

    unknown = call(sidecar.admin_path, "/v1/begin", admin=True,
                   gen="gen" + secrets.token_hex(8), parent=None, base_seq=0,
                   schema="a" * 64, owner="b" * 64, extra=True)
    assert (unknown.status, unknown.json["error"]) == (422, "schema"), unknown.text

    fractional = call(sidecar.admin_path, "/v1/status", admin=True, tx=tx, budget_ms=1.5)
    assert (fractional.status, fractional.json["error"]) == (422, "schema"), fractional.text

    over_budget = call(sidecar.admin_path, "/v1/status", admin=True, tx=tx,
                       budget_ms=ADMIN_BUDGET_MS + 1)
    assert assert_ok(over_budget)["next_part"] == 1

    assert QUERY_BUDGET_MS < ADMIN_BUDGET_MS


def test_delta_delete_removes_the_hit_and_survives_restart(sidecar):
    rows = [doc("song", "s1", name="晴天"), doc("song", "s2", name="龙卷风")]
    gen1, _tx1, _h1, published = build_generation(sidecar, rows, counts=(2, 0, 0))
    base = published["visible"]
    assert type(base) is int

    # A delta always targets the published active generation at its current rev
    # and starts from the durable watermark plus one.
    seq = base + 1
    lease1 = acquire(sidecar, gen1)
    try:
        rev = lease1["rev"]
        assert lease1["seq"] == base
    finally:
        release(sidecar, lease1)
    delta = assert_ok(call(
        sidecar.admin_path, "/v1/delta", admin=True, gen=gen1, rev=rev,
        **{"from": seq},
        events=[{"seq": seq, "key": key("song", "s1"), "op": "delete", "doc": None}]))
    assert delta["applied"] == 1 and delta["visible"] == seq

    gen2 = "gen" + secrets.token_hex(8)
    tx2 = begin(sidecar, gen2, parent=gen1, base_seq=seq)
    carried = send_batch(sidecar, tx2, 0, [doc("song", "s2", name="龙卷风")])
    published2 = publish(sidecar, tx2, [carried], parent=gen1, through=seq, counts=(1, 0, 0))
    assert published2["gen"] == gen2

    lease = acquire(sidecar, gen2)
    surviving = search(sidecar, lease, query="龙卷风")
    assert "s2" in [hit["key"]["id"] for hit in surviving["hits"]]
    release(sidecar, lease)
    lease = acquire(sidecar, gen2)
    assert "s1" not in json.dumps(search(sidecar, lease), ensure_ascii=False)
    assert check(sidecar, lease, [("song", "s1")])["valid"] is False
    release(sidecar, lease)

    sidecar.restart()
    state = readyz(sidecar)
    assert state["ready"] is True and state["gen"] == gen2
    lease = acquire(sidecar, gen2)
    assert "s1" not in json.dumps(search(sidecar, lease), ensure_ascii=False), \
        "a confirmed deletion never resurrects after a restart"
    assert check(sidecar, lease, [("song", "s1")])["valid"] is False
    release(sidecar, lease)


def test_m5_optional_projection_fields_are_transparent(sidecar):
    projection = doc(
        "song", "s1", name="晴天",
        works=[{"work_id": "w1", "title": "晴天", "aliases": [], "media_type": "other",
                "relation": "other", "source": "tag", "confidence": 900}],
        credits=[{"role": "composer", "name": "周杰伦", "aliases": []}],
        embedding_ref={"model_id": "m1", "dim": 512, "quant": "int8", "vector_id": "v1"},
    )
    other = doc("song", "s2", library="2", name="晴天")
    gen, tx, hashes, _reply = build_generation(
        sidecar, [projection, other], counts=(2, 0, 0))
    lease = acquire(sidecar, gen)
    try:
        found = search(sidecar, lease, min_seq=0)
        assert "s1" in [hit["key"]["id"] for hit in found["hits"]]
        assert type(found["seq"]) is int
        repeated = call(
            sidecar.query_path, "/v1/search", lease=lease["lease"], gen=lease["gen"],
            min_seq=0, libraries=["1"], kinds=["song"], q="晴天",
            filters={"ids": [], "year_min": None, "year_max": None, "genres": []}, limit=10)
        assert repeated.status == 409, repeated.text
    finally:
        release(sidecar, lease)
    lease = acquire(sidecar, gen)
    try:
        # The optional fields never widen the caller's library scope.
        narrowed = search(sidecar, lease, libraries=["2"])
        assert [hit["key"]["id"] for hit in narrowed["hits"]] == ["s2"]
    finally:
        release(sidecar, lease)
    lease = acquire(sidecar, gen)
    try:
        # semantic_mode is part of the frozen request and defaults to off.
        semantic = assert_ok(call(
            sidecar.query_path, "/v1/search", lease=lease["lease"], gen=lease["gen"],
            min_seq=0, libraries=["1"], kinds=["song"], q="晴天",
            filters={"ids": [], "year_min": None, "year_max": None, "genres": []},
            limit=5, semantic_mode="off"))
        assert semantic["hits"]
    finally:
        release(sidecar, lease)
    lease = acquire(sidecar, gen)
    try:
        rejected = call(
            sidecar.query_path, "/v1/search", lease=lease["lease"], gen=lease["gen"],
            min_seq=0, libraries=["1"], kinds=["song"], q="晴天",
            filters={"ids": [], "year_min": None, "year_max": None, "genres": []},
            limit=5, semantic_mode="unsupported")
        assert (rejected.status, rejected.json["error"]) == (422, "schema")
    finally:
        release(sidecar, lease)
        assert tx and hashes


def test_probe_subcommand_reports_health(sidecar, tmp_path):
    binary = require_sidecar()
    unpublished = subprocess.run(
        [str(binary), "probe", "--sock", str(sidecar.query_path)],
        check=False, capture_output=True, timeout=10)
    assert unpublished.returncode != 0
    build_generation(sidecar, [doc("song", "s1")], counts=(1, 0, 0))
    healthy = subprocess.run(
        [str(binary), "probe", "--sock", str(sidecar.query_path)],
        check=False, capture_output=True, timeout=10)
    assert healthy.returncode == 0, healthy.stderr.decode("utf-8", "replace")
    missing = subprocess.run(
        [str(binary), "probe", "--sock", str(tmp_path / "absent.sock")],
        check=False, capture_output=True, timeout=10)
    assert missing.returncode != 0, "probe must fail closed without a live socket"


def _projection_rows(world):
    """Turn the T-17 Navidrome double rows into catalog projections."""
    from app.catalog_models import (
        AlbumProjection,
        ArtistEdge,
        ArtistProjection,
        SongProjection,
    )

    songs = [
        SongProjection(
            song_id=row["id"], title=row["title"], artist=row.get("artist", ""),
            album=row.get("album", ""), library_id=int(row["musicFolderId"]),
            album_id=row.get("albumId"), year=row.get("year"),
            duration_ms=(row["duration"] * 1000) if row.get("duration") is not None else None,
        )
        for row in world.rows["song"]
    ]
    albums = [
        AlbumProjection(
            album_id=row["id"], name=row["name"], artist=row.get("artist", ""),
            library_id=int(row["musicFolderId"]), release_date=row.get("releaseDate"),
        )
        for row in world.rows["album"]
    ]
    artists = [
        ArtistProjection(
            artist_id=row["id"], name=row["name"], library_id=int(row["musicFolderId"]),
        )
        for row in world.rows["artist"]
    ]
    edges = [
        ArtistEdge(
            artist_id=row["artistId"], entity_id=row["id"], entity_kind="song",
            role="main", library_id=int(row["musicFolderId"]),
        )
        for row in world.rows["song"] if row.get("artistId")
    ]
    edges += [
        ArtistEdge(
            artist_id=row["artistId"], entity_id=row["id"], entity_kind="album",
            role="album-artist", library_id=int(row["musicFolderId"]),
        )
        for row in world.rows["album"] if row.get("artistId")
    ]
    return songs, albums, artists, edges


def _sync_epoch(sidecar, generation, app):
    """Align the coordinator epoch with the epoch the real binary stamps."""
    lease = acquire(sidecar, generation)
    try:
        epoch = check(sidecar, lease, [("song", "s1")])["epoch"]
    finally:
        release(sidecar, lease)
    assert type(epoch) is int and epoch >= 0
    app.state.m3_epoch = epoch
    return epoch


def _publish_world_index(tmp_path, sidecar, world):
    edge_world = edge_fixtures()
    from app.search_backend import create_search_backend

    settings = edge_world.make_settings(tmp_path, sidecar)
    backend = create_search_backend(settings)
    try:
        songs, albums, artists, edges = _projection_rows(world)
        session = backend.begin_generation(backend.source_identity)
        libraries = sorted({row.library_id for row in (*songs, *albums, *artists)})
        session.prepare({
            "source_key": backend.source_identity.source_key,
            "libraries": libraries,
            "counts": {"song": len(songs), "album": len(albums), "artist": len(artists)},
        })
        session.upsert_songs(songs)
        session.upsert_albums(albums)
        session.upsert_artists(artists)
        session.upsert_edges(edges[:1])
        session.upsert_edges(edges)  # Overlapping credits must not resend physical rows.
        verified = session.verify()
        assert verified.verified is True
        manifest = backend.publish_generation(session)
        assert manifest.verified and manifest.generation_id
        return manifest.generation_id
    finally:
        backend.close()


async def test_python_backend_and_native_entries_return_authorized_rows(
        tmp_path, monkeypatch):
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    edge_world = edge_fixtures()
    world = edge_world.World(allowed=(1,))
    upstream = edge_world.Upstream(world)
    process = Sidecar(require_sidecar(), tmp_path / "sidecar")
    process.owner = sidecar_owner_for(edge_world.make_settings(tmp_path, process))
    process.start()
    try:
        generation = _publish_world_index(tmp_path, process, world)
        assert readyz(process)["gen"] == generation
        async with edge_world.edge_client(tmp_path, process, upstream) as (client, app):
            _sync_epoch(process, generation, app)
            song = await client.get("/api/song", params={
                "title": "晴天", "_start": "0", "_end": "2", "library_id": "1"})
            assert song.status_code == 200
            rows = song.json()
            assert [row["id"] for row in rows] == ["s1"]
            assert rows[0]["musicFolderId"] == "1"
            assert rows[0]["playCount"] == 7

            album = await client.get("/api/album", params={"name": "叶惠美", "library_id": "1"})
            assert album.status_code == 200
            assert [row["id"] for row in album.json()] == ["a1"]

            artist = await client.get("/api/artist", params={"name": "周杰伦", "library_id": "1"})
            assert artist.status_code == 200
            assert [row["id"] for row in artist.json()] == ["ar1"]
        assert "s2" not in json.dumps([row for row in upstream.object_reads], default=str)
    finally:
        process.close()


async def test_python_backend_and_subsonic_entries_return_authorized_rows(
        tmp_path, monkeypatch):
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    edge_world = edge_fixtures()
    world = edge_world.World(allowed=(1,))
    upstream = edge_world.Upstream(world)
    process = Sidecar(require_sidecar(), tmp_path / "sidecar")
    process.owner = sidecar_owner_for(edge_world.make_settings(tmp_path, process))
    process.start()
    creds = {"u": "caller", "t": "token", "s": "salt", "c": "client", "v": "1.16.1"}
    try:
        generation = _publish_world_index(tmp_path, process, world)
        async with edge_world.edge_client(tmp_path, process, upstream) as (client, app):
            _sync_epoch(process, generation, app)
            for op in ("search3", "search2"):
                response = await client.get(
                    f"/rest/{op}", params={**creds, "f": "json", "query": "晴天"})
                assert response.status_code == 200
                root = response.json()["subsonic-response"]
                assert root["status"] == "ok", root
                groups = root[f"searchResult{op[-1]}"] if op == "search3" else root["searchResult2"]
                ids = [row["id"] for row in groups["song"]]
                assert ids == ["s1"], (op, ids)
                assert groups["song"][0]["playCount"] == 7

            legacy = await client.get(
                "/rest/search", params={**creds, "f": "json", "any": "晴天",
                                        "query": "晴天"})
            assert legacy.status_code == 200
            root = legacy.json()["subsonic-response"]
            if root["status"] == "ok":
                text = json.dumps(root, ensure_ascii=False)
                assert "s2" not in text, "authorization must exclude library 2"
            else:
                assert root["error"]["code"] == 0, "a controlled, non-leaking failure"
    finally:
        process.close()


def test_publish_recovers_after_a_kill_during_build(sidecar):
    one = [doc("song", "s1", name="晴天")]
    two = [doc("song", "s2", name="龙卷风")]
    gen1, _tx, _h, published = build_generation(sidecar, one, counts=(1, 0, 0))
    base = published["visible"]

    gen2 = "gen" + secrets.token_hex(8)
    tx2 = begin(sidecar, gen2, parent=gen1, base_seq=base)
    first = send_batch(sidecar, tx2, 0, two)
    assert first == part_sha(two)

    sidecar.restart()
    state = readyz(sidecar)
    assert state["ready"] is True and state["gen"] == gen1, \
        "an unfinished generation is never served"
    assert call(sidecar.query_path, "/v1/acquire", gen=gen2).status == 409, \
        "unpublished generations cannot be leased"

    status = assert_ok(call(sidecar.admin_path, "/v1/status", admin=True, tx=tx2))
    assert status["state"] in {"building", "verified", "aborted"}
    if status["state"] == "aborted":
        # The binary isolated the interrupted build; start a clean replacement.
        gen2 = "gen" + secrets.token_hex(8)
        tx2 = begin(sidecar, gen2, parent=gen1, base_seq=base)
        first = send_batch(sidecar, tx2, 0, two)
        second = send_batch(sidecar, tx2, 1, [doc("album", "a1", name="叶惠美")])
    else:
        assert status["next_part"] == 1, "an acknowledged part survives the kill"
        second = send_batch(sidecar, tx2, 1, [doc("album", "a1", name="叶惠美")])
    published2 = publish(sidecar, tx2, [first, second], parent=gen1, through=base,
                         counts=(1, 1, 0))
    assert published2["gen"] == gen2
    assert readyz(sidecar)["gen"] == gen2
