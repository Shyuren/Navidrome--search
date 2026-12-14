import runpy
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.m4_control.catalog import Catalog
from app.m4_edge.schema import DEFS, SCHEMA
from app.m4_edge.wire import Pool, validate
from app.m4_sync import admin, docs
from app.m4_sync.coordinator import Coordinator, EventLog
from app.m4_sync.shadow import ShadowMapping, Watermark, rollback_ready

rpc = SimpleNamespace(**runpy.run_path(str(Path(__file__).parents[2] / "m4/e2e/e2e_support.py")))
BIN = "/root/.cache/m4-cargo-target/debug/search-sidecar"


@pytest.fixture
def server(tmp_path):
    with rpc.Sidecar(BIN, tmp_path) as sidecar:
        yield sidecar


def connect(server):
    return Coordinator(server.admin_path, log=EventLog(server.root / "events.log"))


def stage(c, server, gen="first", parent=None):
    b = c.begin(
        gen, parent=parent, base_seq=max(0, c.log.through), schema=SCHEMA, owner=server.owner
    )
    c.batch(b, [rpc.doc("song", "s")])
    return b


def event(seq, delete=False):
    row = rpc.doc("song", "s", name="夜曲")
    return {
        "seq": seq,
        "key": row["key"],
        "op": "delete" if delete else "put",
        "doc": None if delete else [row],
    }


def publish(c, b):
    return c.publish(b, through=max(0, c.log.through), counts=[1, 0, 0])


def test_rust_delta_restart_shadow(server):
    c = connect(server)
    b = stage(c, server)
    publish(c, b)
    put = c.delta(b, [event(0)], revision=1)
    assert put == {"visible": 1, "applied": 1}
    assert c.delta(b, [event(0)], revision=1) == put
    body = c.log.receipts("first", "delta")[0][0]
    assert body["from"] == body["events"][0]["seq"] == 1
    assert c.admin.call("delta", body) == put
    with pytest.raises(admin.CoordinatorConflict):
        c.admin.call("delta", dict(body, rev=2, events=[event(3)], **{"from": 3}))
    with pytest.raises(admin.SequenceGap):
        c.delta(b, [event(2)], revision=2)
    lease = rpc.acquire(server, "first")
    assert rpc.search(server, lease, query="夜曲", min_seq=1)["hits"]
    rpc.release(server, lease)
    assert c.delta(b, [event(1, True)], revision=2)["visible"] == 2
    server.restart()
    c = connect(server)
    assert c.recover(b) == "published"
    assert c.log.replay(0) == [event(0), event(1, True)]
    catalog = Catalog.__new__(Catalog)
    catalog.sync, catalog.query, catalog.last = c, Pool(server.query_path), None
    gen, rev, seq, _ = catalog.remote()
    assert (gen, rev, seq) == ("first", 3, 2)
    catalog.query.close()
    mapping = ShadowMapping(server.root / "shadow")
    mapping.record(gen, rev, seq)
    mapping.record("sqlite", 7, 2)
    assert rollback_ready(
        Watermark(gen, rev, seq, "source", 1, "a" * 64),
        Watermark("sqlite", 7, 2, "source", 1, "a" * 64),
        mapping=mapping,
    )


def test_concurrent_generation(server):
    c = connect(server)
    a = stage(c, server)
    publish(c, a)
    b = stage(c, server, "second", "first")
    c.delta(a, [event(0)], revision=1)
    assert publish(c, b)["visible"] == 1
    lease = rpc.acquire(server, "second")
    assert rpc.search(server, lease, query="夜曲", min_seq=1)["hits"]
    rpc.release(server, lease)
    server.restart()
    c = connect(server)
    c.recover(b)
    c.delta(b, [event(1, True)], revision=1)
    assert c.log.receipts("second", "delta")[0][0]["rev"] == 3
    with pytest.raises(admin.CoordinatorConflict):
        c.delta(a, [event(2, True)], revision=2)


def test_first_queue(server):
    c = connect(server)
    b = stage(c, server)
    c.log.append([event(0)])
    assert publish(c, b)["visible"] == 1
    assert rpc.readyz(server)["seq"] == 1


def test_defaults(server):
    row = rpc.doc("song", "s")
    explicit = dict(row, works=[], credits=[], embedding_ref=None)
    assert docs.part_sha256([explicit]) == docs.part_sha256([row])
    assert docs.parts([explicit])[0].rows == [row]
    c = connect(server)
    b = c.begin("first", parent=None, base_seq=0, schema=SCHEMA, owner=server.owner)
    # Bypass the Python canonical writer for the first frame. Rust must
    # validate explicit defaults against the digest of omitted defaults.
    for payload, accepted in ((dict(explicit, unexpected=1), False), (explicit, True)):
        response = rpc.call(
            server.admin_path,
            "/v1/batch",
            admin=True,
            tx=b.tx,
            part=0,
            sha256=docs.part_sha256([row]),
            rows=[payload],
        )
        if accepted:
            assert rpc.assert_ok(response)["next_part"] == 1
        else:
            assert response.status in (400, 422)
    c.batch(b, [explicit])
    publish(c, b)


def test_boundaries():
    for seq in (-1, 0, 1, 2**63 - 2):
        assert admin.local_seq(admin.wire_seq(seq)) == seq
    for seq in (-2, True, 2**63 - 1):
        with pytest.raises(ValueError):
            admin.wire_seq(seq)


def test_lane():
    ev = {
        "lane": "work_kb",
        "start": 0,
        "end": 1,
        "role": "title",
        "relation": None,
        "related": None,
        "confidence": 2,
    }
    hit = {"key": event(0)["key"], "library": "1", "score": 1, "mask": 32, "evidence": [ev]}
    validate(hit, DEFS["Hit"])
    for bad in [dict(hit, mask=i) for i in (0, 64, 96, 128, -1)] + [
        dict(hit, unknown=1),
        dict(hit, evidence=[]),
    ]:
        with pytest.raises(ValueError):
            validate(bad, DEFS["Hit"])


def test_optional(server):
    ready = dict(rpc.readyz(server), kb_version="a" * 64)
    validate(ready, DEFS["Ready"])
    work = {
        "work_id": "id",
        "title": "title",
        "aliases": [],
        "media_type": "anime",
        "relation": "op",
        "source": "kb",
        "confidence": 950,
    }
    row = dict(
        rpc.doc("song", "s"),
        works=[work],
        credits=[{"role": "composer", "name": "abc", "aliases": []}],
    )
    docs.validate(row)
    validate(row, DEFS["Doc"])
    for bad in (
        dict(work, foo=1),
        dict(work, title="token=secret"),
        dict(work, aliases=["a"] * 17),
        dict(work, title="a" * 257),
    ):
        with pytest.raises(ValueError):
            docs.validate(dict(row, works=[bad]))
    c = connect(server)
    b = c.begin("first", parent=None, base_seq=0, schema=SCHEMA, owner=server.owner)
    c.batch(b, [row])
    publish(c, b)


def test_crash_after_delta(server):
    c = connect(server)
    b = stage(c, server)
    publish(c, b)
    body = {"gen": "first", "rev": 1, "from": 1, "events": [event(1)]}
    c.log.record("first", "delta", "1", body)
    assert c.admin.call("delta", body)["visible"] == 1
    server.restart()
    resumed = connect(server)
    resumed.recover(b)
    assert resumed.log.replay(0) == [event(0)]
    assert b.revision == 1
    assert resumed.delta(b, [event(1, True)], revision=2)["visible"] == 2


def test_unversioned_generation_isolated(server):
    c = connect(server)
    b = stage(c, server)
    publish(c, b)
    c.log.store.run(
        lambda db, e: db.execute("UPDATE writes SET k='0' WHERE op='begin'"), write=True
    )
    with pytest.raises(admin.CoordinatorUnready):
        connect(server).recover(b)


def test_projection_hook():
    from app.catalog_models import SongProjection
    from app.m4_sync.incremental import events_for

    credit = {"role": "composer", "name": "abc", "aliases": []}
    delta = SimpleNamespace(
        complete=True,
        watermark={},
        tombstones=[],
        upserts=[SongProjection("s", "夜曲", library_id=1)],
        edges=[],
    )

    def enrich(rows):
        return [dict(row, credits=[credit]) for row in rows]

    assert next(events_for(delta, {}, 0, enrich=enrich))["doc"][0]["credits"] == [credit]


def test_edge_defaults_and_version(server):
    from app.m4_edge import TantivySidecarBackend
    from app.m4_edge.wire import encode

    ready = rpc.readyz(server)
    assert encode(dict(ready, kb_version=None, embedding_model=None)) == encode(ready)
    settings = SimpleNamespace(
        navidrome_url="local",
        navidrome_user="test",
        navidrome_db_path=None,
        index_db_path=server.root / "index",
        search_sidecar_socket=server.query_path,
    )
    backend = TantivySidecarBackend(
        settings, select_entry=lambda _: server.query_path, kb_version="b" * 64
    )
    try:
        c = connect(server)
        publish(c, stage(c, server))
        assert not backend.status()["ready"]
        backend.verify_ready(dict(rpc.readyz(server), kb_version="b" * 64))
        with pytest.raises(ValueError):
            backend.verify_ready(dict(rpc.readyz(server), kb_version="c" * 64))
    finally:
        backend.close()


def test_external_advance_rejected(server):
    c = connect(server)
    b = stage(c, server)
    publish(c, b)
    c.admin.call("delta", {"gen": "first", "rev": 1, "from": 1, "events": [event(1)]})
    with pytest.raises(admin.CoordinatorUnready):
        connect(server).recover(b)


def test_snapshot_after_local_zero(server):
    c = connect(server)
    a = stage(c, server)
    publish(c, a)
    c.delta(a, [event(0)], revision=1)
    b = stage(c, server, "next", "first")
    assert c.log.receipts("next", "begin")[0][0]["base_seq"] == 1
    assert publish(c, b)["visible"] == 1
    assert rpc.readyz(server)["seq"] == 1


def test_durable_queue(server):
    c = connect(server)
    b = stage(c, server)
    assert not c.ready
    for i in range(2):
        batch = [event(i, delete=bool(i))]
        assert c.delta(b, batch, revision=i + 1)["queued"] == 1
        assert c.delta(b, batch, revision=i + 1)["queued"] == 1
    c = connect(server)
    assert not c.ready
    assert c.recover(b) == "building"
    assert publish(c, b)["visible"] == 2
    assert c.ready and b.revision == 2
    assert rpc.readyz(server)["seq"] == 2


def test_strict_defaults_and_canonical_order():
    from app.m4_edge.wire import encode

    row = rpc.doc("song", "s")
    first = {"role": "composer", "name": "甲", "aliases": ["乙", "丙"]}
    second = {"role": "lyricist", "name": "丁", "aliases": []}
    extended = dict(row, credits=[first, second])
    shuffled = dict(row, credits=[dict(reversed(list(first.items()))), second], works=[])
    assert docs.part_sha256([extended]) == docs.part_sha256([shuffled])
    assert docs.part_sha256([extended]) != docs.part_sha256([dict(row, credits=[second, first])])
    assert encode(shuffled) == docs.encode(extended)
    for bad in (
        dict(row, credits=[first] * 33),
        dict(row, credits=None),
        dict(row, credits=[dict(first, name="api_key=abc")]),
        dict(row, works=[], extra=None),
    ):
        with pytest.raises(ValueError):
            validate(bad, DEFS["Doc"])
    search = {
        "v": 1,
        "rid": "0" * 32,
        "budget_ms": 50,
        "lease": "l",
        "gen": "g",
        "min_seq": 0,
        "libraries": ["1"],
        "kinds": ["song"],
        "q": "x",
        "filters": {"ids": [], "year_min": None, "year_max": None, "genres": []},
        "limit": 1,
    }
    assert encode(dict(search, semantic_mode="off")) == encode(search)
    assert len(DEFS["Metrics"]["x-labels"]["lane"]) == 5


def test_old_event_log_replay(server):
    c = connect(server)
    c.log.append([event(0)])
    c.log.store.run(lambda db, e: db.execute("DROP TABLE wire_v1"), write=True)
    c = connect(server)
    b = stage(c, server)
    assert publish(c, b)["visible"] == 1
    assert c.log.replay(0) == [event(0)]
    assert rpc.readyz(server)["seq"] == 1


def test_two_writers_during_rebuild(server):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    c = connect(server)
    a = stage(c, server)
    publish(c, a)
    b = stage(c, server, "second", "first")
    barrier = Barrier(2)

    def write(title):
        other = connect(server)
        build = other._build("first")
        change = event(0)
        change["doc"][0]["name"] = title
        barrier.wait(timeout=5)
        try:
            other.delta(build, [change], revision=1)
            return title
        except admin.CoordinatorConflict:
            return None

    with ThreadPoolExecutor(max_workers=2) as executor:
        winners = list(filter(None, executor.map(write, ["夜曲", "明月"])))
    assert len(winners) == 1
    assert publish(c, b)["visible"] == 1
    lease = rpc.acquire(server, "second")
    assert rpc.search(server, lease, query=winners[0], min_seq=1)["hits"]
    rpc.release(server, lease)


def test_r1_forward_replay(server):
    c = connect(server)
    publish(c, stage(c, server))
    b = stage(c, server, "second", "first")
    put = c.delta(b, [event(0)], revision=1)
    assert c.delta(b, [event(0)], revision=1) == put
    assert len(c.log.receipts("first", "delta")) == 1


def test_r1_forward_batches(server):
    c = connect(server)
    publish(c, stage(c, server))
    b = stage(c, server, "second", "first")
    for i in range(3):
        assert c.delta(b, [event(i)], revision=i + 1)["visible"] == i + 1
    server.restart()
    c = connect(server)
    c.recover(b)
    assert b.revision == 3
    assert c.delta(b, [event(0)], revision=1)["visible"] == 1
    assert c.catch_up(b) == 2
    assert publish(c, b)["visible"] == 3


def test_r1_stale_batch(server):
    c = connect(server)
    publish(c, stage(c, server))
    b = stage(c, server, "second", "first")
    c.delta(b, [event(0)], revision=1)
    with pytest.raises(admin.CoordinatorConflict):
        c.delta(b, [event(1)], revision=1)
    assert c.log.through == 0


@pytest.mark.parametrize("legacy", [False, True])
def test_r1_retired(server, legacy):
    c = connect(server)
    a = stage(c, server)
    publish(c, a)
    b = stage(c, server, "second", "first")
    publish(c, b)
    if legacy:
        c.log.store.run(
            lambda db, e: db.execute("UPDATE writes SET k='0' WHERE gen='first' AND op='begin'"),
            write=True,
        )
    server.restart()
    c = connect(server)
    with pytest.raises(admin.CoordinatorUnready):
        c.recover(a)
    assert c.ready and c.log.recovering() is None
    c.delta(b, [event(0)], revision=1)
    assert publish(c, stage(c, server, "third", "second"))["visible"] == 1


@pytest.mark.parametrize("field", ["kb_version", "embedding_model"])
def test_r1_event_fields(server, field):
    import json

    frozen = json.loads(Path("contracts/m4/v1.schema.json").read_text())["$defs"]
    ready = rpc.readyz(server)
    validate(dict(ready, **{field: "a" * 64}), DEFS["Ready"])
    assert DEFS["Ready"]["properties"].keys() == frozen["Ready"]["properties"].keys()
    c = connect(server)
    b = stage(c, server)
    publish(c, b)
    bad = dict(event(1), **{field: "a" * 64})
    reply = rpc.call(server.admin_path, "/v1/delta", admin=True, gen="first",
                     rev=b.physical, events=[bad], **{"from": 1})
    assert reply.status == 422
    with pytest.raises(ValueError):
        validate(bad, DEFS["Event"])
    assert DEFS["Event"]["properties"].keys() == frozen["Event"]["properties"].keys()


@pytest.mark.asyncio
async def test_r1_sqlite_shadow(tmp_path):
    from app.m4_sync import shadow

    db = SimpleNamespace(**runpy.run_path(str(Path(__file__).parents[2] / "test_m3_delta_db.py")))
    source, writer = db.make_source(tmp_path)
    try:
        backend, cp = await db.build(tmp_path, source)
        mapping = ShadowMapping(tmp_path / "map")
        for seq, title in enumerate(("晴天", "夜曲"), 1):
            delta = db.delta_for(backend, cp, title=title)
            new = shadow.apply(backend, delta, cp["generation"], mapping=mapping, seq=seq)
            assert new == backend.delta_checkpoint() == shadow.recover(backend, mapping=mapping)
            assert new["generation"] != cp["generation"]
            assert mapping.physical(seq) == (new["generation"], new["revision"])
            assert "s00000" in db.ids(backend, title)
            cp = new
    finally:
        writer.close()


def test_r1_forward_publish(server):
    c = connect(server)
    a = stage(c, server)
    publish(c, a)
    b = stage(c, server, "second", "first")
    c.delta(a, [event(0)], revision=1)
    reply = c.delta(b, [event(1)], revision=1)
    publish(c, b)
    c = connect(server)
    c.recover(b)
    with pytest.raises(admin.CoordinatorConflict):
        c.delta(b, [event(2)], revision=1)
    assert c.delta(b, [event(1)], revision=1) == reply
    assert c.delta(b, [event(2)], revision=2)["visible"] == 3


@pytest.mark.asyncio
async def test_r1_shadow_baseline(tmp_path):
    from app.m4_sync import shadow

    db = SimpleNamespace(**runpy.run_path(str(Path(__file__).parents[2] / "test_m3_delta_db.py")))
    source, writer = db.make_source(tmp_path)
    try:
        backend, cp = await db.build(tmp_path, source)
        mapping = ShadowMapping(tmp_path / "map")
        mapping.record(cp["generation"], cp["revision"], 0)
        delta = db.delta_for(backend, cp)
        with pytest.raises(shadow.ShadowMismatch):
            shadow.apply(backend, delta, cp["generation"], mapping=mapping, seq=2)
        assert backend.delta_checkpoint()["generation"] == cp["generation"]
        new = shadow.apply(backend, delta, cp["generation"], mapping=mapping, seq=1)
        fake = SimpleNamespace(apply_catalog_delta=lambda *_: new, delta_checkpoint=lambda: new)
        with pytest.raises(shadow.ShadowMismatch):
            shadow.apply(fake, db.delta_for(backend, cp, title="错误"), cp["generation"],
                         mapping=mapping, seq=1)
        mapping.record("rust", 2, 1)
        assert rollback_ready(
            Watermark("rust", 2, 1, "source", 1, "a" * 64),
            Watermark(new["generation"], new["revision"], 1, "source", 1, "a" * 64),
            mapping=mapping,
        )
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_r2_mapping_failure_stays_closed(tmp_path, monkeypatch):
    from app.m4_sync import shadow

    db = SimpleNamespace(**runpy.run_path(str(Path(__file__).parents[2] / "test_m3_delta_db.py")))
    source, writer = db.make_source(tmp_path)
    try:
        backend, cp = await db.build(tmp_path, source)
        mapping = ShadowMapping(tmp_path / "map")
        mapping.record(cp["generation"], cp["revision"], 0)

        def fail_record(*args, **kwargs):
            raise OSError("mapping write failed")

        with monkeypatch.context() as patch:
            patch.setattr(mapping, "record", fail_record)
            with pytest.raises(shadow.ShadowUnavailable):
                shadow.apply(backend, db.delta_for(backend, cp), cp["generation"], mapping=mapping, seq=1)
        tip = backend.delta_checkpoint()
        assert tip["generation"] != cp["generation"]
        mapping = ShadowMapping(mapping.path)
        # Even filling the missing row cannot certify the failed publication.
        mapping.record(tip["generation"], tip["revision"], 1)
        with pytest.raises(shadow.ShadowMismatch):
            shadow.apply(backend, db.delta_for(backend, tip, title="夜曲"), tip["generation"],
                         mapping=mapping, seq=2)
        assert backend.delta_checkpoint() == tip
        mapping.record("rust", 2, 1)
        assert not rollback_ready(
            Watermark("rust", 2, 1, "source", 1, "a" * 64),
            Watermark(tip["generation"], tip["revision"], 1, "source", 1, "a" * 64),
            mapping=ShadowMapping(mapping.path),
        )
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_r2_wrong_title_stays_closed(tmp_path):
    from app.m4_sync import shadow

    db = SimpleNamespace(**runpy.run_path(str(Path(__file__).parents[2] / "test_m3_delta_db.py")))
    source, writer = db.make_source(tmp_path)
    try:
        backend, cp = await db.build(tmp_path, source)
        mapping = ShadowMapping(tmp_path / "map")
        mapping.record(cp["generation"], cp["revision"], 0)

        def wrong_title(delta, generation):
            return backend.apply_catalog_delta(db.delta_for(backend, cp, title="错误歌名"), generation)

        faulty = SimpleNamespace(apply_catalog_delta=wrong_title, delta_checkpoint=backend.delta_checkpoint)
        with pytest.raises(shadow.ShadowMismatch):
            shadow.apply(faulty, db.delta_for(backend, cp), cp["generation"], mapping=mapping, seq=1)
        assert "s00000" in db.ids(backend, "错误歌名")
        tip = backend.delta_checkpoint()
        mapping = ShadowMapping(mapping.path)
        # Even filling the missing row cannot certify the failed publication.
        mapping.record(tip["generation"], tip["revision"], 1)
        with pytest.raises(shadow.ShadowMismatch):
            shadow.apply(backend, db.delta_for(backend, tip, title="夜曲"), tip["generation"],
                         mapping=mapping, seq=2)
        assert backend.delta_checkpoint() == tip
        mapping.record("rust", 2, 1)
        assert not rollback_ready(
            Watermark("rust", 2, 1, "source", 1, "a" * 64),
            Watermark(tip["generation"], tip["revision"], 1, "source", 1, "a" * 64),
            mapping=ShadowMapping(mapping.path),
        )
    finally:
        writer.close()


@pytest.mark.asyncio
async def test_r3_post_digest_corruption_survives_repair(tmp_path, monkeypatch):
    from dataclasses import replace

    from app import catalog_delta
    from app.m4_sync import shadow

    db = SimpleNamespace(**runpy.run_path(str(Path(__file__).parents[2] / "test_m3_delta_db.py")))
    source, writer = db.make_source(tmp_path)
    try:
        backend, cp = await db.build(tmp_path, source)
        path = tmp_path / "map"
        mapping = ShadowMapping(path)
        mapping.record(cp["generation"], cp["revision"], 0)
        original = catalog_delta.delta_batch

        def corrupt(delta):
            batch = original(delta)
            return replace(batch, songs=(replace(batch.songs[0], title="错误歌名"),))

        with monkeypatch.context() as patch:
            patch.setattr(catalog_delta, "delta_batch", corrupt)
            with pytest.raises(shadow.ShadowMismatch):
                shadow.apply(backend, db.delta_for(backend, cp), cp["generation"], mapping=mapping, seq=1)
        assert "s00000" in db.ids(backend, "错误歌名")
        tip = backend.delta_checkpoint()
        mapping.record(tip["generation"], tip["revision"], 1)
        for seq, identity, title in ((2, "s00001", "夜曲"), (3, "s00000", "晴天")):
            delta = db.delta_for(backend, tip, title=title)
            delta = replace(delta, upserts=(replace(delta.upserts[0], song_id=identity),))
            with pytest.raises(shadow.ShadowMismatch):
                shadow.apply(backend, delta, tip["generation"], mapping=ShadowMapping(path), seq=seq)
            # Even an independent catalog writer and backfilled mapping cannot clear the fence.
            tip = backend.apply_catalog_delta(delta, tip["generation"])
            assert "s00000" in db.ids(backend, "错误歌名" if seq == 2 else "晴天")
            mapping.record(tip["generation"], tip["revision"], seq)
            mapping.record("rust", seq, seq)
            left = Watermark("rust", seq, seq, "source", 1, "a" * 64)
            right = Watermark(tip["generation"], tip["revision"], seq, "source", 1, "a" * 64)
            assert not rollback_ready(left, right, mapping=ShadowMapping(path))
            with pytest.raises(shadow.ShadowMismatch):
                shadow.strict_cut(left, right, seq, mapping=ShadowMapping(path), current_epoch=1, max_lag=0)
            with pytest.raises(shadow.ShadowMismatch):
                shadow.recover(backend, mapping=ShadowMapping(path))
    finally:
        writer.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["rollback", "cut", "recover", "apply"])
async def test_r3_recheck_before_repair(tmp_path, entry):
    from app.m4_sync import shadow

    db = SimpleNamespace(**runpy.run_path(str(Path(__file__).parents[2] / "test_m3_delta_db.py")))
    source, writer = db.make_source(tmp_path)
    try:
        backend, cp = await db.build(tmp_path, source)
        path = tmp_path / "map"
        mapping = ShadowMapping(path)
        tip = shadow.apply(backend, db.delta_for(backend, cp), cp["generation"], mapping=mapping, seq=1)
        mapping.record("rust", 1, 1)
        left = Watermark("rust", 1, 1, "source", 1, "a" * 64)
        right = Watermark(tip["generation"], tip["revision"], 1, "source", 1, "a" * 64)
        assert rollback_ready(left, right, mapping=ShadowMapping(path))
        with backend.read_lease() as lease:
            catalog = lease.scope.directory / lease.generation_id / "catalog.db"

        def rename(title):
            with db.closing(db.sqlite3.connect(catalog)) as conn, conn:
                conn.execute("UPDATE catalog_entity SET name=? WHERE upstream_id='s00000'", (title,))

        rename("错误歌名")
        mapping = ShadowMapping(path)
        if entry == "rollback":
            assert not rollback_ready(left, right, mapping=mapping)
        else:
            with pytest.raises(shadow.ShadowMismatch):
                if entry == "cut":
                    shadow.strict_cut(left, right, 1, mapping=mapping, current_epoch=1, max_lag=0)
                elif entry == "recover":
                    shadow.recover(backend, mapping=mapping)
                else:
                    repair = db.replace(db.delta_for(backend, tip), boundary_digest="repair")
                    shadow.apply(backend, repair, tip["generation"], mapping=mapping, seq=2)
        with mapping.open() as conn:
            assert conn.execute("SELECT id FROM tainted").fetchall() == [(1,)]
        rename("晴天")
        assert not rollback_ready(left, right, mapping=ShadowMapping(path))
    finally:
        writer.close()
