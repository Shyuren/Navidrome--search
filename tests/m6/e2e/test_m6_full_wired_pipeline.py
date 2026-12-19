"""Run both retained generations on private Rust sockets with real album bindings."""

import time
from contextlib import ExitStack, closing
from hashlib import sha256
from types import SimpleNamespace

import pytest

from app.config import Settings
from app.m4_sync.coordinator import Coordinator, EventLog
from app.m4_sync.m6_poll import poll
from app.m5_kb import m6_album as album
from app.m5_kb.bindings import Bindings
from app.m5_kb.build import open_kb
from app.m5_kb.m6_contract import AlbumSeed
from app.m5_kb.m6_discovery import LocalPublicFactStore, discover
from app.m5_kb.m6_discovery.l1 import DEFAULT_LEXICON
from app.m5_kb.match import Song
from app.m5_kb.normalize import dictionary_digest
from app.m5_kb.runtime import Runtime
from app.m6_rollout import AlbumState, RolloutEngine
from tests.m4.e2e import e2e_support as rust
from tests.m6.album.test_album import NAMES, snapshot, wid
from tests.m6.e2e.support import Snapshot, artifact_from_snapshot
from tests.m6.sync.test_poll import world  # noqa: F401
from tests.test_m3_delta_api import NEW, song

BIN = "/tmp/nd-beta-cargo-target/release/search-sidecar"


def ids(endpoint, gen, query, library="1", seq=0):
    lease = rust.acquire(endpoint, gen)
    try:
        assert lease["seq"] == seq
        hits = rust.search(endpoint, lease, query=query, libraries=(library,), min_seq=seq)["hits"]
        return {hit["key"]["id"] for hit in hits}
    finally:
        rust.release(endpoint, lease)


class Pipeline:
    """Adapt the polled album graph and immutable KB to RolloutEngine's protocols."""

    def __init__(self, root, stack, gate):
        self.root, self.stack, self.gate = root, stack, gate
        self.endpoints = {}
        self.rows = []
        self.ai_calls = []
        self.catalog = LocalPublicFactStore.from_records(
            [
                dict(
                    provider="bangumi",
                    id=str(i),
                    names=list(names) if i != 3 else ["合成支线"],
                    media="tv",
                    parent=wid(1) if i in (2, 3) else None,
                )
                for i, names in NAMES.items()
            ]
        )

    def discover(self, seed):
        return discover(
            seed,
            lexicon=DEFAULT_LEXICON.extend([("branch", ("合成支线",))]),
            local_facts=self.catalog,
            environ={},
            l3_transport=self.ai_calls.append,
        )

    def lookup(self, key):
        title = next(row["name"] for row in self.rows if row["key"] == rust.key("album", key))
        members = tuple(
            album.AlbumMember(Song(row["name"], album=title), row["key"]["id"], "1", row)
            for row in self.rows
            if row["key"]["kind"] == "song"
            and any(e["to"] == rust.key("album", key) for e in row["edges"])
        )
        digest = album.album_member_digest(members)
        seed = AlbumSeed("local", "1", key, member_digest=digest, public_title=title)
        return AlbumState(key, seed, digest, members=members)

    def resolve_album(self, facts, seed, members):
        with closing(open_kb(self.root / "baseline")) as db:
            return album.resolve_album(facts, seed, members, kb=db)

    def build_candidate(self, request):
        (decision,) = request.decisions
        assert decision.wid == wid(4)
        assert request.albums == ("a",)
        return self.publish(request.plan.generation, request.plan.base_generation, decision)

    def publish(self, gen, parent="", decision=None):
        path = self.root / (gen if parent else "baseline")
        path.mkdir()
        snapshot(
            path,
            edge=False,
            extras=[dict(kind="alias", id=wid(3), name="合成支线", locale="zh", verified=True)],
        )
        bindings = path / "bindings.db"
        self.gate.check_public_rows(self.rows)
        with closing(open_kb(path)) as db, closing(Bindings(bindings, db)) as writer:
            album.validate_publish(db)
            for key in [row["key"]["id"] for row in self.rows if row["key"]["kind"] == "album"]:
                state = self.lookup(key)
                if key == "a":
                    result = decision
                else:
                    facts = self.discover(state.seed)
                    result = album.resolve_album(facts, state.seed, state.members, kb=db)
                    assert result.wid == (wid(int(key)) if key != "pop" else None), (facts, result)
                writer.update_with_album(
                    "local", [(m.doc, m.song, result, "1") for m in state.members]
                )
            enriched = writer.enrich("local", self.rows)
            assert not next(d for d in enriched if d["key"]["id"] == "track-pop").get("works")
            version = writer.version
        album.verify_immutable_snapshot(path, bindings)
        counts = {
            k + "s": sum(r["key"]["kind"] == k for r in self.rows)
            for k in ("song", "album", "artist")
        }
        snap = Snapshot(
            str(path),
            str(bindings),
            version,
            sha256(bindings.read_bytes()).hexdigest(),
            dictionary_digest(),
            tuple(self.rows),
            counts,
        )
        server = rust.Sidecar(BIN, path, owner=self.gate.owner_fingerprint)
        enhanced = SimpleNamespace(query_path=server.run_dir / "kb.sock")
        server.extra_env.update(
            WORK_KB_ENABLED="true",
            WORK_KB_SOURCE_INSTANCE="local",
            WORK_KB_VERSION=version,
            WORK_KB_SNAPSHOT_DIR=str(path),
            WORK_KB_BINDINGS=str(bindings),
            WORK_KB_BASE_SOCKET=str(server.query_path),
            WORK_KB_ENHANCED_SOCKET=str(enhanced.query_path),
        )
        self.stack.enter_context(server)
        self.endpoints[gen] = (server, enhanced)
        if not parent:
            self.writer = Coordinator(
                server.admin_path,
                log=EventLog(path / "events.log", instance_key="local", owner=server.owner),
            )
            self.build = self.writer.begin(
                gen, parent=None, base_seq=0, schema=rust.schema_hex(), owner=server.owner
            )
            self.writer.batch(self.build, enriched)
            self.writer.publish(self.build, through=0, counts=list(counts.values()))
            self.seq = 0
        else:
            changed = {tuple(sorted(e["key"].items())) for e in self.delta.events}
            by_key = {tuple(sorted(d["key"].items())): d for d in enriched}
            rust.build_generation(
                server, [v for k, v in by_key.items() if k not in changed], gen=gen
            )
            events = [
                dict(e, seq=e["seq"] + 1, doc=[by_key[tuple(sorted(e["key"].items()))]])
                for e in self.delta.events
            ]
            lease = rust.acquire(server, gen)
            rust.release(server, lease)
            reply = rust.assert_ok(
                rust.call(
                    server.admin_path,
                    "/v1/delta",
                    admin=True,
                    gen=gen,
                    rev=lease["rev"],
                    events=events,
                    **{"from": 1},
                )
            )
            assert reply["visible"] == self.seq
        for endpoint in (server, enhanced):
            assert ids(endpoint, gen, "Melody", seq=self.seq) == {
                d["key"]["id"] for d in self.rows if d["key"]["kind"] == "song"
            }
        return self.artifact(snap, gen, parent)

    def artifact(self, snap, gen, parent=""):
        # Read the generation and watermark independently on both sockets.
        tuples = {}
        for role, endpoint in zip(("candidate", "shadow"), self.endpoints[gen], strict=True):
            lease = rust.acquire(endpoint, gen)
            try:
                assert lease["seq"] == self.seq
                tuples[role] = (
                    lease["gen"],
                    lease["rev"],
                    lease["seq"],
                    snap.kb_version,
                    snap.bindings_digest,
                    snap.dictionary_digest,
                )
            finally:
                rust.release(endpoint, lease)
        return artifact_from_snapshot(
            snap,
            gen,
            base_generation=parent,
            seq=self.seq,
            revision=tuples["candidate"][1],
            dual_index_tuples=tuples,
            epoch=self.epoch,
        )

    def poll(self, checkpoint):
        pending = self.store.pending()
        if pending is not None:
            raise RuntimeError("unpublished delta")
        assert self.store.current()["seq"] == self.delta.seq
        return self.delta if checkpoint != self.delta.checkpoint else None

    def probe(self, artifact):
        base, enhanced = self.endpoints[artifact.generation]
        return dict(
            authorized=not ids(enhanced, artifact.generation, "奥特曼", "2", self.seq),
            ok=ids(enhanced, artifact.generation, "奥特曼", seq=self.seq) == {"s00001"}
            and not ids(base, artifact.generation, "奥特曼", seq=self.seq),
        )


@pytest.mark.asyncio
async def test_full_wired_pipeline(tmp_path, world, record_property):  # noqa: F811
    api, cp, args = world
    gen = cp["generation"]
    with ExitStack() as stack:
        pipe = Pipeline(tmp_path, stack, args["gate"])
        assert (
            pipe.discover(AlbumSeed("local", "1", "miss", public_title="扶摇 电视原声带")).reason
            == "no-match"
        )
        for key, title in [
            ("1", "假面骑士 OST"),
            ("2", "假面骑士时王 OST"),
            ("3", "合成支线 OST"),
            ("pop", "普通流行专辑"),
        ]:
            pipe.rows.extend(
                [
                    rust.doc("album", key, name=title),
                    rust.doc(
                        "song",
                        "track-" + key,
                        name="Melody " + key,
                        edges=[rust.edge("album", key, "album")],
                    ),
                ]
            )
        pipe.epoch = cp["epoch"]
        old = pipe.publish(gen)
        base, enhanced = pipe.endpoints[gen]
        cp.update(
            kb_version=old.kb_version,
            bindings_digest=old.bindings_digest,
            physical_rev=pipe.build.physical,
        )
        api.new_album = dict(id="a", name="奥特曼 OST", libraryId=1, updatedAt=NEW)
        api.rows = [
            song(1, title="Melody New", albumId="a"),
            song(2, id="x", title="Demo secret:" + "x" * 9),
        ]
        staged, albums = await poll(
            cp,
            source=args["source"],
            gate=pipe.gate,
            store=args["store"],
            deadline=time.monotonic() + 60,
        )
        assert albums == ("a",)

        def shadow(build, events, visible):
            for endpoint in (base, enhanced):
                assert ids(endpoint, gen, "Melody New", seq=visible) == {"s00001"}
                assert not ids(endpoint, gen, "Demo", seq=visible)
                assert not ids(endpoint, gen, "奥特曼", seq=visible)
            return True

        delta = args["store"].publish(
            pipe.writer,
            pipe.build,
            source=args["source"],
            gate=pipe.gate,
            shadow=shadow,
            snapshot_matches=lambda before, events: before["bindings_digest"] == old.bindings_digest
            and before["kb_version"] == old.kb_version,
        )
        assert delta.digest == staged.digest and pipe.writer.log.receipts(gen, "delta")
        pipe.seq = delta.seq + 1
        pipe.delta = delta
        pipe.rows.extend(row for e in delta.events for row in e["doc"])
        runtime = stack.enter_context(closing(Runtime(Settings(work_kb_source_instance="local"))))
        pipe.store = args["store"]
        engine = RolloutEngine(
            poller=pipe, runtime=runtime, source=pipe, discovery=pipe, binder=pipe, probe=pipe.probe
        )
        engine.reconciler.last_full_at = cp["last_full_inventory_at"]
        current = Snapshot(
            old.snapshot_dir,
            old.bindings_path,
            old.kb_version,
            old.bindings_digest,
            old.dictionary_digest,
            tuple(pipe.rows),
            {
                k + "s": sum(r["key"]["kind"] == k for r in pipe.rows)
                for k in ("song", "album", "artist")
            },
        )
        engine.adopt_baseline(pipe.artifact(current, gen))
        outcome = engine.run_cycle(raise_on_error=True)
        assert outcome.status == "switched"
        assert not pipe.ai_calls
        assert outcome.generation == runtime.active_generation() != gen
        for i, expected in [
            (1, {"track-1", "track-2", "track-3"}),
            (2, {"track-2"}),
            (4, {"s00001"}),
        ]:
            for query in NAMES[i]:
                response = engine.search_response(query, library="1")
                assert response.authorized and response.accepted
                assert {
                    r["key"]["id"] for r in response.rows if r["key"]["kind"] == "song"
                } == expected, query
                endpoint = pipe.endpoints[response.generation][1]
                assert ids(endpoint, response.generation, query, seq=pipe.seq) == expected, query
                assert not ids(endpoint, response.generation, query, "2", pipe.seq)

        def safe(ticket, deadline):
            assert ticket.generation == gen
            assert ids(enhanced, gen, "假面骑士时王", seq=pipe.seq) == {"track-2"}
            assert not ids(enhanced, gen, "奥特曼", seq=pipe.seq)

        start = time.monotonic()
        engine.rollback("manual", safe_probe=safe)
        elapsed = time.monotonic() - start
        record_property("rollback_seconds", elapsed)
        assert elapsed <= 3 and engine.active_generation() == runtime.active_generation() == gen
