import json
import os
import runpy
import shutil
import sqlite3
import subprocess
import threading
import time
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.config import Settings
from app.m4_sync import docs, shadow
from app.m5_kb.runtime import MAX_BYTES, Refused, Runtime, base_doc, frames

s = SimpleNamespace(**runpy.run_path(str(Path(__file__).with_name("support.py"))))


def test_cold_disabled_identity():
    from app.m5_kb.runtime import Runtime

    settings = Settings(work_kb_snapshot_dir='/does/not/exist', work_kb_bindings='/missing',
                        work_kb_base_socket="/must-not-route.sock")
    runtime = Runtime(settings)
    rows = [{'unchanged': True}]
    assert runtime.enrich(rows) is rows
    assert runtime.select_entry('/original.sock') == '/original.sock'
    runtime.close()


def test_enabled_requires_pinned_inputs():
    with pytest.raises(ValueError, match='WORK_KB'):
        Settings(work_kb_enabled=True)


def test_environment(monkeypatch):
    monkeypatch.setenv("WORK_KB_ENABLED", "false")
    monkeypatch.setenv("WORK_KB_SNAPSHOT_DIR", "/unopened")
    assert Settings.from_env().work_kb_snapshot_dir == "/unopened"
    monkeypatch.setenv("WORK_KB_ENABLED", "maybe")
    with pytest.raises(ValueError):
        Settings.from_env()


def test_cold_no_io(monkeypatch):
    import app.m5_kb.build

    def forbidden(*a, **k):
        raise AssertionError("cold IO")

    monkeypatch.setattr(app.m5_kb.build, "open_kb", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    monkeypatch.setattr(threading.Thread, "start", forbidden)
    runtime = Runtime(Settings())
    before = docs.part_sha256([s.DOC])
    assert docs.part_sha256(runtime.enrich([s.DOC])) == before
    assert runtime.manifest(generation="g", base=0, source_digest=before) is None
    runtime.close()


def test_readonly_replacement_conflict(tmp_path):
    settings, kb, writer = s.prepare(tmp_path)
    runtime = Runtime(settings)
    try:
        for conn in (runtime.kb, runtime.bindings.db):
            with pytest.raises(sqlite3.OperationalError):
                conn.execute("CREATE TABLE forbidden(x)")
        enriched = docs.project([s.DOC], runtime.enrich)[0]
        assert enriched["works"][0]["confidence"] == 850
        assert base_doc(enriched) == s.DOC
        assert runtime.enrich([enriched | {"year": 2024}]) == [s.DOC | {"year": 2024}]
        before = runtime.manifest(generation="g", base=0, source_digest="a" * 64)
        writer.update("local", [], deletes=[("1", "s")])
        assert runtime.enrich([enriched]) == [s.DOC]
        with pytest.raises(Refused, match="manifest_changed"):
            runtime.manifest(generation="g", base=0, source_digest="a" * 64)
        assert runtime.manifest(generation="g2", base=0, source_digest="a" * 64) != before
        from app.m5_kb.match import Song
        writer.update("local", [(s.DOC, Song("Star", "作者", "Stars OST", duration_ms=182000))])
        with writer.db:
            writer.db.execute("UPDATE binding SET slots='[]'")
        with pytest.raises(ValueError):
            runtime.enrich([s.DOC])
    finally:
        runtime.close()
        writer.close()
        kb.close()
    with pytest.raises(Refused, match="kb_version"):
        Runtime(replace(settings, work_kb_version="0" * 64))


def test_durable_transaction_manifest(tmp_path):
    settings, kb, binding = s.prepare(tmp_path)
    runtime = Runtime(settings)
    path = tmp_path / "tx.manifest"
    fields = {"generation": "g", "base": 0, "source_digest": "a" * 64}
    try:
        value = runtime.freeze_manifest(path, **fields)
        assert path.read_bytes() == docs.encode(value)
        assert runtime.freeze_manifest(path, **fields) == value
        assert runtime.enrich([s.DOC])[0]["works"]
        binding.update("local", [], deletes=[("1", "s")])
        with pytest.raises(Refused, match="bindings_changed"):
            runtime.enrich([s.DOC])
        with pytest.raises(Refused, match="manifest_changed"):
            runtime.freeze_manifest(path, **fields)
        # Restart also compares the durable bytes, rather than trusting memory.
        runtime.close()
        runtime = Runtime(settings)
        with pytest.raises(Refused, match="manifest_changed"):
            runtime.freeze_manifest(path, **fields)
    finally:
        runtime.close()
        binding.close()
        kb.close()


def test_order_bounds(tmp_path):
    rows = s.facts.FACTS.copy()
    for i in range(33):
        wid, pid = f"tmdb:movie:{i + 1}", f"vgmdb:artist:{100 + i}"
        rows.extend([rows[0] | {"id": wid}, rows[5] | {"wid": wid},
                     rows[1] | {"id": pid, "name": str(i)}, rows[6] | {"pid": pid}])
    for i in reversed(range(20)):
        for uid in (s.facts.WID, s.facts.PID):
            rows.append(rows[7] | {"id": uid, "name": f"alias {i:02}"})
    settings, kb, writer = s.prepare(tmp_path, rows)
    runtime = Runtime(settings)
    try:
        row = runtime.enrich([s.DOC])[0]
        assert len(row["works"]) == len(row["credits"]) == 32
        assert len(row["works"][0]["aliases"]) == 16
        assert len(row["credits"][0]["aliases"]) == 8
        assert len({w["work_id"] for w in row["works"]}) == 32
        assert row["works"] == sorted(row["works"], key=lambda w: (-w["confidence"], w["work_id"]))
        assert row["works"][0]["aliases"] == ["Series"] + [f"alias {i:02}" for i in range(15)]
        assert runtime.truncated > 0
    finally:
        runtime.close()
        writer.close()
        kb.close()


def test_frozen_manifest_new_transactions_keep_incremental_updates(tmp_path):
    from app.m5_kb.match import Song

    settings, kb, writer = s.prepare(tmp_path)
    runtime = Runtime(settings)
    first = tmp_path / "first.manifest"
    fields = {"generation": "first", "base": 0, "source_digest": "a" * 64}
    try:
        original = runtime.freeze_manifest(first, **fields)
        assert runtime.enrich([s.DOC])[0]["works"]
        first_bytes = first.read_bytes()
        for number, accepted in enumerate((False, True, False), 1):
            song = Song("Star", "作者" if accepted else "unknown",
                        "Stars OST" if accepted else "unknown", duration_ms=182000)
            writer.update("local", [(s.DOC, song)])
            with pytest.raises(Refused, match="bindings_changed"):
                runtime.enrich([s.DOC])
            manifest = runtime.freeze_manifest(
                tmp_path / f"tx-{number}.manifest",
                generation=f"g-{number}", base=number, source_digest="a" * 64)
            assert manifest["bindings"] != original["bindings"] or accepted
            assert bool(runtime.enrich([s.DOC])[0].get("works")) == accepted
            assert first.read_bytes() == first_bytes
        writer.update("local", [], deletes=[("1", "s")])
        runtime.freeze_manifest(tmp_path / "deleted.manifest",
                                generation="deleted", base=4, source_digest="a" * 64)
        assert runtime.enrich([s.DOC]) == [s.DOC]
    finally:
        runtime.close()
        writer.close()
        kb.close()


def test_frozen_projection_holds_sqlite_read_lock(tmp_path, monkeypatch):
    settings, kb, writer = s.prepare(tmp_path)
    runtime = Runtime(settings)
    try:
        runtime.freeze_manifest(tmp_path / "tx.manifest",
                                generation="g", base=0, source_digest="a" * 64)
        identity = runtime.identity
        attempted = []

        def concurrent_identity():
            with sqlite3.connect(settings.work_kb_bindings, timeout=0.01) as other:
                with pytest.raises(sqlite3.OperationalError, match="locked"):
                    other.execute("BEGIN EXCLUSIVE")
                attempted.append(True)
            return identity()

        monkeypatch.setattr(runtime, "identity", concurrent_identity)
        assert runtime.enrich([s.DOC])[0]["works"]
        assert attempted == [True]
        assert not runtime.bindings.db.in_transaction
        writer.update("local", [], deletes=[("1", "s")])
    finally:
        runtime.close()
        writer.close()
        kb.close()


def test_frames_real_byte_limits():
    envelope = {"v": 1, "rid": "a" * 32, "budget_ms": 5000, "tx": "tx"}
    large = s.DOC | {"aliases": ["界" * 1000] * 64}
    result = list(frames([large] * 50, envelope))
    assert len(result) > 1
    assert sum(len(f.body["rows"]) for f in result) == 50
    assert all(len(f.raw) <= MAX_BYTES for f in result)
    assert all(f.raw == docs.encode(f.body) for f in result)
    isolated = []
    assert not list(frames([s.DOC], envelope | {"padding": "x" * MAX_BYTES},
                           isolate=isolated.append))
    assert isolated == [s.DOC]
    events = [{"seq": i, "key": s.DOC["key"], "op": "delete", "doc": None} for i in range(513)]
    assert [len(f.body["events"]) for f in frames(events, envelope, field="events")] == [512, 1]
    with pytest.raises(Refused, match="oversize"):
        list(frames(events[:1], envelope | {"padding": "x" * MAX_BYTES}, field="events"))
    assert [len(f.body["rows"]) for f in frames([s.DOC] * 2049, envelope)] == [2048, 1]
    with pytest.raises(Refused, match="sequence"):
        list(frames([events[0], events[2]], envelope, field="events"))


@pytest.mark.parametrize("field", ["rows", "events"])
def test_exact_eight_mib_envelope_boundary(field):
    item = s.DOC if field == "rows" else {
        "seq": 8, "key": s.DOC["key"], "op": "put", "doc": [s.DOC]}
    envelope = {"v": 1, "rid": "a" * 32, "budget_ms": 5000, "tx": "tx", "padding": ""}
    size = len(next(frames([item], envelope, field=field)).raw)
    exact = envelope | {"padding": "x" * (MAX_BYTES - size)}
    frame = next(frames([item], exact, field=field))
    assert len(frame.raw) == MAX_BYTES
    assert docs.encode(json.loads(frame.raw)) == frame.raw
    assert len(list(frames([item, item] if field == "rows" else
                           [item, item | {"seq": 9}], exact, field=field))) == 2
    if field == "events":
        # Both seq and envelope.from gain a digit at 10. Refuse the single
        # oversized event rather than emitting an over-budget second frame.
        with pytest.raises(Refused, match="oversize"):
            list(frames([item | {"seq": 9}, item | {"seq": 10}], exact, field=field))
    with pytest.raises(Refused, match="oversize"):
        list(frames([item], exact | {"padding": exact["padding"] + "x"}, field=field))


@pytest.mark.asyncio
async def test_real_t20_full_and_incremental_injection(tmp_path):
    from app.catalog_models import SongProjection
    from app.m4_sync.incremental import events_for
    from app.m5_kb.match import Song

    settings, kb, binding = s.prepare(tmp_path)
    source, writer = s.db.make_source(tmp_path)
    runtime = Runtime(settings)
    try:
        writer.execute("UPDATE media_file SET title='Star',duration=182000 WHERE id='s00000'")
        writer.commit()
        baseline = [r for p in [p async for p in docs.source_parts(source)] for r in p.rows]
        song = next(r for r in baseline if r["key"]["id"] == "s00000")
        binding.update("local", [(song, Song("Star", "作者", "Stars OST", duration_ms=182000))])
        enriched = [r for p in [p async for p in docs.source_parts(source, enrich=runtime.enrich)]
                    for r in p.rows]
        assert [base_doc(r) for r in enriched] == baseline
        assert next(r for r in enriched if r["key"]["id"] == "s00000")["works"]
        delta = SimpleNamespace(complete=True, watermark={}, tombstones=[], edges=[],
                                upserts=[SongProjection("s00000", "Star", library_id=1,
                                                        duration_ms=182000)])
        changed = docs.docs(delta.upserts)[0]
        binding.update("local", [(changed, Song("Star", "作者", "Stars OST", duration_ms=182000))])
        put = next(events_for(delta, {}, 0, enrich=runtime.enrich))
        assert put["doc"][0]["works"] and base_doc(put["doc"][0]) == changed
        binding.update("local", [(changed, Song("Star", "unknown", "unknown", duration_ms=182000))])
        assert next(events_for(delta, {}, 1, enrich=runtime.enrich))["doc"] == [changed]
        binding.update("local", [], deletes=[("1", "s00000")])
        assert runtime.enrich(put["doc"]) == [changed]
        assert runtime.enrich([changed | {"library": "2"}]) == [changed | {"library": "2"}]
        assert runtime.enrich([changed | {"instance": "elsewhere"}]) == [changed | {"instance": "elsewhere"}]
    finally:
        runtime.close()
        binding.close()
        kb.close()
        writer.close()


def test_hot_off_epoch_and_drain(tmp_path):
    settings, kb, writer = s.prepare(tmp_path)
    runtime = Runtime(settings)
    old = runtime.begin_request()
    assert old.entry == "/enhanced.sock"
    with pytest.raises(Refused, match="ticket"):
        runtime.finish_request(replace(old, epoch=old.epoch + 1))
    done = threading.Event()
    accepted = []

    def response():
        done.wait()
        accepted.append(runtime.finish_request(old))

    thread = threading.Thread(target=response)
    thread.start()
    try:
        with pytest.raises(Refused, match="drain_timeout"):
            runtime.disable(timeout=0.01)
        assert runtime.kb is not None
        assert runtime.select_entry("x") == "/base.sock"
        assert runtime.enrich([s.DOC]) == [s.DOC]
        done.set()
        thread.join()
        runtime.disable()
        assert accepted == [False] and runtime.kb is None
    finally:
        done.set()
        thread.join()
        runtime.close()
        writer.close()
        kb.close()


def test_shutdown_waits_for_complete_response(tmp_path):
    settings, kb, writer = s.prepare(tmp_path)
    runtime = Runtime(settings)
    ticket = runtime.begin_request()
    waiting = threading.Event()
    original_retire = runtime._retire

    def retire():
        original_retire()
        waiting.set()

    runtime._retire = retire
    results = []

    def finish():
        assert waiting.wait(2)
        assert runtime.kb is not None
        results.append(runtime.finish_request(ticket))

    thread = threading.Thread(target=finish)
    thread.start()
    try:
        runtime.close()
        thread.join(2)
        assert not thread.is_alive()
        assert results == [False]
        assert runtime.kb is runtime.bindings is None
    finally:
        waiting.set()
        thread.join(2)
        runtime.close()
        writer.close()
        kb.close()


@pytest.mark.asyncio
async def test_real_shadow_continues_across_put_delete_and_restart(tmp_path):
    from app.catalog_models import EntityRef

    source, writer = s.db.make_source(tmp_path)
    runtime = Runtime(Settings())
    try:
        backend, cp = await s.db.build(tmp_path, source)
        path = tmp_path / "mapping"
        mapping = shadow.ShadowMapping(path)
        mapping.record(cp["generation"], cp["revision"], 0)
        for seq, title in enumerate(("晴天", "星光", None), 1):
            delta = s.db.delta_for(backend, cp, title=title or "星光")
            if title is None:
                writer.execute("DELETE FROM media_file WHERE id='s00000'")
                writer.commit()
                proof = source.source_proof()
                inventory = {
                    "complete": True, "stable": True, "libraries": [1, 2],
                    "source_key": cp["proof"]["source_key"], "before": proof, "after": proof,
                    "ids": {"song": ["s00001"], "album": ["a1"], "artist": ["ar1"]},
                }
                delta = replace(delta, upserts=(), tombstones=(EntityRef("song", "s00000"),),
                                watermark=delta.watermark | {"inventory": inventory})
            cp = runtime.apply_shadow(backend, delta, cp["generation"], mapping=mapping, seq=seq)
            mapping.record("rust", seq, seq)
            assert s.db.ids(backend, "晴天") == ({"s00000"} if seq == 1 else set())
            assert s.db.ids(backend, "星光") == ({"s00000"} if seq == 2 else set())
            # Reopen persisted correspondence after every physical generation.
            mapping = shadow.ShadowMapping(path)
            assert shadow.recover(backend, mapping=mapping) == cp
            left = shadow.Watermark("rust", seq, seq, "source", seq, "a" * 64)
            right = replace(left, generation=cp["generation"], revision=cp["revision"])
            assert shadow.rollback_ready(left, right, mapping=mapping)
        now = [100.0]
        runtime.clock = lambda: now[0]

        def slow_response(ticket, deadline):
            assert ticket.entry == "sqlite" and deadline == 103
            assert not s.db.ids(backend, "星光")
            now[0] = 103.001

        with pytest.raises(Refused, match="rollback_timeout"):
            runtime.rollback(left, right, mapping=mapping, safe_response=slow_response, timeout=30)
        assert runtime.select_entry("rust") == "sqlite"
    finally:
        runtime.close()
        writer.close()


@pytest.mark.asyncio
async def test_real_sqlite_shadow_rollback(tmp_path):
    source, writer = s.db.make_source(tmp_path)
    runtime = Runtime(Settings())
    try:
        backend, cp = await s.db.build(tmp_path, source)
        mapping = shadow.ShadowMapping(tmp_path / "map")
        mapping.record(cp["generation"], cp["revision"], 0)
        delta = s.db.delta_for(backend, cp)
        tip = runtime.apply_shadow(backend, delta, cp["generation"], mapping=mapping, seq=1)
        mapping.record("rust", 2, 1)
        left = shadow.Watermark("rust", 2, 1, "source", 1, "a" * 64)
        right = shadow.Watermark(tip["generation"], tip["revision"], 1, "source", 1, "a" * 64)
        for bad in (replace(right, source_key="other"), replace(right, seq=0),
                    replace(right, deletion_epoch=2),
                    replace(right, revision="0" * 32)):
            with pytest.raises(Refused, match="rollback_not_ready"):
                runtime.rollback(left, bad, mapping=mapping, safe_response=lambda *_: pytest.fail())
            assert runtime.epoch == 0
        # A mismatched digest persistently taints M4 mapping; isolate this fault
        # so it cannot invalidate the later successful cut fixture.
        mismatch = tmp_path / "bad-map"
        shutil.copyfile(mapping.path, mismatch)
        with pytest.raises(Refused, match="rollback_not_ready"):
            runtime.rollback(left, replace(right, digest="b" * 64),
                             mapping=shadow.ShadowMapping(mismatch),
                             safe_response=lambda *_: pytest.fail())
        old = runtime.begin_request("old")
        observed = []

        def safe(ticket, deadline):
            assert ticket.entry == "sqlite" and time.monotonic() < deadline
            assert "s00000" in s.db.ids(backend, "晴天")
            observed.append(time.monotonic())
            assert not runtime.finish_request(old)

        timing = runtime.rollback(left, right, mapping=mapping, safe_response=safe)
        assert timing.command <= observed[0] <= timing.first_safe_response
        assert timing.command <= timing.last_old_response
        assert timing.seconds <= 3
        # Validate actual persisted projection rather than trusting the request digest.
        with backend.read_lease() as lease:
            path = lease.scope.directory / lease.generation_id / "catalog.db"
        with sqlite3.connect(path) as corrupt:
            corrupt.execute("UPDATE catalog_entity SET name='broken' WHERE kind='song'")
        with pytest.raises(Refused, match="rollback_not_ready"):
            runtime.rollback(left, right, mapping=mapping, safe_response=lambda *_: pytest.fail())
    finally:
        runtime.close()
        writer.close()


@pytest.mark.parametrize("enabled", [False, True])
def test_real_rust_importer_batch_and_chain(tmp_path, enabled):
    settings, kb, bindings = s.prepare(tmp_path)
    runtime = Runtime(settings if enabled else Settings())
    path = tmp_path / "source.db"
    with sqlite3.connect(path) as writer:
        writer.executescript("""PRAGMA journal_mode=WAL;
            CREATE TABLE library(id,name);
            INSERT INTO library VALUES(1,'L');
            CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,artist,album,updated_at,duration);
            CREATE TABLE album(id,name,library_id,artist);
            CREATE TABLE artist(id,name,library_id);
            INSERT INTO media_file VALUES('s','Star',1,'','','',182000),
                ('z','No association',1,'','','',182000);""")
    binary = Path("/root/.cache/m4-cargo-target/debug/importer")
    assert binary.is_file(), "real Rust importer must be built; never skip"
    env = {k: v for k, v in os.environ.items() if not k.startswith("WORK_KB_")}
    env["WORK_KB_ENABLED"] = str(enabled).lower()
    if enabled:
        identity = runtime.identity()
        assert identity["bindings_digest"] == sha256(Path(settings.work_kb_bindings).read_bytes()).hexdigest()
        (tmp_path / "kb_identity.json").write_bytes(docs.encode(identity))
        for name in ("snapshot_dir", "bindings", "source_instance", "version",
                     "base_socket", "enhanced_socket"):
            env["WORK_KB_" + name.upper()] = getattr(settings, "work_kb_" + name)
    try:
        result = subprocess.run([str(binary), str(path), "a" * 32, "local", "1"],
                                check=False, capture_output=True, timeout=20, env=env)
        assert result.returncode == 0, result.stderr.decode()
        raw_lines = result.stdout.splitlines()
        lines = [json.loads(line) for line in raw_lines]
        expected = runtime.enrich([s.DOC, s.DOC | {"key": {"kind": "song", "id": "z"},
                                                  "instance": "z",
                                                  "name": "No association"}])
        assert len(lines) == 3
        hashes = []
        for raw_line, frame, row in zip(raw_lines[:-1], lines[:-1], expected, strict=True):
            # Compare independently produced Python bytes against actual Rust bytes.
            assert docs.encode([row]) in raw_line
            assert frame["rows"] == [row]
            hashes.append(docs.part_sha256([row]))
            assert frame["sha256"] == hashes[-1]
        assert docs.chain_digest(hashes) == lines[-1]["digest"]
    finally:
        runtime.close()
        bindings.close()
        kb.close()
        writer.close()


_R1_ENVELOPE = {"v": 1, "rid": "0" * 32, "budget_ms": 5000, "tx": "tx"}


def _r1_import(tmp_path, rows, settings=None):
    from contextlib import closing

    path = tmp_path / "source.db"
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("""
            CREATE TABLE library(id,name);
            INSERT INTO library VALUES(1,'L');
            CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,artist,album,
                                    updated_at,duration,genre);
            CREATE TABLE album(id,name,library_id,artist);
            CREATE TABLE artist(id,name,library_id);
        """)
        db.executemany("INSERT INTO media_file VALUES(?,?,1,'','','',?,?)", [
            (r["key"]["id"], r["name"], r["duration_ms"], ";".join(r["genres"])) for r in rows
        ])
    env = {k: v for k, v in os.environ.items() if not k.startswith("WORK_KB_")}
    if settings:
        env["WORK_KB_ENABLED"] = "true"
        for name in ("snapshot_dir", "bindings", "source_instance", "version",
                     "base_socket", "enhanced_socket"):
            env["WORK_KB_" + name.upper()] = getattr(settings, "work_kb_" + name)
    return subprocess.run(["/root/.cache/m4-cargo-target/debug/importer", path, "tx", "local", "2048"],
                          check=False, capture_output=True, timeout=60, env=env)


def _r1_compare(result, expected):
    assert result.returncode == 0, result.stderr
    *parts, end = result.stdout.splitlines()
    assert len(parts) == len(expected)
    for line, frame in zip(parts, expected, strict=True):
        assert len(line) == len(frame.raw)
        actual = json.loads(line)
        assert actual["sha256"] == frame.body["sha256"]
        assert actual == frame.body | {"rid": actual["rid"]}
    assert json.loads(end) == {"digest": docs.chain_digest(f.body["sha256"] for f in expected)}


def _r1_binding(tmp_path, song_id):
    from app.catalog_models import SongProjection
    from app.m5_kb.match import Song

    alias = s.facts.FACTS[7] | {"id": s.facts.PID, "name": "Composer"}
    settings, kb, writer = s.prepare(tmp_path, [*s.facts.FACTS, alias])
    row, = docs.docs([SongProjection(song_id, "Star", library_id=1, duration_ms=182000)])
    try:
        writer.update("local", [(row, Song("Star", "作者", "Stars OST", duration_ms=182000))],
                      replace_all=True)
        expected = writer.enrich("local", [row])
        assert expected[0]["credits"][0]["aliases"] == ["Composer"]
        return settings, row, expected
    finally:
        writer.close()
        kb.close()


def test_r1_source_separate_from_projection(tmp_path):
    settings, row, expected = _r1_binding(tmp_path, "s")
    assert row["instance"] == "s" and expected[0]["works"]
    _r1_compare(_r1_import(tmp_path, [row], settings), list(frames(expected, _R1_ENVELOPE)))


@pytest.mark.parametrize("extra", [0, 1])
def test_r1_batch_boundary(tmp_path, extra):
    from app.catalog_models import SongProjection

    # Equal byte widths keep the envelope boundary independent of instance selection.
    rows = docs.docs([SongProjection(f"s{i:04}", "曲", library_id=1, genres=("x" * 4096,) * 63)
                      for i in range(32)])
    missing = MAX_BYTES + extra - len(next(frames(rows, _R1_ENVELOPE)).raw)
    width, remainder = divmod(missing, len(rows))
    for i, row in enumerate(rows):
        row["genres"].append("y" * (width - 3 + (i < remainder)))
    expected = list(frames(rows, _R1_ENVELOPE))
    assert [len(f.body["rows"]) for f in expected] == ([31, 1] if extra else [32])
    if not extra:
        assert len(expected[0].raw) == MAX_BYTES
    _r1_compare(_r1_import(tmp_path, rows), expected)


@pytest.mark.parametrize("field,bad", [("name", "冒名"), ("aliases", ["伪造"])])
def test_r1_credit_tamper_with_original_slots(tmp_path, field, bad):
    from contextlib import closing

    # Keep both instances equal so a projection miss cannot hide the tampered hit.
    settings, row, _ = _r1_binding(tmp_path, "local")
    with closing(sqlite3.connect(settings.work_kb_bindings)) as db, db:
        refs = json.loads(db.execute("SELECT refs FROM binding").fetchone()[0])
        refs["credits"][0][field] = bad
        db.execute("UPDATE binding SET refs=?", (docs.encode(refs).decode(),))
    with closing(Runtime(settings)) as runtime, pytest.raises(ValueError):
        runtime.enrich([row])
    result = _r1_import(tmp_path, [row], settings)
    assert result.returncode != 0 and not result.stdout
