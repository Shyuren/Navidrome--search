import json
import sys
from contextlib import closing
from dataclasses import asdict, replace
from pathlib import Path

import pytest
from conftest import FACTS, PID, WID, cache

from app.m4_edge.wire import DEFS, validate
from app.m4_sync import docs
from app.m5_kb.bindings import Bindings, export_aliases
from app.m5_kb.build import open_kb
from app.m5_kb.match import Song
from scripts.m5.build import main

DOC = {
    "key": {"kind": "song", "id": "s"},
    "library": "1",
    "instance": "s",
    "name": "Star",
    "aliases": [],
    "genres": [],
    "year": None,
    "duration_ms": 182000,
    "version": "unknown",
    "mbid": None,
    "isrc": None,
    "edges": [],
}
SONG = Song("Star", "作者", "Stars OST", duration_ms=182000)
VECTOR = json.loads(Path(__file__).with_name("v1.json").read_text())


def test_vector(tmp_path, snapshot):
    kb = snapshot()
    path = tmp_path / "bindings.db"
    assert list(export_aliases(kb)) == VECTOR["aliases"]
    with closing(Bindings(path, kb)) as db:
        db.update("local", [(DOC, SONG)])
        assert path.stat().st_mode & 0o777 == 0o600
        key = db.key("local", DOC)
        keys = [replace(key, library="2"), key, replace(key, instance="b"), key]
        assert [p.wire() for p in db.lookup(keys)] == [{}, VECTOR["wire"], {}, VECTOR["wire"]]
        assert db.lookup([key])[0].slots == [tuple(s) for s in VECTOR["slots"]]
        enriched = docs.project([DOC], lambda batch: db.enrich("local", batch))[0]
        assert docs.encode(enriched) == docs.encode(DOC | VECTOR["wire"])
        docs.validate(enriched)
        validate(enriched, DEFS["Doc"])
        with pytest.raises(ValueError):
            db.lookup([replace(key, kb_version="bad")])
        assert db.enrich("local", [DOC | {"year": 2023}]) == [DOC | {"year": 2023}]
        db.update("local", [(DOC, replace(SONG, artist="other"))])
        assert not db.lookup([key])[0].wire()
        db.update("local", [(DOC, SONG)], deletes=[("1", "s")])
        assert not db.lookup([key])[0].slots
        db.update("local", [(DOC, SONG)])
        db.db.execute("UPDATE binding SET slots='[]'")
        with pytest.raises(ValueError):
            db.lookup([key])


def test_live_reader_and_batches(tmp_path, snapshot):
    kb = snapshot()
    path = tmp_path / "bindings.db"
    docs_batch = [DOC | {"key": {"kind": "song", "id": str(i)}} for i in range(129)]
    with (
        closing(Bindings(path, kb)) as writer,
        closing(Bindings(path, kb, readonly=True)) as reader,
    ):
        writer.update("local", ((d, SONG) for d in docs_batch))
        assert all(
            d["works"] == VECTOR["wire"]["works"] for d in reader.enrich("local", docs_batch)
        )
        writer.update("local", [], deletes=[("1", "0"), ("1", "128")])
        seen = reader.enrich("local", docs_batch)
        assert seen[0] == docs_batch[0] and seen[-1] == docs_batch[-1] and "works" in seen[1]


def test_bounds(tmp_path, snapshot):
    rows = FACTS.copy()
    for i in range(33):
        wid = f"tmdb:movie:{i + 1}"
        pid = f"vgmdb:artist:{100 + i}"
        rows.extend(
            [
                FACTS[0] | {"id": wid},
                FACTS[5] | {"wid": wid},
                FACTS[1] | {"id": pid, "name": str(i)},
                FACTS[6] | {"pid": pid},
            ]
        )
    for i in range(20):
        for uid in (WID, PID):
            rows.append(FACTS[7] | {"id": uid, "name": f"alias {i:02}"})
    with closing(Bindings(tmp_path / "bindings.db", snapshot(rows))) as db:
        db.update("x", [(DOC, SONG)])
        result = db.lookup([db.key("x", DOC)])[0]
        assert len(result.works) == len(result.credits) == len(result.slots) == 32
        assert len(result.works[0]["aliases"]) == 16
        assert len(result.credits[0]["aliases"]) == 8
        assert result.truncated == 21
        docs.validate(DOC | result.wire())


def test_cli(tmp_path, monkeypatch):
    cache(tmp_path)
    root = str(tmp_path)
    monkeypatch.setattr(sys, "argv", ["build", "kb", root, root])
    main()
    path = tmp_path / "bindings.db"
    rows = tmp_path / "input.jsonl"
    rows.write_text(json.dumps({"doc": DOC, "song": asdict(SONG)}))
    monkeypatch.setattr(sys, "argv", ["build", "bind", root, str(path), "source", str(rows)])
    main()
    with closing(open_kb(tmp_path)) as kb, closing(Bindings(path, kb, readonly=True)) as db:
        assert db.enrich("source", [DOC]) == [DOC | VECTOR["wire"]]
        assert db.coverage("source")[0]["coverage_rate"] == 1


def test_private_publications(snapshot, tmp_path):
    with closing(Bindings(tmp_path / "bindings.db", snapshot())) as db:
        db.update("x", [(DOC, replace(SONG, locale="zh", sample_correct=True))])
        db.record_coverage("x")
        db.update("x", [(DOC, replace(SONG, artist=""))])
        db.record_coverage("x")
        first, second = db.coverage("x")
        assert first["locale"] == "zh" and first["correct"] == first["sampled"] == 1
        assert second["rejection_rate"] == 1 and second["missing"] == "artist,year"
        assert second["sampled"] == 0 and not db.coverage("y")


def test_same_name_slot_swap(snapshot, tmp_path):
    kb = snapshot(FACTS + [FACTS[1] | {"id": "vgmdb:artist:3"}])
    with closing(Bindings(tmp_path / "bindings.db", kb)) as db:
        db.update("local", [(DOC, replace(SONG, artist_id=PID))])
        key = db.key("local", DOC)
        assert db.lookup([key])[0].slots == [(PID, "composer", 880)]
        db.db.execute("UPDATE binding SET slots=replace(slots,'vgmdb:artist:1','vgmdb:artist:3')")
        with pytest.raises(ValueError):
            db.lookup([key])
