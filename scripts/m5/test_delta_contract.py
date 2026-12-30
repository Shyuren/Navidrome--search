"""Producer contract pinned to search-runtime publish/hot.rs at daf3f69a.

The verifier below independently mirrors Rust's denied fields, integer types,
limits and JSON seal. Existing historical protocol assertions stay untouched.
"""

import copy
import hashlib
import json
import re
import sqlite3
from contextlib import closing
from pathlib import Path
from unicodedata import normalize

import pytest

from app.m5_kb.bindings import Bindings
from app.m5_kb.build import build, checksum, offline, open_kb
from app.m5_kb.delta import (MAX_DELTA_BYTES, binding_rows, clone, delta_payload,
                             emit_delta_bundle, split_delta_packets, write_delta_packets)
from app.m5_kb.local_library import decode
from app.m5_kb.m6_album import make_member_doc
from app.m5_kb.match import Song
from app.m5_kb.sources.cache import canonical
from app.m5_kb.supplement import apply_supplement
from scripts.m5.test_recall_first import TV, YUNA, fixture


def rust_json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def assert_rust_packet(raw):
    assert 0 < len(raw) <= 1 << 20
    packet = json.loads(raw)
    required = {"schema", "bundle_id", "kb_version", "source_instance", "library",
                "bindings_sha256", "entries"}
    assert required <= packet.keys() <= required | {"base_generation", "base_visible_seq"}
    assert packet["schema"] == "nd-search-delta-rebind/v1"
    assert re.fullmatch(r"[A-Za-z0-9_-]{1,64}", packet["bundle_id"])
    for key in ("kb_version", "source_instance", "library"):
        assert type(packet[key]) is str
    if "base_generation" in packet:
        assert type(packet["base_generation"]) is str
    if "base_visible_seq" in packet:
        assert type(packet["base_visible_seq"]) is int
        assert 0 <= packet["base_visible_seq"] < 1 << 64
    assert 1 <= len(packet["entries"]) <= 512
    assert len({e["song_id"] for e in packet["entries"]}) == len(packet["entries"])
    for entry in packet["entries"]:
        assert {"song_id", "projection"} <= entry.keys() <= {
            "song_id", "projection", "works", "relations", "credits", "rid", "remove"}
        assert type(entry["song_id"]) is str
        assert type(entry["projection"]) is str
        assert re.fullmatch(r"[a-f0-9]{64}", entry["projection"])
        assert entry.get("rid") is None or type(entry["rid"]) is str
        assert type(entry.get("remove", False)) is bool
        for name in ("works", "relations", "credits"):
            assert type(entry.get(name, [])) is list
            for edge in entry.get(name, []):
                id_field, relation = ("person_id", "role") if name == "credits" else ("work_id", "relation")
                assert set(edge) == {id_field, relation, "confidence"}
                assert type(edge[id_field]) is type(edge[relation]) is str
                assert type(edge["confidence"]) is int and 0 <= edge["confidence"] < 1 << 64
    body = {k: v for k, v in packet.items() if k != "bindings_sha256"}
    assert hashlib.sha256(rust_json(body)).hexdigest() == packet["bindings_sha256"]
    assert normalize("NFC", raw.decode()) == raw.decode()
    return packet


def row(*, works=None, slots=None, rid=None):
    refs = dict(works=works or [], credits=[dict(name="Display only", role=s[1], aliases=[])
                                          for s in slots or []])
    return dict(projection="a" * 64, kb_version="kb", rid=rid,
                refs=json.dumps(refs, ensure_ascii=False), slots=json.dumps(slots or []))


def payload(old, new, **kwargs):
    return delta_payload(old, new, kb_version="kb", source_instance="source", library="1", **kwargs)


def test_exact_rust_entry_edges_and_optional_watermarks():
    work = dict(work_id=TV, relation="ed", confidence=990, title="Display title",
                aliases=["表示名"], media_type="tv", source="kb")
    bundle, report = payload({}, {"song": row(works=[work], slots=[[YUNA, "composer", 950]], rid="recording")},
                             base_generation="generation-1", base_visible_seq=9)
    packet = assert_rust_packet(canonical(bundle))
    assert packet["entries"] == [dict(song_id="song", projection="a" * 64, rid="recording",
                                     works=[dict(work_id=TV, relation="ed", confidence=990)],
                                     credits=[dict(person_id=YUNA, role="composer", confidence=950)])]
    assert packet["base_generation"] == "generation-1" and packet["base_visible_seq"] == 9
    assert "generation" not in packet
    assert report["added"] == report["changed"] == 1


def test_removal_keeps_base_digest_and_clears_binding():
    bundle, report = payload({"song": row(rid="recording")}, {})
    assert assert_rust_packet(canonical(bundle))["entries"] == [
        dict(song_id="song", projection="a" * 64, rid=None, remove=True)]
    assert report["deleted"] == 1
    assert "base_generation" not in bundle and "base_visible_seq" not in bundle


def test_seal_matches_exact_nfc_compact_utf8_body():
    work = dict(work_id="work:cafe\u0301-日本", relation="ed", confidence=1000)
    bundle, _ = payload({}, {"song:e\u0301": row(works=[work], slots=[["person:e\u0301", "composer", 950]])})
    body = {k: v for k, v in bundle.items() if k != "bindings_sha256"}
    raw = rust_json(body)
    assert b"\\u" not in raw and "café-日本".encode() in raw
    assert b" " not in raw
    assert bundle["bindings_sha256"] == hashlib.sha256(raw).hexdigest()
    assert_rust_packet(rust_json(bundle))
    composed = copy.deepcopy(bundle)
    composed["entries"][0]["works"][0]["work_id"] = "work:café-日本"
    assert bundle == composed
    body["library"] = "other"
    assert hashlib.sha256(rust_json(body)).hexdigest() != bundle["bindings_sha256"]
    body["library"] = "1"
    body["bundle_id"] = "different"
    assert hashlib.sha256(rust_json(body)).hexdigest() != bundle["bindings_sha256"]


def test_credit_identity_or_confidence_changes_are_not_lost():
    old = {"song": row(slots=[["person:old", "composer", 900]])}
    new = {"song": row(slots=[["person:new", "composer", 950]])}
    assert old["song"]["refs"] == new["song"]["refs"]
    bundle, report = payload(old, new)
    assert report["modified"] == 1
    assert assert_rust_packet(canonical(bundle))["entries"][0]["credits"][0]["person_id"] == "person:new"


@pytest.mark.parametrize("count,expected", [(1, [1]), (512, [512]), (513, [512, 1]), (1025, [512, 512, 1])])
def test_entry_count_split_order_seals_and_determinism(count, expected):
    bundle, _ = payload({}, {f"song:{i:04d}": row() for i in reversed(range(count))})
    packets = list(split_delta_packets(bundle))
    assert [len(p["entries"]) for p in packets] == expected
    assert [e["song_id"] for p in packets for e in p["entries"]] == sorted(
        e["song_id"] for e in bundle["entries"])
    assert len({p["bundle_id"] for p in packets}) == len(packets)
    assert len({p["bindings_sha256"] for p in packets}) == len(packets)
    assert packets == list(split_delta_packets(bundle))
    for packet in packets:
        assert_rust_packet(canonical(packet))


def test_utf8_byte_limit_splits_below_512_entries(tmp_path):
    works = [dict(work_id=f"work:{i}:" + "作" * 30, relation="ed", confidence=1000) for i in range(32)]
    bundle, report = payload({}, {f"song:{i:04d}": row(works=works) for i in range(300)})
    assert len(canonical(bundle)) > 1 << 20
    write_delta_packets(tmp_path, bundle, report, requires_local_reprojection=False)
    assert report["delta_packets"] > 1
    paths = sorted((tmp_path / "delta").glob("*.json"))
    assert len(paths) == report["delta_packets"]
    packets = []
    for path in paths:
        raw = path.read_bytes()
        assert len(raw) <= MAX_DELTA_BYTES
        packets.append(assert_rust_packet(raw))
    assert [e for p in packets for e in p["entries"]] == bundle["entries"]


def test_unshardable_single_entry_fails_without_publishing(tmp_path):
    bundle, report = payload({}, {"song": row(rid="x" * MAX_DELTA_BYTES)})
    with pytest.raises(ValueError, match="single delta entry"):
        write_delta_packets(tmp_path, bundle, report, requires_local_reprojection=False)
    assert not list(tmp_path.rglob("*.json"))


def test_empty_payload_never_writes_packet(tmp_path):
    bundle, report = payload({"song": row()}, {"song": row()})
    assert list(split_delta_packets(bundle)) == []
    write_delta_packets(tmp_path, bundle, report, requires_local_reprojection=True)
    assert report["delta_packets"] == 0 and report["delta_files"] == []
    assert not list(tmp_path.rglob("*.json"))


@pytest.mark.parametrize("seq", [-1, True, 1 << 64])
def test_invalid_base_watermarks_rejected(seq):
    with pytest.raises(ValueError, match="visible sequence"):
        payload({}, {"song": row()}, base_visible_seq=seq)


@pytest.fixture(scope="module")
def snapshot(tmp_path_factory):
    root = tmp_path_factory.mktemp("delta-kb")
    fixture(root)
    target = root / "snapshot"
    with offline():
        build(root, target, strict=True)
    pointer = decode((target / "CURRENT").read_bytes())
    return target, target / pointer["sha256"] / "work_kb.db", pointer["kb_version"]


@pytest.fixture
def local_inputs(tmp_path, snapshot):
    target, kb_path, version = snapshot
    songs = [("trust", Song("trust you", "伊藤由奈")), ("friend", Song("Friends", "Stephanie"))]
    items = [dict(doc=make_member_doc("source", "1", song_id, song), song=vars(song)) for song_id, song in songs]
    base, old = tmp_path / "base.jsonl", tmp_path / "old.db"
    base.write_bytes(b"".join(canonical(item) + b"\n" for item in items))
    with closing(open_kb(target)) as kb, closing(Bindings(old, kb)) as store:
        store.update("source", [(item["doc"], Song(**item["song"])) for item in items])
    old.chmod(0o400)
    return kb_path, version, base, old


@pytest.mark.parametrize("patch,new_version,changed", [
    ({"bind_songs": [dict(song_id="trust", wid=TV, relation="ed")]}, False, True),
    ({"add_recordings": [dict(wid=TV, title="trust you", artists=[YUNA], relation="ed")]}, True, True),
    ({"add_aliases": [dict(wid=TV, aliases=["作品補充名"])]}, True, True),
    ({"bind_songs": [dict(song_id="friend", rid="anisongdb:recording:8996")]}, False, False),
    ({"add_recordings": [dict(wid=TV, title="No local title", artists=[YUNA], relation="ed")]}, True, False),
])
def test_supplement_only_outputs_packets_with_version_prerequisite(tmp_path, local_inputs, patch, new_version, changed):
    kb_path, version, base, old = local_inputs
    patch_path, output = tmp_path / "patch.json", tmp_path / "result"
    patch_path.write_bytes(canonical(patch))
    before = {p: checksum(p) for p in (kb_path, base, old)}
    with offline():
        report = apply_supplement(kb_path, old, base, patch_path, output, source_instance="source", library="1")
    assert report["requires_local_reprojection"] is new_version
    assert bool(report["changed"]) is changed
    assert (report["required_kb_version"] != version) is new_version
    assert report["required_kb_version"] == decode((output / "CURRENT").read_bytes())["kb_version"]
    assert report == decode((output / "diff.json").read_bytes())
    assert (output / "delta").is_dir()
    assert not (output / "delta" / "diff.json").exists()
    assert not (output / "bundle.json").exists()
    assert bool(report["delta_files"]) is changed
    assert sorted(p.name for p in (output / "delta").iterdir()) == [Path(p).name for p in report["delta_files"]]
    for name in report["delta_files"]:
        packet = assert_rust_packet((output / name).read_bytes())
        assert packet["kb_version"] == report["required_kb_version"]
        assert packet["bindings_sha256"] != checksum(output / "bindings.db")
    if new_version:
        assert "zero-WAN reprojection" in report["next_action"]
    assert "atomically rename only delta/*.json" in report["next_action"]
    for path, seal in before.items():
        assert checksum(path) == seal
        assert not any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-shm", "-journal"))


def test_supplement_album_expands_to_multiple_packets(tmp_path, local_inputs):
    kb_path, version, base, old = local_inputs
    song = Song("Local album cue", "Unknown", "Shared OST")
    items = [dict(doc=make_member_doc("source", "1", f"cue:{i:04d}", song, album_id="shared"),
                  song=vars(song)) for i in range(513)]
    base.write_bytes(b"".join(canonical(item) + b"\n" for item in items))
    patch_path, output = tmp_path / "patch.json", tmp_path / "result"
    patch_path.write_bytes(canonical(dict(bind_albums=[dict(album_id="shared", wid=TV)])))
    with offline():
        report = apply_supplement(kb_path, old, base, patch_path, output, source_instance="source", library="1")
    assert report["affected"] == report["added"] == report["changed"] == 513
    assert report["delta_packets"] == 2
    assert report["required_kb_version"] == version
    packets = [assert_rust_packet((output / name).read_bytes()) for name in report["delta_files"]]
    assert [len(p["entries"]) for p in packets] == [512, 1]
    assert [e["song_id"] for p in packets for e in p["entries"]] == [f"cue:{i:04d}" for i in range(513)]


def test_diff_empty_skips_disk_packet_and_marks_new_kb(tmp_path, local_inputs):
    _, version, _, old = local_inputs
    candidate = tmp_path / "candidate.db"
    clone(old, candidate)
    with closing(sqlite3.connect(candidate)) as db, db:
        db.execute("UPDATE binding SET kb_version='new-kb'")
    output = tmp_path / "result"
    report = emit_delta_bundle(old, candidate, output, source_instance="source", library="1")
    assert report["changed"] == report["delta_packets"] == 0
    assert report["requires_local_reprojection"] is True
    assert report["required_kb_version"] == "new-kb" != version
    assert not list((output / "delta").iterdir())
    assert (output / "diff.json").is_file()


def test_diff_many_rows_exports_only_legal_packets(tmp_path, local_inputs):
    _, version, _, old = local_inputs
    candidate = tmp_path / "candidate.db"
    clone(old, candidate)
    with closing(sqlite3.connect(candidate)) as db, db:
        db.executemany("INSERT INTO binding SELECT instance,library,?,projection,kb_version,rid,scores,reason,refs,slots,truncated,confidence,locale,missing,sample FROM binding WHERE song='friend'",
                       [(f"new:{i:04d}",) for i in range(1025)])
    output = tmp_path / "result"
    report = emit_delta_bundle(old, candidate, output, source_instance="source", library="1")
    assert report["changed"] == 1025 and report["delta_packets"] == 3
    assert report["requires_local_reprojection"] is False
    assert report["required_kb_version"] == version
    packets = [assert_rust_packet((output / name).read_bytes()) for name in report["delta_files"]]
    assert [len(p["entries"]) for p in packets] == [512, 512, 1]
    assert sorted(p.relative_to(output).as_posix() for p in output.rglob("*.json")) == sorted(
        ["diff.json", *report["delta_files"]])
    assert len(binding_rows(candidate, "source", "1")) == 1027
