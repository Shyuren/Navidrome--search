"""Offline supplements, immutable inputs, targeted selection and delta CLI tests."""

import copy
import io
import json
import sqlite3
import sys
import tempfile
import time
import unittest
from contextlib import closing, redirect_stdout
from pathlib import Path
from unittest import mock

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.m4_sync import docs
from app.m5_kb.bindings import Bindings, base_digest, project_match
from app.m5_kb.build import build, checksum, offline, open_kb
from app.m5_kb.delta import (SupplementBindings, binding_rows, clone, delta_payload,
                             emit_delta_bundle, output_target)
from app.m5_kb.local_library import decode, index_library, iter_members, select_members
from app.m5_kb.m6_album import make_member_doc
from app.m5_kb.match import Song, Match, match_batch
from app.m5_kb.schema import immutable
from app.m5_kb.sources.cache import canonical, digest
from app.m5_kb.supplement import apply_supplement
from app.m5_kb.supplement_format import load_patch
from scripts.m5 import apply_supplement as cli, offline_rebind_worker as worker, rebuild_m7_kb
from scripts.m5.test_delta_contract import assert_rust_packet
from scripts.m5.test_recall_first import fixture, TV, MOVIE, YUNA, FILM

PID = "anisongdb:artist:55"
RID = "mb:recording:supplement-trust-you"


class IncrementalSupplement(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.tmp.cleanup)
        root = Path(cls.tmp.name)
        fixture(root)
        cls.snapshot = root / "snapshot"
        build(root, cls.snapshot, strict=True)
        cls.pointer = decode((cls.snapshot / "CURRENT").read_bytes())
        cls.kb_path = cls.snapshot / cls.pointer["sha256"] / "work_kb.db"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.base = self.root / "base.jsonl"
        self.old = self.root / "old.db"
        self.patch_path = self.root / "supplement.yaml"
        self.output = self.root / "result"
        songs = [
            ("trust", Song("trust you", "伊藤由奈"), "trust-album"),
            ("alias", Song("An Ambiguous Ballad", "别名测试艺人"), "alias-album"),
            ("steady", Song("Qualia", "UVERworld"), "steady-album"),
            ("ost", Song("Prototype (TV-Size 1)", "石川智晶", FILM.replace("blazer", "blazor") + " OST"), "ost-album"),
            ("friend", Song("Friends", "Stephanie"), "friend-album"),
        ]
        self.items = [dict(doc=make_member_doc("source", "1", key, song, album_id=album), song=vars(song))
                      for key, song, album in songs]
        self.base.write_bytes(b"".join(canonical(item) + b"\n" for item in self.items))
        with closing(open_kb(self.snapshot)) as kb, closing(Bindings(self.old, kb)) as bindings:
            bindings.update("source", [(i["doc"], Song(**i["song"])) for i in self.items])
        self.old.chmod(0o400)
        self.before = {p: checksum(p) for p in (self.old, self.kb_path, self.base)}

    def unchanged(self):
        for path, expected in self.before.items():
            self.assertEqual(checksum(path), expected)
            for suffix in ("-wal", "-shm", "-journal"):
                self.assertFalse(Path(str(path) + suffix).exists())

    def delta_entries(self):
        report = decode((self.output / "diff.json").read_bytes())
        paths = sorted((self.output / "delta").iterdir())
        self.assertEqual([str(p.relative_to(self.output)) for p in paths], report["delta_files"])
        self.assertEqual(len(paths), report["delta_packets"])
        self.assertFalse((self.output / "bundle.json").exists())
        entries = []
        for number, path in enumerate(paths, 1):
            packet = assert_rust_packet(path.read_bytes())
            self.assertEqual(path.name, f"{number:06d}-{packet['bundle_id']}.json")
            self.assertEqual(packet["bundle_id"], digest({k: v for k, v in packet.items()
                                                       if k not in ("bundle_id", "bindings_sha256")}))
            self.assertEqual(packet["kb_version"], report["required_kb_version"])
            self.assertEqual((packet["source_instance"], packet["library"]), ("source", "1"))
            entries.extend(packet["entries"])
        self.assertEqual(len(entries), report["changed"])
        self.assertEqual([e["song_id"] for e in entries], sorted({e["song_id"] for e in entries}))
        return entries

    def output_projection(self, song_id):
        item = next(i for i in self.items if i["doc"]["key"]["id"] == song_id)
        with closing(open_kb(self.output)) as kb, closing(SupplementBindings(self.output / "bindings.db", kb, readonly=True)) as bindings:
            return bindings.lookup([bindings.key("source", item["doc"])])[0]

    def run_patch(self, patch, *, base=None, limit=5000):
        if isinstance(patch, str):
            self.patch_path.write_text(patch)
        else:
            self.patch_path.write_bytes(canonical(patch))
        started = time.monotonic()
        with offline():
            report = apply_supplement(self.kb_path, self.old, base or self.base,
                                      self.patch_path, self.output,
                                      source_instance="source", library="1", max_affected=limit)
        self.patch_seconds = time.monotonic() - started
        entries = self.delta_entries()
        self.assertEqual(report, decode((self.output / "diff.json").read_bytes()))
        pointer = decode((self.output / "CURRENT").read_bytes())
        self.assertEqual(report["required_kb_version"], pointer["kb_version"])
        with closing(open_kb(self.output)) as kb, closing(SupplementBindings(self.output / "bindings.db", kb, readonly=True)) as bindings:
            for entry in entries:
                self.assertIs(type(entry["projection"]), str)
                item = next(i for i in self.items if i["doc"]["key"]["id"] == entry["song_id"])
                key = bindings.key("source", item["doc"])
                self.assertEqual(entry["projection"], key.projection)
                self.assertEqual(entry["projection"], base_digest(item["doc"]))
                projection = bindings.lookup([key])[0]
                if entry.get("remove"):
                    self.assertFalse(projection.wire())
                else:
                    self.assertEqual(entry["works"], [{k: ref[k] for k in ("work_id", "relation", "confidence")}
                                                     for ref in projection.works])
                    self.assertEqual(entry["credits"], [dict(person_id=pid, role=role, confidence=confidence)
                                                       for pid, role, confidence in projection.slots])
        self.unchanged()
        return report, entries

    def recording_patch(self):
        return dict(add_recordings=[dict(wid=TV, title="trust you", artists=[YUNA],
                                        relation="ed", aliases=["相信你"], rid=RID)])

    def test_add_one_recording_targeted_under_one_second(self):
        with mock.patch("app.m5_kb.supplement.match_batch", wraps=match_batch) as matcher:
            report, entries = self.run_patch(self.recording_patch())
        self.assertLess(report["elapsed_ms"], 1000)
        self.assertLess(self.patch_seconds, 1)
        self.assertEqual(report["affected"], 1)
        self.assertEqual(matcher.call_count, 1)
        self.assertEqual([e["song_id"] for e in entries], ["trust"])
        self.assertEqual(entries[0]["rid"], RID)
        self.assertEqual(entries[0]["works"][0]["work_id"], TV)
        self.assertEqual(report["modified"], 1)

    def test_misspelled_album_and_yaml(self):
        report, entries = self.run_patch("bind_albums:\n  - album_id: ost-album\n    album: '" +
                                       self.items[3]["song"]["album"] + "'\n    wid: " + MOVIE + "\n")
        self.assertLess(report["elapsed_ms"], 1000)
        self.assertLess(self.patch_seconds, 1)
        self.assertEqual(report["affected"], 1)
        self.assertEqual([e["song_id"] for e in entries], ["ost"])
        self.assertEqual(entries[0]["works"][0]["work_id"], MOVIE)

    def test_one_artist_alias_indexed_under_one_second(self):
        index = self.root / "indexed.db"
        self.assertEqual(index_library(self.base, index), len(self.items))
        report, entries = self.run_patch(dict(add_aliases=[dict(pid=PID, aliases=["别名测试艺人"])]), base=index)
        self.assertLess(report["elapsed_ms"], 1000)
        self.assertLess(self.patch_seconds, 1)
        self.assertEqual(report["affected"], 1)
        self.assertEqual([e["song_id"] for e in entries], ["alias"])
        self.assertEqual(entries[0]["rid"], "anisongdb:recording:51")
        self.assertEqual(len(list(select_members(index, "1", set()))), 0)

    def test_work_alias_refreshes_existing_projections(self):
        report, entries = self.run_patch(dict(add_aliases=[dict(wid=TV, aliases=["高达零零补充名"])]))
        self.assertEqual([e["song_id"] for e in entries], ["friend"])
        self.assertIn("高达零零补充名", self.output_projection("friend").works[0]["aliases"])
        self.assertEqual(report["affected"], 1)

    def test_explicit_add_remove_and_noop(self):
        report, entries = self.run_patch(dict(bind_songs=[
            dict(song_id="friend", action="remove"),
            dict(title="trust you", artist="伊藤由奈", wid=TV, relation="ed"),
            dict(song_id="steady", rid="anisongdb:recording:10216"),
        ]))
        self.assertEqual((report["deleted"], report["modified"]), (1, 1))
        self.assertEqual([e["song_id"] for e in entries], ["friend", "trust"])
        self.assertTrue(entries[0]["remove"])

    def test_remove_one_work_and_append_other_work(self):
        _, entries = self.run_patch(dict(bind_songs=[dict(song_id="friend", wid=TV, action="remove"),
                                                   dict(song_id="steady", wid=TV, relation="insert")]))
        self.assertFalse(next(e for e in entries if e["song_id"] == "friend")["works"])
        self.assertEqual({r["work_id"] for r in next(e for e in entries if e["song_id"] == "steady")["works"]}, {MOVIE, TV})

    def test_recording_and_explicit_bind_in_one_patch(self):
        patch = self.recording_patch()
        patch["bind_songs"] = [dict(song_id="trust", rid=RID)]
        _, entries = self.run_patch(patch)
        self.assertEqual(entries[0]["rid"], RID)

    def test_recording_title_collision_uses_artist_disambiguation(self):
        _, entries = self.run_patch(dict(add_recordings=[dict(
            wid=TV, title="An Ambiguous Ballad", artists=[YUNA], relation="ed", rid=RID)]))
        self.assertNotIn("steady", [e["song_id"] for e in entries])
        self.assertEqual(len(entries), 0)

    def test_new_local_song_is_added_without_existing_binding(self):
        with closing(open_kb(self.snapshot)) as kb, closing(Bindings(self.old, kb)) as store:
            with store.db:
                store.db.execute("DELETE FROM binding WHERE song='trust'")
        self.before[self.old] = checksum(self.old)
        report, entries = self.run_patch(self.recording_patch())
        self.assertEqual((report["added"], report["modified"], report["deleted"]), (1, 0, 0))
        self.assertEqual([e["song_id"] for e in entries], ["trust"])

    def test_existing_album_evidence_survives_work_alias_refresh(self):
        song = Song("Uncatalogued cue", "Unknown", "Album")
        self.items[3] = dict(doc=make_member_doc("source", "1", "ost", song, album_id="ost-album"), song=vars(song))
        self.base.write_bytes(b"".join(canonical(i) + b"\n" for i in self.items))
        with closing(open_kb(self.snapshot)) as kb, closing(Bindings(self.old, kb)) as store:
            key = store.key("source", self.items[3]["doc"])
            result = Match(reason="album-bind", works=((MOVIE, "ost", 900, "kb"),))
            with store.db:
                store._clear("source", "1", "ost")
                store._insert_binding(key, result, project_match(kb, result), song, "")
                store.db.execute("INSERT INTO album_work VALUES(?,?,?,?,?,?,?,?)", (*key.values(), MOVIE, "ost", 900))
        self.before = {p: checksum(p) for p in (self.old, self.kb_path, self.base)}
        _, entries = self.run_patch(dict(add_aliases=[dict(wid=MOVIE, aliases=["电影新译名"])]))
        entry = next(e for e in entries if e["song_id"] == "ost")
        self.assertEqual(entry["works"][0]["relation"], "ost")
        with closing(open_kb(self.output)) as kb, closing(Bindings(self.output / "bindings.db", kb, readonly=True)) as store:
            projection = store.lookup([store.key("source", self.items[3]["doc"])])[0]
            self.assertEqual([{k: ref[k] for k in ("work_id", "relation", "confidence")}
                              for ref in projection.works], entry["works"])

    def test_missing_dependent_doc_fails_closed(self):
        self.base.write_bytes(b"".join(canonical(i) + b"\n" for i in self.items if i["doc"]["key"]["id"] != "friend"))
        self.before[self.base] = checksum(self.base)
        with self.assertRaisesRegex(ValueError, "lack local"):
            self.run_patch(dict(add_aliases=[dict(wid=TV, aliases=["新译名"])]))
        self.assertFalse(self.output.exists())
        self.unchanged()

    def test_other_library_bindings_are_preserved(self):
        with closing(sqlite3.connect(self.old)) as db, db:
            db.execute("INSERT INTO binding SELECT instance,'other',song,projection,kb_version,rid,scores,reason,refs,slots,truncated,confidence,locale,missing,sample FROM binding WHERE song='steady'")
        self.before[self.old] = checksum(self.old)
        before = binding_rows(self.old, "source", "other")
        self.run_patch(self.recording_patch())
        self.assertEqual(binding_rows(self.output / "bindings.db", "source", "other"), before)

    def test_invalid_patches_leave_no_output_and_unchanged_sources(self):
        invalid = [
            {}, {"typo": []}, {"add_recordings": [{}]},
            dict(add_recordings=[dict(wid="missing", title="trust you", artists=[YUNA], relation="ed")]),
            dict(add_aliases=[dict(wid=TV, pid=YUNA, aliases=["bad"])]),
            dict(add_aliases=[dict(pid=PID, aliases=["Stephanie"])]),
            dict(add_aliases=[dict(pid=PID, aliases=[""])]),
            dict(bind_songs=[dict(wid=TV)]), dict(bind_songs=[dict(song_id="trust")]),
            dict(bind_albums=[dict(album_id="does-not-exist", wid=TV)]),
            dict(bind_songs=[dict(song_id="trust", wid="missing")]),
            dict(bind_songs=[dict(song_id="trust", wid=TV, surprise=True)]),
            dict(bind_songs=[dict(title="Qualia", artist="Wrong", wid=TV)]),
            dict(add_aliases=[dict(pid=PID, aliases=["a"])] * 501),
            '{"bind_songs":[],"bind_songs":[]}',
            "add_aliases: &x\n  - pid: " + PID + "\n    aliases: *x\n",
            "bind_songs:\n  - song_id: trust\n    song_id: steady\n    wid: " + TV + "\n",
        ]
        for patch in invalid:
            with self.subTest(patch=str(patch)[:100]):
                with self.assertRaises(ValueError):
                    self.run_patch(patch)
                self.assertFalse(self.output.exists())
                self.unchanged()
                self.assertFalse(any(p.is_dir() for p in self.root.iterdir()))

    def test_limit_and_stale_metadata_fail_closed(self):
        with self.assertRaises(ValueError):
            self.run_patch(dict(bind_songs=[dict(song_id="trust", wid=TV), dict(song_id="steady", wid=TV)]), limit=1)
        altered = copy.deepcopy(self.items)
        altered[0]["doc"]["aliases"] = ["stale"]
        self.base.write_bytes(b"".join(canonical(i) + b"\n" for i in altered))
        with self.assertRaisesRegex(ValueError, "stale"):
            self.run_patch(self.recording_patch())
        self.assertFalse(self.output.exists())
        self.assertEqual(checksum(self.old), self.before[self.old])

    def test_wal_source_and_output_overlap_rejected(self):
        for suffix in ("-wal", "-shm", "-journal"):
            sidecar = Path(str(self.old) + suffix)
            sidecar.touch()
            with self.assertRaises(ValueError):
                self.run_patch(self.recording_patch())
            sidecar.unlink()
        self.output.symlink_to(self.old)
        with self.assertRaises(ValueError):
            self.run_patch(self.recording_patch())
        self.assertEqual(checksum(self.old), self.before[self.old])
        for path in (self.old, self.root, Path("/var/lib/sonara-new/output"), Path("/etc/sonara-test")):
            with self.assertRaises(ValueError):
                output_target(path, [self.old])

    def test_diff_add_modify_delete_unchanged_and_statistics_only(self):
        candidate = self.root / "candidate.db"
        clone(self.old, candidate)
        with closing(sqlite3.connect(candidate)) as db:
            with db:
                db.execute("DELETE FROM binding WHERE song='friend'")
                db.execute("UPDATE binding SET scores='[1,2,3]',reason='new statistics' WHERE song='steady'")
                doc = self.items[0]["doc"]
                db.execute("INSERT INTO binding SELECT instance,library,'new-song',projection,kb_version,rid,scores,reason,refs,slots,truncated,confidence,locale,missing,sample FROM binding WHERE song='trust'")
                db.execute("UPDATE binding SET rid=NULL,refs='{}',slots='[]',truncated=0,confidence=0 WHERE song='steady'")
        with redirect_stdout(io.StringIO()):
            report = cli.main(["diff", "--diff-from", str(self.old), "--bindings", str(candidate),
                               "--emit-delta-bundle", str(self.output), "--source-instance", "source",
                               "--library", "1", "--kb-version", self.pointer["kb_version"]])
        self.assertEqual({k: report[k] for k in ("added", "modified", "deleted")}, dict(added=1, modified=1, deleted=1))
        entries = self.delta_entries()
        self.assertEqual([e["song_id"] for e in entries], ["friend", "new-song", "steady"])
        self.assertEqual(len(entries), report["changed"])
        self.assertTrue(entries[0]["remove"])
        old = binding_rows(self.old, "source", "1")
        new = copy.deepcopy(old)
        new["steady"]["scores"] = "[99]"
        new["steady"]["kb_version"] = "new-kb"
        payload, _ = delta_payload(old, new, kb_version="new-kb", source_instance="source", library="1")
        self.assertEqual(payload["entries"], [])
        self.unchanged()

    def test_duplicate_binding_versions_rejected(self):
        candidate = self.root / "candidate.db"
        clone(self.old, candidate)
        with closing(sqlite3.connect(candidate)) as db, db:
            db.execute("INSERT INTO binding SELECT instance,library,song,projection,'stale',rid,scores,reason,refs,slots,truncated,confidence,locale,missing,sample FROM binding WHERE song='steady'")
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            emit_delta_bundle(self.old, candidate, self.output, source_instance="source", library="1")
        self.assertFalse(self.output.exists())

    def test_local_sqlite_and_sonara_export_adapter(self):
        directory = self.root / "sonara-export" / "shards" / "base"
        directory.mkdir(parents=True)
        (directory / "part.json").write_bytes(canonical({"rows": self.items}))
        self.assertEqual(len(list(iter_members(directory.parents[1]))), len(self.items))
        shadow = self.root / "shadow.db"
        with closing(sqlite3.connect(shadow)) as db, db:
            db.execute("CREATE TABLE docs(data BLOB)")
            db.executemany("INSERT INTO docs VALUES(?)", [(canonical(i),) for i in self.items])
        before = checksum(shadow)
        self.assertEqual(len(list(iter_members(shadow))), len(self.items))
        self.assertEqual(checksum(shadow), before)
        self.assertFalse(Path(str(shadow) + "-shm").exists())
        with redirect_stdout(io.StringIO()):
            cli.main(["index-library", "--source", str(shadow), "--output", str(self.root / "index.db")])

    def test_base_docs_join_and_public_title_import(self):
        item = copy.deepcopy(self.items[2]["doc"])
        artist = dict(item, key=dict(kind="artist", id="artist"), instance="artist", name="UVERworld", edges=[])
        album = dict(item, key=dict(kind="album", id="steady-album"), instance="steady-album", name="Album", edges=[])
        item["edges"].append(dict(to=dict(kind="artist", id="artist"), role="primary", relation="artist"))
        self.base.write_bytes(b"".join(canonical(r) + b"\n" for r in (artist, album, item)))
        (member,) = iter_members(self.base)
        self.assertEqual(member["song"]["artist"], "UVERworld")
        self.assertEqual(member["song"]["album"], "Album")
        self.assertTrue(rebuild_m7_kb.public_titles(self.base))

    def test_local_worker_diff_cli(self):
        candidate = self.root / "candidate.db"
        with redirect_stdout(io.StringIO()):
            worker.main([str(self.base), str(self.snapshot), str(self.old), str(candidate),
                         "--local-library", "--source-instance", "source", "--library", "1",
                         "--diff-from", str(self.old), "--emit-delta-bundle", str(self.output)])
        entries = self.delta_entries()
        self.assertEqual(entries, [])
        self.assertEqual(decode((self.output / "diff.json").read_bytes())["required_kb_version"], self.pointer["kb_version"])
        self.unchanged()

    def test_worker_shard_diff_cli(self):
        shard = self.root / "task.jsonl"
        shard.write_text("fixture\n")
        candidate = self.root / "candidate"
        candidate.mkdir()
        clone(self.old, candidate / "bindings.db")
        with mock.patch.object(worker, "load", return_value=(dict(source_instance="source", kb_version=self.pointer["kb_version"]),
                                                             [dict(kind="binding", library="1")])), \
             mock.patch.object(worker, "publish", return_value=candidate), redirect_stdout(io.StringIO()):
            worker.main([str(shard), str(self.snapshot), str(self.old), str(self.root / "candidates"),
                         "--diff-from", str(self.old), "--emit-delta-bundle", str(self.output)])
        self.assertEqual(self.delta_entries(), [])
        self.unchanged()

    def test_rebuild_diff_cli(self):
        candidate = self.root / "candidate.db"
        with mock.patch.object(rebuild_m7_kb, "build_kb", return_value=dict(self.pointer)) as build_mock, \
             redirect_stdout(io.StringIO()):
            rebuild_m7_kb.main(["build-kb", "--cache", str(self.root / "cache"),
                "--base-cache", str(self.root / "base-cache"), "--old-db", str(self.kb_path),
                "--parts", str(self.base), "--output", str(self.snapshot), "--diff-from", str(self.old),
                "--bindings-output", str(candidate), "--emit-delta-bundle", str(self.output),
                "--source-instance", "source", "--library", "1"])
        self.assertEqual(build_mock.call_count, 1)
        entries = self.delta_entries()
        self.assertEqual(entries, [])
        self.assertEqual(decode((self.output / "diff.json").read_bytes())["required_kb_version"], self.pointer["kb_version"])
        self.unchanged()

    def test_sequential_supplement_preserves_private_overrides(self):
        self.run_patch(dict(bind_songs=[dict(song_id="steady", wid=TV, relation="insert")]))
        previous = self.output
        self.old = previous / "bindings.db"
        self.kb_path = previous / decode((previous / "CURRENT").read_bytes())["sha256"] / "work_kb.db"
        self.before = {p: checksum(p) for p in (self.old, self.kb_path, self.base)}
        self.output = self.root / "second"
        _, entries = self.run_patch(dict(add_aliases=[dict(wid=TV, aliases=["新作品译名"])]))
        entry = next(e for e in entries if e["song_id"] == "steady")
        self.assertEqual({w["work_id"] for w in entry["works"]}, {TV, MOVIE})
        self.assertIn("新作品译名", next(w for w in self.output_projection("steady").works if w["work_id"] == TV)["aliases"])

    def test_patch_cli(self):
        self.patch_path.write_bytes(canonical(self.recording_patch()))
        with redirect_stdout(io.StringIO()):
            cli.main(["apply", "--kb", str(self.kb_path), "--bindings", str(self.old),
                      "--library-data", str(self.base), "--patch", str(self.patch_path),
                      "--output", str(self.output), "--source-instance", "source", "--library", "1"])
        self.assertEqual(len(self.delta_entries()), 1)


if __name__ == "__main__":
    unittest.main()
