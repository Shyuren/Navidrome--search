"""Synthetic offline oracle for the opt-in Rust interop test."""

import json
import sqlite3
import sys
from contextlib import closing
from dataclasses import asdict
from pathlib import Path

from app.m5_kb.bindings import Bindings, base_digest, project_match
from app.m5_kb.build import (
    checksum,
    dictionary_digest,
    digest,
    logical_digest,
    open_kb,
    rules_digest,
)
from app.m5_kb.m6_album import album_member_digest, make_member_doc
from app.m5_kb.match import Song, match
from app.m5_kb.normalize import norm
from app.m5_kb.schema import PUBLIC, immutable

root = Path(sys.argv[1])


def setup():
    path = root / "work_kb.db"
    with closing(sqlite3.connect(path)) as db:
        db.executescript(PUBLIC)
        meta = dict(
            schema=digest(PUBLIC), rules_version=rules_digest(), norm_version=dictionary_digest()
        )
        db.executemany("INSERT INTO meta VALUES(?,?)", meta.items())
        db.execute("INSERT INTO proof(proof_id) VALUES('proof')")
        for index in range(33):
            wid, pid = f"work{index}", f"person{index}"
            title = "Sky World" if index == 0 else f"World {index}"
            db.executemany("INSERT INTO entity VALUES(?,?)", [(wid, "work"), (pid, "person")])
            db.execute("INSERT INTO work VALUES(?,?,'anime',2020,NULL)", (wid, title))
            db.execute("INSERT INTO person VALUES(?,?)", (pid, f"歌手 {index}"))
            for kind, uid, name in [("work", wid, title), ("person", pid, f"歌手 {index}")]:
                db.execute(
                    "INSERT INTO alias VALUES(?,?,'ja',?,?,'norm',0,0)",
                    (kind, uid, name, norm(name)),
                )
        db.execute("INSERT INTO identity VALUES('bangumi:subject:1','work0')")
        for index in range(64):
            rid, title = f"rec{index}", f"水の証 Star {index}"
            db.execute("INSERT INTO entity VALUES(?,'recording')", (rid,))
            db.execute(
                "INSERT INTO recording VALUES(?,?,?,180000,2020,'studio')",
                (rid, title, norm(title)),
            )
            db.execute("INSERT INTO performer VALUES(?,'person0','main')", (rid,))
            db.execute(
                "INSERT INTO alias VALUES('recording',?,'ja',?,?,'norm',0,0)",
                (rid, title, norm(title)),
            )
            db.execute("INSERT INTO release_track VALUES(?,NULL,1,1,?,'sky world')", (rid, rid))
            for position in range(31 + index if index < 3 else 1):
                db.execute(
                    "INSERT INTO work_recording VALUES(?,?,'op','proof',950)",
                    (f"work{position}", rid),
                )
                db.execute(
                    "INSERT INTO credit VALUES(?,?,'composer',950)", (rid, f"person{position}")
                )
        meta["kb_version"] = logical_digest(db)
        db.execute("INSERT INTO meta VALUES('kb_version',?)", (meta["kb_version"],))
        db.commit()
    meta["kb_sha256"] = checksum(path)
    folder = root / meta["kb_sha256"]
    folder.mkdir()
    path.rename(folder / path.name)
    (root / "CURRENT").write_text(
        json.dumps(dict(sha256=folder.name, kb_version=meta["kb_version"]))
    )
    with closing(open_kb(root)) as kb, closing(Bindings(root / "base.db", kb)) as bindings:
        old = Song(
            title="水の証 Star 0", artist="歌手 0", album="Sky World", duration_ms=180000, year=2020
        )
        bindings.update("source", [(make_member_doc("source", "1", "s7", old), old)])
    meta["base_bindings_sha256"] = checksum(root / "base.db")
    (root / "meta").write_text(json.dumps(meta))
    tasks = []
    for index in range(5000):
        song = Song(
            title=f"水の証 Star {index % 64}",
            artist="歌手 0",
            album="Sky World",
            duration_ms=180000,
            year=2020,
            locale="ja",
        )
        if index % 10 < 4:
            song = Song(
                **{**vars(song), "version": ("cover", "live", "remix", "instrumental")[index % 10]}
            )
        elif index % 10 == 4:
            song = Song(**{**vars(song), "artist": "別人"})
        elif index % 10 == 5:
            song = Song(
                title="水の証 Star 5 ～ボーナストラック～", artist="歌手 0", duration_ms=230000
            )
        elif index % 10 in (6, 7):
            song = Song(title=song.title)
        song_id = f"s{index}"
        doc = make_member_doc("source", "1", song_id, song)
        tasks.append(
            dict(
                kind="binding",
                task_id="",
                library="1",
                song_id=song_id,
                entity_instance=song_id,
                base_digest=base_digest(doc),
                authorized=True,
                deleted=False,
                isolation_state="V",
                album_id=None,
                member_digest=None,
                doc=doc,
                song=asdict(song),
            )
        )
    album = []
    for song_id, song in [
        ("extra", Song(title="Opening")),
        ("blocked", Song(title="Bonus", version="cover")),
        ("conflict", Song(title="水の証 Star 0", artist="歌手 0", version="live")),
    ]:
        album.append(
            dict(
                song_id=song_id,
                library="1",
                song=vars(song),
                doc=make_member_doc("source", "1", song_id, song, album_id="sky"),
            )
        )
    seed = dict(
        instance="source",
        library="1",
        album_id="sky",
        source_rev="r1",
        member_digest=album_member_digest(album),
        public_title="Sky World OST",
        year=2020,
        flags=[],
    )
    tasks.append(
        dict(
            kind="album",
            task_id="",
            library="1",
            album_id="sky",
            album_instance="a1",
            source_rev="r1",
            member_digest=seed["member_digest"],
            fact_version="v1",
            album_policy_version="v4",
            seed=seed,
            members=album,
            flags=[],
        )
    )
    (root / "tasks").write_text(json.dumps(tasks, ensure_ascii=False))


def compare(candidate):
    tasks = json.loads((root / "tasks").read_text())
    with closing(open_kb(root)) as kb, closing(immutable(candidate / "bindings.db")) as db:
        assert (
            checksum(root / "base.db")
            == json.loads((root / "meta").read_text())["base_bindings_sha256"]
        )
        for index, task in enumerate(tasks[:-1]):
            (row,) = db.execute("SELECT * FROM binding WHERE song=?", (task["song_id"],))
            expected = match(kb, Song(**task["song"]))
            projection = project_match(kb, expected)
            assert (row["rid"], row["reason"]) == (expected.rid, expected.reason)
            assert json.loads(row["refs"]) == projection.wire()
            assert list(map(tuple, json.loads(row["slots"]))) == projection.slots
            assert row["truncated"] == projection.truncated
            assert bool(row["rid"]) == (index % 10 >= 8), (index, row["reason"])
        assert [tuple(row) for row in db.execute("SELECT song,wid,confidence FROM album_work")] == [
            ("extra", "work0", 900)
        ]
    print("5000/5000 parity, 2000 version negatives, 0 false bindings")


if len(sys.argv) == 2:
    setup()
else:
    compare(Path(sys.argv[2]))
