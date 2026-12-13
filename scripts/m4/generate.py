"""Build a deterministic mock catalog. Library membership uses strided integer IDs."""

import argparse
import hashlib
import json
import random
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

ALPHA = 1.2
VARIANTS = {
    "live": "晴天 现场",
    "cover": "晴天 翻唱",
    "empty_value": "",
    "long_cjk": "夜曲星河" * 80,
    "polyphone": "重庆音乐银行",
    "mixed_script": "宇多田光 First Love",
    "deleted_readd": "归来",
}


def populate(db, args):
    rng = random.Random(args.seed)
    libs = args.libraries
    db.executescript("""
        CREATE TABLE artists(id INTEGER PRIMARY KEY, name TEXT);
        CREATE TABLE albums(id INTEGER PRIMARY KEY, name TEXT, library_id INTEGER, artist_id INTEGER);
        CREATE TABLE songs(id INTEGER PRIMARY KEY, title TEXT, library_id INTEGER,
            album_id INTEGER, artist_id INTEGER, recording_id INTEGER, genre TEXT, weight REAL);
        CREATE TABLE changes(seq INTEGER PRIMARY KEY, song_id INTEGER, operation TEXT);
    """)
    db.executemany(
        "INSERT INTO artists VALUES(?,?)", ((i, f"艺人{i}") for i in range(1, args.artists + 1))
    )
    artists = [1 if i <= libs else rng.randint(1, args.artists) for i in range(1, args.albums + 1)]
    db.executemany(
        "INSERT INTO albums VALUES(?,?,?,?)",
        ((i, f"专辑{i}", (i - 1) % libs + 1, a) for i, a in enumerate(artists, 1)),
    )
    hist = Counter(cross_library_same_name=0)
    variants = list(VARIANTS)
    hot = max(1, args.songs // 10)
    total = head = 0.0
    # Cover the full artist population even when there are fewer albums
    # than artists. Keep album and track credits separate on compilations.
    credits = list(range(2, args.artists + 1))
    rng.shuffle(credits)
    for i in range(1, args.songs + 1):
        lib = (i - 1) % libs + 1
        album = i if i <= args.albums else rng.randrange(lib, args.albums + 1, libs)
        artist = artists[album - 1]
        recording = i
        slot = (i - 1) % 100
        title = f"曲目{i}"
        genre = "流行"
        if slot <= libs:
            title = "晴天"
            artist = 1
            hist["shared_artist"] += 1
            if libs > 1:
                hist["cross_library_same_name"] += 1
            if slot == libs:
                recording = i - libs
                hist["duplicate_recording"] += 1
        elif slot <= libs + len(variants):
            key = variants[slot - libs - 1]
            title = VARIANTS[key]
            hist[key] += 1
            if key == "empty_value":
                genre = None
            if key == "deleted_readd":
                db.executemany(
                    "INSERT INTO changes(song_id,operation) VALUES(?,?)",
                    ((i, op) for op in ("add", "delete", "add")),
                )
        if slot > libs and credits:
            artist = credits.pop()
        weight = i**-ALPHA
        total += weight
        if i <= hot:
            hist["zipf_hotspot"] += 1
            head += weight
        db.execute(
            "INSERT INTO songs VALUES(?,?,?,?,?,?,?,?)",
            (i, title, lib, album, artist, recording, genre, weight),
        )
    counts = {
        table: db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        for table in ("songs", "albums", "artists")
    }
    visible = {
        str(lib): {"songs": count, "first": lib, "stride": libs}
        for lib, count in db.execute("SELECT library_id,count(*) FROM songs GROUP BY library_id")
    }
    return {
        "seed": args.seed,
        "libraries": libs,
        "counts": dict(counts, users=args.users),
        "unique_ids": counts,
        "histogram": hist,
        "checks": {key: bool(n) for key, n in hist.items()},
        "zipf": {"alpha": ALPHA, "hot_share": head / total},
        "expected_visible": {"by_library": visible},
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("seed", "songs", "albums", "artists", "users"):
        parser.add_argument("--" + name, type=int, required=True)
    parser.add_argument("--libraries", type=int, choices=(1, 8), required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if (
        args.songs < args.libraries + 1 + len(VARIANTS)
        or args.albums < args.libraries
        or min(args.artists, args.users) < 1
    ):
        parser.error("insufficient scale for coverage")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=args.out.parent) as tmp:
        root = Path(tmp)
        with closing(sqlite3.connect(root / "source.db")) as db, db:
            manifest = populate(db, args)
        with (root / "auth.jsonl").open("w", encoding="utf-8") as out:
            for i in range(args.users):
                scope = [i % args.libraries + 1]
                if args.libraries > 1 and i % 5 == 4:
                    scope.append((i + 1) % args.libraries + 1)
                print(
                    json.dumps({"user": f"sim{i}", "libraries": scope, "roles": ["listener"]}),
                    file=out,
                )
        manifest["files"] = {}
        for name in ("source.db", "auth.jsonl"):
            with (root / name).open("rb") as stream:
                manifest["files"][name] = hashlib.file_digest(stream, "sha256").hexdigest()
        (root / "manifest.json").write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
        root.rename(args.out)
    print(json.dumps(manifest))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
