"""Read sealed local base documents; optionally prepare a reusable targeted index.

JSON/JSONL accepts base Docs or {doc: Doc, song: Song-fields} members. A directory
may be a Sonara export root containing shards/base. SQLite accepts base_documents
(raw), spool(raw), or an exported docs(data) table. No network or source writes.
"""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

from app.m4_sync import docs
from .bindings import projection_key
from .match import Song, _artist_names, title_candidates
from .normalize import norm
from .schema import immutable
from .sources.cache import canonical


def require(ok, reason="invalid local base metadata"):
    if not ok:
        raise ValueError(reason)


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate JSON key")
    return result


def decode(raw):
    return json.loads(raw, object_pairs_hook=unique,
                      parse_constant=lambda _: require(False, "non-finite JSON"))


def sealed(path):
    path = Path(path).resolve(strict=True)
    require(path.is_file())
    for suffix in ("-wal", "-shm", "-journal"):
        require(not Path(str(path) + suffix).exists(), "local SQLite must be a sealed export")
    return path


def iter_raw(path):
    path = Path(path)
    if path.is_dir():
        base = path / "shards" / "base"
        base = base if base.is_dir() else path
        paths = sorted(p for p in base.rglob("*") if p.suffix in (".json", ".jsonl"))
        require(paths, "no exported base documents")
        for item in paths:
            yield from iter_raw(item)
    elif path.suffix in (".db", ".sqlite", ".sqlite3"):
        with closing(immutable(sealed(path))) as db:
            tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            choices = [(t, c) for t, c in (("base_documents", "raw"), ("spool", "raw"),
                                           ("docs", "data")) if t in tables]
            require(len(choices) == 1, "SQLite requires an exported base_documents/raw or docs/data table")
            table, column = choices[0]
            for row in db.execute(f'SELECT "{column}" FROM "{table}"'):
                yield decode(row[0])
    elif path.suffix == ".jsonl":
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                require(bool(line.strip()), "empty JSONL row")
                yield decode(line)
    else:
        raw = decode(path.read_bytes())
        if isinstance(raw, dict) and "rows" in raw:
            require(set(raw) <= {"rows", "sha256"})
            raw = raw["rows"]
        if isinstance(raw, dict):
            raw = [raw]
        require(type(raw) is list)
        yield from raw


def member(raw, entities):
    require(type(raw) is dict)
    doc = raw.get("doc", raw)
    if doc.get("key", {}).get("kind") != "song":
        return None
    require(set(doc) == set(docs.PROPERTY_ORDER), "base Doc must have exactly 12 fields")
    doc = docs.canonical_doc(doc)
    projection_key("local", doc, "local")
    if "doc" in raw:
        require(set(raw) <= {"doc", "song", "library", "song_id"})
        fields = raw.get("song", {})
        require(type(fields) is dict and set(fields) <= set(Song.__dataclass_fields__))
        require(raw.get("library", doc["library"]) == doc["library"])
        require(raw.get("song_id", doc["key"]["id"]) == doc["key"]["id"])
    else:
        fields = {}
    artists, albums = [], []
    album_id = ""
    for edge in doc["edges"]:
        target = edge["to"]
        entity = entities.get((doc["library"], target["kind"], target["id"]))
        if edge["role"] == "album":
            require(not album_id, "multiple albums")
            album_id = target["id"]
            if entity:
                albums.append(entity["name"])
        elif target["kind"] == "artist" and edge["role"] in ("primary", "artist"):
            if entity:
                artists.append(entity["name"])
    defaults = dict(title=doc["name"], artist=" & ".join(artists), album="".join(albums),
                    duration_ms=doc["duration_ms"], year=doc["year"], version=doc["version"],
                    recording_id="mb:recording:" + doc["mbid"] if doc["mbid"] else "")
    song = Song(**(defaults | fields))
    require(song.authorized is True and song.deleted is False, "excluded local song")
    require(song.title == doc["name"] and song.year == doc["year"]
            and song.duration_ms == doc["duration_ms"] and song.version == doc["version"])
    require(not doc["mbid"] or song.recording_id == "mb:recording:" + doc["mbid"])
    for name in ("title", "artist", "album", "recording_id", "artist_id", "catalog", "locale"):
        require(docs.valid_text(getattr(song, name), False))
    for name in ("duration_ms", "year", "disc", "track"):
        value = getattr(song, name)
        require(value is None and name in ("duration_ms", "year") or docs.unsigned(value))
    require(song.sample_correct is None or type(song.sample_correct) is bool)
    return dict(doc=doc, song=vars(song), album_id=album_id)


def iter_members(path):
    # Two streaming passes keep memory proportional to artists/albums, not songs.
    entities = {}
    for raw in iter_raw(path):
        require(type(raw) is dict)
        doc = raw.get("doc", raw)
        if doc.get("key", {}).get("kind") in ("artist", "album"):
            docs.validate(doc)
            key = (doc["library"], doc["key"]["kind"], doc["key"]["id"])
            require(key not in entities or entities[key] == doc, "conflicting base entity")
            entities[key] = doc
    for raw in iter_raw(path):
        item = member(raw, entities)
        if item is not None:
            yield item


INDEX_SCHEMA = """
CREATE TABLE base_documents(library TEXT,song_id TEXT,raw TEXT,PRIMARY KEY(library,song_id));
CREATE TABLE lookup(field TEXT,value TEXT,library TEXT,song_id TEXT,
 PRIMARY KEY(field,value,library,song_id)) WITHOUT ROWID;
PRAGMA user_version=314;
"""


def lookup_values(item):
    doc, song = item["doc"], Song(**item["song"])
    yield "song_id", doc["key"]["id"]
    yield "album_id", item["album_id"]
    yield "album", norm(song.album)
    yield "recording_id", song.recording_id
    yield "artist_id", song.artist_id
    for value in title_candidates(song.title):
        yield "title", value
    for value in _artist_names(song.artist):
        yield "artist", value


def index_library(source, target):
    """One-time local preparation; target must not exist. Sources are read-only."""
    from .delta import output_target
    target = output_target(target, [source])
    require(not target.exists(), "output exists")
    # Exclusive creation also rejects output symlinks.
    with target.open("xb"):
        pass
    try:
        with closing(sqlite3.connect(target)) as db:
            db.executescript(INDEX_SCHEMA)
            with db:
                for item in iter_members(source):
                    doc = item["doc"]
                    library, song_id = doc["library"], doc["key"]["id"]
                    db.execute("INSERT INTO base_documents VALUES(?,?,?)",
                               (library, song_id, canonical({"doc": doc, "song": item["song"]}).decode()))
                    db.executemany("INSERT OR IGNORE INTO lookup VALUES(?,?,?,?)",
                                   ((f, v, library, song_id) for f, v in lookup_values(item) if v))
            count = db.execute("SELECT count(*) FROM base_documents").fetchone()[0]
        target.chmod(0o400)
        return count
    except BaseException:
        target.unlink(missing_ok=True)
        raise


def select_members(path, library, filters=None):
    """Union of indexed filters. An empty set selects none; None selects all."""
    path = Path(path)
    if path.suffix in (".db", ".sqlite", ".sqlite3"):
        with closing(immutable(sealed(path))) as db:
            if db.execute("PRAGMA user_version").fetchone()[0] == 314:
                if filters is None:
                    query = db.execute("SELECT raw FROM base_documents WHERE library=?", (library,))
                    for (raw,) in query:
                        yield member(decode(raw), {})
                else:
                    keys = set()
                    for field, value in sorted(filters):
                        keys.update(tuple(r) for r in db.execute(
                            "SELECT library,song_id FROM lookup WHERE field=? AND value=? AND library=?",
                            (field, value, library)))
                    for key in sorted(keys):
                        (raw,) = db.execute("SELECT raw FROM base_documents WHERE library=? AND song_id=?", key).fetchone()
                        yield member(decode(raw), {})
                return
    seen = set()
    for item in iter_members(path):
        doc = item["doc"]
        if doc["library"] != library:
            continue
        key = doc["key"]["id"]
        require(key not in seen, "duplicate local song")
        seen.add(key)
        if filters is None or set(lookup_values(item)).intersection(filters):
            yield item
