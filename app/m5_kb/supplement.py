"""Offline copy-on-write supplements and targeted rematching.

Only new snapshot/output paths are writable. Every input SQLite file must be a
sealed export without WAL/SHM/journal. Use local_library.index_library once for
large libraries; subsequent patches select only indexed affected documents.
"""

import os
import re
import sqlite3
import tempfile
import time
from contextlib import closing
from pathlib import Path

from app.m4_edge.wire import DEFS, validate
from app.m4_sync import docs
from .bindings import project_match
from .build import RELATIONS, checksum, offline, public, _save_proof
from .delta import (SupplementBindings, binding_rows, clone,
                    delta_payload, output_target, write_delta_packets, write_json)
from .local_library import decode, require, sealed, select_members
from .match import Song, Match, _artist_names, album_version_eligible, edges, match_batch, title_candidates
from .normalize import keys, norm
from .schema import immutable
from .sources.cache import canonical, digest
from .supplement_format import load_patch

SECTIONS = {"add_recordings", "add_aliases", "bind_songs", "bind_albums"}


def text(value):
    require(type(value) is str and bool(value.strip()) and docs.valid_text(value, False), "invalid patch text")
    return value


def fields(row, required, optional=()):
    require(type(row) is dict and set(required) <= row.keys() <= set(required) | set(optional),
            "missing or unknown patch field")


def entity(kb, uid, kind):
    text(uid)
    found = kb.execute("SELECT id FROM entity WHERE id=? AND kind=? UNION "
                       "SELECT id FROM identity JOIN entity USING(id) WHERE public_id=? AND kind=?",
                       (uid, kind, uid, kind)).fetchall()
    require(len(found) == 1, "unknown patch entity")
    return found[0][0]


def person(kb, value):
    text(value)
    if kb.execute("SELECT 1 FROM entity WHERE id=? AND kind='person'", (value,)).fetchone():
        return value
    ids = {r[0] for r in kb.execute("SELECT entity_id FROM alias WHERE kind='person' AND norm=? "
                                    "AND form='norm' AND ambiguous=0 AND priority<=1", (norm(value),))}
    require(len(ids) == 1, "artist must identify one existing person")
    return next(iter(ids))


def names(value):
    require(type(value) is list and 0 < len(value) <= 64, "aliases/artists must be a nonempty bounded list")
    for name in value:
        text(name)
    require(len(set(value)) == len(value), "duplicate alias/artist")
    return value


def validate_patch(kb, value):
    require(type(value) is dict and value.keys() <= SECTIONS | {"schema"}, "invalid supplement schema")
    require(value.get("schema", "nd-search-supplement/v1") == "nd-search-supplement/v1")
    require(any(value.get(s) for s in SECTIONS), "empty supplement")
    result = {s: [] for s in sorted(SECTIONS)}
    for section in result:
        rows = value.get(section, [])
        require(type(rows) is list and len(rows) <= 500, "patch section limit")
        for source in rows:
            require(type(source) is dict)
            row = dict(source)
            if section == "add_recordings":
                fields(row, {"wid", "title", "artists", "relation"}, {"rid", "aliases"})
                row["wid"] = entity(kb, row["wid"], "work")
                text(row["title"])
                row["artists"] = [person(kb, p) for p in names(row["artists"])]
                require(row["relation"] in RELATIONS)
                if "aliases" in row:
                    names(row["aliases"])
                row.setdefault("rid", "mb:recording:supplement-" + digest(row))
                public(row["rid"])
                require(not kb.execute("SELECT 1 FROM entity WHERE id=?", (row["rid"],)).fetchone(), "recording already exists")
                require(not kb.execute("SELECT 1 FROM identity WHERE public_id=?", (row["rid"],)).fetchone(), "recording identity already exists")
            elif section == "add_aliases":
                fields(row, {"aliases"}, {"wid", "pid", "locale"})
                require(("wid" in row) != ("pid" in row), "alias needs exactly one wid or pid")
                kind, key = ("work", "wid") if "wid" in row else ("person", "pid")
                row[key] = entity(kb, row[key], kind)
                names(row["aliases"])
                row.setdefault("locale", "und")
                require(type(row["locale"]) is str and re.fullmatch(r"[a-z]{2,3}(?:-[A-Za-z]+)*", row["locale"]))
            else:
                selectors = {"song_id", "title", "artist", "album"} if section == "bind_songs" else {"album_id", "album", "corrected_album"}
                fields(row, set(), selectors | {"wid", "rid", "relation", "action"})
                row.setdefault("action", "add")
                require(row["action"] in ("add", "remove"))
                for key in selectors & row.keys():
                    text(row[key])
                if section == "bind_songs":
                    require("song_id" in row or "title" in row and bool({"artist", "album"} & row.keys()), "unsafe song selector")
                else:
                    require("album_id" in row or "album" in row, "missing album selector")
                    require("rid" not in row, "album cannot force one recording")
                for key, kind in (("wid", "work"), ("rid", "recording")):
                    if key in row:
                        if key != "rid" or row[key] not in {r["rid"] for r in result["add_recordings"]}:
                            row[key] = entity(kb, row[key], kind)
                require(row["action"] == "remove" or {"wid", "rid"} & row.keys(), "binding target required")
                if "relation" in row:
                    require("wid" in row and row["relation"] in RELATIONS)
                if "wid" in row and row["action"] == "add":
                    row.setdefault("relation", "ost" if section == "bind_albums" else "other")
            result[section].append(row)
    ids = [r["rid"] for r in result["add_recordings"]]
    require(len(ids) == len(set(ids)), "duplicate new recording")
    return result


def add_alias(kb, kind, uid, raw, locale):
    forms = keys(raw, locale)
    require(forms and all(forms.values()), "empty normalized alias")
    for form, key in forms.items():
        # Cross-form compact collisions are as unsafe as same-form collisions.
        collision = kind != "recording" and kb.execute("SELECT 1 FROM alias WHERE kind=? AND entity_id<>? "
                               "AND replace(norm,' ','')=? LIMIT 1",
                               (kind, uid, norm(key).replace(" ", ""))).fetchone()
        require(not collision, "alias collision")
        kb.execute("INSERT INTO alias VALUES(?,?,?,?,?,?,0,1) ON CONFLICT DO NOTHING",
                   (kind, uid, locale, raw, key, form))


def proof(kb, row):
    value = dict(source="supplement", public_id="supplement:" + digest(row), revision="v1",
                 field=row["kind"], digest=digest(row), license="private-curated",
                 origin="supplement", locale="und", row=row)
    _save_proof(kb, value)
    return digest(value)


def patch_kb(kb, patch):
    for row in patch["add_recordings"]:
        rid = row["rid"]
        kb.execute("INSERT INTO entity VALUES(?,'recording')", (rid,))
        kb.execute("INSERT INTO identity VALUES(?,?)", (rid, rid))
        kb.execute("INSERT INTO recording VALUES(?,?,?,NULL,NULL,'studio')", (rid, row["title"], norm(row["title"])))
        proof(kb, dict(kind="recording", id=rid, name=row["title"]))
        for name in [row["title"], *row.get("aliases", [])]:
            add_alias(kb, "recording", rid, name, "und")
        kb.execute("UPDATE alias SET priority=0 WHERE entity_id=? AND raw=?", (rid, row["title"]))
        for pid in row["artists"]:
            kb.execute("INSERT INTO performer VALUES(?,?,'artist')", (rid, pid))
            proof(kb, dict(kind="performer", rid=rid, pid=pid))
        edge = dict(kind="edge", rid=rid, wid=row["wid"], relation=row["relation"])
        ref = proof(kb, edge)
        kb.execute("INSERT INTO work_recording VALUES(?,?,?,?,1000)", (row["wid"], rid, row["relation"], ref))
        kb.execute("INSERT INTO evidence VALUES(?,?,?,?)", (rid, row["wid"], row["relation"], ref))
    for row in patch["add_aliases"]:
        kind, uid = ("work", row["wid"]) if "wid" in row else ("person", row["pid"])
        for name in row["aliases"]:
            add_alias(kb, kind, uid, name, row["locale"])
            proof(kb, dict(kind="alias", id=uid, name=name, verified=True))


def affected_filters(kb, bindings_path, patch, instance, library):
    filters, ids, works, people, rids = set(), set(), set(), set(), set()
    for row in patch["add_recordings"]:
        for title in [row["title"], *row.get("aliases", [])]:
            filters.update(("title", name) for name in title_candidates(title))
        filters.add(("recording_id", row["rid"]))
    for row in patch["add_aliases"]:
        if "pid" in row:
            people.add(row["pid"])
            for name in row["aliases"]:
                filters.update(("artist", key) for key in _artist_names(name))
        else:
            works.add(row["wid"])
    for pid in people:
        filters.add(("artist_id", pid))
        for (raw,) in kb.execute("SELECT raw FROM alias WHERE kind='person' AND entity_id=?", (pid,)):
            filters.update(("artist", key) for key in _artist_names(raw))
        rids.update(r[0] for r in kb.execute("SELECT rid FROM performer WHERE pid=? UNION SELECT rid FROM credit WHERE pid=?", (pid, pid)))
    for rid in rids:
        filters.add(("recording_id", rid))
        for (raw,) in kb.execute("SELECT raw FROM alias WHERE entity_id=? AND kind='recording'", (rid,)):
            filters.update(("title", key) for key in title_candidates(raw))
    for section in ("bind_songs", "bind_albums"):
        for row in patch[section]:
            if "song_id" in row:
                filters.add(("song_id", row["song_id"]))
            elif "album_id" in row:
                filters.add(("album_id", row["album_id"]))
            elif "title" in row:
                filters.update(("title", k) for k in title_candidates(row["title"]))
            else:
                filters.add(("album", norm(row["album"])))
                if "corrected_album" in row:
                    filters.add(("album", norm(row["corrected_album"])))
    # Only work/person alias changes need existing projection dependents. New
    # recording competition is covered by title and performer selection above.
    with closing(immutable(sealed(bindings_path))) as db:
        for wid in works:
            ids.update(r[0] for r in db.execute("SELECT song FROM binding WHERE instance=? AND library=? "
                "AND EXISTS(SELECT 1 FROM json_each(binding.refs,'$.works') WHERE json_extract(value,'$.work_id')=?)",
                (instance, library, wid)))
        for rid in rids:
            ids.update(r[0] for r in db.execute("SELECT song FROM binding WHERE instance=? AND library=? AND kb_version=? AND rid=?",
                (instance, library, dict(kb.execute("SELECT * FROM meta"))["kb_version"], rid)))
    filters.update(("song_id", value) for value in ids)
    return filters, ids


def selected(row, item):
    doc, song = item["doc"], item["song"]
    for key in ("song_id", "title", "artist", "album_id"):
        actual = {"song_id": doc["key"]["id"], "album_id": item["album_id"], **song}.get(key)
        if key in row and row[key] != actual:
            return False
    if "album" in row and song["album"] not in (row["album"], row.get("corrected_album")):
        return False
    return True


def manual_result(kb, result, row):
    works, credits = list(result.works), result.credits
    rid, confidence = result.rid, result.confidence
    if row["action"] == "remove":
        if not ({"wid", "rid"} & row.keys()):
            return None
        if "wid" in row:
            works = [w for w in works if not (w[0] == row["wid"] and
                     ("relation" not in row or w[1] == row["relation"]))]
        if "rid" in row and rid == row["rid"]:
            rid, confidence, credits = None, 0, ()
            works = []
    else:
        if "rid" in row and row["rid"] != rid:
            rid, confidence = row["rid"], 1000
            works, credits = edges(kb, rid, confidence)
            works = list(works)
        if "wid" in row:
            works = [w for w in works if w[:2] != (row["wid"], row["relation"])]
            works.append((row["wid"], row["relation"], 1000, "curated"))
    return Match(rid=rid, confidence=confidence, reason="supplement", works=tuple(works), credits=credits)


def rebind_items(path, kb, items, patch, instance):
    with closing(SupplementBindings(path, kb)) as store:
        matches = match_batch(kb, (Song(**i["song"]) for i in items))
        matched = {(s, n): 0 for s in ("bind_songs", "bind_albums") for n in range(len(patch[s]))}
        with store.db:
            for item, result in zip(items, matches, strict=True):
                doc, song = item["doc"], Song(**item["song"])
                key = store.key(instance, doc)
                old = store.db.execute("SELECT recipe FROM supplement_binding WHERE instance=? AND library=? AND song=? AND projection=? AND kb_version=?", key.values()).fetchone()
                if old:
                    recipe = decode(old[0])
                    result = Match(rid=recipe["rid"], confidence=recipe["confidence"], reason="supplement",
                                   works=tuple(map(tuple, recipe["works"])), credits=tuple(map(tuple, recipe["credits"])))
                album = list(store.db.execute("SELECT wid,relation,confidence FROM album_work WHERE instance=? AND library=? AND song=? AND projection=? AND kb_version=?", key.values()))
                inherited_album = bool(album and not result.works and album_version_eligible(song)
                                       and result.reason in ("accepted", "missing", "unconfirmed"))
                if inherited_album:
                    result = Match(rid=result.rid, scores=result.scores, confidence=result.confidence,
                                   reason=result.reason, works=tuple((*a, "kb") for a in album), credits=result.credits)
                manual = old is not None
                for section in ("bind_albums", "bind_songs"):
                    for n, row in enumerate(patch[section]):
                        if selected(row, item):
                            matched[section, n] += 1
                            if result is None:
                                result = Match()
                            result = manual_result(kb, result, row)
                            manual = True
                store._clear(instance, key.library, key.song)
                if result is None:
                    continue
                missing = store._validate_song(doc, song)
                if manual:
                    projection = project_match(kb, result)
                elif inherited_album:
                    projection = project_match(kb, result)
                    store.db.executemany("INSERT INTO album_work VALUES(?,?,?,?,?,?,?,?)",
                                         ((*key.values(), *a) for a in album))
                else:
                    projection = project_match(kb, result)
                store._insert_binding(key, result, projection, song, missing)
                if manual:
                    recipe = dict(rid=result.rid, confidence=result.confidence, works=result.works, credits=result.credits)
                    store.db.execute("INSERT INTO supplement_binding VALUES(?,?,?,?,?,?)", (*key.values(), canonical(recipe).decode()))
        require(all(matched.values()), "explicit selector matched no songs")
        require(store.db.execute("PRAGMA quick_check").fetchone()[0] == "ok")


def apply_supplement(kb_path, bindings_path, library_path, patch_path, output, *,
                     source_instance, library, max_affected=5000):
    started = time.monotonic()
    validate(source_instance, DEFS["Id"])
    validate(library, DEFS["Id"])
    require(type(max_affected) is int and 1 <= max_affected <= 10000, "invalid affected-song limit")
    kb_path, bindings_path = sealed(kb_path), sealed(bindings_path)
    output = output_target(output, [kb_path, bindings_path, library_path, patch_path])
    require(not output.exists(), "output already exists")
    with offline(), closing(immutable(kb_path)) as source:
        parent = dict(source.execute("SELECT * FROM meta"))["kb_version"]
        patch = validate_patch(source, load_patch(Path(patch_path)))
        filters, required_ids = affected_filters(source, bindings_path, patch, source_instance, library)
        items = []
        for item in select_members(library_path, library, filters):
            require(len(items) < max_affected, "affected-song limit exceeded")
            items.append(item)
        ids = {i["doc"]["key"]["id"] for i in items}
        require(required_ids <= ids, "affected bindings lack local base documents")
        old = binding_rows(bindings_path, source_instance, library, ids, source)
        for item in items:
            row = old.get(item["doc"]["key"]["id"])
            if row:
                require(row["kb_version"] == parent, "source binding KB mismatch")
                require(row["projection"] == docs_digest(item["doc"]), "stale local base document")
        with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
            stage = Path(tmp) / "result"
            stage.mkdir(mode=0o700)
            target_kb, target_db = stage / "work_kb.db", stage / "bindings.db"
            clone(kb_path, target_kb)
            clone(bindings_path, target_db)
            kb_changed = bool(patch["add_recordings"] or patch["add_aliases"])
            version = digest(["nd-search-supplement/v1", parent, patch]) if kb_changed else parent
            with closing(sqlite3.connect(target_kb)) as writable:
                writable.execute("PRAGMA foreign_keys=ON")
                with writable:
                    patch_kb(writable, patch)
                    if kb_changed:
                        writable.execute("UPDATE meta SET value=? WHERE key='kb_version'", (version,))
                        writable.execute("INSERT OR REPLACE INTO meta VALUES('supplement_parent',?)", (parent,))
                        writable.execute("INSERT OR REPLACE INTO meta VALUES('supplement_digest',?)", (digest(patch),))
                        writable.execute("UPDATE meta SET value=? WHERE key='input_digest'",
                                         (digest([dict(source.execute("SELECT * FROM meta")).get("input_digest"), digest(patch)]),))
                    require(not writable.execute("PRAGMA foreign_key_check").fetchone())
            with closing(sqlite3.connect(target_db)) as db:
                with db:
                    # Version migration is SQL-only; no unaffected song is rematched.
                    if kb_changed:
                        for table in ("binding", "album_work", "supplement_binding"):
                            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                                db.execute(f"UPDATE {table} SET kb_version=? WHERE kb_version=? AND instance=? AND library=?",
                                           (version, parent, source_instance, library))
                        db.execute("DELETE FROM coverage WHERE instance=?", (source_instance,))
            with closing(immutable(target_kb)) as kb:
                rebind_items(target_db, kb, items, patch, source_instance)
                new = binding_rows(target_db, source_instance, library, ids, kb)
            bundle, report = delta_payload(old, new, kb_version=version, source_instance=source_instance,
                                           library=library)
            report.update(affected=len(items), rematched=len(items))
            write_delta_packets(stage, bundle, report, requires_local_reprojection=kb_changed)
            # CURRENT uses the existing reader's content-addressed layout.
            key = checksum(target_kb)
            directory = stage / key
            directory.mkdir()
            target_kb.rename(directory / "work_kb.db")
            write_json(stage / "CURRENT", dict(sha256=key, kb_version=version))
            for path in stage.rglob("*"):
                if path.is_file():
                    path.chmod(0o400)
                    with path.open("rb") as stream:
                        os.fsync(stream.fileno())
            report["elapsed_ms"] = round((time.monotonic() - started) * 1000, 3)
            write_json(stage / "diff.json", report)
            stage.rename(output)
            return report


def docs_digest(doc):
    from .bindings import base_digest
    return base_digest(doc)


def rebind_local(kb_path, bindings_path, library_path, output, *, source_instance, library):
    """Full offline rebind from a local export, preserving other instances/libraries."""
    kb_path, bindings_path = sealed(kb_path), sealed(bindings_path)
    output = output_target(output, [kb_path, bindings_path, library_path])
    require(not output.exists(), "output already exists")
    with offline(), tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        candidate = Path(tmp) / "bindings.db"
        clone(bindings_path, candidate)
        with closing(immutable(kb_path)) as kb, closing(SupplementBindings(candidate, kb)) as store:
            with store.db:
                for table in ("binding", "album_work", "supplement_binding", "coverage"):
                    store.db.execute(f"DELETE FROM {table} WHERE instance=? AND library=?" if table != "coverage"
                                     else "DELETE FROM coverage WHERE instance=?", (source_instance, library) if table != "coverage" else (source_instance,))
            seen = set()
            def rows():
                for item in select_members(library_path, library):
                    song_id = item["doc"]["key"]["id"]
                    require(song_id not in seen, "duplicate local song")
                    seen.add(song_id)
                    yield item["doc"], Song(**item["song"])
            store.update(source_instance, rows())
        candidate.chmod(0o400)
        candidate.rename(output)
        return len(seen)
