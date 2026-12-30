"""Deterministic nd-search-delta-rebind/v1 producer for sealed binding snapshots."""

import os
import re
import shutil
import tempfile
import time
from contextlib import closing
from pathlib import Path

from app.m4_edge.wire import DEFS, validate
from .bindings import Bindings, project_match
from .local_library import decode, require, sealed
from .match import Match
from .schema import immutable
from .sources.cache import canonical, digest


KEYS = ("instance", "library", "song", "projection", "kb_version")
MAX_DELTA_ENTRIES = 512
MAX_DELTA_BYTES = 960 * 1024  # Includes the seal, envelope and trailing newline.


def output_target(path, inputs=()):
    path = Path(path).absolute()
    resolved = path.resolve()
    require(path == resolved, "output symlink or non-canonical path")
    for prefix in ("/var/lib/sonara", "/etc/sonara", "/var/lib/nd-search-beta"):
        require(not str(resolved).startswith(prefix), "production output forbidden")
    for source in inputs:
        source = Path(source).resolve()
        require(resolved != source and not resolved.is_relative_to(source)
                and not source.is_relative_to(resolved), "output overlaps source")
    return path


def clone(source, target):
    """Try filesystem copy-on-write before a regular copy; never open a source writable."""
    import fcntl
    source = sealed(source)
    with source.open("rb") as src, Path(target).open("xb") as dst:
        before = os.fstat(src.fileno())
        try:
            fcntl.ioctl(dst.fileno(), 0x40049409, src.fileno())  # Linux FICLONE
        except OSError:
            shutil.copyfileobj(src, dst, 1024 * 1024)
        after = source.stat()
        require(all(getattr(before, key) == getattr(after, key)
                    for key in ("st_dev", "st_ino", "st_size", "st_mtime_ns", "st_ctime_ns")),
                "source changed during copy")
        sealed(source)


OVERRIDES = """CREATE TABLE IF NOT EXISTS supplement_binding(
 instance TEXT,library TEXT,song TEXT,projection TEXT,kb_version TEXT,recipe TEXT,
 PRIMARY KEY(instance,library,song,projection,kb_version));"""


class SupplementBindings(Bindings):
    """Explicit local overrides, verified by re-projecting their private recipe.

    The original hashed Bindings implementation is untouched: old KB rules
    fingerprints remain readable. Consumers of manual override DBs must use
    this class; the standard reader deliberately rejects non-KB projections.
    """

    def __init__(self, path, kb, *, readonly=False):
        if readonly:
            # Reject WAL before immutable reading: no source SHM/lock creation.
            self.kb = kb
            self.version = dict(kb.execute("SELECT * FROM meta"))["kb_version"]
            self.db = immutable(sealed(path))
            self._album_table = self._has("album_work")
        else:
            super().__init__(path, kb)
            self.db.executescript(OVERRIDES)
        self._supplement_table = self._has("supplement_binding")

    def _has(self, name):
        return self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None

    def _clear(self, instance, library, song):
        super()._clear(instance, library, song)
        if self._supplement_table:
            self.db.execute("DELETE FROM supplement_binding WHERE instance=? AND library=? AND song=?",
                            (instance, library, song))

    def _read(self, row):
        recipe = None
        if self._supplement_table:
            recipe = self.db.execute(
                "SELECT recipe FROM supplement_binding WHERE instance=? AND library=? AND song=? AND projection=? AND kb_version=?",
                tuple(row[k] for k in KEYS)).fetchone()
        if recipe is None:
            return super()._read(row)
        value = decode(recipe[0])
        require(set(value) == {"rid", "confidence", "works", "credits"}, "invalid override recipe")
        require(value["rid"] == row["rid"] and value["confidence"] == row["confidence"])
        if value["rid"]:
            require(self.kb.execute("SELECT 1 FROM recording WHERE rid=?", (value["rid"],)).fetchone())
        for kind in ("works", "credits"):
            require(type(value[kind]) is list)
            for uid, rel, confidence, source in value[kind]:
                require(type(confidence) is int and 850 <= confidence <= 1000 and source in ("kb", "curated", "tag"))
        expected = project_match(self.kb, Match(works=tuple(map(tuple, value["works"])),
                                              credits=tuple(map(tuple, value["credits"]))))
        require(row["refs"] == canonical_refs(expected.wire())
                and decode(row["slots"]) == [list(s) for s in expected.slots]
                and row["truncated"] == expected.truncated, "override projection mismatch")
        return expected


def canonical_refs(refs):
    from app.m4_sync import docs
    return docs.encode(refs).decode()


def binding_rows(path, instance, library, song_ids=None, kb=None):
    rows = {}
    with closing(immutable(sealed(path))) as db:
        sql = "SELECT * FROM binding WHERE instance=? AND library=?"
        reader = SupplementBindings(path, kb, readonly=True) if kb is not None else None
        try:
            chunks = [None] if song_ids is None else [sorted(song_ids)[i:i + 400] for i in range(0, len(song_ids), 400)]
            for chunk in chunks:
                query = sql + (" AND song IN (" + ",".join("?" for _ in chunk) + ")" if chunk else "")
                for row in db.execute(query, (instance, library, *(chunk or []))):
                    require(row["song"] not in rows, "ambiguous binding version or projection")
                    require(re.fullmatch("[0-9a-f]{64}", row["projection"]) is not None, "invalid base digest")
                    validate(row["song"], DEFS["Id"])
                    refs = decode(row["refs"])
                    require(type(refs) is dict and set(refs) <= {"works", "credits"})
                    for field in refs:
                        validate(refs[field], DEFS["Doc"]["properties"][field])
                    if reader:
                        reader._read(row)
                    if row["rid"] is not None:
                        validate(row["rid"], DEFS["Id"])
                    rows[row["song"]] = dict(row)
        finally:
            if reader:
                reader.close()
    return rows


def content(row):
    if row is None:
        return None
    refs = decode(row["refs"])
    return dict(projection=row["projection"], rid=row["rid"],
                works=refs.get("works", []), credits=refs.get("credits", []),
                slots=decode(row["slots"]))


def seal_packet(body):
    """NFC wire values first, then Rust's recursive compact-JSON checksum.

    Rust does not normalize strings itself: the emitted packet must already
    contain NFC values so reserializing its parsed body produces identical bytes.
    bundle_id is content-addressed before the seal to avoid a circular digest.
    """
    body = decode(canonical({k: v for k, v in body.items()
                             if k not in ("bundle_id", "bindings_sha256")}))
    body["bundle_id"] = digest(body)
    body["bindings_sha256"] = digest(body)
    return body


def credit_edges(row):
    slots = decode(row["slots"])
    require(type(slots) is list, "invalid credit slots")
    credits = []
    for slot in slots:
        require(type(slot) is list and len(slot) == 3, "invalid credit slot")
        person_id, role, confidence = slot
        validate(person_id, DEFS["Id"])
        validate(role, DEFS["CreditRef"]["properties"]["role"])
        require(type(confidence) is int and 0 <= confidence < 1 << 64,
                "invalid credit confidence")
        credits.append(dict(person_id=person_id, role=role, confidence=confidence))
    return credits


def delta_payload(old, new, *, kb_version, source_instance, library,
                  base_generation=None, base_visible_seq=None):
    for value in (kb_version, source_instance, library):
        validate(value, DEFS["Id"])
    entries, works = [], set()
    counts = dict(added=0, modified=0, deleted=0)
    for song_id in sorted(old.keys() | new.keys()):
        before, after = old.get(song_id), new.get(song_id)
        if content(before) == content(after):
            continue
        category = "added" if before is None else "deleted" if after is None else "modified"
        counts[category] += 1
        row = after or before
        validate(song_id, DEFS["Id"])
        require(re.fullmatch("[a-f0-9]{64}", row["projection"]) is not None, "invalid base digest")
        entry = dict(song_id=song_id, projection=row["projection"], rid=after["rid"] if after else None)
        if after is None:
            entry["remove"] = True
        else:
            refs = decode(after["refs"])
            entry.update(works=[{key: ref[key] for key in ("work_id", "relation", "confidence")}
                                for ref in refs.get("works", [])], credits=credit_edges(after))
        entries.append(entry)
        for item in (before, after):
            if item:
                works.update(ref["work_id"] for ref in decode(item["refs"]).get("works", []))
    bundle = dict(schema="nd-search-delta-rebind/v1", kb_version=kb_version,
                  source_instance=source_instance, library=library,
                  entries=entries)
    if base_generation is not None:
        validate(base_generation, DEFS["Id"])
        bundle["base_generation"] = base_generation
    if base_visible_seq is not None:
        require(type(base_visible_seq) is int and 0 <= base_visible_seq < 1 << 64,
                "invalid base visible sequence")
        bundle["base_visible_seq"] = base_visible_seq
    return seal_packet(bundle), dict(counts, changed=len(entries), works=sorted(works))


def split_delta_packets(bundle):
    """Preserve entry order while bounding exact UTF-8 wire bytes and row count."""
    envelope = {k: v for k, v in bundle.items() if k != "entries"}
    # Both content IDs have fixed lengths, so the empty packet is exact overhead.
    overhead = len(canonical(seal_packet(dict(envelope, entries=[])))) + 1
    entries, size = [], overhead
    for entry in bundle["entries"]:
        entry_size = len(canonical(entry))
        require(overhead + entry_size <= MAX_DELTA_BYTES, "single delta entry exceeds byte limit")
        if entries and (len(entries) >= MAX_DELTA_ENTRIES or size + 1 + entry_size > MAX_DELTA_BYTES):
            yield seal_packet(dict(envelope, entries=entries))
            entries, size = [], overhead
        size += entry_size + bool(entries)
        entries.append(entry)
    if entries:
        yield seal_packet(dict(envelope, entries=entries))


def write_delta_packets(stage, bundle, report, *, requires_local_reprojection):
    """Only consumable packets live under delta/; report stays outside it.

    Callers publish the containing result by atomic directory rename. Delivery
    into a runtime rebind directory must wait for the reported KB prerequisite.
    """
    directory = Path(stage) / "delta"
    directory.mkdir(mode=0o700)
    paths = []
    for number, packet in enumerate(split_delta_packets(bundle), 1):
        path = directory / f"{number:06d}-{packet['bundle_id']}.json"
        write_json(path, packet)
        paths.append(str(path.relative_to(stage)))
    report.update(delta_files=paths, delta_packets=len(paths),
                  required_kb_version=bundle["kb_version"],
                  requires_local_reprojection=requires_local_reprojection,
                  next_action=("First switch locally to required_kb_version by zero-WAN reprojection; "
                               if requires_local_reprojection else "Confirm active required_kb_version; ")
                              + "then atomically rename only delta/*.json into SONARA_REBIND_DIR/delta/ "
                                "in filename order. Keep diff.json outside delta/.")


def write_json(path, value):
    with Path(path).open("xb") as stream:
        stream.write(canonical(value) + b"\n")
        stream.flush()
        os.fsync(stream.fileno())
    Path(path).chmod(0o400)


def emit_delta_bundle(old_path, new_path, output, *, source_instance, library,
                      kb_version=None, kb=None, song_ids=None,
                      base_generation=None, base_visible_seq=None):
    started = time.monotonic()
    output = output_target(output, [old_path, new_path])
    require(not output.exists(), "delta output already exists")
    old = binding_rows(old_path, source_instance, library, song_ids)
    new = binding_rows(new_path, source_instance, library, song_ids, kb)
    versions = {r["kb_version"] for r in new.values()}
    if kb_version is None:
        require(len(versions) == 1, "explicit kb_version required for empty or mixed bindings")
        kb_version = next(iter(versions))
    require(versions <= {kb_version}, "candidate KB version mismatch")
    bundle, report = delta_payload(old, new, kb_version=kb_version,
                                   source_instance=source_instance, library=library,
                                   base_generation=base_generation, base_visible_seq=base_visible_seq)
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        stage = Path(tmp) / "delta"
        stage.mkdir(mode=0o700)
        write_delta_packets(stage, bundle, report, requires_local_reprojection=any(
            row["kb_version"] != kb_version for row in old.values()))
        report["elapsed_ms"] = round((time.monotonic() - started) * 1000, 3)
        write_json(stage / "diff.json", report)
        stage.rename(output)
    return report
