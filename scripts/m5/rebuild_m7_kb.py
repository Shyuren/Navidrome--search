"""Fetch public sources once, then rebuild a sealed Work-KB in an isolated output root.

  python scripts/m5/rebuild_m7_kb.py fetch --cache sources
  python scripts/m5/rebuild_m7_kb.py build-kb --cache sources --base-cache base \
      --old-db old.db --parts parts --output new --overrides scripts/m5/curated_overrides.yaml

Use a fresh source directory to refresh. An interrupted fetch resumes from verified pages.
"""

import argparse
import os
import shutil
import sys
import tempfile
import time
from collections import defaultdict
from contextlib import closing
from pathlib import Path

import httpx

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.m5_kb.build import build, checksum, foreign_groups, offline, open_kb
from app.m5_kb.m6_album import validate_publish
from app.m5_kb.m6_series import add_reviewed_series
from app.m5_kb.match import _artist_names, versions
from app.m5_kb.schema import immutable
from app.m5_kb.sources import anisongdb, cache
from app.m5_kb.local_library import iter_raw
from app.m5_kb.delta import emit_delta_bundle
from app.m5_kb.supplement import rebind_local


def fetch(root, user_agent):
    with httpx.Client(headers={"User-Agent": user_agent}) as client:
        return anisongdb.load(cache.PublicRequests(root, client)).stats()


def _rows(paths):
    for path in paths:
        part = cache.decode(path.read_bytes())
        rows = part if isinstance(part, list) else part["rows"]
        cache.check(isinstance(rows, list))
        yield from rows


def public_titles(parts, equivalents=None):
    """Join song and performer shards locally. No catalog IDs or strings enter dump facts."""
    artists = {}
    for item in iter_raw(parts):
        row = item.get("doc", item)
        key = row.get("key", {})
        if key.get("kind") == "artist":
            artists[row.get("library"), key["id"]] = row["name"]
    titles = defaultdict(list)
    for item in iter_raw(parts):
        row = item.get("doc", item)
        if "song" in item:
            row = row | {"artist": item["song"].get("artist", "")}
        if row.get("key", {}).get("kind", row.get("kind", "song")) != "song":
            continue
        title = row.get("title") or row.get("name")
        if not title or versions(title, row.get("version") or "unknown"):
            continue
        singers = set(_artist_names(row.get("artist") or ""))
        for edge in row.get("edges", []):
            if edge["to"]["kind"] == "artist" and edge["role"] in ("primary", "artist"):
                artist = artists.get((row.get("library"), edge["to"]["id"]))
                if artist:
                    singers.update(_artist_names(artist))
        if equivalents:
            singers.update(*(equivalents.get(name, ()) for name in tuple(singers)))
        for key in anisongdb.discovery_keys(title):
            titles[key].append((title, singers))
    cache.check(titles)
    return titles


def inherited_pages(old, additions=()):
    groups = defaultdict(list)
    for (raw,) in old.execute("SELECT fact FROM proof WHERE revision IN ('m6-r4','m7-r1') ORDER BY proof_id"):
        proof = cache.decode(raw.encode())
        number = proof["public_id"].split(":")[-1]
        groups[proof["source"], number, proof["license"], proof["revision"]].append(proof)
    # The importer reuses identities from the previous KB and emits only deltas.
    for seed, data in additions:
        group = groups[seed["source"], seed["id"], seed["license"], seed["revision"]]
        group.extend(dict(row=row, field=row["kind"], locale=seed["locale"]) for row in data["facts"])
    for (source, number, license_name, revision), proofs in groups.items():
        rows = [p["row"] for p in proofs]
        fields = {p["field"] for p in proofs} | {r["kind"] for r in rows}
        locales = {p["locale"] for p in proofs if "locale" not in p["row"]}
        cache.check(len(locales) <= 1)
        yield (
            dict(
                source=source,
                route="dump",
                id=number,
                revision=revision,
                locale=next(iter(locales), "und"),
                page=1,
                pages=1,
                fields=sorted(fields),
                license=license_name,
            ),
            {"facts": rows},
        )


def append_pages(root, pages):
    path = root / "manifest.json"
    manifest = cache.decode(path.read_bytes())
    keys = cache.inventory(manifest["seeds"])
    cache.check(
        keys.keys() == manifest["objects"].keys()
        and cache.digest(sorted(keys)) == manifest["inventory"]
    )
    for seed, data in pages:
        key = cache.seed_key(seed)
        if key in manifest["objects"]:
            cache.check(cache.read_page(root, manifest["objects"][key]) == data)
            continue
        manifest["seeds"].append(seed)
        manifest["objects"][key] = cache.store_page(root, cache.canonical(data))
    manifest["inventory"] = cache.digest(sorted(cache.inventory(manifest["seeds"])))
    cache.publish(path, cache.canonical(manifest))


def _verify(old, db):
    validation, ambiguity = validate_publish(db)
    meta = dict(db.execute("SELECT * FROM meta"))
    if meta["overrides"] != dict(old.execute("SELECT * FROM meta"))["overrides"]:
        raise ValueError("override digest changed")
    previous = {p for (p,) in old.execute("SELECT proof_id FROM proof")}
    count = len(previous)
    previous.difference_update(p for (p,) in db.execute("SELECT proof_id FROM proof"))
    if previous:
        raise ValueError(f"missing proofs: {len(previous)}")
    return dict(
        closure=validation.max_closure,
        ambiguous=ambiguity.total,
        proof=db.execute("SELECT count(*) FROM proof").fetchone()[0],
        old_proof=count,
        missing=len(previous),
        meta=meta,
    )


def build_kb(source, base_cache, old_db, parts, output, overrides, foreign_aliases=None):
    started = time.monotonic()
    if Path(str(old_db) + "-wal").exists():
        raise ValueError("old_db must be a sealed snapshot")
    for path in (source, base_cache, parts, old_db):
        cache.check(not output.resolve().is_relative_to(path.resolve()))
    output.mkdir(parents=True, exist_ok=True)
    with (
        offline(),
        closing(immutable(old_db)) as old,
        tempfile.TemporaryDirectory(dir=output) as temp,
    ):
        catalog = anisongdb.load(cache.PublicRequests(source))
        importer = anisongdb.Importer(old, catalog)
        equivalents = defaultdict(set)
        if foreign_aliases is not None:
            foreign_aliases = Path(foreign_aliases).read_bytes()

            for group in foreign_groups(foreign_aliases):
                names = {key for raw in group for key in _artist_names(raw)}
                for name in names:
                    equivalents[name].update(names)
        titles = public_titles(parts, equivalents)
        stats = importer.ingest(titles)
        stage = Path(temp) / "cache"
        shutil.copytree(base_cache, stage)
        append_pages(stage, inherited_pages(old, importer.pages()))
        add_reviewed_series(stage)
        candidate = Path(temp) / "candidate"
        build(stage, candidate, overrides, strict=True, foreign_aliases=foreign_aliases,
              aggregate_series=True)
        with closing(open_kb(candidate)) as db:
            report = _verify(old, db)
        # Do not move CURRENT until both the strict gate and the old proof comparison pass.
        raw = (candidate / "CURRENT").read_bytes()
        pointer = cache.decode(raw)
        key = pointer["sha256"]
        if (output / key).exists():
            cache.check(checksum(output / key / "work_kb.db") == key)
        else:
            os.replace(candidate / key, output / key)
            cache.sync(output)
        cache.publish(output / "CURRENT", raw)
        return dict(
            pointer, **report, **stats, sources=catalog.stats(), seconds=time.monotonic() - started
        )


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)
    online = commands.add_parser("fetch")
    online.add_argument("--cache", type=Path, required=True)
    online.add_argument(
        "--user-agent", default="NavidromeSearchWorkKB/1.0 (offline metadata import)"
    )
    offline_build = commands.add_parser("build-kb")
    for option in ("cache", "base-cache", "old-db", "parts", "output"):
        offline_build.add_argument("--" + option, type=Path, required=True)
    offline_build.add_argument(
        "--overrides", type=Path, default=Path(__file__).with_name("curated_overrides.yaml")
    )
    offline_build.add_argument("--foreign-aliases", type=Path)
    offline_build.add_argument("--diff-from", type=Path)
    offline_build.add_argument("--emit-delta-bundle", type=Path)
    offline_build.add_argument("--bindings-output", type=Path)
    offline_build.add_argument("--source-instance")
    offline_build.add_argument("--library")
    args = parser.parse_args(argv)
    if args.command == "build-kb" and (args.diff_from or args.emit_delta_bundle):
        if not all((args.diff_from, args.emit_delta_bundle, args.source_instance, args.library)):
            parser.error("delta export requires --diff-from --emit-delta-bundle --source-instance --library")
    if args.command == "fetch":
        result = fetch(args.cache, args.user_agent)
    else:
        result = build_kb(
            args.cache, args.base_cache, args.old_db, args.parts, args.output, args.overrides,
            args.foreign_aliases,
        )
        if args.diff_from:
            bindings = args.bindings_output or args.output / "bindings.db"
            rebind_local(args.output / result["sha256"] / "work_kb.db", args.diff_from,
                         args.parts, bindings, source_instance=args.source_instance, library=args.library)
            with closing(open_kb(args.output)) as kb:
                result["diff"] = emit_delta_bundle(
                    args.diff_from, bindings, args.emit_delta_bundle,
                    source_instance=args.source_instance, library=args.library,
                    kb_version=result["kb_version"], kb=kb)
    print(cache.canonical(result).decode())


if __name__ == "__main__":
    main()
