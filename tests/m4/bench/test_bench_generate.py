"""Locked T-19 synthetic source and authorization generator contract.

Frozen contract
---------------
``scripts/m4/generate.py --seed S --songs N --albums A --artists R --users U
--libraries L --out DIR`` writes exactly ``DIR/manifest.json``,
``DIR/source.db`` and ``DIR/auth.jsonl`` and exits 0. It must not leave a WAL,
SHM or temporary sidecar behind, because the whole output is reproducible
byte-for-byte: the same seed and the same counts regenerate identical bytes,
and any changed seed, count or library number changes them.

``manifest.json`` is public and carries at least::

    seed, libraries,
    counts = {songs, albums, artists, users},
    unique_ids = {songs, albums, artists},
    histogram = {category: int},
    checks = {category: bool},
    files = {"source.db": sha256hex, "auth.jsonl": sha256hex},
    zipf = {alpha: float, hot_share: float},
    expected_visible = {by_library: {"<library>": {songs, albums, artists}}},
    version

``histogram`` covers the design-mandated categories: a Zipf hotspot, the same
name in several libraries, shared artists, duplicate recordings, live and
cover versions, empty values, long CJK, polyphones, mixed scripts and a
deleted-then-re-added entity. Every category is self-verified: a generator
that cannot produce a requested category for the given counts must exit
non-zero instead of claiming ``checks[category] = true``.

The simulated authorization table is ``auth.jsonl``: one row per user with
``user``, ``libraries`` and ``roles`` only. ``source.db`` owns ``songs``,
``albums`` and ``artists`` tables with a unique ``id`` column. Neither the
manifest nor either artifact may carry a production credential, a password
column or a private path.

The contract is frozen against the design note (quality and reproducible
experiment contract) and never authorizes generating the real 1,000,000-song
corpus inside a unit test.
"""

from __future__ import annotations

import json
import sqlite3

import pytest
from bench_support import (
    FORBIDDEN_KEYS,
    assert_public,
    read_json,
    read_jsonl,
    require_script,
    run_script,
    sha256_file,
)

SEED = 93863
CATEGORIES = (
    "zipf_hotspot",
    "cross_library_same_name",
    "shared_artist",
    "duplicate_recording",
    "live",
    "cover",
    "empty_value",
    "long_cjk",
    "polyphone",
    "mixed_script",
    "deleted_readd",
)
SCALE = {"seed": SEED, "songs": 120, "albums": 20, "artists": 24, "users": 6}


def generate_args(out, **overrides):
    values = {**SCALE, "libraries": 1, **overrides}
    args = []
    for name in ("seed", "songs", "albums", "artists", "users", "libraries"):
        args.extend([f"--{name}", str(values[name])])
    return [*args, "--out", str(out)]


def generate(tmp_path, name, **overrides):
    require_script("scripts/m4/generate.py")
    out = tmp_path / name
    result = run_script("scripts/m4/generate.py", *generate_args(out, **overrides))
    assert result.returncode == 0, result.stderr
    return out


def manifest_of(out):
    return read_json(out / "manifest.json")


def test_same_seed_regenerates_byte_identical_artifacts(tmp_path):
    first = generate(tmp_path, "first")
    second = generate(tmp_path, "second")
    names = ["auth.jsonl", "manifest.json", "source.db"]
    assert sorted(item.name for item in first.iterdir()) == names
    assert sorted(item.name for item in second.iterdir()) == names
    for name in names:
        assert (first / name).read_bytes() == (second / name).read_bytes(), name


def test_manifest_records_seed_histogram_hashes_and_visibility(tmp_path):
    out = generate(tmp_path, "eight", libraries=8)
    manifest = manifest_of(out)

    assert manifest["seed"] == SEED
    assert manifest["libraries"] == 8
    assert manifest["counts"] == {
        "songs": 120, "albums": 20, "artists": 24, "users": 6,
    }
    assert manifest["unique_ids"] == {"songs": 120, "albums": 20, "artists": 24}

    histogram = manifest["histogram"]
    checks = manifest["checks"]
    for category in CATEGORIES:
        assert isinstance(histogram[category], int), category
        assert histogram[category] >= 1, f"category {category} was not generated"
        assert checks[category] is True, category

    assert set(manifest["files"]) == {"source.db", "auth.jsonl"}
    for name, digest in manifest["files"].items():
        assert len(digest) == 64 and digest == sha256_file(out / name), name

    zipf = manifest["zipf"]
    assert zipf["alpha"] > 1.0
    assert 0.0 < zipf["hot_share"] <= 1.0

    by_library = manifest["expected_visible"]["by_library"]
    assert set(by_library) == {str(index) for index in range(1, 9)}
    assert sum(entry["songs"] for entry in by_library.values()) == 120
    for library, entry in by_library.items():
        assert entry["songs"] >= 1, library

    assert_public(manifest)


def test_single_library_source_has_no_cross_library_name(tmp_path):
    out = generate(tmp_path, "one", libraries=1)
    manifest = manifest_of(out)
    assert manifest["libraries"] == 1
    assert set(manifest["expected_visible"]["by_library"]) == {"1"}
    assert manifest["histogram"]["cross_library_same_name"] == 0
    assert manifest["checks"]["cross_library_same_name"] is False
    for category in CATEGORIES:
        if category != "cross_library_same_name":
            assert manifest["checks"][category] is True, category
    # No shared username may be inferred from a single-library source.
    assert_public(manifest)


def test_seed_or_library_count_changes_the_source(tmp_path):
    one = manifest_of(generate(tmp_path, "one", libraries=1))
    eight = manifest_of(generate(tmp_path, "eight", libraries=8))
    reseeded = manifest_of(generate(tmp_path, "reseeded", seed=7))
    assert one["files"]["source.db"] != eight["files"]["source.db"]
    assert one["files"]["source.db"] != reseeded["files"]["source.db"]
    assert one["files"]["auth.jsonl"] != eight["files"]["auth.jsonl"]


def test_authorization_table_has_no_credential_columns(tmp_path):
    out = generate(tmp_path, "auth", libraries=8)
    rows = read_jsonl(out / "auth.jsonl")
    assert len(rows) == 6
    seen_users = set()
    for row in rows:
        assert set(row) <= {"user", "libraries", "roles"}
        assert isinstance(row["user"], str) and row["user"]
        assert row["libraries"], row["user"]
        assert not (set(row) & FORBIDDEN_KEYS)
        seen_users.add(row["user"])
    assert len(seen_users) == 6
    assert_public(rows)

    connection = sqlite3.connect(out / "source.db")
    try:
        tables = {
            name for (name,) in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'")
        }
        assert {"songs", "albums", "artists"} <= tables
        for table, expected in (("songs", 120), ("albums", 20), ("artists", 24)):
            columns = [
                row[1].lower()
                for row in connection.execute(f"PRAGMA table_info({table})")
            ]
            assert columns, table
            assert not (set(columns) & FORBIDDEN_KEYS), table
            total, distinct = connection.execute(
                f"SELECT COUNT(*), COUNT(DISTINCT id) FROM {table}"
            ).fetchone()
            assert (total, distinct) == (expected, expected), table
    finally:
        connection.close()


@pytest.mark.parametrize("flag,value", [("libraries", 0), ("songs", 0)])
def test_generator_refuses_an_impossible_scale(tmp_path, flag, value):
    require_script("scripts/m4/generate.py")
    out = tmp_path / "refused"
    result = run_script("scripts/m4/generate.py", *generate_args(out, **{flag: value}))
    assert result.returncode != 0
    assert not (out / "manifest.json").exists()


def test_generator_never_prints_private_material(tmp_path):
    require_script("scripts/m4/generate.py")
    out = tmp_path / "quiet"
    result = run_script("scripts/m4/generate.py", *generate_args(out, libraries=8))
    assert result.returncode == 0, result.stderr
    assert_public(result.stdout)
    assert_public(result.stderr)
    manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    assert_public(manifest)
