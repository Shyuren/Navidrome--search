import re
import socket
import sqlite3
from contextlib import closing

import pytest
from conftest import FACTS, PIN, RID, WID, cache

from app.m5_kb import build as kb
from app.m5_kb.sources.cache import canonical


def test_logical(tmp_path, monkeypatch):
    cache(tmp_path)
    version = kb.build(tmp_path, tmp_path)
    assert re.fullmatch("[0-9a-f]{64}", version)
    with closing(kb.open_kb(tmp_path)) as db:
        assert kb.logical_digest(db) == version
    cache(tmp_path, FACTS[::-1] + [FACTS[1]], True)
    assert version == kb.build(tmp_path, tmp_path)
    assert version != kb.build(tmp_path, tmp_path, "scripts/m5/curated_overrides.yaml")
    cache(tmp_path, [FACTS[0] | {"name": "改变"}] + FACTS[1:])
    assert version != kb.build(tmp_path, tmp_path)
    cache(tmp_path)
    monkeypatch.setattr(kb, "RULES", "2")
    assert version != kb.build(tmp_path, tmp_path)


@pytest.mark.parametrize(
    "issue",
    [
        "missing",
        "drift",
        "page",
        "permission",
        "dangling",
        "pin",
        "network",
        "private",
        "bad_field",
    ],
)
def test_keep_previous(snapshot, tmp_path, monkeypatch, issue):
    old = snapshot()
    pointer = tmp_path / "CURRENT"
    previous = pointer.read_bytes()
    rows = FACTS + [FACTS[5] | {"relation": "ed"}]
    if issue == "permission":
        rows.append(
            {"kind": "participation", "pid": "vgmdb:artist:1", "wid": WID, "role": "composer"}
        )
    if issue == "private":
        rows[0] = rows[0] | {"name": "Bearer private"}
    if issue == "bad_field":
        rows[1] = rows[1] | {"path": "private"}
    manifest = cache(tmp_path, rows)
    item = next(iter(manifest["objects"].values()))
    if issue == "missing":
        (tmp_path / item["sha256"]).unlink()
    if issue == "drift":
        (tmp_path / item["sha256"]).write_bytes(b"{}")
    if issue == "page":
        manifest["objects"].popitem()
        (tmp_path / "manifest.json").write_bytes(canonical(manifest))
    if issue == "network":
        monkeypatch.setattr(kb, "adapt", lambda *_: socket.socket())
    rules = [PIN]
    if issue == "pin":
        rules.append(PIN | {"relation": "ed"})
    if issue == "dangling":
        rules.append(PIN | {"target": "tmdb:movie:8"})
    path = tmp_path / "rules.yaml"
    path.write_bytes(canonical({"rules": rules}))
    with pytest.raises(PermissionError if issue == "network" else (ValueError, FileNotFoundError)):
        kb.build(tmp_path, tmp_path, path)
    assert pointer.read_bytes() == previous
    assert old.execute("SELECT rid FROM recording").fetchone()[0] == RID
    with pytest.raises(sqlite3.OperationalError):
        old.execute("DELETE FROM recording")


def test_merge_only_explicit(snapshot):
    linked = "tmdb:movie:8"
    db = snapshot(
        FACTS
        + [
            FACTS[0] | {"id": linked},
            FACTS[0] | {"id": "tmdb:movie:9", "edition": "remake"},
            {"kind": "link", "id": linked, "other": WID},
        ]
    )
    assert db.execute("SELECT count(*) FROM work").fetchone()[0] == 2
    assert db.execute("SELECT id FROM identity WHERE public_id=?", (linked,)).fetchone()[0] == WID
