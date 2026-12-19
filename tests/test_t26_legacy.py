"""Exercise SQLite query expansion through the legacy reader and its caches."""

import json
from contextlib import closing

import pytest

from app.indexer import SearchIndexer
from tests.index_helpers import seed_index

UNSAFE = (
    "\x92Quartz", "Quartz\x8d Echo", "Quartz\x92Echo", "Quartz\x10\x10\x10Echo",
    "Quartz token:fixture", "Quartz password:fixture",
)
COPY = "Quartz \x90Echo"
SAFE = ("Quartz Live", "Solo", "Disc")


def reader(root):
    return closing(SearchIndexer("http://upstream", db_path=root / "index.db",
                                 max_query_variants=32, custom_aliases_path=root / "aliases.json"))


def seed(index):
    seed_index(index, [*((name, "Solo", "Disc") for name in UNSAFE),
                       ("Twin", "Solo", COPY), ("Twin", "Solo", "Disc"), SAFE], aliases={})


@pytest.mark.parametrize("kind", [None, "songs", "artists", "albums"])
@pytest.mark.parametrize("mode", ["cold", "warm", "reopened"])
def test_expansion_uses_only_visible_evidence(tmp_path, caplog, kind, mode):
    with reader(tmp_path) as writer:
        seed(writer)
        if mode != "cold":
            writer.resolve_query("Quartz", kind=kind)
        if mode != "reopened":
            actual = writer.resolve_query("Quartz", kind=kind)
    if mode == "reopened":
        with reader(tmp_path) as reopened:
            actual = reopened.resolve_query("Quartz", kind=kind)
    assert all(name not in caplog.text for name in (*UNSAFE, COPY))
    assert actual == (["Quartz", SAFE[0]] if kind in (None, "songs") else ["Quartz"])


@pytest.mark.parametrize("form", ["晴天", "qingtian", "qt"])
@pytest.mark.parametrize("unsafe", [False, True])
def test_derived_forms_and_local_hit_budget(tmp_path, form, unsafe):
    with reader(tmp_path) as index:
        rows = [("晴天 Live", "Solo", "Disc")]
        if unsafe:
            rows.append(("晴天 token:fixture", "Solo", "Disc"))
        seed_index(index, rows, aliases={})
        assert index.resolve_query(form, kind="songs") == [form, "晴天 Live"]
        assert index.local_hit_count(form, limit=10) == 1


@pytest.mark.parametrize("unsafe", [False, True])
def test_custom_alias_reload_cannot_bind_quarantined_names(tmp_path, unsafe):
    with reader(tmp_path) as index:
        canonical = UNSAFE[4] if unsafe else SAFE[0]
        seed_index(index, [(canonical, "Solo", "Disc")], aliases={})
        assert index.resolve_query("Frost", kind="songs") == ["Frost"]
        replacement = tmp_path / "replacement.json"
        replacement.write_text(json.dumps({"songs": {canonical: ["Frost"]}}))
        replacement.replace(index.custom_aliases_path)
        assert index.resolve_query("Frost", kind="songs") == (
            ["Frost"] if unsafe else ["Frost", canonical]
        )


@pytest.mark.parametrize("stale_copy", [False, True])
def test_old_reader_rechecks_positive_and_negative_cache(tmp_path, stale_copy):
    with reader(tmp_path) as writer, reader(tmp_path) as old:
        seed_index(writer, [SAFE], aliases={})
        for _attempt in range(2):
            assert old.resolve_query("Quartz", kind="songs") == ["Quartz", SAFE[0]]
            assert old.resolve_query("Frost", kind="songs") == ["Frost"]
        fresh = ("Frost Live", "Solo", "Disc")
        updated = (SAFE[0], "Solo", COPY) if stale_copy else ("Other", "Solo", "Disc")
        seed_index(writer, [updated, fresh], aliases={})
        assert old.resolve_query("Frost", kind="songs") == ["Frost", fresh[0]]
        assert old.resolve_query("Quartz", kind="songs") == (["Quartz", SAFE[0]] if stale_copy else ["Quartz"])
        seed_index(writer, [SAFE], aliases={})
        assert old.resolve_query("Quartz", kind="songs") == ["Quartz", SAFE[0]]
        assert old.resolve_query("Frost", kind="songs") == ["Frost"]


def test_generation_changes_between_lookup_and_return(tmp_path, monkeypatch):
    with reader(tmp_path) as writer, reader(tmp_path) as old:
        seed_index(writer, [SAFE], aliases={})
        resolve = old._database.resolve
        reads = []

        def cutover(*args, **kwargs):
            result = resolve(*args, **kwargs)
            reads.append(tuple(result))
            if len(reads) == 1:
                seed_index(writer, [("Other", "Solo", COPY)], aliases={})
            return result

        monkeypatch.setattr(old._database, "resolve", cutover)
        result = old.resolve_query("Quartz", kind="songs")
        assert SAFE[0] in reads[0]
        assert result == ["Quartz"]


@pytest.mark.parametrize("stale", [False, True])
def test_reopened_reader_preserves_independent_hit_and_budget(tmp_path, stale):
    with reader(tmp_path) as writer:
        second = ("Quartz Studio", "Solo", "Disc")
        seed_index(writer, [SAFE, second], aliases={})
        assert writer.local_hit_count("Quartz", limit=10) == 2
        assert set(writer.resolve_query("Quartz", kind="songs")) == {"Quartz", SAFE[0], second[0]}
        if stale:
            seed_index(writer, [SAFE, (second[0], "Solo", COPY)], aliases={})
    with reader(tmp_path) as reopened:
        expected = {"Quartz", SAFE[0], second[0]}
        for _attempt in range(2):
            hits = reopened.resolve_query("Quartz", kind="songs")
            assert hits[0] == "Quartz" and set(hits) == expected and len(hits) == len(expected)
            assert reopened.local_hit_count("Quartz", limit=10) == len(expected) - 1


@pytest.mark.parametrize("secret_index", [4, 5])
def test_no_private_terms_in_fts_wal_or_cache(tmp_path, caplog, secret_index):
    with reader(tmp_path) as index:
        seed_index(index, [SAFE, (UNSAFE[secret_index], "Solo", "Disc")], aliases={})
        for _ in range(2):
            hits = index.resolve_query("Quartz", kind="songs")
            cached = repr(getattr(index._database._local, "query_cache", {}))
            if "fixture" in cached + caplog.text + repr(hits):
                pytest.fail("unverified field in legacy expansion, logs or cache")
            assert hits == ["Quartz", SAFE[0]]
        for file in tmp_path.glob("index.db*"):
            if b"fixture" in file.read_bytes():
                pytest.fail("unverified field reached persistent legacy storage")
