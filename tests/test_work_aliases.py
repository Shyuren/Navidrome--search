"""Work/meme rules expand only at query time, without touching index state."""

import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import parse_qs

import pytest

from app.indexer import SearchIndexer
from app.query_aliases import QueryAliases
from tests.index_helpers import seed_index
from tests.test_proxy import client_for, reply, subsonic


@pytest.fixture
def work_index(tmp_path):
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    seed_index(index, [
        ("secret base ～君がくれたもの～", "ZONE", "Original"),
        ("secret base 〜君がくれたもの〜 (10 years after Ver.)", "Cast", "Anime"),
        ("青い栞", "Galileo Galilei", "Single"),
        ("未闻花名 (Cover)", "Cover artist", "Covers"),
        ("未闻花名钢琴曲", "Pianist", "Covers"),
        ("未闻花名纯音乐", "Instrumental artist", "Covers"),
    ], aliases={})
    yield index
    index.close()


@pytest.mark.parametrize("query", [
    "未闻花名", "未聞花名", "wwhm", "WWHM", "weiwenhuaming", "ｗｗｈｍ", ' "未闻花名" ',
])
@pytest.mark.parametrize("kind", [None, "songs"])
def test_anohana_variants_find_original_titles_without_writing_state(work_index, query, kind):
    with work_index._database._reader() as connection:
        before = connection.execute("SELECT * FROM index_state").fetchall()
        progress = connection.execute("SELECT * FROM sync_progress").fetchall()
        schema = connection.execute("SELECT sql FROM sqlite_master ORDER BY name").fetchall()
    terms = work_index.resolve_query(query, kind=kind)
    assert "secret base ～君がくれたもの～" in terms
    assert "青い栞" in terms
    assert len(terms) <= work_index.max_query_variants
    with work_index._database._reader() as connection:
        assert connection.execute("PRAGMA user_version").fetchone() == (3,)
        assert connection.execute("SELECT * FROM index_state").fetchall() == before
        assert connection.execute("SELECT * FROM sync_progress").fetchall() == progress
        assert connection.execute("SELECT sql FROM sqlite_master ORDER BY name").fetchall() == schema


def test_work_rules_do_not_reverse_or_cross_entity_types(work_index):
    aliases = work_index._query_aliases
    assert aliases.expand("secret base") == []
    assert aliases.expand("青い栞") == []
    for kind in ("artists", "albums"):
        assert aliases.expand("未闻花名", kind=kind) == []
        assert work_index.resolve_query("未闻花名", kind=kind) == ["未闻花名"]
    terms = work_index.resolve_query("secret base", kind="songs")
    assert not any("未闻花名" in term for term in terms)
    # Existing translations remain bidirectional.
    assert "四海一家" in aliases.expand("We Are the World")
    assert "We Are the World" in aliases.expand("四海一家")


@pytest.mark.parametrize("query", ["未闻花名", "未聞花名", "wwhm"])
async def test_post_work_search_with_covers_keeps_caller_auth(work_index, query):
    titles = ["secret base ～君がくれたもの～", "青い栞"]
    seen = []

    async def upstream(request):
        form = parse_qs((await request.aread()).decode())
        assert form["u"] == ["caller"]
        assert form["t"] == ["synthetic-caller-token"]
        seen.append(form["query"][0])
        return reply(subsonic([{"id": str(i), "title": title}
                               for i, title in enumerate(titles) if form["query"][0] in title]))

    # Even a library already containing three cover titles uses the static rule.
    assert work_index.local_hit_count("未闻花名", limit=3) == 3
    async with client_for(upstream, indexer=work_index) as client:
        response = await client.post("/rest/search3", data={
            "query": query, "u": "caller", "t": "synthetic-caller-token", "f": "json",
        })
    assert response.status_code == 200
    songs = response.json()["subsonic-response"]["searchResult3"]["song"]
    assert {song["title"] for song in songs} == set(titles)
    assert all(title in seen for title in titles)


def replace_rules(path, rules):
    replacement = path.with_suffix(".new")
    replacement.write_text(json.dumps({"song_queries": rules}), encoding="utf-8")
    replacement.replace(path)


@pytest.mark.parametrize("custom", [False, True])
def test_directed_builtin_and_custom_reload_keep_previous_snapshot(tmp_path, custom):
    old = tmp_path / "legacy.json"
    old.write_text('{"songs":{"Original":["译名"]}}')
    rules = tmp_path / "works.json"
    replace_rules(rules, {"未闻花名": ["secret base", "青い栞"]})
    aliases = QueryAliases(rules if custom else None, builtin_path=old,
                           builtin_queries_path=None if custom else rules)
    assert aliases.expand("wwhm") == ["secret base", "青い栞"]
    replace_rules(rules, {"未闻花名": ["New Theme"]})
    assert aliases.expand("未聞花名") == ["New Theme"]
    rules.write_text('{"song_queries":')
    assert aliases.expand("wwhm") == ["New Theme"]
    rules.unlink()
    assert aliases.expand("wwhm") == ["New Theme"]
    replace_rules(rules, {})
    assert aliases.expand("wwhm") == []
    assert "译名" in aliases.expand("Original")


def test_custom_directed_override_invalidates_local_query_cache(work_index, tmp_path):
    path = tmp_path / "works.json"
    replace_rules(path, {"未闻花名": ["青い栞"]})
    work_index.custom_aliases_path = path
    assert work_index._query_aliases.expand("未闻花名") == ["secret base", "青い栞"]
    before = work_index.status()
    assert "secret base ～君がくれたもの～" not in work_index.resolve_query("wwhm")
    replace_rules(path, {"未闻花名": ["secret base"]})
    terms = work_index.resolve_query("wwhm")
    assert "secret base ～君がくれたもの～" in terms
    assert "青い栞" not in terms
    assert work_index.status() == before


@pytest.mark.parametrize("rules", [
    [], {"Work": []}, {"Work": ["a", "b", "c", "d"]}, {"Work": [""]},
    {"": ["Original"]}, {"Work": [None]}, {"Work": "Original"},
    {"Work": ["x" * 257]}, {"x" * 257: ["Original"]},
])
def test_invalid_directed_rule_preserves_complete_snapshot(tmp_path, rules):
    path = tmp_path / "rules.json"
    replace_rules(path, {"作品": ["One", "Two"]})
    aliases = QueryAliases(builtin_path=path)
    assert aliases.expand("作品") == ["One", "Two"]
    replace_rules(path, rules)
    assert aliases.expand("作品") == ["One", "Two"]


def test_invalid_initial_custom_file_retains_both_builtin_formats(tmp_path):
    path = tmp_path / "invalid.json"
    path.write_text("invalid")
    aliases = QueryAliases(path)
    assert aliases.expand("wwhm") == ["secret base", "青い栞"]
    assert "四海一家" in aliases.expand("We Are the World")


def test_direction_is_nonrecursive_and_shared_target_does_not_connect_works(tmp_path):
    path = tmp_path / "rules.json"
    replace_rules(path, {"Work A": ["Theme", "Work B"], "Work B": ["Other"],
                         "Work C": ["Theme"]})
    aliases = QueryAliases(builtin_path=path)
    assert aliases.expand("Work A") == ["Theme", "Work B"]
    assert aliases.expand("Theme") == []
    assert aliases.expand("Work C") == ["Theme"]


def test_concurrent_directed_reload_never_mixes_snapshots(tmp_path):
    path = tmp_path / "rules.json"
    replace_rules(path, {"作品": ["Old A", "Old B"]})
    aliases = QueryAliases(builtin_path=path)

    def update():
        for i in range(30):
            prefix = "New" if i % 2 else "Old"
            replace_rules(path, {"作品": [prefix + " A", prefix + " B"]})

    assert aliases.expand("作品") == ["Old A", "Old B"]
    with ThreadPoolExecutor(max_workers=5) as pool:
        writer = pool.submit(update)
        results = list(pool.map(lambda _: aliases.expand("作品"), range(60)))
        writer.result()
    assert all(row in (["Old A", "Old B"], ["New A", "New B"]) for row in results)


def test_catalog_stays_bounded_and_contains_public_work_examples():
    path = Path(__file__).parents[1] / "app" / "work_aliases.json"
    rules = json.loads(path.read_text(encoding="utf-8"))["song_queries"]
    assert all(1 <= len(targets) <= 3 for targets in rules.values())
    aliases = QueryAliases()
    for source, target in [("泰坦尼克号", "My Heart Will Go On"),
                           ("核爆神曲", "aLIEz"), ("植物大战僵尸", "Zombies on Your Lawn"),
                           ("我推的孩子", "アイドル"), ("仙剑奇侠传三", "偏爱")]:
        assert target in aliases.expand(source)
