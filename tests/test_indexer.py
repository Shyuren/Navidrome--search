import asyncio
import hashlib
import json
import logging

import httpx
import pytest

from app import indexer as module
from app.indexer import IndexerError, SearchIndexer


@pytest.fixture
def library(monkeypatch):
    """Two artists, including a compilation, exposed through real HTTP parsing."""
    state = {"failure": None, "empty": False, "requests": [], "gate": None, "entered": None}
    artists = [
        {"id": "jay", "name": "周杰倫", "album": [{"id": "a1"}]},
        {"id": "mix", "name": "Various Artists", "album": [{"id": "a2"}, {"id": "a1"}]},
    ]
    albums = {
        "a1": {
            "name": "葉惠美",
            "artist": "周杰倫",
            "song": [
                {"title": "晴天", "artist": "周杰倫"},
                {"title": "東風破", "artist": "周杰倫"},
                {"title": "Hello 世界"},
                {"title": "東京の夜"},
            ],
        },
        "a2": {
            "name": "世界金曲",
            "artist": "Various Artists",
            "song": [
                {"title": "Lemon", "artist": "米津玄師"},
                {"title": "夜に駆ける", "artist": "YOASOBI"},
                {"title": "Love Story", "artist": "Taylor Swift"},
                {"title": "First Love", "artist": "宇多田ヒカル"},
            ],
        },
    }

    async def handle(request):
        state["requests"].append(request)
        assert request.url.path.startswith("/music/rest/")
        params = request.url.params
        assert params["u"] == "listener"
        assert params["f"] == "json"
        assert params["v"] == "1.16.1"
        assert "p" not in params
        assert "musicFolderId" not in params
        assert params["t"] == hashlib.md5(("secret" + params["s"]).encode()).hexdigest()
        method = request.url.path.rsplit("/", 1)[-1]
        if method == "getArtists.view":
            envelope = {"artists": {"index": [] if state["empty"] else [{"artist": artists}]}}
        elif method == "getArtist.view":
            envelope = {"artist": next(a for a in artists if a["id"] == params["id"])}
        elif method == "getAlbum.view":
            if params["id"] == "a2" and state["gate"] is not None:
                state["entered"].set()
                await state["gate"].wait()
            failure = state["failure"]
            if failure == "api":
                return httpx.Response(200, json={"subsonic-response": {"status": "failed", "error": {"code": 40, "message": "Wrong credentials"}}})
            if failure == "malformed_error":
                return httpx.Response(200, json={"subsonic-response": {"status": "failed", "error": "oops"}})
            if failure == "json":
                return httpx.Response(200, text="not JSON")
            if failure == "http":
                return httpx.Response(503)
            if failure == "timeout":
                raise httpx.ReadTimeout("timed out", request=request)
            if failure == "shape":
                return httpx.Response(200, json={"subsonic-response": {"status": "ok", "album": {"song": "bad"}}})
            if failure == "envelope":
                return httpx.Response(200, json=[])
            if failure == "incomplete":
                return httpx.Response(200, json={"subsonic-response": {
                    "status": "ok", "album": {"songCount": 2, "song": [{"title": "Partial"}]}}})
            if failure == "missing_title":
                return httpx.Response(200, json={"subsonic-response": {"status": "ok", "album": {"song": [{"id": "bad"}]}}})
            envelope = {"album": albums[params["id"]]}
        else:
            pytest.fail(f"Unexpected endpoint {method}")
        return httpx.Response(200, json={"subsonic-response": {"status": "ok", **envelope}})

    real_client = httpx.AsyncClient

    def client_factory(**kwargs):
        assert isinstance(kwargs["timeout"], httpx.Timeout)
        return real_client(transport=httpx.MockTransport(handle), **kwargs)

    monkeypatch.setattr(module.httpx, "AsyncClient", client_factory)
    return state


@pytest.fixture
def index():
    return SearchIndexer("http://navidrome/music/", "listener", "secret")


@pytest.mark.asyncio
async def test_traversal_authentication_and_deduplication(library, index):
    await index.refresh()
    requests = library["requests"]
    assert len(requests) == 5  # all artists + two artist details + two unique albums
    assert len({r.url.params["s"] for r in requests}) == len(requests)
    assert "Lemon" in index.resolve_query("米津玄师")
    assert "Love Story" in index.resolve_query("霉霉")
    assert "晴天" in index.resolve_query("葉惠美")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("东风破", "東風破"),
        ("dongfengpo", "東風破"),
        ("dong feng po", "東風破"),
        ("dfp", "東風破"),
        ("zjl", "晴天"),
        ("JAY  CHOU", "晴天"),
        ("  TAYLOR   swift ", "Love Story"),
        ("tay", "Love Story"),
        ("SWIFT", "Love Story"),
        ("hello shijie", "Hello 世界"),
        ("hsj", "Hello 世界"),
        ("dongjingのye", "東京の夜"),
        ("djのy", "東京の夜"),
        ("柠檬", "Lemon"),
        ("檸檬", "Lemon"),
        ("ningmeng", "Lemon"),
        ("向夜晚奔去", "夜に駆ける"),
        ("夜游", "夜に駆ける"),
        ("宇多田光", "First Love"),
        ("初戀", "First Love"),
    ],
)
async def test_search_variants(library, index, query, expected):
    await index.refresh()
    result = index.resolve_query(query)
    assert result[0] == query
    assert expected in result
    assert len(result) == len(set(result))


@pytest.mark.asyncio
async def test_empty_and_unknown_queries_do_not_expand(library, index):
    await index.refresh()
    for query in ("", "  \t\n", "nonexistent-query", "Some Unknown Words"):
        assert index.resolve_query(query) == [query]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["api", "malformed_error", "json", "http", "timeout", "shape", "envelope", "missing_title", "incomplete"])
async def test_failed_refresh_retains_snapshot(library, index, failure):
    await index.refresh()
    before = index.resolve_query("zjl")
    library["failure"] = failure
    expected_error = {"http": httpx.HTTPStatusError, "timeout": httpx.ReadTimeout}.get(failure, IndexerError)
    with pytest.raises(expected_error):
        await index.refresh()
    assert index.resolve_query("zjl") == before


@pytest.mark.asyncio
async def test_atomic_snapshot_and_successful_empty_refresh(library, index):
    await index.refresh()
    previous = index._snapshot
    library["gate"] = asyncio.Event()
    library["entered"] = asyncio.Event()
    task = asyncio.create_task(index.refresh())
    try:
        await asyncio.wait_for(library["entered"].wait(), timeout=2)
        assert index._snapshot is previous
        assert "Lemon" in index.resolve_query("柠檬")
        library["gate"].set()
        await asyncio.wait_for(task, timeout=2)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert index._snapshot is not previous
    with pytest.raises(TypeError):
        index._snapshot.postings["mutate"] = ("bad",)
    library["empty"] = True
    await index.refresh()
    assert index.resolve_query("柠檬") == ["柠檬"]


@pytest.mark.asyncio
async def test_cancelled_refresh_retains_snapshot(library, index):
    await index.refresh()
    before = index._snapshot
    library["gate"] = asyncio.Event()
    library["entered"] = asyncio.Event()
    task = asyncio.create_task(index.refresh())
    await asyncio.wait_for(library["entered"].wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert index._snapshot is before


def test_bounds_and_exact_match_priority(index):
    songs = [(f"Song {i}", "Artist", "Album") for i in range(40)]
    songs.append(("Song", "Another artist", "Another album"))
    index._snapshot = index._build_snapshot(songs, [])
    result = index.resolve_query("song")
    assert len(result) == 20
    assert result[:2] == ["song", "Song"]
    assert len(index.resolve_query("Artist")) <= 20


@pytest.mark.parametrize("query", ["zjl", "Jay Chou", "葉惠美", "yehuimei"])
def test_titles_fill_result_limit_before_artist_and_album_names(index, query):
    titles = [f"Track {i}" for i in range(40)]
    index._snapshot = index._build_snapshot(
        [(title, "周杰倫", "葉惠美") for title in titles], []
    )
    assert index.resolve_query(query) == [query, *titles[:19]]


def test_artist_alias_titles_precede_metadata_fallback(index):
    index._snapshot = index._build_snapshot(
        [("晴天", "周杰倫", "葉惠美"), ("東風破", "周杰倫", "葉惠美")], []
    )
    assert index.resolve_query("Jay Chou")[:4] == ["Jay Chou", "晴天", "東風破", "周杰倫"]


def test_aliases_are_bidirectional_and_scoped(index):
    index._snapshot = index._build_snapshot([("初戀", "宇多田光", "Test")], [])
    assert "初戀" in index.resolve_query("First Love")
    assert "初戀" in index.resolve_query("Hikaru Utada")
    index._snapshot = index._build_snapshot([("Lemon", "Somebody", "Taylor Swift")], [])
    assert index.resolve_query("霉霉") == ["霉霉"]


def test_traditional_alias_tag_maps_back_to_foreign_name(index):
    index._snapshot = index._build_snapshot([("Track", "邁克爾·傑克遜", "Album")], [])
    assert "Track" in index.resolve_query("Michael Jackson")


def test_english_query_is_not_automatically_abbreviated(index):
    index._snapshot = index._build_snapshot([("Lemon", "Artist", "Album")], [])
    assert index.resolve_query("Lemonade") == ["Lemonade"]
    assert "Lemon" in index.resolve_query("lem")


def test_exact_song_title_is_not_displaced_by_shared_album(index):
    songs = [(f"Other {i}", "Artist", "晴天") for i in range(40)]
    songs.append(("晴天", "周杰倫", "葉惠美"))
    index._snapshot = index._build_snapshot(songs, [])
    assert index.resolve_query("qingtian")[1] == "晴天"


def test_default_resolver(index):
    module.set_default_indexer(None)
    assert module.resolve_query("unknown") == ["unknown"]
    index._snapshot = index._build_snapshot([("晴天", "周杰倫", "葉惠美")], [])
    try:
        module.set_default_indexer(index)
        assert "晴天" in module.resolve_query("zjl")
    finally:
        module.set_default_indexer(None)


@pytest.mark.asyncio
async def test_run_retries_and_propagates_cancellation(index, monkeypatch, caplog):
    attempts = 0
    succeeded = asyncio.Event()

    async def refresh():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise IndexerError("temporary failure")
        succeeded.set()

    monkeypatch.setattr(index, "refresh", refresh)
    index.refresh_interval = 0.001
    with caplog.at_level(logging.WARNING, logger="app.indexer"):
        task = asyncio.create_task(index.run())
        try:
            await asyncio.wait_for(succeeded.wait(), timeout=2)
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert attempts >= 2
    assert "retaining previous snapshot" in caplog.text


@pytest.mark.parametrize("interval", [0, -1, float("inf"), float("nan")])
def test_invalid_refresh_interval(interval):
    with pytest.raises(ValueError):
        SearchIndexer("http://navidrome", refresh_interval=interval)


def test_invalid_page_size():
    with pytest.raises(ValueError):
        SearchIndexer("http://navidrome", page_size=0)


@pytest.mark.asyncio
async def test_custom_aliases_reload_merge_and_remove_without_restart(library, tmp_path):
    path = tmp_path / "aliases.json"
    path.write_text(json.dumps({
        "artists": {"周杰伦": ["杰伦同学"]},
        "songs": {"Lemon": ["酸酸"]},
        "albums": {"葉惠美": ["叶专"]},
    }), encoding="utf-8")
    index = SearchIndexer("http://navidrome/music", "listener", "secret", custom_aliases_path=path)
    await index.refresh()
    assert "晴天" in index.resolve_query("杰伦同学")
    assert "Lemon" in index.resolve_query("酸酸", kind="songs")
    assert "葉惠美" in index.resolve_query("叶专", kind="albums")
    assert index.resolve_query("酸酸", kind="artists") == ["酸酸"]
    assert "晴天" in index.resolve_query("Jay Chou")  # built-in canonical aliases survive
    assert "Love Story" in index.resolve_query("霉霉")  # unrelated built-ins survive

    path.write_text('{"artists":{"周杰伦":["周同学"]}}', encoding="utf-8")
    await index.refresh()
    assert "周杰倫" in index.resolve_query("周同学", kind="artists")
    assert index.resolve_query("杰伦同学") == ["杰伦同学"]
    assert index.resolve_query("酸酸") == ["酸酸"]
    assert index.resolve_query("叶专") == ["叶专"]

    path.write_text("{}", encoding="utf-8")
    await index.refresh()
    assert index.resolve_query("周同学") == ["周同学"]
    assert "晴天" in index.resolve_query("Jay Chou")


@pytest.mark.asyncio
@pytest.mark.parametrize("contents", [
    b"not JSON", b"\xff", b"[]", b"null", b'{"artist":{}}', b'{"artists":[]}',
    b'{"songs":{"Lemon":"alias"}}', b'{"songs":{"Lemon":[42]}}',
    b'{"songs":{"Lemon":[" "]}}', b'{"songs":{" ":["alias"]}}',
])
async def test_invalid_custom_aliases_keep_last_complete_snapshot(library, tmp_path, contents):
    path = tmp_path / "aliases.json"
    path.write_text('{"artists":{"周杰伦":["杰伦同学"]}}', encoding="utf-8")
    index = SearchIndexer("http://navidrome/music", "listener", "secret", custom_aliases_path=path)
    await index.refresh()
    previous = index._snapshot
    previous_aliases = index._aliases
    path.write_bytes(contents)
    with pytest.raises(IndexerError):
        await index.refresh()
    assert index._snapshot is previous
    assert index._aliases is previous_aliases
    assert "晴天" in index.resolve_query("杰伦同学")


@pytest.mark.asyncio
@pytest.mark.parametrize("directory", [False, True])
async def test_unreadable_alias_path_does_not_prevent_startup_or_replace_index(tmp_path, directory):
    path = tmp_path / "aliases.json"
    if directory:
        path.mkdir()
    index = SearchIndexer("http://navidrome", custom_aliases_path=path)
    assert index.resolve_query("qt") == ["qt"]
    with pytest.raises(IndexerError, match="Unable to read aliases"):
        await index.refresh()
    assert index._snapshot is module._EMPTY_SNAPSHOT


@pytest.mark.asyncio
async def test_alias_reload_is_atomic_with_library_refresh(library, tmp_path):
    path = tmp_path / "aliases.json"
    path.write_text('{"songs":{"Lemon":["别名一"]}}', encoding="utf-8")
    index = SearchIndexer("http://navidrome/music", "listener", "secret", custom_aliases_path=path)
    await index.refresh()
    before = index._snapshot
    path.write_text('{"songs":{"Lemon":["别名二"]}}', encoding="utf-8")
    library["failure"] = "api"
    with pytest.raises(IndexerError):
        await index.refresh()
    assert index._snapshot is before
    assert "Lemon" in index.resolve_query("别名一")
    assert index.resolve_query("别名二") == ["别名二"]
    library["failure"] = None
    await index.refresh()
    assert "Lemon" in index.resolve_query("别名二")
    assert index.resolve_query("别名一") == ["别名一"]


@pytest.mark.parametrize(("simplified", "traditional", "pinyin", "initials", "misreading"), [
    ("重庆", "重慶", "chongqing", "cq", "zhongqing"),
    ("长安", "長安", "changan", "ca", "zhangan"),
    ("音乐", "音樂", "yinyue", "yy", "yinle"),
    ("银行", "銀行", "yinhang", "yh", "yinxing"),
])
@pytest.mark.parametrize("traditional_tags", [False, True])
def test_polyphonic_phrases_use_simplified_context(
    index, simplified, traditional, pinyin, initials, misreading, traditional_tags
):
    title = traditional if traditional_tags else simplified
    index._snapshot = index._build_snapshot([(title, "Artist", "Album")], [])
    for query in (simplified, traditional, pinyin, initials, pinyin.upper(), f"  {pinyin}  "):
        assert title in index.resolve_query(query, kind="songs")
    assert index.resolve_query(misreading) == [misreading]


def test_nfkc_query_normalization(index):
    index._snapshot = index._build_snapshot([("音樂", "Artist", "Album")], [])
    assert "音樂" in index.resolve_query("　ＹＩＮＹＵＥ　")
    assert index.resolve_query("　\t\n") == ["　\t\n"]


def test_shared_alias_can_resolve_multiple_canonical_names(tmp_path):
    path = tmp_path / "aliases.json"
    path.write_text('{"artists":{"One":["共同别名"],"Two":["共同别名"]}}', encoding="utf-8")
    index = SearchIndexer("http://upstream")
    aliases = index._load_aliases(path)
    index._snapshot = index._build_snapshot([], [("artists", "One"), ("artists", "Two")],
                                            aliases=aliases)
    assert set(index.resolve_query("共同别名", kind="artists")) == {"共同别名", "One", "Two"}
