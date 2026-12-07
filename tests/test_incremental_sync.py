"""Native paging, durable checkpoints, change detection and generation GC."""

import asyncio
import json
import logging
from contextlib import closing
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from app import indexer as module
from app.config import Settings
from app.index_db import IndexWriter
from app.indexer import IndexerError, SearchIndexer
from app.proxy import create_app
from tests.test_indexer import library as library  # noqa: PLC0414


def stamp(day):
    return f"2026-11-{day:02d}T00:00:00Z"


@pytest.fixture
def native_library(monkeypatch, tmp_path):
    state = {
        "scan": {"lastScan": stamp(10), "count": 6, "scanning": False},
        "scan_available": True, "login_status": 200, "native_status": 200,
        "bad_page": None, "sort_status": {}, "unordered_updated": set(), "totals": {},
        "unordered_created": set(), "missing_totals": set(),
        "requests": [], "fail": None, "gate_at": None, "page_failures": {}, "delays": [],
        "entered": asyncio.Event(), "gate": asyncio.Event(),
        "artists": [{"id": "artist", "name": "周杰倫", "updatedAt": stamp(8),
                     "createdAt": stamp(2)}],
        "albums": [{"id": "album", "name": "葉惠美", "albumArtist": "周杰倫",
                    "updatedAt": stamp(8), "createdAt": stamp(2)}],
        "songs": [
            {"id": str(i), "title": f"测试歌曲{i}", "artist": "周杰倫", "album": "葉惠美",
             "albumArtist": "周杰倫", "updatedAt": stamp(day), "createdAt": stamp(9 - i)}
            for i, day in enumerate((8, 8, 7, 6, 5, 4))
        ],
        "index": SearchIndexer("http://upstream/music", "listener", "private-password",
                               page_size=2, db_path=tmp_path / "index.db"),
        "token": "initial-token",
    }

    async def handle(request):
        state["requests"].append(request)
        path = request.url.path
        if path == "/music/auth/login":
            assert request.method == "POST"
            assert json.loads(request.content) == {
                "username": "listener", "password": "private-password",
            }
            state["token"] = "initial-token"
            return httpx.Response(state["login_status"], json={"token": "initial-token"})
        if path == "/music/rest/getScanStatus.view":
            if not state["scan_available"]:
                return httpx.Response(404)
            envelope = {"status": "ok", "scanStatus": dict(state["scan"])}
            return httpx.Response(200, json={"subsonic-response": envelope})
        if path.startswith("/music/api/"):
            if state["native_status"] != 200:
                return httpx.Response(state["native_status"])
            assert request.headers["x-nd-authorization"] == f"Bearer {state['token']}"
            kind = path.rsplit("/", 1)[1] + "s"
            offset, end = int(request.url.params["_start"]), int(request.url.params["_end"])
            sort = request.url.params.get("_sort", "default")
            assert sort in {"id", "updated_at", "created_at", "default"}
            assert request.url.params["_order"] == ("DESC" if sort == "updated_at" else "ASC")
            failures = state["page_failures"].get((kind, sort, offset), [])
            if failures:
                failure = failures.pop(0)
                if isinstance(failure, Exception):
                    raise failure
                return httpx.Response(failure)
            if (kind, sort) in state["sort_status"]:
                return httpx.Response(state["sort_status"][kind, sort])
            if state["gate_at"] == (kind, offset):
                state["entered"].set()
                await state["gate"].wait()
            if state["fail"] == (kind, offset):
                return httpx.Response(503)
            # Native JWTRefresher returns a bare token, not a Bearer prefix.
            state["token"] = f"refreshed-token-{len(state['requests'])}"
            field = {"id": "id", "updated_at": "updatedAt", "created_at": "createdAt"}.get(sort)
            rows = (sorted(state[kind], key=lambda row: str(row.get(field, "")),
                           reverse=sort == "updated_at") if field else list(state[kind]))
            if ((sort == "updated_at" and kind in state["unordered_updated"])
                    or (sort == "created_at" and kind in state["unordered_created"])):
                rows.reverse()
            page = rows[offset:end]
            total = state["totals"].get((kind, offset), len(rows))
            if kind == "songs":
                if state["bad_page"] == "truncated":
                    page = page[:1]
                elif state["bad_page"] == "repeated":
                    page = rows[:end - offset]
                elif state["bad_page"] == "unordered":
                    page = list(reversed(page))
            headers = {"X-ND-Authorization": state["token"]}
            if (kind, offset) not in state["missing_totals"]:
                headers["X-Total-Count"] = str(total)
            return httpx.Response(200, json=page, headers=headers)
        responses = {
            "getArtists.view": {"artists": {"index": [{"artist": [
                {"id": "artist", "name": "周杰倫"},
            ]}]}},
            "getArtist.view": {"artist": {"name": "周杰倫", "albumCount": 1,
                                          "album": [{"id": "album"}]}},
            "getAlbum.view": {"album": {"name": "葉惠美", "artist": "周杰倫", "songCount": 1,
                                        "song": [{"id": "fallback", "title": "晴天"}]}},
        }
        method = path.rsplit("/", 1)[1]
        assert method in responses
        return httpx.Response(200, json={"subsonic-response": {"status": "ok", **responses[method]}})

    real_client = httpx.AsyncClient

    def factory(**kwargs):
        assert kwargs["trust_env"] is False
        return real_client(**kwargs, transport=httpx.MockTransport(handle))

    real_sleep = asyncio.sleep

    async def sleep(delay):
        state["delays"].append(delay)
        await real_sleep(0)

    monkeypatch.setattr(module.asyncio, "sleep", sleep)
    monkeypatch.setattr(module.httpx, "AsyncClient", factory)
    return state


def offsets(state, kind):
    return [int(request.url.params["_start"]) for request in state["requests"]
            if request.url.path == f"/music/api/{kind[:-1]}"]


def force_reconcile(index):
    with closing(index._database.connect()) as connection:
        connection.execute("UPDATE index_state SET last_full_sync=?", (
            (datetime.now(UTC) - timedelta(hours=25)).isoformat(),
        ))
        connection.commit()


def assert_integrity(index):
    with closing(index._database.connect()) as connection:
        assert connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        for table in ("entity_fts", "entity_short_fts"):
            connection.execute(f"INSERT INTO {table}({table}, rank) VALUES('integrity-check', 1)")


async def test_native_full_paging_and_token_refresh(native_library):
    state = native_library
    index = state["index"]
    await index.refresh()
    assert index.status()["counts"] == {"songs": 6, "artists": 1, "albums": 1}
    assert offsets(state, "songs") == [0, 2, 4, 6]
    assert all("getArtists" not in request.url.path for request in state["requests"])
    assert all(request.url.params["_sort"] == "id" for request in state["requests"]
               if "/api/" in request.url.path)
    assert "测试歌曲0" in index.resolve_query("ceshigequ0")
    private_state = index._database.sync_state()
    assert private_state["watermarks"]["songs"].startswith("2026-11-08")
    assert private_state["last_full_sync"] is not None
    assert private_state["progress"] is None
    assert "private-password" not in json.dumps(private_state)
    assert "initial-token" not in json.dumps(private_state)
    assert_integrity(index)


@pytest.mark.parametrize("kind", ["artists", "albums", "songs"])
@pytest.mark.parametrize("status", [400, 500])
async def test_created_sort_restarts_only_failed_kind_and_resumes(native_library, kind, status):
    state = native_library
    index = state["index"]
    if kind != "songs":
        state[kind] = [{"id": str(i), "name": f"Entity {i}", "updatedAt": stamp(8),
                        "createdAt": stamp(9 - i)} for i in range(6)]
    state["page_failures"][kind, "id", 2] = [status]
    state["page_failures"][kind, "created_at", 0] = [503]
    state["page_failures"][kind, "created_at", 4] = [401]
    with pytest.raises(httpx.HTTPStatusError):
        await index.refresh()
    cursor = index._database.sync_state()["progress"]["cursor"]
    assert cursor[kind] == 4
    assert cursor[f"{kind}_sort"] == "created_at"
    assert cursor[f"{kind}_created_at"].startswith("2026-11-07")
    assert cursor[f"{kind}_total"] == 6
    assert offsets(state, kind) == [0, 2, 0, 0, 2, 4]
    assert state["delays"] == [1]
    index.close()
    reopened = SearchIndexer(index.base_url, index.username, index.password,
                             page_size=2, db_path=index._database.path)
    state["requests"].clear()
    await reopened.refresh()
    requests = [r for r in state["requests"] if r.url.path == f"/music/api/{kind[:-1]}"]
    assert [r.url.params["_start"] for r in requests] == ["4", "6"]
    assert all(r.url.params["_sort"] == "created_at" for r in requests)
    assert all(r.url.params["_sort"] == "id" for r in state["requests"]
               if "/api/" in r.url.path and r not in requests)
    if kind == "songs":
        assert offsets(state, "artists") == offsets(state, "albums") == []
    assert reopened.status()["counts"][kind] == 6
    assert_integrity(reopened)


@pytest.mark.parametrize("failure", [400, 404, 405, 422, 500, 501, "missing", "unordered"])
async def test_created_sort_unavailable_uses_default_without_field_validation(native_library, failure):
    state = native_library
    index = state["index"]
    state["songs"] = [state["songs"][i] for i in (2, 5, 0, 4, 1, 3)]
    state["page_failures"]["songs", "id", 2] = [500]
    if isinstance(failure, int):
        state["sort_status"]["songs", "created_at"] = failure
    elif failure == "missing":
        state["songs"][0].pop("createdAt")
    else:
        state["unordered_created"].add("songs")
    await index.refresh()
    requests = [r for r in state["requests"] if r.url.path == "/music/api/song"]
    assert [r.url.params.get("_sort") for r in requests] == [
        "id", "id", "created_at", None, None, None, None,
    ]
    assert [r.url.params["_start"] for r in requests] == ["0", "2", "0", "0", "2", "4", "6"]
    assert index.status()["counts"]["songs"] == 6
    assert index._database.sync_state()["watermarks"]["songs"].startswith("2026-11-08")
    assert_integrity(index)


async def test_created_sort_allows_equal_timestamps_across_pages(native_library):
    state = native_library
    state["sort_status"]["songs", "id"] = 500
    for song in state["songs"]:
        song["createdAt"] = stamp(4)
    await state["index"].refresh()
    assert offsets(state, "songs") == [0, 0, 2, 4, 6]
    assert state["index"].status()["counts"]["songs"] == 6
    assert_integrity(state["index"])


async def test_created_sort_checks_saved_timestamp_after_restart(native_library, monkeypatch):
    state = native_library
    index = state["index"]
    state["sort_status"]["songs", "id"] = 400
    state["page_failures"]["songs", "created_at", 2] = [401]
    with pytest.raises(httpx.HTTPStatusError):
        await index.refresh()
    index.close()
    reopened = SearchIndexer(index.base_url, index.username, index.password,
                             page_size=2, db_path=index._database.path)
    original = module.NativeApiSource._page

    async def page(source, kind, offset, sort, expected_total):
        rows, total = await original(source, kind, offset, sort, expected_total)
        if kind == "songs" and sort == "created_at" and offset == 2:
            rows[0] = {**rows[0], "createdAt": stamp(1)}
        return rows, total

    monkeypatch.setattr(module.NativeApiSource, "_page", page)
    state["requests"].clear()
    await reopened.refresh()
    requests = [r for r in state["requests"] if r.url.path == "/music/api/song"]
    assert [r.url.params.get("_sort") for r in requests] == ["created_at", None, None, None, None]
    assert offsets(state, "songs") == [2, 0, 2, 4, 6]
    assert offsets(state, "artists") == offsets(state, "albums") == []
    assert_integrity(reopened)


@pytest.mark.parametrize("failure", [429, 502, 503, 504, httpx.ReadTimeout])
async def test_created_sort_transient_exhaustion_preserves_checkpoint(native_library, failure):
    state = native_library
    index = state["index"]
    state["sort_status"]["songs", "id"] = 500
    state["page_failures"]["songs", "created_at", 2] = [
        failure if isinstance(failure, int) else failure("transient") for _ in range(4)
    ]
    with pytest.raises(httpx.HTTPError):
        await index.refresh()
    cursor = index._database.sync_state()["progress"]["cursor"]
    assert cursor["songs_sort"] == "created_at" and cursor["songs"] == 2
    assert state["delays"] == [1, 2, 4]
    assert offsets(state, "songs") == [0, 0, 2, 2, 2, 2]
    assert all("_sort" in r.url.params for r in state["requests"] if "/api/" in r.url.path)


async def test_default_sort_checkpoint_is_durable_and_resumes(native_library):
    state = native_library
    index = state["index"]
    state["sort_status"]["songs", "id"] = 400
    state["sort_status"]["songs", "created_at"] = 400
    state["page_failures"]["songs", "default", 2] = [401]
    with pytest.raises(httpx.HTTPStatusError):
        await index.refresh()
    cursor = index._database.sync_state()["progress"]["cursor"]
    assert cursor["songs_sort"] == "default" and cursor["songs"] == 2
    index.close()
    reopened = SearchIndexer(index.base_url, index.username, index.password,
                             page_size=2, db_path=index._database.path)
    state["requests"].clear()
    await reopened.refresh()
    assert offsets(state, "songs") == [2, 4, 6]
    assert offsets(state, "artists") == offsets(state, "albums") == []
    assert all("_sort" not in r.url.params for r in state["requests"] if "/api/" in r.url.path)
    assert_integrity(reopened)


@pytest.mark.parametrize("failure", ["total_changed", "total_missing", "repeated", "scan_missing"])
async def test_default_order_keeps_pagination_and_scan_safeguards(native_library, failure):
    state = native_library
    index = state["index"]
    state["sort_status"]["songs", "id"] = 400
    state["sort_status"]["songs", "created_at"] = 400
    if failure == "total_changed":
        state["totals"]["songs", 2] = 7
    elif failure == "total_missing":
        state["missing_totals"].add(("songs", 2))
    elif failure == "repeated":
        state["bad_page"] = "repeated"
    elif failure == "scan_missing":
        state["scan_available"] = False
    with pytest.raises(IndexerError):
        await index.refresh()
    assert not index.status()["ready"]
    cursor = index._database.sync_state()["progress"]["cursor"]
    assert cursor["artists_done"] and cursor["albums_done"]
    assert cursor["songs_sort"] == "default"
    assert_integrity(index)


async def test_legacy_qualified_checkpoint_restarts_only_songs_with_created_sort(native_library):
    state = native_library
    index = state["index"]
    state["fail"] = ("songs", 2)
    with pytest.raises(httpx.HTTPStatusError):
        await index.refresh()
    with closing(index._database.connect()) as connection:
        row = connection.execute("SELECT payload FROM sync_progress").fetchone()
        progress = json.loads(row[0])
        progress["cursor"]["songs_sort"] = "media_file.id"
        connection.execute("UPDATE sync_progress SET payload=?", (json.dumps(progress),))
        connection.commit()
    state["fail"] = None
    state["requests"].clear()
    await index.refresh()
    assert offsets(state, "artists") == offsets(state, "albums") == []
    assert offsets(state, "songs") == [0, 2, 4, 6]
    assert all(r.url.params["_sort"] == "created_at" for r in state["requests"] if "/api/" in r.url.path)
    assert index.status()["counts"]["songs"] == 6
    assert_integrity(index)


@pytest.mark.parametrize("failure", [429, 502, 503, 504, httpx.ConnectError,
                                     httpx.ReadError, httpx.ReadTimeout, httpx.ConnectTimeout])
@pytest.mark.parametrize("exhausted", [False, True])
async def test_native_page_transient_retry_and_limit(native_library, failure, exhausted):
    state = native_library
    index = state["index"]
    errors = [failure if isinstance(failure, int) else failure("transient") for _ in range(4)]
    state["page_failures"]["songs", "id", 2] = errors if exhausted else errors[:3]
    if exhausted:
        exception = httpx.HTTPStatusError if isinstance(failure, int) else failure
        with pytest.raises(exception):
            await index.refresh()
        cursor = index._database.sync_state()["progress"]["cursor"]
        assert cursor["songs"] == 2
        assert cursor["songs_sort"] == "id"
        assert offsets(state, "songs") == [0, 2, 2, 2, 2]
        assert not index.status()["ready"]
    else:
        await index.refresh()
        assert offsets(state, "songs") == [0, 2, 2, 2, 2, 4, 6]
        assert index.status()["counts"]["songs"] == 6
        assert_integrity(index)
    assert state["delays"] == [1, 2, 4]


async def test_full_id_order_records_maximum_timestamp_across_pages(native_library):
    state = native_library
    index = state["index"]
    # updatedAt deliberately increases across id pages, then decreases again.
    for row, day in zip(state["songs"], (4, 5, 12, 8, 7, 6), strict=True):
        row["updatedAt"] = stamp(day)
    await index.refresh()
    assert index._database.sync_state()["watermarks"]["songs"].startswith("2026-11-12")
    assert index.status()["counts"]["songs"] == 6
    assert_integrity(index)


@pytest.mark.parametrize("status", [400, 401, 404, 405, 422, 500, 501, 503])
async def test_incremental_sort_http_failure_falls_back_only_for_that_kind(native_library, status):
    state = native_library
    index = state["index"]
    await index.refresh()
    state["scan"]["lastScan"] = stamp(11)
    state["sort_status"]["artists", "updated_at"] = status
    state["artists"][0].update(name="新歌手", updatedAt=stamp(11))
    state["requests"].clear()
    await index.refresh()
    artist_sorts = [request.url.params["_sort"] for request in state["requests"]
                    if request.url.path == "/music/api/artist"]
    assert artist_sorts == ["updated_at"] * (4 if status == 503 else 1) + ["id"]
    assert all(request.url.params["_sort"] == "updated_at" for request in state["requests"]
               if request.url.path in {"/music/api/album", "/music/api/song"})
    assert offsets(state, "songs") == [0, 2]
    assert "新歌手" in index.resolve_query("xingeshou", kind="artists")
    assert not any("getArtists" in request.url.path for request in state["requests"])
    assert_integrity(index)


@pytest.mark.parametrize("kind", ["artists", "albums", "songs"])
async def test_unordered_incremental_kind_restarts_by_id(native_library, kind):
    state = native_library
    index = state["index"]
    if kind != "songs":
        state[kind] += [{"id": f"z{i}", "name": f"Entity {i}", "updatedAt": stamp(day)}
                        for i, day in enumerate((6, 5))]
    await index.refresh()
    state["scan"]["lastScan"] = stamp(11)
    state[kind][-1]["updatedAt"] = stamp(11)
    state["unordered_updated"].add(kind)
    state["requests"].clear()
    await index.refresh()
    requests = [request for request in state["requests"]
                if request.url.path == f"/music/api/{kind[:-1]}"]
    assert requests[0].url.params["_sort"] == "updated_at"
    assert requests[1].url.params["_sort"] == "id"
    assert requests[1].url.params["_start"] == "0"
    assert all(request.url.params["_sort"] == "id" for request in requests[1:])
    assert index._database.sync_state()["watermarks"][kind].startswith("2026-11-11")
    assert_integrity(index)


async def test_missing_incremental_timestamp_restarts_only_that_kind_by_id(native_library):
    state = native_library
    index = state["index"]
    await index.refresh()
    state["scan"]["lastScan"] = stamp(11)
    state["artists"][0].pop("updatedAt")
    state["artists"][0]["name"] = "缺失时间戳"
    state["requests"].clear()
    await index.refresh()
    artist_requests = [request for request in state["requests"]
                       if request.url.path == "/music/api/artist"]
    assert [request.url.params["_sort"] for request in artist_requests] == ["updated_at", "id"]
    assert "artists" not in index._database.sync_state()["watermarks"]
    assert "缺失时间戳" in index.resolve_query("queshishijianchuo", kind="artists")
    assert_integrity(index)


async def test_changed_total_resets_only_affected_cursor_before_retry(native_library):
    state = native_library
    index = state["index"]
    state["totals"]["songs", 2] = 7
    with pytest.raises(IndexerError, match="total changed"):
        await index.refresh()
    progress = index._database.sync_state()["progress"]
    assert progress["cursor"]["artists_done"]
    assert progress["cursor"]["albums_done"]
    assert progress["cursor"]["songs_sort"] == "id"
    assert "songs" not in progress["cursor"]
    assert "songs_total" not in progress["cursor"]
    assert "songs" not in progress["high_watermarks"]
    assert index.status()["ready"] is False
    # Committed batches remain readable, but the unsafe offset is never reused.
    state["totals"].clear()
    state["songs"][0]["updatedAt"] = stamp(3)
    state["requests"].clear()
    index.close()
    reopened = SearchIndexer(index.base_url, index.username, index.password,
                             page_size=2, db_path=index._database.path)
    await reopened.refresh()
    assert offsets(state, "artists") == []
    assert offsets(state, "albums") == []
    assert offsets(state, "songs") == [0, 2, 4, 6]
    assert reopened.status()["counts"]["songs"] == 6
    assert_integrity(reopened)


async def test_total_checkpoint_detects_change_after_restart(native_library):
    state = native_library
    index = state["index"]
    state["songs"][0]["updatedAt"] = stamp(20)
    state["fail"] = ("songs", 2)
    with pytest.raises(httpx.HTTPStatusError):
        await index.refresh()
    assert index._database.sync_state()["progress"]["cursor"]["songs_total"] == 6
    index.close()
    reopened = SearchIndexer(index.base_url, index.username, index.password,
                             page_size=2, db_path=index._database.path)
    state["fail"] = None
    # Keep the scan marker unchanged to exercise the saved per-kind total.
    state["songs"].pop(0)
    state["requests"].clear()
    with pytest.raises(IndexerError, match="total changed"):
        await reopened.refresh()
    assert offsets(state, "songs") == [2]
    state["requests"].clear()
    await reopened.refresh()
    assert offsets(state, "songs") == [0, 2, 4]
    assert reopened.status()["counts"]["songs"] == 5
    assert reopened._database.sync_state()["watermarks"]["songs"].startswith("2026-11-08")
    assert reopened.resolve_query("ceshigequ0") == ["ceshigequ0"]
    assert_integrity(reopened)


async def test_unchanged_scan_skips_login_and_pages(native_library):
    state = native_library
    index = state["index"]
    await index.refresh()
    before = index.status()
    state["requests"].clear()
    await index.refresh()
    assert index.status() == before
    assert [request.url.path for request in state["requests"]] == [
        "/music/rest/getScanStatus.view",
    ]


async def test_unchanged_scan_preserves_unmarked_checkpoint_without_resuming(native_library):
    state = native_library
    index = state["index"]
    await index.refresh()
    state.update(scan_available=False, fail=("songs", 2))
    with pytest.raises(httpx.HTTPStatusError):
        await index.refresh()
    before = index._database.sync_state()
    assert before["progress"]["cursor"]["songs"] == 2
    assert before["progress"]["scan"] is None

    state.update(scan_available=True, fail=None)
    state["requests"].clear()
    await index.refresh()
    assert index.status()["sync_status"] == "idle"
    assert index._database.sync_state() == before
    assert [request.url.path for request in state["requests"]] == [
        "/music/rest/getScanStatus.view",
    ]

    force_reconcile(index)
    state["requests"].clear()
    await index.refresh()
    assert offsets(state, "songs") == [0, 2, 4, 6]
    assert index._database.sync_state()["progress"] is None


@pytest.mark.parametrize("field", ["lastScan", "count"])
async def test_either_scan_marker_change_triggers_incremental(native_library, field):
    state = native_library
    index = state["index"]
    await index.refresh()
    if field == "lastScan":
        state["scan"][field] = stamp(11)
    else:
        state["scan"][field] += 1
    state["songs"][-1].update(title="增量修改", updatedAt=stamp(11))
    state["requests"].clear()
    before_full = index._database.sync_state()["last_full_sync"]
    await index.refresh()
    # New record + all equal-watermark rows, stopping at the first older row.
    assert offsets(state, "songs") == [0, 2]
    assert "增量修改" in index.resolve_query("zengliangxiugai")
    assert index.resolve_query("ceshigequ5") == ["ceshigequ5"]
    assert index._database.sync_state()["last_full_sync"] == before_full
    assert index.status()["counts"]["songs"] == 6
    assert_integrity(index)


async def test_periodic_full_reconcile_deletes_stale_and_orphan_entities(native_library):
    state = native_library
    index = state["index"]
    await index.refresh()
    force_reconcile(index)
    state["songs"] = []
    state["albums"] = []
    state["artists"] = []
    # Even unchanged scan markers cannot bypass the full reconciliation timer.
    state["requests"].clear()
    await index.refresh()
    assert offsets(state, "songs") == [0]
    assert index.status()["counts"] == {"songs": 0, "artists": 0, "albums": 0}
    assert index.resolve_query("ceshigequ") == ["ceshigequ"]
    with closing(index._database.connect()) as connection:
        assert connection.execute("SELECT count(*) FROM entities").fetchone() == (0,)
    assert_integrity(index)


async def test_initial_failure_resumes_committed_page_after_restart(native_library):
    state = native_library
    index = state["index"]
    state["fail"] = ("songs", 2)
    with pytest.raises(httpx.HTTPStatusError):
        await index.refresh()
    assert index.status()["ready"] is False
    assert index.status()["last_sync"] is None
    assert index._database.sync_state()["progress"]["cursor"]["songs"] == 2
    with closing(index._database.connect()) as connection:
        assert connection.execute("SELECT count(*) FROM songs").fetchone() == (2,)
    index.close()
    reopened = SearchIndexer(index.base_url, index.username, index.password,
                             page_size=2, db_path=index._database.path)
    state["fail"] = None
    state["requests"].clear()
    await reopened.refresh()
    assert offsets(state, "songs") == [2, 4, 6]
    assert offsets(state, "artists") == []
    assert offsets(state, "albums") == []
    assert reopened.status()["ready"] is True
    assert reopened.status()["counts"]["songs"] == 6
    assert_integrity(reopened)


@pytest.mark.parametrize("existing_index", [False, True])
@pytest.mark.parametrize("sort", ["id", "default"])
async def test_empty_scan_resumes_full_checkpoint_and_finishes_cleanup(
    native_library, monkeypatch, existing_index, sort,
):
    state = native_library
    index = state["index"]
    if existing_index:
        await index.refresh()
        force_reconcile(index)
        state["songs"].pop()
        state["scan"]["count"] = 5
    if sort == "default":
        state["sort_status"]["songs", "id"] = 400
        state["sort_status"]["songs", "created_at"] = 400
    state["page_failures"]["songs", sort, 2] = [401]
    with pytest.raises(httpx.HTTPStatusError):
        await index.refresh()
    progress = index._database.sync_state()["progress"]
    assert progress["cursor"]["songs"] == 2
    index.close()
    reopened = SearchIndexer(index.base_url, index.username, index.password,
                             page_size=2, db_path=index._database.path)
    state["scan"]["lastScan"] = stamp(11)
    original = reopened._scan_status
    calls = 0

    async def scan_status(client):
        nonlocal calls
        calls += 1
        if calls == 2:
            state["scan"]["lastScan"] = stamp(12)
        return await original(client)

    monkeypatch.setattr(reopened, "_scan_status", scan_status)
    state["requests"].clear()
    await reopened.refresh()
    assert offsets(state, "artists") == offsets(state, "albums") == []
    assert offsets(state, "songs") == ([2, 4] if existing_index else [2, 4, 6])
    assert reopened.status()["ready"] is True
    assert reopened.status()["counts"]["songs"] == (5 if existing_index else 6)
    saved = reopened._database.sync_state()
    assert saved["progress"] is None
    assert saved["scan"] == {"lastScan": stamp(12), "count": state["scan"]["count"]}
    if existing_index:
        assert reopened.resolve_query("ceshigequ5") == ["ceshigequ5"]
    with closing(reopened._database.connect()) as connection:
        assert connection.execute("SELECT DISTINCT generation FROM songs").fetchall() == [
            (progress["generations"]["songs"],),
        ]
    assert_integrity(reopened)


async def test_incremental_failure_preserves_success_watermark_and_committed_edits(native_library):
    state = native_library
    index = state["index"]
    await index.refresh()
    before = index._database.sync_state()
    state["scan"]["lastScan"] = stamp(11)
    state["songs"][-1].update(title="已提交修改", updatedAt=stamp(11))
    state["fail"] = ("songs", 2)
    with pytest.raises(httpx.HTTPStatusError):
        await index.refresh()
    after = index._database.sync_state()
    assert after["watermarks"] == before["watermarks"]
    assert after["last_sync"] == before["last_sync"]
    assert index.status()["ready"] is True
    assert "已提交修改" in index.resolve_query("yitijiaoxiugai")
    state["fail"] = None
    state["requests"].clear()
    await index.refresh()
    # The failed incremental request switched only songs to an id traversal;
    # its committed fallback checkpoint survives the retry.
    assert offsets(state, "songs") == [2, 4, 6]
    assert all(request.url.params["_sort"] == "id" for request in state["requests"]
               if "/api/" in request.url.path)
    assert index._database.sync_state()["progress"] is None
    assert_integrity(index)


async def test_cancelled_full_sync_retains_batches_without_deleting_old_data(native_library):
    state = native_library
    index = state["index"]
    await index.refresh()
    force_reconcile(index)
    before = index.status()["last_sync"]
    state["songs"][0].update(title="批次修改", updatedAt=stamp(11))
    state["gate_at"] = ("songs", 2)
    task = asyncio.create_task(index.refresh())
    try:
        await asyncio.wait_for(state["entered"].wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert index.status()["last_sync"] == before
        assert "批次修改" in index.resolve_query("picixiugai")
        assert "测试歌曲5" in index.resolve_query("ceshigequ5")
        assert index._database.sync_state()["progress"]["cursor"]["songs"] == 2
        assert_integrity(index)
    finally:
        state["gate"].set()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("change", ["count", "page_size"])
async def test_unstable_checkpoint_restarts_enumeration(native_library, change):
    state = native_library
    index = state["index"]
    state["fail"] = ("songs", 2)
    with pytest.raises(httpx.HTTPStatusError):
        await index.refresh()
    if change == "count":
        state["scan"]["count"] += 1
    else:
        index.page_size = 3
    state["fail"] = None
    state["requests"].clear()
    await index.refresh()
    assert offsets(state, "songs")[0] == 0
    assert offsets(state, "artists") == [0]
    assert index.status()["counts"]["songs"] == 6
    assert_integrity(index)


@pytest.mark.parametrize("status", [401, 404, 405, 500])
async def test_unavailable_native_login_falls_back_to_subsonic(native_library, status):
    state = native_library
    state["login_status"] = status
    await state["index"].refresh()
    assert state["index"].status()["counts"]["songs"] == 1
    assert "晴天" in state["index"].resolve_query("qingtian")
    assert offsets(state, "songs") == []
    assert any("getArtists" in request.url.path for request in state["requests"])


async def test_missing_scan_extension_forces_full_sync_without_unsafe_resume(native_library):
    state = native_library
    state["scan_available"] = False
    await state["index"].refresh()
    state["requests"].clear()
    await state["index"].refresh()
    assert offsets(state, "songs") == [0, 2, 4, 6]


async def test_active_scan_does_not_mutate_index_or_advance_progress(native_library):
    state = native_library
    await state["index"].refresh()
    before = state["index"]._database.sync_state()
    state["scan"]["scanning"] = True
    with pytest.raises(IndexerError, match="still running"):
        await state["index"].refresh()
    assert state["index"]._database.sync_state() == before


async def test_native_dirty_songs_are_skipped_and_reported_once(native_library, caplog):
    state = native_library
    state["songs"] += [
        {"id": None, "title": "脏记录", "updatedAt": stamp(3)},
        {"id": "bad", "title": " \t", "updatedAt": stamp(3)},
        {"id": " ", "title": "脏记录", "updatedAt": stamp(3)},
    ]
    with caplog.at_level(logging.WARNING, logger="app.indexer"):
        await state["index"].refresh()
    assert state["index"].status()["counts"]["songs"] == 6
    assert caplog.text.count("invalid songs skipped=3") == 1
    assert "脏记录" not in caplog.text
    assert "private-password" not in caplog.text
    assert_integrity(state["index"])


@pytest.mark.parametrize("failure", ["incomplete", "missing_title"])
async def test_subsonic_dirty_records_and_count_drift_do_not_abort(library, tmp_path, failure, caplog):
    index = SearchIndexer("http://navidrome/music", "listener", "secret",
                          db_path=tmp_path / "index.db")
    library["failure"] = failure
    with caplog.at_level(logging.WARNING, logger="app.indexer"):
        await index.refresh()
    assert index.status()["ready"] is True
    assert "invalid songs skipped=" in caplog.text
    if failure == "incomplete":
        assert "count mismatches=" in caplog.text
    assert_integrity(index)


@pytest.mark.parametrize("available_path", [False, True])
async def test_reserved_local_database_falls_back_to_http(native_library, tmp_path, caplog,
                                                        available_path):
    state = native_library
    path = tmp_path / "navidrome.db"
    if available_path:
        path.write_bytes(b"future readonly database")
    state["index"].navidrome_db_path = path
    with caplog.at_level(logging.WARNING, logger="app.indexer"):
        await state["index"].refresh()
    assert state["index"].status()["ready"] is True
    assert "adapter unavailable" in caplog.text
    assert offsets(state, "songs")
    if available_path:
        assert path.read_bytes() == b"future readonly database"


async def test_native_page_delay_applies_between_pages(native_library, monkeypatch):
    state = native_library
    state["index"].page_delay_ms = 7
    delays = []

    async def sleep(delay):
        delays.append(delay)

    monkeypatch.setattr(module.asyncio, "sleep", sleep)
    await state["index"].refresh()
    assert delays == [0.007] * 5  # six native pages, five intervals


async def test_alias_change_skips_sync_and_preserves_both_fts(native_library, tmp_path):
    state = native_library
    path = tmp_path / "aliases.json"
    path.write_text('{"artists":{"周杰倫":["别名一"]}}', encoding="utf-8")
    state["index"].custom_aliases_path = path
    await state["index"].refresh()
    assert "周杰倫" in state["index"].resolve_query("别名一")
    path.write_text('{"artists":{"周杰倫":["别名二"]}}', encoding="utf-8")
    state["requests"].clear()
    await state["index"].refresh()
    assert offsets(state, "songs") == []
    assert state["index"].status()["sync_status"] == "idle"
    assert state["index"].resolve_query("别名一") == ["别名一"]
    assert "周杰倫" in state["index"].resolve_query("别名二")
    assert_integrity(state["index"])


async def test_each_native_write_is_bounded_and_commits_checkpoint(native_library, monkeypatch):
    state = native_library
    state["index"].page_size = 1200
    state["songs"] = [
        {"id": str(i), "title": f"Song {i}", "updatedAt": stamp(8)} for i in range(1201)
    ]
    sizes = []
    original = IndexWriter.add_records

    def record(writer, kind, records):
        if kind == "songs":
            sizes.append(len(records))
        original(writer, kind, records)

    monkeypatch.setattr(IndexWriter, "add_records", record)
    await state["index"].refresh()
    assert sizes == [500, 500, 200, 1]
    assert state["index"].status()["counts"]["songs"] == 1201
    assert_integrity(state["index"])


@pytest.mark.parametrize(("name", "value"), [
    ("SYNC_PAGE_SIZE", "0"), ("SYNC_PAGE_SIZE", "1.5"), ("SYNC_PAGE_SIZE", "-1"),
    ("SYNC_PAGE_DELAY_MS", "-1"), ("SYNC_PAGE_DELAY_MS", "nan"),
    ("FULL_RECONCILE_HOURS", "0"), ("FULL_RECONCILE_HOURS", "nan"),
    ("FULL_RECONCILE_HOURS", "inf"),
])
def test_invalid_sync_configuration_is_rejected(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError):
        Settings.from_env()


def test_sync_configuration_is_wired_to_indexer(monkeypatch):
    for name, value in {
        "SYNC_PAGE_SIZE": "123", "SYNC_PAGE_DELAY_MS": "8", "FULL_RECONCILE_HOURS": "2.5",
        "NAVIDROME_DB_PATH": "/future/navidrome.db",
    }.items():
        monkeypatch.setenv(name, value)
    settings = Settings.from_env()
    captured = []

    def factory(*args, **kwargs):
        captured.append(kwargs)
        return object()

    monkeypatch.setattr("app.proxy.SearchIndexer", factory)
    create_app(settings)
    assert captured[0]["page_size"] == 123
    assert captured[0]["page_delay_ms"] == 8
    assert captured[0]["full_reconcile_hours"] == 2.5
    assert captured[0]["navidrome_db_path"] == "/future/navidrome.db"


@pytest.mark.parametrize("status", [404, 405, 501])
async def test_unavailable_native_metadata_endpoint_also_falls_back(native_library, status):
    state = native_library
    state["native_status"] = status
    await state["index"].refresh()
    assert state["index"].status()["counts"]["songs"] == 1
    assert "晴天" in state["index"].resolve_query("qingtian")
    assert_integrity(state["index"])


@pytest.mark.parametrize("bad_page", ["truncated", "repeated", "unordered"])
async def test_invalid_native_pagination_never_marks_library_complete(native_library, bad_page):
    state = native_library
    state["bad_page"] = bad_page
    with pytest.raises(IndexerError):
        await state["index"].refresh()
    assert state["index"].status()["ready"] is False
    assert state["index"]._database.sync_state()["watermarks"] == {}
    assert_integrity(state["index"])


@pytest.mark.parametrize("existing_index", [False, True])
async def test_count_change_publishes_full_index_and_next_refresh_fills_changes(
    native_library, monkeypatch, existing_index,
):
    state = native_library
    index = state["index"]
    # Committed stale rows can also exist before the first successful traversal.
    writer = IndexWriter(index._database, lambda kind, value: module._variants(value))
    writer.begin()
    writer.add_records("artists", [{"id": "stale", "name": "旧歌手"}])
    writer.add_records("albums", [{"id": "stale", "name": "旧专辑"}])
    writer.add_records("songs", [{"id": "stale", "title": "旧歌曲"}])
    writer.commit_batch()
    if existing_index:
        writer.commit()
        force_reconcile(index)
    writer.close()
    original = index._scan_status
    calls = 0

    async def scan_status(client):
        nonlocal calls
        calls += 1
        if calls == 2:
            state["scan"].update(lastScan=stamp(12), count=7)
            state["songs"].append({"id": "new", "title": "新增歌曲", "updatedAt": stamp(12)})
        return await original(client)

    monkeypatch.setattr(index, "_scan_status", scan_status)
    await index.refresh()
    assert index.status()["ready"] is True
    assert index.status()["sync_status"] == "idle"
    assert index.status()["last_sync"] is not None
    assert index.status()["counts"] == {"songs": 7, "artists": 2, "albums": 2}
    saved = index._database.sync_state()
    assert saved["progress"] is None
    assert saved["scan"] is None
    assert saved["watermarks"]["songs"].startswith("2026-11-08")
    assert "旧歌曲" in index.resolve_query("jiugequ")
    assert index.resolve_query("xinzenggequ") == ["xinzenggequ"]
    assert_integrity(index)

    state["requests"].clear()
    await index.refresh()
    assert offsets(state, "songs") == [0, 2]
    assert all(r.url.params["_sort"] == "updated_at" for r in state["requests"]
               if "/api/" in r.url.path)
    assert "新增歌曲" in index.resolve_query("xinzenggequ")
    assert "旧歌曲" in index.resolve_query("jiugequ")
    assert index.status()["counts"]["songs"] == 8
    assert index._database.sync_state()["last_full_sync"] == saved["last_full_sync"]
    assert index._database.sync_state()["scan"] == {"lastScan": stamp(12), "count": 7}
    assert_integrity(index)

    # Skipping deletion applies to this round only; later reconciliation removes stale rows.
    force_reconcile(index)
    await index.refresh()
    assert index.status()["counts"] == {"songs": 7, "artists": 1, "albums": 1}
    assert index.resolve_query("jiugequ") == ["jiugequ"]
    assert_integrity(index)


async def test_scan_unavailable_at_completion_preserves_checkpoint(native_library, monkeypatch):
    state = native_library
    index = state["index"]
    original = index._scan_status
    calls = 0

    async def scan_status(client):
        nonlocal calls
        calls += 1
        if calls == 2:
            state["scan_available"] = False
        return await original(client)

    monkeypatch.setattr(index, "_scan_status", scan_status)
    with pytest.raises(IndexerError, match="unavailable after synchronization"):
        await index.refresh()
    assert index.status()["ready"] is False
    assert index._database.sync_state()["progress"]["cursor"]["songs_done"]
    assert_integrity(index)


async def test_full_reconcile_can_reset_watermarks_to_older_timestamps(native_library):
    state = native_library
    index = state["index"]
    await index.refresh()
    force_reconcile(index)
    for row in state["songs"]:
        row["updatedAt"] = stamp(2)
    await index.refresh()
    assert index._database.sync_state()["watermarks"]["songs"].startswith("2026-11-02")


async def test_missing_native_timestamps_disable_cutoff_for_that_kind(native_library):
    state = native_library
    index = state["index"]
    for row in state["songs"]:
        row.pop("updatedAt")
    await index.refresh()
    assert "songs" not in index._database.sync_state()["watermarks"]
    state["scan"]["lastScan"] = stamp(11)
    state["requests"].clear()
    await index.refresh()
    assert offsets(state, "songs") == [0, 2, 4, 6]


async def test_changed_source_discards_old_entities_in_safe_batches(native_library):
    state = native_library
    index = state["index"]
    await index.refresh()
    # Keep fixture credentials unchanged but exercise the database source guard.
    index._database.source_key = "different-source-fingerprint"
    state["songs"] = state["songs"][:1]
    await index.refresh()
    assert index.status()["counts"]["songs"] == 1
    assert index.resolve_query("ceshigequ5") == ["ceshigequ5"]
    assert_integrity(index)


async def test_readonly_source_extension_can_use_the_same_batch_writer(native_library):
    state = native_library
    index = state["index"]

    class FutureReadonlySource:
        name = "readonly-test-adapter"

        async def synchronize(self, writer):
            await module._worker(writer.add_records, "songs", [{"id": "local", "title": "本地歌"}])
            writer.progress["cursor"]["position"] = 1
            await module._worker(writer.commit_batch)

    index._source = FutureReadonlySource()
    await index.refresh()
    assert index.status()["counts"]["songs"] == 1
    assert "本地歌" in index.resolve_query("bendige")
    assert all("/api/" not in request.url.path and "/auth/" not in request.url.path
               for request in state["requests"])
    assert_integrity(index)
