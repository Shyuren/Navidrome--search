"""M3 T-09 锁定红灯验收：Subsonic 精确回源与受限读取（app.subsonic_hydrate）。

T-09 契约（设计书 §T-09）::

    Read(kind, id, expected_keys)
    plan(req, scope, candidates, budget) -> tuple[Read, ...]
    verify(read, wire, scope) -> tuple[Verified, ...]
    build_hydrate(transport, *, batch=None, revalidate=None) -> async hydrate(
        req, scope, candidates, deadline) -> Result | Wire | None

- ``transport`` 与 ``app.subsonic_auth.authorize`` 相同：async callable(
  UpstreamRequest) -> Wire。只允许 getSong/getArtist/getAlbum(.view) 按 ID 读取，
  禁止用 search 扩词代替读取。
- ``expected_keys`` 是本条读取必须证明的实体 ID：song/artist 读取为对象自身 ID，
  album 聚合读取为响应该专辑内必须与候选求交的歌曲 ID。
- ``plan`` 每组按 ``offset + count + 2`` 轮转取候选，按 ``(kind, id)`` 请求内去重，
  总读取不超过 ``READ_LIMIT``；同专辑 ≥2 首只发一次 getAlbum.view。
- 并发常量：``SEARCH_CONCURRENCY=4``、``ID_PARALLEL=6``、``ID_GLOBAL=12``、
  ``READ_LIMIT=24``；批 HTTP 并发 1，不展开为 64 个在线独立读。
- 429 不同步重试；超时只输出最早未决项之前连续已定前缀；取消时等待实际 IO
  终止后才在 finally 归还令牌；认证失败或撤销授权丢弃整批，绝不返回此前前缀；
  无跨请求/跨用户共享 Cookie jar、授权、用户态或负缓存。
- 无批接口时显式真子集在召回前回退 search2/3 原请求一次，旧 ``search`` 受控失败；
  禁止按 ID 子集降级出站。

T-09 模块尚未实现，所有 ``app.subsonic_hydrate`` 导入都延迟到测试函数体内，
模块缺失时每个用例以函数体内的 ImportError/AttributeError 清晰变红，收集阶段全绿。
"""

import asyncio
import dataclasses
import inspect
import json
import re
import time
from urllib.parse import urlencode

import pytest

CREDS = (("u", "listener"), ("t", "token"), ("s", "salt"),
         ("p", "enc:value"), ("c", "client"), ("v", "1.16.1"))


# ---------------------------------------------------------------------------
# Frozen-contract helpers (all app imports stay lazy)
# ---------------------------------------------------------------------------

def deadline(seconds=5):
    return time.monotonic() + seconds


def request_for(params, path="/rest/search3"):
    from app.subsonic_codec import parse
    from app.subsonic_contract import Request

    parsed = parse("GET", path, urlencode(list(params)).encode(), (), b"")
    assert isinstance(parsed, Request), parsed
    return parsed


def scope_for(allowed=(1,), target=None, explicit=False):
    from app.subsonic_contract import Meta, Scope

    resolved = tuple(allowed) if target is None else tuple(target)
    return Scope(frozenset(allowed), frozenset(resolved), explicit,
                 Meta(status="ok", version="1.16.1", type="navidrome",
                      server_version="0.64.2", open_subsonic=True))


def candidate(kind, ident, *, album_id=None, library_ids=(1,), rank=0,
              confidence=1.0):
    from app.subsonic_contract import Candidate

    return Candidate(kind, ident, album_id, tuple(library_ids), rank, confidence)


def wire(payload):
    from app.subsonic_contract import Wire

    body = json.dumps({"subsonic-response": payload}).encode()
    return Wire(200, ((b"content-type", b"application/json"),), body)


def song_wire(ident, *, library=1, **fields):
    data = {"id": ident, "title": f"歌曲{ident}", "isDir": False,
            "musicFolderId": library}
    data.update(fields)
    return wire({"status": "ok", "song": data})


def album_wire(album_id, songs, *, library=1, libraries=None):
    libraries = {} if libraries is None else libraries
    rows = [{"id": song, "title": f"歌曲{song}", "albumId": album_id,
             "musicFolderId": libraries.get(song, library), "isDir": False}
            for song in songs]
    return wire({"status": "ok", "album": {
        "id": album_id, "name": f"专辑{album_id}",
        "musicFolderId": library, "song": rows}})


def requested_id(request):
    return dict(request.params).get("id")


def upath(request):
    return request.path


class Transport:
    """async callable(UpstreamRequest) -> Wire，记录调用与在途峰值。"""

    def __init__(self, responder):
        self.responder = responder
        self.calls = []
        self.active = 0
        self.peak = 0
        self.io_finished = 0
        self.cancelled = 0

    async def __call__(self, request):
        self.calls.append(request)
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            result = self.responder(request, len(self.calls))
            if inspect.isawaitable(result):
                result = await result
            if isinstance(result, BaseException):
                raise result
            return result
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.active -= 1
            self.io_finished += 1


def hydrate_service(transport, *, batch=None, revalidate=None):
    """Bind T-09's hydration entry to the fake transport."""
    import app.subsonic_hydrate as module

    factory = getattr(module, "build_hydrate", None)
    assert factory is not None, "T-09 must expose build_hydrate(transport, ...)"
    parameters = inspect.signature(factory).parameters
    kwargs = {}
    if batch is not None:
        assert "batch" in parameters, "build_hydrate must accept batch="
        kwargs["batch"] = batch
    if revalidate is not None:
        assert "revalidate" in parameters, "build_hydrate must accept revalidate="
        kwargs["revalidate"] = revalidate
    return factory(transport, **kwargs)


async def wait_until(predicate, timeout=2):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not predicate():
        if loop.time() > end:
            raise AssertionError("condition was not reached in time")
        await asyncio.sleep(0)


async def song_ids_of(result):
    return tuple(row.id for row in result.groups.get("song", ()))


def result_type():
    from app.subsonic_contract import Result

    return Result


# ---------------------------------------------------------------------------
# 1. Planning: offset+count+2, rotation, dedup, read cap
# ---------------------------------------------------------------------------

async def test_plan_rotates_groups_and_applies_offset_count_plus_two():
    import app.subsonic_hydrate as module

    req = request_for(CREDS + (("query", "晴天"),
                               ("artistOffset", "0"), ("artistCount", "2"),
                               ("albumOffset", "0"), ("albumCount", "2"),
                               ("songOffset", "0"), ("songCount", "2"),
                               ("f", "json")))
    candidates = []
    for index in range(6):
        candidates.extend([candidate("artist", f"ar{index}"),
                           candidate("song", f"s{index}"),
                           candidate("album", f"al{index}")])

    reads = tuple(module.plan(req, scope_for(), candidates, module.READ_LIMIT))

    keys = [(read.kind, read.id) for read in reads]
    assert len(keys) == len(set(keys)), "duplicate (kind, id) read in one request"
    # Round-robin keeps every group represented before a group takes its
    # offset+count+2 = 4 slots.
    assert [kind for kind, _ in keys[:6]] == [
        "artist", "song", "album", "artist", "song", "album"]
    per_kind = {kind: [ident for name, ident in keys if name == kind]
                for kind in ("artist", "album", "song")}
    assert all(len(ids) == 4 for ids in per_kind.values()), per_kind
    assert set(per_kind["artist"]) == {f"ar{i}" for i in range(4)}
    assert set(per_kind["song"]) == {f"s{i}" for i in range(4)}
    assert set(per_kind["album"]) == {f"al{i}" for i in range(4)}


async def test_plan_deduplicates_the_same_kind_and_id():
    import app.subsonic_hydrate as module

    req = request_for(CREDS + (("query", "晴天"), ("artistCount", "0"),
                               ("albumCount", "0"), ("songCount", "5"),
                               ("f", "json")))
    duplicated = [candidate("song", "s1"), candidate("song", "s1"),
                  candidate("song", "s2"), candidate("song", "s2")]

    reads = tuple(module.plan(req, scope_for(), duplicated, module.READ_LIMIT))

    assert [(read.kind, read.id) for read in reads] == [
        ("song", "s1"), ("song", "s2")]


async def test_plan_aggregates_same_album_songs_into_one_album_read():
    import app.subsonic_hydrate as module

    req = request_for(CREDS + (("query", "晴天"), ("artistCount", "0"),
                               ("albumCount", "0"), ("songCount", "10"),
                               ("f", "json")))
    candidates = [candidate("song", "s1", album_id="al1"),
                  candidate("song", "s2", album_id="al1"),
                  candidate("song", "s3", album_id="al1"),
                  candidate("song", "s4"),
                  candidate("artist", "ar1"),
                  candidate("album", "al2")]

    reads = tuple(module.plan(req, scope_for(), candidates, module.READ_LIMIT))
    album_reads = [read for read in reads
                   if read.kind == "album" and read.id == "al1"]

    # ≥2 songs of one album -> single getAlbum.view carrying the candidate song
    # IDs to intersect, never one getSong per song plus an unconstrained album.
    assert len(album_reads) == 1
    assert set(album_reads[0].expected_keys) == {"s1", "s2", "s3"}
    assert not any(read.kind == "song" and read.id in {"s1", "s2", "s3"}
                   for read in reads)
    # Scattered objects keep their own typed read.
    assert any(read.kind == "song" and read.id == "s4" for read in reads)
    assert any(read.kind == "artist" and read.id == "ar1" for read in reads)
    assert any(read.kind == "album" and read.id == "al2" for read in reads)


async def test_plan_rejects_unknown_kind_and_malformed_ids():
    import app.subsonic_hydrate as module

    req = request_for(CREDS + (("query", "晴天"), ("f", "json")))
    for bad in (candidate("playlist", "p1"), candidate("song", ""),
                candidate("song", "s\x00"), candidate("song", 7)):
        with pytest.raises((TypeError, ValueError)):
            module.plan(req, scope_for(), [bad], module.READ_LIMIT)


async def test_plan_caps_total_reads_at_24():
    import app.subsonic_hydrate as module

    req = request_for(CREDS + (("query", "晴天"), ("artistCount", "0"),
                               ("albumCount", "0"), ("songOffset", "5"),
                               ("songCount", "30"), ("f", "json")))
    candidates = [candidate("song", f"s{index}") for index in range(100)]

    reads = tuple(module.plan(req, scope_for(), candidates, module.READ_LIMIT))

    assert module.READ_LIMIT == 24
    assert len(reads) == 24


async def test_declares_search_id_and_read_concurrency_limits():
    import app.subsonic_hydrate as module

    assert module.SEARCH_CONCURRENCY == 4
    assert module.ID_PARALLEL == 6
    assert module.ID_GLOBAL == 12
    assert module.READ_LIMIT == 24


# ---------------------------------------------------------------------------
# 2. Verification: scope proof, album intersection, user state
# ---------------------------------------------------------------------------

async def test_verify_album_aggregation_intersects_candidates_and_drops_smuggled_songs():
    import app.subsonic_hydrate as module

    read = module.Read("album", "al1", ("s1", "s2"))
    upstream = album_wire("al1", ["s1", "s2", "s8", "s9"],
                          library=1, libraries={"s9": 2})

    verified = tuple(module.verify(read, upstream, scope_for(allowed=(1,))))

    # Only candidate IDs that also belong to the requested album and an
    # authorized library survive; extra/out-of-scope songs never leak.
    assert [row.id for row in verified] == ["s1", "s2"]
    assert all(row.kind == "song" for row in verified)
    assert all(dict(row.payload)["albumId"] == "al1" for row in verified)


async def test_verify_never_invents_user_state_when_payload_omits_it():
    import app.subsonic_hydrate as module

    read = module.Read("song", "s1", ("s1",))
    verified = tuple(module.verify(read, song_wire("s1"), scope_for()))

    payload = dict(verified[0].payload)
    for name in ("starred", "userRating", "playCount", "play_count", "rating"):
        assert name not in payload, f"{name} must stay absent, never default to 0"

    # Present user state is passed through verbatim, including a real zero.
    upstream = song_wire("s1", starred="2024-01-02T00:00:00Z",
                         userRating=4, playCount=0)
    payload = dict(next(iter(module.verify(read, upstream, scope_for()))).payload)
    assert payload["starred"] == "2024-01-02T00:00:00Z"
    assert payload["userRating"] == 4
    assert payload["playCount"] == 0


async def test_verify_rejects_wrong_id_and_wrong_payload_type():
    import app.subsonic_hydrate as module

    read = module.Read("song", "s1", ("s1",))
    with pytest.raises((ValueError, TypeError)):
        module.verify(read, song_wire("s2"), scope_for())
    with pytest.raises((ValueError, TypeError)):
        module.verify(read, wire({"status": "ok", "song": ["s1"]}), scope_for())
    with pytest.raises((ValueError, TypeError)):
        module.verify(module.Read("song", "s1", ("s1",)),
                      wire({"status": "failed", "error": {"code": 10}}),
                      scope_for())


# ---------------------------------------------------------------------------
# 3. Hydration: typed reads only, bounded concurrency
# ---------------------------------------------------------------------------

async def test_hydrate_reads_by_id_only_and_never_uses_search_expansion():
    transport = Transport(
        lambda request, _count: song_wire(requested_id(request)))
    candidates = [candidate("song", f"s{index}") for index in range(3)]

    result = await hydrate_service(transport)(
        request_for(CREDS + (("query", "晴天"), ("songCount", "5"), ("f", "json"))),
        scope_for(), candidates, deadline())

    assert isinstance(result, result_type())
    assert await song_ids_of(result) == ("s0", "s1", "s2")
    paths = [upath(call) for call in transport.calls]
    assert paths, "hydration must issue typed reads"
    assert all(re.fullmatch(r"/rest/getSong(?:\.view)?", path) for path in paths)
    assert not any("search" in path for path in paths)


async def test_hydrate_limits_per_request_parallelism_to_six():
    import app.subsonic_hydrate as module

    gate = asyncio.Event()
    started = asyncio.Event()

    async def responder(request, _count):
        started.set()
        await gate.wait()
        return song_wire(requested_id(request))

    transport = Transport(responder)
    candidates = [candidate("song", f"s{index}") for index in range(12)]
    service = hydrate_service(transport)
    req = request_for(CREDS + (("query", "晴天"), ("songCount", "20"),
                               ("f", "json")))

    task = asyncio.create_task(service(req, scope_for(), candidates, deadline()))
    await asyncio.wait_for(started.wait(), 1)
    await wait_until(lambda: transport.active == module.ID_PARALLEL)
    await asyncio.sleep(0)
    assert transport.active == 6

    gate.set()
    result = await asyncio.wait_for(task, 2)

    assert transport.peak == 6
    assert len(await song_ids_of(result)) == 12


async def test_hydrate_global_parallelism_across_requests_is_twelve():
    import app.subsonic_hydrate as module

    gate = asyncio.Event()
    started = asyncio.Event()

    async def responder(request, _count):
        started.set()
        await gate.wait()
        return song_wire(requested_id(request))

    transport = Transport(responder)
    req = request_for(CREDS + (("query", "晴天"), ("songCount", "20"),
                               ("f", "json")))
    services = [hydrate_service(transport) for _ in range(3)]
    candidates = [candidate("song", f"s{index}") for index in range(10)]

    tasks = [asyncio.create_task(service(req, scope_for(), candidates,
                                         deadline()))
             for service in services]
    await asyncio.wait_for(started.wait(), 1)
    await wait_until(lambda: transport.active == module.ID_GLOBAL)
    await asyncio.sleep(0)
    assert transport.active == 12
    assert transport.peak == 12

    gate.set()
    await asyncio.wait_for(asyncio.gather(*tasks), 2)
    assert transport.peak == 12


# ---------------------------------------------------------------------------
# 4. Failure handling: 429, cancellation, timeout prefix
# ---------------------------------------------------------------------------

async def test_hydrate_does_not_retry_429_and_fails_safely():
    counts = {}

    def responder(request, _count):
        ident = requested_id(request)
        counts[ident] = counts.get(ident, 0) + 1
        return wire({"status": "failed", "error": {"code": 0,
                                                   "message": "rate limited"}})

    transport = Transport(responder)
    candidates = [candidate("song", f"s{index}") for index in range(3)]

    result = await hydrate_service(transport)(
        request_for(CREDS + (("query", "晴天"), ("songCount", "5"), ("f", "json"))),
        scope_for(), candidates, deadline())

    assert set(counts.values()) == {1}, "429 must never be retried in-request"
    if isinstance(result, result_type()):
        assert result.complete is False
        assert not any(result.groups.values())
    else:
        assert b'"failed"' in result.body or b'status="failed"' in result.body


async def test_cancellation_waits_for_io_and_releases_all_tokens():
    import app.subsonic_hydrate as module

    gate = asyncio.Event()
    started = asyncio.Event()
    stats = {"finished": 0}

    async def responder(request, _count):
        started.set()
        try:
            await gate.wait()
        finally:
            stats["finished"] += 1
        return song_wire(requested_id(request))

    transport = Transport(responder)
    candidates = [candidate("song", f"s{index}") for index in range(12)]
    req = request_for(CREDS + (("query", "晴天"), ("songCount", "20"),
                               ("f", "json")))
    service = hydrate_service(transport)

    task = asyncio.create_task(service(req, scope_for(), candidates, deadline()))
    await asyncio.wait_for(started.wait(), 1)
    await wait_until(lambda: transport.active == module.ID_PARALLEL)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    # No background thread may hold a connection while the request returns.
    assert transport.active == 0
    assert stats["finished"] == transport.io_finished
    assert transport.cancelled >= 1

    # Every token is back: a fresh request can again reach the full 6.
    gate2 = asyncio.Event()
    started2 = asyncio.Event()

    async def responder2(request, _count):
        started2.set()
        await gate2.wait()
        return song_wire(requested_id(request))

    transport2 = Transport(responder2)
    fresh = hydrate_service(transport2)
    fresh_task = asyncio.create_task(
        fresh(req, scope_for(), candidates, deadline()))
    await asyncio.wait_for(started2.wait(), 1)
    await wait_until(lambda: transport2.active == module.ID_PARALLEL)
    assert transport2.active == 6
    gate2.set()
    await asyncio.wait_for(fresh_task, 2)


async def test_timeout_returns_only_the_contiguous_decided_prefix():
    async def responder(request, _count):
        ident = requested_id(request)
        if ident == "s2":
            await asyncio.sleep(30)
        return song_wire(ident)

    transport = Transport(responder)
    candidates = [candidate("song", "s1"), candidate("song", "s2"),
                  candidate("song", "s3")]

    result = await hydrate_service(transport)(
        request_for(CREDS + (("query", "晴天"), ("songCount", "5"), ("f", "json"))),
        scope_for(), candidates, deadline(0.25))

    assert isinstance(result, result_type())
    assert result.complete is False
    # s2 is undecided, so the later s3 must not jump the hole and fill the page.
    assert await song_ids_of(result) == ("s1",)


async def test_timeout_without_a_decided_prefix_returns_a_safe_failure():
    async def responder(request, _count):
        await asyncio.sleep(30)
        return song_wire(requested_id(request))

    transport = Transport(responder)
    candidates = [candidate("song", "s1"), candidate("song", "s2")]

    result = await hydrate_service(transport)(
        request_for(CREDS + (("query", "晴天"), ("songCount", "5"), ("f", "json"))),
        scope_for(), candidates, deadline(0.2))

    if isinstance(result, result_type()):
        assert result.complete is False
        assert not any(result.groups.values())
    else:
        assert b'"failed"' in result.body or b'status="failed"' in result.body


# ---------------------------------------------------------------------------
# 5. Scope fallback, revocation and cross-user isolation
# ---------------------------------------------------------------------------

async def test_explicit_true_subset_without_batch_falls_back_and_old_search_fails():
    from app.config import Settings
    from app.subsonic_contract import Bypass, Services, Wire
    from app.subsonic_search import dispatch

    transport = Transport(lambda request, _count: pytest.fail(
        "explicit scope without a batch interface must not read IDs"))
    service = hydrate_service(transport)
    subset = scope_for(allowed=(1, 2), target=(1,), explicit=True)
    candidates = (candidate("song", "s1"),)

    async def recall(_req, _scope, _deadline):
        return candidates

    services = Services(recall=recall, hydrate=service,
                        settings=Settings(subsonic_search_mode="ids"))

    req3 = dataclasses.replace(request_for(
        CREDS + (("query", "晴天"), ("songCount", "5"), ("f", "json")),
        "/rest/search3"), scope=subset)
    result = await dispatch(req3, services, deadline())

    # search2/3 fall back to the original request exactly once (Bypass); no
    # stock per-ID subset enhancement leaves the process.
    assert isinstance(result, Bypass)
    assert transport.calls == []

    req_old = dataclasses.replace(request_for(
        CREDS + (("query", "晴天"), ("f", "json")), "/rest/search"),
        scope=subset)
    wire_result = await dispatch(req_old, services, deadline())

    assert isinstance(wire_result, Wire)
    assert (b'"failed"' in wire_result.body
            or b'status="failed"' in wire_result.body)
    assert transport.calls == []


async def test_auth_failure_mid_batch_discards_the_entire_prefix():
    def responder(request, _count):
        ident = requested_id(request)
        if ident == "s2":
            return wire({"status": "failed",
                         "error": {"code": 40, "message": "denied"}})
        return song_wire(ident)

    transport = Transport(responder)
    candidates = [candidate("song", "s1"), candidate("song", "s2"),
                  candidate("song", "s3")]

    result = await hydrate_service(transport)(
        request_for(CREDS + (("query", "晴天"), ("songCount", "5"), ("f", "json"))),
        scope_for(), candidates, deadline())

    # s1 was readable, but an authentication failure invalidates the batch:
    # the previous prefix must never be returned.
    if isinstance(result, result_type()):
        assert result.complete is False
        assert not any(result.groups.values())
    else:
        assert (b'"failed"' in result.body or b'status="failed"' in result.body)


async def test_revocation_between_waves_discards_the_whole_batch():
    checks = {"count": 0}

    def revalidate():
        checks["count"] += 1
        return checks["count"] < 2

    transport = Transport(lambda request, _count: song_wire(requested_id(request)))
    candidates = [candidate("song", f"s{index}") for index in range(4)]

    service = hydrate_service(transport, revalidate=revalidate)
    result = await service(
        request_for(CREDS + (("query", "晴天"), ("songCount", "10"), ("f", "json"))),
        scope_for(), candidates, deadline())

    assert checks["count"] >= 2, "scope must be re-checked between waves"
    if isinstance(result, result_type()):
        assert result.complete is False
        assert not any(result.groups.values())
    else:
        assert (b'"failed"' in result.body or b'status="failed"' in result.body)


async def test_cross_user_reads_never_share_credentials_or_a_cookie_jar():
    seen = {}

    def responder(request, _count):
        params = dict(request.params)
        seen[params["id"]] = params
        for key, _value in request.headers:
            name = key.lower() if isinstance(key, bytes) else key.lower().encode()
            assert name != b"cookie", "hydration must not share a cookie jar"
        return song_wire(params["id"], playCount=0)

    transport = Transport(responder)
    service = hydrate_service(transport)
    alice = request_for((("u", "alice"), ("t", "ta"), ("s", "sa"),
                         ("p", "enc:a"), ("c", "client"), ("v", "1.16.1"),
                         ("query", "晴天"), ("songCount", "5"), ("f", "json")))
    bob = request_for((("u", "bob"), ("t", "tb"), ("s", "sb"),
                       ("p", "enc:b"), ("c", "client"), ("v", "1.16.1"),
                       ("query", "晴天"), ("songCount", "5"), ("f", "json")))

    await asyncio.gather(
        service(alice, scope_for(), [candidate("song", "a1")], deadline()),
        service(bob, scope_for(), [candidate("song", "b1")], deadline()))

    assert seen["a1"].get("u") == "alice"
    assert seen["b1"].get("u") == "bob"
