"""M3 T-09 锁定红灯验收：受限私网批接口（app.subsonic_batch）。

T-09 契约（设计书 §T-09）::

    BATCH_PATH = "/internal/v1/subsonic/resolve"
    MAX_IDS = 64
    MAX_BODY = 64 * 1024
    BatchError(status, message)
    BatchRequest(shape, music_folder_ids, song_ids, album_ids, artist_ids)
    encode_request(request, *, credentials=()) -> bytes
    parse_request(body, headers) -> BatchRequest
    validate_origin(origin) -> str
    validate_response(request, wire) -> tuple[Verified, ...]
    BatchClient(transport, *, origin, client_cert, ca_bundle, enabled=True)
        async resolve(request) -> tuple[Verified, ...]

- 开关 ``SUBSONIC_BATCH_ENABLED`` 默认 false；BATCH_ORIGIN 固定受信私网 HTTPS，
  同实例 mTLS 双端证书（客户端证书 + CA 都要有）并拒绝重定向。
- 约定 ``POST /internal/v1/subsonic/resolve``，Content-Type
  ``application/x-www-form-urlencoded``，认证与 c/v/f 走原中间件，重复
  ``musicFolderId`` 指定有效目标，重复 songId/albumId/artistId 与
  ``shape=search|search2|search3``。
- 总 ID 原始计数 1–64（64 过、65 拒），正文 ≤64 KiB；禁止 query、任意筛选、
  外置身份头、重复冲突和额外键；缺失与无权对象一律省略，客户端越集整包拒绝。
- 响应 JSON/XML 以同名重复元素表达多值；批 HTTP 并发 1，不展开为在线独立读。
- 超时、版本不匹配或任何失败都不执行子集降级 stock 增强。

T-09 模块尚未实现，所有 ``app.subsonic_batch`` 导入都延迟到测试函数体内，
模块缺失时每个用例以函数体内的 ImportError/AttributeError 清晰变红，收集阶段全绿。
"""

import asyncio
import json

import pytest

CREDS = (("u", "listener"), ("t", "token"), ("s", "salt"),
         ("p", "enc:value"), ("c", "client"), ("v", "1.16.1"))
FORM_HEADERS = ((b"content-type", b"application/x-www-form-urlencoded"),)
NAMESPACE = "http://subsonic.org/restapi"
PRIVATE_ORIGIN = "https://10.1.2.3:8443"


# ---------------------------------------------------------------------------
# Helpers (app imports stay lazy)
# ---------------------------------------------------------------------------

def batch_module():
    import app.subsonic_batch as module

    return module


def make_request(module, **overrides):
    values = {"shape": "search3", "music_folder_ids": (1,),
              "song_ids": ("s1", "s2"), "album_ids": (), "artist_ids": ()}
    values.update(overrides)
    return module.BatchRequest(**values)


def form_pairs(body):
    from urllib.parse import parse_qsl

    return parse_qsl(body.decode(), keep_blank_values=True)


def json_resolve(*, songs=(), albums=(), artists=(), folders=(1,)):
    resolve = {
        "musicFolderId": list(folders),
        "artist": [{"id": ident, "name": f"A{ident}"} for ident in artists],
        "album": [{"id": ident, "name": f"AL{ident}"} for ident in albums],
        "song": [{"id": ident, "title": f"S{ident}"} for ident in songs],
    }
    from app.subsonic_contract import Wire

    body = json.dumps({"subsonic-response": {"status": "ok",
                                             "version": "1.16.1",
                                             "resolve": resolve}}).encode()
    return Wire(200, ((b"content-type", b"application/json"),), body)


def xml_resolve(*, songs=(), albums=(), artists=(), folders=(1,)):
    folders_xml = "".join(f"<musicFolderId>{value}</musicFolderId>"
                          for value in folders)
    artists_xml = "".join(f'<artist id="{ident}" name="A{ident}"/>'
                          for ident in artists)
    albums_xml = "".join(f'<album id="{ident}" name="AL{ident}"/>'
                         for ident in albums)
    # Repeating the same element name is the wire form for multiple values.
    songs_xml = "".join(f'<song id="{ident}" title="S{ident}"/>'
                        for ident in songs)
    body = (f'<subsonic-response xmlns="{NAMESPACE}" status="ok" '
            f'version="1.16.1"><resolve>{folders_xml}{artists_xml}'
            f'{albums_xml}{songs_xml}</resolve></subsonic-response>').encode()
    from app.subsonic_contract import Wire

    return Wire(200, ((b"content-type", b"application/xml"),), body)


def row_kind(row):
    return row["kind"] if isinstance(row, dict) else row.kind


def row_id(row):
    return row["id"] if isinstance(row, dict) else row.id


def pairs_of(rows):
    return {(row_kind(row), row_id(row)) for row in rows}


class Transport:
    """async callable(UpstreamRequest) -> Wire，记录批 HTTP 调用。"""

    def __init__(self, responder):
        self.responder = responder
        self.calls = []
        self.active = 0
        self.peak = 0

    async def __call__(self, request):
        self.calls.append(request)
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            result = self.responder(request, len(self.calls))
            if asyncio.iscoroutine(result):
                result = await result
            if isinstance(result, BaseException):
                raise result
            return result
        finally:
            self.active -= 1


def make_client(module, transport, *, enabled=True, **overrides):
    values = {"origin": PRIVATE_ORIGIN, "client_cert": "client.pem",
              "ca_bundle": "ca.pem", "enabled": enabled}
    values.update(overrides)
    return module.BatchClient(transport, **values)


async def wait_until(predicate, timeout=2):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not predicate():
        if loop.time() > end:
            raise AssertionError("condition was not reached in time")
        await asyncio.sleep(0)


# ---------------------------------------------------------------------------
# 1. Switch and route surface
# ---------------------------------------------------------------------------

async def test_batch_is_disabled_by_default_and_has_no_public_route(monkeypatch):
    from app.config import Settings

    module = batch_module()
    assert Settings().subsonic_batch_enabled is False
    monkeypatch.setenv("SUBSONIC_BATCH_ENABLED", "true")
    assert Settings.from_env().subsonic_batch_enabled is True

    assert module.BATCH_PATH == "/internal/v1/subsonic/resolve"
    assert module.BATCH_PATH.startswith("/internal/")
    assert not module.BATCH_PATH.startswith("/rest/")
    assert module.MAX_IDS == 64
    assert module.MAX_BODY == 64 * 1024


# ---------------------------------------------------------------------------
# 2. Private origin and mutual TLS
# ---------------------------------------------------------------------------

async def test_origin_must_be_private_https_and_tls_must_be_mutual():
    module = batch_module()
    assert module.validate_origin(PRIVATE_ORIGIN) == PRIVATE_ORIGIN
    assert module.validate_origin("https://192.168.1.9") == "https://192.168.1.9"
    assert module.validate_origin("https://127.0.0.1:9443") == "https://127.0.0.1:9443"

    for bad in ("https://api.example.com", "http://10.1.2.3:8443",
                "https://10.1.2.3:8443/path", "https://10.1.2.3:8443?x=1",
                "https://user@10.1.2.3:8443"):
        with pytest.raises(module.BatchError) as info:
            module.validate_origin(bad)
        assert info.value.status == 400, bad

    transport = Transport(lambda request, _count: json_resolve())
    client = make_client(module, transport)
    assert client.follow_redirects is False
    assert client.trust_env is False

    with pytest.raises(module.BatchError):
        make_client(module, transport, client_cert=None)
    with pytest.raises(module.BatchError):
        make_client(module, transport, ca_bundle=None)


# ---------------------------------------------------------------------------
# 3. Form contract and request bounds
# ---------------------------------------------------------------------------

async def test_resolve_form_contract_uses_repeated_ids_and_caller_auth():
    module = batch_module()
    request = make_request(module, music_folder_ids=(1, 2),
                           song_ids=("s1", "s2"), album_ids=("al1",),
                           artist_ids=("ar1",))

    body = module.encode_request(request, credentials=CREDS)
    pairs = form_pairs(body)

    assert [value for key, value in pairs if key == "musicFolderId"] == ["1", "2"]
    assert [value for key, value in pairs if key == "songId"] == ["s1", "s2"]
    assert [value for key, value in pairs if key == "albumId"] == ["al1"]
    assert [value for key, value in pairs if key == "artistId"] == ["ar1"]
    assert ("shape", "search3") in pairs
    for key, value in CREDS:
        assert (key, value) in pairs
    assert not any(key == "query" for key, _value in pairs)

    assert module.parse_request(body, FORM_HEADERS) == request


async def test_request_bounds_accept_64_ids_and_reject_65_or_oversized_body():
    module = batch_module()
    ids64 = tuple(f"s{index}" for index in range(64))
    accepted = make_request(module, song_ids=ids64)
    body = module.encode_request(accepted, credentials=CREDS)
    assert module.parse_request(body, FORM_HEADERS).song_ids == ids64

    ids65 = tuple(f"s{index}" for index in range(65))
    rejected = make_request(module, song_ids=ids65)
    with pytest.raises(module.BatchError) as info:
        module.parse_request(module.encode_request(rejected, credentials=CREDS),
                             FORM_HEADERS)
    assert info.value.status == 400

    oversized = b"songId=" + b"x" * (64 * 1024)
    with pytest.raises(module.BatchError) as info:
        module.parse_request(oversized, FORM_HEADERS)
    assert info.value.status == 413


@pytest.mark.parametrize("extra", [b"query=x", b"foo=bar", b"title=x",
                                   b"id=s1"])
async def test_request_rejects_query_filters_and_extra_keys(extra):
    module = batch_module()
    body = module.encode_request(make_request(module), credentials=CREDS)
    with pytest.raises(module.BatchError) as info:
        module.parse_request(body + b"&" + extra, FORM_HEADERS)
    assert info.value.status == 400


async def test_request_rejects_external_identity_headers_and_bad_shape():
    module = batch_module()
    body = module.encode_request(make_request(module), credentials=CREDS)
    for header in (b"remote-user", b"x-forwarded-user", b"x-auth-request-user"):
        with pytest.raises(module.BatchError) as info:
            module.parse_request(body, FORM_HEADERS + ((header, b"admin"),))
        assert info.value.status == 400

    bad_shape = module.encode_request(make_request(module, shape="search4"),
                                      credentials=CREDS)
    with pytest.raises(module.BatchError) as info:
        module.parse_request(bad_shape, FORM_HEADERS)
    assert info.value.status == 400


# ---------------------------------------------------------------------------
# 4. Response validation: JSON/XML repeats, no over-set, omissions allowed
# ---------------------------------------------------------------------------

async def test_response_validation_rejects_client_over_set_instead_of_subsetting():
    module = batch_module()
    request = make_request(module, song_ids=("s1", "s2"))

    with pytest.raises(module.BatchError):
        module.validate_response(request, json_resolve(songs=("s1", "s2", "s3")))
    with pytest.raises(module.BatchError):
        module.validate_response(request, xml_resolve(songs=("s1", "s2", "s3")))

    # Missing/unauthorized objects are omitted, not an error.
    rows = module.validate_response(request, json_resolve(songs=("s1",)))
    assert pairs_of(rows) == {("song", "s1")}


async def test_response_parses_json_and_xml_repeated_same_name_elements():
    module = batch_module()
    request = make_request(module, song_ids=("s1", "s2"),
                           album_ids=("al1",), artist_ids=("ar1",))
    expected = {("song", "s1"), ("song", "s2"),
                ("album", "al1"), ("artist", "ar1")}

    assert pairs_of(module.validate_response(
        request, json_resolve(songs=("s1", "s2"), albums=("al1",),
                              artists=("ar1",)))) == expected
    assert pairs_of(module.validate_response(
        request, xml_resolve(songs=("s1", "s2"), albums=("al1",),
                             artists=("ar1",)))) == expected


# ---------------------------------------------------------------------------
# 5. Transport policy: disabled, redirects, failures, concurrency 1
# ---------------------------------------------------------------------------

async def test_disabled_client_never_touches_the_batch_transport():
    module = batch_module()
    transport = Transport(lambda request, _count: json_resolve())
    client = make_client(module, transport, enabled=False)

    with pytest.raises(module.BatchError):
        await client.resolve(make_request(module))
    assert transport.calls == []


async def test_redirects_are_rejected_and_never_followed():
    module = batch_module()

    async def transport(request, _count):
        from app.subsonic_contract import Wire

        return Wire(302, ((b"location", b"https://evil.example/"),), b"")

    client = make_client(module, Transport(transport))
    with pytest.raises(module.BatchError) as info:
        await client.resolve(make_request(module))
    assert info.value.status in {400, 502}


async def test_batch_failure_never_degrades_to_stock_subset_enhancement():
    module = batch_module()
    calls = []

    async def broken(request, _count):
        calls.append(request)
        raise TimeoutError("batch upstream timed out")

    client = make_client(module, Transport(broken))
    with pytest.raises((module.BatchError, TimeoutError)):
        await client.resolve(make_request(module))

    assert len(calls) == 1
    # One internal POST only: no per-ID stock reads and no public /rest route.
    assert not any("/rest/" in request.path for request in calls)


async def test_batch_http_concurrency_is_one():
    module = batch_module()
    gate = asyncio.Event()
    started = asyncio.Event()
    state = {"active": 0, "peak": 0}

    async def responder(request, _count):
        state["active"] += 1
        state["peak"] = max(state["peak"], state["active"])
        started.set()
        try:
            await gate.wait()
            return json_resolve(songs=("s1",))
        finally:
            state["active"] -= 1

    client = make_client(module, Transport(responder))
    request = make_request(module, song_ids=("s1",))

    first = asyncio.create_task(client.resolve(request))
    second = asyncio.create_task(client.resolve(request))
    await asyncio.wait_for(started.wait(), 1)
    await asyncio.sleep(0.02)
    assert state["peak"] == 1
    assert state["active"] == 1

    gate.set()
    await asyncio.wait_for(asyncio.gather(first, second), 2)
    assert state["peak"] == 1


# ---------------------------------------------------------------------------
# 6. Runbook
# ---------------------------------------------------------------------------

def test_private_batch_runbook_exists_with_required_sections():
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "docs" / "m3-private-batch.md"
    assert path.is_file(), "docs/m3-private-batch.md is part of T-09 delivery"
    text = path.read_text(encoding="utf-8").casefold()
    for needle in ("/internal/v1/subsonic/resolve", "mtls", "transaction",
                   "rotation", "contract test"):
        assert needle in text, needle


def test_batch_preserves_caller_play_count_and_strips_unscoped_counts():
    from app import subsonic_hydrate as hydrate
    from app.subsonic_contract import Meta, Scope, Wire

    module = batch_module()
    request = make_request(module, song_ids=("s1",), album_ids=("al1",),
                           artist_ids=("ar1",))
    scope = Scope(frozenset({1}), frozenset({1}), False, Meta())
    counts = {"albumCount": 12, "songCount": 34, "totalCount": 56,
              "childCount": 78, "totalTracks": 90}
    for play_count in (7, 0, None):
        payloads = {kind: {"id": ident, "title" if kind == "song" else "name": ident,
                           **counts}
                    for kind, ident in (("song", "s1"), ("album", "al1"),
                                        ("artist", "ar1"))}
        if play_count is not None:
            for payload in payloads.values():
                payload["playCount"] = play_count
        data = {"musicFolderId": [1], **{k: [v] for k, v in payloads.items()}}
        body = json.dumps({"subsonic-response": {"status": "ok", "version": "1.16.1",
                                                "resolve": data}}).encode()
        elements = "".join("<" + kind + " " + " ".join(
            f'{key}="{value}"' for key, value in payload.items()) + "/>"
            for kind, payload in payloads.items())
        xml = (f'<subsonic-response status="ok" version="1.16.1"><resolve>'
               f'<musicFolderId>1</musicFolderId>{elements}</resolve></subsonic-response>')
        for wire in (Wire(200, (), body), Wire(200, (), xml.encode())):
            for row in module.validate_response(request, wire):
                assert not set(counts) & set(row.payload)
                if play_count is None:
                    assert "playCount" not in row.payload
                else:
                    assert str(row.payload["playCount"]) == str(play_count)
        for kind, payload in payloads.items():
            root = {"status": "ok", "version": "1.16.1", kind: payload}
            row, = hydrate.verify(hydrate.Read(kind, payload["id"], (payload["id"],)),
                                  Wire(200, (), json.dumps(
                                      {"subsonic-response": root}).encode()), scope)
            assert not set(counts) & set(row.payload)
            assert ("playCount" in row.payload) == (play_count is not None)
            if play_count is not None:
                assert row.payload["playCount"] == play_count
