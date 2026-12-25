"""网页端 Native API 按 ID 批量回源水合（hydrate）工具。

本地检索只产出候选 ID，真正返回给前端的实体必须携调用者自己的认证头向 Navidrome 拉取，
由上游执行权限裁决。本模块把单批 ID 控制在 64 个和 4 KiB URL 以内，并隔离 cookie jar，
防止多用户共用 httpx 连接池时串用认证 Cookie。
"""

import asyncio
import json
from dataclasses import dataclass

import anyio
import httpx

from app.config import DEFAULT_STRIPPED_AUTH_HEADERS


@dataclass
class NativeHydrateResult:
    status_code: int
    entities: list[dict]
    total_count: int | None
    headers: httpx.Headers
    body: bytes = b""
    selected_ids: tuple[str, ...] = ()
    truncated: bool = False


class BorrowedTransport(httpx.AsyncBaseTransport):
    """借用共享 client 的底层连接池与路由，但不接管连接生命周期，也不共享 cookie jar。"""

    def __init__(self, client):
        self.client = client

    async def handle_async_request(self, request):
        return await self.client._transport_for_url(request.url).handle_async_request(request)

    async def aclose(self):
        pass


def valid_id(value):
    return (isinstance(value, str) and bool(value.strip())
            and not any(ord(char) < 32 or ord(char) == 127 for char in value))


def native_url(base_url, path, params=()):
    return httpx.URL(base_url.rstrip("/") + path).copy_with(
        username=None, password=None, query=str(httpx.QueryParams(params)).encode())


async def wait_for_cleanup(cleanup):
    """在屏蔽取消的作用域里等清理任务跑完，再重新抛出原本的 CancelledError，防连接泄露。"""
    with anyio.CancelScope(shield=True):
        cancelled = None
        try:
            while not cleanup.done():
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError as exc:
                    cancelled = exc
            cleanup.result()
        finally:
            if cancelled is not None:
                raise cancelled


async def close_upstream(upstream):
    await wait_for_cleanup(asyncio.create_task(upstream.aclose()))


class ShieldedCloseStream(httpx.AsyncByteStream):
    """包一层屏蔽取消的 close：HTTPX 读到 EOF 取消时若直接放弃 aclose，连接会从池里漏掉。"""

    def __init__(self, stream):
        self.stream = stream

    def __aiter__(self):
        return aiter(self.stream)

    async def aclose(self):
        await close_upstream(self.stream)


async def native_get(client, *, url, headers, max_response_bytes=2 * 1024 * 1024,
                     strip_auth_headers=DEFAULT_STRIPPED_AUTH_HEADERS, auth_terminal=None):
    """过滤 hop-by-hop 与剥离的代理认证头后发 GET，并在 2 MiB 上限内流式读完响应体。

    遇到 401/403 时把状态、头和已读 body 记进 auth_terminal，方便上层直接透传鉴权失败。
    """
    excluded = {"host", "connection", "keep-alive", "proxy-authenticate",
                "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade"}
    excluded.update(name.lower() for name in strip_auth_headers)
    caller = httpx.Headers(headers)
    for value in caller.get_list("connection"):
        excluded.update(token.strip().lower() for token in value.split(","))
    safe = [(key, value) for key, value in caller.multi_items() if key.lower() not in excluded]
    request = httpx.Request("GET", url, headers=safe)
    if client.is_closed:
        raise RuntimeError("Cannot borrow a closed client")
    isolated = httpx.AsyncClient(transport=BorrowedTransport(client), timeout=client.timeout,
                                 trust_env=False)
    try:
        response = await isolated.send(request, stream=True, auth=None, follow_redirects=False)
        # HTTPX 在流读到 EOF 前会先把 response 标记关闭，套一层屏蔽取消的流保证底层连接能归还
        response.stream = ShieldedCloseStream(response.stream)
        if response.status_code in {401, 403} and auth_terminal is not None:
            auth_terminal.update(status=response.status_code, headers=response.headers, body=b"")
        try:
            data = bytearray()
            async for chunk in response.aiter_bytes():
                if len(data) + len(chunk) > min(2 * 1024 * 1024, max_response_bytes):
                    raise ValueError("Native response exceeds decoded body limit")
                data.extend(chunk)
            if response.status_code in {401, 403} and auth_terminal is not None:
                auth_terminal["body"] = bytes(data)
            return response.status_code, bytes(data), response.headers
        except Exception:
            if response.status_code not in {401, 403}:
                raise
            return response.status_code, b"", response.headers
        finally:
            await close_upstream(response)
    finally:
        await close_upstream(isolated)


async def hydrate_native_by_ids(
    client, *, base_url, entity, candidate_ids, params=(), headers=(),
    max_batch_ids=64, strip_auth_headers=DEFAULT_STRIPPED_AUTH_HEADERS,
    budget=None, max_response_bytes=2 * 1024 * 1024, preserve_order=False,
    auth_terminal=None, complete=True,
) -> NativeHydrateResult:
    """携调用者凭据按候选 ID 列表回源拉取 Native 实体，并严格校验返回的每个对象都在请求集内。

    若候选与请求原 id 过滤器交集为空且召回完整，仍需调一次 /api/keepalive/ 验证调用者会话有效，
    避免把未登录用户的 401 误返回成空数组 200。
    """
    from app.native_search import encode_envelope, parse_envelope

    paths = {"songs": "/api/song", "albums": "/api/album", "artists": "/api/artist"}
    if entity not in paths:
        raise ValueError("Unsupported native entity")
    if type(max_batch_ids) is not int or max_batch_ids <= 0:
        raise ValueError("Invalid batch limit")
    candidates = list(candidate_ids)
    if any(not valid_id(value) for value in candidates):
        raise ValueError("Invalid candidate ID")
    query = list(httpx.QueryParams(params).multi_items())
    direct = [value for key, value in query if key == "id"]
    allowed = direct if any(key == "id" for key, _ in query) else None
    cleaned = []
    for key, value in query:
        if key == "_filters":
            data = parse_envelope(value)
            if "id" in data:
                if allowed is None:
                    allowed = data["id"]
                    allowed = [allowed] if isinstance(allowed, str) else allowed
                data = {name: item for name, item in data.items() if name != "id"}
                value = encode_envelope(data)
        if key not in {"id", "_start", "_end"}:
            cleaned.append((key, value))
    if allowed is not None:
        if not isinstance(allowed, (list, tuple)) or any(not isinstance(v, str) for v in allowed):
            raise ValueError("Invalid ID restriction")
        allowed = set(filter(str.strip, allowed)) or None
    candidates = list(dict.fromkeys(value for value in candidates
                                    if allowed is None or value in allowed))
    selected = []
    for value in candidates:
        trial = [*selected, value]
        query = [*cleaned, *(("id", item) for item in trial),
                 ("_start", "0"), ("_end", str(len(trial)))]
        if len(trial) > min(64, max_batch_ids) or len(str(native_url(
                base_url, paths[entity], query)).encode()) > 4096:
            break
        selected = trial
    if not selected:
        if candidates:
            raise ValueError("No bounded Native window")
        if not complete:
            raise ValueError("Incomplete empty intersection")
        status, body, response_headers = await native_get(
            client, url=native_url(base_url, "/api/keepalive/"), headers=headers,
            strip_auth_headers=strip_auth_headers, max_response_bytes=max_response_bytes,
            auth_terminal=auth_terminal)
        return NativeHydrateResult(status, [], 0 if status == 200 else None,
                                   response_headers, body)
    if budget is not None:
        budget.check_cancelled()
    query = [*cleaned, *(("id", value) for value in selected),
             ("_start", "0"), ("_end", str(len(selected)))]
    status, body, response_headers = await native_get(
        client, url=native_url(base_url, paths[entity], query), headers=headers,
        strip_auth_headers=strip_auth_headers, max_response_bytes=max_response_bytes,
        auth_terminal=auth_terminal)
    if status != 200:
        return NativeHydrateResult(status, [], None, response_headers, body,
                                   tuple(selected), len(selected) < len(candidates))
    items = json.loads(body)
    if not isinstance(items, list):
        raise TypeError("Invalid Native array")
    visible = {}
    for item in items:
        if (not isinstance(item, dict) or not valid_id(item.get("id"))
                or item["id"] not in selected):
            raise ValueError("Invalid Native object")
        identity = item["id"]
        if identity in visible and visible[identity] != item:
            raise ValueError("Conflicting Native objects")
        visible.setdefault(identity, item)
    entities = list(visible.values()) if preserve_order else [
        visible[value] for value in selected if value in visible]
    return NativeHydrateResult(status, entities, len(entities), response_headers, body,
                               tuple(selected), len(selected) < len(candidates))
