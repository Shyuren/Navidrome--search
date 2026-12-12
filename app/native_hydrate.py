"""One bounded caller-authorized Native batch, with no shared cookie state."""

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
    """Borrow routing and connections, never their ownership or cookie jar."""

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
    """Finish cleanup before propagating task or ASGI cancellation."""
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
    """Keep the transport close running even when HTTPX's reader is cancelled."""

    def __init__(self, stream):
        self.stream = stream

    def __aiter__(self):
        return aiter(self.stream)

    async def aclose(self):
        await close_upstream(self.stream)


async def native_get(client, *, url, headers, max_response_bytes=2 * 1024 * 1024,
                     strip_auth_headers=DEFAULT_STRIPPED_AUTH_HEADERS, auth_terminal=None):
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
        # HTTPX marks the response closed before awaiting the stream at EOF.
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
