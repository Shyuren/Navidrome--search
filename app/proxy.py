"""Streaming reverse proxy and authenticated search expansion.

Only search responses are buffered. Every expanded query is sent with the
caller's credentials, so the index never supplies records to the caller.
"""

import asyncio
import copy
import importlib
import json
import logging
import re
import time
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from dataclasses import replace as dataclass_replace
from urllib.parse import parse_qsl, unquote_plus, urlencode
from xml.etree import ElementTree as ET

import anyio
import httpx
from defusedxml.common import DefusedXmlException
from defusedxml.ElementTree import fromstring as safe_xml
from fastapi import FastAPI, Request
from starlette.requests import ClientDisconnect
from starlette.responses import Response, StreamingResponse

from app.access_log import install_log_redaction
from app.ai_aliases import AIAliases
from app.catalog_models import SearchRequest
from app.config import Settings
from app.indexer import SearchIndexer, set_default_indexer, strip_query_quotes
from app.native_hydrate import (
    BorrowedTransport,
    ShieldedCloseStream,
    close_upstream,
    hydrate_native_by_ids,
    native_get,
    native_url,
    wait_for_cleanup,
)
from app.native_search import ordered_entities, parse_envelope, parse_search
from app.query_work import QueryBudget, query_deadline, query_worker
from app.search_backend import create_search_backend
from app.subsonic_auth import authorize as authorize_subsonic
from app.subsonic_codec import DecodeBudget, decode_budget, read_frame
from app.subsonic_codec import fail as fail_subsonic
from app.subsonic_codec import parse as parse_subsonic
from app.subsonic_contract import Error as SubsonicError
from app.subsonic_contract import Request as SubsonicRequest
from app.subsonic_contract import Wire as SubsonicWire
from app.subsonic_search import dispatch as dispatch_subsonic

log = logging.getLogger(__name__)
HOP_HEADERS = {
    b"connection", b"keep-alive", b"proxy-authenticate", b"proxy-authorization",
    b"te", b"trailer", b"transfer-encoding", b"upgrade",
}
ENTITY_HEADERS = {b"content-length", b"content-encoding", b"etag", b"content-md5", b"digest"}
SUBSONIC_GROUPS = ("artist", "album", "song")
RESULT_KEYS = ("searchResult", "searchResult2", "searchResult3")
NATIVE_PATHS = {"/api/song": "songs", "/api/artist": "artists", "/api/album": "albums"}
SEARCH_PATHS = {
    f"/rest/{name}{suffix}"
    for name in ("search", "search2", "search3")
    for suffix in ("", ".view")
} | NATIVE_PATHS.keys()
MAX_SEARCH_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_SEARCH_BYTES = MAX_SEARCH_RESPONSE_BYTES
MAX_QUERY_LENGTH = 256
MAX_FORM_BYTES = 64 * 1024
_native_state = ContextVar("m3_native_state", default=None)


# 过滤 HTTP 逐跳头与 Connection 动态声明头；改写响应体时同步去掉旧长度和校验头防截断
def clean_headers(headers, *, changed=False, request=False):
    """Preserve repeated headers, stripping hop-by-hop and Connection tokens."""
    excluded = HOP_HEADERS.copy()
    for name, value in headers:
        if name.lower() == b"connection":
            excluded.update(part.strip().lower() for part in value.split(b","))
    if changed:
        excluded.update(ENTITY_HEADERS)
    if request:
        excluded.add(b"host")
    return [(key, value) for key, value in headers if key.lower() not in excluded]


def parse_native_filter(value):
    """Match upstream's additional URL decoding of native envelopes."""
    try:
        if re.search(r"%(?![0-9a-fA-F]{2})", value):
            return None
        return json.loads(unquote_plus(value))
    except (ValueError, TypeError):
        return None


class ClosingStream(ShieldedCloseStream):
    """Protect transport cleanup during reads and HTTPX's EOF close."""

    async def __aiter__(self):
        iterator = aiter(self.stream)

        async def read_chunk(scope):
            with scope:
                return await anext(iterator)

        while True:
            scope = anyio.CancelScope()
            reading = asyncio.create_task(read_chunk(scope))
            try:
                chunk = await asyncio.shield(reading)
            except asyncio.CancelledError:
                # A scope cancellation interrupts the read while respecting
                # HTTPcore's own shields as it closes the stream and pool entry.
                scope.cancel()
                await wait_for_cleanup(asyncio.gather(reading, return_exceptions=True))
                raise
            except StopAsyncIteration:
                return
            yield chunk


class UpstreamStreamingResponse(StreamingResponse):
    """Close upstream even if response headers fail before iteration starts."""

    def __init__(self, content, *, upstream, deadline=None):
        super().__init__(content, status_code=upstream.status_code)
        self.upstream = upstream
        self.deadline = deadline

    async def __call__(self, scope, receive, send):
        try:
            async with asyncio.timeout_at(self.deadline):
                await super().__call__(scope, receive, send)
        finally:
            await close_upstream(self.upstream)


@dataclass
class Search:
    kind: str
    term: str
    key: str
    location: str
    query: list
    form: list | None
    filter_data: dict | None = None
    entity: str | None = None
    filter_param: str | None = None

    def params(self, term, limit):
        query, form = list(self.query), list(self.form) if self.form is not None else None
        target = query if self.location == "query" else form

        def replace(items, key, value):
            items[:] = [(k, v) for k, v in items if k != key]
            items.append((key, str(value)))

        direct = any(k == self.key for k, _ in target)
        # Direct fields must stay direct to preserve literal plus signs.
        for items in (query, form):
            if items is None:
                continue
            rewritten = []
            for key, value in items:
                if key == self.key:
                    continue
                if self.kind == "native" and key in {"_filters", "filter", "_filter"}:
                    data = parse_native_filter(value)
                    if isinstance(data, dict) and self.key in data:
                        if direct:
                            data.pop(self.key)
                        else:
                            data[self.key] = term
                        value = json.dumps(data, ensure_ascii=False)
                        value = value.replace("+", r"\u002b").replace("%", r"\u0025")
                rewritten.append((key, value))
            items[:] = rewritten
        if direct or self.filter_data is None:
            replace(target, self.key, term)
        # 回源前把分页归零并拉满到原窗口终点，等扩词结果按 ID 合并去重后再切回原分页
        if self.kind == "native":
            replace(query, "_start", 0)
            replace(query, "_end", limit)
        elif self.kind == "legacy":
            for key, value in (("offset", 0), ("count", limit)):
                for items in (query, form):
                    if items is not None:
                        items[:] = [(k, v) for k, v in items if k != key]
                replace(target, key, value)
        else:
            # Subsonic accepts parameters in the URL and in a POST form. Remove
            # all duplicate pagination values before inserting replacements.
            for group in SUBSONIC_GROUPS:
                count = min(limit, self.value(group + "Offset", 0) + self.value(group + "Count", 20))
                for suffix, value in (("Offset", 0), ("Count", count)):
                    key = group + suffix
                    query[:] = [(k, v) for k, v in query if k != key]
                    if form is not None:
                        form[:] = [(k, v) for k, v in form if k != key]
                    replace(target, key, value)
        return query, form

    def can_reuse_original(self, term, limit):
        query, form = self.params(term, limit)

        def canonical(items):
            values = dict(items or [])
            if len(values) != len(items or []):
                return None
            return values

        before_query, before_form = canonical(self.query), canonical(self.form)
        after_query, after_form = canonical(query), canonical(form)
        if before_query is None or before_form is None:
            return False
        if self.kind == "subsonic":
            # Explicit and omitted protocol defaults are equivalent, provided a
            # parameter occurs in only one location and has a valid decimal value.
            if before_query.keys() & before_form.keys():
                return False
            before = {**before_query, **before_form}
            after = {**after_query, **after_form}
            for group in SUBSONIC_GROUPS:
                for suffix, default in (("Offset", 0), ("Count", 20)):
                    key = group + suffix
                    value = before.pop(key, str(default))
                    if not value.isdecimal() or int(value) != int(after.pop(key)):
                        return False
            return before == after
        return before_query == after_query and before_form == after_form

    def value(self, key, default):
        values = dict(self.query)
        values.update(dict(self.form or []))
        try:
            return max(0, int(values.get(key, default)))
        except (TypeError, ValueError):
            return default


# 识别需增强的搜索请求；空查询、去引号后为空或超长查询直接返回 None 原样透传
def detect_search(path, method, query, form):
    if method not in {"GET", "POST"}:
        return None
    path = path.rstrip("/")
    subsonic = path in SEARCH_PATHS and path not in NATIVE_PATHS
    native = path in NATIVE_PATHS and method == "GET"
    kind = "legacy" if path in {"/rest/search", "/rest/search.view"} else "subsonic"
    if not subsonic and not native:
        return None
    locations = [("form", form), ("query", query)] if subsonic else [("query", query)]
    for location, items in locations:
        values = dict(reversed(items or [])) if native else dict(items or [])
        keys = ["query"] if subsonic else [
            "title" if NATIVE_PATHS[path] == "songs" else "name", "q", "query"
        ]
        filter_data, filter_param = None, None
        if native:
            for param in ("_filters", "filter", "_filter"):
                data = parse_native_filter(values.get(param, "null"))
                if isinstance(data, dict):
                    filter_data, filter_param = data, param
                    break
        for key in keys:
            if key in values:
                # A blank form term overrides the URL term just like a nonblank
                # one; never turn an empty library listing into an expanded search.
                if not isinstance(values[key], str) or len(values[key]) > MAX_QUERY_LENGTH:
                    return None
                term = strip_query_quotes(values[key])
                if not term:
                    return None
                return Search(kind if subsonic else "native", term, key,
                              location, query, form, filter_data, NATIVE_PATHS.get(path),
                              filter_param)
        if native:
            for filter_param in ("_filters", "filter", "_filter"):
                data = parse_native_filter(values.get(filter_param, "null"))
                if isinstance(data, dict):
                    for key in keys:
                        if key in data:
                            if not isinstance(data[key], str) or len(data[key]) > MAX_QUERY_LENGTH:
                                return None
                            term = strip_query_quotes(data[key])
                            if not term:
                                return None
                            return Search("native", term, key, location, query, form, data,
                                          NATIVE_PATHS[path], filter_param)
    return None


def parse_payload(body, kind):
    if kind == "native":
        value = json.loads(body)
        if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
            raise ValueError("Invalid native search response")
        return "native", value
    if body.lstrip().startswith(b"<"):
        root = safe_xml(body)
        if root.get("status") != "ok":
            raise ValueError("Subsonic error")
        result = next((node for node in root if node.tag.rsplit("}", 1)[-1] in
                       RESULT_KEYS), None)
        if result is None:
            raise ValueError("Missing search results")
        return "xml", root
    value = json.loads(body)
    if not isinstance(value, dict) or not isinstance(value.get("subsonic-response"), dict):
        raise TypeError("Invalid Subsonic envelope")
    root = value["subsonic-response"]
    if root.get("status") != "ok" or not any(k in root for k in RESULT_KEYS):
        raise ValueError("Subsonic error or missing search results")
    for key in RESULT_KEYS:
        if key in root and root[key] is not None and not isinstance(root[key], dict):
            raise ValueError("Invalid Subsonic result")
    return "json", value


def merge_payloads(payloads, spec, limit):
    fmt, first = payloads[0]
    if any(format_ != fmt for format_, _ in payloads):
        raise ValueError("Inconsistent upstream formats")
    if fmt == "native":
        unique = {}
        for _, items in payloads:
            for item in items:
                unique.setdefault(item["id"], item)
        items = list(unique.values())
        params = dict(spec.query)
        field = params.get("_sort", "title" if spec.entity == "songs" else "name")
        reverse = params.get("_order", "ASC").upper() == "DESC"

        def sort_key(item):
            value = item.get(field)
            if isinstance(value, (int, float)):
                return (0, value)
            return (1, str(value or "").casefold())

        items.sort(key=sort_key, reverse=reverse)
        items = items[:limit]
        start = spec.value("_start", 0)
        end = spec.value("_end", start + 100)
        return json.dumps(items[start:end], ensure_ascii=False).encode(), len(items)

    output = copy.deepcopy(first)
    groups = ("match",) if spec.kind == "legacy" else SUBSONIC_GROUPS

    def page(group):
        if spec.kind == "legacy":
            return spec.value("offset", 0), spec.value("count", 20)
        return spec.value(group + "Offset", 0), spec.value(group + "Count", 20)

    if fmt == "json":
        root = output["subsonic-response"]
        result_key = next(k for k in RESULT_KEYS if k in root)
        result = root[result_key] or {}
        root[result_key] = result
        for group in groups:
            unique = {}
            for _, data in payloads:
                for item in (data["subsonic-response"].get(result_key) or {}).get(group, []):
                    unique.setdefault(item["id"], item)
            start, count = page(group)
            result[group] = list(unique.values())[:limit][start:start + count]
            if spec.kind == "legacy":
                result.update(offset=start, totalHits=min(len(unique), limit))
        return json.dumps(output, ensure_ascii=False).encode(), None

    result = next(node for node in output if node.tag.rsplit("}", 1)[-1] in
                  RESULT_KEYS)
    for child in list(result):
        result.remove(child)
    for group in groups:
        unique = {}
        for _, root in payloads:
            source = next(node for node in root if node.tag.rsplit("}", 1)[-1] in
                          RESULT_KEYS)
            for item in source:
                if item.tag.rsplit("}", 1)[-1] == group:
                    unique.setdefault(item.get("id"), item)
        start, count = page(group)
        if spec.kind == "legacy":
            result.set("offset", str(start))
            result.set("totalHits", str(min(len(unique), limit)))
        for item in list(unique.values())[:limit][start:start + count]:
            result.append(copy.deepcopy(item))
    return ET.tostring(output, encoding="utf-8", xml_declaration=True), None


def create_app(settings=None, *, indexer=None, transport=None, ai_transport=None):
    settings = settings or Settings.from_env()
    install_log_redaction(settings.navidrome_user, settings.navidrome_password,
                          settings.ai_alias_api_key, settings.ai_alias_extra_headers_json,
                          settings.ai_alias_extra_body_json, *settings.ai_alias_extra_body_secrets,
                          *settings.ai_alias_extra_headers.values())
    sidecar = settings.search_backend == "tantivy_sidecar"
    if sidecar:
        indexer = None
        edge_reader = create_search_backend(settings)
        native_backend = subsonic_reader = edge_reader
        edge_reader.epoch = lambda: getattr(app.state, "m3_epoch", None)
    else:
        indexer = indexer or SearchIndexer(settings.navidrome_url, settings.navidrome_user,
                                           settings.navidrome_password,
                                           refresh_interval=settings.index_refresh_seconds,
                                           custom_aliases_path=settings.custom_aliases_path,
                                           db_path=settings.index_db_path,
                                           max_query_variants=settings.max_query_variants,
                                           page_size=settings.sync_page_size,
                                           page_delay_ms=settings.sync_page_delay_ms,
                                           full_reconcile_hours=settings.full_reconcile_hours,
                                           navidrome_db_path=settings.navidrome_db_path)
        native_backend = (indexer if hasattr(indexer, "search_ids") else
                          create_search_backend(settings)) if settings.native_search_mode == "ids" else None
        subsonic_reader = (native_backend or (indexer if hasattr(indexer, "search_ids") else
                           create_search_backend(settings))) if settings.subsonic_search_mode == "ids" else None

    async def online_pool(upstream_request, *, budget=None, deadline=None):
        """T-09/T-11 injection: await pool(UpstreamRequest, budget=..., deadline=...).

        Request context supplies the shared budget when adapters omit it. The
        pool returns a decoded Wire charged exactly once, and owns stream close.
        """
        if (not re.fullmatch(r"/rest/[A-Za-z0-9]+(?:\.view)?", upstream_request.path)
                or upstream_request.method not in {"GET", "POST"}):
            raise ValueError("Invalid Subsonic upstream request")
        # Each call borrows only connections, never the shared client's cookie jar.
        headers = [(k, v) for k, v in upstream_request.headers
                   if k.lower() not in set(settings.strip_auth_headers) | {
                       "host", "remote-user", "forwarded", "x-forwarded-for",
                       "x-forwarded-host", "x-forwarded-proto", "accept-encoding"}]
        headers.append(("accept-encoding", "identity"))
        # 用 BorrowedTransport 借底层连接但不共享 cookie jar，避免不同调用者的 Set-Cookie 串号
        async with httpx.AsyncClient(transport=BorrowedTransport(app.state.client),
                                    timeout=settings.request_timeout_seconds,
                                    trust_env=False, follow_redirects=False) as isolated:
            url = settings.navidrome_url.rstrip("/") + upstream_request.path
            async with asyncio.timeout_at(deadline):
                response = await isolated.send(isolated.build_request(
                    upstream_request.method, url, params=upstream_request.params,
                    headers=headers, content=upstream_request.body), stream=True)
            response.stream = ShieldedCloseStream(response.stream)
            budget = budget or decode_budget.get() or DecodeBudget()
            try:
                async with asyncio.timeout_at(deadline):
                    data = await read_frame(response, budget)
                hs = tuple(clean_headers(response.headers.raw, changed=True))
                return SubsonicWire(response.status_code, hs + (
                    (b"content-length", str(len(data)).encode()),), data, budget)
            finally:
                await close_upstream(response)

    def native_ready():
        if hasattr(native_backend, "read_lease"):
            from app.search_recall import RecallControl

            with native_backend.read_lease(control=RecallControl(QueryBudget())) as lease:
                manifest = lease.manifest
                return bool(manifest and manifest.verified and
                            manifest.source_identity == native_backend.source_identity)
        return bool(native_backend.status().get("ready"))

    @asynccontextmanager
    async def lifespan(app):
        install_log_redaction(settings.navidrome_user, settings.navidrome_password,
                              settings.ai_alias_api_key, settings.ai_alias_extra_headers_json,
                              settings.ai_alias_extra_body_json,
                              *settings.ai_alias_extra_body_secrets,
                              *settings.ai_alias_extra_headers.values())
        access_logger = logging.getLogger("uvicorn.access")
        initial_filters = tuple(access_logger.filters)
        @asynccontextmanager
        async def index_scope():
            try:
                set_default_indexer(indexer)
                if not sidecar and isinstance(indexer, SearchIndexer):
                    try:
                        await indexer.initialize()
                    except Exception as exc:  # noqa: BLE001 -- optional index
                        log.warning("Search index unavailable at startup (%s)", type(exc).__name__)
                yield
            finally:
                async def close_index():
                    try:
                        if sidecar:
                            await asyncio.to_thread(edge_reader.close)
                        elif isinstance(indexer, SearchIndexer):
                            await asyncio.to_thread(indexer.close)
                    finally:
                        set_default_indexer(None)
                        from app.access_log import M3PathOnlyFilter

                        for installed in tuple(access_logger.filters):
                            if (isinstance(installed, M3PathOnlyFilter)
                                    and installed not in initial_filters):
                                access_logger.removeFilter(installed)
                await wait_for_cleanup(asyncio.create_task(close_index()))

        async with index_scope(), httpx.AsyncClient(
            transport=transport, follow_redirects=False, trust_env=False,
            timeout=httpx.Timeout(settings.request_timeout_seconds, read=None),
        ) as client:
            app.state.client = client
            app.state.subsonic_services = None
            app.state.subsonic_runtime = None
            app.state.ai_aliases = None
            task = None
            try:
                if sidecar:
                    from app.access_log import install_m3_access_log_redaction
                    install_m3_access_log_redaction()
                if settings.subsonic_search_mode == "ids":
                    try:
                        runtime = importlib.import_module("app.subsonic_runtime")
                    except ModuleNotFoundError as exc:
                        if exc.name != "app.subsonic_runtime":
                            raise
                    else:
                        app.state.subsonic_services = runtime.build_services(
                            settings, online_pool, subsonic_reader)
                        owner = getattr(app.state.subsonic_services.recall, "__self__", None)
                        if callable(getattr(owner, "available_for", None)):
                            app.state.subsonic_runtime = owner
                            original_close = owner.close
                            close_task = None

                            async def close_runtime_once():
                                # Both factories share one cleanup, including its failure.
                                nonlocal close_task
                                if close_task is None:
                                    close_task = asyncio.create_task(original_close())
                                await wait_for_cleanup(close_task)

                            owner.close = close_runtime_once
                        from app.access_log import install_m3_access_log_redaction
                        install_m3_access_log_redaction()
                app.state.ai_aliases = (
                    AIAliases(settings, indexer, transport=ai_transport)
                    if not sidecar and settings.ai_alias_api_key and isinstance(indexer, SearchIndexer) else None
                )
                if not sidecar and settings.navidrome_user and settings.navidrome_password:
                    task = asyncio.create_task(indexer.run())
                elif not sidecar:
                    log.warning("Index credentials unset; automatic index refresh disabled")
                yield
            finally:
                async def cleanup():
                    try:
                        if task:
                            task.cancel()
                            await asyncio.gather(task, return_exceptions=True)
                        for pending in tuple(enhancements):
                            pending.cancel()
                        await asyncio.gather(*tuple(enhancements), return_exceptions=True)
                    finally:
                        try:
                            if app.state.ai_aliases is not None:
                                await app.state.ai_aliases.close()
                        finally:
                            if app.state.subsonic_runtime is not None:
                                await app.state.subsonic_runtime.close()
                await wait_for_cleanup(asyncio.create_task(cleanup()))

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.indexer = indexer
    if sidecar:
        app.state.m4_backend = edge_reader
    search_slots = asyncio.Semaphore(settings.max_concurrent_searches)
    expansion_slots = asyncio.Semaphore(settings.max_concurrent_searches)
    enhancements = set()

    async def send(request, query=None, form=None, body=None, *, search=False):
        raw_path = request.scope.get("raw_path", request.url.path.encode()).decode("ascii")
        # Concatenation keeps // paths on the configured host (URL joining does not).
        url = settings.navidrome_url.rstrip("/") + raw_path
        raw_query = request.url.query if query is None else urlencode(query)
        if raw_query:
            url += "?" + raw_query
        headers = clean_headers(request.headers.raw, request=True, changed=form is not None)
        stripped = {name.lower().encode("ascii") for name in settings.strip_auth_headers}
        headers = [(k, v) for k, v in headers if k.lower() not in stripped]
        if search:
            headers = [(k, v) for k, v in headers if k.lower() != b"accept-encoding"]
            headers.append((b"accept-encoding", b"identity"))
        if form is not None:
            content = urlencode(form).encode()
        elif body is not None:
            content = body
        else:
            content = request.stream()
        upstream = app.state.client.build_request(request.method, url, headers=headers, content=content)
        # A shared httpx client has a cookie jar: never let one caller's
        # upstream Set-Cookie authenticate a different caller.
        cookies = [v.decode("latin-1") for k, v in headers if k.lower() == b"cookie"]
        upstream.headers.pop("cookie", None)
        if cookies:
            upstream.headers["cookie"] = "; ".join(cookies)
        if search:
            upstream.extensions["timeout"]["read"] = settings.request_timeout_seconds
        isolated = httpx.AsyncClient(transport=BorrowedTransport(app.state.client),
                                     timeout=app.state.client.timeout, trust_env=False)
        try:
            response = await isolated.send(upstream, stream=True, auth=None, follow_redirects=False)
        except BaseException:
            await wait_for_cleanup(asyncio.create_task(isolated.aclose()))
            raise

        class IsolatedStream(ClosingStream):
            async def aclose(self):
                try:
                    await super().aclose()
                finally:
                    await wait_for_cleanup(asyncio.create_task(isolated.aclose()))

        response.stream = IsolatedStream(response.stream)
        if response.is_closed:
            await wait_for_cleanup(asyncio.create_task(isolated.aclose()))
        return response

    def stream_response(upstream, deadline=None):
        if upstream.is_stream_consumed:
            # In-memory transports may return an already decoded body. HTTPX
            # cannot iterate its raw stream again (real network streams stay
            # lazy). Preserve the body and regenerate its representation headers.
            response = Response(upstream.content, status_code=upstream.status_code)
            response.raw_headers = [(k, v) for k, v in clean_headers(upstream.headers.raw)
                                    if k.lower() not in {b"content-encoding", b"content-length"}]
            response.raw_headers.append((b"content-length", str(len(upstream.content)).encode()))
            return response
        async def chunks():
            try:
                iterator = upstream.aiter_raw()
                while True:
                    try:
                        async with asyncio.timeout_at(deadline):
                            chunk = await anext(iterator)
                    except StopAsyncIteration:
                        break
                    yield chunk
            except Exception as exc:  # noqa: BLE001 -- safe optional failure boundary
                log.warning("Upstream stream failed (%s)", type(exc).__name__)
                raise RuntimeError("Upstream stream failed") from None
            finally:
                await close_upstream(upstream)

        response = UpstreamStreamingResponse(chunks(), upstream=upstream, deadline=deadline)
        response.raw_headers = clean_headers(upstream.headers.raw)
        return response

    # sidecar 模式下回退透传的 200 搜索响应也须先缓冲复检敏感特征，命中宁可返 503 不泄出
    async def search_response(upstream, deadline):
        if not sidecar or upstream.status_code != 200:
            return stream_response(upstream, deadline)
        from app.m4_edge.wire import has_credentials

        try:
            async with asyncio.timeout_at(deadline):
                data = await buffered(upstream)
            text = data.decode()
            if has_credentials(text):
                return Response(status_code=503)
            if text.lstrip().startswith(("{", "[")):
                text = json.dumps(json.loads(text), ensure_ascii=False)
            elif text.lstrip().startswith("<"):
                from defusedxml.ElementTree import fromstring

                root = fromstring(data)
                text = " ".join(part for node in root.iter()
                                for part in (node.text or "", *node.attrib.values()))
            if has_credentials(text):
                return Response(status_code=503)
        except (ValueError, TimeoutError, httpx.HTTPError):
            return Response(status_code=503)
        response = Response(data, status_code=upstream.status_code)
        response.raw_headers = [(key, value) for key, value in clean_headers(upstream.headers.raw)
                                if key.lower() not in {b"content-length", b"content-encoding"}]
        response.raw_headers.append((b"content-length", str(len(data)).encode()))
        return response

    async def buffered(upstream):
        try:
            data = bytearray()
            async for chunk in upstream.aiter_bytes():
                if len(data) + len(chunk) > min(MAX_SEARCH_RESPONSE_BYTES, MAX_SEARCH_BYTES):
                    raise ValueError("Search response exceeds buffer limit")
                data.extend(chunk)
            return bytes(data)
        finally:
            await close_upstream(upstream)

    async def original_payload(upstream):
        # Stop buffering large originals and stream the already-read prefix plus
        # the remainder. A buffer limit must not turn a valid response into 502.
        iterator = upstream.aiter_bytes()
        data = bytearray()
        async for chunk in iterator:
            if len(data) + len(chunk) > min(MAX_SEARCH_RESPONSE_BYTES, MAX_SEARCH_BYTES):
                async def remainder(overflow=chunk):
                    try:
                        yield memoryview(data)
                        yield overflow
                        async for part in iterator:
                            yield part
                    except Exception as exc:  # noqa: BLE001 -- safe optional failure boundary
                        log.warning("Upstream stream failed (%s)", type(exc).__name__)
                        raise RuntimeError("Upstream stream failed") from None
                    finally:
                        await close_upstream(upstream)

                response = UpstreamStreamingResponse(remainder(), upstream=upstream)
                response.raw_headers = [(k, v) for k, v in clean_headers(upstream.headers.raw)
                                        if k.lower() not in {b"content-encoding", b"content-length"}]
                return response
            data.extend(chunk)
        await close_upstream(upstream)
        return bytes(data)

    async def native_proxy(request, body):
        services = app.state.subsonic_services
        runtime = getattr(getattr(services, "recall", None), "__self__", None)
        metrics = getattr(runtime, "metrics", None)
        started = time.monotonic()
        managed = getattr(app.state, "m3_managed", False) and runtime is not None
        ceiling = min(settings.request_timeout_seconds, runtime.ceiling) if managed else (
            settings.request_timeout_seconds)
        state = {"deadline": started + ceiling, "enhancement_deadline": started + min(
            ceiling, settings.search_enhancement_timeout_seconds, .8 if sidecar else ceiling), "enhanced": False}
        token = _native_state.set(state)
        op = request.url.path.rstrip("/").rsplit("/", 1)[-1]
        outcome = "error"
        if metrics is not None:
            metrics.record_request(op, "ok")
        try:
            response = await native_request(request, body)
            outcome = ("rejected" if response.status_code in {400, 401, 403} else
                       "error" if response.status_code >= 499 else
                       "ok" if state["enhanced"] else "fallback")
            return response
        finally:
            if time.monotonic() >= state["deadline"] and not state["enhanced"]:
                outcome = "timeout"
            if metrics is not None:
                from app.m3_metrics import Event

                if outcome == "ok":
                    metrics.record_enhancement()
                elif outcome == "timeout":
                    metrics.record_timeout()
                elif outcome == "rejected":
                    metrics.record_rejection()
                else:
                    metrics.record_bypass()
                metrics.observe(Event("native", op, "total", outcome, "complete"
                                      if outcome == "ok" else "unavailable",
                                      (time.monotonic() - started) * 1000, "0"))
            _native_state.reset(token)

    async def native_request(request, body):
        if request.method != "GET":
            return await native_enhancement(request, body)

        async def disconnected():
            while True:
                if (await request.receive())["type"] == "http.disconnect":
                    return

        # 原请求被客户端断开时及时取消在途回源并关闭上游流，返回 499 避免占用连接池
        work = asyncio.create_task(native_enhancement(request, body))
        watcher = asyncio.create_task(disconnected())
        try:
            done, _ = await asyncio.wait({work, watcher}, return_when=asyncio.FIRST_COMPLETED)
            if watcher in done:
                work.cancel()
                finished = await asyncio.gather(work, return_exceptions=True)
                if isinstance(finished[0], UpstreamStreamingResponse):
                    await close_upstream(finished[0].upstream)
                return Response(status_code=499)
            return await work
        finally:
            watcher.cancel()
            if not work.done():
                work.cancel()
            await wait_for_cleanup(asyncio.gather(work, watcher, return_exceptions=True))

    async def native_enhancement(request, body):
        query = list(request.query_params.multi_items())
        spec = None
        if settings.native_search_mode == "ids":
            spec = parse_search(request.url.path, request.method, query)
            if spec is not None and spec.kind not in settings.native_search_entity_allowlist:
                spec = None

        async def fallback_native():
            rewritten = None
            if spec is not None and spec.sort == "relevance":
                rewritten = [(k, v) for k, v in query if k not in {"_sort", "_order"}]
            if spec is not None and spec.fallback_filters is not None:
                # Upstream fallback still needs the search text.
                rewritten = list(query) if rewritten is None else rewritten
                rewritten.append(("_filters", spec.fallback_filters))
            deadline = _native_state.get()["deadline"]
            try:
                async with asyncio.timeout_at(deadline):
                    upstream = await send(request, query=rewritten, body=body, search=True)
            except (httpx.HTTPError, TimeoutError):
                return Response("Upstream unavailable", status_code=502)
            return await search_response(upstream, deadline)

        if spec is None or expansion_slots.locked():
            return await fallback_native()
        await expansion_slots.acquire()
        timeout = max(0, _native_state.get()["enhancement_deadline"] - time.monotonic())
        token = query_deadline.set(_native_state.get()["enhancement_deadline"])
        auth_terminal = {}
        try:
            async with asyncio.timeout(timeout):
                if sidecar:
                    from app.m4_edge.entries import native

                    runtime = app.state.subsonic_runtime
                    if (spec.start >= 64 or getattr(runtime, "atomic_acl", False)
                            or type(edge_reader.epoch()) is not int):
                        raise ValueError("Unproven Native window")
                    payload, entities, headers = await native(
                        edge_reader, app.state.client, settings, spec, request.headers.raw,
                        auth_terminal, QueryBudget())
                else:
                    if spec.start >= 64 or not await query_worker(native_ready, timeout=timeout):
                        raise ValueError("Native catalog unavailable or deep page")
                    budget = QueryBudget()
                    library_ids = None
                    for key, value in spec.params:
                        if key == "library_id":
                            library_ids = (int(value),)
                        elif key in {"_filters", "filter", "_filter"}:
                            library = parse_envelope(value).get("library_id")
                            if library is not None:
                                library_ids = (int(library),)
                    candidates = await query_worker(
                        native_backend.search_ids, SearchRequest(
                            spec.term, kind=spec.kind, limit=65, restrict_ids=spec.restrict_ids,
                            library_ids=library_ids),
                        budget=budget, timeout=timeout)
                    if not candidates.generation_id or candidates.stop_reason == "unavailable":
                        raise ValueError("Unverified candidates")
                    if spec.restrict_ids is not None:
                        candidates = dataclass_replace(candidates, hits=tuple(
                            hit for hit in candidates.hits if hit.entity_id in spec.restrict_ids))
                    complete = not candidates.truncated and candidates.stop_reason == "complete"
                    # Keepalive cannot establish the result of an explicit library query.
                    can_probe_empty = complete and not spec.has_library_filter
                    if not candidates.hits:
                        if not can_probe_empty:
                            raise ValueError("Unproven empty candidates")
                        status, data, headers = await native_get(
                            app.state.client, url=native_url(settings.navidrome_url, "/api/keepalive/"),
                            headers=request.headers.raw, strip_auth_headers=settings.strip_auth_headers,
                            max_response_bytes=min(MAX_SEARCH_BYTES, MAX_SEARCH_RESPONSE_BYTES),
                            auth_terminal=auth_terminal)
                        if status not in {200, 401, 403}:
                            raise ValueError("Keepalive failed")
                        entities = []
                    else:
                        result = await hydrate_native_by_ids(
                            app.state.client, base_url=settings.navidrome_url,
                            entity=spec.kind + "s", candidate_ids=[hit.entity_id for hit in candidates.hits],
                            params=spec.params, headers=request.headers.raw, budget=budget,
                            max_response_bytes=min(MAX_SEARCH_BYTES, MAX_SEARCH_RESPONSE_BYTES),
                            strip_auth_headers=settings.strip_auth_headers, preserve_order=True,
                            auth_terminal=auth_terminal, complete=can_probe_empty)
                        status, data, headers = result.status_code, result.body, result.headers
                        if status not in {200, 401, 403}:
                            raise ValueError("Native batch failed")
                        entities = await query_worker(ordered_entities, candidates, result.entities,
                                                      spec, budget, timeout=timeout) if status == 200 else []
                        incomplete = result.truncated or not complete
                        if status == 200 and incomplete and len(entities) < spec.end:
                            raise ValueError("Native window cannot fill page")
                    # 401/403 属于上游鉴权终态，原样透传给调用者，绝不走 fallback 掩盖拒绝结果
                    if status in {401, 403}:
                        response = Response(data, status_code=status)
                        response.raw_headers = clean_headers(headers.raw, changed=True)
                        response.raw_headers.append((b"content-length", str(len(data)).encode()))
                        return response
                    payload = json.dumps(entities[spec.start:spec.end], ensure_ascii=False).encode()
                _native_state.get()["enhanced"] = True
                response = Response(payload, media_type="application/json")
                excluded = {b"content-range", b"cache-control", b"x-total-count", b"content-type"}
                response.raw_headers = [(k, v) for k, v in clean_headers(headers.raw, changed=True)
                                        if k.lower() not in excluded]
                response.raw_headers.extend([
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(payload)).encode()),
                    (b"x-total-count", str(len(entities)).encode()),
                    (b"cache-control", b"private, no-store"),
                ])
                exposed = response.headers.get("access-control-expose-headers", "")
                if "x-total-count" not in {name.strip().lower() for name in exposed.split(",")}:
                    response.headers["access-control-expose-headers"] = ", ".join(
                        filter(None, [exposed, "X-Total-Count"]))
                return response
        except Exception as exc:  # noqa: BLE001 -- optional enhancement fails to original once
            log.debug("Native enhancement unavailable (%s)", type(exc).__name__)
        finally:
            query_deadline.reset(token)
            expansion_slots.release()
        if auth_terminal:
            data = auth_terminal["body"]
            response = Response(data, status_code=auth_terminal["status"])
            response.raw_headers = clean_headers(auth_terminal["headers"].raw, changed=True)
            response.raw_headers.append((b"content-length", str(len(data)).encode()))
            return response
        return await fallback_native()

    @app.api_route("/healthz", methods=["GET", "HEAD"])
    @app.api_route("/healthz/", methods=["GET", "HEAD"])
    async def healthz():
        # Liveness is independent of Navidrome availability and index readiness.
        return {"status": "ok"}

    @app.get("/readyz")
    @app.get("/readyz/")
    async def readyz():
        if sidecar:
            return Response(status_code=404)
        status = {"ready": False, "counts": {"songs": 0, "artists": 0, "albums": 0},
                  "last_sync": None, "sync_status": "unavailable"}
        if settings.native_search_mode != "ids" or settings.readyz_expose_details:
            try:
                status = await query_worker(indexer.status,
                                            timeout=settings.local_query_timeout_seconds)
            except Exception as exc:  # noqa: BLE001 -- hide internal errors and credentials
                log.debug("Readiness status unavailable (%s)", type(exc).__name__)
        ready = bool(status.get("ready", False))
        if settings.native_search_mode == "ids":
            try:
                ready = await query_worker(native_ready, timeout=settings.local_query_timeout_seconds)
            except Exception:  # noqa: BLE001 -- readiness fails closed
                ready = False
            status["ready"] = ready
        if not settings.readyz_expose_details:
            status = {"status": "ready" if ready else "not_ready"}
        return Response(json.dumps(status), status_code=200 if ready else 503,
                        media_type="application/json")


    async def subsonic_enhancement(request, body, deadline, entered):
        parsed = parse_subsonic(request.method, request.url.path,
                                request.scope.get("query_string", b""),
                                tuple(request.headers.raw), body or b"")
        if (sidecar and isinstance(parsed, SubsonicError) and request.method == "GET"
                and request.url.path in {"/rest/search", "/rest/search.view"}):
            # Some clients repeat the same legacy any term as query.
            values = request.query_params
            if (values.get("any") and values.getlist("any") == [values.get("query")]
                    and len(values.getlist("query")) == 1):
                params = [(k, v) for k, v in values.multi_items() if k != "query"]
                parsed = parse_subsonic("GET", request.url.path, urlencode(params).encode(),
                                        tuple(request.headers.raw), b"")
        services = app.state.subsonic_services
        owner = getattr(getattr(services, "recall", None), "__self__", None)
        runtime = owner if callable(getattr(owner, "available_for", None)) else None
        if settings.subsonic_search_mode == "ids" and isinstance(parsed, SubsonicError):
            if runtime is not None:
                runtime.entry_failure(request.url.path, "rejected", entered)
            return Response("Invalid request", status_code=parsed.status)
        available = (runtime is None or runtime.available_for(
            parsed, managed=getattr(app.state, "m3_managed", False))) if isinstance(
                parsed, SubsonicRequest) else False
        if (settings.subsonic_search_mode == "ids" and services is not None
                and isinstance(parsed, SubsonicRequest)):
            if runtime is not None:
                async with runtime.request(parsed, deadline - .02, entered=entered) as admitted:
                    return await subsonic_dispatch(request, body, parsed, services, runtime,
                                                   deadline, available and admitted)
            return await subsonic_dispatch(request, body, parsed, services, None,
                                           deadline, available)
        return await subsonic_fallback(request, body, parsed, deadline)

    async def subsonic_dispatch(request, body, parsed, services, runtime, deadline, available):
        if available:
            budget = DecodeBudget()
            parsed = dataclass_replace(parsed, decode_budget=budget)
            token = decode_budget.set(budget)
            try:
                start = time.monotonic()
                async def caller_pool(outbound):
                    return await online_pool(outbound, budget=budget, deadline=deadline - .02)
                scope = await authorize_subsonic(parsed, caller_pool, deadline - .02)
                if runtime is not None:
                    runtime._event(parsed, "authorize", start,
                                   "rejected" if isinstance(scope, SubsonicWire) else "ok")
                    if isinstance(scope, SubsonicWire):
                        from app.subsonic_runtime import _request
                        _request.get()["outcome"] = "rejected"
                outcome = scope if isinstance(scope, SubsonicWire) else await dispatch_subsonic(
                    dataclass_replace(parsed, scope=scope), services, deadline - .02)
                if runtime is not None and not isinstance(scope, SubsonicWire) and not scope.target:
                    from app.subsonic_runtime import _request
                    _request.get().update(enhanced=True, alias=None)
                    runtime._event(parsed, "render", start, reason="empty")
            finally:
                decode_budget.reset(token)
            if isinstance(outcome, SubsonicWire):
                response = Response(outcome.body, status_code=outcome.status)
                response.raw_headers = clean_headers(outcome.headers)
                return response
            if parsed.op == "search":
                outcome = fail_subsonic(parsed.meta, 0, "Search unavailable", parsed.format)
                response = Response(outcome.body, status_code=outcome.status)
                response.raw_headers = list(outcome.headers)
                return response
        return await subsonic_fallback(request, body, parsed, deadline)

    async def subsonic_fallback(request, body, parsed, deadline):
        if (settings.subsonic_search_mode == "ids"
                and isinstance(parsed, SubsonicRequest) and parsed.op == "search"):
            outcome = fail_subsonic(parsed.meta, 0, "Search unavailable", parsed.format)
            response = Response(outcome.body, status_code=outcome.status)
            response.raw_headers = list(outcome.headers)
            return response
        try:
            async with asyncio.timeout_at(deadline):
                upstream = await send(request, body=body, search=True)
        except (httpx.HTTPError, TimeoutError):
            return Response("Upstream unavailable", status_code=502)
        return await search_response(upstream, deadline)

    @app.api_route("/{path:path}", methods=["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE"])
    async def proxy(request: Request, path: str):
        if sidecar and request.url.path.rstrip("/") in {"/metrics", "/readyz"}:
            return Response(status_code=404)
        body, form = b"" if request.method in {"GET", "HEAD"} else None, None
        if (settings.subsonic_search_mode != "legacy"
                and request.url.path in SEARCH_PATHS - NATIVE_PATHS.keys()):
            entered = time.monotonic()
            services = app.state.subsonic_services
            runtime = getattr(getattr(services, "recall", None), "__self__", None)
            deadline = entered + getattr(runtime, "ceiling",
                                         settings.search_enhancement_timeout_seconds)
            # Read form bodies with a bound before any optional service or upstream IO.
            if body is None and settings.subsonic_search_mode == "ids":
                data = bytearray()
                try:
                    async with asyncio.timeout_at(deadline):
                        async for chunk in request.stream():
                            data.extend(chunk)
                            if len(data) > MAX_FORM_BYTES:
                                if callable(getattr(runtime, "entry_failure", None)):
                                    runtime.entry_failure(request.url.path, "rejected", entered)
                                return Response("Invalid request", status_code=400)
                except TimeoutError:
                    if callable(getattr(runtime, "entry_failure", None)):
                        runtime.entry_failure(request.url.path, "timeout", entered)
                    return Response("Upstream unavailable", status_code=504)
                body = bytes(data)
            body_complete = asyncio.Event()
            if body is not None:
                body_complete.set()
            else:
                receive_body = request.receive

                async def receive_once():
                    message = await receive_body()
                    if message["type"] == "http.request" and not message.get("more_body", False):
                        body_complete.set()
                    return message

                request._receive = receive_once
            work = asyncio.create_task(subsonic_enhancement(request, body, deadline, entered))
            async def disconnected():
                # The sending chain owns receive until the final body frame.
                await body_complete.wait()
                while True:
                    if (await request.receive())["type"] == "http.disconnect":
                        return
            watcher = asyncio.create_task(disconnected())
            try:
                done, _ = await asyncio.wait({work, watcher}, return_when=asyncio.FIRST_COMPLETED)
                if watcher in done:
                    work.cancel()
                    results = await asyncio.gather(work, return_exceptions=True)
                    if isinstance(results[0], UpstreamStreamingResponse):
                        await close_upstream(results[0].upstream)
                    return Response(status_code=499)
                return await work
            except ClientDisconnect:
                return Response(status_code=499)
            finally:
                watcher.cancel()
                if not work.done():
                    work.cancel()
                await wait_for_cleanup(asyncio.gather(work, watcher, return_exceptions=True))
        if (settings.native_search_mode != "legacy"
                and request.url.path.rstrip("/") in NATIVE_PATHS):
            return await native_proxy(request, body)
        search_path = request.url.path.rstrip("/") in SEARCH_PATHS
        if search_path and request.method == "POST":
            # Non-form POSTs remain untouched and are never replayed.
            if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/x-www-form-urlencoded":
                search_path = False
            else:
                iterator = request.stream()
                prefix = bytearray()
                async for chunk in iterator:
                    prefix.extend(chunk)
                    if len(prefix) > MAX_FORM_BYTES:
                        async def remainder():
                            yield bytes(prefix)
                            async for part in iterator:
                                yield part
                        body = remainder()
                        search_path = False
                        break
                else:
                    body = bytes(prefix)
                    try:
                        form = parse_qsl(body.decode("utf-8"), keep_blank_values=True)
                    except UnicodeDecodeError:
                        search_path = False
        # 仅在未启用新版 ids 模式或非 sidecar 的旧路径下走扩词合并；并发满载直接透传原请求
        spec = detect_search(request.url.path, request.method,
                             list(request.query_params.multi_items()), form) if search_path and not sidecar else None
        admitted = False
        original = None
        original_body = None
        deadline = None
        slot_timer = None
        task = None
        fetches = []

        def release_slot():
            nonlocal admitted
            if admitted:
                admitted = False
                expansion_slots.release()
            if slot_timer is not None:
                slot_timer.cancel()

        def fallback():
            response = Response(original_body, status_code=original.status_code)
            response.raw_headers = clean_headers(original.headers.raw, changed=True)
            response.raw_headers.append((b"content-length", str(len(original_body)).encode()))
            return response

        async def enhance(parsed):
            nonlocal fetches
            token = query_deadline.set(deadline)
            try:
                async with asyncio.timeout(max(0, deadline - time.monotonic())):
                    resolved = await query_worker(
                        indexer.resolve_query, spec.term,
                        timeout=settings.local_query_timeout_seconds,
                        **({"kind": spec.entity} if spec.entity else {}))
                    terms = list(dict.fromkeys([spec.term] + resolved))[:settings.max_query_variants]
                    ai_terms = set()
                    if app.state.ai_aliases is not None and len(terms) < settings.max_query_variants:
                        suggestions = await app.state.ai_aliases.expand(spec.term)
                        for candidate in suggestions:
                            additions = (await query_worker(
                                indexer.candidate_terms, candidate, kind=spec.entity,
                                timeout=settings.local_query_timeout_seconds)
                                if spec.entity else [candidate])
                            for term in additions:
                                if term not in terms and len(terms) < settings.max_query_variants:
                                    terms.append(term)
                                    ai_terms.add(term)
                    if len(terms) <= 1:
                        return fallback()

                    async def fetch(term):
                        if spec.can_reuse_original(term, settings.max_search_results):
                            return parsed
                        query, expanded_form = spec.params(term, settings.max_search_results)
                        try:
                            async with search_slots:
                                upstream = await send(request, query, expanded_form, body, search=True)
                                if upstream.status_code != 200:
                                    await close_upstream(upstream)
                                    raise ValueError("Expanded search failed")
                                return parse_payload(await buffered(upstream), spec.kind)
                        # AI 扩词属尽力而为，单项回源失败忽略；本地索引候选失败则回退原结果保一致
                        except Exception:
                            if term in ai_terms:
                                return None
                            raise

                    fetches = [asyncio.create_task(fetch(term)) for term in terms]
                    results = await asyncio.gather(*fetches)
                    merged, total = merge_payloads([r for r in results if r is not None], spec,
                                                   settings.max_search_results)
                    response = Response(merged, status_code=200)
                    response.raw_headers = clean_headers(original.headers.raw, changed=True)
                    if total is not None:
                        response.raw_headers = [(k, v) for k, v in response.raw_headers
                                                if k.lower() not in {b"x-total-count", b"content-range"}]
                        response.raw_headers.append((b"x-total-count", str(total).encode()))
                    response.raw_headers.append((b"content-length", str(len(merged)).encode()))
                    return response
            except Exception as exc:  # noqa: BLE001 -- safe optional failure boundary
                log.warning("Search enhancement unavailable (%s)", type(exc).__name__)
                return fallback()
            finally:
                for task in fetches:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*fetches, return_exceptions=True)
                query_deadline.reset(token)

        try:
            term = spec.term if spec else ""
            single_letter = len(term) == 1 and term.isascii() and term.isalpha()
            eligible = (spec and not single_letter and settings.max_query_variants > 1
                        and not expansion_slots.locked())
            if eligible:
                await expansion_slots.acquire()
                admitted = True
                deadline = time.monotonic() + settings.search_enhancement_timeout_seconds
                slot_timer = asyncio.get_running_loop().call_later(
                    settings.search_enhancement_timeout_seconds, release_slot)
            # Authentication always precedes optional work, including local and AI
            # queries. A successful HTTP status alone is insufficient for Subsonic.
            original = await send(request, body=body, search=bool(eligible))
            if not eligible or original.status_code != 200:
                return stream_response(original)
            try:
                original_body = await original_payload(original)
            except BaseException:
                await close_upstream(original)
                raise
            if isinstance(original_body, Response):
                return original_body
            try:
                parsed = parse_payload(original_body, spec.kind)
            except (ValueError, TypeError, ET.ParseError, DefusedXmlException):
                return fallback()
            # Once work starts, retain admission until its real workers finish.
            slot_timer.cancel()
            if not admitted or time.monotonic() >= deadline:
                return fallback()
            task = asyncio.create_task(enhance(parsed))
            enhancements.add(task)

            def finished(done):
                enhancements.discard(done)
                release_slot()
                if not done.cancelled():
                    done.exception()

            task.add_done_callback(finished)
            try:
                return await asyncio.wait_for(asyncio.shield(task),
                                              max(0, deadline - time.monotonic()))
            except TimeoutError:
                task.cancel()
                return fallback()
            except asyncio.CancelledError:
                task.cancel()
                # HTTP responses already being read must finish cancellation
                # cleanup before the disconnected waiter exits. Local workers
                # still retain their slot independently via the owning task.
                for fetch_task in fetches:
                    fetch_task.cancel()
                await wait_for_cleanup(asyncio.gather(*fetches, return_exceptions=True))
                raise
        except (httpx.HTTPError, ValueError, TimeoutError):
            log.warning("Upstream request failed")
            return Response("Upstream unavailable", status_code=502)
        finally:
            if task is None or task.done():
                release_slot()

    return app


app = create_app()
