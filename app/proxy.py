"""Streaming reverse proxy and authenticated search expansion.

Only search responses are buffered. Every expanded query is sent with the
caller's credentials, so the index never supplies records to the caller.
"""

import asyncio
import copy
import json
import logging
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from urllib.parse import parse_qsl, urlencode
from xml.etree import ElementTree as ET

import httpx
from defusedxml.common import DefusedXmlException
from defusedxml.ElementTree import fromstring as safe_xml
from fastapi import FastAPI, Request
from starlette.background import BackgroundTask
from starlette.responses import Response, StreamingResponse

from app.config import Settings
from app.indexer import SearchIndexer, set_default_indexer

log = logging.getLogger(__name__)
HOP_HEADERS = {
    b"connection", b"keep-alive", b"proxy-authenticate", b"proxy-authorization",
    b"te", b"trailer", b"transfer-encoding", b"upgrade",
}
ENTITY_HEADERS = {b"content-length", b"content-encoding", b"etag", b"content-md5", b"digest"}
SUBSONIC_GROUPS = ("artist", "album", "song")
RESULT_KEYS = ("searchResult", "searchResult2", "searchResult3")
SEARCH_PATHS = {
    f"/rest/{name}{suffix}"
    for name in ("search", "search2", "search3")
    for suffix in ("", ".view")
} | {"/api/song"}
MAX_SEARCH_BYTES = 16 * 1024 * 1024
MAX_QUERY_LENGTH = 256
MAX_FORM_BYTES = 64 * 1024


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


@dataclass
class Search:
    kind: str
    term: str
    key: str
    location: str
    query: list
    form: list | None
    filter_data: dict | None = None

    def params(self, term, limit):
        query, form = list(self.query), list(self.form) if self.form is not None else None
        target = query if self.location == "query" else form

        def replace(items, key, value):
            items[:] = [(k, v) for k, v in items if k != key]
            items.append((key, str(value)))

        if self.filter_data is not None:
            data = dict(self.filter_data)
            data[self.key] = term
            replace(target, self.filter_param, json.dumps(data, ensure_ascii=False))
        else:
            # Do not leave a stale query in the other parameter location.
            for items in (query, form):
                if items is not None:
                    items[:] = [(k, v) for k, v in items if k != self.key]
            replace(target, self.key, term)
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
                for suffix, value in (("Offset", 0), ("Count", limit)):
                    key = group + suffix
                    query[:] = [(k, v) for k, v in query if k != key]
                    if form is not None:
                        form[:] = [(k, v) for k, v in form if k != key]
                    replace(target, key, value)
        return query, form

    @property
    def filter_param(self):
        items = self.query if self.location == "query" else self.form
        return next(k for k, _ in items if k in {"filter", "_filter"})

    def value(self, key, default):
        values = dict(self.query)
        values.update(dict(self.form or []))
        try:
            return max(0, int(values.get(key, default)))
        except (TypeError, ValueError):
            return default


def detect_search(path, method, query, form):
    if method not in {"GET", "POST"}:
        return None
    path = path.rstrip("/")
    subsonic = path in SEARCH_PATHS and path != "/api/song"
    native = path == "/api/song" and method == "GET"
    kind = "legacy" if path in {"/rest/search", "/rest/search.view"} else "subsonic"
    if not subsonic and not native:
        return None
    locations = [("form", form), ("query", query)] if subsonic else [("query", query)]
    for location, items in locations:
        values = dict(items or [])
        keys = ["query"] if subsonic else ["title", "q", "query"]
        for key in keys:
            if isinstance(values.get(key), str) and values[key].strip():
                return Search(kind if subsonic else "native", values[key], key,
                              location, query, form)
        if native:
            for filter_param in ("filter", "_filter"):
                try:
                    data = json.loads(values.get(filter_param, "null"))
                except (ValueError, TypeError):
                    continue
                if isinstance(data, dict):
                    for key in keys:
                        if isinstance(data.get(key), str) and data[key].strip():
                            return Search("native", data[key], key, location, query, form, data)
    return None


def parse_payload(body, kind):
    if kind == "native":
        value = json.loads(body)
        if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
            raise ValueError("Invalid native song response")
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
        field = params.get("_sort", "title")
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


def create_app(settings=None, *, indexer=None, transport=None):
    settings = settings or Settings.from_env()
    indexer = indexer or SearchIndexer(settings.navidrome_url, settings.navidrome_user,
                                       settings.navidrome_password,
                                       refresh_interval=settings.index_refresh_seconds)

    @asynccontextmanager
    async def lifespan(app):
        set_default_indexer(indexer)
        async with httpx.AsyncClient(
            transport=transport, follow_redirects=False, trust_env=False,
            timeout=httpx.Timeout(settings.request_timeout_seconds, read=None),
        ) as client:
            app.state.client = client
            task = None
            if settings.navidrome_user and settings.navidrome_password:
                task = asyncio.create_task(indexer.run())
            else:
                log.warning("Index credentials unset; search requests will pass through")
            try:
                yield
            finally:
                if task:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.indexer = indexer
    search_slots = asyncio.Semaphore(4)

    async def send(request, query=None, form=None, body=None, *, search=False):
        raw_path = request.scope.get("raw_path", request.url.path.encode()).decode("ascii")
        # Concatenation keeps // paths on the configured host (URL joining does not).
        url = settings.navidrome_url.rstrip("/") + raw_path
        raw_query = request.url.query if query is None else urlencode(query)
        if raw_query:
            url += "?" + raw_query
        headers = clean_headers(request.headers.raw, request=True, changed=form is not None)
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
        if "cookie" in request.headers:
            upstream.headers["cookie"] = request.headers["cookie"]
        else:
            upstream.headers.pop("cookie", None)
        if search:
            upstream.extensions["timeout"]["read"] = settings.request_timeout_seconds
        return await app.state.client.send(upstream, stream=True)

    def stream_response(upstream):
        async def chunks():
            try:
                async for chunk in upstream.aiter_raw():
                    yield chunk
            finally:
                await upstream.aclose()

        response = StreamingResponse(chunks(), status_code=upstream.status_code,
                                     background=BackgroundTask(upstream.aclose))
        response.raw_headers = clean_headers(upstream.headers.raw)
        return response

    async def buffered(upstream):
        try:
            data = bytearray()
            async for chunk in upstream.aiter_bytes():
                data.extend(chunk)
                if len(data) > MAX_SEARCH_BYTES:
                    raise ValueError("Search response exceeds buffer limit")
            return bytes(data)
        finally:
            await upstream.aclose()

    async def original_payload(upstream):
        # Stop buffering large originals and stream the already-read prefix plus
        # the remainder. A buffer limit must not turn a valid response into 502.
        iterator = upstream.aiter_bytes()
        data = bytearray()
        async for chunk in iterator:
            data.extend(chunk)
            if len(data) > MAX_SEARCH_BYTES:
                async def remainder():
                    try:
                        yield bytes(data)
                        async for part in iterator:
                            yield part
                    finally:
                        await upstream.aclose()

                response = StreamingResponse(remainder(), status_code=upstream.status_code,
                                             background=BackgroundTask(upstream.aclose))
                response.raw_headers = [(k, v) for k, v in clean_headers(upstream.headers.raw)
                                        if k.lower() not in {b"content-encoding", b"content-length"}]
                return response
        await upstream.aclose()
        return bytes(data)

    @app.api_route("/{path:path}", methods=["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE"])
    async def proxy(request: Request, path: str):
        body, form = b"" if request.method in {"GET", "HEAD"} else None, None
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
        spec = detect_search(request.url.path, request.method,
                             list(request.query_params.multi_items()), form) if search_path else None
        terms = []
        if spec and len(spec.term) <= MAX_QUERY_LENGTH:
            try:
                terms = list(dict.fromkeys([spec.term] + indexer.resolve_query(spec.term)))
                terms = terms[:settings.max_query_variants]
            except Exception:
                log.exception("Query resolver unavailable; forwarding original search")
        try:
            original = await send(request, body=body, search=bool(spec and len(terms) > 1))
            if not spec or len(terms) <= 1 or original.status_code != 200:
                return stream_response(original)
            original_body = await original_payload(original)
            if isinstance(original_body, Response):
                return original_body
            try:
                # JSONP and errors are forwarded untouched. No search result can
                # be synthesized without a successful authenticated response.
                parse_payload(original_body, spec.kind)

                async def fetch(term):
                    query, expanded_form = spec.params(term, settings.max_search_results)
                    async with search_slots:
                        upstream = await send(request, query, expanded_form, body, search=True)
                        if upstream.status_code != 200:
                            await upstream.aclose()
                            raise ValueError("Expanded search failed")
                        return parse_payload(await buffered(upstream), spec.kind)

                results = await asyncio.gather(*(fetch(term) for term in terms), return_exceptions=True)
                if any(isinstance(result, BaseException) for result in results):
                    raise ValueError("Expanded search failed")
                merged, total = merge_payloads(results, spec, settings.max_search_results)
                response = Response(merged, status_code=200)
                response.raw_headers = clean_headers(original.headers.raw, changed=True)
                if total is not None:
                    response.raw_headers = [(k, v) for k, v in response.raw_headers
                                            if k.lower() not in {b"x-total-count", b"content-range"}]
                    response.raw_headers.append((b"x-total-count", str(total).encode()))
                response.raw_headers.append((b"content-length", str(len(merged)).encode()))
                return response
            except (ValueError, KeyError, TypeError, StopIteration, ET.ParseError,
                    DefusedXmlException, httpx.HTTPError):
                log.warning("Search expansion unavailable; returning original results")
                response = Response(original_body, status_code=original.status_code)
                response.raw_headers = clean_headers(original.headers.raw, changed=True)
                response.raw_headers.append((b"content-length", str(len(original_body)).encode()))
                return response
        except (httpx.HTTPError, ValueError):
            log.warning("Upstream request failed")
            return Response("Upstream unavailable", status_code=502)

    return app


app = create_app()
