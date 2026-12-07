"""Streaming reverse proxy and authenticated search expansion.

Only search responses are buffered. Every expanded query is sent with the
caller's credentials, so the index never supplies records to the caller.
"""

import asyncio
import copy
import json
import logging
import time
from collections import defaultdict
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from urllib.parse import parse_qsl, quote, urlencode
from xml.etree import ElementTree as ET

import httpx
from defusedxml.common import DefusedXmlException
from defusedxml.ElementTree import fromstring as safe_xml
from fastapi import FastAPI, Request
from starlette.background import BackgroundTask
from starlette.responses import Response, StreamingResponse

from app.access_log import install_log_redaction
from app.ai_aliases import AIAliases
from app.config import Settings
from app.indexer import SearchIndexer, set_default_indexer, strip_query_quotes
from app.query_work import query_deadline, query_worker
from app.search_ranking import WorkEntity, contains_phrase, normalized_text, rank_songs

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
MAX_SEARCH_BYTES = 16 * 1024 * 1024
MAX_QUERY_LENGTH = 256
MAX_FORM_BYTES = 64 * 1024
MAX_WORK_DETAILS = 96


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
    entity: str | None = None
    filter_param: str | None = None

    def params(self, term, limit, *, oversample=False):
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
                count = min(limit, self.value(group + "Offset", 0) + self.value(group + "Count", 20))
                if oversample and group == "song" and self.value("songCount", 20) > 0:
                    count = min(limit, max(count, min(max(count * 2, 50), 100)))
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
        values = dict(items or [])
        keys = ["query"] if subsonic else [
            "title" if NATIVE_PATHS[path] == "songs" else "name", "q", "query"
        ]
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
                              location, query, form, entity=NATIVE_PATHS.get(path))
        if native:
            for filter_param in ("filter", "_filter"):
                try:
                    data = json.loads(values.get(filter_param, "null"))
                except (ValueError, TypeError):
                    continue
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


def filter_work_payload(payload, targets, entities=()):
    """Filter before ID deduplication so another valid source can retain a song."""
    if not targets and not entities:
        return payload

    def matches(item):
        return any(target.matches(item) for target in targets) or any(
            contains_phrase(normalized_text(item.get(field)), normalized_text(entity))
            for entity in entities for field in ("title", "album", "artist"))

    fmt, data = copy.deepcopy(payload)
    if fmt == "native":
        return fmt, [item for item in data if matches(item)]
    if fmt == "json":
        for key in RESULT_KEYS:
            result = data["subsonic-response"].get(key)
            if result is not None:
                for group in ("song", "match"):
                    if group in result:
                        result[group] = [item for item in result[group]
                                         if matches(item)]
                # Directed song rules never contribute album/artist-only matches.
                for group in ("artist", "album"):
                    result.pop(group, None)
    else:
        for result in data:
            if result.tag.rsplit("}", 1)[-1] in RESULT_KEYS:
                for item in list(result):
                    if (item.tag.rsplit("}", 1)[-1] not in ("song", "match")
                            or not matches(item.attrib)):
                        result.remove(item)
    return fmt, data


def detail_payload(body, original, spec, resource_id, targets, *, album=False):
    """Validate authenticated detail responses before adding their songs."""
    fmt, data = original
    group = "match" if spec.kind == "legacy" else "song"
    if fmt == "native":
        records = [json.loads(body)]
    elif fmt == "json":
        response = json.loads(body)["subsonic-response"]
        resource = response.get("album" if album else "song")
        if (response.get("status") != "ok" or not isinstance(resource, dict)
                or str(resource.get("id")) != resource_id):
            raise ValueError("Unavailable detail")
        records = resource.get("song", []) if album else [resource]
    else:
        response = safe_xml(body)
        name = "album" if album else "song"
        resource = next((item for item in response if item.tag.rsplit("}", 1)[-1] == name), None)
        if response.get("status") != "ok" or resource is None or resource.get("id") != resource_id:
            raise ValueError("Unavailable detail")
        records = [song for song in resource if song.tag.rsplit("}", 1)[-1] == "song"] if album else [resource]

    found = {}
    for song in records:
        fields = song.attrib if fmt == "xml" else song
        id_ = str(fields.get("id"))
        if id_ in targets and targets[id_].matches(fields):
            found[id_] = song
    if not found:
        return None, found
    if fmt == "native":
        return (fmt, list(found.values())), found
    if fmt == "json":
        key = next(k for k in RESULT_KEYS if k in data["subsonic-response"])
        return (fmt, {"subsonic-response": {key: {group: list(found.values())}}}), found
    root = ET.Element(data.tag)
    key = next(item.tag for item in data if item.tag.rsplit("}", 1)[-1] in RESULT_KEYS)
    result = ET.SubElement(root, key)
    for song in found.values():
        song.tag = key.rsplit("}", 1)[0] + "}" + group if "}" in key else group
        result.append(song)
    return (fmt, root), found


def merge_payloads(payloads, spec, limit, *, titles=(), entities=(), work_first_page=0, core_ids=()):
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
        if spec.entity == "songs":
            items = rank_songs(items, spec.term, titles, entities, core_ids)
        if spec.entity == "songs" and "_sort" in params:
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
        start, count = spec.value(group + "Offset", 0), spec.value(group + "Count", 20)
        if group == "song" and start == 0 and count > 0:
            count = max(count, work_first_page)
        return start, count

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
            items = list(unique.values())
            if group in ("song", "match"):
                items = rank_songs(items, spec.term, titles, entities, core_ids)
            result[group] = items[:limit][start:start + count]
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
        items = list(unique.values())
        if group in ("song", "match"):
            items = rank_songs(items, spec.term, titles, entities, core_ids)
        for item in items[:limit][start:start + count]:
            result.append(copy.deepcopy(item))
    return ET.tostring(output, encoding="utf-8", xml_declaration=True), None


def create_app(settings=None, *, indexer=None, transport=None, ai_transport=None):
    settings = settings or Settings.from_env()
    install_log_redaction(settings.navidrome_user, settings.navidrome_password,
                          settings.ai_alias_api_key, settings.ai_alias_extra_headers_json,
                          settings.ai_alias_extra_body_json, *settings.ai_alias_extra_body_secrets,
                          *settings.ai_alias_extra_headers.values())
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

    @asynccontextmanager
    async def lifespan(app):
        install_log_redaction(settings.navidrome_user, settings.navidrome_password,
                              settings.ai_alias_api_key, settings.ai_alias_extra_headers_json,
                              settings.ai_alias_extra_body_json,
                              *settings.ai_alias_extra_body_secrets,
                              *settings.ai_alias_extra_headers.values())
        set_default_indexer(indexer)
        if isinstance(indexer, SearchIndexer):
            try:
                await indexer.initialize()
            except Exception as exc:  # noqa: BLE001 -- an optional index cannot stop proxy startup
                log.warning("Search index unavailable at startup (%s)", type(exc).__name__)
        async with httpx.AsyncClient(
            transport=transport, follow_redirects=False, trust_env=False,
            timeout=httpx.Timeout(settings.request_timeout_seconds, read=None),
        ) as client:
            app.state.client = client
            app.state.ai_aliases = (
                AIAliases(settings, indexer, transport=ai_transport)
                if settings.ai_alias_api_key and isinstance(indexer, SearchIndexer) else None
            )
            task = None
            if settings.navidrome_user and settings.navidrome_password:
                task = asyncio.create_task(indexer.run())
            else:
                log.warning("Index credentials unset; automatic index refresh disabled")
            try:
                yield
            finally:
                if task:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
                for pending in tuple(enhancements):
                    pending.cancel()
                await asyncio.gather(*tuple(enhancements), return_exceptions=True)
                if app.state.ai_aliases is not None:
                    await app.state.ai_aliases.close()
                if isinstance(indexer, SearchIndexer):
                    await asyncio.to_thread(indexer.close)
                set_default_indexer(None)

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.indexer = indexer
    search_slots = asyncio.Semaphore(settings.max_concurrent_searches)
    expansion_slots = asyncio.Semaphore(settings.max_concurrent_searches)
    enhancements = set()

    async def send(request, query=None, form=None, body=None, *, search=False, path=None):
        raw_path = request.scope.get("raw_path", request.url.path.encode()).decode("ascii")
        # Concatenation keeps // paths on the configured host (URL joining does not).
        url = settings.navidrome_url.rstrip("/") + (path or raw_path)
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
            except Exception as exc:  # noqa: BLE001 -- safe optional failure boundary
                log.warning("Upstream stream failed (%s)", type(exc).__name__)
                raise RuntimeError("Upstream stream failed") from None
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
                    except Exception as exc:  # noqa: BLE001 -- safe optional failure boundary
                        log.warning("Upstream stream failed (%s)", type(exc).__name__)
                        raise RuntimeError("Upstream stream failed") from None
                    finally:
                        await upstream.aclose()

                response = StreamingResponse(remainder(), status_code=upstream.status_code,
                                             background=BackgroundTask(upstream.aclose))
                response.raw_headers = [(k, v) for k, v in clean_headers(upstream.headers.raw)
                                        if k.lower() not in {b"content-encoding", b"content-length"}]
                return response
        await upstream.aclose()
        return bytes(data)

    @app.api_route("/healthz", methods=["GET", "HEAD"])
    @app.api_route("/healthz/", methods=["GET", "HEAD"])
    async def healthz():
        # Liveness is independent of Navidrome availability and index readiness.
        return {"status": "ok"}

    @app.get("/readyz")
    @app.get("/readyz/")
    async def readyz():
        try:
            status = await asyncio.to_thread(indexer.status)
        except Exception:  # noqa: BLE001 -- status must not expose internal errors or credentials
            status = {"ready": False, "counts": {"songs": 0, "artists": 0, "albums": 0},
                      "last_sync": None, "sync_status": "unavailable"}
        return Response(json.dumps(status), status_code=200 if status["ready"] else 503,
                        media_type="application/json")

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
        admitted = False
        original = None
        original_body = None
        deadline = None

        def fallback():
            response = Response(original_body, status_code=original.status_code)
            response.raw_headers = clean_headers(original.headers.raw, changed=True)
            response.raw_headers.append((b"content-length", str(len(original_body)).encode()))
            return response

        async def enhance(parsed):
            token = query_deadline.set(deadline)
            fetches = []
            try:
                async with asyncio.timeout(max(0, deadline - time.monotonic())):
                    work = None
                    suggestions = []
                    ai = app.state.ai_aliases
                    rules = None
                    if hasattr(indexer, "work_rules"):
                        rules = await query_worker(indexer.work_rules, spec.term, kind=spec.entity,
                                                   timeout=settings.local_query_timeout_seconds)
                    if rules is not None:
                        targets, _, complete = rules
                        if ai is not None and not complete and (
                                not targets or len(targets) < settings.ai_work_min_targets):
                            if targets:
                                # Leave time for a useful local response while an in-flight
                                # model request can still populate the cache for the next search.
                                with suppress(TimeoutError):
                                    async with asyncio.timeout(max(
                                            0.05, deadline - time.monotonic() - 1.5)):
                                        suggestions = await ai.expand(spec.term, known_work=True)
                            else:
                                suggestions = await ai.expand(spec.term)
                        wants_songs = (spec.kind == "native"
                                       or spec.value("count" if spec.kind == "legacy"
                                                     else "songCount", 20) > 0)
                        if wants_songs and (targets or isinstance(suggestions, dict)):
                            work = await query_worker(
                                indexer.resolve_work, spec.term, rules,
                                suggestions if isinstance(suggestions, dict) else None,
                                limit=min(settings.max_search_results, MAX_WORK_DETAILS),
                                timeout=settings.local_query_timeout_seconds)
                    elif ai is not None:
                        suggestions = await ai.expand(spec.term)
                    details = []
                    core_ids = []
                    if work is not None and work.song_ids:
                        async def hydrate(resource_id, targets, *, album=False):
                            # Preserve caller authentication and format in both parameter locations.
                            excluded = {"id", spec.key, "songCount", "songOffset", "artistCount",
                                        "artistOffset", "albumCount", "albumOffset", "count", "offset"}
                            query = [(k, v) for k, v in spec.query if k not in excluded]
                            form = ([(k, v) for k, v in spec.form if k not in excluded]
                                    if spec.form is not None else None)
                            path = "/rest/getAlbum.view" if album else "/rest/getSong.view"
                            if spec.kind == "native":
                                path = "/api/song/" + quote(resource_id, safe="")
                            else:
                                (form if form is not None else query).append(("id", resource_id))
                            try:
                                async with search_slots:
                                    response = await send(request, query, form, body, search=True, path=path)
                                    if response.status_code != 200:
                                        await response.aclose()
                                        return None, {}
                                    return detail_payload(await buffered(response), parsed, spec,
                                                          resource_id, targets, album=album)
                            except Exception:  # noqa: BLE001 -- optional authenticated detail
                                return None, {}

                        def schedule(resource_id, targets, *, album=False):
                            task = asyncio.create_task(hydrate(resource_id, targets, album=album))
                            fetches.append(task)
                            return task

                        album_groups = defaultdict(dict)
                        song_tasks = {}
                        album_tasks = {}
                        for id_, target in work.song_ids:
                            if (spec.kind != "native" and isinstance(target, WorkEntity)
                                    and target.album_id is not None):
                                album_groups[target.album_id][id_] = target
                            else:
                                song_tasks[id_] = schedule(id_, {id_: target})
                        for id_, group in album_groups.items():
                            if len(group) >= 3:
                                album_tasks[schedule(id_, group, album=True)] = group
                            else:
                                for song_id, target in group.items():
                                    song_tasks[song_id] = schedule(song_id, {song_id: target})

                        # Leave room for the merge, retaining details validated before the deadline.
                        async def collect(tasks):
                            if tasks:
                                done, pending = await asyncio.wait(
                                    tasks, timeout=max(0, deadline - time.monotonic() - 0.15))
                                for task in pending:
                                    task.cancel()
                                return done
                            return set()

                        completed_albums = await collect(album_tasks)
                        for task, targets in album_tasks.items():
                            if task not in completed_albums:
                                continue
                            payload, found = task.result()
                            if payload is not None:
                                details.append(payload)
                            for id_, target in targets.items():
                                if id_ not in found:
                                    song_tasks[id_] = schedule(id_, {id_: target})

                        done = await collect(song_tasks.values())
                        for id_, target in work.song_ids:
                            task = song_tasks.get(id_)
                            if task in done:
                                payload, _ = task.result()
                                if payload is not None:
                                    details.append(payload)
                                    if not isinstance(target, WorkEntity):
                                        core_ids.append(id_)
                    if details and (isinstance(suggestions, dict)
                                    or all(target.artist for target in work.targets)):
                        resolved = work
                    else:
                        resolved = await query_worker(
                            indexer.resolve_query, spec.term,
                            timeout=settings.local_query_timeout_seconds,
                            **({"kind": spec.entity} if spec.entity else {}))
                    terms = list(dict.fromkeys([spec.term] + resolved))[:settings.max_query_variants]
                    # The initial caller request also consumes the upstream budget.
                    query_budget = settings.max_query_variants - int(
                        not spec.can_reuse_original(spec.term, settings.max_search_results))
                    terms = terms[:query_budget]
                    ai_terms = set()
                    if not details and isinstance(suggestions, list):
                        for candidate in suggestions:
                            additions = (await query_worker(
                                indexer.candidate_terms, candidate, kind=spec.entity,
                                timeout=settings.local_query_timeout_seconds)
                                if spec.entity else [candidate])
                            for term in additions:
                                if term not in terms and len(terms) < query_budget:
                                    terms.append(term)
                                    ai_terms.add(term)
                    if len(terms) <= 1 and not details:
                        return fallback()

                    async def fetch(term):
                        targets = [target for target in getattr(resolved, "targets", ())
                                   if term != spec.term and contains_phrase(
                                       normalized_text(term), normalized_text(target))]
                        if (spec.can_reuse_original(term, settings.max_search_results)
                                or (details and resolved is work and term == spec.term)):
                            return filter_work_payload(parsed, targets)
                        query, expanded_form = spec.params(
                            term, settings.max_search_results, oversample=term != spec.term)
                        try:
                            async with search_slots:
                                upstream = await send(request, query, expanded_form, body, search=True)
                                if upstream.status_code != 200:
                                    await upstream.aclose()
                                    raise ValueError("Expanded search failed")
                                payload = parse_payload(await buffered(upstream), spec.kind)
                                return filter_work_payload(payload, targets)
                        except Exception:
                            if term in ai_terms:
                                return None
                            raise

                    broad = [asyncio.create_task(fetch(term)) for term in terms]
                    fetches.extend(broad)
                    results = await asyncio.gather(*broad)
                    if details:
                        results = [filter_work_payload(value, work.targets,
                                                       (*work.entities, spec.term))
                                   for value in results if value is not None]
                    results.extend(details)
                    merged, total = merge_payloads([r for r in results if r is not None], spec,
                                                   settings.max_search_results,
                                                   titles=work.titles if details else
                                                   (getattr(resolved, "titles", ()) or terms[1:]),
                                                   entities=work.entities if details else
                                                   getattr(resolved, "entities", ()),
                                                   core_ids=core_ids,
                                                   work_first_page=settings.work_first_page_songs
                                                   if details else 0)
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
            if not eligible:
                return stream_response(await send(request, body=body))
            await expansion_slots.acquire()
            admitted = True
            # Authentication always precedes optional work, including local and AI
            # queries. Give the original search its own bounded upstream budget.
            async with asyncio.timeout(settings.request_timeout_seconds):
                try:
                    original = await send(request, body=body, search=True)
                except (httpx.NetworkError, httpx.RemoteProtocolError):
                    # The recognized GET or buffered search form is read-only.
                    # Retry a broken connection once, before consuming a response.
                    original = await send(request, body=body, search=True)
                if original.status_code != 200:
                    return stream_response(original)
                try:
                    original_body = await original_payload(original)
                except BaseException:
                    await original.aclose()
                    raise
            if isinstance(original_body, Response):
                return original_body
            try:
                parsed = parse_payload(original_body, spec.kind)
            except (ValueError, TypeError, ET.ParseError, DefusedXmlException):
                return fallback()
            deadline = time.monotonic() + settings.search_enhancement_timeout_seconds
            task = asyncio.create_task(enhance(parsed))
            enhancements.add(task)

            def finished(done):
                enhancements.discard(done)
                expansion_slots.release()
                if not done.cancelled():
                    done.exception()

            task.add_done_callback(finished)
            admitted = False  # the real task now owns the slot
            try:
                return await asyncio.wait_for(asyncio.shield(task),
                                              max(0, deadline - time.monotonic()))
            except TimeoutError:
                # The enhancement owns the same deadline and its own cleanup.
                return fallback()
            except asyncio.CancelledError:
                task.cancel()
                raise
        except (httpx.HTTPError, ValueError, TimeoutError) as exc:
            log.warning("Upstream request failed (%s)", type(exc).__name__)
            return Response("Upstream unavailable", status_code=502)
        finally:
            if admitted:
                expansion_slots.release()

    return app


app = create_app()
