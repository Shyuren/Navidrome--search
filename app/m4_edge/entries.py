"""Current caller only. Never use the index to fill an upstream response."""

import json

from app.catalog_models import SearchRequest
from app.native_hydrate import hydrate_native_by_ids, native_get, native_url
from app.native_search import parse_envelope
from app.subsonic_candidates import _Candidate

from .wire import require


def dependencies(kind, row, roles):
    refs = {(kind, row["id"])}
    for name, target in (("albumId", "album"), ("artistId", "artist"), ("albumArtistId", "artist")):
        if row.get(name):
            refs.add((target, row[name]))
    refs.update(("artist", ident) for ident, _ in roles)
    return refs


def proofs(hit, row, roles):
    valid = []
    for i, e in enumerate(hit.evidence):
        if e.relation_id is None:
            if e.role in (None, "title", "version") or (
                e.role == "artist" and hit.kind == "artist"
            ):
                valid.append(i)
        elif (
            e.field == "album"
            and row.get("albumId") == e.relation_id
            or e.field == "artist"
            and (e.relation_id, e.role) in roles
        ):
            valid.append(i)
    return tuple(valid)


def rank_rows(reader, catalog, rows):
    accepted = []
    by_key = {}
    refs = set()
    positions = {(h.kind, h.entity_id): i for i, h in enumerate(catalog.hits)}
    for row in rows:
        key = row.kind, row.id
        require(key in positions and key not in by_key)
        i = positions[key]
        hit = catalog.hits[i]
        if hit.library_id not in row.proof.get("libraries", ()):
            continue
        roles = row.proof.get("relation_roles", ())
        refs.update(dependencies(row.kind, row.payload, roles))
        accepted.append((i, proofs(hit, row.payload, roles), False))
        by_key[key] = row
    order = reader.rank(catalog, accepted)
    return tuple(by_key[r.kind, r.upstream_id] for r in order.ids), refs


async def recall(reader, req, scope, batch, state):
    if scope.target != scope.allowed and not batch:
        return None
    if req.op != "search" and set(req.filters) - {"library_ids"}:
        return None
    q = req.query or next(
        (req.filters[k] for k in ("any", "title", "album", "artist") if k in req.filters), ""
    )
    if req.op == "search" and (set(req.filters) - {"library_ids", "any"}):
        return None
    windows = {
        ("song" if k == "match" else k): p.offset + p.count + 2
        for k, p in req.groups.items()
        if p.count
    }
    if not windows:
        return None
    limit = min(sum(windows.values()), 64 if batch else 24)
    request = SearchRequest(q, library_ids=tuple(scope.target), limit=limit)
    catalog = await reader.run(reader.search_candidates, request, kinds=list(windows))
    if not catalog.generation_id or catalog.truncated:
        if catalog.generation_id:
            await reader.discard(catalog)
        return None
    state.update(snapshot=catalog, refs=set())
    candidates = []
    for i, h in enumerate(catalog.hits):
        if windows[h.kind] <= 0:
            continue
        windows[h.kind] -= 1
        c = _Candidate(h.kind, h.entity_id, None, (h.library_id,), i, 0.0)
        object.__setattr__(c, "catalog", catalog)
        object.__setattr__(c, "source", reader.source_identity)
        object.__setattr__(c, "hit", h)
        candidates.append(c)
    return tuple(candidates)


def native_proof(row, hit):
    libraries = [str(row[k]) for k in ("musicFolderId", "libraryId", "library_id") if k in row]
    require(libraries and set(libraries) == {str(hit.library_id)})
    roles = tuple((a["id"], a.get("role")) for a in row.get("artists", ()))
    return roles, dependencies(hit.kind, row, roles)


async def native(reader, client, settings, spec, headers, terminal, budget):
    libraries = settings.m3_library_ids
    for k, v in spec.params:
        value = (
            v
            if k == "library_id"
            else parse_envelope(v).get("library_id")
            if k in {"_filters", "filter", "_filter"}
            else None
        )
        if value is not None:
            require(libraries is None or int(value) in libraries)
            libraries = (int(value),)
    require(libraries)
    req = SearchRequest(
        spec.term,
        kind=spec.kind,
        library_ids=tuple(libraries),
        limit=65,
        restrict_ids=spec.restrict_ids,
    )
    catalog = await reader.run(reader.search_candidates, req, budget=budget)
    require(catalog.generation_id)
    refs = set()
    common = {
        "headers": headers,
        "strip_auth_headers": settings.strip_auth_headers,
        "max_response_bytes": 2 * 1024 * 1024,
        "auth_terminal": terminal,
    }
    try:
        visible = []
        if not catalog.hits:
            require(not spec.has_library_filter and not catalog.truncated)
            status, _, response_headers = await native_get(
                client, url=native_url(settings.navidrome_url, "/api/keepalive/"), **common
            )
            require(status == 200)
        else:
            hits = {h.entity_id: (i, h) for i, h in enumerate(catalog.hits)}

            async def batch():
                result = await hydrate_native_by_ids(
                    client,
                    base_url=settings.navidrome_url,
                    entity=spec.kind + "s",
                    candidate_ids=list(hits),
                    params=spec.params,
                    budget=budget,
                    preserve_order=True,
                    complete=False,
                    **common,
                )
                require(result.status_code == 200)
                return result

            initial = await batch()
            accepted = []
            for row in initial.entities:
                index, hit = hits[row["id"]]
                roles, dependencies_ = native_proof(row, hit)
                refs.update(dependencies_)
                accepted.append((index, proofs(hit, row, roles), False))
            ranked = await reader.run(reader.rank, catalog, accepted)
            final = await batch()
            require(final.entities == initial.entities)
            response_headers = final.headers
            by_id = {row["id"]: row for row in final.entities}
            order = [ref.upstream_id for ref in ranked.ids]
            if spec.sort and spec.sort != "relevance":
                order = [key for key in by_id if key in order]
            visible = [by_id[key] for key in order]
            require(not (catalog.truncated or final.truncated) or len(visible) >= spec.end)

        def commit():
            with reader.commit_guard(catalog, refs):
                return json.dumps(
                    visible[spec.start : spec.end], ensure_ascii=False, allow_nan=False
                ).encode()

        return await reader.run(commit), visible, response_headers
    finally:
        await reader.discard(catalog)
