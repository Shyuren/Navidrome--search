"""Current caller only. Never use the index to fill an upstream response."""

import json
from collections.abc import Mapping
from dataclasses import replace

from app.catalog_models import SearchRequest
from app.m4_sync.isolation import CONTROL, classify, match, safe
from app.native_hydrate import hydrate_native_by_ids, native_get, native_url
from app.native_search import parse_envelope
from app.subsonic_candidates import _Candidate
from app.subsonic_codec import ENTITY_FIELDS

from .wire import has_credentials, require


def unsafe_copy(value):
    if isinstance(value, Mapping):
        return any(unsafe_copy(k) or unsafe_copy(v) for k, v in value.items())
    if isinstance(value, (tuple, list)):
        return any(map(unsafe_copy, value))
    return isinstance(value, str) and (CONTROL.search(value) or has_credentials(value))


def public_payload(reader, catalog, hit, payload, *, native_album=False):
    snap = reader.snapshot(catalog)
    current = [item for item in snap.approvals if (
        item.get("generation"), item.get("revision"), item.get("seq"), item.get("epoch")
    ) == (catalog.generation_id, int(catalog.revision), snap.sequence, snap.epoch)]
    owner = snap.source.source_key
    approval = match(current, owner, hit.library_id, hit.kind, hit.entity_id)
    row = dict(payload)
    field = "title" if hit.kind == "song" else "name"
    state, name, aliases = classify(row[field], hit.kind, approval)
    require(name is not None)
    if state == "S":
        require(snap.term.casefold() in {term.casefold() for term in [name, *aliases]})
    row[field] = name
    for key, value in tuple(row.items()):
        if not unsafe_copy(value) and not unsafe_copy(key):
            continue
        if native_album and key not in {
            "id", "name", "libraryId", "library_id", "musicFolderId",
            "artistId", "albumArtistId", "albumId", "artists",
        }:
            # Omit the entire optional field, including any nested copies.
            del row[key]
        elif key in {"album", "albums", "sortAlbumName"}:
            album = match(current, owner, hit.library_id, "album", row.get("albumId"))
            require(album.get("shape") == "space-90" and safe(album.get("current_name")))
            if key == "album":
                row[key] = album["current_name"]
            else:
                del row[key]
        elif state in {"S", "C"} and key.startswith("sort"):
            del row[key]
        else:
            raise ValueError("unverified metadata")
    return row


def verified_xml(reader, catalog, body):
    from defusedxml.ElementTree import fromstring

    marker = b"\x10" * 3
    require(body.count(marker) == 1)
    left, right = body.split(marker)
    require(b' title="' in left and b'"' not in left.rsplit(b' title="', 1)[1])
    require(not left[-1:].isspace() and not right[:1].isspace())
    clean = left + b" " + right
    root = fromstring(clean, forbid_dtd=True)
    song, = root
    require(song.tag.rsplit("}", 1)[-1] == "song" and "title" in song.attrib)
    hit, = [item for item in catalog.hits if item.kind == "song" and item.entity_id == song.get("id")]
    require(str(hit.library_id) == song.get("musicFolderId"))
    snap = reader.snapshot(catalog)
    item = match(snap.approvals, snap.source.source_key, hit.library_id, "song", hit.entity_id)
    require(item.get("shape") == "inner10x3" and item.get("generation") == catalog.generation_id
            and item.get("revision") == int(catalog.revision) and item.get("seq") == snap.sequence
            and item.get("epoch") == snap.epoch)
    return clean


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
            # A Work-KB writer is attached to the authorized song itself.
            if hit.kind == "song" and e.route == "work_kb" and e.role == "writer":
                valid.append(i)
            elif e.role in (None, "title", "version") or (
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
        # Drop non-rendered extensions (paths, comments, contributors, etc.)
        # before checking public copies. Keep all identity and album evidence.
        fields = ENTITY_FIELDS[row.kind] | {
            "albumArtistId", "albumArtist", "albums", "sortAlbumName", "musicFolderId",
        }
        payload = {k: v for k, v in row.payload.items() if k in fields}
        row = replace(row, payload=public_payload(reader, catalog, hit, payload))
        roles = row.proof.get("relation_roles", ())
        refs.update(dependencies(row.kind, row.payload, roles))
        accepted.append((i, proofs(hit, row.payload, roles), False))
        by_key[key] = row
    order = reader.rank(catalog, accepted)
    return tuple(by_key[r.kind, r.upstream_id] for r in order.ids), refs


async def recall(reader, req, scope, batch, state, *, wide=False):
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
    wide = wide and req.op in {"search2", "search3"}
    cap = 64 if batch or wide else 24
    # Recall more IDs than we hydrate so sparse groups can be exhausted.
    limit = 300 if wide else min(sum(windows.values()), cap)
    request = SearchRequest(q, library_ids=tuple(scope.target), limit=limit)
    catalog = await reader.run(reader.search_candidates, request, kinds=list(windows))
    if not catalog.generation_id:
        return None
    state.update(snapshot=catalog, refs=set())
    if catalog.truncated and (not wide or not catalog.hits):
        return None
    required = {k: n - 2 for k, n in windows.items()}
    if wide:
        spare = max(0, cap - sum(required.values()))
        for k in windows:
            extra = min(2, spare)
            windows[k] = min(24, required[k] + extra)
            spare -= extra
    # Only soft/forms allow sparse groups. Local overflow still requires a
    # full window before and after authorization and rank.
    cut = reader.snapshot(catalog).cut if catalog.truncated else frozenset()
    sparse = bool(cut) and cut <= {"soft", "forms"}
    state["required"] = required.copy() if catalog.truncated and not sparse else {}
    candidates = []
    for i, h in enumerate(catalog.hits):
        if windows[h.kind] <= 0:
            state["required"][h.kind] = required[h.kind]
            continue
        if len(candidates) >= cap:
            return None
        windows[h.kind] -= 1
        c = _Candidate(h.kind, h.entity_id, None, (h.library_id,), i, 0.0)
        object.__setattr__(c, "catalog", catalog)
        object.__setattr__(c, "source", reader.source_identity)
        object.__setattr__(c, "hit", h)
        candidates.append(c)
    if any(sum(c.kind == k for c in candidates) < n for k, n in state["required"].items()):
        return None
    return tuple(candidates)


def native_proof(row, hit, configured, requested):
    libraries = [str(row[k]) for k in ("musicFolderId", "libraryId", "library_id") if k in row]
    require(not {"libraries", "libraryIds", "library_ids", "musicFolderIds", "library"} & row.keys())
    if libraries:
        require(set(libraries) == {str(hit.library_id)})
    else:
        require(hit.kind == "artist" and configured and len(configured) == 1
                and hit.library_id in configured and requested == (hit.library_id,))
    roles = tuple((a["id"], a.get("role")) for a in row.get("artists", ()))
    return roles, dependencies(hit.kind, row, roles)


async def native(reader, client, settings, spec, headers, terminal, budget):
    libraries = tuple(settings.m3_library_ids or ()) or None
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
            by_id = {}
            for row in initial.entities:
                index, hit = hits[row["id"]]
                roles, dependencies_ = native_proof(row, hit, settings.m3_library_ids, libraries)
                row = public_payload(reader, catalog, hit, row, native_album=hit.kind == "album")
                by_id[hit.entity_id] = row
                refs.update(dependencies_)
                accepted.append((index, proofs(hit, row, roles), False))
            ranked = await reader.run(reader.rank, catalog, accepted)
            final = await batch()
            require(final.entities == initial.entities)
            response_headers = final.headers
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
