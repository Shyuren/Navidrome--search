"""Current caller only. Never use the index to fill an upstream response."""

import json
from collections import Counter
from collections.abc import Mapping
from dataclasses import replace

from app.catalog_models import SearchRequest
from app.m4_sync.isolation import CONTROL, classify, match, safe
from app.native_hydrate import hydrate_native_by_ids, native_get, native_url
from app.native_search import parse_envelope
from app.subsonic_candidates import _Candidate
from app.subsonic_codec import ENTITY_FIELDS

from .wire import has_credentials, require


# 递归检查键值与嵌套容器，命中控制字符或凭据痕迹即标不安全，防旧副本带出脏字
def unsafe_copy(value):
    if isinstance(value, Mapping):
        return any(unsafe_copy(k) or unsafe_copy(v) for k, v in value.items())
    if isinstance(value, (tuple, list)):
        return any(map(unsafe_copy, value))
    return isinstance(value, str) and (CONTROL.search(value) or has_credentials(value))


# 回填单行逐字段核验：只认同代审批，S 态须按安全名/别名命中，无法证安直接抛错丢弃整次增强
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


# 专处理 inner10x3 歌曲回源 XML：确认三个 U+0010 恰在 title 内替换后，再反核 ID、库号与同代审批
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


# 核对召回证据与回填实体的关联归属，关系证据必须在实体的专辑 ID 或角色边中对上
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


# 裁剪掉非渲染扩展字段并经 public_payload 清洗后，再交 Rust 按验证通过的证据排序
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


# 跨类配额截断时拆成歌曲与非歌曲两路同代重查；两路都未截断且覆盖原命中集合才替换
async def split_quota(reader, request, windows, state):
    """Replace a shared cut only with two complete, generation-pinned searches."""
    original = state["snapshot"]
    anchor = reader.snapshot(original)
    parts = []
    state["parts"] = parts
    for kinds in (["song"], [k for k in windows if k != "song"]):
        # The original is still pinned. Never nest optional leases here.
        part = await reader.run(reader.search_candidates, request, kinds=kinds, expand=False)
        parts.append(part)
        if part.truncated or (part.generation_id, part.revision) != (
            original.generation_id, original.revision
        ):
            return None
        snap = reader.snapshot(part)
        if (snap.sequence, snap.epoch, snap.route, snap.source, snap.approvals) != (
            anchor.sequence, anchor.epoch, anchor.route, anchor.source, anchor.approvals
        ):
            return None
    # Keep the original catalog until both replacement leases have been checked.
    reader.snapshot(original)
    recovered = {(h.kind, h.entity_id, h.library_id) for part in parts for h in part.hits}
    if any((h.kind, h.entity_id, h.library_id) not in recovered for h in original.hits):
        return None
    return parts


# 按各组必需页窗口召回候选并按余量补最多 2 条拒权位；超读预算或非 soft/forms 缺页即回退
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
    cut = reader.snapshot(catalog).cut if catalog.truncated else frozenset()
    catalogs = [catalog]
    if catalog.truncated and not cut:
        return None
    # 先拿原命中估算各组必需读取下界，已超 cap 直接回退，避免白做两次 split_quota 查询
    if wide and cut == {"quota"} and "song" in windows and len(windows) > 1:
        # A valid split must retain every original hit. If even this lower
        # bound exceeds the read budget, two more searches cannot recover it.
        seen = Counter(h.kind for h in catalog.hits)
        if sum(min(seen[k], end) for k, end in required.items()) > cap:
            return None
        catalogs = await split_quota(reader, request, windows, state)
        if not catalogs:
            return None
        cut = frozenset()
    hits = [(part, hit) for part in catalogs for hit in part.hits]
    if wide:
        # 稀疏分组只占用实际候选数。先保留偏移前缀和整页，再分配拒权补位，
        # 避免大页挤掉其他分组的必需读取。截断证明仍在选取及排序后分别检查。
        available = Counter(hit.kind for _, hit in hits)
        windows = {k: min(n, available[k]) for k, n in required.items()}
        spare = cap - sum(windows.values())
        if spare < 0:
            return None
        for k in windows:
            extra = min(2, available[k] - windows[k], spare)
            windows[k] += extra
            spare -= extra
    # Only soft/forms allow sparse groups. Local overflow still requires a
    # full window before and after authorization and rank.
    sparse = bool(cut) and cut <= {"soft", "forms"}
    state["required"] = required.copy() if cut and not sparse else {}
    candidates = []
    for i, (part, h) in enumerate(hits):
        if windows[h.kind] <= 0:
            state["required"][h.kind] = required[h.kind]
            continue
        if len(candidates) >= cap:
            return None
        windows[h.kind] -= 1
        c = _Candidate(h.kind, h.entity_id, None, (h.library_id,), i, 0.0)
        object.__setattr__(c, "catalog", part)
        object.__setattr__(c, "source", reader.source_identity)
        object.__setattr__(c, "hit", h)
        candidates.append(c)
    if any(sum(c.kind == k for c in candidates) < n for k, n in state["required"].items()):
        return None
    return tuple(candidates)


# 核对原生回填行的单库归属并拒绝多库字段；仅单库配置下允许艺人行省略库号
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


# 原生增强入口：排序前后双回填比对实体一致性，最后在 commit_guard 围栏内序列化输出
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
            # 空命中若带显式库过滤或结果被截断，不能靠 keepalive 证明空页，直接抛错回退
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
