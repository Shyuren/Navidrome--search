"""Bounded typed reads with per-request proofs and cancellation-safe slots."""

import asyncio
import inspect
import time
from collections import defaultdict
from dataclasses import dataclass
from weakref import WeakKeyDictionary

import httpx

from app.query_work import query_deadline
from app.subsonic_auth import authorize
from app.subsonic_batch import BatchRequest, valid_id
from app.subsonic_candidates import _search_slot, rank_verified
from app.subsonic_codec import AUTH_KEYS, decode_budget, decode_objects
from app.subsonic_contract import Result, Scope, UpstreamRequest, Verified

SEARCH_CONCURRENCY = 4
ID_PARALLEL = SUBSONIC_ID_PARALLEL = 6
ID_GLOBAL = SUBSONIC_ID_GLOBAL = 12
READ_LIMIT = SUBSONIC_READ_LIMIT = 24
_limits = WeakKeyDictionary()
_KINDS = ('artist', 'album', 'song')


def _slots():
    loop = asyncio.get_running_loop()
    if loop not in _limits:
        _limits[loop] = (_search_slot(),
                         asyncio.Semaphore(ID_GLOBAL))
    return _limits[loop]


@dataclass(frozen=True)
class Read:
    kind: str
    id: str
    expected_keys: tuple[str, ...]
    include_self: bool = False


# 先轮询排满各组必需页再分拒权补位；同专辑命中 2 首及以上歌曲时合并为一次 getAlbum 读取
def plan(req, scope, candidates, budget=READ_LIMIT, *, wide=False):
    """Select each group's window in arrival order, rotate, then coalesce albums."""
    if type(budget) is not int or budget < 0:
        raise ValueError('Invalid read budget')
    groups, seen = {}, set()
    for candidate in candidates:
        if candidate.kind not in _KINDS or not valid_id(candidate.id):
            raise ValueError('Invalid candidate identity')
        if candidate.album_id is not None and not valid_id(candidate.album_id):
            raise ValueError('Invalid album identity')
        key = (candidate.kind, candidate.id)
        if key in seen:
            continue
        seen.add(key)
        if not set(candidate.library_ids) & scope.target:
            continue
        group = groups.setdefault(candidate.kind, [])
        page = req.groups.get('match' if req.op == 'search' else candidate.kind)
        if page is not None and len(group) < (READ_LIMIT if req.op == 'search'
                                              else page.offset + page.count + 2):
            group.append(candidate)
    ordered = []
    # Required page windows have priority over the two spare reads per group.
    for spare in (False, True):
        windows = {}
        for kind, group in groups.items():
            page = req.groups['match' if req.op == 'search' else kind]
            end = READ_LIMIT if req.op == 'search' else page.offset + page.count
            windows[kind] = group[end:] if spare else group[:end]
        while any(windows.values()):
            for group in windows.values():
                if group:
                    ordered.append(group.pop(0))
    albums = defaultdict(list)
    own_albums = {c.id for c in ordered if c.kind == 'album'}
    for candidate in ordered:
        if candidate.kind == 'song' and candidate.album_id:
            albums[candidate.album_id].append(candidate.id)
    aggregate = {album: tuple(ids) for album, ids in albums.items() if len(ids) >= 2}
    reads, emitted = [], set()
    for candidate in ordered:
        if candidate.kind == 'song' and candidate.album_id in aggregate:
            read = Read('album', candidate.album_id, aggregate[candidate.album_id],
                        candidate.album_id in own_albums)
        elif candidate.kind == 'album' and candidate.id in aggregate:
            read = Read('album', candidate.id, aggregate[candidate.id], True)
        else:
            read = Read(candidate.kind, candidate.id, (candidate.id,))
        key = (read.kind, read.id)
        if key not in emitted:
            emitted.add(key)
            reads.append(read)
            if len(reads) >= min(64 if wide else READ_LIMIT, budget):
                break
    return tuple(reads) if budget else ()


class _Revoked(ValueError):
    pass


# 401/403 或 Subsonic 鉴权/目录错误码视作权限撤销，立即抛 _Revoked 中止整轮回填
def _envelope(wire):
    if wire.status in {401, 403}:
        raise _Revoked('Caller authorization changed')
    root, _ = decode_objects(wire)
    if root['status'] != 'ok':
        if str(root.get('error', {}).get('code')) in {'10', '20', '30', '40', '41', '50', '70'}:
            raise _Revoked('Caller authorization changed')
        raise ValueError('Read failed')
    return root


# 校验回填对象 ID、类型与目录归属，并剥离未作用域证明的子容器和汇总计数
def _object(kind, ident, payload, scope, configured=None):
    if not isinstance(payload, dict) or payload.get('id') != ident:
        raise ValueError('Read identity mismatch')
    name = payload.get('title' if kind == 'song' else 'name')
    if not isinstance(name, str) or not name.strip():
        raise ValueError('Required read fields')
    if kind == 'song' and payload.get('isDir') in {True, 'true'}:
        raise ValueError('Read type mismatch')
    if kind != 'song' and payload.get('isDir') in {False, 'false'}:
        raise ValueError('Read type mismatch')
    library = payload.get('musicFolderId')
    libraries = ()
    if 'musicFolderId' in payload:
        try:
            if isinstance(library, bool) or str(int(library)) != str(library):
                raise ValueError('Library type')
            libraries = (int(library),)
        except (ValueError, TypeError) as exc:
            raise ValueError('Library proof') from exc
        if not set(libraries) <= scope.target:
            return None
    elif scope.target != scope.allowed:
        # Only the transactional batch protocol can prove a strict subset.
        raise ValueError('Unproven scoped object')
    elif len(scope.allowed) == 1 and scope.allowed == configured:
        libraries = tuple(scope.allowed)
    relations = [v for v in (payload.get('artistId'), payload.get('albumId')) if valid_id(v)]
    roles = []
    for edge in payload.get('artists', ()):
        if isinstance(edge, dict) and valid_id(edge.get('id')) and edge.get('role') in {
                'main', 'featured', 'album-artist', 'writer'}:
            relations.append(edge['id'])
            roles.append((edge['id'], edge['role']))
    cleaned = dict(payload)
    for key in ('song', 'album', 'artists', 'songCount', 'albumCount', 'totalTracks',
                'totalCount', 'childCount'):
        # Child containers and unscoped counts are never authorization proof.
        if (key in {'song', 'artists', 'totalTracks'} or key.endswith('Count')
                or isinstance(cleaned.get(key), (list, dict))):
            cleaned.pop(key, None)
    return Verified(kind, ident, cleaned, {
        'kind': kind, 'id': ident, 'libraries': libraries,
        'relations': tuple(relations), 'relation_roles': tuple(roles),
        'main_artists_complete': payload.get('mainArtistsComplete') in (True, 'true')})


# 校验单条读取响应；聚合读专辑时仅收取 expected_keys 内且 albumId 吻合的歌曲
def verify(read, wire, scope, *, single_album=False, configured=None):
    if read.kind not in _KINDS or not valid_id(read.id):
        raise ValueError('Invalid read')
    root = _envelope(wire)
    if (single_album and read.kind == "album" and read.expected_keys == (read.id,)
            and isinstance(root.get("song"), list)):
        # Unscoped siblings cannot prove any song, even with matching IDs.
        root = {k: v for k, v in root.items() if k != "song"}
    if set(root) & set(_KINDS) != {read.kind}:
        raise ValueError('Wrong read container')
    payload = root.get(read.kind)
    main = _object(read.kind, read.id, payload, scope, configured)
    aggregate = read.kind == 'album' and read.expected_keys != (read.id,)
    if not aggregate:
        return (main,) if main is not None else ()
    rows = payload.get('song', [])
    if not isinstance(rows, list):
        raise TypeError('Invalid album songs')
    found, seen = {}, set()
    for row in rows:
        if not isinstance(row, dict) or not valid_id(row.get('id')):
            raise ValueError('Invalid album song')
        if row['id'] in seen:
            raise ValueError('Duplicate album song')
        seen.add(row['id'])
        if row['id'] not in read.expected_keys or row.get('albumId') != read.id:
            continue
        verified = _object('song', row['id'], row, scope, configured)
        found[row['id']] = verified
    result = [found[key] for key in read.expected_keys if found.get(key) is not None]
    if read.include_self and main is not None:
        result.append(main)
    return tuple(result)


# 取消并彻底等待全部在途读取退出，即使外层再收到 CancelledError 也须等 IO 真正关闭
async def _drain(tasks):
    for task in tasks:
        if not task.done():
            task.cancel()
    joined = asyncio.gather(*tasks, return_exceptions=True)
    while not joined.done():
        try:
            await asyncio.shield(joined)
        except asyncio.CancelledError:
            continue
    joined.result()


def batch_auth_equivalent(req):
    """The batch form cannot replay header identities or ambiguous credentials."""
    if any(k.lower() in {'authorization', 'cookie'} for k, _ in req.auth.headers):
        return False
    pairs = [(k, v) for k, v in req.params + req.form if k in AUTH_KEYS]
    if len({k for k, _ in pairs}) != len(pairs):
        return False
    values = dict(pairs)
    return bool(values.get('u') and (
        (values.get('p') and not values.get('t') and not values.get('s'))
        or (values.get('t') and values.get('s') and not values.get('p'))))


def build_hydrate(transport, *, batch=None, revalidate=None, stock_verified=False,
                  edge_rank=None, wide=False, configured=None):
    """The transport owns stream cleanup; its await ends after real IO stops.

    Production catalog candidates default to fresh caller-only authorization;
    an injected revalidate returns Scope (or False), never administrator data.
    """

    async def hydrate(req, scope, candidates, deadline):
        if batch is not None and batch.enabled and not batch_auth_equivalent(req):
            return None
        if not scope.target <= scope.allowed:
            return Result({}, False, 'unavailable')
        # 严格子集库权限且未启用 batch 时无法由普通接口证明范围，返回 None 交由上层处理
        if scope.target != scope.allowed and not (batch and batch.enabled):
            # dispatch turns None into the original search2/3 or failed search.
            return None
        candidates = tuple(candidates)
        catalog_candidates = any(hasattr(c, 'hit') for c in candidates)
        if catalog_candidates and not (stock_verified or (batch and batch.enabled)):
            # T-11 may opt in only after the nonadministrator stock matrix.
            return None
        if not candidates or not scope.target:
            return Result({})
        search_slots, global_slots = _slots()
        local_slots = asyncio.Semaphore(ID_PARALLEL)
        expanded = wide and catalog_candidates and req.op in {'search2', 'search3'}
        reads = plan(req, scope, candidates, 64 if expanded else READ_LIMIT, wide=expanded)
        resolved, tasks = {}, []
        revoked, complete = False, True
        timed_out = False
        credentials = tuple((k, v) for k, v in dict(req.params + req.form).items()
                            if k in AUTH_KEYS)

        async def check_scope():
            if revalidate is None and not catalog_candidates:
                return
            value = (authorize(req, transport, deadline) if revalidate is None
                     else revalidate())
            if inspect.isawaitable(value):
                value = await value
            if (value is not True and (not isinstance(value, Scope)
                                      or value.allowed != scope.allowed
                                      or value.target != scope.target)):
                raise _Revoked('Scope changed')

        def decide(read, rows):
            if read.kind == 'album' and read.expected_keys != (read.id,):
                keys = [('song', key) for key in read.expected_keys]
                if read.include_self:
                    keys.append(('album', read.id))
            else:
                keys = [(read.kind, read.id)]
            by_key = {(row.kind, row.id): row for row in rows}
            for key in keys:
                resolved[key] = by_key.get(key)

        async def read_one(read):
            nonlocal revoked
            async with local_slots, global_slots:
                try:
                    await check_scope()
                    outbound = UpstreamRequest(
                        'GET', '/rest/get' + read.kind.title() + '.view',
                        credentials + (('id', read.id),), req.auth.headers)
                    wire = await transport(outbound)
                    rows = () if wire.status == 404 else verify(
                        read, wire, scope, single_album=edge_rank is not None,
                        configured=configured if catalog_candidates and revalidate is None else None)
                    if time.monotonic() < deadline:
                        decide(read, rows)
                except _Revoked:
                    revoked = True
                    raise

        token = decode_budget.set(req.decode_budget)
        try:
            async with asyncio.timeout_at(deadline):
                async with search_slots:
                    try:
                        await check_scope()
                        if batch is not None and batch.enabled:
                            distinct = {}
                            for candidate in candidates:
                                if candidate.kind in _KINDS:
                                    distinct.setdefault((candidate.kind, candidate.id), candidate)
                            selected = tuple(distinct.values())[:64]
                            request = BatchRequest(req.op, tuple(sorted(scope.target)),
                                                   *(tuple(c.id for c in selected if c.kind == kind)
                                                     for kind in ('song', 'album', 'artist')))
                            rows = await batch.resolve(request, credentials=credentials,
                                                       deadline=deadline)
                            found = {(row.kind, row.id): row for row in rows}
                            resolved.update({(c.kind, c.id): found.get((c.kind, c.id))
                                             for c in selected})
                        else:
                            queue = iter(reads)
                            pending = set()
                            while True:
                                # Bound live tasks as well as active upstream IO.
                                while len(pending) < ID_PARALLEL:
                                    read = next(queue, None)
                                    if read is None:
                                        break
                                    task = asyncio.create_task(read_one(read))
                                    tasks.append(task)
                                    pending.add(task)
                                if not pending:
                                    break
                                done, pending = await asyncio.wait(
                                    pending, return_when=asyncio.FIRST_COMPLETED)
                                for task in done:
                                    try:
                                        task.result()
                                    except _Revoked:
                                        raise
                                    except (TimeoutError, httpx.TimeoutException):
                                        complete = False
                                        timed_out = expanded
                                    except Exception:  # noqa: BLE001 -- failed read stays unresolved
                                        complete = False
                                # 单项超时后停止派发，仍复核权限并排空在途读取，拒权优先。
                                if timed_out:
                                    break
                                # WAN reads already reauthorize inside each slot. Avoid a
                                # serial folder round trip on every partial completion.
                                if not expanded:
                                    await check_scope()
                        await check_scope()
                    finally:
                        # Keep the search slot until every child has closed its IO.
                        await _drain(tasks)
        except _Revoked:
            revoked = True
        except TimeoutError:
            complete = False
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 -- optional enhancement fails closed
            return Result({}, False, 'unavailable')
        finally:
            decode_budget.reset(token)
        if revoked:
            return Result({}, False, 'unavailable')
        if timed_out:
            return Result({}, False, 'timeout')
        rows, seen = [], set()
        for candidate in candidates:
            key = (candidate.kind, candidate.id)
            if key in seen:
                continue
            seen.add(key)
            if key not in resolved:
                complete = False
                break
            if resolved[key] is not None:
                rows.append(resolved[key])
        if time.monotonic() >= deadline:
            complete = False
        # 目录候选只要有任意一项未决就整批关闭，避免未决项本该排在前面导致页序失真
        if catalog_candidates:
            # Unresolved candidates may outrank/fold any decided item.
            if not complete:
                return Result({}, False, 'unavailable')
            inherited = query_deadline.get()
            rank_token = query_deadline.set(min(deadline, inherited)
                                            if inherited is not None else deadline)
            try:
                if edge_rank:
                    rows = await edge_rank(rows)
                else:
                    rows = rank_verified(rows, scope, candidates=candidates)
            finally:
                query_deadline.reset(rank_token)
            if rows is None:
                return Result({}, False, 'unavailable')
            if time.monotonic() >= deadline:
                return Result({}, False, 'unavailable')
        groups = defaultdict(list)
        for row in rows:
            groups['match' if req.op == 'search' else row.kind].append(row)
        return Result(dict(groups), complete, 'complete' if complete else 'incomplete')

    return hydrate
