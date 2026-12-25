"""Scoped, generation-pinned ID recall and caller-authorized ranking.

Catalog aliases are bound by bind_catalog_aliases during publication. Querying
their immutable alias_target rows on the lease avoids dictionary/version races.
"""

# 在单次 v5 SQLite 读租约上做曲库隔离的 ID 召回，并对上游水合核验后的记录重排。
# 查询期只认已随代次落库的 alias_target，绝不额外做未绑定词典的文本扩词，防止与发布版本错位。
import asyncio
import time
from contextvars import ContextVar
from dataclasses import replace
from weakref import WeakKeyDictionary

from app.catalog_models import CandidateSet, EntityRef, SearchRequest
from app.query_work import QueryBudget, query_worker
from app.search_rank import rank_ids
from app.search_recall import RecallControl, evidence_points, recall_ids
from app.subsonic_contract import Candidate

_search_limits = WeakKeyDictionary()
weak_recall_enabled = ContextVar("m3_weak_recall_enabled", default=True)


def _search_slot():
    """One shared budget for active recall and hydration phases per worker."""
    loop = asyncio.get_running_loop()
    if loop not in _search_limits:
        _search_limits[loop] = asyncio.Semaphore(4)
    return _search_limits[loop]


class _Candidate(Candidate):
    # Preserve the frozen six-field wire contract and its __dict__. References
    # contain catalog facts only, and live for exactly one request.
    __slots__ = ('catalog', 'hit', 'source')


def recall(reader, *, aliases=None, batch_enabled=False):
    """Bind a source-specific reader; unbound text aliases are never expanded."""
    # aliases may identify the published dictionary, but cannot create a second
    # unbound query expansion channel. Only alias_target on the lease is read.

    async def service(req, scope, deadline):
        if req.op == 'search' and not (req.query or any(
                req.filters.get(k) for k in ('any', 'title', 'artist', 'album'))):
            return None
        if not scope.target:
            return ()
        if not scope.target <= scope.allowed:
            return None
        if scope.target != scope.allowed and not batch_enabled:
            # 未开启批量 resolve 时无法把单库过滤精确下推给旧水合口，直接返回 None 交回透传
            return None

        def collect():
            budget = QueryBudget(soft_ms=60 if weak_recall_enabled.get() else 0)
            control = RecallControl(budget)
            hits = []
            # control disables the legacy fallback and bounds SQLite lock waits.
            with reader.read_lease(control=control) as lease:
                if not lease.generation_id or not lease.revision:
                    return None
                for group, page in req.groups.items():
                    if not page.count and req.op != 'search':
                        continue
                    control.check()
                    kind = 'song' if group == 'match' else group
                    window = (64 if batch_enabled else 24) if req.op == 'search' else min(
                        page.offset + page.count + 2, 300)
                    request = SearchRequest(
                        req.query or req.filters.get('any') or req.filters.get('title')
                        or req.filters.get('artist') or req.filters.get('album') or '',
                        library_ids=tuple(sorted(scope.target)), limit=window, kind=kind)
                    if hasattr(lease, 'search_ids'):
                        found = lease.search_ids(request, budget=budget)
                    elif getattr(lease, 'scope', None) is not None:
                        found = recall_ids(lease, request, control)
                    else:
                        # A legacy/native adapter cannot prove v5 scope semantics.
                        return None
                    if (found.generation_id != lease.generation_id
                            or found.revision != lease.revision
                            or found.stop_reason in {'hard', 'unavailable'}):
                        # 租约内代次/修订号漂移或触发硬超时，整次放弃本地召回退回上游原搜索
                        return None
                    projected = []
                    for hit in found.hits:
                        if hit.kind != kind:
                            continue
                        evidence = tuple(e for e in hit.evidence
                                         if e.library_id in scope.target)
                        libraries = {e.library_id for e in evidence}
                        if hit.library_id in scope.target:
                            libraries.add(hit.library_id)
                        if not libraries or (kind != 'artist'
                                             and hit.library_id not in scope.target):
                            continue
                        release = hit.release
                        if release is not None and release.library_id not in scope.target:
                            release = None
                        mains = tuple(e for e in hit.main_artists
                                      if e.library_id in scope.target)
                        local = replace(hit, evidence=evidence, release=release,
                                        main_artists=mains,
                                        main_artists_complete=(hit.main_artists_complete
                                                               and mains == hit.main_artists))
                        score = max((evidence_points(kind, e) for e in evidence), default=0)
                        original = any(e.match_type in {'exact', 'simplified', 'traditional'}
                                       for e in evidence)
                        projected.append((not original, -score, hit.entity_id,
                                          local, tuple(sorted(libraries))))
                    projected.sort(key=lambda item: item[:3])
                    catalog = replace(found, hits=tuple(item[3] for item in projected))
                    for _, negative_score, _, hit, libraries in projected[:window]:
                        candidate = _Candidate(kind, hit.entity_id,
                                               hit.release.relation_id if hit.release else None,
                                               libraries, len(hits),
                                               float(max(0, min(1, -negative_score / 100))))
                        object.__setattr__(candidate, 'source', getattr(
                            getattr(lease, 'manifest', None), 'source_identity', None))
                        object.__setattr__(candidate, 'hit', hit)
                        object.__setattr__(candidate, 'catalog', catalog)
                        hits.append(candidate)
            return tuple(hits)

        async with asyncio.timeout_at(deadline), _search_slot():
            return await query_worker(collect, timeout=max(0, deadline - time.monotonic()))

    return service


def rank_verified(rows, scope, budget=None, *, candidates=()):
    """Only verified identity and relationship proofs can affect public order."""
    rows = tuple(rows)
    by_ref = {EntityRef(row.kind, row.id): row for row in rows}
    authorized = frozenset(by_ref)

    def evidence_allowed(hit, evidence):
        row = by_ref.get(EntityRef(hit.kind, hit.entity_id))
        if row is None or evidence.library_id not in scope.target:
            return False
        libraries = row.proof.get('libraries')
        if libraries and evidence.library_id not in libraries:
            return False
        if evidence.relation_id is None:
            return True
        # Album and artist IDs occupy different namespaces. A matching string
        # in another relationship must never authorize this evidence.
        if evidence.field == 'album':
            return (hit.kind == 'song' and evidence.role is None
                    and row.payload.get('albumId') == evidence.relation_id)
        if evidence.field != 'artist' or hit.kind not in {'song', 'album'}:
            return False
        roles = row.proof.get('relation_roles')
        if roles is not None:
            return (evidence.relation_id, evidence.role) in roles
        # Legacy injected proofs without role metadata describe artist edges.
        return evidence.relation_id in row.proof.get('relations', ())

    originals = [c for c in candidates if isinstance(c, _Candidate)]
    if originals:
        catalogs = [c.catalog for c in originals]
        if len({(c.generation_id, c.revision) for c in catalogs}) != 1:
            # 候选混杂了不同代次或修订号时拒绝重排，防止跨快照拼出错位证据
            return None
        hits = []
        for candidate in originals:
            hit = candidate.hit
            row = by_ref.get(EntityRef(hit.kind, hit.entity_id))
            if row is not None and 'relation_roles' in row.proof:
                # Individual credits do not prove a complete recording identity.
                mains = {key for key, role in row.proof['relation_roles'] if role == 'main'}
                complete = (row.proof.get('main_artists_complete') is True
                            and mains == {edge.relation_id for edge in hit.main_artists})
                hit = replace(hit, main_artists_complete=hit.main_artists_complete and complete)
            hits.append(hit)
        source = replace(catalogs[0], hits=tuple(hits))
    else:
        source = CandidateSet()
    ranked = rank_ids(source, authorized_ids=authorized,
                      evidence_allowed=evidence_allowed, budget=budget)
    if ranked.truncated:
        return None
    return tuple(by_ref[ref] for ref in ranked.ids if ref in by_ref)
