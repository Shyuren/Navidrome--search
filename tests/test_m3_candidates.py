"""M3 T-09 锁定红灯验收：Subsonic 作用域召回（app.subsonic_candidates）。

T-09 契约：``recall`` 只为本次请求可见的库范围召回候选，并且
- 整个召回（原词、正式人工别名、关联扩展、折叠、截断）pin 在同一个
  ``read_lease`` 的同一 generation/revision 上，绝不二次开租约或跨代混读；
- 库谓词由 ``library_projection`` 在召回/扩展/折叠/截断之前生效，
  库外高分命中既不能挤掉库内结果，也不能先截断再过滤造成少结果；
- 共享歌手按授权边重算 ``Candidate.library_ids`` 与 ``confidence``，
  未授权库的关系证据不得抬高排序；
- 正式人工别名先走同一 scope/budget，再按原词优先级稳定合并；
- ``Candidate`` 只携带读取规划所需信息，绝不携带任何用户态字段；
- M2 legacy 扩词、未带 library_ids 的 Native 召回等无法证明范围的通道关闭；
- 空 scope / 无候选直接空组，绝不发起读取。

T-09 模块尚未实现，因此所有 ``app.subsonic_candidates`` / ``app.search_rank``
导入都延迟到测试函数或 helper 内；模块缺失时每个用例都以函数体内的
``ModuleNotFoundError`` / ``AttributeError`` 清晰变红，收集阶段保持全绿。

被测入口：``app.subsonic_candidates.recall``。为支持依赖注入，T-09 需满足
二者之一（本文件用同一适配器兼容）：工厂式 ``recall(reader, *, aliases=None)``
返回 ``async (req, scope, deadline)`` 服务；或直接
``async recall(req, scope, deadline, *, reader, aliases=None)``。
``reader`` 暴露 ``read_lease()``（上下文管理器）与同步 ``search_ids(request, *,
budget=None)``；租约暴露 ``search_candidates(request)``、``search_ids(request, *,
budget=None)``、``generation_id``、``revision``。
"""

import inspect
import time
from contextlib import contextmanager
from dataclasses import dataclass, fields

CREDS = (("u", "listener"), ("t", "token"), ("s", "salt"),
         ("p", "enc:value"), ("c", "client"), ("v", "1.16.1"))
BASE_GENERATION = "gen-t09"
BASE_REVISION = "rev-t09"


# ---------------------------------------------------------------------------
# Frozen-contract helpers (imports stay lazy inside functions)
# ---------------------------------------------------------------------------

def deadline():
    return time.monotonic() + 5


def request_for(params, path="/rest/search3"):
    from urllib.parse import urlencode

    from app.subsonic_codec import parse
    from app.subsonic_contract import Request

    parsed = parse("GET", path, urlencode(list(params)).encode(), (), b"")
    assert isinstance(parsed, Request), parsed
    return parsed


def scope_for(allowed=(1,), target=None, explicit=False):
    from app.subsonic_contract import Meta, Scope

    resolved = tuple(allowed) if target is None else tuple(target)
    return Scope(frozenset(allowed), frozenset(resolved), explicit,
                 Meta(status="ok", version="1.16.1", type="navidrome",
                      server_version="0.64.2", open_subsonic=True))


def ev(term, *, match_type="exact", field="title", library=1, role=None,
       relation=None, span=(0, 2)):
    from app.catalog_models import MatchEvidence

    return MatchEvidence(span, term, "literal", match_type, field, role,
                         relation, library, 0)


def hit(kind, ident, *, library=1, evidence=(), release=None):
    from app.catalog_models import CandidateHit

    return CandidateHit(kind, ident, ident, library, tuple(evidence), (),
                        None, None, None, (), release, True)


def candidate_set(hits, *, generation_id, truncated=False):
    from app.catalog_models import CandidateSet

    return CandidateSet(hits=tuple(hits), generation_id=generation_id,
                        revision=BASE_REVISION, truncated=truncated,
                        stop_reason="cap" if truncated else "complete")


def ids(candidates, kind=None):
    return tuple(candidate.id for candidate in candidates
                 if kind is None or candidate.kind == kind)


# ---------------------------------------------------------------------------
# Fake reader / lease: one pinned generation per read_lease open
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class SearchCall:
    source: str
    request: object
    generation: str
    revision: str


class FakeLease:
    def __init__(self, reader, generation):
        self.reader = reader
        self.generation_id = generation
        self.revision = BASE_REVISION
        self.manifest = object()
        self.connection = None
        self.deletions = None

    def search_candidates(self, request):
        return self.reader.respond(request, self, "lease.search_candidates")

    def search_ids(self, request, *, budget=None):
        return self.reader.respond(request, self, "lease.search_ids")

    def evidence(self, entity_pk):
        return {"libraries": (), "edges": (), "forms": ()}


class FakeReader:
    """Synchronous fake of the v5 backend's lease and ID search surface."""

    def __init__(self, responder):
        self.responder = responder
        self.lease_opens = 0
        self.lease_closes = 0
        self.events = []
        self.calls = []
        self.legacy_expansions = 0
        self.native_recalls = 0

    def respond(self, request, lease, source):
        from app.catalog_models import SearchRequest

        assert isinstance(request, SearchRequest), (
            f"recall must translate to SearchRequest, got {type(request)!r}")
        assert request.library_ids is not None, (
            "unprovable scope must never reach the backend without library_ids")
        self.calls.append(SearchCall(source, request, lease.generation_id,
                                     lease.revision))
        self.events.append("search")
        return self.responder(request, lease.generation_id)

    @contextmanager
    def read_lease(self, *args, **kwargs):
        self.lease_opens += 1
        generation = f"{BASE_GENERATION}#{self.lease_opens}"
        lease = FakeLease(self, generation)
        self.events.append("open")
        try:
            yield lease
        finally:
            self.lease_closes += 1
            self.events.append("close")

    def search_ids(self, request, *, budget=None):
        # Production's backend.search_ids opens its own lease; emulate that so a
        # second, un-pinned call shows up as a distinct generation.
        with self.read_lease() as lease:
            return self.respond(request, lease, "reader.search_ids")

    def legacy_expand(self, *args, **kwargs):
        self.legacy_expansions += 1
        raise AssertionError("M2 legacy expansion must not run in M3 recall")

    def native_recall(self, *args, **kwargs):
        self.native_recalls += 1
        raise AssertionError("unproven Native recall must not run in M3 recall")


def catalog_responder(hits, *, enforce_libraries=True):
    """Emulate the backend: scope filter (library_projection) before LIMIT."""

    def respond(request, generation):
        rows = list(hits)
        kind = getattr(request, "kind", None)
        if kind is not None:
            rows = [row for row in rows if row.kind == kind]
        libraries = getattr(request, "library_ids", None)
        if enforce_libraries and libraries is not None:
            rows = [row for row in rows if row.library_id in set(libraries)]
        limit = getattr(request, "limit", 0)
        if isinstance(limit, int) and limit > 0:
            rows = rows[:limit]
        return candidate_set(rows, generation_id=generation)

    return respond


def recall_service(reader, *, aliases=None):
    """Bind the fake reader to T-09's recall entry under either injection style."""
    import app.subsonic_candidates as module

    entry = module.recall
    parameters = inspect.signature(entry).parameters
    positional = [name for name, parameter in parameters.items()
                  if parameter.kind in (parameter.POSITIONAL_ONLY,
                                        parameter.POSITIONAL_OR_KEYWORD)]
    direct = bool(positional) and positional[0] in ("req", "request")
    if direct:
        async def service(req, scope, deadline_value):
            return await entry(req, scope, deadline_value, reader=reader,
                               aliases=aliases)

        return service
    bound = entry(reader, aliases=aliases) if "aliases" in parameters else entry(reader)
    assert callable(bound), "recall(reader) must return the request-scoped service"
    return bound


async def run_recall(reader, req, scope, *, aliases=None):
    result = await recall_service(reader, aliases=aliases)(req, scope, deadline())
    return tuple(result)


def song_request(*, offset=0, count=2, fmt="json"):
    return request_for(CREDS + (("query", "晴天"),
                                ("artistCount", "0"), ("albumCount", "0"),
                                ("songOffset", str(offset)), ("songCount", str(count)),
                                ("f", fmt)))


# ---------------------------------------------------------------------------
# 1. Pin the same lease and generation before any read
# ---------------------------------------------------------------------------

async def test_recall_pins_one_lease_and_generation_before_any_search():
    rows = [hit("song", "s1", evidence=(ev("晴天"),)),
            hit("song", "s2", evidence=(ev("晴天"),))]
    reader = FakeReader(catalog_responder(rows))
    req = song_request()
    scope = scope_for(allowed=(1,))

    candidates = await run_recall(reader, req, scope)

    assert ids(candidates, "song") == ("s1", "s2")
    # Exactly one pinned lease: original, alias, relation expansion and folding
    # must all read the same generation instead of re-opening the backend.
    assert reader.lease_opens == 1
    assert reader.lease_closes == 1
    assert reader.events[0] == "open"
    assert reader.events[-1] == "close"
    assert reader.events.count("search") >= 1
    assert "search" in reader.events[1:-1]
    # The first read happens only after the lease is open, and every read uses
    # the one generation/revision the lease pinned.
    assert {call.generation for call in reader.calls} == {f"{BASE_GENERATION}#1"}
    assert {call.revision for call in reader.calls} == {BASE_REVISION}
    assert all(call.request.library_ids == (1,) for call in reader.calls)


# ---------------------------------------------------------------------------
# 2. Library predicate precedes expansion, folding and truncation
# ---------------------------------------------------------------------------

async def test_library_predicate_applies_before_expansion_fold_and_truncation():
    rows = [hit("song", "outside", library=2, evidence=(ev("晴天"),)),
            hit("song", "in1", library=1, evidence=(ev("晴天"),)),
            hit("song", "in2", library=1, evidence=(ev("晴天"),)),
            hit("song", "in3", library=1, evidence=(ev("晴天"),)),
            hit("song", "in4", library=1, evidence=(ev("晴天"),)),
            hit("song", "in5", library=1, evidence=(ev("晴天"),))]
    reader = FakeReader(catalog_responder(rows))
    # offset=0, count=2 -> the per-group budget is offset+count+2 = 4.
    req = song_request(offset=0, count=2)
    scope = scope_for(allowed=(1,))

    candidates = await run_recall(reader, req, scope)

    # The out-of-library high hit is filtered before LIMIT, so the in-library
    # hits still fill the full 0+2+2 budget.
    assert ids(candidates, "song") == ("in1", "in2", "in3", "in4")
    assert "outside" not in ids(candidates)
    # The scope is pushed into every backend read as a non-empty library tuple.
    assert all(call.request.library_ids == (1,) for call in reader.calls)
    # At least one read asked for the whole budget, not a pre-filter window.
    assert max(getattr(call.request, "limit", 0) for call in reader.calls) >= 4


# ---------------------------------------------------------------------------
# 3. Shared artist: authorized-edge recomputation, not global counts
# ---------------------------------------------------------------------------

async def test_shared_artist_confidence_is_recomputed_from_authorized_edges():
    shared = hit("artist", "shared", library=1, evidence=(
        ev("晴天", match_type="substring", field="artist", library=1, role="main"),
        ev("晴天", match_type="exact", field="artist", library=2, role="main"),
    ))
    local = hit("artist", "exact-local", library=1,
                evidence=(ev("晴天", field="artist", library=1, role="main"),))
    reader = FakeReader(catalog_responder([shared, local]))
    req = request_for(CREDS + (("query", "晴天"), ("artistCount", "5"),
                               ("albumCount", "0"), ("songCount", "0"),
                               ("f", "json")))
    scope = scope_for(allowed=(1,))

    candidates = await run_recall(reader, req, scope)
    by_id = {candidate.id: candidate for candidate in candidates}

    assert set(by_id) == {"shared", "exact-local"}
    # Only the authorized library A survives; B is not part of the candidate.
    assert by_id["shared"].library_ids == (1,)
    # Confidence is recomputed from library-A evidence only: the exact match in
    # library B must not lift it above the genuinely local exact match.
    assert by_id["shared"].confidence < by_id["exact-local"].confidence
    assert by_id["shared"].confidence <= 1
    assert [candidate.id for candidate in candidates] == ["exact-local", "shared"]


# ---------------------------------------------------------------------------
# 4. Manual alias expansion: same scope/budget, stable original-first merge
# ---------------------------------------------------------------------------

def alias_rows():
    return [hit("song", "orig", library=1, evidence=(ev("晴天"),)),
            hit("song", "alias_in", library=1,
                evidence=(ev("晴天", match_type="alias"),)),
            hit("song", "alias_out", library=2,
                evidence=(ev("晴天", match_type="alias"),))]


async def test_manual_alias_expansion_uses_same_scope_and_merges_stably():
    reader = FakeReader(catalog_responder(alias_rows(), enforce_libraries=False))
    req = song_request()
    scope = scope_for(allowed=(1,))

    candidates = await run_recall(reader, req, scope)

    # A word/alias hit is not authorization: the out-of-library alias is dropped.
    assert set(ids(candidates, "song")) == {"orig", "alias_in"}
    assert "alias_out" not in ids(candidates)
    # Original-query evidence outranks alias-only evidence.
    assert ids(candidates, "song").index("orig") < ids(candidates, "song").index("alias_in")
    # Alias expansion runs inside the same library scope and budget.
    assert all(call.request.library_ids == (1,) for call in reader.calls)
    assert max(getattr(call.request, "limit", 0) for call in reader.calls) >= 4

    # The merged order is stable regardless of backend hit order.
    reversed_reader = FakeReader(
        catalog_responder(list(reversed(alias_rows())), enforce_libraries=False))
    reversed_candidates = await run_recall(reversed_reader, song_request(), scope)
    assert ids(reversed_candidates, "song") == ids(candidates, "song")


# ---------------------------------------------------------------------------
# 5. Candidate carries planning/evidence references but never user state
# ---------------------------------------------------------------------------

USER_STATE = ("starred", "userRating", "playCount", "play_count",
              "rating", "lastPlayed", "bookmark")


async def test_candidate_fields_carry_evidence_refs_and_never_user_state():
    from app.subsonic_contract import Candidate

    release = ev("叶惠美", match_type="complete-release", field="album",
                 library=1, relation="al1")
    rows = [hit("song", "s1", library=1,
                evidence=(ev("晴天"),), release=release)]
    reader = FakeReader(catalog_responder(rows))

    candidates = await run_recall(reader, song_request(), scope_for())

    assert len(candidates) == 1
    candidate = candidates[0]
    assert isinstance(candidate, Candidate)
    # The frozen Candidate contract, unchanged by T-09.
    assert {field.name for field in fields(Candidate)} == {
        "kind", "id", "album_id", "library_ids", "rank", "confidence"}
    assert dataclass_field_values(candidate) == {
        "kind", "id", "album_id", "library_ids", "rank", "confidence"}
    # The evidence reference reaches the planning record: the release relation
    # id is carried so hydration can reuse the album read.
    assert candidate.album_id == "al1"
    assert candidate.library_ids == (1,)
    assert isinstance(candidate.rank, int) and candidate.rank >= 0
    assert isinstance(candidate.confidence, float)
    # No user-specific state may be attached or defaulted.
    for name in USER_STATE:
        assert not hasattr(candidate, name), name
        assert getattr(candidate, name, None) is None


def dataclass_field_values(candidate):
    return set(vars(candidate))


# ---------------------------------------------------------------------------
# 6. Unprovable-scope channels are closed; unproven hits drop
# ---------------------------------------------------------------------------

async def test_unprovable_scope_channels_are_closed_and_unproven_hits_drop():
    # A hit with no provable library cannot be authorized by a keyword match.
    rows = [hit("song", "ghost", library=None,
                evidence=(ev("晴天", library=None),))]
    reader = FakeReader(catalog_responder(rows, enforce_libraries=False))
    req = song_request()
    scope = scope_for(allowed=(1,))

    candidates = await run_recall(reader, req, scope)

    assert tuple(candidates) == ()
    # M2 legacy expansion and unproven Native recall never participate.
    assert reader.legacy_expansions == 0
    assert reader.native_recalls == 0
    # Every read carried a proven library scope (never None).
    assert reader.calls
    assert all(call.request.library_ids == (1,) for call in reader.calls)


# ---------------------------------------------------------------------------
# 7. Verified allow-set drives rank_ids; unstable order falls back
# ---------------------------------------------------------------------------

def verified_rows():
    from app.subsonic_contract import Verified

    return (
        Verified("artist", "ar1", {"id": "ar1", "name": "周杰伦"},
                 {"kind": "artist", "id": "ar1"}),
        Verified("song", "s1", {"id": "s1", "title": "晴天"},
                 {"kind": "song", "id": "s1", "relations": ("ar1",)}),
        Verified("song", "s2", {"id": "s2", "title": "晴天"},
                 {"kind": "song", "id": "s2", "relations": ("ar1",)}),
    )


async def test_verified_allow_set_drives_rank_ids_and_unstable_order_falls_back(
        monkeypatch):
    from app import search_rank
    from app.catalog_models import EntityRef, RankedSet

    recorded = {}

    def fake_rank_ids(candidates, *, authorized_ids, evidence_allowed, budget=None):
        recorded["authorized_ids"] = authorized_ids
        recorded["evidence_allowed"] = evidence_allowed
        recorded["candidates"] = candidates
        if recorded.get("truncate"):
            return RankedSet(truncated=True)
        return RankedSet(ids=(EntityRef("song", "s2"), EntityRef("song", "s1")),
                         folded_count=1)

    monkeypatch.setattr(search_rank, "rank_ids", fake_rank_ids, raising=False)
    import app.subsonic_candidates as module

    monkeypatch.setattr(module, "rank_ids", fake_rank_ids, raising=False)

    ranked = await maybe_await(module.rank_verified(verified_rows(), scope_for(),
                                                    budget=None))

    expected = frozenset({EntityRef("artist", "ar1"), EntityRef("song", "s1"),
                          EntityRef("song", "s2")})
    assert recorded["authorized_ids"] == expected
    # Only relations proven by a verified object may influence folding/order.
    probing = hit("song", "s1", evidence=(ev("晴天", field="artist", library=1,
                                             role="main", relation="ar1"),))
    proven = ev("晴天", field="artist", library=1, role="main", relation="ar1")
    unproven = ev("晴天", field="artist", library=1, role="main", relation="arX")
    assert recorded["evidence_allowed"](probing, proven) is True
    assert recorded["evidence_allowed"](probing, unproven) is False
    assert tuple(row.id for row in ranked) == ("s2", "s1")

    # An unresolved/truncated ranking cannot prove a stable outbound order.
    recorded["truncate"] = True
    assert await maybe_await(module.rank_verified(verified_rows(), scope_for(),
                                                  budget=None)) is None


async def maybe_await(value):
    if inspect.isawaitable(value):
        return await value
    return value


# ---------------------------------------------------------------------------
# 8. Empty scope and no candidates never read
# ---------------------------------------------------------------------------

async def test_empty_scope_and_empty_candidates_do_not_read():
    reader = FakeReader(catalog_responder([hit("song", "s1", evidence=(ev("晴天"),))]))
    empty = scope_for(allowed=(), target=())

    assert await run_recall(reader, song_request(), empty) == ()
    assert reader.lease_opens == 0
    assert reader.calls == []

    scoped_reader = FakeReader(catalog_responder([]))
    assert await run_recall(scoped_reader, song_request(), scope_for()) == ()
    assert scoped_reader.lease_opens == 1
    assert scoped_reader.lease_closes == 1


async def test_relationship_proof_ids_do_not_cross_album_and_artist_namespaces(monkeypatch):
    import json

    from app import subsonic_batch as batch
    from app import subsonic_candidates as module
    from app import subsonic_hydrate as hydrate
    from app.catalog_models import RankedSet
    from app.subsonic_contract import Wire

    album = ev("晴天", field="album", relation="shared")
    artist = ev("晴天", field="artist", role="main", relation="shared")
    probing = hit("song", "s1", evidence=(album, artist))
    candidates = await run_recall(FakeReader(catalog_responder([probing])),
                                  song_request(), scope_for())
    checks = []

    def checking_rank(source, *, authorized_ids, evidence_allowed, budget=None):
        checks.append((evidence_allowed(probing, album),
                       evidence_allowed(probing, artist)))
        return RankedSet(ids=tuple(authorized_ids))

    monkeypatch.setattr(module, "rank_ids", checking_rank)
    for album_id, artist_id, expected in (("other", "shared", (False, True)),
                                           ("shared", "other", (True, False))):
        payload = {"id": "s1", "title": "晴天", "albumId": album_id,
                   "artistId": artist_id, "musicFolderId": 1,
                   "artists": [{"id": artist_id, "role": "main"}]}
        root = {"status": "ok", "version": "1.16.1", "song": payload}
        stock = hydrate.verify(hydrate.Read("song", "s1", ("s1",)),
                               Wire(200, (), json.dumps({"subsonic-response": root}).encode()),
                               scope_for())
        root = {"status": "ok", "version": "1.16.1",
                "resolve": {"musicFolderId": [1], "song": [payload]}}
        resolved = batch.validate_response(batch.BatchRequest("search3", (1,), ("s1",)),
                                           Wire(200, (), json.dumps(
                                               {"subsonic-response": root}).encode()))
        for rows in (stock, resolved):
            assert module.rank_verified(rows, scope_for(), candidates=candidates) is not None
            assert checks[-1] == expected
