"""Relevance and recording folding over authorized search candidates."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, replace

from app.catalog_models import CandidateHit, CandidateSet, EntityRef, MatchEvidence, RankedSet
from app.query_work import QueryBudget
from app.search_recall import MAX_CANDIDATES, evidence_points
from app.search_text import VERSION_TERMS, _normalize, _simplified

_HIGH = frozenset(("exact", "simplified", "traditional", "alias", "prefix", "version"))
_LOW = frozenset(("substring", "homophone", "longtail"))
_VERSION_PENALTIES = {"instrumental": 45, "karaoke": 45, "cover": 30, "live": 22, "remix": 20}
_VERSION_TAGS = frozenset(_VERSION_PENALTIES)
_MUSICBRAINZ = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
_ISRC = re.compile(r"[A-Z]{2}[A-Z0-9]{3}[0-9]{7}")
_VERSION_SUFFIX = re.compile(r"\s*(?:\(([^()]*)\)|\[([^\[\]]*)\]| - (.+))\s*$")
_FIELDS = {"song": "title", "album": "album", "artist": "artist"}
_ROLES = {"main", "featured", "album-artist", "writer"}


class _RankingTimeout(Exception):
    pass


def _mask(span):
    start, end = span
    if not 0 <= start < end <= 1024:
        return 0
    return ((1 << (end - start)) - 1) << start


def _evidence_valid(hit, item, *, metadata=False):
    if item.library_id is not None and (item.library_id <= 0 or (
        hit.kind != "artist" and hit.library_id is not None and item.library_id != hit.library_id
    )):
        return False
    if item.relation_id is None:
        return not metadata and item.field in {_FIELDS.get(hit.kind), "version"}
    if item.library_id is None:
        return False
    if item.field == "artist":
        return hit.kind in {"album", "song"} and item.role in _ROLES
    return hit.kind == "song" and item.field == "album" and item.role is None


def _confidence(selected, complete):
    matches = [item for item in selected if item.field != "version"]
    if not matches or all(item.role == "writer" for item in matches):
        return -1
    if complete and all(item.match_type in _HIGH and item.role != "writer" for item in matches):
        return 3
    if any(item.match_type not in _LOW and item.role != "writer" for item in matches):
        return 2 if complete else 1
    if any(item.relation_id is None or item.role == "main" for item in matches):
        return 0
    return -1


def _alignment(kind, evidence, required):
    # First select the strongest proof per span. Then choose nonoverlapping spans
    # to avoid adding a whole-name match to matches for pieces of that name.
    strongest = {}
    for item in evidence:
        mask = _mask(item.span)
        if not mask:
            continue
        item_key = (evidence_points(kind, item), item.relation_id is None,
                    item.field, item.match_type, item.term)
        if item.span not in strongest or item_key > strongest[item.span][0]:
            strongest[item.span] = (item_key, item, mask)
    ordered = sorted(strongest.values(), key=lambda value: (value[1].span[1], value[1].span[0]))
    optima = [(0, 0, ())]
    for (points, *_), item, mask in ordered:
        start = item.span[0]
        previous = next((other for other in reversed(optima)
                         if not other[2] or other[2][-1].span[1] <= start), optima[0])
        take = (previous[0] | mask, previous[1] + points, (*previous[2], item))
        optima.append(max(take, optima[-1], key=lambda value: (
            (required & value[0]).bit_count() if required else value[0].bit_count(),
            _confidence(value[2], not required or value[0] & required == required),
            value[1],
        )))
    coverage, score, selected = optima[-1]
    return selected, score, not required or coverage & required == required


def _version_features(hit):
    tags = frozenset(_normalize(tag) for tag in hit.version_tags)
    base = _simplified(hit.name)
    suffix = _VERSION_SUFFIX.search(base)
    category = tags & _VERSION_TAGS
    if suffix:
        version = VERSION_TERMS.get(next(text for text in suffix.groups() if text is not None))
        if version:
            category |= {version}
            base = base[:suffix.start()].strip()
    return base, category, tags


def _recording_id(value, pattern, normalize):
    if not isinstance(value, str):
        return None
    normalized = normalize(value.strip())
    return normalized if pattern.fullmatch(normalized) else None


@dataclass(frozen=True)
class _Scored:
    ref: EntityRef
    intent: int
    tier: int
    points: int
    base: str
    versions: frozenset[str]
    artists: tuple[str, ...]
    duration: int | None
    mbid: str | None
    isrc: str | None

    @property
    def order(self):
        return (-self.intent, -self.tier, -self.points, self.ref.upstream_id, self.ref.kind)

    @property
    def family(self):
        return self.artists, self.base, self.versions

    def compatible(self, other):
        if self.duration is None or other.duration is None:
            return False
        if ((self.mbid and other.mbid and self.mbid != other.mbid)
                or (self.isrc and other.isrc and self.isrc != other.isrc)):
            return False
        return abs(self.duration - other.duration) <= max(
            2000, max(self.duration, other.duration) * .02)


def _score(hit, candidates, allowed, required, check):
    by_library = defaultdict(list)
    for item in hit.evidence:
        check()
        if _evidence_valid(hit, item) and allowed(hit, item):
            by_library[item.library_id].append(item)
    if not by_library:
        return None
    base, versions, tags = _version_features(hit)
    best = None
    for library, evidence in by_library.items():
        check()
        selected, points, complete = _alignment(hit.kind, evidence, required)
        tier = _confidence(selected, complete)
        if tier < 0:
            continue
        fields = {item.field for item in selected if item.role != "writer"}
        main_lead = any(item.role == "main" for item in selected)
        album_intent = complete and any(item.field == "album" and item.relation_id
                                        for item in selected)
        version_intent = candidates.version_intent
        intent = int(bool(version_intent and version_intent in versions or album_intent))
        if complete and len(fields - {"version"}) > 1:
            points += 45
            if "title" in fields:
                points += 35 if main_lead else 28 if "album" in fields else 0
        if hit.kind == "song" and not intent:
            points -= max((_VERSION_PENALTIES[version] for version in versions), default=0)
            if not versions and tags & {"original", "main-version"}:
                points += 18
        artists = tuple(sorted({
            proof.relation_id for proof in hit.main_artists
            if proof.field == "artist" and proof.role == "main" and proof.library_id == library
            and _evidence_valid(hit, proof, metadata=True)
            and allowed(hit, proof)
        }))
        release = hit.release
        if (artists and release and release.library_id == library
                and _evidence_valid(hit, release, metadata=True) and allowed(hit, release)):
            points += 10
        family_artists = artists if hit.main_artists_complete and len(artists) == len(hit.main_artists) else ()
        scored = _Scored(
            EntityRef(hit.kind, hit.entity_id), intent, tier, points, base, versions, family_artists,
            hit.duration_ms if type(hit.duration_ms) is int and hit.duration_ms > 0 else None,
            _recording_id(hit.recording_mbid, _MUSICBRAINZ, str.lower),
            _recording_id(hit.isrc, _ISRC, lambda value: value.upper().replace("-", "")),
        )
        if best is None or scored.order < best.order:
            best = scored
    return best


def _fold(scored, check):
    groups = defaultdict(list)
    survivors = []
    folded = 0
    weak_counts = defaultdict(int)
    for candidate in sorted(scored, key=lambda item: item.order):
        check()
        if candidate.ref.kind != "song" or not candidate.artists or candidate.intent:
            survivors.append(candidate)
            continue
        if candidate.mbid or candidate.isrc:
            families = groups[candidate.family]
            for group in families:
                check()
                if (any(candidate.mbid and member.mbid == candidate.mbid
                        or candidate.isrc and member.isrc == candidate.isrc for member in group)
                        and all(candidate.compatible(member) for member in group)):
                    group.append(candidate)
                    folded += 1
                    break
            else:
                families.append([candidate])
                survivors.append(candidate)
        else:
            weak_counts[candidate.family] += 1
            repetition = min(8, (weak_counts[candidate.family] - 1) * 2)
            survivors.append(replace(candidate, points=candidate.points - repetition))
    return sorted(survivors, key=lambda item: item.order), folded


def rank_ids(
    candidates: CandidateSet, *,
    authorized_ids: frozenset[EntityRef],
    evidence_allowed: Callable[[CandidateHit, MatchEvidence], bool],
    budget: QueryBudget | None = None,
) -> RankedSet:
    """Re-score caller-visible IDs with caller-proven evidence and fold authorized recordings."""
    query_budget = budget if budget is not None else QueryBudget()
    query_budget.check_cancelled()
    if not candidates.hits or not authorized_ids:
        return RankedSet()
    with query_budget.rank_window() as (started, deadline):
        def check():
            query_budget.check_cancelled()
            if query_budget.clock() >= deadline:
                raise _RankingTimeout

        required = 0
        for span in candidates.query_spans:
            required |= _mask(span)
        scored = {}
        try:
            for hit in candidates.hits[:MAX_CANDIDATES]:
                check()
                identity = EntityRef(hit.kind, hit.entity_id)
                if identity not in authorized_ids:
                    continue
                result = _score(hit, candidates, evidence_allowed, required, check)
                if result and (identity not in scored or result.order < scored[identity].order):
                    scored[identity] = result
            survivors, folded = _fold(scored.values(), check)
            check()
        except _RankingTimeout:
            return RankedSet(elapsed_ms=min(20, max(0, 1000 * (query_budget.clock() - started))),
                             truncated=True)
        return RankedSet(tuple(item.ref for item in survivors), folded,
                         min(20, max(0, 1000 * (query_budget.clock() - started))),
                         len(candidates.hits) > MAX_CANDIDATES)
