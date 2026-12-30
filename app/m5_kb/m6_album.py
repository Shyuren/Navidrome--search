"""M6 T-27b controlled album binding, L4 series projection and chunked backfill.

The module is offline by construction: it never opens a socket, reads no
credentials and keeps all album/song identifiers local.  It consumes the frozen
``m6_contract`` v1 dataclasses and only writes projections through the private
bindings store.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import tempfile
from collections import defaultdict, deque
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from hashlib import sha256
from pathlib import Path
from types import MappingProxyType

from . import m6_contract as contract
from .build import RELATIONS, checksum as checksum_file
from .m6_contract import (
    ALBUM_REQUIRED_SCORE_COMPONENTS,
    ALBUM_SCORE_AUTHORITATIVE_TYPE,
    ALBUM_SCORE_CANONICAL_NAME,
    ALBUM_SCORE_MIN,
    ALBUM_SCORE_SECOND_SOURCE,
    ALBUM_SCORE_SOUNDTRACK_RELEASE,
    CONTRACT_VERSION,
    MAX_SERIES_CLOSURE,
    AlbumDecision,
    AlbumSeed,
    FactSet,
    album_decision_qualifies,
)
from .m6_discovery.l1 import SOUNDTRACK_TOKENS, close_subtitle, match_key, strip_l1_shells
from .m6_discovery.privacy import outbound_gate_reason
from .m6_series import HORIZONS, POKEMON, RELEASES, SHIN
from .match import Song
from .normalize import keys as name_keys, norm

# 注意：build.rules_digest() 会对本文件原始字节求哈希，修改本文件会变更 rules_version
POLICY_VERSION = "v4"
ALBUM_BIND_REASON = "album-bind"

# Frozen wire enums used by controlled album work references.
WORK_SOURCES = ("tag", "kb", "curated")
ALBUM_BINDING_SOURCE = "kb"
ALBUM_BINDING_RELATION = "ost"

ALIAS_FORMS = ("norm", "hans", "hant", "pinyin", "hepburn")

CDBOX_TOKENS = frozenset({"cd-box", "cd box"})
SOUNDTRACK_WRAPPER_TOKENS = SOUNDTRACK_TOKENS

_AUTHORITATIVE_PREFIXES = (
    "authority:",
    "auth:",
    "l2:",
    "tmdb:",
    "bangumi:",
    "vgmdb:",
    "mb:",
    "musicbrainz:",
)
_SECOND_SOURCE_PREFIXES = (
    "second:",
    "catalog:",
    "reviewed-catalog:",
    "review-catalog:",
    "cross-source:",
    "cross:",
)
_PROOF_PREFIXES = ("proof:", "evidence:")

_COMPILATION_RE = re.compile(
    r"多作品拼盘|拼盘|混编|合辑|合輯|合集|compilation|mixed\s+album|various\s+artists",
    re.IGNORECASE,
)
_COVER_RE = re.compile(r"翻唱集|翻唱|翻錄|翻录|\bcover\b|カバー|カヴァー", re.IGNORECASE)
_AMBIGUOUS_POP_RE = re.compile(
    r"同名流行|流行专辑|流行專輯|流行精選|流行精选|\bpop\s+album\b", re.IGNORECASE
)
_YEAR_TOKEN_RE = re.compile(r"(?:^|:)(?:work-)?year[:=](\d{4})$")
_RELATION_TOKEN_RE = re.compile(r"^relation:([a-z0-9_-]+)$")
_SOURCE_TOKEN_RE = re.compile(r"^source:([a-z0-9_-]+)$")


class AlbumBindingError(ValueError):
    """Sanitized album binding failure carrying a reason code."""

    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


class SeriesError(ValueError):
    """Sanitized L4 series graph failure carrying a reason code."""

    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class SeriesValidation:
    ok: bool
    reason: str | None
    max_closure: int
    closures: Mapping[str, tuple[str, ...]]


@dataclass(frozen=True)
class AmbiguityReport:
    work_keys: tuple[tuple[str, str, str], ...]
    person_keys: tuple[tuple[str, str, str], ...]
    work_ambiguous_rows: int = 0
    person_ambiguous_rows: int = 0

    @property
    def work_count(self) -> int:
        return len(self.work_keys)

    @property
    def person_count(self) -> int:
        return len(self.person_keys)

    @property
    def total(self) -> int:
        return self.work_count + self.person_count

    @property
    def ambiguous_rows(self) -> int:
        return self.work_ambiguous_rows + self.person_ambiguous_rows


@dataclass(frozen=True)
class AlbumFactScore:
    components: Mapping[str, int]
    total: int
    required_ok: bool
    veto_reason: str | None
    evidence_ids: tuple[str, ...]
    relation: str
    work_id: str
    canonical_ok: bool


@dataclass(frozen=True)
class AlbumMember:
    """One album member as seen by the local backfill pipeline."""

    song: Song
    song_id: str = ""
    library: int | str | None = None
    doc: Mapping | None = None


@dataclass(frozen=True)
class AlbumBackfillEntry:
    seed: AlbumSeed
    facts: FactSet
    members: tuple[AlbumMember, ...] = ()
    alternatives: tuple[FactSet, ...] = ()

    def __post_init__(self):
        object.__setattr__(
            self,
            "members",
            tuple(_coerce_member(member, self.seed) for member in self.members),
        )
        if isinstance(self.alternatives, FactSet):
            object.__setattr__(self, "alternatives", (self.alternatives,))
        else:
            object.__setattr__(self, "alternatives", tuple(self.alternatives))


# ---------------------------------------------------------------------------
# L1 wrapper handling and negative-title classification
# ---------------------------------------------------------------------------


# 先剔除「主题曲合集」避免误伤，再拦截多作品拼盘、翻唱集、泛流行精选和纯 cd-box 壳
def classify_album_title(raw: str) -> tuple[str, tuple[str, ...], str | None]:
    """Return ``(core, wrappers, reject_reason)`` for an album title."""
    core, wrappers, _ = strip_l1_shells(raw)
    if not core or not norm(core):
        return core, wrappers, "empty-shell"
    if _COMPILATION_RE.search(re.sub(r"主[题題][歌曲]合集", "", raw)):
        return core, wrappers, "compilation"
    if _COVER_RE.search(raw):
        return core, wrappers, "cover"
    if _AMBIGUOUS_POP_RE.search(raw):
        return core, wrappers, "ambiguous-pop"
    if wrappers and set(wrappers) <= CDBOX_TOKENS:
        return core, wrappers, "cd-box-only"
    return core, wrappers, None


# ---------------------------------------------------------------------------
# Fact scoring
# ---------------------------------------------------------------------------


def _folded_tokens(facts: FactSet) -> tuple[tuple[str, str], ...]:
    folded = []
    for token in facts.evidence:
        if not isinstance(token, str):
            continue
        cleaned = token.strip().casefold().replace("_", "-")
        folded.append((token, cleaned))
    return tuple(folded)


def _has_prefix(tokens: tuple[tuple[str, str], ...], prefixes: tuple[str, ...]) -> bool:
    return any(
        value.startswith(prefix) and value[len(prefix) :].strip()
        for _, value in tokens
        for prefix in prefixes
    )


def _authority_providers(facts):
    return {
        "mb" if key == "musicbrainz" else key
        for key, value in facts.public_ids.items()
        if key in {"bangumi", "tmdb", "vgmdb", "mb", "musicbrainz"}
        and isinstance(value, str)
        and value.strip()
    }


# 传入 kb 时必须解析到唯一真实 identity，否则返空拒绑；无 kb 的离线决策才退回 slug
def derive_work_id(facts, *, kb=None, work_id=None):
    hints = {v for k, v in facts.public_ids.items() if k in {"wid", "work", "work_id"} and v}
    if work_id:
        hints.add(work_id)
    for provider in _authority_providers(facts):
        value = facts.public_ids.get(provider) or facts.public_ids.get("musicbrainz")
        prefix = {"bangumi": "bangumi:subject", "tmdb": f"tmdb:{facts.media}"}.get(
            provider, provider
        )
        public_id = value if ":" in value else f"{prefix}:{value}"
        if not public_id.startswith(prefix + ":"):
            return ""
        if kb is None:
            continue
        row = kb.execute(
            "SELECT id FROM identity JOIN work ON id=wid WHERE public_id=?", (public_id,)
        ).fetchone()
        if row:
            hints.add(row[0])
        else:
            return ""
    if kb is not None or hints:
        return next(iter(hints)) if len(hints) == 1 else ""
    # Standalone decisions use the public name key. Publication always resolves
    # a real identity from the pinned KB above.
    names = (*facts.verified_names, facts.canonical_name)
    slug = next((n for n in names if n.isascii() and norm(n)), facts.canonical_name)
    return "work:" + norm(slug).replace(" ", "-") if norm(slug) else ""


def _relation_from_facts(facts: FactSet) -> str:
    relation = ALBUM_BINDING_RELATION
    for _, folded in _folded_tokens(facts):
        match = _RELATION_TOKEN_RE.fullmatch(folded)
        if match:
            relation = match.group(1)
    return relation


# 按冻结权重计分并执行一票否决；仅双源证实存在相差 1 年的备选首映年时放宽年份冲突
def score_album_fact(
    facts: FactSet,
    seed: AlbumSeed,
    *,
    kb=None,
    work_id: str | None = None,
    work_year: int | None = None,
) -> AlbumFactScore:
    """Score one candidate FactSet against an album seed using frozen weights."""
    tokens = _folded_tokens(facts)
    folded_set = {folded for _, folded in tokens}
    core, _, title_reason = classify_album_title(seed.public_title)

    canonical_name = facts.canonical_name.strip()
    has_soundtrack_wrapper = strip_l1_shells(seed.public_title)[2]
    canonical_ok = (
        bool(norm(canonical_name))
        and bool(norm(core))
        and any(match_key(core) == match_key(n) or
                (has_soundtrack_wrapper and close_subtitle(core, n))
                for n in (canonical_name, *facts.verified_names))
    )

    has_release_token = bool(
        folded_set
        & {
            "reviewed-release:soundtrack",
            "reviewed-release:ost",
            "release-reviewed:soundtrack",
            "release-reviewed:ost",
        }
    )
    soundtrack_ok = has_soundtrack_wrapper or has_release_token

    valid_media = {"anime", "movie", "tv", "game", "other"}
    media = facts.media.strip().casefold() if isinstance(facts.media, str) else ""
    authoritative_ok = (
        media in valid_media
        and bool(_authority_providers(facts))
        and (
            _has_prefix(tokens, _AUTHORITATIVE_PREFIXES)
            or any(
                folded in {"authority", "authoritative", "reviewed-authority"}
                or folded.startswith("authoritative:")
                for _, folded in tokens
            )
        )
    )

    providers = _authority_providers(facts)
    second_ok = _has_prefix(tokens, _SECOND_SOURCE_PREFIXES) or len(providers) >= 2

    components = {
        "canonical_name": ALBUM_SCORE_CANONICAL_NAME if canonical_ok else 0,
        "soundtrack_release": ALBUM_SCORE_SOUNDTRACK_RELEASE if soundtrack_ok else 0,
        "authoritative_type": ALBUM_SCORE_AUTHORITATIVE_TYPE if authoritative_ok else 0,
        "second_source": ALBUM_SCORE_SECOND_SOURCE if second_ok and soundtrack_ok else 0,
    }
    total = sum(components.values())
    required_values = {
        "canonical_name": ALBUM_SCORE_CANONICAL_NAME,
        "soundtrack_release": ALBUM_SCORE_SOUNDTRACK_RELEASE,
        "authoritative_type": ALBUM_SCORE_AUTHORITATIVE_TYPE,
    }
    required_ok = all(components[name] == value for name, value in required_values.items())
    assert sum(required_values.values()) == ALBUM_SCORE_MIN
    assert ALBUM_REQUIRED_SCORE_COMPONENTS == tuple(required_values.values())

    reason = facts.reason.strip().casefold() if isinstance(facts.reason, str) else ""
    reason_rejected = reason.startswith("reject") or any(
        marker in reason
        for marker in (
            "ambiguous",
            "conflict",
            "veto",
            "invalid",
            "ordinary-pop",
            "cover",
            "compilation",
            "mixed-album",
        )
    )

    wid = derive_work_id(facts, kb=kb, work_id=work_id)
    years = {work_year} if work_year else set()
    years.update(
        int(value)
        for key, value in facts.public_ids.items()
        if key in {"year", "start_year", "first_year", "release_year"} and str(value).isdigit()
    )
    years.update(int(m[1]) for t in folded_set if (m := _YEAR_TOKEN_RE.fullmatch(t)))
    if kb is not None:
        row = kb.execute(
            "SELECT media_type,year,parent_wid FROM work WHERE wid=?", (wid,)
        ).fetchone()
        parent = facts.parent
        if parent:
            mapped = kb.execute("SELECT id FROM identity WHERE public_id=?", (parent,)).fetchone()
            parent = mapped[0] if mapped else parent
        if not row or row[0] != media or (
            parent and parent != row[2] and not (row[2] or "").startswith(
                f"series:{sha256(parent.encode()).hexdigest()[:24]}:"
            )
        ):
            wid = ""
        elif row[1]:
            years.add(row[1])
        if not kb.execute(
            "SELECT 1 FROM alias WHERE kind='work' AND entity_id=? AND norm=? "
            "AND form='norm' AND ambiguous=0 AND priority<=1",
            (wid, norm(canonical_name)),
        ).fetchone():
            wid = ""
    folded_set.update(str(flag).casefold().replace("_", "-") for flag in seed.flags)
    folded_set.add(reason.replace("_", "-"))
    if seed.year and not (
        {"l2:tmdb", "l2:bangumi", f"alternate-premiere:{seed.year}"} <= folded_set
        and len(years) == 1 and abs(next(iter(years)) - seed.year) == 1
    ):
        years.add(seed.year)
    year_conflict = len(years) > 1
    public_id_conflict = any(
        marker in folded
        for folded in folded_set
        for marker in (
            "public-id-conflict",
            "public_id_conflict",
            "id-conflict",
            "conflict:public-id",
        )
    )
    mixed = bool(
        folded_set
        & {
            "mixed-album",
            "mixed",
            "compilation",
            "compilation-album",
            "various-artists",
            "various",
            "omnibus",
        }
    )
    cover = bool(folded_set & {"cover", "cover-album", "cover-compilation"})
    relation = _relation_from_facts(facts)
    bad_relation = (
        relation != "ost"
        or relation not in RELATIONS
        or any(
            _SOURCE_TOKEN_RE.fullmatch(folded)
            and _SOURCE_TOKEN_RE.fullmatch(folded).group(1) not in WORK_SOURCES
            for _, folded in tokens
        )
    )

    veto_reason = None
    if year_conflict or "year-conflict" in folded_set:
        veto_reason = "year-conflict"
    elif public_id_conflict or not wid:
        veto_reason = "public-id-conflict"
    elif mixed:
        veto_reason = "mixed-album"
    elif cover:
        veto_reason = "cover"
    elif bad_relation:
        veto_reason = "relation-enum"
    elif folded_set & {
        "ordinary-pop",
        "pop",
        "ambiguous-pop",
        "cross-library",
        "unauthorized",
        "deleted",
    }:
        veto_reason = "excluded"
    elif reason_rejected:
        veto_reason = "fact-rejected"
    elif title_reason is not None:
        veto_reason = title_reason

    evidence_ids = tuple(
        original for original, _ in tokens if original.casefold().startswith(_PROOF_PREFIXES)
    )
    if not evidence_ids:
        evidence_ids = tuple(facts.evidence)

    return AlbumFactScore(
        components=MappingProxyType(components),
        total=total,
        required_ok=required_ok,
        veto_reason=veto_reason,
        evidence_ids=evidence_ids,
        relation=relation,
        work_id=wid,
        canonical_ok=canonical_ok,
    )


# ---------------------------------------------------------------------------
# Member coercion and digest
# ---------------------------------------------------------------------------


def _coerce_song(value) -> Song:
    if isinstance(value, Song):
        return value
    if isinstance(value, Mapping):
        return Song(**{key: value[key] for key in Song.__dataclass_fields__ if key in value})
    raise TypeError("song required")


def _coerce_member(value, seed: AlbumSeed) -> AlbumMember:
    if isinstance(value, AlbumMember):
        return value
    if isinstance(value, Song):
        return AlbumMember(value, library=seed.library)
    if isinstance(value, Mapping):
        song = _coerce_song(value.get("song"))
        doc = value.get("doc", value.get("base_doc"))
        song_id = value.get("song_id")
        if not song_id and isinstance(doc, Mapping):
            song_id = (doc.get("key") or {}).get("id")
        if not song_id:
            song_id = ""
        library = value.get("library", seed.library)
        return AlbumMember(song, str(song_id), library, doc)
    if isinstance(value, tuple) and len(value) == 2 and isinstance(value[0], Song):
        return AlbumMember(value[0], library=value[1])
    song = getattr(value, "song", None)
    if song is not None:
        doc = getattr(value, "doc", None) or getattr(value, "base_doc", None)
        song_id = (
            getattr(value, "song_id", "")
            or (doc.get("key", {}).get("id") if isinstance(doc, Mapping) else "")
            or ""
        )
        library = getattr(value, "library", seed.library)
        return AlbumMember(_coerce_song(song), str(song_id), library, doc)
    raise TypeError("album member required")


def _member_library(member: AlbumMember, seed: AlbumSeed) -> str:
    if member.doc is not None and isinstance(member.doc, Mapping):
        library = member.doc.get("library")
        if library is not None:
            return str(library)
    if member.library is not None:
        return str(member.library)
    return str(seed.library)


def _member_payload(member: AlbumMember) -> dict:
    return {
        "song_id": member.song_id,
        "library": None if member.library is None else str(member.library),
        "song": vars(member.song),
        "doc": member.doc,
    }


def album_member_digest(members: Iterable) -> str:
    """Order-independent digest including authorization and the complete base Doc."""
    seed = AlbumSeed("", "", "")
    rows = sorted(
        json.dumps(
            _member_payload(_coerce_member(m, seed)),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        for m in members
    )
    return sha256("\n".join(rows).encode()).hexdigest()


# ---------------------------------------------------------------------------
# Persistent album_decision cache
# ---------------------------------------------------------------------------

ALBUM_DECISION_SCHEMA = """
CREATE TABLE IF NOT EXISTS album_decision(
    source_instance TEXT NOT NULL,
    library TEXT NOT NULL,
    album_id TEXT NOT NULL,
    member_digest TEXT NOT NULL,
    fact_version TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    album_key TEXT NOT NULL,
    wid TEXT,
    relation TEXT,
    score INTEGER NOT NULL,
    evidence_ids TEXT NOT NULL,
    reason TEXT NOT NULL,
    version TEXT NOT NULL,
    PRIMARY KEY(source_instance,library,album_id,member_digest,fact_version,policy_version)
);
"""


class AlbumDecisionCache:
    """SQLite cache keyed by the full frozen album-decision isolation tuple."""

    def __init__(self, target, *, readonly: bool = False):
        self.readonly = readonly
        self._owned = not isinstance(target, sqlite3.Connection)
        if self._owned:
            path = Path(target)
            if not readonly:
                path.parent.mkdir(parents=True, exist_ok=True)
            self.db = (
                sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
                if readonly
                else sqlite3.connect(path)
            )
            self.db.row_factory = sqlite3.Row
            if not readonly:
                os.chmod(path, 0o600)
        else:
            self.db = target
            self.db.row_factory = sqlite3.Row
        if not readonly:
            self.db.executescript(ALBUM_DECISION_SCHEMA)
        else:
            self.db.execute("SELECT count(*) FROM album_decision LIMIT 1").fetchone()

    def close(self):
        if self._owned:
            self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def ensure(self):
        self.db.executescript(ALBUM_DECISION_SCHEMA)

    def key_values(
        self,
        seed: AlbumSeed,
        *,
        member_digest: str | None = None,
        fact_version: str = CONTRACT_VERSION,
        policy_version: str = POLICY_VERSION,
    ) -> tuple[str, str, str, str, str, str]:
        return (
            str(seed.instance),
            str(seed.library),
            str(seed.album_id),
            seed.member_digest if member_digest is None else member_digest,
            fact_version,
            policy_version,
        )

    def get(
        self,
        seed: AlbumSeed,
        *,
        member_digest: str | None = None,
        fact_version: str = CONTRACT_VERSION,
        policy_version: str = POLICY_VERSION,
        input_digest: str | None = None,
    ) -> AlbumDecision | None:
        row = self.db.execute(
            """SELECT input_digest,album_key,wid,relation,score,evidence_ids,reason,version
            FROM album_decision
            WHERE source_instance=? AND library=? AND album_id=? AND member_digest=?
              AND fact_version=? AND policy_version=?""",
            self.key_values(
                seed,
                member_digest=member_digest,
                fact_version=fact_version,
                policy_version=policy_version,
            ),
        ).fetchone()
        if row is None or (input_digest is not None and row["input_digest"] != input_digest):
            return None
        return AlbumDecision(
            album_key=row["album_key"],
            wid=row["wid"],
            relation=row["relation"],
            score=int(row["score"]),
            evidence_ids=tuple(json.loads(row["evidence_ids"])),
            reason=row["reason"],
            version=row["version"],
        )

    def put(
        self,
        seed: AlbumSeed,
        decision: AlbumDecision,
        *,
        member_digest: str | None = None,
        fact_version: str = CONTRACT_VERSION,
        policy_version: str = POLICY_VERSION,
        input_digest: str = "",
    ) -> None:
        if self.readonly:
            raise AlbumBindingError("readonly")
        if decision.version != CONTRACT_VERSION:
            raise AlbumBindingError("decision-version")
        values = self.key_values(
            seed,
            member_digest=member_digest,
            fact_version=fact_version,
            policy_version=policy_version,
        )
        with self.db:
            self.db.execute(
                """INSERT INTO album_decision(
                    source_instance,library,album_id,member_digest,fact_version,policy_version,
                    input_digest,album_key,wid,relation,score,evidence_ids,reason,version)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(source_instance,library,album_id,member_digest,fact_version,policy_version)
                DO UPDATE SET input_digest=excluded.input_digest,album_key=excluded.album_key,wid=excluded.wid,
                    relation=excluded.relation,score=excluded.score,
                    evidence_ids=excluded.evidence_ids,reason=excluded.reason,
                    version=excluded.version""",
                (
                    *values,
                    input_digest,
                    decision.album_key,
                    decision.wid,
                    decision.relation,
                    int(decision.score),
                    json.dumps(list(decision.evidence_ids), ensure_ascii=False),
                    decision.reason,
                    decision.version,
                ),
            )

    def count(self) -> int:
        return int(self.db.execute("SELECT count(*) FROM album_decision").fetchone()[0])

    def decision_for(self, seed: AlbumSeed, **kwargs) -> AlbumDecision | None:
        """Alias used by callers that prefer decision-oriented naming."""
        return self.get(seed, **kwargs)


# ---------------------------------------------------------------------------
# resolve_album
# ---------------------------------------------------------------------------


def _reject(album_key: str, reason: str, score: int = 0, evidence=()) -> AlbumDecision:
    return AlbumDecision(
        album_key=album_key,
        wid=None,
        relation=None,
        score=int(score),
        evidence_ids=tuple(evidence),
        reason=reason,
        version=CONTRACT_VERSION,
    )


# 专辑绑定决策入口：先核出站隐私、成员单库归属与 album 边，再查六元组缓存并计分裁决
def resolve_album(
    facts: FactSet | Sequence[FactSet],
    seed: AlbumSeed,
    members: Sequence = (),
    *,
    kb=None,
    work_id: str | None = None,
    alternatives: Sequence[FactSet] = (),
    work_year: int | None = None,
    cache: AlbumDecisionCache | None = None,
    fact_version: str | None = None,
    policy_version: str = POLICY_VERSION,
    member_digest: str | None = None,
) -> AlbumDecision:
    """Resolve one album seed to a controlled work decision.

    The function refuses sensitive flags, vetoed titles, cross-library members,
    non-qualifying evidence and ambiguous canonical names.  A positive decision
    never creates recordings, people or override rules; per-song guards are
    applied when the decision is written into bindings.
    """
    album_key = f"{seed.instance}:{seed.library}:{seed.album_id}"
    egress = outbound_gate_reason(seed)
    if egress is not None:
        return _reject(album_key, egress)

    candidates = [facts] if isinstance(facts, FactSet) else list(facts)
    candidates.extend(list(alternatives))
    if not candidates or not all(isinstance(item, FactSet) for item in candidates):
        return _reject(album_key, "no-facts")
    if any(item.version != CONTRACT_VERSION for item in candidates):
        return _reject(album_key, "fact-version")

    coerced_members = [_coerce_member(member, seed) for member in members]
    if any(
        _member_library(m, seed) != str(seed.library)
        or (m.library is not None and str(m.library) != str(seed.library))
        for m in coerced_members
    ):
        return _reject(album_key, "cross-library")
    for member in coerced_members:
        if member.doc is not None:
            targets = [e["to"] for e in member.doc["edges"] if e["role"] == "album"]
            if targets != [{"kind": "album", "id": seed.album_id}]:
                return _reject(album_key, "album-edge")
    if coerced_members and not any(
        m.song.authorized and not m.song.deleted for m in coerced_members
    ):
        return _reject(album_key, "excluded")
    digest = member_digest or seed.member_digest or album_member_digest(coerced_members)
    version = fact_version or CONTRACT_VERSION
    if cache is not None:
        # Providers can correct facts without bumping the schema version.
        # The six-part key scopes storage, this digest guards reuse within it.
        kb_version = (
            kb.execute("SELECT value FROM meta WHERE key='kb_version'").fetchone()[0]
            if kb is not None
            else None
        )
        entry = AlbumBackfillEntry(
            seed, candidates[0], tuple(coerced_members), tuple(candidates[1:])
        )
        inputs = [_entry_canonical(entry), kb_version, work_id, work_year]
        fingerprint = sha256(
            json.dumps(inputs, sort_keys=True, ensure_ascii=False).encode()
        ).hexdigest()
        context = dict(
            member_digest=digest,
            fact_version=version,
            policy_version=policy_version,
            input_digest=fingerprint,
        )
        cached = cache.get(seed, **context)
        if cached is not None:
            return cached
    scores = sorted(
        (
            score_album_fact(item, seed, kb=kb, work_id=work_id, work_year=work_year)
            for item in candidates
        ),
        key=lambda s: s.total,
        reverse=True,
    )
    best = scores[0]
    runner = scores[1].total if len(scores) > 1 else 0
    reason = best.veto_reason
    if not reason and any(s.canonical_ok and s.work_id != best.work_id for s in scores[1:]):
        reason = "ambiguous"
    evidence = best.evidence_ids
    # 已审定的特例原声碟（地平线 / 新奥特曼）须逐曲核对曲数、艺人集合与唱片编号
    if not reason and best.work_id in (HORIZONS, SHIN):
        release = RELEASES.get(seed.public_title)
        if not release or release[0] != best.work_id:
            reason = "unverified-release"
        else:
            _, count, artists, catalog = release
            ids = {m.song_id for m in coerced_members}
            if len(coerced_members) != count or len(ids) != count or "" in ids or any(
                m.song.artist not in artists or m.song.album != seed.public_title
                or (m.song.catalog and m.song.catalog != catalog)
                for m in coerced_members
            ):
                reason = "release-mismatch"
            else:
                evidence = (*evidence, "reviewed-catalog:" + catalog)
    if not album_decision_qualifies(
        best.total, runner, required_components=best.required_ok, veto=bool(reason)
    ):
        reason = reason or ("below-margin" if best.required_ok else "missing-required")
        decision = _reject(album_key, reason, best.total, best.evidence_ids)
    else:
        decision = AlbumDecision(
            album_key,
            best.work_id,
            best.relation,
            best.total,
            evidence,
            ALBUM_BIND_REASON,
            CONTRACT_VERSION,
        )
    if cache is not None and not cache.readonly:
        cache.put(seed, decision, **context)
    return decision


# ---------------------------------------------------------------------------
# L4 series validation, closure and ambiguity reporting
# ---------------------------------------------------------------------------


def _normalize_works(works) -> tuple[dict[str, str | None], str | None]:
    parents: dict[str, str | None] = {}
    if isinstance(works, Mapping):
        for wid, parent in works.items():
            key = str(wid)
            value = None if parent is None else str(parent)
            parents[key] = value
        return parents, None
    seen_parents: dict[str, set[str]] = defaultdict(set)
    for wid, parent in works:
        key = str(wid)
        if parent is not None:
            seen_parents[key].add(str(parent))
        parents.setdefault(key, None if parent is None else str(parent))
    for key, values in seen_parents.items():
        if len(values) > 1:
            return parents, "multi-parent"
        if key in parents and parents[key] is None and values:
            parents[key] = next(iter(values))
    return parents, None


# 校验 L4 父子图无多父、自环、悬空与环路，并完整计算每个节点闭包不静默截断
def validate_series_graph(works, *, limit: int = MAX_SERIES_CLOSURE) -> SeriesValidation:
    """Validate L4 parent links, cycle/dangling/self/multi-parent and closure size."""
    parents, multi = _normalize_works(works)
    if multi:
        return SeriesValidation(False, multi, 0, MappingProxyType({}))
    for wid, parent in parents.items():
        if parent is None:
            continue
        if parent == wid:
            return SeriesValidation(False, "self", 0, MappingProxyType({}))
        if parent not in parents:
            return SeriesValidation(False, "dangling", 0, MappingProxyType({}))

    # Cycle detection over parent pointers.
    state: dict[str, int] = {}
    for start in sorted(parents):
        if state.get(start) == 2:
            continue
        path = []
        node = start
        local: dict[str, int] = {}
        while node is not None:
            if node in local:
                return SeriesValidation(False, "cycle", 0, MappingProxyType({}))
            if state.get(node) == 2:
                break
            local[node] = len(path)
            path.append(node)
            node = parents[node]
        for item in path:
            state[item] = 2

    children: dict[str, list[str]] = defaultdict(list)
    for wid, parent in parents.items():
        if parent is not None:
            children[parent].append(wid)

    closures: dict[str, tuple[str, ...]] = {}
    max_closure = 0
    for wid in sorted(parents):
        reachable = []
        queue = deque([wid])
        seen = {wid}
        while queue:
            node = queue.popleft()
            reachable.append(node)
            for child in sorted(children.get(node, ())):
                if child not in seen:
                    seen.add(child)
                    queue.append(child)
        # Never truncate silently: compute full closure, then compare to limit.
        size = len(reachable)
        max_closure = max(max_closure, size)
        if size > limit or not contract.series_closure_allowed(size):
            return SeriesValidation(
                False,
                "limit",
                max_closure,
                MappingProxyType(dict(sorted(closures.items()))),
            )
        closures[wid] = tuple(reachable)
    return SeriesValidation(True, None, max_closure, MappingProxyType(closures))


def require_series_graph(works, *, limit: int = MAX_SERIES_CLOSURE) -> SeriesValidation:
    validation = validate_series_graph(works, limit=limit)
    if not validation.ok:
        raise SeriesError(validation.reason or "invalid")
    return validation


def series_parents_from_db(db) -> dict[str, str | None]:
    return {row[0]: row[1] for row in db.execute("SELECT wid,parent_wid FROM work ORDER BY wid")}


def validate_kb_series(db, *, limit: int = MAX_SERIES_CLOSURE) -> SeriesValidation:
    return validate_series_graph(series_parents_from_db(db), limit=limit)


def series_closure_ids(db, entry_wid: str) -> tuple[str, ...]:
    """Return the deduplicated descendant closure including the entry itself."""
    graph = require_series_graph(series_parents_from_db(db))
    if entry_wid not in graph.closures:
        raise SeriesError("dangling")
    return graph.closures[entry_wid]


def _match_work_ids_detailed(db, query: str) -> tuple[tuple[str, ...], bool]:
    text = query.strip()
    if not text:
        return (), False
    keys = {norm(raw_query) for raw_query in (text, *normalize_query_forms(text))}
    keys.discard("")
    if not keys:
        return (), False
    compact = {key.replace(" ", "") for key in keys}
    placeholders = ",".join("?" for _ in keys)
    compact_placeholders = ",".join("?" for _ in compact)
    rows = db.execute(
        f"""SELECT DISTINCT entity_id, ambiguous FROM alias
        WHERE kind='work' AND form IN ('norm','hans','hant','pinyin','hepburn')
          AND (norm IN ({placeholders}) OR replace(norm,' ','') IN ({compact_placeholders}))""",
        (*sorted(keys), *sorted(compact)),
    ).fetchall()
    ids = {row[0] for row in rows if row[0]}
    ambiguous = any(row[1] for row in rows) or len(ids) > 1
    return tuple(sorted(ids)), ambiguous


def match_work_ids(db, query: str) -> tuple[str, ...]:
    """Resolve a trilingual/script query to unambiguous work ids via alias keys."""
    ids, ambiguous = _match_work_ids_detailed(db, query)
    return () if ambiguous else ids


def _alias_keys_for_query(query: str) -> tuple[str, ...]:
    """Generate search keys without needing a language tag."""
    base = norm(query)
    keys = [base, base.replace(" ", "")]
    # Reuse the dictionary forms from normalize.keys with explicit language tags.
    zh, ja = name_keys(query, "zh"), name_keys(query, "ja")
    for mapping in (zh, ja):
        for value in mapping.values():
            if value:
                keys.append(value)
                keys.append(value.replace(" ", ""))
    return tuple(dict.fromkeys(keys))


def normalize_query_forms(query: str) -> tuple[str, ...]:
    """Return all indexed forms for a trilingual query (norm/简繁/拼音/罗马字)."""
    return _alias_keys_for_query(query)


def expand_work_query(db, query: str) -> tuple[str, ...]:
    """Expand a work query along parent->child edges only; children never leak siblings."""
    matched, ambiguous = _match_work_ids_detailed(db, query)
    if ambiguous or len(matched) > 1:
        raise SeriesError("ambiguous")
    if not matched:
        return ()
    return series_closure_ids(db, matched[0])


def alias_ambiguity_report(db) -> AmbiguityReport:
    """Count work/person ambiguity keys across all five alias forms."""
    rows = db.execute(
        """SELECT kind,form,norm,entity_id,ambiguous FROM alias
        WHERE kind IN ('work','person')"""
    ).fetchall()
    by_form: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    by_norm: dict[tuple[str, str], set[str]] = defaultdict(set)
    work_rows = 0
    person_rows = 0
    for kind, form, key, entity_id, ambiguous in rows:
        by_form[(kind, form, key)].add(entity_id)
        by_norm[(kind, norm(key).replace(" ", ""))].add(entity_id)
        if ambiguous:
            if kind == "work":
                work_rows += 1
            else:
                person_rows += 1

    def bad_keys(kind: str) -> set[tuple[str, str, str]]:
        keys = set()
        for (item_kind, form, key), entities in by_form.items():
            if item_kind == kind and len(entities) > 1:
                keys.add((kind, form, key))
        for (item_kind, key), entities in by_norm.items():
            if item_kind == kind and len(entities) > 1:
                keys.add((kind, "*", key))
        return keys

    return AmbiguityReport(
        work_keys=tuple(sorted(bad_keys("work"))),
        person_keys=tuple(sorted(bad_keys("person"))),
        work_ambiguous_rows=work_rows,
        person_ambiguous_rows=person_rows,
    )


_PRIMARY_COLUMNS = (("person", "pid", "name"), ("work", "wid", "title"))


def validate_alias_table(db) -> None:
    """Check Rust snapshot alias invariants without touching any private data."""
    rows = db.execute(
        """SELECT kind,entity_id,locale,raw,norm,form,ambiguous FROM alias
        WHERE kind IN ('work','person') ORDER BY kind,entity_id,form,norm,locale,raw"""
    ).fetchall()
    norm_names = set()
    for kind, entity_id, locale, raw, key, form, ambiguous in rows:
        if (
            not entity_id
            or not key
            or int(ambiguous) not in (0, 1)
            or form not in ALIAS_FORMS
            or (form == "pinyin" and str(locale).split("-")[0].strip().casefold() != "zh")
        ):
            raise SeriesError("alias-invalid")
        if form == "norm":
            normalized = norm(str(raw))
            if not normalized or normalized != norm(str(key)):
                raise SeriesError("alias-normalization")
            norm_names.add(kind)
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='person'").fetchone():
        for kind, uid, title in _PRIMARY_COLUMNS:
            if db.execute(
                f"SELECT 1 FROM {kind} WHERE NOT EXISTS (SELECT 1 FROM alias "
                f"WHERE kind=? AND entity_id={uid} AND form='norm' AND raw={title} AND ambiguous=0) LIMIT 1",
                (kind,),
            ).fetchone():
                raise SeriesError("missing-primary")
    if "work" not in norm_names or "person" not in norm_names:
        # A KB may legitimately contain no person; Rust only requires non-empty names overall.
        if not norm_names:
            raise SeriesError("alias-empty")


def _primary_alias(db, kind, uid, title):
    db.execute(
        "INSERT INTO alias VALUES(?,?,?,?,?,'norm',0,0)", (kind, uid, "und", title, norm(title))
    )


# 别名消歧：冲突键仅留唯一主名所有者；同名人物不合并，为未覆盖人物补 ID 摘要后缀
def _prepare_aliases(db):
    # Preserve distinct credit identities. A shared spelling alone is never
    # evidence that two public IDs represent the same person.
    primary = {}
    for kind, uid, title in _PRIMARY_COLUMNS:
        for ident, name in db.execute(f"SELECT {uid},{title} FROM {kind}"):
            primary[kind, ident] = name
    groups = defaultdict(list)
    for rowid, kind, ident, form, key, raw in db.execute(
        "SELECT rowid,kind,entity_id,form,norm,raw FROM alias WHERE kind IN ('work','person')"
    ):
        groups[kind, norm(key).replace(" ", "")].append((rowid, ident, form, raw))
    covered = set()
    for (kind, _), rows in groups.items():
        owners = {
            ident for _, ident, form, raw in rows if form == "norm" and raw == primary[kind, ident]
        }
        if len(owners) > 1 and kind == "work":
            raise SeriesError("ambiguous")
        if len(owners) == 1:
            covered.add((kind, next(iter(owners))))
        if len({row[1] for row in rows}) > 1:
            db.executemany(
                "DELETE FROM alias WHERE rowid=?",
                [
                    (rowid,)
                    for rowid, ident, _, _ in rows
                    if len(owners) != 1 or ident not in owners
                ],
            )
    db.execute("UPDATE alias SET ambiguous=0 WHERE kind IN ('work','person') AND ambiguous=1")
    for kind, ident in sorted(primary.keys() - covered):
        title = primary[kind, ident]
        if kind == "person":
            title += " (" + sha256(ident.encode()).hexdigest()[:12] + ")"
            db.execute("UPDATE person SET name=? WHERE pid=?", (title, ident))
        _primary_alias(db, kind, ident, title)


def _work_alias(db, uid, raw, locale):
    forms = name_keys(raw, locale)
    if locale == "ja" and raw.startswith("仮面ライダー"):
        reading = name_keys(raw.replace("仮面", "かめん", 1), "ja")
        if "hepburn" in reading:
            forms["hepburn"] = reading["hepburn"]
    for form, key in forms.items():
        if key:
            db.execute(
                "INSERT OR IGNORE INTO alias VALUES('work',?,?,?,?,?,0,1)",
                (uid, locale, raw, key, form),
            )


def _enrich_series(db):
    # Infer only from primary or verified spellings, before ambiguity pruning.
    names = defaultdict(set)
    for uid, raw in db.execute(
        "SELECT entity_id,raw FROM alias WHERE kind='work' AND form='norm' AND priority<=1"
    ).fetchall():
        names[uid].add(name_keys(raw)["hans"])
        locale = "ja" if re.search("[ぁ-ヿ]", raw) else "zh" if re.search("[一-鿿]", raw) else "en"
        _work_alias(db, uid, raw, locale)

    # Search spellings belong to the existing series, never to a season.
    if norm("宝可梦") in names.get(POKEMON, ()):
        for raw, locale in (("pokemon", "en"), ("口袋妖怪", "zh-Hans"), ("ポケモン", "ja")):
            _work_alias(db, POKEMON, raw, locale)

    inferred = set()
    parents = series_parents_from_db(db)
    for key in ("ultraman", "kamen_rider"):
        variants = contract.SERIES_ROOTS[key]
        prefixes = tuple(map(norm, variants))
        roots = {uid for uid, aliases in names.items() if aliases.intersection(prefixes)}
        children = {
            uid
            for uid, aliases in names.items()
            if uid not in roots and any(a.startswith(prefixes) for a in aliases)
        }
        if len(roots) > 1 or not (roots or children):
            continue
        if roots:
            (root,) = roots
        else:
            root = "series:" + key
            db.execute("INSERT INTO entity VALUES(?, 'work')", (root,))
            db.execute("INSERT INTO work VALUES(?,?,'other',NULL,NULL)", (root, variants[0]))
        for raw, locale in zip(variants, ("zh-Hans", "ja", "en")):
            _work_alias(db, root, raw, locale)
        for uid in sorted(children):
            # Preserve a provider collection between the series and the work.
            collection = parents.get(uid)
            if collection and collection.startswith("tmdb:collection:") and collection != root:
                uid = collection
            if parents.get(root) == uid:
                continue
            if db.execute(
                "UPDATE work SET parent_wid=? WHERE wid=? AND parent_wid IS NULL", (root, uid)
            ).rowcount:
                inferred.add(root)
    return inferred


# 超过闭包上限或新推断同级超 20 项时按年代拆卷，只把最新完整分卷挂回根节点
def _prepare_series(db):
    inferred = _enrich_series(db)
    parents = series_parents_from_db(db)
    check = validate_series_graph(parents)
    if not check.ok and check.reason != "limit":
        return
    # Split oversized sibling sets into independently searchable decade
    # volumes. Keep whole subtrees together, starting with the deepest parents.
    children = defaultdict(list)
    for uid, parent in parents.items():
        if parent:
            children[parent].append(uid)
    info = {
        uid: (title, year) for uid, title, year in db.execute("SELECT wid,title,year FROM work")
    }

    def split(uid):
        groups = defaultdict(list)
        size = 1
        for child in sorted(children[uid]):
            weight = split(child)
            year = info[child][1]
            groups[str(year // 10 * 10) if year else "Undated"].append((child, weight))
            size += weight
        # Keep legacy explicit bounded graphs intact. Split newly inferred
        # series at 20 siblings, even if the wire cap has not yet been hit.
        split_by_decade = len(children[uid]) > 20 and (
            uid in inferred or uid.startswith("tmdb:collection:") or set(groups) != {"Undated"}
        )
        if size <= MAX_SERIES_CLOSURE and not split_by_decade:
            return size
        volumes = {}
        for decade, entries in sorted(groups.items()):
            volume = 0
            used = MAX_SERIES_CLOSURE
            for child, weight in entries:
                if weight == MAX_SERIES_CLOSURE:
                    # This child is already a full, named subseries.
                    db.execute("UPDATE work SET parent_wid=NULL WHERE wid=?", (child,))
                    continue
                if used + weight > 21:
                    volume += 1
                    title = f"{info[uid][0]} {decade} Vol {volume}"
                    group = f"series:{sha256(uid.encode()).hexdigest()[:24]}:{decade}:{volume}"
                    db.execute("INSERT INTO entity VALUES(?, 'work')", (group,))
                    db.execute("INSERT INTO work VALUES(?,?,'other',NULL,NULL)", (group, title))
                    _primary_alias(db, "work", group, title)
                    used = 1
                db.execute("UPDATE work SET parent_wid=? WHERE wid=?", (group, child))
                used += weight
                volumes[group] = used
        # Preserve reachability of the newest complete volumes within the cap.
        retained = 1
        for group, weight in reversed(volumes.items()):
            if retained + weight <= MAX_SERIES_CLOSURE:
                db.execute("UPDATE work SET parent_wid=? WHERE wid=?", (uid, group))
                retained += weight
        return retained

    for root in sorted(uid for uid, p in parents.items() if p is None):
        split(root)


# 仅在严格构建写 meta 前的暂存事务里执行拆分与消歧；校验已封存快照时严格只读不回写
def validate_publish(
    db, *, limit: int = MAX_SERIES_CLOSURE
) -> tuple[SeriesValidation, AmbiguityReport]:
    """Strict L4 series and zero-ambiguity gate for immutable KB publication."""
    # build(strict=True) calls this inside its staging transaction before
    # writing meta. Verification of a sealed snapshot must remain read-only.
    if (
        db.in_transaction
        and db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'").fetchone()
        and not db.execute("SELECT 1 FROM meta LIMIT 1").fetchone()
    ):
        _prepare_series(db)
        _prepare_aliases(db)
    validation = validate_series_graph(series_parents_from_db(db), limit=limit)
    if not validation.ok:
        raise SeriesError(validation.reason or "series")
    report = alias_ambiguity_report(db)
    if report.total or report.ambiguous_rows:
        raise SeriesError("ambiguous")
    validate_alias_table(db)
    return validation, report


def verify_immutable_snapshot(kb_root, bindings_path=None) -> dict:
    """Verify CURRENT, immutable work_kb.db bytes and optional bindings digest."""
    root = Path(kb_root)
    pointer = json.loads((root / "CURRENT").read_text(encoding="utf-8"))
    checksum = str(pointer.get("sha256", ""))
    if not re.fullmatch(r"[0-9a-f]{64}", checksum):
        raise SeriesError("pointer")
    kb_path = root / checksum / "work_kb.db"
    if not kb_path.is_file() or (root / checksum / "work_kb.db-wal").exists():
        raise SeriesError("snapshot")
    kb_digest = checksum_file(kb_path)
    if kb_digest != checksum:
        raise SeriesError("checksum")
    db = sqlite3.connect(kb_path.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        db.row_factory = sqlite3.Row
        meta = dict(db.execute("SELECT key,value FROM meta"))
        if meta.get("kb_version") != pointer.get("kb_version"):
            raise SeriesError("version")
        validate_publish(db)
    finally:
        db.close()
    result = {
        "kb_root": str(root),
        "kb_sha256": checksum,
        "kb_version": meta["kb_version"],
        "norm_version": meta.get("norm_version", ""),
        "rules_version": meta.get("rules_version", ""),
        "work_kb": "work_kb.db",
    }
    if bindings_path is not None:
        path = Path(bindings_path)
        if not path.is_file():
            raise SeriesError("bindings")
        if (path.parent / (path.name + "-wal")).exists() and (
            path.parent / (path.name + "-wal")
        ).stat().st_size:
            raise SeriesError("bindings-wal")
        result["bindings_sha256"] = checksum_file(path)
    return result


# ---------------------------------------------------------------------------
# Backfill helpers and immutable manifest
# ---------------------------------------------------------------------------


def make_member_doc(
    instance: str,
    library: int | str,
    song_id: str,
    song: Song,
    *,
    album_id: str | None = None,
    aliases: Sequence[str] = (),
    genres: Sequence[str] = (),
    mbid: str | None = None,
    isrc: str | None = None,
) -> dict:
    """Build a minimal Rust importer Doc. Source instance belongs to the lookup key.

    Supply AlbumMember.doc for all other projections (including Python sync,
    whose album edge relation is the target ID), or when other edges exist.
    """
    return {
        "key": {"kind": "song", "id": str(song_id)},
        "library": str(library),
        "instance": str(song_id),
        "name": song.title,
        "aliases": list(aliases),
        "genres": list(genres),
        "year": song.year,
        "duration_ms": song.duration_ms,
        "version": song.version,
        "mbid": mbid,
        "isrc": isrc,
        "edges": [{"to": {"kind": "album", "id": album_id}, "role": "album", "relation": "album"}]
        if album_id
        else [],
    }


def _entry_canonical(entry: AlbumBackfillEntry) -> dict:
    seed = entry.seed
    facts = entry.facts

    def fact_payload(item: FactSet) -> dict:
        return {
            "version": item.version,
            "canonical_name": item.canonical_name,
            "verified_names": list(item.verified_names),
            "media": item.media,
            "public_ids": dict(sorted(item.public_ids.items())),
            "parent": item.parent,
            "evidence": list(item.evidence),
            "reason": item.reason,
        }

    return {
        "seed": {
            "instance": seed.instance,
            "library": str(seed.library),
            "album_id": seed.album_id,
            "source_rev": seed.source_rev,
            "member_digest": seed.member_digest,
            "public_title": seed.public_title,
            "year": seed.year,
            "flags": sorted(seed.flags),
        },
        "facts": fact_payload(facts),
        "alternatives": [fact_payload(item) for item in entry.alternatives],
        "members": [_member_payload(member) for member in entry.members],
    }


def source_manifest_digest(entries: Sequence[AlbumBackfillEntry]) -> str:
    digest = sha256()
    for entry in entries:
        digest.update(
            json.dumps(
                _entry_canonical(entry), ensure_ascii=False, sort_keys=True, separators=(",", ":")
            ).encode()
            + b"\n"
        )
    return digest.hexdigest()


BACKFILL_SCHEMA = """
CREATE TABLE IF NOT EXISTS backfill_meta(
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS backfill_album(
    source_instance TEXT NOT NULL,
    library TEXT NOT NULL,
    album_id TEXT NOT NULL,
    member_digest TEXT NOT NULL,
    fact_version TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    kb_version TEXT NOT NULL,
    position INTEGER NOT NULL,
    status TEXT NOT NULL,
    wid TEXT,
    relation TEXT,
    reason TEXT NOT NULL,
    score INTEGER NOT NULL,
    PRIMARY KEY(source_instance,library,album_id,fact_version,policy_version,kb_version)
);
"""


# 定清单断点续传回填器：核对清单摘要、KB 版本与输出文件 inode，防中途换盘或改单
class ChunkedAlbumBackfill:
    """Resumable fixed-manifest album backfill into immutable KB/bindings/manifest."""

    def __init__(
        self,
        kb_root,
        bindings_path,
        state_path,
        manifest_path,
        entries: Sequence[AlbumBackfillEntry],
        *,
        kb=None,
        chunk_size: int = 256,
        fact_version: str = CONTRACT_VERSION,
        policy_version: str = POLICY_VERSION,
    ):
        if type(chunk_size) is not int or chunk_size < 1:
            raise AlbumBindingError("chunk-size")
        self.kb_root = Path(kb_root)
        self.bindings_path = Path(bindings_path)
        self.state_path = Path(state_path)
        self.manifest_path = Path(manifest_path)
        self.entries = tuple(entries)
        from .build import open_kb
        from .bindings import Bindings

        self._owns_kb = kb is None
        self.kb = open_kb(self.kb_root) if kb is None else kb
        self.kb_version = self.kb.execute(
            "SELECT value FROM meta WHERE key='kb_version'"
        ).fetchone()[0]
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.state = sqlite3.connect(self.state_path)
        os.chmod(self.state_path, 0o600)
        self.state.row_factory = sqlite3.Row
        self.state.executescript(BACKFILL_SCHEMA)
        self.cache = AlbumDecisionCache(self.state)
        self.chunk_size = int(chunk_size)
        self.fact_version = fact_version
        self.policy_version = policy_version
        self.manifest_digest = source_manifest_digest(self.entries)
        self.bindings_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            self._initialise_state()
            sealed = self.manifest_path.exists()
            if sealed and (
                not self.complete
                or not self.bindings_path.exists()
                or self.read_manifest()["bindings_digest"] != checksum_file(self.bindings_path)
            ):
                raise AlbumBindingError("sealed-output")
            self.bindings = Bindings(self.bindings_path, self.kb, readonly=sealed)
        except BaseException:
            self.state.close()
            if self._owns_kb:
                self.kb.close()
            raise

    def _initialise_state(self):
        albums, songs = set(), set()
        for entry in self.entries:
            seed = entry.seed
            key = (seed.instance, str(seed.library), seed.album_id)
            if key in albums or not all(key):
                raise AlbumBindingError("album-key")
            albums.add(key)
            for member in entry.members:
                song_key = (*key[:2], member.song_id)
                if not member.song_id or song_key in songs:
                    raise AlbumBindingError("song-key")
                songs.add(song_key)
                if member.doc and member.doc["key"]["id"] != member.song_id:
                    raise AlbumBindingError("song-key")
        fixed = {
            "output": str(self.bindings_path.resolve()),
            "manifest": str(self.manifest_path.resolve()),
            "manifest_digest": self.manifest_digest,
            "kb_version": self.kb_version,
            "fact_version": self.fact_version,
            "policy_version": self.policy_version,
        }
        existing = {
            row["key"]: row["value"]
            for row in self.state.execute("SELECT key,value FROM backfill_meta")
        }
        if existing:
            if not self.bindings_path.is_file():
                raise AlbumBindingError("missing-bindings")
            if self.bindings_path.exists() and existing.get("file") != self._file_id():
                raise AlbumBindingError("replaced-bindings")
            for key, value in fixed.items():
                if existing.get(key) != value:
                    raise AlbumBindingError("manifest-changed")
        else:
            if self.bindings_path.exists() or self.manifest_path.exists():
                raise AlbumBindingError("existing-output")
            self.bindings_path.touch(mode=0o600, exist_ok=False)
            fixed["file"] = self._file_id()
            with self.state:
                self.state.executemany(
                    "INSERT INTO backfill_meta VALUES(?,?)",
                    [*fixed.items(), ("cursor", "0")],
                )

    def _file_id(self):
        stat = self.bindings_path.stat()
        return f"{stat.st_dev}:{stat.st_ino}"

    def close(self):
        self.cache.close()
        self.state.close()
        self.bindings.close()
        if self._owns_kb:
            self.kb.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    @property
    def cursor(self) -> int:
        return int(
            self.state.execute("SELECT value FROM backfill_meta WHERE key='cursor'").fetchone()[0]
        )

    @property
    def complete(self) -> bool:
        return self.cursor >= len(self.entries)

    def album_states(self) -> list[dict]:
        return [
            dict(row)
            for row in self.state.execute("SELECT * FROM backfill_album ORDER BY position")
        ]

    def _process_album(self, position: int, entry: AlbumBackfillEntry) -> None:
        seed = entry.seed
        member_digest = seed.member_digest or album_member_digest(entry.members)
        if not seed.member_digest:
            seed = replace(seed, member_digest=member_digest)
        decision = resolve_album(
            entry.facts,
            seed,
            entry.members,
            kb=self.kb,
            work_id=None,
            alternatives=entry.alternatives,
            cache=self.cache,
            fact_version=self.fact_version,
            policy_version=self.policy_version,
            member_digest=member_digest,
        )
        rows = []
        for member in entry.members:
            if _member_library(member, seed) != str(seed.library):
                continue
            song_id = member.song_id
            doc = member.doc
            if doc is None:
                doc = make_member_doc(
                    seed.instance, seed.library, song_id, member.song, album_id=seed.album_id
                )
            if seed.egress_reason() == "flags" or (
                member.library is not None and str(member.library) != str(seed.library)
            ):
                continue
            rows.append((doc, member.song, decision, seed.library))
        if rows:
            self.bindings.update_with_album(str(seed.instance), rows)
        with self.state:
            self.state.execute(
                """INSERT INTO backfill_album(
                    source_instance,library,album_id,member_digest,fact_version,
                    policy_version,kb_version,position,status,wid,relation,reason,score)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(source_instance,library,album_id,fact_version,policy_version,kb_version)
                DO UPDATE SET member_digest=excluded.member_digest,position=excluded.position,
                    status=excluded.status,wid=excluded.wid,relation=excluded.relation,
                    reason=excluded.reason,score=excluded.score""",
                (
                    str(seed.instance),
                    str(seed.library),
                    str(seed.album_id),
                    member_digest,
                    self.fact_version,
                    self.policy_version,
                    self.kb_version,
                    position,
                    "bound" if decision.wid else "rejected",
                    decision.wid,
                    decision.relation,
                    decision.reason,
                    int(decision.score),
                ),
            )

    def run(self, *, max_chunks: int | None = None, on_chunk=None) -> dict:
        if source_manifest_digest(self.entries) != self.manifest_digest:
            raise AlbumBindingError("manifest-changed")
        chunks = 0
        processed_entries = 0
        while not self.complete:
            if max_chunks is not None and chunks >= max_chunks:
                break
            start = self.cursor
            end = min(start + self.chunk_size, len(self.entries))
            for position in range(start, end):
                self._process_album(position, self.entries[position])
                processed_entries += 1
            with self.state:
                self.state.execute(
                    "UPDATE backfill_meta SET value=? WHERE key='cursor'", (str(end),)
                )
            chunks += 1
            if on_chunk is not None:
                on_chunk(chunks, end)
        if self.complete and not self.manifest_path.exists():
            self._finalize()
        return {
            "cursor": self.cursor,
            "total": len(self.entries),
            "processed": processed_entries,
            "complete": self.complete,
            "chunks": chunks,
        }

    # 封存收尾：先刷空 WAL 并 fsync，再复核清单与文件 inode，最后切只读 0400 并原子落 manifest
    def _finalize(self):
        # Drain the journal before hashing the exact file read by BindingLookup.
        self.bindings.db.commit()
        journal = self.bindings.db.execute("PRAGMA journal_mode").fetchone()[0]
        if str(journal).lower() == "wal":
            self.bindings.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        self.bindings.db.commit()
        wal = self.bindings_path.parent / (self.bindings_path.name + "-wal")
        if wal.exists() and wal.stat().st_size:
            self.bindings.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        fd = os.open(self.bindings_path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        if source_manifest_digest(self.entries) != self.manifest_digest:
            raise AlbumBindingError("manifest-changed")
        snapshot = verify_immutable_snapshot(self.kb_root, self.bindings_path)
        if snapshot["kb_version"] != self.kb_version:
            raise AlbumBindingError("kb-changed")
        if (
            self._file_id()
            != self.state.execute("SELECT value FROM backfill_meta WHERE key='file'").fetchone()[0]
        ):
            raise AlbumBindingError("replaced-bindings")
        self.bindings.db.execute("PRAGMA query_only=ON")
        os.chmod(self.bindings_path, 0o400)
        processed, bound = self.state.execute(
            "SELECT count(*),count(wid) FROM backfill_album"
        ).fetchone()
        if processed != len(self.entries):
            raise AlbumBindingError("incomplete")
        manifest = {
            "format": 1,
            "kb_version": self.kb_version,
            "kb_sha256": snapshot["kb_sha256"],
            "dictionary_digest": snapshot["norm_version"],
            "work_kb_digest": snapshot["kb_sha256"],
            "norm_version": snapshot["norm_version"],
            "rules_version": snapshot["rules_version"],
            "source_manifest_digest": self.manifest_digest,
            "bindings_digest": snapshot["bindings_sha256"],
            "fact_version": self.fact_version,
            "policy_version": self.policy_version,
            "albums_total": len(self.entries),
            "albums_processed": processed,
            "albums_bound": bound,
            "albums_rejected": processed - bound,
            "complete": True,
            "immutable": True,
        }
        raw = json.dumps(
            manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode()
        manifest["digest"] = sha256(raw).hexdigest()
        raw = json.dumps(
            manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode()
        self.manifest_path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=self.manifest_path.parent, delete=False) as tmp:
            tmp.write(raw)
            tmp.flush()
            os.fsync(tmp.fileno())
            temp_name = tmp.name
        os.chmod(temp_name, 0o444)
        os.replace(temp_name, self.manifest_path)

    def read_manifest(self) -> dict:
        return json.loads(self.manifest_path.read_text(encoding="utf-8"))
