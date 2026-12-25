"""目录同步源与检索引擎之间流转的窄投影不可变数据模型。

所有字段都只保留检索与排序必需的元数据，不携带文件路径、凭据或上游私密字段，
且统一支持 dict 往返序列化以跨 IPC/磁盘持久化。
"""

import hashlib
import json
from dataclasses import asdict, dataclass
from typing import Literal, Self


class _Record:
    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, value: dict) -> Self:
        return cls(**value)


@dataclass(frozen=True, eq=False)
class SourceIdentity(_Record):
    """上游实例来源指纹；落盘前通过 persistent() 折合成 SHA-256，不把 URL 和账号明文写进库。"""
    source_key: str
    navidrome_url: str = ""
    navidrome_user: str = ""

    def persistent(self) -> Self:
        if self.navidrome_user or self.navidrome_url:
            return type(self)(hashlib.sha256(json.dumps(
                self.to_dict(), sort_keys=True).encode()).hexdigest())
        return self

    def __eq__(self, other):
        if not isinstance(other, SourceIdentity):
            return NotImplemented
        return self.persistent().to_dict() == other.persistent().to_dict()

    def __hash__(self):
        safe = self.persistent()
        return hash((safe.source_key, safe.navidrome_url, safe.navidrome_user))


@dataclass(frozen=True)
class SongProjection(_Record):
    song_id: str
    title: str
    artist: str = ""
    album: str = ""
    library_id: int | None = None
    missing: bool = False
    version_tags: tuple[str, ...] = ()
    album_id: str | None = None
    disc_number: int | None = None
    track_number: int | None = None
    year: int | None = None
    duration_ms: int | None = None
    genres: tuple[str, ...] = ()
    recording_mbid: str | None = None
    isrc: str | None = None

    @classmethod
    def from_dict(cls, value: dict) -> Self:
        fields = dict(value)
        for key in ("version_tags", "genres"):
            if key in fields:
                if not isinstance(fields[key], (tuple, list)):
                    raise ValueError(f"Invalid narrow string list: {key}")
                fields[key] = tuple(fields[key])
        return cls(**fields)


@dataclass(frozen=True)
class AlbumProjection(_Record):
    album_id: str
    name: str
    artist: str = ""
    library_id: int | None = None
    missing: bool = False
    release_date: str | None = None
    album_type: str | None = None
    release_group_mbid: str | None = None
    total_tracks: int | None = None
    completeness: str | None = None


@dataclass(frozen=True)
class ArtistProjection(_Record):
    artist_id: str
    name: str
    library_id: int | None = None
    missing: bool = False
    sort_name: str | None = None
    mbid: str | None = None


@dataclass(frozen=True)
class ArtistEdge(_Record):
    artist_id: str
    entity_id: str
    entity_kind: str
    role: str = ""
    library_id: int | None = None


@dataclass(frozen=True)
class GenerationManifest(_Record):
    generation_id: str
    source_identity: SourceIdentity
    verified: bool = False
    song_count: int = 0
    album_count: int = 0
    artist_count: int = 0

    @classmethod
    def from_dict(cls, value: dict) -> Self:
        return cls(**{**value, "source_identity": SourceIdentity.from_dict(value["source_identity"])})


@dataclass(frozen=True)
class StaticFilters(_Record):
    """可由本地实体投影直接评估的静态过滤条件；依赖调用者状态（如 starred）的过滤留给回源水合。"""

    album_ids: tuple[str, ...] | None = None
    years: tuple[int, ...] | None = None

    @classmethod
    def from_dict(cls, value: dict) -> Self:
        return cls(**{key: tuple(items) if items is not None else None
                      for key, items in value.items()})


EMPTY_STATIC_FILTERS = StaticFilters()
StopReason = Literal["complete", "cap", "soft", "hard", "unavailable"]


@dataclass(frozen=True)
class SearchRequest(_Record):
    query: str
    library_ids: tuple[int, ...] | None = None
    limit: int = 50
    limit_per_kind: int | None = None
    kind: str | None = None
    restrict_ids: frozenset[str] | None = None
    static_filters: StaticFilters = EMPTY_STATIC_FILTERS

    def to_dict(self) -> dict:
        value = super().to_dict()
        if self.restrict_ids is not None:
            value["restrict_ids"] = sorted(self.restrict_ids)
        return value

    @classmethod
    def from_dict(cls, value: dict) -> Self:
        fields = dict(value)
        if fields.get("library_ids") is not None:
            fields["library_ids"] = tuple(fields["library_ids"])
        if fields.get("restrict_ids") is not None:
            fields["restrict_ids"] = frozenset(fields["restrict_ids"])
        if "static_filters" in fields:
            fields["static_filters"] = StaticFilters.from_dict(fields["static_filters"])
        return cls(**fields)


@dataclass(frozen=True, order=True)
class EntityRef(_Record):
    kind: str
    upstream_id: str


@dataclass(frozen=True)
class MatchEvidence(_Record):
    span: tuple[int, int]
    term: str
    route: str
    match_type: str
    field: str
    role: str | None = None
    relation_id: str | None = None
    library_id: int | None = None
    cost: int = 0

    @classmethod
    def from_dict(cls, value: dict) -> Self:
        return cls(**{**value, "span": tuple(value["span"])})


@dataclass(frozen=True)
class CandidateHit(_Record):
    kind: str
    entity_id: str
    name: str
    library_id: int | None = None
    evidence: tuple[MatchEvidence, ...] = ()
    version_tags: tuple[str, ...] = ()
    duration_ms: int | None = None
    recording_mbid: str | None = None
    isrc: str | None = None
    main_artists: tuple[MatchEvidence, ...] = ()
    release: MatchEvidence | None = None
    main_artists_complete: bool = False

    @classmethod
    def from_dict(cls, value: dict) -> Self:
        fields = dict(value)
        for key in ("evidence", "main_artists"):
            if key in fields:
                fields[key] = tuple(MatchEvidence.from_dict(item) for item in fields[key])
        if fields.get("release") is not None:
            fields["release"] = MatchEvidence.from_dict(fields["release"])
        if "version_tags" in fields:
            fields["version_tags"] = tuple(fields["version_tags"])
        return cls(**fields)


@dataclass(frozen=True)
class CandidateSet(_Record):
    hits: tuple[CandidateHit, ...] = ()
    generation_id: str | None = None
    revision: str | None = None
    truncated: bool = False
    stop_reason: StopReason = "complete"
    route_counts: tuple[tuple[str, str, int], ...] = ()
    route_form_counts: tuple[tuple[str, int], ...] = ()
    opened_forms: int = 0
    query_spans: tuple[tuple[int, int], ...] = ()
    version_intent: str | None = None

    @classmethod
    def from_dict(cls, value: dict) -> Self:
        fields = {**value, "hits": tuple(CandidateHit.from_dict(v) for v in value["hits"])}
        for key in ("route_counts", "route_form_counts", "query_spans"):
            if key in fields:
                fields[key] = tuple(tuple(item) for item in fields[key])
        return cls(**fields)


@dataclass(frozen=True)
class RankedSet(_Record):
    ids: tuple[EntityRef, ...] = ()
    folded_count: int = 0
    elapsed_ms: float = 0
    truncated: bool = False

    @classmethod
    def from_dict(cls, value: dict) -> Self:
        return cls(**{**value, "ids": tuple(EntityRef.from_dict(item) for item in value["ids"])})
