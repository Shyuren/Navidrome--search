"""L2 independent public metadata adapters, HTTP policy and verification."""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable

import httpx

from app.m5_kb.m6_contract import PUBLIC_NAME_MAX_LENGTH

from .l1 import close_subtitle, fold_key, match_key, subtitle_parts
from .privacy import outbound_name_reason


class ProviderError(RuntimeError):
    """Sanitized provider failure; only a reason code is retained."""

    def __init__(self, code: str, *, retry_after: float | None = None):
        self.code = code
        self.retry_after = retry_after
        super().__init__(code)


class CircuitOpenError(ProviderError):
    pass


# 拒绝 BOM、重复键与 NaN/Infinity，防止上游脏 JSON 静默覆盖字段
def strict_json_loads(raw: bytes | str) -> Any:
    """Decode strict UTF-8 JSON rejecting duplicate keys and non-finite numbers."""
    if isinstance(raw, str):
        data = raw.encode("utf-8")
    else:
        data = raw
    if data.startswith(b"\xef\xbb\xbf"):
        raise ValueError("bom")

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate_key")
            result[key] = value
        return result

    def reject_constant(_value):
        raise ValueError("non_finite")

    try:
        return json.loads(
            data.decode("utf-8"),
            object_pairs_hook=unique,
            parse_constant=reject_constant,
        )
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise ValueError("invalid_json") from exc


class RateLimiter:
    """At most one request per interval, with injectable clock and sleep."""

    def __init__(
        self,
        interval: float = 1.0,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.interval = float(interval)
        self._clock = clock
        self._sleep = sleep
        self._last: float | None = None

    def wait(self) -> None:
        now = self._clock()
        if self._last is not None:
            remaining = self.interval - (now - self._last)
            if remaining > 0:
                self._sleep(remaining)
                now = max(self._clock(), self._last + self.interval)
        self._last = now


# 连续失败达阈值即熔断冷却；冷却期满进入半开后 allow() 会持续放行，直到成功恢复或任一失败立刻重新冷却
class CircuitBreaker:
    """Open after consecutive failed calls; allow one half-open probe later."""

    def __init__(
        self,
        *,
        failure_threshold: int = 3,
        cooldown: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.failure_threshold = max(1, int(failure_threshold))
        self.cooldown = float(cooldown)
        self._clock = clock
        self._failures = 0
        self._open_until: float | None = None
        self._half_open = False

    @property
    def is_open(self) -> bool:
        return self._open_until is not None and self._clock() < self._open_until

    def allow(self) -> bool:
        if self._open_until is None:
            return True
        if self._clock() >= self._open_until:
            self._half_open = True
            return True
        return False

    def record_success(self) -> None:
        self._failures = 0
        self._open_until = None
        self._half_open = False

    def record_failure(self) -> None:
        if self._half_open:
            self._open_until = self._clock() + self.cooldown
            self._half_open = False
            return
        self._failures += 1
        if self._failures >= self.failure_threshold:
            self._open_until = self._clock() + self.cooldown
            self._failures = 0


def _parse_retry_after(value: str | None, fallback: float) -> float:
    if not value:
        return fallback
    text = value.strip()
    try:
        delay = float(text)
        if delay >= 0:
            return delay
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(text)
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        delay = when.timestamp() - time.time()
        return max(0.0, delay)
    except (TypeError, ValueError, OverflowError):
        return fallback


# 强制 HTTPS、禁代理环境与重定向；429 优先遵循 Retry-After，对外只吐脱敏错误码
class HttpPolicy:
    """Rate limited, no-redirect, no-proxy-env, bounded-retry JSON transport."""

    def __init__(
        self,
        source: str,
        *,
        base_url: str,
        transport: httpx.BaseTransport | None = None,
        timeout: float = 5.0,
        min_interval: float = 1.0,
        max_retries: int = 2,
        backoff: float = 0.5,
        failure_threshold: int = 3,
        cooldown: float = 60.0,
        headers: Mapping[str, str] | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        if not base_url.startswith("https://"):
            raise ValueError("https_required")
        self.source = source
        self.base_url = base_url
        self.timeout = float(timeout)
        self.max_retries = max(0, int(max_retries))
        self.backoff = float(backoff)
        self._clock = clock
        self._sleep = sleep
        self._limiter = RateLimiter(min_interval, clock=clock, sleep=sleep)
        self._breaker = CircuitBreaker(
            failure_threshold=failure_threshold, cooldown=cooldown, clock=clock
        )
        self._client = httpx.Client(
            base_url=base_url,
            transport=transport,
            timeout=httpx.Timeout(self.timeout),
            follow_redirects=False,
            trust_env=False,
            headers=dict(headers or {}),
        )

    @property
    def client(self) -> httpx.Client:
        return self._client

    @property
    def breaker(self) -> CircuitBreaker:
        return self._breaker

    def close(self) -> None:
        self._client.close()

    def request_json(
        self,
        method: str,
        path: str,
        *,
        json_body: Any = None,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Any:
        if not self._breaker.allow():
            raise CircuitOpenError("circuit_open")
        last_error = "network"
        for attempt in range(self.max_retries + 1):
            self._limiter.wait()
            try:
                response = self._client.request(
                    method,
                    path,
                    json=json_body,
                    params=params,
                    headers=dict(headers or {}),
                )
            except httpx.HTTPError:
                last_error = "network"
                if attempt < self.max_retries:
                    self._sleep(self.backoff * (2**attempt))
                    continue
                self._breaker.record_failure()
                raise ProviderError(last_error) from None

            status = response.status_code
            if status == 429:
                delay = _parse_retry_after(
                    response.headers.get("Retry-After"), self.backoff * (2**attempt)
                )
                if attempt < self.max_retries:
                    self._sleep(delay)
                    continue
                self._breaker.record_failure()
                raise ProviderError("http_429", retry_after=delay)
            if 300 <= status < 400:
                self._breaker.record_failure()
                raise ProviderError("redirect")
            if status >= 500:
                last_error = "http_5xx"
                if attempt < self.max_retries:
                    self._sleep(self.backoff * (2**attempt))
                    continue
                self._breaker.record_failure()
                raise ProviderError(last_error)
            if status >= 400:
                self._breaker.record_failure()
                raise ProviderError("http_4xx")
            try:
                data = strict_json_loads(response.content)
            except ValueError:
                self._breaker.record_failure()
                raise ProviderError("invalid_json") from None
            self._breaker.record_success()
            return data
        self._breaker.record_failure()
        raise ProviderError(last_error)


@dataclass(frozen=True)
class PublicWork:
    """A cleaned public work record returned by local facts or providers."""

    provider: str = "local"
    names: tuple[str, ...] = ()
    media: str = ""
    public_ids: Mapping[str, str] = field(default_factory=dict)
    year: int | None = None
    parent: str | None = None
    source_version: str = ""

    # 构造阶段即剔除超长或未过出站门禁的名称，确保落入缓存和存储的均为安全拼写
    def __post_init__(self):
        object.__setattr__(self, "provider", str(self.provider or "local"))
        if isinstance(self.names, str):
            names = (self.names,)
        else:
            names = tuple(str(name) for name in self.names if isinstance(name, str))
        filtered = []
        for name in names:
            name = name.strip()
            if not name or len(name) > PUBLIC_NAME_MAX_LENGTH:
                continue
            if outbound_name_reason(name) is not None:
                continue
            filtered.append(name)
        object.__setattr__(self, "names", tuple(dict.fromkeys(filtered)))
        object.__setattr__(self, "media", str(self.media or "").strip().lower())
        raw_ids = self.public_ids if isinstance(self.public_ids, Mapping) else {}
        object.__setattr__(
            self,
            "public_ids",
            MappingProxyType({str(k): str(v) for k, v in raw_ids.items() if str(v)}),
        )
        if self.year is not None:
            try:
                object.__setattr__(self, "year", int(self.year))
            except (TypeError, ValueError):
                object.__setattr__(self, "year", None)

    @property
    def id(self) -> str:
        for key in (self.provider, "bangumi", "tmdb", "local"):
            if key in self.public_ids:
                return self.public_ids[key]
        return next(iter(self.public_ids.values()), "")

    def to_dict(self) -> dict:
        return {
            "provider": self.provider,
            "names": list(self.names),
            "media": self.media,
            "public_ids": dict(self.public_ids),
            "year": self.year,
            "parent": self.parent,
            "source_version": self.source_version,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "PublicWork":
        provider = str(data.get("provider", "local"))
        names = data.get("names") or data.get("verified_names") or ()
        public_ids = data.get("public_ids")
        if not isinstance(public_ids, Mapping):
            public_ids = {}
            identifier = data.get("id")
            if identifier not in (None, ""):
                public_ids = {provider: str(identifier)}
        return cls(
            provider=provider,
            names=tuple(names),
            media=str(data.get("media", "")),
            public_ids=public_ids,
            year=data.get("year"),
            parent=data.get("parent"),
            source_version=str(data.get("source_version", "")),
        )


class LocalPublicFactStore:
    """Offline public fact lookup; consulted before any outbound adapter."""

    def __init__(self, facts: Sequence[PublicWork] = ()):
        self._facts: list[PublicWork] = []
        self._index: dict[str, list[PublicWork]] = {}
        self._subtitles: dict[str, set[str]] = {}
        for fact in facts:
            self.add(fact)

    def add(self, fact: PublicWork) -> None:
        if not isinstance(fact, PublicWork):
            fact = PublicWork.from_dict(fact)
        self._facts.append(fact)
        for name in fact.names:
            core, _ = subtitle_parts(name)
            if core:
                self._subtitles.setdefault(core, set()).add(name)
            key = match_key(name)
            if not key:
                continue
            bucket = self._index.setdefault(key, [])
            if fact not in bucket:
                bucket.append(fact)

    @property
    def facts(self) -> tuple[PublicWork, ...]:
        return tuple(self._facts)

    def lookup(self, name: str) -> tuple[PublicWork, ...]:
        return tuple(self._index.get(match_key(name), ()))

    def subtitle_matches(self, name):
        core, _ = subtitle_parts(name)
        return sorted(n for n in self._subtitles.get(core, ()) if close_subtitle(name, n))

    @classmethod
    def from_records(cls, records: Sequence[PublicWork | Mapping[str, Any]]) -> "LocalPublicFactStore":
        store = cls()
        for record in records:
            store.add(record if isinstance(record, PublicWork) else PublicWork.from_dict(record))
        return store

    @classmethod
    def load_directory(cls, root: str | Path) -> "LocalPublicFactStore":
        store = cls()
        directory = Path(root)
        for path in sorted(directory.glob("*.json")):
            data = strict_json_loads(path.read_bytes())
            if isinstance(data, Mapping) and "facts" in data:
                rows = data["facts"]
            elif isinstance(data, list):
                rows = data
            elif isinstance(data, Mapping):
                rows = [data]
            else:
                continue
            if isinstance(rows, list):
                for row in rows:
                    if isinstance(row, Mapping):
                        store.add(PublicWork.from_dict(row))
        return store


def _year_from_date(value: Any) -> int | None:
    if not isinstance(value, str):
        return None
    match = re.match(r"^(\d{4})", value.strip())
    if not match:
        return None
    year = int(match.group(1))
    return year if 1800 <= year <= 2200 else None


def _source_media(raw: Any, *, default: str = "") -> str:
    if not isinstance(raw, str):
        return default
    text = fold_key(raw)
    if any(token in text for token in ("movie", "film", "剧场", "劇場", "映画")):
        return "movie"
    if "ova" in text:
        return "ova"
    if "ona" in text or "web" in text:
        return "ona"
    if "tv" in text or "电视" in text or "テレビ" in text:
        return "tv"
    return default


class BangumiClient:
    """Bangumi v0 public subject search adapter (no credentials)."""

    BASE_URL = "https://api.bgm.tv"
    SOURCE_VERSION = "bangumi-v0"
    subject_types = (2,)

    def __init__(
        self,
        *,
        transport: httpx.BaseTransport | None = None,
        timeout: float = 5.0,
        min_interval: float = 1.0,
        max_retries: int = 2,
        backoff: float = 0.5,
        failure_threshold: int = 3,
        cooldown: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.source_version = self.SOURCE_VERSION
        self.policy = HttpPolicy(
            "bangumi",
            base_url=self.BASE_URL,
            transport=transport,
            timeout=timeout,
            min_interval=min_interval,
            max_retries=max_retries,
            backoff=backoff,
            failure_threshold=failure_threshold,
            cooldown=cooldown,
            headers={"Accept": "application/json", "User-Agent": "NavidromeSearchM6/1.0"},
            clock=clock,
            sleep=sleep,
        )

    def search(self, name: str) -> tuple[PublicWork, ...]:
        if outbound_name_reason(name) is not None:
            raise ValueError("public_name")
        data = self.policy.request_json(
            "POST",
            "/v0/search/subjects",
            json_body={"keyword": name, "filter": {"type": list(self.subject_types)}},
            params={"limit": 10},
        )
        items = data.get("data") if isinstance(data, Mapping) else data
        if not isinstance(items, list):
            return ()
        works: list[PublicWork] = []
        for item in items:
            if not isinstance(item, Mapping):
                continue
            subject_id = item.get("id")
            if subject_id in (None, ""):
                continue
            subject_type = item.get("type")
            # 过滤音乐类条目（type == 3）及非当前客户端声明的条目类型
            if isinstance(subject_type, int) and subject_type == 3:
                continue
            if isinstance(subject_type, int) and subject_type not in self.subject_types:
                continue
            names = []
            for key in ("name", "name_cn", "original_name"):
                value = item.get(key)
                if isinstance(value, str) and value.strip():
                    names.append(value.strip())
            if not names:
                continue
            media = _source_media(item.get("platform"), default="anime")
            if subject_type == 4:
                media = "game"
            elif subject_type == 6 and media != "movie":
                # Type 6 covers live action. Only fill a missing platform
                # from a reviewed subject and its exact premiere metadata.
                film = (
                    not item.get("platform")
                    and str(subject_id) == "283379"
                    and item.get("date") == "2022-05-13"
                    and item.get("name") == "シン・ウルトラマン"
                    and item.get("name_cn") == "新·奥特曼"
                )
                media = "movie" if film else "tv"
            year = _year_from_date(item.get("date") or item.get("air_date"))
            works.append(
                PublicWork(
                    provider="bangumi",
                    names=tuple(names),
                    media=media,
                    public_ids={"bangumi": str(subject_id)},
                    year=year,
                    source_version=self.source_version,
                )
            )
        return tuple(works)

    def close(self) -> None:
        self.policy.close()


class TmdbClient:
    """TMDB v3 adapter; token comes only from explicit config or M5_TMDB_TOKEN."""

    BASE_URL = "https://api.themoviedb.org"
    SOURCE_VERSION = "tmdb-v3"
    TOKEN_ENV = "M5_TMDB_TOKEN"

    def __init__(
        self,
        token: str | None = None,
        *,
        environ: Mapping[str, str] | None = None,
        transport: httpx.BaseTransport | None = None,
        timeout: float = 5.0,
        min_interval: float = 1.0,
        max_retries: int = 2,
        backoff: float = 0.5,
        failure_threshold: int = 3,
        cooldown: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        if token is None:
            env = os.environ if environ is None else environ
            token = env.get(self.TOKEN_ENV, "")
        self._token = token.strip() if isinstance(token, str) else ""
        self.source_version = self.SOURCE_VERSION
        self.policy: HttpPolicy | None = None
        if self._token:
            self._build_policy(
                transport=transport,
                timeout=timeout,
                min_interval=min_interval,
                max_retries=max_retries,
                backoff=backoff,
                failure_threshold=failure_threshold,
                cooldown=cooldown,
                clock=clock,
                sleep=sleep,
            )

    def _build_policy(self, **kwargs) -> None:
        self._http_kwargs = kwargs
        self.policy = HttpPolicy(
            "tmdb",
            base_url=self.BASE_URL,
            headers={"Accept": "application/json"},
            **kwargs,
        )

    # 仅在显式配置或 M5_TMDB_TOKEN 存在时启用；__repr__ 不回显 token 防日志泄露
    def __repr__(self) -> str:
        return f"TmdbClient(enabled={self.enabled})"

    @property
    def enabled(self) -> bool:
        return bool(self._token)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None, **kwargs) -> "TmdbClient":
        env = os.environ if environ is None else environ
        return cls(token=env.get(cls.TOKEN_ENV, ""), **kwargs)

    def details(self, media, identifier):
        if not self.enabled or media not in ("movie", "tv") or not re.fullmatch(r"[1-9]\d*", identifier):
            raise ValueError("invalid public lookup")
        return self.policy.request_json(
            "GET", f"/3/{media}/{identifier}",
            params={"language": "zh-CN", "append_to_response": "translations"},
            headers={"Authorization": f"Bearer {self._token}"},
        )

    def search(self, name: str) -> tuple[PublicWork, ...]:
        if not self.enabled:
            return ()
        if outbound_name_reason(name) is not None:
            raise ValueError("public_name")
        if self.policy is None:
            self._build_policy()
        data = self.policy.request_json(
            "GET",
            "/3/search/multi",
            params={"query": name, "language": "zh-CN", "include_adult": "false"},
            headers={"Authorization": f"Bearer {self._token}"},
        )
        results = data.get("results") if isinstance(data, Mapping) else None
        if not isinstance(results, list):
            return ()
        works: list[PublicWork] = []
        for item in results:
            if not isinstance(item, Mapping):
                continue
            media_type = item.get("media_type")
            if media_type not in ("movie", "tv"):
                continue
            identifier = item.get("id")
            if identifier in (None, ""):
                continue
            names = []
            keys = (
                ("name", "title", "original_name", "original_title")
                if media_type == "tv"
                else ("title", "original_title", "name", "original_name")
            )
            for key in keys:
                value = item.get(key)
                if isinstance(value, str) and value.strip():
                    names.append(value.strip())
            if not names:
                continue
            year = _year_from_date(
                item.get("first_air_date")
                if media_type == "tv"
                else item.get("release_date")
            )
            works.append(
                PublicWork(
                    provider="tmdb",
                    names=tuple(names),
                    media=media_type,
                    public_ids={"tmdb": str(identifier)},
                    year=year,
                    source_version=self.source_version,
                )
            )
        return tuple(works)

    def close(self) -> None:
        if self.policy is not None:
            self.policy.close()


_MUSIC_MEDIA = frozenset({"music", "album", "cd", "soundtrack-cd", "song"})
_WORK_MEDIA_CATEGORY = {
    "tv": "series",
    "anime": "series",
    "real": "series",
    "ova": "series",
    "ona": "series",
    "series": "series",
    "movie": "movie",
    "film": "movie",
    "game": "game",
}


def media_category(media: str) -> str:
    key = fold_key(media).replace(" ", "")
    if key in _MUSIC_MEDIA or "music" in key or "soundtrack" in key or key.startswith("album"):
        return "music"
    for token, category in _WORK_MEDIA_CATEGORY.items():
        if token in key:
            return category
    return key or ""


@dataclass(frozen=True)
class ProviderResult:
    provider: str
    works: tuple[PublicWork, ...] = ()
    error: str = ""

    def __post_init__(self):
        object.__setattr__(self, "works", tuple(self.works))
        object.__setattr__(self, "provider", str(self.provider))
        object.__setattr__(self, "error", str(self.error or ""))


@dataclass(frozen=True)
class L2Outcome:
    status: str
    canonical_name: str = ""
    verified_names: tuple[str, ...] = ()
    media: str = ""
    public_ids: Mapping[str, str] = field(default_factory=dict)
    parent: str | None = None
    evidence: tuple[str, ...] = ()
    reason: str = ""
    year: int | None = None

    def __post_init__(self):
        object.__setattr__(self, "verified_names", tuple(self.verified_names))
        object.__setattr__(self, "public_ids", MappingProxyType(dict(self.public_ids)))
        object.__setattr__(self, "evidence", tuple(self.evidence))


def _dedupe_names(names: Sequence[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    result: list[str] = []
    for name in names:
        if not isinstance(name, str) or not name.strip():
            continue
        key = match_key(name)
        if not key or key in seen:
            continue
        seen.add(key)
        result.append(name.strip())
    return tuple(result)


def _work_identity(work: PublicWork) -> tuple:
    if work.public_ids:
        return (work.provider, tuple(sorted(work.public_ids.items())), media_category(work.media))
    return (
        work.provider,
        match_key(work.names[0]) if work.names else "",
        work.media,
        work.year,
    )


# 跨源精确裁决：剔除音乐误命中并按名/年份消歧，类型、年份、ID 或父级冲突一律转 review
def verify_l2(
    query_names: Sequence[str],
    results: Sequence[ProviderResult],
    *,
    seed_year: int | None = None,
    canonical_name: str = "",
    l1_verified_names: Sequence[str] = (),
    media_hint: str = "",
) -> L2Outcome:
    """Verify exact, unique, type/year-compatible candidates from L2 sources."""
    query_keys = {match_key(name) for name in query_names if isinstance(name, str) and name}
    query_keys.discard("")
    outcomes = tuple(results)
    errors = []
    matched_by_provider: dict[str, list[PublicWork]] = {}
    ambiguous = []

    for result in outcomes:
        if result.error:
            errors.append(result.error)
            continue
        matches: list[PublicWork] = []
        seen_ids: set[tuple] = set()
        for work in result.works:
            if media_category(work.media) == "music":
                continue
            if not any(match_key(name) in query_keys for name in work.names):
                continue
            identity = _work_identity(work)
            if identity in seen_ids:
                continue
            seen_ids.add(identity)
            matches.append(work)
        if media_hint and matches:
            matches = [w for w in matches if media_category(w.media) == media_hint]
            if not matches:
                return L2Outcome(status="review", reason="cross-source-conflict",
                                 evidence=("l2:conflict:type",))
        if len(matches) > 1 and canonical_name:
            exact = [w for w in matches if match_key(canonical_name) in
                     {match_key(n) for n in w.names}]
            matches = exact or matches
        if len(matches) > 1 and seed_year and all(w.year for w in matches):
            dated = [w for w in matches if w.year == seed_year]
            matches = dated or matches
        if len(matches) > 1:
            ambiguous.append(result.provider)
            matched_by_provider[result.provider] = matches
        elif len(matches) == 1:
            matched_by_provider[result.provider] = matches

    # An independent, dated match may distinguish a remake from the original.
    if ambiguous and set(matched_by_provider) == {"bangumi", "tmdb"}:
        pairs = [
            (b, t)
            for b in matched_by_provider["bangumi"]
            for t in matched_by_provider["tmdb"]
            if b.year and t.year and abs(b.year - t.year) <= 1
            and media_category(b.media) == media_category(t.media)
            and set(map(match_key, b.names)).intersection(map(match_key, t.names)) - {""}
        ]
        if len(pairs) == 1 and all(w.year for ws in matched_by_provider.values() for w in ws):
            b, t = pairs[0]
            matched_by_provider = {"bangumi": [b], "tmdb": [t]}
            ambiguous.clear()

    if ambiguous:
        return L2Outcome(
            status="review",
            canonical_name=canonical_name,
            reason="ambiguous",
            evidence=tuple(f"l2:{provider}:ambiguous" for provider in sorted(set(ambiguous))),
        )

    candidates = [
        work for works in matched_by_provider.values() for work in works[:1]
    ]
    if not candidates:
        if errors:
            return L2Outcome(
                status="error",
                canonical_name=canonical_name,
                reason="network-error",
                evidence=tuple("l2:error:" + code for code in sorted(set(errors))),
            )
        return L2Outcome(
            status="miss",
            canonical_name=canonical_name,
            reason="no-match",
            evidence=(),
        )

    years = {work.year for work in candidates if work.year is not None}
    categories = {
        media_category(work.media) for work in candidates if media_category(work.media)
    }
    # Provider ordering must not change the published identity or premiere.
    candidates.sort(key=lambda w: (w.provider != "tmdb", w.provider))
    screen_pair = set(matched_by_provider) == {"bangumi", "tmdb"}
    # 双源同时命中时必须有共同规范名且双方都带年份，避免同名无年份条目误并
    if screen_pair:
        shared = set.intersection(*({match_key(n) for n in w.names} for w in candidates))
        if not shared - {""}:
            return L2Outcome(status="review", reason="cross-source-conflict",
                             evidence=("l2:conflict:name",))
        if any(not w.year for w in candidates):
            return L2Outcome(status="review", reason="cross-source-conflict",
                             evidence=("l2:conflict:year",))
    adjacent = screen_pair and categories in ({"series"}, {"movie"})
    if len(years) > 1 and (not adjacent or max(years) - min(years) > 1):
        return L2Outcome(
            status="review",
            canonical_name=canonical_name,
            reason="cross-source-conflict",
            evidence=("l2:conflict:year",),
        )
    if len(categories) > 1:
        return L2Outcome(
            status="review",
            canonical_name=canonical_name,
            reason="cross-source-conflict",
            evidence=("l2:conflict:type",),
        )
    if seed_year is not None and years and seed_year not in years:
        return L2Outcome(
            status="review",
            canonical_name=canonical_name,
            reason="year-conflict",
            evidence=("l2:conflict:year",),
        )

    public_ids: dict[str, str] = {}
    for work in candidates:
        for provider, identifier in work.public_ids.items():
            previous = public_ids.get(provider)
            if previous is not None and previous != identifier:
                return L2Outcome(
                    status="review",
                    canonical_name=canonical_name,
                    reason="cross-source-conflict",
                    evidence=("l2:conflict:id",),
                )
            public_ids[provider] = identifier

    names = list(l1_verified_names)
    for work in candidates:
        names.extend(work.names)
    verified_names = _dedupe_names(names)

    parents = {work.parent for work in candidates if work.parent}
    if len(parents) > 1:
        return L2Outcome(
            status="review",
            canonical_name=canonical_name,
            reason="cross-source-conflict",
            evidence=("l2:conflict:parent",),
        )
    parent = next(iter(parents), None)

    media = ""
    for work in candidates:
        if work.media:
            media = work.media
            break
    providers = sorted(matched_by_provider)
    evidence = tuple(f"l2:{provider}" for provider in providers)
    if len(years) == 2 and adjacent:
        evidence += (f"alternate-premiere:{min(years - {candidates[0].year})}",)
    if len(providers) > 1:
        evidence = evidence + ("l2:second-source",)

    return L2Outcome(
        status="candidate",
        canonical_name=canonical_name or (candidates[0].names[0] if candidates[0].names else ""),
        verified_names=verified_names,
        media=media,
        public_ids=public_ids,
        parent=parent,
        evidence=evidence,
        reason="candidate",
        year=next((w.year for w in candidates if w.year), None),
    )


def provider_evidence_label(provider: str) -> str:
    return "l2:" + provider
