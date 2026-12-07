"""Configuration shared by the command line and container entry point."""

import json
import math
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from urllib.parse import urlsplit


def _extra_body(raw):
    error = "AI_ALIAS_EXTRA_BODY_JSON must be a JSON object without reserved fields"

    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError(error)
            result[key] = value
        return result

    def invalid_constant(_):
        raise ValueError(error)

    def check(value, depth=0):
        if depth > 16 or (isinstance(value, float) and not math.isfinite(value)):
            raise ValueError(error)
        if isinstance(value, dict):
            for child in value.values():
                check(child, depth + 1)
        elif isinstance(value, list):
            for child in value:
                check(child, depth + 1)

    try:
        if not isinstance(raw, str) or len(raw) > 8192:
            raise ValueError(error)
        value = json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid_constant) \
            if raw.strip() else {}
        reserved = {"model", "messages", "input", "stream", "store", "instructions",
                    "tools", "tool_choice", "functions", "function_call", "previous_response_id",
                    "conversation", "background", "stream_options"}
        if (not isinstance(value, dict) or len(value) > 32
                or any(key.strip().casefold() in reserved for key in value)):
            raise ValueError(error)
        check(value)
        return MappingProxyType(value)
    except (ValueError, TypeError, RecursionError):
        raise ValueError(error) from None


def _body_strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for child in value.values():
            yield from _body_strings(child)
    elif isinstance(value, list):
        for child in value:
            yield from _body_strings(child)


def _extra_headers(raw):
    """Validate private provider headers without echoing values in failures."""
    error = "AI_ALIAS_EXTRA_HEADERS_JSON must contain safe HTTP header strings"
    try:
        if not isinstance(raw, str) or len(raw) > 8192:
            raise ValueError(error)
        headers = json.loads(raw) if raw.strip() else {}
        if not isinstance(headers, dict) or len(headers) > 16:
            raise ValueError(error)
        result = {}
        reserved = {"authorization", "proxy-authorization", "host", "content-length",
                    "content-type", "transfer-encoding", "connection", "te", "trailer",
                    "upgrade", "accept-encoding", "cookie", "set-cookie"}
        for name, value in headers.items():
            if (not isinstance(name, str) or len(name) > 128
                    or not re.fullmatch(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+", name)
                    or name.lower() in reserved or name.lower() in result
                    or not isinstance(value, str) or len(value) > 2048
                    or value != value.strip()
                    or any(ord(char) < 32 or ord(char) > 126 for char in value)):
                raise ValueError(error)
            result[name.lower()] = value
        return MappingProxyType(result)
    except (ValueError, TypeError):
        raise ValueError(error) from None


@dataclass(frozen=True)
class Settings:
    navidrome_url: str = "http://127.0.0.1:14533"
    navidrome_user: str = field(default="", repr=False)
    navidrome_password: str = field(default="", repr=False)
    index_refresh_seconds: float = 300
    request_timeout_seconds: float = 60
    max_search_results: int = 5000
    max_query_variants: int = 8
    index_db_path: str = "/data/search_index.db"
    custom_aliases_path: str = ""
    max_concurrent_searches: int = 4
    search_enhancement_timeout_seconds: float = 5.0
    local_query_timeout_seconds: float = 1.0
    sync_page_size: int = 500
    sync_page_delay_ms: int = 0
    full_reconcile_hours: float = 24
    navidrome_db_path: str = ""
    ai_alias_base_url: str = "https://api.deepseek.com/v1"
    ai_alias_api_key: str = field(default="", repr=False)
    ai_alias_model: str = "deepseek-chat"
    ai_alias_wire_api: str = "chat_completions"
    ai_alias_extra_headers_json: str = field(default="", repr=False)
    ai_alias_extra_headers: Mapping[str, str] = field(init=False, repr=False, compare=False)
    ai_alias_extra_body_json: str = field(default="", repr=False)
    ai_alias_extra_body: Mapping = field(init=False, repr=False, compare=False)
    ai_alias_extra_body_secrets: tuple[str, ...] = field(init=False, repr=False, compare=False)
    ai_alias_timeout_seconds: float = 2.5
    ai_alias_max_concurrent: int = 2
    ai_alias_request_budget: int = 30
    ai_alias_budget_window_seconds: float = 60.0
    ai_alias_failure_backoff_seconds: float = 15.0
    ai_alias_min_local_hits: int = 3
    ai_work_min_targets: int = 8
    work_first_page_songs: int = 0
    ai_alias_cache_path: str = "/data/ai_alias_cache.db"

    def __post_init__(self):
        if self.ai_alias_wire_api not in {"chat_completions", "responses"}:
            raise ValueError("AI_ALIAS_WIRE_API must be chat_completions or responses")
        object.__setattr__(self, "ai_alias_extra_headers",
                           _extra_headers(self.ai_alias_extra_headers_json))
        body = _extra_body(self.ai_alias_extra_body_json)
        object.__setattr__(self, "ai_alias_extra_body", body)
        object.__setattr__(self, "ai_alias_extra_body_secrets", tuple(_body_strings(body)))
        for name in ("search_enhancement_timeout_seconds", "local_query_timeout_seconds",
                     "ai_alias_budget_window_seconds", "ai_alias_failure_backoff_seconds"):
            value = getattr(self, name)
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name.upper()} must be positive and finite")
        for name in ("ai_alias_max_concurrent", "ai_alias_request_budget"):
            value = getattr(self, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name.upper()} must be a positive integer")
        for name, maximum in (("ai_work_min_targets", 32), ("work_first_page_songs", 150)):
            value = getattr(self, name)
            if type(value) is not int or not 0 <= value <= maximum:
                raise ValueError(f"{name.upper()} must be between 0 and {maximum}")
        url = urlsplit(self.navidrome_url)
        if url.scheme not in {"http", "https"} or not url.hostname:
            raise ValueError("NAVIDROME_URL must be an absolute HTTP(S) URL")
        if url.query or url.fragment or url.username or url.password:
            raise ValueError("NAVIDROME_URL cannot contain credentials, a query or fragment")
        if any(not math.isfinite(value) or value <= 0
               for value in (self.index_refresh_seconds, self.request_timeout_seconds)):
            raise ValueError("Refresh interval and request timeout must be positive and finite")
        if min(self.max_search_results, self.max_query_variants, self.max_concurrent_searches) < 1:
            raise ValueError("Search limits must be positive")
        if type(self.sync_page_size) is not int or self.sync_page_size <= 0:
            raise ValueError("SYNC_PAGE_SIZE must be a positive integer")
        if type(self.sync_page_delay_ms) is not int or self.sync_page_delay_ms < 0:
            raise ValueError("SYNC_PAGE_DELAY_MS must be a nonnegative integer")
        if not math.isfinite(self.full_reconcile_hours) or self.full_reconcile_hours <= 0:
            raise ValueError("FULL_RECONCILE_HOURS must be positive and finite")
        if not self.index_db_path.strip() or self.index_db_path == ":memory:":
            raise ValueError("INDEX_DB_PATH must be a persistent SQLite file")
        ai_url = urlsplit(self.ai_alias_base_url)
        if (ai_url.scheme not in {"http", "https"} or not ai_url.hostname
                or ai_url.username or ai_url.password or ai_url.query or ai_url.fragment):
            raise ValueError("AI_ALIAS_BASE_URL must be an absolute HTTP(S) URL without credentials")
        if (not math.isfinite(self.ai_alias_timeout_seconds)
                or self.ai_alias_timeout_seconds <= 0):
            raise ValueError("AI_ALIAS_TIMEOUT_SECONDS must be positive and finite")
        if type(self.ai_alias_min_local_hits) is not int or self.ai_alias_min_local_hits < 0:
            raise ValueError("AI_ALIAS_MIN_LOCAL_HITS must be a nonnegative integer")
        if not self.ai_alias_model.strip():
            raise ValueError("AI_ALIAS_MODEL must not be blank")
        if not self.ai_alias_cache_path.strip() or self.ai_alias_cache_path == ":memory:":
            raise ValueError("AI_ALIAS_CACHE_PATH must be a persistent SQLite file")
        from pathlib import Path

        if Path(self.ai_alias_cache_path).resolve() == Path(self.index_db_path).resolve():
            raise ValueError("AI_ALIAS_CACHE_PATH must differ from INDEX_DB_PATH")

    @classmethod
    def from_env(cls):
        def value(name, default):
            raw = os.getenv(name)
            # Keep meaningful whitespace in credentials/paths; only wholly
            # empty values fall back, as with Compose's ${VAR:-default}.
            return raw if raw is not None and raw.strip() else str(default)

        return cls(
            navidrome_url=value("NAVIDROME_URL", cls.navidrome_url),
            navidrome_user=value("NAVIDROME_USER", cls.navidrome_user),
            navidrome_password=value("NAVIDROME_PASSWORD", cls.navidrome_password),
            index_refresh_seconds=float(value("INDEX_REFRESH_SECONDS", cls.index_refresh_seconds)),
            request_timeout_seconds=float(value("REQUEST_TIMEOUT_SECONDS", cls.request_timeout_seconds)),
            max_search_results=int(value("MAX_SEARCH_RESULTS", cls.max_search_results)),
            max_query_variants=int(value("MAX_QUERY_VARIANTS", cls.max_query_variants)),
            index_db_path=value("INDEX_DB_PATH", cls.index_db_path),
            custom_aliases_path=value("CUSTOM_ALIASES_PATH", cls.custom_aliases_path),
            max_concurrent_searches=int(value("MAX_CONCURRENT_SEARCHES", cls.max_concurrent_searches)),
            search_enhancement_timeout_seconds=float(value(
                "SEARCH_ENHANCEMENT_TIMEOUT_SECONDS", cls.search_enhancement_timeout_seconds)),
            local_query_timeout_seconds=float(value(
                "LOCAL_QUERY_TIMEOUT_SECONDS", cls.local_query_timeout_seconds)),
            ai_alias_max_concurrent=int(value("AI_ALIAS_MAX_CONCURRENT", cls.ai_alias_max_concurrent)),
            ai_alias_request_budget=int(value("AI_ALIAS_REQUEST_BUDGET", cls.ai_alias_request_budget)),
            ai_alias_budget_window_seconds=float(value(
                "AI_ALIAS_BUDGET_WINDOW_SECONDS", cls.ai_alias_budget_window_seconds)),
            ai_alias_failure_backoff_seconds=float(value(
                "AI_ALIAS_FAILURE_BACKOFF_SECONDS", cls.ai_alias_failure_backoff_seconds)),
            sync_page_size=int(value("SYNC_PAGE_SIZE", cls.sync_page_size)),
            sync_page_delay_ms=int(value("SYNC_PAGE_DELAY_MS", cls.sync_page_delay_ms)),
            full_reconcile_hours=float(value("FULL_RECONCILE_HOURS", cls.full_reconcile_hours)),
            navidrome_db_path=value("NAVIDROME_DB_PATH", cls.navidrome_db_path),
            ai_alias_base_url=value("AI_ALIAS_BASE_URL", cls.ai_alias_base_url),
            ai_alias_api_key=value("AI_ALIAS_API_KEY", ""),
            ai_alias_model=value("AI_ALIAS_MODEL", cls.ai_alias_model),
            ai_alias_wire_api=value("AI_ALIAS_WIRE_API", cls.ai_alias_wire_api),
            ai_alias_extra_headers_json=value("AI_ALIAS_EXTRA_HEADERS_JSON", ""),
            ai_alias_extra_body_json=value("AI_ALIAS_EXTRA_BODY_JSON", ""),
            ai_alias_timeout_seconds=float(value(
                "AI_ALIAS_TIMEOUT_SECONDS", cls.ai_alias_timeout_seconds)),
            ai_alias_min_local_hits=int(value("AI_ALIAS_MIN_LOCAL_HITS", cls.ai_alias_min_local_hits)),
            ai_work_min_targets=int(value("AI_WORK_MIN_TARGETS", cls.ai_work_min_targets)),
            work_first_page_songs=int(value("WORK_FIRST_PAGE_SONGS", cls.work_first_page_songs)),
            ai_alias_cache_path=value("AI_ALIAS_CACHE_PATH", cls.ai_alias_cache_path),
        )
