"""Configuration shared by the command line and container entry point."""

import math
import os
from dataclasses import dataclass
from urllib.parse import urlsplit


@dataclass(frozen=True)
class Settings:
    navidrome_url: str = "http://127.0.0.1:14533"
    navidrome_user: str = ""
    navidrome_password: str = ""
    index_refresh_seconds: float = 300
    request_timeout_seconds: float = 60
    max_search_results: int = 5000
    max_query_variants: int = 8
    index_db_path: str = "/data/search_index.db"
    custom_aliases_path: str = ""
    max_concurrent_searches: int = 4
    sync_page_size: int = 500
    sync_page_delay_ms: int = 0
    full_reconcile_hours: float = 24
    navidrome_db_path: str = ""

    def __post_init__(self):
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
            sync_page_size=int(value("SYNC_PAGE_SIZE", cls.sync_page_size)),
            sync_page_delay_ms=int(value("SYNC_PAGE_DELAY_MS", cls.sync_page_delay_ms)),
            full_reconcile_hours=float(value("FULL_RECONCILE_HOURS", cls.full_reconcile_hours)),
            navidrome_db_path=value("NAVIDROME_DB_PATH", cls.navidrome_db_path),
        )
