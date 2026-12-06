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
        if not self.index_db_path.strip() or self.index_db_path == ":memory:":
            raise ValueError("INDEX_DB_PATH must be a persistent SQLite file")

    @classmethod
    def from_env(cls):
        return cls(
            navidrome_url=os.getenv("NAVIDROME_URL", cls.navidrome_url),
            navidrome_user=os.getenv("NAVIDROME_USER", ""),
            navidrome_password=os.getenv("NAVIDROME_PASSWORD", ""),
            index_refresh_seconds=float(os.getenv("INDEX_REFRESH_SECONDS", "300")),
            request_timeout_seconds=float(os.getenv("REQUEST_TIMEOUT_SECONDS", "60")),
            max_search_results=int(os.getenv("MAX_SEARCH_RESULTS", "5000")),
            max_query_variants=int(os.getenv("MAX_QUERY_VARIANTS", "8")),
            index_db_path=os.getenv("INDEX_DB_PATH", cls.index_db_path),
            custom_aliases_path=os.getenv("CUSTOM_ALIASES_PATH", ""),
            max_concurrent_searches=int(os.getenv("MAX_CONCURRENT_SEARCHES", "4")),
        )
