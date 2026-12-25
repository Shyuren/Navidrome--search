"""SQLite persistent discovery dedup cache with transaction leases."""

from __future__ import annotations

# M6 公开作品发现的持久化去重缓存（SQLite WAL + 行级租约）。
# 用 8 列版本复合主键隔离不同规则/词典/数据源/模型的结果；同一键在途期间通过 lease_owner +
# lease_expires_at 避免并发重复打外部站，网络错误落带 retry_at 的短期错误态，失败不覆盖终态结果。
import json
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .l1 import DEFAULT_LEXICON, canonical_name_digest
from .l2 import ProviderError
from .l3 import schema_version

DEFAULT_RULE_VERSION = "m6-l1-v3"
DEFAULT_SOURCE_VERSION = "v1"
DEFAULT_LEASE_TTL = 30.0
DEFAULT_RETRY_AFTER = 5.0

TERMINAL_OUTCOMES = frozenset({"hit", "miss", "candidate", "reject", "review", "invalid", "ok"})
ERROR_OUTCOME = "error"


class CacheBusy(RuntimeError):
    """Timed out waiting for another owner's active discovery lease."""


class LeaseLost(RuntimeError):
    """The writer no longer owns the lease and must not overwrite the row."""


@dataclass(frozen=True)
class DiscoveryVersions:
    rule_version: str = DEFAULT_RULE_VERSION
    dict_version: str = ""
    source_version: str = DEFAULT_SOURCE_VERSION
    model: str = ""
    prompt_schema_version: str = ""

    def __post_init__(self):
        if not self.dict_version:
            object.__setattr__(self, "dict_version", DEFAULT_LEXICON.version)
        if not self.prompt_schema_version:
            object.__setattr__(self, "prompt_schema_version", schema_version())


@dataclass(frozen=True)
class CacheKey:
    name_digest: str
    layer: str
    provider: str
    rule_version: str
    dict_version: str
    source_version: str
    model: str
    prompt_schema_version: str

    def as_tuple(self) -> tuple[str, ...]:
        return (
            self.name_digest,
            self.layer,
            self.provider,
            self.rule_version,
            self.dict_version,
            self.source_version,
            self.model,
            self.prompt_schema_version,
        )


def make_cache_key(
    public_name: str,
    versions: DiscoveryVersions,
    *,
    layer: str,
    provider: str,
    model: str | None = None,
    prompt_schema_version: str | None = None,
) -> CacheKey:
    """Build the full versioned primary key; unused columns stay empty."""
    layer_name = str(layer).strip().lower()
    if layer_name == "l1":
        source_version = ""
        key_model = ""
        key_prompt = ""
    elif layer_name == "l2":
        source_version = versions.source_version
        key_model = ""
        key_prompt = ""
    elif layer_name == "l3":
        # L3 提案只跟清洗后的公开名、模型和 prompt/schema 绑定，不绑 L2 数据源版本；
        # 因为下游拿到 L3 提案后仍必须重新走 L2 核验，L2 升级时自然会重查 L2
        # L3 proposals depend on the cleaned name, model and prompt/schema, not
        # on L2 source data version; reverification always re-resolves L2.
        source_version = ""
        key_model = versions.model if model is None else str(model)
        key_prompt = (
            versions.prompt_schema_version
            if prompt_schema_version is None
            else str(prompt_schema_version)
        )
    else:
        source_version = versions.source_version
        key_model = versions.model if model is None else str(model)
        key_prompt = (
            versions.prompt_schema_version
            if prompt_schema_version is None
            else str(prompt_schema_version)
        )
    return CacheKey(
        name_digest=canonical_name_digest(public_name),
        layer=layer_name,
        provider=str(provider),
        rule_version=versions.rule_version,
        dict_version=versions.dict_version,
        source_version=source_version,
        model=key_model,
        prompt_schema_version=key_prompt,
    )


@dataclass(frozen=True)
class CacheResult:
    outcome: str
    payload: Any = None
    reason: str = ""
    from_cache: bool = False
    retry_at: float | None = None


_SCHEMA = """
CREATE TABLE IF NOT EXISTS discovery (
    name_digest TEXT NOT NULL,
    layer TEXT NOT NULL,
    provider TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    dict_version TEXT NOT NULL,
    source_version TEXT NOT NULL,
    model TEXT NOT NULL,
    prompt_schema_version TEXT NOT NULL,
    outcome TEXT,
    result_json TEXT,
    reason TEXT NOT NULL DEFAULT '',
    retry_at REAL,
    lease_owner TEXT,
    lease_expires_at REAL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (
        name_digest,
        layer,
        provider,
        rule_version,
        dict_version,
        source_version,
        model,
        prompt_schema_version
    )
)
"""

_COLUMNS = (
    "name_digest",
    "layer",
    "provider",
    "rule_version",
    "dict_version",
    "source_version",
    "model",
    "prompt_schema_version",
)

_WHERE = " AND ".join(f"{column} = ?" for column in _COLUMNS)


class DiscoveryCache:
    """Single-writer SQLite cache combining leases with a unique primary key."""

    def __init__(
        self,
        path: str | Path,
        *,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        lease_ttl: float = DEFAULT_LEASE_TTL,
        retry_after: float = DEFAULT_RETRY_AFTER,
        poll_interval: float = 0.02,
        wait_timeout: float = 30.0,
    ):
        self.path = str(path)
        self.is_memory = self.path == ":memory:"
        self._clock = clock
        self._sleep = sleep
        self.lease_ttl = float(lease_ttl)
        self.retry_after = float(retry_after)
        self.poll_interval = float(poll_interval)
        self.wait_timeout = float(wait_timeout)
        self._lock = threading.RLock()
        self._memory_conn: sqlite3.Connection | None = None
        if not self.is_memory:
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path,
            timeout=30.0,
            isolation_level=None,
            check_same_thread=not self.is_memory,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 30000")
        conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    def _initialize(self) -> None:
        if self.is_memory:
            with self._lock:
                conn = self._connect()
                conn.execute("PRAGMA journal_mode = MEMORY")
                conn.executescript(_SCHEMA)
                self._memory_conn = conn
        else:
            conn = self._connect()
            try:
                conn.execute("PRAGMA journal_mode = WAL")
                conn.executescript(_SCHEMA)
            finally:
                conn.close()

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        if self.is_memory:
            with self._lock:
                assert self._memory_conn is not None
                conn = self._memory_conn
                conn.execute("BEGIN IMMEDIATE")
                try:
                    yield conn
                except BaseException:
                    conn.execute("ROLLBACK")
                    raise
                else:
                    conn.execute("COMMIT")
        else:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    yield conn
                except BaseException:
                    conn.execute("ROLLBACK")
                    raise
                else:
                    conn.execute("COMMIT")
            finally:
                conn.close()

    def close(self) -> None:
        if self.is_memory and self._memory_conn is not None:
            with self._lock:
                self._memory_conn.close()
                self._memory_conn = None

    def _row_to_dict(self, row: sqlite3.Row | None) -> dict[str, Any] | None:
        return dict(row) if row is not None else None

    def peek(self, key: CacheKey) -> dict[str, Any] | None:
        with self._transaction() as conn:
            row = conn.execute(
                f"SELECT * FROM discovery WHERE {_WHERE}", key.as_tuple()
            ).fetchone()
        return self._row_to_dict(row)

    def rows(self) -> list[dict[str, Any]]:
        with self._transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM discovery ORDER BY created_at, name_digest, layer, provider"
            ).fetchall()
        return [dict(row) for row in rows]

    def count(self) -> int:
        with self._transaction() as conn:
            row = conn.execute("SELECT COUNT(*) AS n FROM discovery").fetchone()
        return int(row["n"])

    def claim_lease(
        self,
        key: CacheKey,
        owner: str,
        *,
        ttl: float | None = None,
    ) -> bool:
        """Public lease acquisition used by writers and crash-recovery tests."""
        now = self._clock()
        expires = now + (self.lease_ttl if ttl is None else float(ttl))
        with self._transaction() as conn:
            row = conn.execute(
                f"SELECT * FROM discovery WHERE {_WHERE}", key.as_tuple()
            ).fetchone()
            if row is not None:
                if row["outcome"] is not None and row["outcome"] != ERROR_OUTCOME:
                    return False
                if row["lease_owner"] and row["lease_expires_at"]:
                    if row["lease_expires_at"] > now and row["lease_owner"] != owner:
                        return False
                conn.execute(
                    f"UPDATE discovery SET lease_owner = ?, lease_expires_at = ?, "
                    f"updated_at = ? WHERE {_WHERE}",
                    (owner, expires, now, *key.as_tuple()),
                )
                return True
            conn.execute(
                "INSERT INTO discovery ("
                + ", ".join(_COLUMNS)
                + ", outcome, result_json, reason, retry_at, lease_owner, "
                "lease_expires_at, created_at, updated_at) "
                "VALUES ("
                + ", ".join("?" for _ in _COLUMNS)
                + ", NULL, NULL, '', NULL, ?, ?, ?, ?)",
                (*key.as_tuple(), owner, expires, now, now),
            )
            return True

    def _acquire_or_lookup(
        self,
        key: CacheKey,
        owner: str,
        ttl: float | None,
    ) -> tuple[str, dict[str, Any] | None]:
        now = self._clock()
        expires = now + (self.lease_ttl if ttl is None else float(ttl))
        with self._transaction() as conn:
            row = conn.execute(
                f"SELECT * FROM discovery WHERE {_WHERE}", key.as_tuple()
            ).fetchone()
            if row is not None:
                outcome = row["outcome"]
                if outcome in TERMINAL_OUTCOMES:
                    return "cached", dict(row)
                if outcome == ERROR_OUTCOME:
                    retry_at = row["retry_at"]
                    if retry_at is not None and retry_at > now:
                        return "cached", dict(row)
                lease_owner = row["lease_owner"]
                lease_expires = row["lease_expires_at"]
                if lease_owner and lease_expires and lease_expires > now:
                    if lease_owner != owner:
                        return "wait", None
                conn.execute(
                    f"UPDATE discovery SET lease_owner = ?, lease_expires_at = ?, "
                    f"updated_at = ? WHERE {_WHERE}",
                    (owner, expires, now, *key.as_tuple()),
                )
                return "acquired", dict(row)
            conn.execute(
                "INSERT INTO discovery ("
                + ", ".join(_COLUMNS)
                + ", outcome, result_json, reason, retry_at, lease_owner, "
                "lease_expires_at, created_at, updated_at) "
                "VALUES ("
                + ", ".join("?" for _ in _COLUMNS)
                + ", NULL, NULL, '', NULL, ?, ?, ?, ?)",
                (*key.as_tuple(), owner, expires, now, now),
            )
            return "acquired", None

    def release_lease(self, key: CacheKey, owner: str) -> None:
        now = self._clock()
        with self._transaction() as conn:
            conn.execute(
                f"UPDATE discovery SET lease_owner = NULL, lease_expires_at = NULL, "
                f"updated_at = ? WHERE {_WHERE} AND lease_owner = ?",
                (now, *key.as_tuple(), owner),
            )

    def complete(
        self,
        key: CacheKey,
        owner: str,
        outcome: str,
        payload: Any,
        *,
        reason: str = "",
    ) -> None:
        if outcome not in TERMINAL_OUTCOMES:
            raise ValueError("terminal outcome required")
        now = self._clock()
        encoded = (
            None
            if payload is None
            else json.dumps(
                payload,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
        )
        with self._transaction() as conn:
            cursor = conn.execute(
                f"UPDATE discovery SET outcome = ?, result_json = ?, reason = ?, "
                f"retry_at = NULL, lease_owner = NULL, lease_expires_at = NULL, "
                f"updated_at = ? WHERE {_WHERE} AND lease_owner = ?",
                (outcome, encoded, reason, now, *key.as_tuple(), owner),
            )
            if cursor.rowcount != 1:
                # 租约已被超时抢占或释放时拒绝覆盖行，防止慢请求回写把新结果盖掉
                raise LeaseLost("lease_lost")

    def complete_error(
        self,
        key: CacheKey,
        owner: str,
        reason: str,
        retry_at: float,
    ) -> None:
        now = self._clock()
        with self._transaction() as conn:
            cursor = conn.execute(
                f"UPDATE discovery SET outcome = ?, result_json = NULL, reason = ?, "
                f"retry_at = ?, lease_owner = NULL, lease_expires_at = NULL, "
                f"updated_at = ? WHERE {_WHERE} AND lease_owner = ?",
                (ERROR_OUTCOME, reason, float(retry_at), now, *key.as_tuple(), owner),
            )
            if cursor.rowcount != 1:
                # 租约已被超时抢占或释放时拒绝覆盖行，防止慢请求回写把新结果盖掉
                raise LeaseLost("lease_lost")

    def get_or_fetch(
        self,
        key: CacheKey,
        loader: Callable[[], tuple[str, Any]],
        *,
        owner: str | None = None,
        lease_ttl: float | None = None,
        wait_timeout: float | None = None,
        retry_after: float | None = None,
    ) -> CacheResult:
        owner = owner or uuid.uuid4().hex
        deadline = self._clock() + (self.wait_timeout if wait_timeout is None else wait_timeout)
        while True:
            status, row = self._acquire_or_lookup(key, owner, lease_ttl)
            if status == "cached":
                assert row is not None
                outcome = str(row["outcome"])
                if outcome == ERROR_OUTCOME:
                    return CacheResult(
                        outcome=ERROR_OUTCOME,
                        payload=None,
                        reason=str(row["reason"] or ""),
                        from_cache=True,
                        retry_at=row["retry_at"],
                    )
                payload = None
                if row["result_json"] is not None:
                    payload = json.loads(row["result_json"])
                return CacheResult(
                    outcome=outcome,
                    payload=payload,
                    reason=str(row["reason"] or ""),
                    from_cache=True,
                    retry_at=row["retry_at"],
                )
            if status == "wait":
                if self._clock() >= deadline:
                    raise CacheBusy("cache_busy")
                self._sleep(self.poll_interval)
                continue
            break

        try:
            outcome, payload = loader()
            if outcome not in TERMINAL_OUTCOMES:
                raise ValueError("terminal outcome required")
        except ProviderError as exc:
            delay = (
                retry_after
                if retry_after is not None
                else (exc.retry_after if exc.retry_after is not None else self.retry_after)
            )
            retry_at = self._clock() + float(delay)
            self.complete_error(key, owner, exc.code, retry_at)
            return CacheResult(
                outcome=ERROR_OUTCOME,
                payload=None,
                reason=exc.code,
                from_cache=False,
                retry_at=retry_at,
            )
        except BaseException:
            # 非 ProviderError（如取消或本地逻辑异常）不写错误缓存，只释放租约让下次立即重试
            self.release_lease(key, owner)
            raise

        self.complete(key, owner, outcome, payload)
        return CacheResult(outcome=outcome, payload=payload, reason="", from_cache=False)
