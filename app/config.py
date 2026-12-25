"""命令行与容器入口共用的配置定义及强校验逻辑。

集中解析环境变量并把所有边界、路径隔离和安全约束在启动期拦截掉，
避免代理跑到一半才因为脏配置或路径冲突把本地索引和上游数据库写坏。
"""

import json
import math
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from urllib.parse import urlsplit

from app.search_backend import _backend_factory


def _extra_body(raw):
    """解析并校验透传给 AI 接口的附加 JSON body。

    禁止覆盖 model/messages/tools 等核心协议字段，并限制嵌套深度与键数量，
    防止外部配置把单次别名查询改造成流式、多轮或带工具调用的意外请求。
    """
    error = "AI_ALIAS_EXTRA_BODY_JSON must be a JSON object without reserved fields"

    def pairs(items):
        # 拒绝重复键，避免上游 JSON 解析器与本地校验看到的值不一致
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError(error)
            result[key] = value
        return result

    def invalid_constant(_):
        # 拒绝 NaN / Infinity 等非标准 JSON 浮点常量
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
    """递归抽出 extra_body 中的所有字符串值，交给日志脱敏模块注册为敏感词。"""
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for child in value.values():
            yield from _body_strings(child)
    elif isinstance(value, list):
        for child in value:
            yield from _body_strings(child)


def _extra_headers(raw):
    """解析并校验私密 AI 提供商的自定义请求头。

    屏蔽 Authorization/Host/Cookie 等协议保留头，且报错信息固定不回显值，
    防止把 Key 或私密头内容带进启动日志。
    """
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


DEFAULT_STRIPPED_AUTH_HEADERS = ("remote-user", "x-forwarded-user", "x-auth-request-user")


def _boolean(raw, name="READYZ_EXPOSE_DETAILS"):
    value = raw.strip().lower()
    if value not in {"true", "false", "1", "0", "yes", "no"}:
        raise ValueError(f"{name} must be true/false/1/0/yes/no")
    return value in {"true", "1", "yes"}


@dataclass(frozen=True)
class Settings:
    """代理运行时不可变配置。

    含凭据与自定义私密字段统一标记 repr=False，防止异常栈或调试打印泄露密码和 Key。
    """
    strip_auth_headers: tuple[str, ...] = DEFAULT_STRIPPED_AUTH_HEADERS
    readyz_expose_details: bool = False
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
    ai_alias_cache_path: str = "/data/ai_alias_cache.db"
    search_backend: str = "sqlite"
    search_sidecar_socket: str = "/run/nd-search/query.sock"
    native_search_mode: str = "legacy"
    native_search_entity_allowlist: tuple[str, ...] = ()
    subsonic_search_mode: str = "legacy"
    subsonic_methods: tuple[str, ...] = ("search", "search2", "search3")
    m3_library_ids: frozenset[int] | None = None
    native_m3_methods: tuple[str, ...] = ("song", "album", "artist")
    subsonic_batch_enabled: bool = False
    m3_delta_enabled: bool = False
    m3_ai_enabled: bool = False
    m3_observe_bind: str = "127.0.0.1:0"
    work_kb_enabled: bool = False
    work_kb_snapshot_dir: str = ""
    work_kb_bindings: str = ""
    work_kb_source_instance: str = ""
    work_kb_version: str = ""
    work_kb_base_socket: str = ""
    work_kb_enhanced_socket: str = ""

    def __post_init__(self):
        if type(self.work_kb_enabled) is not bool:
            raise ValueError("WORK_KB_ENABLED must be boolean")
        if self.work_kb_enabled:
            # 作品知识库相关路径全部强制绝对路径并禁用 .. 穿越，防止跨目录读到无关文件
            for name in ("snapshot_dir", "bindings", "base_socket", "enhanced_socket"):
                path = Path(getattr(self, "work_kb_" + name))
                if not path.is_absolute() or ".." in path.parts:
                    raise ValueError("Invalid WORK_KB_" + name.upper())
            if self.work_kb_base_socket == self.work_kb_enhanced_socket:
                # 基础与增强双通道必须分 socket，否则同一路由下无法做对照与独立降级
                raise ValueError("WORK_KB sockets must differ")
            if not re.fullmatch("[a-f0-9]{64}", self.work_kb_version):
                raise ValueError("Invalid WORK_KB_VERSION")
            from app.m4_edge.wire import DEFS, validate
            try:
                validate(self.work_kb_source_instance, DEFS["Id"])
            except ValueError:
                raise ValueError("Invalid WORK_KB_SOURCE_INSTANCE") from None
        if self.subsonic_search_mode not in {"legacy", "ids", "passthrough"}:
            raise ValueError("SUBSONIC_SEARCH_MODE must be legacy, ids or passthrough")
        for name, allowed in (("subsonic_methods", {"search", "search2", "search3"}),
                              ("native_m3_methods", {"song", "album", "artist"})):
            methods = getattr(self, name)
            if len(set(methods)) != len(methods) or any(v not in allowed for v in methods):
                raise ValueError(f"Invalid {name.upper()}")
        if self.m3_library_ids is not None and any(
                type(v) is not int or not 0 < v <= 2147483647 for v in self.m3_library_ids):
            raise ValueError("M3_LIBRARY_IDS must contain positive library IDs")
        for name in ("subsonic_batch_enabled", "m3_delta_enabled", "m3_ai_enabled"):
            if type(getattr(self, name)) is not bool:
                raise ValueError(f"Invalid {name.upper()}")
        observe = urlsplit("http://" + self.m3_observe_bind)
        try:
            valid_bind = observe.hostname in {"127.0.0.1", "::1", "localhost"} and observe.port is not None
        except ValueError:
            valid_bind = False
        if not valid_bind or observe.path or observe.query or observe.fragment or observe.username:
            # 观测指标端口只允许绑定本机回环，禁止直接暴露到公网网卡
            raise ValueError("M3_OBSERVE_BIND must be a loopback host:port")
        _backend_factory(self.search_backend)
        if self.search_backend == "tantivy_sidecar":
            path = Path(self.search_sidecar_socket)
            # 禁止把查询口误指到 admin.sock，防止读链路意外拿到写/管理权限
            if not path.is_absolute() or ".." in path.parts or path.name in {"", "admin.sock"}:
                raise ValueError("Invalid query socket path")
        if self.native_search_mode not in {"legacy", "ids", "passthrough"}:
            raise ValueError("NATIVE_SEARCH_MODE must be legacy, ids or passthrough")
        if any(kind not in {"song", "album", "artist"}
               for kind in self.native_search_entity_allowlist):
            raise ValueError("NATIVE_SEARCH_ENTITY_ALLOWLIST must contain song,album,artist")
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
        index_path = Path(self.index_db_path).resolve()
        # 严禁本地索引库与 Navidrome 源库或 AI 缓存库共用同一路径：
        # 索引重建会直接删库和 WAL，路径重合会导致误删 Navidrome 数据或互相锁死。
        if self.navidrome_db_path:
            navidrome_path = Path(self.navidrome_db_path).resolve()
            same_file = navidrome_path == index_path
            if not same_file:
                try:
                    same_file = navidrome_path.samefile(index_path)
                except FileNotFoundError:
                    pass
            if same_file:
                raise ValueError("NAVIDROME_DB_PATH must differ from INDEX_DB_PATH")
        if Path(self.ai_alias_cache_path).resolve() == index_path:
            raise ValueError("AI_ALIAS_CACHE_PATH must differ from INDEX_DB_PATH")

    @classmethod
    def from_env(cls):
        def value(name, default):
            raw = os.getenv(name)
            # 凭据或路径里的有效空格原样保留；只有未设置或纯空白才回退默认值，与 Compose 的 ${VAR:-default} 一致
            return raw if raw is not None and raw.strip() else str(default)

        strip_headers = tuple(dict.fromkeys(
            name.strip().lower() for name in value("STRIP_AUTH_HEADERS", "").split(",")
            if name.strip())) or DEFAULT_STRIPPED_AUTH_HEADERS
        return cls(
            strip_auth_headers=strip_headers,
            work_kb_enabled=_boolean(value("WORK_KB_ENABLED", "false"), "WORK_KB_ENABLED"),
            work_kb_snapshot_dir=value("WORK_KB_SNAPSHOT_DIR", ""),
            work_kb_bindings=value("WORK_KB_BINDINGS", ""),
            work_kb_source_instance=value("WORK_KB_SOURCE_INSTANCE", ""),
            work_kb_version=value("WORK_KB_VERSION", ""),
            work_kb_base_socket=value("WORK_KB_BASE_SOCKET", ""),
            work_kb_enhanced_socket=value("WORK_KB_ENHANCED_SOCKET", ""),
            readyz_expose_details=_boolean(value("READYZ_EXPOSE_DETAILS", "false")),
            navidrome_url=value("NAVIDROME_URL", cls.navidrome_url),
            navidrome_user=value("NAVIDROME_USER", cls.navidrome_user),
            navidrome_password=value("NAVIDROME_PASSWORD", cls.navidrome_password),
            index_refresh_seconds=float(value("INDEX_REFRESH_SECONDS", cls.index_refresh_seconds)),
            request_timeout_seconds=float(value("REQUEST_TIMEOUT_SECONDS", cls.request_timeout_seconds)),
            max_search_results=int(value("MAX_SEARCH_RESULTS", cls.max_search_results)),
            max_query_variants=int(value("MAX_QUERY_VARIANTS", cls.max_query_variants)),
            index_db_path=value("INDEX_DB_PATH", cls.index_db_path),
            search_sidecar_socket=value("SEARCH_SIDECAR_SOCKET", cls.search_sidecar_socket),
            search_backend=value("SEARCH_BACKEND", cls.search_backend),
            native_search_mode=value("NATIVE_SEARCH_MODE", cls.native_search_mode),
            subsonic_search_mode=value("SUBSONIC_SEARCH_MODE", cls.subsonic_search_mode),
            subsonic_methods=tuple(value("SUBSONIC_METHODS", "search,search2,search3").split(",")),
            m3_library_ids=(None if value("M3_LIBRARY_IDS", "*") == "*" else
                            frozenset(int(v) for v in value("M3_LIBRARY_IDS", "*").split(","))),
            native_m3_methods=tuple(value("NATIVE_M3_METHODS", "song,album,artist").split(",")),
            subsonic_batch_enabled=_boolean(value("SUBSONIC_BATCH_ENABLED", "false")),
            m3_delta_enabled=_boolean(value("M3_DELTA_ENABLED", "false")),
            m3_ai_enabled=_boolean(value("M3_AI_ENABLED", "false")),
            m3_observe_bind=value("M3_OBSERVE_BIND", cls.m3_observe_bind),
            native_search_entity_allowlist=tuple(dict.fromkeys(
                kind.strip() for kind in value("NATIVE_SEARCH_ENTITY_ALLOWLIST", "").split(",")
                if kind.strip())),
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
            ai_alias_cache_path=value("AI_ALIAS_CACHE_PATH", cls.ai_alias_cache_path),
        )
