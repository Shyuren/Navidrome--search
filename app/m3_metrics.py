"""有限标签 Prometheus 观测指标与独立的本机回环管理面应用。

所有指标标签（protocol/operation/stage/outcome/reason/size_bucket）均受固定白名单约束，
绝不把用户输入、曲目名或错误文本放进标签，避免高基数内存膨胀和隐私泄露；
管理面 FastAPI 强制只绑定 loopback，隔离 /readyz 与 /metrics 不暴露到公网。
"""

import inspect
import ipaddress
import math
import threading
import time
from collections import Counter
from dataclasses import dataclass
from urllib.parse import urlsplit

from fastapi import FastAPI
from starlette.responses import JSONResponse, PlainTextResponse

PROTOCOLS = frozenset({"subsonic", "native"})
OPERATIONS = frozenset({"search", "search2", "search3", "song", "album", "artist"})
STAGES = frozenset({"authorize", "recall", "hydrate", "render", "total", "alias", "sync"})
OUTCOMES = frozenset({"ok", "timeout", "fallback", "rejected", "error"})
REASONS = frozenset({"complete", "incomplete", "unavailable", "cap", "empty", "overload"})
SIZE_BUCKETS = frozenset({"0", "1-20", "21-100", "101-300"})
MANAGEMENT_PATHS = frozenset({"/readyz", "/readyz/", "/metrics"})
_BOUNDS = (.001, .005, .01, .025, .05, .1, .25, .5, 1., 2., 5., math.inf)
_COUNTERS = {"requests": "m3_requests_total", "enhancements": "m3_enhancements_total",
             "bypass": "m3_bypass_total", "timeouts": "m3_timeouts_total",
             "rejections": "m3_rejections_total", "queue_dropped": "m3_alias_queue_dropped_total"}


@dataclass(frozen=True)
class Event:
    protocol: str
    operation: str
    stage: str
    outcome: str
    reason: str
    duration_ms: float
    size_bucket: str


class Metrics:
    """线程安全的无状态聚合计数器与分阶段耗时直方图，输出 Prometheus 文本格式。"""
    def __init__(self):
        self._lock = threading.RLock()
        self._counts = Counter(dict.fromkeys(_COUNTERS, 0))
        self._inflight = 0
        self._lag = None
        self._lag_observed = None
        self._hist = {}

    def observe(self, event):
        if not isinstance(event, Event):
            raise TypeError("Invalid event")
        labels = (event.protocol, event.operation, event.stage, event.outcome,
                  event.reason, event.size_bucket)
        for value, choices in zip(labels, (PROTOCOLS, OPERATIONS, STAGES, OUTCOMES,
                                          REASONS, SIZE_BUCKETS), strict=True):
            if not isinstance(value, str) or value not in choices:
                raise ValueError("Invalid metric label")
        duration = event.duration_ms
        if type(duration) not in {int, float} or not math.isfinite(duration) or duration < 0:
            raise ValueError("Invalid duration")
        with self._lock:
            buckets, total, count = self._hist.get(labels, ([0] * len(_BOUNDS), 0., 0))
            seconds = duration / 1000
            for index, bound in enumerate(_BOUNDS):
                buckets[index] += seconds <= bound
            self._hist[labels] = buckets, total + seconds, count + 1

    def _increment(self, name):
        with self._lock:
            self._counts[name] += 1

    def record_request(self, operation, outcome):
        if operation not in OPERATIONS or outcome not in OUTCOMES:
            raise ValueError("Invalid request labels")
        self._increment("requests")

    def record_enhancement(self):
        self._increment("enhancements")

    def record_bypass(self):
        self._increment("bypass")

    def record_timeout(self):
        self._increment("timeouts")

    def record_rejection(self):
        self._increment("rejections")

    def record_queue_drop(self):
        self._increment("queue_dropped")

    def set_inflight(self, n):
        if type(n) is not int or n < 0:
            raise ValueError("Invalid inflight")
        with self._lock:
            self._inflight = n

    def set_sync_lag(self, seconds):
        if type(seconds) not in {float, int} or not math.isfinite(seconds) or seconds < 0:
            raise ValueError("Invalid sync lag")
        with self._lock:
            self._lag = seconds
            self._lag_observed = time.monotonic()

    def sync_healthy(self, *, max_lag, max_age):
        with self._lock:
            return (self._lag is not None and self._lag <= max_lag
                    and self._lag_observed is not None
                    and time.monotonic() - self._lag_observed <= max_age)

    def snapshot(self):
        with self._lock:
            return dict(self._counts, inflight=self._inflight, sync_lag=self._lag)

    def render(self):
        with self._lock:
            lines = []
            for key, series in _COUNTERS.items():
                lines.extend((f"# TYPE {series} counter", f"{series} {self._counts[key]}"))
            lines.extend(("# TYPE m3_inflight gauge", f"m3_inflight {self._inflight}",
                          "# TYPE m3_sync_lag_seconds gauge",
                          f"m3_sync_lag_seconds {self._lag if self._lag is not None else 'NaN'}",
                          "# TYPE m3_stage_duration_seconds histogram"))
            for labels, (buckets, total, count) in sorted(self._hist.items()):
                label = ",".join(f'{k}="{v}"' for k, v in zip(
                    ("protocol", "operation", "stage", "outcome", "reason", "size_bucket"),
                    labels, strict=True))
                for bound, value in zip(_BOUNDS, buckets, strict=True):
                    limit = "+Inf" if math.isinf(bound) else str(bound)
                    lines.append(f'm3_stage_duration_seconds_bucket{{{label},le="{limit}"}} {value}')
                lines.extend((f"m3_stage_duration_seconds_sum{{{label}}} {total}",
                              f"m3_stage_duration_seconds_count{{{label}}} {count}"))
            return "\n".join(lines) + "\n"


def create_metrics():
    return Metrics()


def is_loopback_bind(bind):
    try:
        parsed = urlsplit("http://" + bind)
        return (not parsed.username and not parsed.password and not parsed.path
                and not parsed.query and not parsed.fragment and parsed.port is not None
                and (parsed.hostname == "localhost"
                     or ipaddress.ip_address(parsed.hostname).is_loopback))
    except (ValueError, TypeError):
        return False


def build_observe_app(*, metrics=None, readiness=None, bind=None):
    """构建仅绑定本机回环的观测子应用，关闭 Swagger/OpenAPI，只暴露 /readyz 与 /metrics。"""
    from app.config import Settings

    bind = bind or Settings().m3_observe_bind
    if not is_loopback_bind(bind):
        raise ValueError("Management bind must be loopback")
    metrics = metrics or create_metrics()
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    app.state.metrics, app.state.bind = metrics, bind

    @app.get("/readyz")
    @app.get("/readyz/")
    async def readyz():
        ready, reason = False, "not_ready"
        try:
            value = readiness() if readiness else (False, "not_ready")
            if inspect.isawaitable(value):
                value = await value
            if isinstance(value, tuple) and len(value) == 2:
                ready = value[0] is True
                reason = value[1] if value[1] in {"ready", "not_ready", "unavailable"} else "not_ready"
                if reason != "ready":
                    ready = False
                if not ready and reason == "ready":
                    reason = "not_ready"
        except Exception:  # noqa: BLE001 -- readiness contains no exception text
            ready, reason = False, "unavailable"
        return JSONResponse({"ready": ready, "reason": reason}, status_code=200 if ready else 503)

    @app.get("/metrics")
    async def exposition():
        return PlainTextResponse(metrics.render(), media_type="text/plain; version=0.0.4")

    return app
