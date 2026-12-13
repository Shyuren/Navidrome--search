"""Locked acceptance tests for M3 T-11 metrics, management endpoints and logs.

Every ``app.*`` import is function-local so collection stays green while the
T-11 modules are missing.  All tests fail until ``app.m3_metrics``,
``app.access_log`` and ``app.subsonic_runtime`` ship the frozen interface::

    Event(protocol, operation, stage, outcome, reason, duration_ms, size_bucket)
    Metrics.observe(event), .record_request(operation, outcome),
        .record_enhancement(), .record_bypass(), .record_timeout(),
        .record_rejection(), .record_queue_drop(), .set_inflight(n),
        .set_sync_lag(seconds), .snapshot(), .render()
    create_metrics() -> Metrics
    build_observe_app(*, metrics=None, readiness=None, bind=None) -> FastAPI
    is_loopback_bind(bind) -> bool
    MANAGEMENT_PATHS = {"/readyz", "/readyz/", "/metrics"}
    app.access_log.M3PathOnlyFilter, install_m3_access_log_redaction()
    app.subsonic_runtime.DEGRADE_ORDER

``/readyz`` on the management app returns ``{"ready": bool, "reason": str}``
with 200/503 and never performs caller authentication.
"""

import io
import logging

import pytest

SERIES = (
    "m3_requests_total",
    "m3_enhancements_total",
    "m3_bypass_total",
    "m3_timeouts_total",
    "m3_rejections_total",
    "m3_stage_duration_seconds",
    "m3_alias_queue_dropped_total",
    "m3_inflight",
    "m3_sync_lag_seconds",
)


def _event(**overrides):
    from app.m3_metrics import Event

    values = {"protocol": "subsonic", "operation": "search3", "stage": "recall",
              "outcome": "ok", "reason": "complete", "duration_ms": 12.0,
              "size_bucket": "21-100"}
    values.update(overrides)
    return Event(**values)


def _metrics():
    from app.m3_metrics import create_metrics

    return create_metrics()


def _index():
    class Index:
        def status(self):
            return {"ready": True, "counts": {"songs": 1, "artists": 1, "albums": 1},
                    "last_sync": None}

        def resolve_query(self, term, kind=None):
            del term, kind
            return []

        def candidate_terms(self, term, kind=None):
            del term, kind
            return []

        def close(self):
            pass

    return Index()


# ---------------------------------------------------------------------------
# Low-cardinality events and required series
# ---------------------------------------------------------------------------

def test_observe_accepts_only_enum_labels_and_rejects_free_text():
    from app.m3_metrics import PROTOCOLS, REASONS, SIZE_BUCKETS

    metrics = _metrics()
    metrics.observe(_event())
    before = metrics.render()
    bad_events = (
        {"reason": "query=Same&user=private-user"},
        {"operation": "search3?query=Same"},
        {"protocol": "subsonic/private"},
        {"size_bucket": "999999"},
        {"reason": "a" * 40},
    )
    for overrides in bad_events:
        with pytest.raises(ValueError):
            metrics.observe(_event(**overrides))
    assert metrics.render() == before
    assert "subsonic" in PROTOCOLS and "complete" in REASONS and "21-100" in SIZE_BUCKETS


def test_metrics_expose_requests_enhancements_bypass_timeouts_and_gauges():
    metrics = _metrics()
    metrics.observe(_event(stage="recall", duration_ms=12.0))
    metrics.observe(_event(stage="hydrate", duration_ms=18.0, outcome="timeout",
                           reason="unavailable"))
    metrics.record_request("search3", "ok")
    metrics.record_enhancement()
    metrics.record_bypass()
    metrics.record_timeout()
    metrics.record_rejection()
    metrics.record_queue_drop()
    metrics.set_inflight(3)
    metrics.set_sync_lag(4.5)

    snapshot = metrics.snapshot()
    assert snapshot["requests"] == 1
    assert snapshot["enhancements"] == 1
    assert snapshot["bypass"] == 1
    assert snapshot["timeouts"] == 1
    assert snapshot["rejections"] == 1
    assert snapshot["queue_dropped"] == 1
    assert snapshot["inflight"] == 3
    assert snapshot["sync_lag"] == 4.5

    text = metrics.render()
    for name in SERIES:
        assert name in text, name


def test_sentinels_never_reach_metrics_output():
    metrics = _metrics()
    sentinel_hash = "a" * 64
    sentinels = ("private-user", "private-library", "private-song-id",
                 "private-original-query", "private-history", sentinel_hash)
    for field, sentinel in (("reason", sentinels[3]), ("operation", sentinels[0]),
                            ("protocol", sentinels[1]), ("size_bucket", sentinel_hash)):
        with pytest.raises(ValueError):
            metrics.observe(_event(**{field: sentinel}))
    text = metrics.render()
    for sentinel in sentinels:
        assert sentinel not in text


# ---------------------------------------------------------------------------
# Management application: /readyz and /metrics
# ---------------------------------------------------------------------------

async def test_management_readyz_returns_200_or_503_without_user_auth():
    import httpx
    from app.m3_metrics import build_observe_app

    metrics = _metrics()

    async def ready():
        return True, "ready"

    async def not_ready():
        return False, "not_ready"

    async def call(app, path):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app),
                                     base_url="http://observe") as client:
            return await client.get(path)

    healthy = await call(build_observe_app(metrics=metrics, readiness=ready), "/readyz")
    assert healthy.status_code == 200
    assert healthy.json() == {"ready": True, "reason": "ready"}
    assert healthy.json().keys() == {"ready", "reason"}

    unhealthy = await call(build_observe_app(metrics=metrics, readiness=not_ready),
                           "/readyz/")
    assert unhealthy.status_code == 503
    assert unhealthy.json() == {"ready": False, "reason": "not_ready"}


async def test_management_metrics_endpoint_serves_the_anonymous_series():
    import httpx
    from app.m3_metrics import MANAGEMENT_PATHS, build_observe_app

    metrics = _metrics()
    metrics.record_request("search3", "ok")
    app = build_observe_app(metrics=metrics, readiness=lambda: (True, "ready"))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app),
                                 base_url="http://observe") as client:
        response = await client.get("/metrics")
    assert response.status_code == 200
    assert "m3_requests_total" in response.text
    assert MANAGEMENT_PATHS == frozenset({"/readyz", "/readyz/", "/metrics"})


def test_management_bind_is_loopback_only_and_default_is_private():
    from app.m3_metrics import build_observe_app, is_loopback_bind

    from app.config import Settings

    assert is_loopback_bind(Settings().m3_observe_bind)
    assert is_loopback_bind("127.0.0.1:0")
    assert is_loopback_bind("[::1]:9090") or is_loopback_bind("::1:9090")
    assert not is_loopback_bind("0.0.0.0:9090")
    assert not is_loopback_bind("public.example:9090")
    with pytest.raises(ValueError):
        build_observe_app(bind="0.0.0.0:9090")


async def test_public_proxy_never_registers_management_metrics(tmp_path):
    import app.m3_metrics as metrics_module

    from app.config import Settings
    from app.proxy import create_app

    assert "/metrics" in metrics_module.MANAGEMENT_PATHS
    app = create_app(Settings(index_db_path=str(tmp_path / "index.db")), indexer=_index())
    paths = {getattr(route, "path", None) for route in app.routes}
    assert "/metrics" not in paths


# ---------------------------------------------------------------------------
# Final log sink: path-only M3 layer after the legacy credential filter
# ---------------------------------------------------------------------------

def _access_record(path, *, method="GET", status=200):
    return logging.LogRecord("uvicorn.access", logging.INFO, __file__, 1,
                             '%s - "%s %s HTTP/%s" %d',
                             ("127.0.0.1:12345", method, path, "1.1", status), None)


def test_legacy_credential_filter_behavior_is_unchanged_and_m3_follows():
    import app.m3_metrics as metrics_module  # noqa: F401 -- red until T-11 lands

    from app.access_log import (
        AccessLogRedactionFilter,
        M3PathOnlyFilter,
        install_access_log_redaction,
        install_m3_access_log_redaction,
    )

    legacy_record = _access_record(
        "/rest/search3.view?query=zjl&t=private-token&s=private-salt&songCount=20")
    assert AccessLogRedactionFilter().filter(legacy_record)
    rendered = legacy_record.getMessage()
    assert "[REDACTED]" in rendered and "query=zjl" in rendered
    assert "private-" not in rendered
    assert "songCount=20" in rendered

    logger = logging.getLogger("uvicorn.access")
    original = list(logger.filters)
    try:
        for filter_ in list(logger.filters):
            logger.removeFilter(filter_)
        install_access_log_redaction()
        install_m3_access_log_redaction()
        kinds = [type(filter_) for filter_ in logger.filters]
        assert AccessLogRedactionFilter in kinds
        assert M3PathOnlyFilter in kinds
        assert kinds.index(M3PathOnlyFilter) > kinds.index(AccessLogRedactionFilter)
    finally:
        for filter_ in list(logger.filters):
            logger.removeFilter(filter_)
        for filter_ in original:
            logger.addFilter(filter_)


def test_final_sink_emits_only_method_and_path_without_credentials():
    import app.m3_metrics as metrics_module  # noqa: F401 -- red until T-11 lands
    from uvicorn.logging import AccessFormatter

    from app.access_log import install_m3_access_log_redaction

    logger = logging.getLogger("uvicorn.access")
    output = io.StringIO()
    handler = logging.StreamHandler(output)
    handler.setFormatter(AccessFormatter(
        '%(client_addr)s - "%(request_line)s" %(status_code)s', use_colors=False))
    original_filters = list(logger.filters)
    original_level = logger.level
    try:
        install_m3_access_log_redaction()
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.info('%s - "%s %s HTTP/%s" %d', "127.0.0.1:1", "GET",
                    "/rest/search3.view?query=private-query&u=private-user"
                    "&t=private-token&f=json&songCount=20", "1.1", 200)
        text = output.getvalue()
    finally:
        logger.removeHandler(handler)
        logger.setLevel(original_level)
        for filter_ in list(logger.filters):
            if filter_ not in original_filters:
                logger.removeFilter(filter_)
    assert "/rest/search3.view" in text
    for secret in ("private-query", "private-user", "private-token", "query="):
        assert secret not in text


# ---------------------------------------------------------------------------
# Public entry boundary and load-shedding order
# ---------------------------------------------------------------------------

async def test_public_entry_strips_forged_identity_and_never_follows_redirect(tmp_path):
    import app.m3_metrics as metrics_module  # noqa: F401 -- red until T-11 lands
    import app.subsonic_runtime as runtime
    import httpx

    from app.config import Settings
    from app.proxy import create_app

    assert runtime.DEGRADE_ORDER == ("stop_ai", "stop_weak_recall", "stop_build", "bypass")
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(302, headers={"location": "https://evil.example/next"})

    app = create_app(Settings(index_db_path=str(tmp_path / "index.db")),
                     indexer=_index(), transport=httpx.MockTransport(handler))
    async with (app.router.lifespan_context(app),
                httpx.AsyncClient(transport=httpx.ASGITransport(app),
                                  base_url="http://proxy") as client):
        response = await client.get(
            "/rest/search3.view?query=Same&f=json&u=caller&t=token&s=salt&c=test&v=1.16.1",
            headers={"Remote-User": "forged-user",
                     "X-Forwarded-User": "forged-user"})

    assert response.status_code == 302
    assert len(seen) == 1
    assert "remote-user" not in seen[0].headers
    assert "x-forwarded-user" not in seen[0].headers


def test_health_and_liveness_stay_separate_from_management(tmp_path):
    import app.m3_metrics as metrics_module

    from app.config import Settings
    from app.proxy import create_app

    app = create_app(Settings(index_db_path=str(tmp_path / "index.db")), indexer=_index())
    paths = {getattr(route, "path", None) for route in app.routes}
    assert "/healthz" in paths
    assert "/readyz" in paths
    # The rich management metrics surface stays on the loopback observe app.
    assert "/metrics" not in paths
    assert metrics_module.MANAGEMENT_PATHS == frozenset(
        {"/readyz", "/readyz/", "/metrics"})
