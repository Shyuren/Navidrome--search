"""Locked T-17 observability tests: logs, metrics and wire carry no caller data.

Frozen behaviour::

    * access/application logs and Prometheus labels never contain the query
      text, rid, entity IDs, upstream credentials, cookies or authorization
      headers.
    * the UDS frames never carry private user fields (``starred``,
      ``userRating``, ``playCount``, ``musicFolderId``) or a header copy.
    * a rid stays a per-RPC correlation value on the private socket only: it is
      never echoed to the caller and never becomes a metric label.
"""

import importlib
import json
import logging

from edge_uds import FakeSidecar
from edge_world import Upstream, World, edge_client, make_settings


def edge():
    return importlib.import_module("app.m4_edge")


PRIVATE_FIELDS = ("musicFolderId", "starred", "userRating", "playCount")


async def test_logs_metrics_and_responses_never_leak_caller_data(
        tmp_path, monkeypatch, caplog):
    edge()
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    caplog.set_level(logging.DEBUG)
    upstream = Upstream(World())
    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        async with edge_client(tmp_path, sidecar, upstream,
                               navidrome_user="syncer",
                               navidrome_password="sync-secret-pw") as (client, app):
            native = await client.get("/api/song", params={
                "title": "秘密查询", "library_id": "1", "_start": "0", "_end": "2"})
            subsonic = await client.get("/rest/search3", params={
                "u": "caller", "t": "token", "s": "salt", "c": "client",
                "v": "1.16.1", "f": "json", "query": "秘密查询"})
            runtime = app.state.subsonic_runtime
            metrics = runtime.metrics.render() if runtime is not None else ""

        logged = caplog.text
        for secret in ("秘密查询", "sync-secret-pw", "syncer", "Bearer caller-A",
                       "session=caller-secret"):
            assert secret not in logged, secret
            assert secret not in metrics, secret
            assert secret not in native.text and secret not in subsonic.text

        rids = {frame.rid for frame in sidecar.frames if frame.rid}
        assert rids
        for rid in rids:
            assert rid not in logged and rid not in metrics
            assert rid not in native.text and rid not in subsonic.text

        for frame in sidecar.frames:
            body = frame.body.decode("utf-8", "replace")
            for field in PRIVATE_FIELDS:
                assert field not in body, field
        assert "s1" not in metrics


def test_private_fields_never_enter_the_index_wire(tmp_path):
    edge()
    from app.catalog_models import SearchRequest

    with FakeSidecar(tmp_path) as sidecar:
        sidecar.hit("song", "s1", library=1)
        backend = edge().TantivySidecarBackend(make_settings(tmp_path, sidecar))
        backend.search_ids(SearchRequest("晴天", kind="song", limit=5, library_ids=(1,)))
        for frame in sidecar.frames:
            body = frame.body.decode("utf-8", "replace")
            for field in PRIVATE_FIELDS:
                assert field not in body, field
        backend.close()


def test_status_payload_has_no_entity_or_query_text(tmp_path):
    edge()
    with FakeSidecar(tmp_path) as sidecar:
        backend = edge().TantivySidecarBackend(make_settings(tmp_path, sidecar))
        status = backend.status()
        text = json.dumps(status, ensure_ascii=False, default=str)
        assert "s1" not in text and "晴天" not in text
        backend.close()
