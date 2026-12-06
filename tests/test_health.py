import asyncio

import httpx
import pytest

from app.config import Settings
from app.proxy import create_app
from tests.test_proxy import Index, client_for


@pytest.mark.parametrize("path", ["/healthz", "/healthz/"])
@pytest.mark.parametrize("method", ["GET", "HEAD"])
async def test_health_is_local_and_does_not_require_upstream_or_index(path, method):
    calls = []

    def unavailable(request):
        calls.append(request)
        raise httpx.ConnectError("offline")

    async with client_for(unavailable) as client:
        response = await client.request(method, path)
        assert response.status_code == 200
        assert response.headers["content-type"] == "application/json"
        if method == "GET":
            assert response.json() == {"status": "ok"}
        else:
            assert response.content == b""
        assert calls == []
        assert (await client.get("/rest/ping")).status_code == 502
    assert len(calls) == 1


async def test_health_is_available_while_first_index_refresh_is_pending():
    entered = asyncio.Event()
    cancelled = asyncio.Event()
    pending = asyncio.Event()

    class PendingIndex(Index):
        async def run(self):
            entered.set()
            try:
                await pending.wait()
            finally:
                cancelled.set()

    def unavailable(request):
        pytest.fail("Health check must not contact Navidrome")

    async with client_for(unavailable, indexer=PendingIndex(),
                          navidrome_user="index-user", navidrome_password="index-password") as client:
        await asyncio.wait_for(entered.wait(), 2)
        response = await asyncio.wait_for(client.get("/healthz"), 2)
        assert response.status_code == 200
        assert response.json() == {"status": "ok"}
    assert cancelled.is_set()


async def test_missing_custom_alias_file_does_not_block_health(tmp_path):
    path = tmp_path / "missing.json"
    app = create_app(Settings(custom_aliases_path=str(path),
                              index_db_path=str(tmp_path / "index.db")))
    assert app.state.indexer.custom_aliases_path == path
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://proxy") as client,
    ):
        assert (await client.get("/healthz")).json() == {"status": "ok"}
