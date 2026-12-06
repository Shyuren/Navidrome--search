"""Refresh diagnostics remain useful without logging upstream credentials."""

import asyncio
import logging

import httpx
import pytest

from app.config import Settings
from app.indexer import _JAPANESE_KANJI, IndexerError, SearchIndexer
from app.proxy import create_app


@pytest.mark.parametrize("error", [
    IndexerError("Incomplete Subsonic song: count does not match metadata"),
    IndexerError("Invalid response from https://listener:secret@upstream/rest/api?t=private-token"),
    RuntimeError("secret private-token https://upstream/?t=private-token"),
])
async def test_run_logs_safe_details_for_known_errors(tmp_path, monkeypatch, caplog, error):
    index = SearchIndexer("http://upstream", "listener", "secret", db_path=tmp_path / "index.db")
    attempted = asyncio.Event()

    async def failed_refresh():
        attempted.set()
        raise error

    monkeypatch.setattr(index, "refresh", failed_refresh)
    with caplog.at_level(logging.WARNING, logger="app.indexer"):
        task = asyncio.create_task(index.run())
        try:
            await asyncio.wait_for(attempted.wait(), 2)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    if isinstance(error, IndexerError) and "Incomplete" in str(error):
        assert str(error) in caplog.text
    elif isinstance(error, RuntimeError) and not isinstance(error, IndexerError):
        assert "RuntimeError" in caplog.text
    assert "listener" not in caplog.text
    assert "secret" not in caplog.text
    assert "private-token" not in caplog.text
    assert "https://" not in caplog.text


@pytest.mark.parametrize("code", [40, "secret-token", {"p": "secret"}])
async def test_api_error_does_not_echo_untrusted_upstream_message(tmp_path, code):
    index = SearchIndexer("http://upstream", "listener", "secret", db_path=tmp_path / "index.db")

    def handler(request):
        return httpx.Response(200, json={"subsonic-response": {
            "status": "failed", "error": {"code": code,
                "message": f"secret private-token {request.url}"},
        }})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(IndexerError) as caught:
            await index._request(client, "getArtists")
    assert "secret" not in str(caught.value)
    assert "token" not in str(caught.value)
    assert "http://" not in str(caught.value)
    assert "error code 40" in str(caught.value) if code == 40 else "unknown error code" in str(caught.value)


def test_kanji_mapping_contains_no_identity_entries():
    assert all(character != ord(replacement) for character, replacement in _JAPANESE_KANJI.items())


async def test_application_shutdown_closes_worker_readers(tmp_path):
    app = create_app(Settings(index_db_path=str(tmp_path / "index.db")))
    database = app.state.indexer._database
    async with app.router.lifespan_context(app):
        await asyncio.to_thread(app.state.indexer.status)
        assert len(database._readers) == 1
    assert database._readers == []
    assert database._initialized is False
