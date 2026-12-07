"""Structured work discovery, durable cache and authenticated index intersection."""
import asyncio
import json

import httpx
import pytest

from app.ai_aliases import AliasCache
from app.indexer import SearchIndexer
from app.proxy import create_app
from tests.index_helpers import seed_index
from tests.test_ai_aliases import options
from tests.test_proxy import reply, subsonic


@pytest.mark.parametrize("known", [True, False])
async def test_work_discovery_and_cache(tmp_path, known):
    title = "测试动画系列"
    rules = tmp_path / "rules.json"
    rules.write_text(json.dumps({"song_queries": {title: [
        {"title": "Static theme", "artist": "Performer"}
    ]}}))
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db",
                          custom_aliases_path=rules if known else None)
    themes = [f"Theme {n:02}" for n in range(24)]
    music = [(name, "Performer", "Single") for name in ["Static theme", *themes]]
    music += [
        ("Suite", "Composer", "Official Work Original Soundtrack"),
        ("Theme 00", "Unrelated artist", "Elsewhere"),
        (title + "字面匹配甲", "Other", "Single"),
        (title + "字面匹配乙", "Other", "Single"),
        (title + "字面匹配丙", "Other", "Single"),
    ]
    seed_index(index, music, aliases={})
    settings = options(tmp_path, work_first_page_songs=80)
    old = AliasCache(settings.ai_alias_cache_path, index._database.source_key)
    old.put(title, ["Static theme"])
    provider_calls, detail_ids = [], []

    def provider(request):
        provider_calls.append(json.loads(request.content)["messages"][-1]["content"])
        output = {
            "entity_aliases": ["Official Work"],
            "song_queries": [{"title": name, "artist": "Performer"}
                             for name in [*themes, "Missing theme"]],
        }
        return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps(output)}}]})

    def upstream(request):
        assert request.url.params["u"] == "caller"
        if request.url.path.endswith("getSong.view"):
            id_ = request.url.params["id"]
            detail_ids.append(int(id_))
            name, performer, album = music[int(id_)]
            return reply({"subsonic-response": {"status": "ok", "song": {
                "id": id_, "title": name, "artist": performer, "album": album,
            }}})
        return reply(subsonic([]))

    try:
        for _ in range(2):
            app = create_app(settings, indexer=index, transport=httpx.MockTransport(upstream),
                             ai_transport=httpx.MockTransport(provider))
            async with app.router.lifespan_context(app), httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url="http://proxy",
            ) as client:
                params = {"query": title, "u": "caller", "f": "json", "songCount": 2}
                response = await client.get("/rest/search3.view", params=params)
                hits = response.json()["subsonic-response"]["searchResult3"]["song"]
                assert [s["title"] for s in hits] == (
                    (["Static theme"] if known else []) + themes + ["Suite"])
                response = await client.get("/rest/search3.view",
                                            params={**params, "songOffset": 20})
                page = response.json()["subsonic-response"]["searchResult3"]["song"]
                assert page == hits[20:22]
                assert app.state.ai_aliases.cache.get(title)["entity_aliases"] == ["Official Work"]
        assert provider_calls == [title]
        assert set(detail_ids) == set(range(0 if known else 1, 26))
        assert old.get(title) == ["Static theme"]
    finally:
        index.close()


@pytest.mark.parametrize("finish_reason", ["length", "stop"])
async def test_incomplete_chat_work_is_retried_without_cache(tmp_path, finish_reason):
    title = "测试动画系列"
    index = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    seed_index(index, [("Opening theme", "Performer", "Official Work")], aliases={})
    settings = options(tmp_path, ai_alias_failure_backoff_seconds=0.001)
    previous = AliasCache(settings.ai_alias_cache_path, "v2:" + index._database.source_key)
    previous.put(title, {"entity_aliases": ["Stale title"], "song_queries": []})
    content = {"entity_aliases": ["Official Work"], "song_queries": ["Opening theme"]}
    attempts = []

    def provider(_):
        attempts.append(None)
        first = len(attempts) == 1
        rendered = json.dumps(content)
        if first and finish_reason == "stop":
            rendered = rendered[:-1]
        return httpx.Response(200, json={"choices": [{
            "finish_reason": finish_reason if first else "stop",
            "message": {"content": rendered},
        }]})

    app = create_app(settings, indexer=index, ai_transport=httpx.MockTransport(provider))
    async with app.router.lifespan_context(app):
        service = app.state.ai_aliases
        assert await service.expand(title, known_work=True) == []
        assert service.cache.get(title) is None
        await asyncio.sleep(0.002)
        assert (await service.expand(title, known_work=True))["entity_aliases"] == ["Official Work"]
        assert service.cache.get(title)["song_queries"] == [{"title": "Opening theme"}]
    assert len(attempts) == 2
