"""First batch regressions use temporary databases and synthetic credentials only."""

import asyncio
import io
import json
import logging
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace

import httpx
import pytest

from app.access_log import RedactingFormatter, install_log_redaction
from app.ai_aliases import AIAliases, AliasCache
from app.config import Settings
from app.index_db import IndexWriter
from app.indexer import SearchIndexer
from app.proxy import create_app, detect_search
from app.query_work import query_deadline, query_worker
from app.search_text import _variants
from tests.index_helpers import seed_index
from tests.test_ai_aliases import completion, options
from tests.test_proxy import client_for, reply, subsonic


@pytest.fixture
def index(tmp_path):
    value = SearchIndexer("http://upstream", db_path=tmp_path / "index.db")
    seed_index(value, [("Original", "Artist", "Album")], aliases={})
    yield value
    value.close()


@pytest.mark.parametrize("response_kind", [401, 403, "json-error", "xml-error", "malformed"])
async def test_authentication_failure_never_runs_local_or_ai(index, tmp_path, monkeypatch,
                                                           response_kind):
    def forbidden(*args, **kwargs):
        pytest.fail("Unauthenticated request reached optional work")

    monkeypatch.setattr(index, "resolve_query", forbidden)
    monkeypatch.setattr(AIAliases, "expand", forbidden)
    payload = (b'<subsonic-response status="failed"><error code="40"/></subsonic-response>'
               if response_kind == "xml-error" else
               json.dumps({"subsonic-response": {"status": "failed"}}).encode())
    if response_kind == "malformed":
        payload = b"not-json"
    status = response_kind if isinstance(response_kind, int) else 200
    app = create_app(options(tmp_path), indexer=index,
                     transport=httpx.MockTransport(lambda r: reply(payload, status)))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://proxy",
    ) as client:
        result = await client.post('/rest/search3', data={'query': '未知译名'})
    assert result.status_code == status
    assert result.content == payload
    assert not (tmp_path / 'ai.db').exists()


async def test_ai_budget_limits_distinct_queries_and_keeps_positive_cache(index, tmp_path):
    calls = []
    service = AIAliases(options(tmp_path, ai_alias_request_budget=1), index,
                        transport=httpx.MockTransport(lambda r: calls.append(r) or completion(['Original'])))
    try:
        assert await service.expand('甲译名') == ['Original']
        assert await service.expand('乙译名') == []
        assert await service.expand('甲译名') == ['Original']
        assert len(calls) == 1
        service._requests[0] -= 61
        assert await service.expand('乙译名') == ['Original']
        assert len(calls) == 2
    finally:
        await service.close()


@pytest.mark.parametrize('failure', ['network', 429, 500, 'parse'])
async def test_ai_transient_failure_backoff_is_not_negative_cache(index, tmp_path, failure):
    calls = []

    def provider(request):
        calls.append(request)
        if failure == 'network':
            raise httpx.ConnectError('synthetic-failure')
        if failure == 'parse':
            return httpx.Response(200, content=b'bad-json')
        return httpx.Response(failure)

    service = AIAliases(options(tmp_path), index, transport=httpx.MockTransport(provider))
    try:
        assert await service.expand('甲译名') == []
        assert await service.expand('乙译名') == []
        assert len(calls) == 1
        assert service.cache.get('甲译名') is None
        service._backoff_until = 0
        assert await service.expand('甲译名') == []
        assert len(calls) == 2
    finally:
        await service.close()


async def test_ai_cancelled_waiter_keeps_independent_slot(index, tmp_path):
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def provider(request):
        calls.append(request)
        entered.set()
        await release.wait()
        return completion(['Original'])

    service = AIAliases(options(tmp_path, ai_alias_max_concurrent=1), index,
                        transport=httpx.MockTransport(provider))
    first = asyncio.create_task(service.expand('甲译名'))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        assert await service.expand('乙译名') == []
        shared = asyncio.create_task(service.expand('甲译名'))
        release.set()
        assert await shared == ['Original']
        assert len(calls) == 1
    finally:
        release.set()
        await service.close()


@pytest.mark.parametrize('stage', ['get', 'verify_candidates', 'put', 'local_hit_count'])
async def test_ai_total_deadline_includes_threads_and_holds_slot(index, tmp_path, monkeypatch, stage):
    entered, release = threading.Event(), threading.Event()
    service = AIAliases(options(tmp_path, ai_alias_timeout_seconds=.05, ai_alias_max_concurrent=1),
                        index, transport=httpx.MockTransport(lambda r: completion(['Original'])))
    owner = service.cache if stage in {'get', 'put'} else index
    original = getattr(owner, stage)

    def blocked(*args, **kwargs):
        entered.set()
        release.wait(2)
        return original(*args, **kwargs)

    monkeypatch.setattr(owner, stage, blocked)
    try:
        start = time.monotonic()
        assert await service.expand('甲译名') == []
        assert time.monotonic() - start < .5
        assert entered.is_set()
        assert len(service._flights) == 1
        assert await service.expand('乙译名') == []
    finally:
        release.set()
        await service.close()


async def test_unready_index_does_not_create_negative_cache_then_recovers(index, tmp_path, monkeypatch):
    calls = []
    service = AIAliases(options(tmp_path), index, transport=httpx.MockTransport(
        lambda r: calls.append(r) or completion(['Original'])))
    status = index.status
    monkeypatch.setattr(index, 'status', lambda: {'ready': False})
    try:
        assert await service.expand('甲译名') == []
        assert not (tmp_path / 'ai.db').exists()
        monkeypatch.setattr(index, 'status', status)
        assert await service.expand('甲译名') == ['Original']
        assert len(calls) == 1
    finally:
        await service.close()


@pytest.mark.parametrize('failure', ['unready', 'exception'])
async def test_verification_failure_never_negative_caches(index, tmp_path, monkeypatch, failure):
    def provider(request):
        if failure == 'unready':
            monkeypatch.setattr(index, 'status', lambda: {'ready': False})
        else:
            def broken(values):
                raise sqlite3.OperationalError('synthetic validation failure')
            monkeypatch.setattr(index, 'verify_candidates', broken)
        return completion(['Original'])

    service = AIAliases(options(tmp_path), index, transport=httpx.MockTransport(provider))
    try:
        assert await service.expand('甲译名') == []
        assert service.cache.get('甲译名') is None
    finally:
        await service.close()


async def test_stale_positive_cache_rediscovers_with_budget(index, tmp_path):
    calls = []
    service = AIAliases(options(tmp_path), index, transport=httpx.MockTransport(
        lambda r: calls.append(r) or completion(['Original'])))
    service.cache.put('甲译名', ['Deleted Name'])
    try:
        assert await service.expand('甲译名') == ['Original']
        assert service.cache.get('甲译名') == ['Original']
        assert len(calls) == 1
        service.cache.put('乙译名', ['Deleted Name'])
        service.settings = replace(service.settings, ai_alias_request_budget=1)
        assert await service.expand('乙译名') == []
        assert service.cache.get('乙译名') == ['Deleted Name']
    finally:
        await service.close()


def test_cache_initializes_once_and_concurrent_writes_use_wal(tmp_path, monkeypatch):
    cache = AliasCache(tmp_path / 'ai.db', 'namespace')
    assert not cache.path.exists()
    statements = []
    connect = sqlite3.connect

    def traced(*args, **kwargs):
        connection = connect(*args, **kwargs)
        connection.set_trace_callback(statements.append)
        return connection

    monkeypatch.setattr(sqlite3, 'connect', traced)
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda n: cache.put(str(n), ['Original']), range(30)))
        assert list(pool.map(lambda n: cache.get(str(n)), range(30))) == [['Original']] * 30
    assert sum('CREATE TABLE' in s for s in statements) == 1
    with closing(connect(cache.path)) as c:
        assert c.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'


async def test_cache_write_failure_preserves_verified_results(index, tmp_path, monkeypatch):
    service = AIAliases(options(tmp_path), index, transport=httpx.MockTransport(
        lambda r: completion(['Original'])))

    def broken(*args):
        raise sqlite3.OperationalError('synthetic lock error')

    monkeypatch.setattr(service.cache, 'put', broken)
    try:
        assert await service.expand('甲译名') == ['Original']
    finally:
        await service.close()


@pytest.mark.parametrize('failure', ['locked', 'corrupt'])
async def test_cache_read_failure_silently_degrades(index, tmp_path, failure):
    calls = []
    service = AIAliases(options(tmp_path, ai_alias_timeout_seconds=.05), index,
                        transport=httpx.MockTransport(lambda r: calls.append(r) or completion([])))
    lock = None
    if failure == 'corrupt':
        service.cache.path.write_bytes(b'not a sqlite database')
    else:
        # A rollback-journal lock before first-use initialization blocks WAL setup.
        lock = sqlite3.connect(service.cache.path)
        lock.execute('CREATE TABLE placeholder (id INTEGER)')
        lock.execute('BEGIN EXCLUSIVE')
    try:
        assert await service.expand('甲译名') == []
        assert calls == []
    finally:
        if lock:
            lock.rollback()
            lock.close()
        await service.close()


@pytest.mark.parametrize('text', [
    'https://host/search?u=synthetic-user&t=synthetic-token&s=synthetic-salt&query=qt',
    "[(b'X-ND-Authorization', b'Bearer synthetic-header'), (b'Set-Cookie', b'session=synthetic-cookie')]",
    'Authorization: Bearer synthetic-header\nX-Api-Key: synthetic-key',
    "{'password': 'synthetic-password', 'refresh_token': 'synthetic-refresh'}",
])
def test_final_handler_redacts_headers_urls_and_exception_chains(text):
    output = io.StringIO()
    handler = logging.StreamHandler(output)
    handler.setFormatter(RedactingFormatter(logging.Formatter('%(message)s')))
    logger = logging.getLogger('first-batch-redaction')
    logger.addHandler(handler)
    old = logger.level
    logger.setLevel(logging.INFO)
    try:
        try:
            raise ValueError(text)
        except ValueError as exc:
            try:
                raise RuntimeError('safe outer failure') from exc
            except RuntimeError:
                logger.exception('request %s', httpx.URL('https://host/?t=synthetic-url'))
        rendered = output.getvalue()
        assert 'synthetic-' not in rendered
        assert '[REDACTED]' in rendered
        assert 'safe outer failure' in rendered
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old)


def test_install_wraps_real_handlers_and_disables_http_debug():
    output = io.StringIO()
    handler = logging.StreamHandler(output)
    logger = logging.getLogger('httpx')
    old = logger.level
    logger.addHandler(handler)
    try:
        logger.setLevel(logging.DEBUG)
        install_log_redaction()
        assert logger.level == logging.WARNING
        logger.warning('HTTP Request: %s', httpx.URL('https://host/?t=synthetic-token'))
        assert 'synthetic-token' not in output.getvalue()
        assert '[REDACTED]' in output.getvalue()
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old)


def test_all_settings_credentials_hidden_from_repr():
    settings = Settings(navidrome_user='synthetic-user', navidrome_password='synthetic-password',
                        ai_alias_api_key='synthetic-key')
    assert 'synthetic-' not in repr(settings)


@pytest.mark.parametrize(('params', 'reusable'), [
    ([('query', 'qt')], True),
    ([('query', 'qt'), ('songCount', '2'), ('songOffset', '0')], True),
    ([('query', 'qt'), ('songCount', '2'), ('songOffset', '1')], False),
    ([('query', '"qt"')], False),
    ([('query', 'qt'), ('songCount', '-1')], False),
    ([('query', 'qt'), ('songCount', '5001')], False),
    ([('query', 'qt'), ('songCount', '2'), ('songCount', '3')], False),
    ([('query', 'qt'), ('genre', 'a'), ('genre', 'b')], False),
])
def test_original_reuse_requires_equivalent_parameters(params, reusable):
    spec = detect_search('/rest/search3', 'GET', params, None)
    assert spec.can_reuse_original('qt', 5000) is reusable


@pytest.mark.parametrize('fmt', ['json', 'xml'])
async def test_reused_original_failure_returns_exact_original(fmt):
    body = (json.dumps(subsonic([{'id': 'original'}])).encode() if fmt == 'json' else
            b'<subsonic-response status="ok"><searchResult3><song id="original"/></searchResult3></subsonic-response>')
    calls = []

    def upstream(request):
        calls.append(request.url.params['query'])
        return reply(body) if calls[-1] == 'qt' else httpx.Response(500)

    async with client_for(upstream) as client:
        response = await client.get('/rest/search3?query=qt')
    assert response.content == body
    assert calls.count('qt') == 1


@pytest.mark.parametrize('mode', ['timeout', 'cancel'])
async def test_search_slot_tracks_real_worker_after_waiter_leaves(mode):
    entered, release = threading.Event(), threading.Event()
    calls = []

    class Index:
        def resolve_query(self, query):
            calls.append(query)
            entered.set()
            release.wait(2)
            return [query, 'Expanded']

    body = json.dumps(subsonic([{'id': 'original'}])).encode()
    async with client_for(lambda r: reply(body), indexer=Index(), max_concurrent_searches=1,
                          search_enhancement_timeout_seconds=.05) as client:
        first = asyncio.create_task(client.get('/rest/search3?query=qt'))
        try:
            while not entered.is_set():
                await asyncio.sleep(.001)
            if mode == 'cancel':
                first.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await first
            else:
                assert (await first).content == body
            assert (await client.get('/healthz')).status_code == 200
            assert (await client.get('/rest/search3?query=other')).content == body
            assert calls == ['qt']
        finally:
            release.set()


async def test_failed_candidate_cancels_slow_sibling():
    entered, closed = asyncio.Event(), asyncio.Event()
    body = json.dumps(subsonic([{'id': 'original'}])).encode()

    class Slow(httpx.AsyncByteStream):
        async def __aiter__(self):
            entered.set()
            await asyncio.Event().wait()
            yield b''

        async def aclose(self):
            closed.set()

    async def upstream(request):
        term = request.url.params['query']
        if term == 'qt':
            return reply(body)
        if term == '晴天':
            return httpx.Response(200, stream=Slow())
        await entered.wait()
        return httpx.Response(500)

    async with client_for(upstream) as client:
        assert (await asyncio.wait_for(client.get('/rest/search3?query=qt'), 1)).content == body
    assert closed.is_set()


async def test_search_total_budget_bounds_dripping_candidate():
    closed = asyncio.Event()
    body = json.dumps(subsonic([])).encode()

    class Drip(httpx.AsyncByteStream):
        async def __aiter__(self):
            while True:
                await asyncio.sleep(.01)
                yield b' '

        async def aclose(self):
            closed.set()

    def upstream(request):
        return (reply(body) if request.url.params['query'] == 'qt' else
                httpx.Response(200, stream=Drip()))

    async with client_for(upstream, search_enhancement_timeout_seconds=.05) as client:
        start = time.monotonic()
        assert (await client.get('/rest/search3?query=qt')).content == body
        assert time.monotonic() - start < .5
    assert closed.is_set()


def test_read_deadline_interrupts_query_and_restores_connection(index):
    database = index._database
    token = query_deadline.set(time.monotonic() + .01)
    try:
        with pytest.raises(sqlite3.OperationalError, match='interrupted'), database._reader() as c:
            c.execute('WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n '
                          'WHERE x<100000000) SELECT sum(x) FROM n').fetchone()
    finally:
        query_deadline.reset(token)
    with database._reader() as c:
        assert c.execute('SELECT 1').fetchone() == (1,)
        assert c.execute('PRAGMA busy_timeout').fetchone() == (15000,)
    # Query cancellation must not install a handler on a writer connection.
    with closing(database.connect(writer=True)) as c:
        assert c.execute('SELECT 1').fetchone() == (1,)


async def test_worker_local_deadline_reports_timeout_after_thread_finishes():
    def slow():
        time.sleep(.03)
        return 'too late'

    with pytest.raises(TimeoutError):
        await query_worker(slow, timeout=.005)


def test_query_cache_hits_and_batch_commit_invalidates_immediately(index):
    database = index._database
    assert index.resolve_query('Orig') == ['Orig', 'Original']
    with database._reader() as c:
        statements = []
        c.set_trace_callback(statements.append)
    assert index.resolve_query('Orig') == ['Orig', 'Original']
    assert not any('MATCH' in s or 'entity_forms' in s for s in statements)
    with database._reader() as c:
        c.set_trace_callback(None)
    writer = IndexWriter(database, lambda kind, value: _variants(value))
    try:
        writer.begin()
        writer.add_songs([('new', 'Original Live', 'Artist', 'Album', 'Artist')])
        writer.commit_batch()  # last_sync has not advanced
        assert 'Original Live' in index.resolve_query('Orig')
    finally:
        writer.close()


def test_query_cache_is_bounded_and_alias_reload_invalidates(index, tmp_path):
    path = tmp_path / 'aliases.json'
    path.write_text('{"songs":{"Original":["甲译名"]}}')
    index.custom_aliases_path = path
    assert 'Original' in index.resolve_query('甲译名')
    replacement = tmp_path / 'replacement.json'
    replacement.write_text('{"songs":{"Original":["乙译名"]}}')
    replacement.replace(path)
    assert index.resolve_query('甲译名') == ['甲译名']
    assert 'Original' in index.resolve_query('乙译名')
    for i in range(140):
        index.resolve_query(f'absent{i}')
    assert len(index._database._local.query_cache) <= 128


def test_full_candidate_budget_skips_unused_groups_and_original(index, monkeypatch):
    index.max_query_variants = 2
    calls = []
    monkeypatch.setattr(index._query_aliases, 'expand_by_kind',
                        lambda *a, **k: {'artists': ['Artist'], 'songs': ['Original']})

    def resolve(raw, forms, **kwargs):
        calls.append(kwargs.get('match_kind'))
        return [raw, 'Artist']

    monkeypatch.setattr(index._database, 'resolve', resolve)
    assert index.resolve_query('译名') == ['译名', 'Artist']
    assert calls == ['artists']


def test_literal_verification_queries_strict_kind_without_bm25(index):
    statements = []
    with index._database._reader() as c:
        c.set_trace_callback(statements.append)
    try:
        assert index._database.hit_count(('Orig',), limit=1) == 1
    finally:
        with index._database._reader() as c:
            c.set_trace_callback(None)
    assert not any('ORDER BY rank' in s for s in statements)
    exact = [s for s in statements if 'entity_forms' in s]
    assert len(exact) == 1
    assert "e.kind='songs'" in exact[0]


@pytest.mark.parametrize('name', ['search_enhancement_timeout_seconds', 'local_query_timeout_seconds',
                                 'ai_alias_max_concurrent', 'ai_alias_request_budget',
                                 'ai_alias_budget_window_seconds', 'ai_alias_failure_backoff_seconds'])
def test_new_budget_settings_reject_zero(name):
    with pytest.raises(ValueError):
        Settings(**{name: 0})


async def test_real_http_transport_debug_logs_redact_refresh_headers_and_urls():
    output = io.StringIO()
    handler = logging.StreamHandler(output)
    root = logging.getLogger()
    root.addHandler(handler)
    names = ['httpx', 'httpcore', 'httpcore.http11', 'httpcore.connection']
    levels = {name: logging.getLogger(name).level for name in names}
    done = asyncio.Event()

    async def serve(reader, writer):
        try:
            await reader.readuntil(b'\r\n\r\n')
            writer.write(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\n'
                         b'X-ND-Authorization: Bearer synthetic-refresh\r\n'
                         b'Set-Cookie: session=synthetic-cookie\r\nConnection: close\r\n\r\nok')
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()
            done.set()

    server = await asyncio.start_server(serve, '127.0.0.1', 0)
    port = server.sockets[0].getsockname()[1]
    try:
        install_log_redaction()
        # Explicit debug opt-in must still be safe at the final handler.
        for name in names:
            logging.getLogger(name).setLevel(logging.DEBUG)
        async with httpx.AsyncClient(trust_env=False) as client:
            result = await client.get(f'http://127.0.0.1:{port}/?u=synthetic-user&t=synthetic-token&s=synthetic-salt')
            assert result.text == 'ok'
        await asyncio.wait_for(done.wait(), 1)
        text = output.getvalue()
        assert 'HTTP Request:' in text
        assert 'receive_response_headers.complete' in text
        assert 'synthetic-' not in text
        assert '[REDACTED]' in text
    finally:
        server.close()
        await server.wait_closed()
        root.removeHandler(handler)
        for name, level in levels.items():
            logging.getLogger(name).setLevel(level)


async def test_stream_failure_records_only_safe_type_and_closes(caplog):
    closed = asyncio.Event()

    class Broken(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'prefix'
            raise httpx.ReadError('synthetic-secret query?t=synthetic-token')

        async def aclose(self):
            closed.set()

    async with client_for(lambda r: httpx.Response(200, stream=Broken())) as client:
        with pytest.raises(RuntimeError, match='Upstream stream failed') as caught:
            await client.get('/rest/stream')
    assert caught.value.__suppress_context__
    assert 'synthetic-' not in caplog.text
    assert 'ReadError' in caplog.text
    assert closed.is_set()


@pytest.mark.parametrize('phase', ['headers', 'body'])
async def test_slow_original_outlives_enhancement_budget_without_replay_or_slot_leak(phase):
    closed = asyncio.Event()
    calls = []
    payload = json.dumps(subsonic([{'id': 'original'}])).encode()

    class Slow(httpx.AsyncByteStream):
        async def __aiter__(self):
            await asyncio.sleep(.1)
            yield payload

        async def aclose(self):
            closed.set()

    async def upstream(request):
        calls.append(request)
        if len(calls) == 1:
            if phase == 'headers':
                await asyncio.sleep(.1)
                return reply(payload)
            return httpx.Response(200, stream=Slow())
        return reply(subsonic([{'id': request.url.params['query']}]))

    async with client_for(upstream, search_enhancement_timeout_seconds=.05,
                          max_concurrent_searches=1) as client:
        response = await asyncio.wait_for(client.get('/rest/search3?query=qt'), 1)
        assert response.status_code == 200
        assert response.content == payload
        assert len(calls) == 1
        if phase == 'body':
            assert closed.is_set()
        second = await client.get('/rest/search3?query=qt')
        songs = second.json()['subsonic-response']['searchResult3']['song']
        assert {song['id'] for song in songs} == {'qt', '晴天', '紅豆'}


@pytest.mark.parametrize('endpoint,params,term,reuse', [
    ('/rest/search', [('query', 'qt'), ('offset', '0'), ('count', '5000')], 'qt', True),
    ('/rest/search', [('query', 'qt'), ('offset', '1'), ('count', '5000')], 'qt', False),
])
def test_native_and_legacy_reuse_keeps_exact_windows(endpoint, params, term, reuse):
    spec = detect_search(endpoint, 'GET', params, None)
    assert spec.can_reuse_original(term, 5000) is reuse


@pytest.mark.parametrize('endpoint,params,term,reuse', [
    ('/api/song', [('title', 'qt'), ('_start', '0'), ('_end', '5000')], 'qt', True),
    ('/api/song', [('title', 'qt'), ('_start', '0'), ('_end', '20')], 'qt', False),
    ('/api/song', [('title', 'qt'), ('_start', '0'), ('_end', '5000')], 'other', False),
])
def test_native_legacy_compatibility_reuse_windows(endpoint, params, term, reuse):
    spec = detect_search(endpoint, 'GET', params, None)
    assert spec.can_reuse_original(term, 5000) is reuse


def test_query_cache_expires_without_writing_checkpoint(index):
    index.resolve_query('Orig')
    cache = index._database._local.query_cache
    for key, (_, result) in list(cache.items()):
        cache[key] = (0, result)
    statements = []
    with index._database._reader() as c:
        c.set_trace_callback(statements.append)
    try:
        index.resolve_query('Orig')
    finally:
        with index._database._reader() as c:
            c.set_trace_callback(None)
    assert any('MATCH' in s for s in statements)
    assert not any('INSERT' in s or 'UPDATE' in s or 'DELETE' in s for s in statements)


def test_all_cached_readers_see_committed_batch(index):
    database = index._database
    barrier = threading.Barrier(3)
    release = threading.Event()

    def reader():
        before = index.resolve_query('Orig')
        barrier.wait(timeout=2)
        release.wait(2)
        return before, index.resolve_query('Orig')

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(reader) for _ in range(2)]
        barrier.wait(timeout=2)
        writer = IndexWriter(database, lambda kind, value: _variants(value))
        try:
            writer.begin()
            writer.add_songs([('new', 'Original Live', 'Artist', 'Album', 'Artist')])
            writer.commit_batch()
        finally:
            writer.close()
            release.set()
        for future in futures:
            before, after = future.result(timeout=2)
            assert 'Original Live' not in before
            assert 'Original Live' in after


def test_alias_reload_invalidates_same_form_cache(index, tmp_path):
    path = tmp_path / 'aliases.json'
    path.write_text('{"songs":{"Original":["甲译名"]}}')
    index.custom_aliases_path = path
    index.resolve_query('甲译名')
    statements = []
    with index._database._reader() as c:
        c.set_trace_callback(statements.append)
    try:
        index.resolve_query('甲译名')
        assert not any('entity_forms' in s for s in statements)
        replacement = tmp_path / 'replacement.json'
        replacement.write_text(path.read_text())
        replacement.replace(path)
        statements.clear()
        assert 'Original' in index.resolve_query('甲译名')
        assert any('entity_forms' in s for s in statements)
    finally:
        with index._database._reader() as c:
            c.set_trace_callback(None)


async def test_successful_empty_ai_response_is_negative_cached(index, tmp_path):
    calls = []
    service = AIAliases(options(tmp_path), index, transport=httpx.MockTransport(
        lambda r: calls.append(r) or completion([])))
    try:
        assert await service.expand('甲译名') == []
        assert service.cache.get('甲译名') == []
        assert await service.expand('甲译名') == []
        assert len(calls) == 1
    finally:
        await service.close()


def test_unready_validation_is_distinct_from_no_match(tmp_path):
    from app.index_db import IndexNotReady

    index = SearchIndexer('http://upstream', db_path=tmp_path / 'unready.db')
    try:
        assert index._database.hit_count(('Original',), limit=1) == 0
        with pytest.raises(IndexNotReady):
            index.verify_candidates(['Original'])
    finally:
        index.close()


@pytest.mark.parametrize('bad_value', ['nan', 'inf', 'not-a-number'])
@pytest.mark.parametrize('name', ['SEARCH_ENHANCEMENT_TIMEOUT_SECONDS', 'LOCAL_QUERY_TIMEOUT_SECONDS',
                                 'AI_ALIAS_BUDGET_WINDOW_SECONDS', 'AI_ALIAS_FAILURE_BACKOFF_SECONDS'])
def test_invalid_budget_environment_fails(name, bad_value, monkeypatch):
    monkeypatch.setenv(name, bad_value)
    with pytest.raises(ValueError):
        Settings.from_env()


def test_budget_environment_reaches_settings(monkeypatch):
    values = {'SEARCH_ENHANCEMENT_TIMEOUT_SECONDS': '7', 'LOCAL_QUERY_TIMEOUT_SECONDS': '.4',
              'AI_ALIAS_MAX_CONCURRENT': '3', 'AI_ALIAS_REQUEST_BUDGET': '12',
              'AI_ALIAS_BUDGET_WINDOW_SECONDS': '40', 'AI_ALIAS_FAILURE_BACKOFF_SECONDS': '9'}
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    settings = Settings.from_env()
    for name, value in values.items():
        assert getattr(settings, name.lower()) == float(value)


def test_query_deadline_does_not_affect_writer(index):
    token = query_deadline.set(time.monotonic() - 1)
    writer = IndexWriter(index._database, lambda kind, value: _variants(value))
    try:
        writer.begin()
        writer.add_songs([('deadline-independent', 'New Song', 'Artist', 'Album', 'Artist')])
        writer.commit_batch()
    finally:
        writer.close()
        query_deadline.reset(token)
    assert 'New Song' in index.resolve_query('New')
