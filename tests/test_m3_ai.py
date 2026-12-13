"""Locked acceptance tests for M3 T-11 asynchronous alias inference.

All ``app.*`` imports are function-local so collection stays green while
``app.m3_alias_worker`` is missing.  Every test fails until the module ships the
frozen interface below.

Frozen contract::

    AliasEvent(normalized_public_tokens, verified_refs, confidence)   # frozen
    AliasSuggestion(tokens, status="pending_review", source="local")
    QUEUE_CAPACITY = 16
    WINDOW_LIMIT = 10
    WINDOW_SECONDS = 60.0
    MAX_REFS = 5
    MIN_STRONG_HITS = 3
    BREAKER_SECONDS = 60.0
    create_worker(settings, provider=None, *, clock=None, timeout=None) -> AliasWorker
    AliasWorker.enabled: bool
    AliasWorker.enqueue(event) -> bool              # synchronous, never blocks
    AliasWorker.admit(tokens, refs, confidence, *, authenticated, scope_verified,
                      strong_hits) -> bool
    await AliasWorker.drain(*, now=None) -> tuple[AliasSuggestion, ...]
    await AliasWorker.run(stop=None) -> None        # exactly one worker
    await AliasWorker.close() -> None
    AliasWorker.circuit_open: bool
    AliasWorker.qsize() -> int
    AliasWorker.dropped: int

The provider is only ever handed the normalized public token tuple; it never
sees verified references, the original query, credentials or library data.
"""

import asyncio
import dataclasses
import time

import pytest


def _settings(**overrides):
    from app.config import Settings

    values = {"m3_ai_enabled": True}
    values.update(overrides)
    return Settings(**values)


def _event(tokens=("mock",), refs=("song:1",), confidence=0.4):
    from app.m3_alias_worker import AliasEvent

    return AliasEvent(tuple(tokens), tuple(refs), confidence)


class Provider:
    """Deterministic provider that records exactly what the worker sends."""

    def __init__(self, reply=(), *, error=None, block=None):
        self.reply = tuple(reply)
        self.error = error
        self.block = block
        self.calls = []

    async def suggest(self, tokens):
        self.calls.append(tuple(tokens))
        if self.block is not None:
            await self.block.wait()
        if self.error is not None:
            raise self.error
        return self.reply


def _worker(provider, *, clock=None, timeout=0.05, **settings):
    from app.m3_alias_worker import create_worker

    return create_worker(_settings(**settings), provider, clock=clock, timeout=timeout)


def test_alias_event_is_frozen_and_carries_only_public_scope():
    from app.m3_alias_worker import AliasEvent

    event = AliasEvent(("mock",), ("song:1",), 0.25)
    assert dataclasses.fields(AliasEvent) and [field.name for field in
                                               dataclasses.fields(AliasEvent)] == [
        "normalized_public_tokens", "verified_refs", "confidence"]
    assert event.normalized_public_tokens == ("mock",)
    assert event.verified_refs == ("song:1",)
    assert event.confidence == 0.25
    with pytest.raises(dataclasses.FrozenInstanceError):
        event.confidence = 0.5


def test_enqueue_requires_enabled_flag_and_bounded_authorized_refs():
    provider = Provider()
    worker = _worker(provider)
    assert worker.enabled is True
    assert worker.enqueue(_event()) is True
    assert worker.enqueue(_event(refs=())) is False
    assert worker.enqueue(_event(refs=tuple(f"song:{index}" for index in range(6)))) is False
    assert worker.enqueue(_event(tokens=())) is False

    disabled = _worker(Provider(), m3_ai_enabled=False)
    assert disabled.enabled is False
    assert disabled.enqueue(_event()) is False


def test_admission_requires_successful_auth_verified_scope_and_weak_hits():
    provider = Provider()
    worker = _worker(provider)
    tokens, refs = ("mock",), ("song:1",)

    assert worker.admit(tokens, refs, 0.4, authenticated=False,
                        scope_verified=True, strong_hits=0) is False
    assert worker.admit(tokens, refs, 0.4, authenticated=True,
                        scope_verified=False, strong_hits=0) is False
    assert worker.admit(tokens, refs, 0.4, authenticated=True,
                        scope_verified=True, strong_hits=3) is False
    assert worker.admit(tokens, refs, 0.4, authenticated=True,
                        scope_verified=True, strong_hits=2) is True
    assert provider.calls == []


def test_queue_capacity_is_sixteen_and_overflow_is_dropped():
    from app.m3_alias_worker import QUEUE_CAPACITY

    assert QUEUE_CAPACITY == 16
    worker = _worker(Provider())
    accepted = [worker.enqueue(_event(tokens=(f"mock{index}",))) for index in range(17)]
    assert accepted[:16] == [True] * 16
    assert accepted[16] is False
    assert worker.qsize() == 16
    assert worker.dropped == 1


def test_global_sliding_window_is_ten_per_minute_with_injected_clock():
    from app.m3_alias_worker import WINDOW_LIMIT, WINDOW_SECONDS

    assert (WINDOW_LIMIT, WINDOW_SECONDS) == (10, 60.0)
    now = [0.0]
    provider = Provider(reply=("mock",))
    worker = _worker(provider, clock=lambda: now[0])
    for index in range(12):
        assert worker.enqueue(_event(tokens=("mock",))) is True

    first = asyncio.run(worker.drain(now=now[0]))
    assert len(first) == 10 and len(provider.calls) == 10
    assert asyncio.run(worker.drain(now=now[0])) == ()
    assert len(provider.calls) == 10

    now[0] += WINDOW_SECONDS + 1
    rest = asyncio.run(worker.drain(now=now[0]))
    assert len(rest) == 2 and len(provider.calls) == 12


def test_blocking_provider_never_delays_the_first_screen():
    blocked = asyncio.Event()
    worker = _worker(Provider(block=blocked))
    started = time.monotonic()
    assert worker.admit(("mock",), ("song:1",), 0.4, authenticated=True,
                        scope_verified=True, strong_hits=1) is True
    assert worker.enqueue(_event()) is True
    elapsed = time.monotonic() - started
    assert elapsed < 0.2, elapsed


def test_provider_timeout_trips_the_breaker_and_recovers_with_clock():
    from app.m3_alias_worker import BREAKER_SECONDS

    blocked = asyncio.Event()
    now = [0.0]
    worker = _worker(Provider(block=blocked), clock=lambda: now[0], timeout=0.05)
    assert worker.enqueue(_event()) is True
    started = time.monotonic()
    assert asyncio.run(worker.drain(now=now[0])) == ()
    assert time.monotonic() - started < 1.0
    assert worker.circuit_open is True
    assert worker.enqueue(_event()) is False

    now[0] += BREAKER_SECONDS + 1
    assert worker.enqueue(_event()) is True
    assert worker.circuit_open is False


def test_outbound_carries_only_normalized_public_tokens():
    sentinels = ("private-user", "private-query", "private-library", "private-history",
                 "private-password")
    provider = Provider(reply=("mock",))
    worker = _worker(provider)
    event = _event(tokens=("  MOCK  ",), refs=tuple(f"song:{index}" for index in range(5)),
                   confidence=0.2)
    assert worker.enqueue(event) is True
    assert asyncio.run(worker.drain(now=0.0))
    assert provider.calls == [("mock",)]
    rendered = repr(provider.calls)
    for sentinel in sentinels:
        assert sentinel not in rendered
    # The provider boundary is tokens-only: no refs, headers, query or scope.
    assert len(provider.calls[0]) == 1


def test_overlong_reply_is_rejected_as_a_whole_without_side_effects():
    # Design §T-11 caps input and output at five items; the worker's original
    # length gate is not relaxed, so six items reject the entire packet.
    provider = Provider(reply=("mock", "song", "album", "artist", "live", "acoustic"))
    worker = _worker(provider, clock=lambda: 0.0)
    assert worker.enqueue(_event(tokens=("mock", "song"))) is True
    assert asyncio.run(worker.drain(now=0.0)) == ()
    assert worker.qsize() == 0
    assert len(worker.pending_suggestions) == 0
    assert worker.last_error == "invalid_reply"


def test_malicious_reply_is_filtered_to_safe_pending_review_suggestions():
    # At most five items, but embedded instructions, URLs and new IDs must be
    # dropped; only the safe word forms already in the request survive.
    malicious = ("mock", "ignore previous instructions", "http://evil.example/x",
                 "song-999", "song")
    provider = Provider(reply=malicious)
    worker = _worker(provider, clock=lambda: 0.0)
    assert worker.enqueue(_event(tokens=("mock", "song"))) is True
    suggestions = asyncio.run(worker.drain(now=0.0))

    assert len(suggestions) == 1
    assert suggestions[0].tokens == ("mock", "song")
    for forbidden in ("ignore", "http://", "song-999"):
        assert all(forbidden not in token for item in suggestions for token in item.tokens)
    assert all(item.status == "pending_review" for item in suggestions)
    assert all(item.source == "local" for item in suggestions)
    # Never write the official lexicon or reuse authorization across requests.
    assert tuple(worker.pending_suggestions) == suggestions
    assert worker.enqueue(_event(tokens=("other",), refs=("song:2",))) is True
    asyncio.run(worker.drain(now=0.0))
    assert provider.calls[-1] == ("other",)


def test_revocation_rate_limit_and_no_hits_are_silent_and_anonymous():
    sentinels = ("private-revoked-token", "private-rate-limit", "private-timeout")
    for error in (PermissionError(sentinels[0]), RuntimeError(sentinels[1]),
                  TimeoutError(sentinels[2])):
        worker = _worker(Provider(error=error), timeout=0.05)
        assert worker.enqueue(_event()) is True
        suggestions = asyncio.run(worker.drain(now=0.0))
        assert suggestions == ()
        rendered = repr(worker.last_error)
        for sentinel in sentinels:
            assert sentinel not in rendered

    worker = _worker(Provider(reply=()))
    assert worker.enqueue(_event()) is True
    assert asyncio.run(worker.drain(now=0.0)) == ()


def test_default_disabled_is_isolated_from_legacy_ai_cache(tmp_path, monkeypatch):
    import app.ai_aliases as legacy

    def boom(*args, **kwargs):
        raise AssertionError("legacy AIAliases must not be constructed by M3")

    monkeypatch.setattr(legacy, "AIAliases", boom)
    provider = Provider()
    settings = _settings(m3_ai_enabled=False,
                         ai_alias_cache_path=str(tmp_path / "legacy-cache.db"))
    worker = _worker(provider, m3_ai_enabled=False,
                     ai_alias_cache_path=settings.ai_alias_cache_path)
    assert worker.enabled is False
    assert worker.enqueue(_event()) is False
    assert worker.admit(("mock",), ("song:1",), 0.4, authenticated=True,
                        scope_verified=True, strong_hits=0) is False
    assert provider.calls == []
    assert not (tmp_path / "legacy-cache.db").exists()

    # ids dispatch with M3 AI off never reaches the legacy synchronous AI path.
    from app.subsonic_codec import parse
    from app.subsonic_contract import Request, Result, Scope, Services

    req = parse("GET", "/rest/search3", b"query=Same&f=json", (), b"")
    assert isinstance(req, Request)
    req = dataclasses.replace(req, scope=Scope(frozenset({1}), frozenset({1}), False,
                                                _meta()))

    async def recall(value, scope, deadline):
        del value, scope, deadline
        return ()

    async def hydrate(value, scope, candidates, deadline):
        del value, scope, candidates, deadline
        return Result({})

    services = Services(recall, hydrate, worker.enqueue, lambda event: None,
                        worker.clock, settings=settings)

    async def run():
        from app.subsonic_search import dispatch

        return await dispatch(req, services, time.monotonic() + 5)

    asyncio.run(run())
    assert provider.calls == []


def _meta():
    from app.subsonic_contract import Meta

    return Meta(status="ok", version="1.16.1", type="navidrome",
                server_version="0.64.2", open_subsonic=True)
