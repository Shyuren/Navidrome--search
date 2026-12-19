"""Bounded, isolated suggestions. No lexicon writes or authorization cache."""

import asyncio
import inspect
import math
import os
import re
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from weakref import WeakKeyDictionary

QUEUE_CAPACITY = 16
WINDOW_LIMIT = 10
WINDOW_SECONDS = 60.0
MAX_REFS = 5
MIN_STRONG_HITS = 3
BREAKER_SECONDS = 60.0
_windows = WeakKeyDictionary()
_window_lock = threading.Lock()
_provider_slot = threading.Lock()
_TOKEN = re.compile(r"[a-z]{1,32}(?:[0-9]{1,3})?\Z")
# Independent public vocabulary; never populated from the catalog or queries.
PUBLIC_TOKENS = frozenset({"song", "album", "artist", "live", "acoustic", "remix"})


@dataclass(frozen=True)
class AliasEvent:
    normalized_public_tokens: tuple[str, ...]
    verified_refs: tuple = field(repr=False)
    confidence: float


@dataclass(frozen=True)
class AliasSuggestion:
    tokens: tuple[str, ...]
    status: str = "pending_review"
    source: str = "local"


class LocalProvider:
    async def suggest(self, tokens):
        # Conservative local normalization only; proposals still require review.
        return tokens


class AliasWorker:
    """Queue public suggestions only. M6 validates them against a pinned base Doc."""

    def __init__(self, settings, provider=None, *, clock=None, timeout=None, gate=None):
        self.gate = gate
        self.enabled = settings.m3_ai_enabled
        self.clock = clock or time.monotonic
        self.provider = provider if provider is not None else LocalProvider()
        self.timeout = 0.1 if timeout is None else timeout
        if not math.isfinite(self.timeout) or self.timeout <= 0:
            raise ValueError("Invalid worker timeout")
        self._queue = deque()
        self._lock = threading.Lock()
        self._draining = threading.Lock()
        self._until = 0.0
        self._closed = False
        self._running = False
        self.paused = lambda: False
        self.dropped = 0
        self.last_error = None
        self.pending_suggestions = deque(maxlen=QUEUE_CAPACITY)

    @property
    def circuit_open(self):
        return self.clock() < self._until

    def qsize(self):
        with self._lock:
            return len(self._queue) if self.gate is None else self.gate.stats()["queued"]

    def enqueue(self, event):
        return self._enqueue(event, expires_at=None)

    def _enqueue(self, event, *, expires_at):
        if not self.enabled or self._closed or self.circuit_open:
            return False
        if not isinstance(event, AliasEvent):
            return False
        tokens, refs = event.normalized_public_tokens, event.verified_refs
        if (not isinstance(tokens, tuple) or not 1 <= len(tokens) <= MAX_REFS
                or not isinstance(refs, tuple) or not 1 <= len(refs) <= MAX_REFS
                or any(not isinstance(t, str) or not _TOKEN.fullmatch(t.strip().casefold())
                       for t in tokens)
                or any(not isinstance(r, str) or not r or len(r) > 260 for r in refs)
                or type(event.confidence) not in {int, float}
                or not math.isfinite(event.confidence) or not 0 <= event.confidence <= 1):
            return False
        normalized = tuple(dict.fromkeys(t.strip().casefold() for t in tokens))
        # Injected remote adapters must explicitly declare their boundary. Even
        # then only independently public words can leave this process.
        if getattr(self.provider, "remote", False) and not set(normalized) <= PUBLIC_TOKENS:
            return False
        with self._lock:
            if self._closed:
                return False
            if self.gate is not None:
                return self.gate.admit(self, AliasEvent(normalized, (), event.confidence), expires_at)
            if len(self._queue) >= QUEUE_CAPACITY:
                self.dropped += 1
                return False
            self._queue.append((AliasEvent(normalized, refs, event.confidence), expires_at))
        return True

    def admit(self, tokens, refs, confidence, *, authenticated, scope_verified, strong_hits):
        if not authenticated or not scope_verified or not 0 < strong_hits < MIN_STRONG_HITS:
            return False
        return self.enqueue(AliasEvent(tuple(tokens), tuple(refs), confidence))

    def _reserve(self, now):
        with _window_lock:
            window = _windows.setdefault(self.clock, deque())
            while window and window[0] <= now - WINDOW_SECONDS:
                window.popleft()
            if len(window) >= WINDOW_LIMIT:
                return False
            window.append(now)
            return True

    async def drain(self, *, now=None):
        if not self.enabled or self._closed or self.circuit_open:
            return ()
        if not self._draining.acquire(blocking=False):
            return ()
        if not _provider_slot.acquire(blocking=False):
            self._draining.release()
            return ()
        suggestions = []
        try:
            while not self._closed and not self.paused():
                owner = self
                if self.gate is not None:
                    item = self.gate.take()
                    if item is None:
                        break
                    owner, event, _expires_at = item
                else:
                    with self._lock:
                        if not self._queue:
                            break
                        timestamp = self.clock() if now is None else now
                        while (self._queue and self._queue[0][1] is not None
                               and self._queue[0][1] <= timestamp):
                            self._queue.popleft()
                        if not self._queue:
                            break
                        if not self._reserve(timestamp):
                            break
                        event, _expires_at = self._queue.popleft()
                failed = False
                try:
                    async with asyncio.timeout(owner.timeout):
                        # Synchronous providers are deliberately unsupported:
                        # cancelling to_thread cannot stop their actual work.
                        if not inspect.iscoroutinefunction(owner.provider.suggest):
                            raise TypeError("Async provider required")
                        reply = await owner.provider.suggest(event.normalized_public_tokens)
                    if not isinstance(reply, (tuple, list)) or not 1 <= len(reply) <= MAX_REFS:
                        owner.last_error = "invalid_reply"
                        continue
                    safe = tuple(dict.fromkeys(t for t in reply
                                 if isinstance(t, str) and t in event.normalized_public_tokens
                                 and _TOKEN.fullmatch(t)))[:MAX_REFS]
                    if safe:
                        suggestion = AliasSuggestion(safe)
                        owner.pending_suggestions.append(suggestion)
                        suggestions.append(suggestion)
                    owner.last_error = None
                except asyncio.CancelledError:
                    raise
                except Exception:  # noqa: BLE001 -- no provider text crosses the boundary
                    failed = True
                    owner.last_error = "provider_unavailable"
                    owner._until = owner.clock() + BREAKER_SECONDS
                    break
                finally:
                    if self.gate is not None:
                        self.gate.finish(failed=failed)
                    # Do not retain verified references in the review queue.
                    del event
            return tuple(suggestions)
        finally:
            _provider_slot.release()
            self._draining.release()

    async def run(self, stop=None):
        if self._running:
            return
        self._running = True
        try:
            while not self._closed and not (stop and stop.is_set()):
                await self.drain()
                await asyncio.sleep(0.05)
        finally:
            self._running = False

    async def close(self):
        with self._lock:
            self._closed = True
            self._queue.clear()
        while self._draining.locked():
            await asyncio.sleep(0)


def create_worker(settings, provider=None, *, clock=None, timeout=None, gate=None):
    if gate is None and os.getenv("M4_CONTROL_SOCKET"):
        from app.m4_control.ipc import RemoteGate

        gate = RemoteGate()
    return AliasWorker(settings, provider, clock=clock, timeout=timeout, gate=gate)
