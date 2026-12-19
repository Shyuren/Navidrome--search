"""Shared test helpers for M6 discovery tests (no real network)."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable

from app.m5_kb.m6_contract import AlbumSeed
from app.m5_kb.m6_discovery import ProviderError, PublicWork


class FakeClock:
    """Deterministic monotonic/wall clock whose sleep advances time."""

    def __init__(self, start: float = 0.0):
        self.now = float(start)
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(float(seconds))
        self.now += float(seconds)


class StubClient:
    """Injectible provider stub counting each search call."""

    def __init__(
        self,
        works: Callable[[str], tuple[PublicWork, ...]] | tuple[PublicWork, ...] = (),
        *,
        error: Exception | None = None,
        delay: float = 0.0,
        enabled: bool = True,
    ):
        self._works = works
        self.error = error
        self.delay = delay
        self.enabled = enabled
        self.calls: list[str] = []
        self._lock = threading.Lock()

    def search(self, name: str) -> tuple[PublicWork, ...]:
        with self._lock:
            self.calls.append(name)
        if self.delay:
            time.sleep(self.delay)
        if self.error is not None:
            raise self.error
        if callable(self._works):
            return self._works(name)
        return tuple(self._works)


def make_seed(title: str = "奥特曼 电视原声带", **overrides) -> AlbumSeed:
    values = {
        "instance": "instance-fixture",
        "library": 1,
        "album_id": "album-fixture-001",
        "source_rev": "rev-fixture-1",
        "member_digest": "0" * 64,
        "public_title": title,
        "year": 1996,
        "flags": frozenset(),
    }
    values.update(overrides)
    return AlbumSeed(**values)


def work_ultraman(provider: str = "bangumi") -> PublicWork:
    return PublicWork(
        provider=provider,
        names=("奥特曼", "ウルトラマン", "Ultraman"),
        media="tv",
        public_ids={provider: "fixture-1"},
        year=1996,
    )


def network_error() -> ProviderError:
    return ProviderError("network")
