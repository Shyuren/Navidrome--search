"""Locked T-18 E2E: the global AI gate shared by every worker.

The coordinator owns one cross-worker AI gate; ``app.m3_alias_worker`` keeps its
existing queue/provider boundary but consults the gate when one is supplied::

    Control.ai_gate() -> AiGate
    AiGate.available() -> bool          # coordinator alive, not cooling
    AiGate.cooling() -> bool
    AiGate.stats() -> {"queued", "in_flight", "window", "cooldown_ms", "denied"}
    create_worker(settings, provider=None, *, clock=None, timeout=None, gate=None)

Frozen outcomes from the plan: one global FIFO of 16, strictly one in-flight
provider call, a rolling 60 s window of at most 10 attempts (failed or retried
attempts included), a forced 60 s cooldown after a clock regression or an
unclean restart, and a silent skip whenever the coordinator is gone, the queue
is full or the provider times out.  A gate-less worker keeps the legacy M3
behaviour so existing single-process deployments never regress.
"""

import asyncio

from e2e_control import Clock, control_module, write_config

TOKENS = ("song",)


class Provider:
    """Records calls and the peak number of concurrent provider invocations."""

    def __init__(self, reply=TOKENS, *, wait=None, error=None):
        self.reply = tuple(reply)
        self.wait = wait
        self.error = error
        self.calls = 0
        self.active = 0
        self.peak = 0
        self.seen = []
        self.started = asyncio.Event()

    async def suggest(self, tokens):
        self.calls += 1
        self.seen.append(tuple(tokens))
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            if self.wait is not None:
                self.started.set()
                await self.wait.wait()
            if self.error is not None:
                raise self.error
            return self.reply
        finally:
            self.active -= 1


def make_control(tmp_path, clock, *, backend="tantivy_sidecar", **kwargs):
    module = control_module()
    config = write_config(tmp_path / "search.env", backend)
    return module.Control(tmp_path / "state", config_path=config, clock=clock, **kwargs)


def alias_module():
    import importlib

    return importlib.import_module("app.m3_alias_worker")


def worker_for(settings, provider, clock, gate):
    return alias_module().create_worker(settings, provider=provider, clock=clock, gate=gate)


def admit(worker, ident, tokens=TOKENS):
    return worker.admit(tuple(tokens), (f"song:{ident}",), 0.5,
                        authenticated=True, scope_verified=True, strong_hits=1)


def test_window_allows_ten_attempts_per_rolling_minute_across_workers(tmp_path):
    from e2e_control import ai_settings

    clock = Clock()
    control = make_control(tmp_path, clock)
    provider = Provider()
    try:
        gate = control.ai_gate()
        workers = [
            worker_for(ai_settings(tmp_path), provider, clock, gate) for _ in range(4)
        ]
        for index in range(10):
            worker = workers[index % 4]
            assert admit(worker, index) is True
            clock.advance(0.1)
            asyncio.run(worker.drain(now=clock.now))
        assert provider.calls == 10
        assert gate.stats()["window"] == 10

        assert asyncio.run(workers[0].drain(now=clock.now)) == ()
        assert provider.calls == 10, "the 11th attempt inside 60 s is skipped"

        clock.advance(60.0)
        assert admit(workers[1], 99) is True
        asyncio.run(workers[1].drain(now=clock.now))
        assert provider.calls == 11, "the window rolls after 60 s"
    finally:
        control.close()


def test_global_queue_is_fifo_capped_at_sixteen(tmp_path):
    from e2e_control import ai_settings

    clock = Clock()
    control = make_control(tmp_path, clock)
    provider = Provider()
    try:
        gate = control.ai_gate()
        workers = [
            worker_for(ai_settings(tmp_path), provider, clock, gate) for _ in range(4)
        ]
        accepted = [
            admit(workers[index % 4], index, (f"t{index}",)) for index in range(20)
        ]
        assert accepted[:16] == [True] * 16
        assert accepted[16:] == [False] * 4, "the 17th attempt finds the global queue full"
        assert gate.stats()["queued"] == 16

        # One unified FIFO: whichever worker drains, attempts run in admission
        # order.  The rolling window pauses the queue, it never reorders or
        # silently drops the remaining work.
        for _ in range(64):
            if gate.stats()["queued"] == 0:
                break
            before = len(provider.seen)
            asyncio.run(workers[0].drain(now=clock.now))
            if len(provider.seen) == before:
                clock.advance(61)
        assert [tokens[0] for tokens in provider.seen] == [f"t{i}" for i in range(16)]
        assert gate.stats()["queued"] == 0

        assert admit(workers[1], 16, ("t16",)) is True
        asyncio.run(workers[1].drain(now=clock.now))
        assert provider.seen[-1] == ("t16",)
    finally:
        control.close()


def test_only_one_provider_call_is_in_flight_across_workers(tmp_path):
    from e2e_control import ai_settings

    clock = Clock()
    control = make_control(tmp_path, clock)
    gate_hold = asyncio.Event()
    provider = Provider(wait=gate_hold)
    try:
        gate = control.ai_gate()
        first = worker_for(ai_settings(tmp_path), provider, clock, gate)
        second = worker_for(ai_settings(tmp_path), provider, clock, gate)
        assert admit(first, 1) and admit(second, 2)

        async def scenario():
            running = asyncio.create_task(first.drain(now=clock.now))
            await asyncio.wait_for(provider.started.wait(), 2)
            skipped = await asyncio.wait_for(second.drain(now=clock.now), 2)
            assert skipped == (), "a second worker never starts a parallel provider call"
            gate_hold.set()
            await asyncio.wait_for(running, 2)

        asyncio.run(scenario())
        assert provider.peak == 1, "never two concurrent provider calls"
        assert provider.calls >= 1
        assert gate.stats()["in_flight"] == 0
    finally:
        gate_hold.set()
        control.close()


def test_failed_and_invalid_attempts_count_against_the_window(tmp_path):
    from e2e_control import ai_settings

    clock = Clock()
    control = make_control(tmp_path, clock)
    provider = Provider(reply=())
    try:
        gate = control.ai_gate()
        worker = worker_for(ai_settings(tmp_path), provider, clock, gate)
        for index in range(10):
            assert admit(worker, index) is True
            assert asyncio.run(worker.drain(now=clock.now)) == ()
        assert provider.calls == 10
        assert worker.last_error == "invalid_reply"
        # A full window may refuse at admit or skip at drain: either way the
        # 11th attempt never reaches the provider.
        admit(worker, 11)
        assert asyncio.run(worker.drain(now=clock.now)) == ()
        assert provider.calls == 10, "failed attempts still consume the rolling budget"
        assert gate.stats()["window"] == 10
    finally:
        control.close()


def test_clock_regression_forces_a_sixty_second_cooldown(tmp_path):
    from e2e_control import ai_settings

    clock = Clock()
    control = make_control(tmp_path, clock)
    provider = Provider()
    try:
        gate = control.ai_gate()
        worker = worker_for(ai_settings(tmp_path), provider, clock, gate)
        assert admit(worker, 1) is True
        asyncio.run(worker.drain(now=clock.now))
        assert provider.calls == 1

        clock.rewind(30)
        assert gate.cooling() is True
        assert gate.available() is False
        assert admit(worker, 2) is False
        assert asyncio.run(worker.drain(now=clock.now)) == ()
        assert provider.calls == 1, "a backward clock must stop AI, not replay the window"
        assert gate.stats()["cooldown_ms"] > 0

        clock.advance(90)
        assert gate.available() is True
        assert admit(worker, 3) is True
        asyncio.run(worker.drain(now=clock.now))
        assert provider.calls == 2
    finally:
        control.close()


def test_unclean_restart_starts_in_cooldown(tmp_path):
    from e2e_control import ai_settings

    clock = Clock()
    control = make_control(tmp_path, clock)
    gate = control.ai_gate()
    worker = worker_for(ai_settings(tmp_path), Provider(), clock, gate)
    assert admit(worker, 1) is True
    asyncio.run(worker.drain(now=clock.now))
    control.close(clean=False)

    later = Clock(1001.0)
    restarted = make_control(tmp_path, later)
    try:
        gate = restarted.ai_gate()
        assert gate.cooling() is True
        assert gate.stats()["cooldown_ms"] > 0
        worker = worker_for(ai_settings(tmp_path), Provider(), later, gate)
        assert admit(worker, 2) is False
        assert asyncio.run(worker.drain(now=later.now)) == ()
    finally:
        restarted.close()


def test_missing_coordinator_skips_ai_silently(tmp_path):
    from e2e_control import ai_settings

    clock = Clock()
    control = make_control(tmp_path, clock)
    gate = control.ai_gate()
    provider = Provider()
    worker = worker_for(ai_settings(tmp_path), provider, clock, gate)
    control.close()
    try:
        assert gate.available() is False
        assert admit(worker, 1) is False
        assert asyncio.run(worker.drain(now=clock.now)) == ()
        assert provider.calls == 0, "no coordinator means no provider traffic"
    finally:
        control.close()


def test_provider_timeout_releases_the_single_slot(tmp_path):
    from e2e_control import ai_settings

    clock = Clock()
    control = make_control(tmp_path, clock)

    class Slow:
        async def suggest(self, _tokens):
            await asyncio.sleep(1.0)
            return TOKENS

    try:
        gate = control.ai_gate()
        worker = alias_module().create_worker(
            ai_settings(tmp_path), provider=Slow(), clock=clock, timeout=0.01, gate=gate)
        assert admit(worker, 1) is True
        assert asyncio.run(worker.drain(now=clock.now)) == ()
        assert gate.stats()["in_flight"] == 0, "a timed-out call must release the slot"
        assert gate.stats()["window"] >= 1
    finally:
        control.close()


def test_r3_provider_failure_cools_all_workers(tmp_path):
    from e2e_control import ai_settings

    clock = Clock()
    control = make_control(tmp_path, clock)
    try:
        gate = control.ai_gate()
        failing, healthy = Provider(error=RuntimeError()), Provider()
        first = worker_for(ai_settings(tmp_path), failing, clock, gate)
        second = worker_for(ai_settings(tmp_path), healthy, clock, gate)
        assert admit(first, 1) and admit(second, 2)
        assert asyncio.run(first.drain()) == () and failing.calls == 1
        accepted = admit(second, 3)
        asyncio.run(second.drain())
        assert healthy.calls == 0
        assert not accepted and gate.stats()["in_flight"] == 0
        assert gate.stats()["cooldown_ms"] == 60000
        clock.advance(60)
        assert gate.available()
    finally:
        control.close()
