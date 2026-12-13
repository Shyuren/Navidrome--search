"""Locked T-18 E2E: no-Rust hot rollback back to SQLite in at most 3 s.

Frozen sequence: with ``rollback_ready=True`` the coordinator kills the real
Rust sidecar, the controlled config file is atomically replaced with
``SEARCH_BACKEND=sqlite``, SIGHUP re-reads it, the exclusive lock advances the
epoch, old-epoch commits are refused, every live worker is broadcast + awaited
and one that does not ACK within 2 s is isolated.  The signal-to-serving budget
is 3 s and SQLite search must keep answering with no Rust process at all.

With ``rollback_ready=False`` the same SIGHUP must never claim an instant cut:
only the enhancement is closed, with no epoch bump and no readiness claim.
"""

import asyncio
import signal
import time

import httpx
import pytest
from e2e_control import Clock, control_module, edge_fixtures, write_config
from e2e_support import Sidecar, build_generation, doc, require_sidecar


def test_hot_rollback_after_sidecar_kill_finishes_within_three_seconds(tmp_path):
    module = control_module()
    edge_world = edge_fixtures()
    process = Sidecar(require_sidecar(), tmp_path / "sidecar").start()
    config = write_config(tmp_path / "search.env", "tantivy_sidecar")
    control = module.Control(tmp_path / "state", config_path=config, rollback_ready=True)
    previous = signal.getsignal(signal.SIGHUP)
    try:
        build_generation(process, [doc("song", "s1", name="晴天")], counts=(1, 0, 0))
        fast = control.join("w1")
        control.join("w2")
        mute = control.join("mute", auto_ack=False)
        control.tick()
        assert control.backend == "tantivy_sidecar" and fast.backend == "tantivy_sidecar"
        old_epoch = control.epoch

        process.kill()
        assert process.proc.poll() is not None
        control.install_signal_handlers()
        handler = signal.getsignal(signal.SIGHUP)
        assert callable(handler), "SIGHUP must be bound to the coordinator reload"
        write_config(config, "sqlite")

        started = time.monotonic()
        handler(signal.SIGHUP, None)
        elapsed = time.monotonic() - started

        assert elapsed <= 3.0, f"rollback took {elapsed:.3f}s"
        assert control.backend == "sqlite"
        assert control.epoch == old_epoch + 1
        assert fast.backend == "sqlite" and fast.epoch == control.epoch
        assert mute.epoch == old_epoch
        with pytest.raises(module.EpochConflict), mute.commit():
            pytest.fail("the retired epoch must not commit after the cut")
        assert control.enhancement is False
    finally:
        signal.signal(signal.SIGHUP, previous)
        control.close()
        process.close()

    # No Rust process exists now: the default SQLite backend still serves.
    world = edge_world.World(allowed=(1,))
    upstream = edge_world.Upstream(world)
    settings = edge_world.make_settings(tmp_path, process, search_backend="sqlite")
    from app.proxy import create_app

    app = create_app(settings, transport=httpx.MockTransport(upstream))
    app.state.m3_managed = True
    app.state.m3_epoch = 1

    async def exercise():
        async with app.router.lifespan_context(app), httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url="http://proxy") as client:
            health = await client.get("/healthz")
            assert health.status_code == 200
            native = await client.get("/api/song", params={"title": "晴天"})
            assert native.status_code == 200
            assert [row["id"] for row in native.json()] == ["baseline-song"]

    asyncio.run(exercise())


def test_reload_without_a_config_file_is_refused(tmp_path):
    module = control_module()
    config = write_config(tmp_path / "search.env", "tantivy_sidecar")
    control = module.Control(tmp_path / "state", config_path=config, clock=Clock(),
                             rollback_ready=True)
    try:
        assert control.backend == "tantivy_sidecar"
        config.unlink()
        with pytest.raises(module.ControlUnavailable):
            control.reload_config()
        assert control.backend == "tantivy_sidecar"
    finally:
        control.close()


def test_rollback_without_proof_never_bumps_the_epoch(tmp_path):
    module = control_module()
    config = write_config(tmp_path / "search.env", "tantivy_sidecar")
    control = module.Control(tmp_path / "state", config_path=config, clock=Clock(),
                             rollback_ready=False)
    try:
        worker = control.join("w1")
        control.tick()
        baseline = control.epoch
        write_config(config, "sqlite")
        result = control.reload_config()
        assert result["switched"] is False and result["reason"] == "rollback_not_ready"
        assert control.epoch == baseline
        assert control.backend == "tantivy_sidecar"
        assert control.enhancement is False
        assert worker.backend == "tantivy_sidecar"
    finally:
        control.close()


def test_reload_applies_the_file_to_live_workers(tmp_path):
    """The atomically replaced file, not a parent-process environment, wins."""
    module = control_module()
    config = write_config(tmp_path / "search.env", "tantivy_sidecar")
    control = module.Control(tmp_path / "state", config_path=config, clock=Clock(),
                             rollback_ready=True)
    try:
        worker = control.join("w1")
        control.tick()
        assert worker.backend == "tantivy_sidecar"
        write_config(config, "sqlite")
        result = control.reload_config()
        assert result["switched"] is True
        control.tick()
        assert worker.backend == "sqlite" and worker.ready() is True
    finally:
        control.close()
