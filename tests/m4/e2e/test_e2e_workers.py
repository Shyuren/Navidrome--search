"""Locked T-18 E2E: one coordinator, 4/8 workers, epoch broadcasts and locks.

Frozen ``app.m4_control`` surface (the module does not exist yet, so every test
imports it from inside its body)::

    Control(state_dir, *, config_path=None, clock=time.monotonic,
            rollback_ready=False)
    Control.epoch -> int                    # persistent routing epoch
    Control.backend -> "sqlite" | "tantivy_sidecar"
    Control.enhancement -> bool
    Control.snapshot() -> {epoch, backend, generation, watermark, lag_ms, healthy}
    Control.join(worker_id, *, auto_ack=True) -> Worker
    Control.tick() -> broadcast dict | None     # at most one per 500 ms
    Control.switch(backend, *, reason="manual", wait=2.0) -> dict
    Control.reload_config() -> dict              # SIGHUP re-reads config_path
    Control.install_signal_handlers() -> None
    Control.lease_count() -> int
    Control.write_lock(*, wait=True) -> context manager (exclusive)
    Control.close() -> None
    Worker.epoch / backend / generation / watermark / lag_ms / healthy
    Worker.snapshot() -> the last broadcast (exactly the six frozen keys)
    Worker.ready() -> bool                  # age <= 2 s and epoch == coordinator
    Worker.ack(epoch=None) -> bool
    Worker.commit(*, wait=True) -> context manager (shared)
    Worker.lease(gen=None) -> Lease         # .active, .rev, .seq, .release()
    Worker.cancel() -> int                  # cancelled in-flight leases
    Worker.close() -> None
    Lease.release() -> None                 # idempotent

Broadcast scalars follow the v1 contract: ``epoch``/``watermark``/``lag_ms``
are non-negative integers ``u``; ``generation`` is a string id or null.
"""

import signal
import threading

import pytest
from e2e_control import BROADCAST_KEYS, Clock, control_module, snapshot_types, write_config


def make_control(tmp_path, clock=None, backend="tantivy_sidecar", **kwargs):
    module = control_module()
    config = write_config(tmp_path / "search.env", backend)
    kwargs.setdefault("rollback_ready", True)
    return module.Control(tmp_path / "state", config_path=config,
                          clock=clock or Clock(), **kwargs)


def test_broadcast_cadence_and_frozen_shape(tmp_path):
    clock = Clock()
    control = make_control(tmp_path, clock)
    try:
        worker = control.join("w1")
        snapshot_types(worker.snapshot(), control)
        clock.advance(0.5)
        first = control.tick()
        assert first is not None and set(first) == BROADCAST_KEYS
        snapshot_types(first, control)
        clock.advance(0.49)
        assert control.tick() is None, "broadcasts are rate-limited to 500 ms"
        clock.advance(0.01)
        second = control.tick()
        assert second is not None and second["epoch"] == first["epoch"]
        assert worker.snapshot() == second
        assert worker.generation == second["generation"]
        assert worker.watermark == second["watermark"]
        assert worker.lag_ms == second["lag_ms"]
        assert worker.healthy == second["healthy"]
    finally:
        control.close()


def test_ready_revokes_after_two_seconds_without_a_broadcast(tmp_path):
    clock = Clock()
    control = make_control(tmp_path, clock)
    try:
        worker = control.join("w1")
        clock.advance(0.5)
        control.tick()
        assert worker.ready() is True
        clock.advance(2.0)
        assert worker.ready() is True, "exactly 2 s is still inside the lease"
        clock.advance(0.01)
        assert worker.ready() is False, "more than 2 s without a broadcast revokes ready"
        control.tick()
        assert worker.ready() is True
        worker.close()
        assert worker.closed and worker.ready() is False
    finally:
        control.close()


def test_exclusive_write_lock_excludes_shared_commits(tmp_path):
    module = control_module()
    control = make_control(tmp_path)
    try:
        first = control.join("w1")
        second = control.join("w2")
        with first.commit(), second.commit():
            pass
        with (control.write_lock(wait=False),
              pytest.raises(module.ControlUnavailable),
              first.commit(wait=False)):
            pytest.fail("a shared commit cannot enter beside the exclusive writer")
        with (second.commit(),
              pytest.raises(module.ControlUnavailable),
              control.write_lock(wait=False)):
            pytest.fail("an exclusive writer cannot enter beside a shared commit")
        with second.commit():
            pass
    finally:
        control.close()


def test_switch_bumps_epoch_rejects_stale_commits_and_acks_workers(tmp_path):
    module = control_module()
    clock = Clock()
    control = make_control(tmp_path, clock)
    try:
        fast = control.join("w1")
        slow = control.join("slow", auto_ack=False)
        clock.advance(0.5)
        control.tick()
        previous = control.epoch
        result = control.switch("sqlite", wait=0.2)

        assert result["switched"] is True
        assert result["from"] == previous and result["to"] == control.epoch == previous + 1
        assert result["backend"] == "sqlite" and control.backend == "sqlite"
        assert "w1" in result["acked"] and "slow" in result["isolated"]
        assert result["elapsed_ms"] < 3000
        assert fast.epoch == control.epoch and fast.backend == "sqlite"
        assert slow.epoch == previous and slow.ready() is False
        with pytest.raises(module.EpochConflict), slow.commit():
            pytest.fail("a worker on the retired epoch must not commit")

        assert slow.ack() is True
        assert slow.epoch == control.epoch and slow.ready() is True
        with slow.commit():
            pass
    finally:
        control.close()


def test_unacked_worker_is_isolated_within_the_ack_budget(tmp_path):
    clock = Clock()
    control = make_control(tmp_path, clock)
    try:
        control.join("fast")
        control.join("mute", auto_ack=False)
        clock.advance(0.5)
        control.tick()
        result = control.switch("sqlite")
        assert result["switched"] is True
        assert result["isolated"] == ["mute"]
        assert result["acked"] == ["fast"]
        assert result["elapsed_ms"] <= 3000, "switching must finish inside 3 s"
    finally:
        control.close()


def test_disconnect_cancels_in_flight_leases_without_leaking(tmp_path):
    control = make_control(tmp_path)
    try:
        worker = control.join("w1")
        leases = [worker.lease(gen="gen1") for _ in range(3)]
        assert control.lease_count() == 3
        assert all(lease.active for lease in leases)
        assert worker.cancel() == 3
        assert control.lease_count() == 0
        assert not any(lease.active for lease in leases)
        worker.close()
        assert worker.closed and control.lease_count() == 0
        with pytest.raises(control_module().ControlUnavailable):
            worker.lease(gen="gen1")
    finally:
        control.close()


def test_eight_workers_converge_on_one_epoch_under_commit_contention(tmp_path):
    control = make_control(tmp_path)
    try:
        workers = [control.join(f"w{index}") for index in range(8)]
        control.tick()
        errors = []

        def hammer(worker):
            try:
                for _ in range(20):
                    with worker.commit():
                        assert worker.ready() and worker.epoch == control.epoch
            except BaseException as exc:  # noqa: BLE001 - surfaced below
                errors.append(exc)

        threads = [threading.Thread(target=hammer, args=(worker,)) for worker in workers]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=20)
        assert not errors, errors
        epochs = {worker.epoch for worker in workers}
        assert epochs == {control.epoch}
        assert all(worker.snapshot()["epoch"] == control.epoch for worker in workers)
    finally:
        control.close()


def test_reload_config_atomically_switches_backend(tmp_path):
    control = make_control(tmp_path, backend="tantivy_sidecar")
    try:
        worker = control.join("w1")
        assert worker.backend == "tantivy_sidecar"
        write_config(tmp_path / "search.env", "sqlite")
        result = control.reload_config()
        assert result["switched"] is True and result["backend"] == "sqlite"
        assert control.backend == "sqlite"
        control.tick()
        assert worker.backend == "sqlite" and worker.ready() is True
    finally:
        control.close()


def test_sighup_handler_reloads_the_controlled_config(tmp_path):
    control = make_control(tmp_path, backend="tantivy_sidecar")
    previous = signal.getsignal(signal.SIGHUP)
    try:
        control.install_signal_handlers()
        handler = signal.getsignal(signal.SIGHUP)
        assert callable(handler), "SIGHUP must be bound to the coordinator reload"
        write_config(tmp_path / "search.env", "sqlite")
        handler(signal.SIGHUP, None)
        assert control.backend == "sqlite"
    finally:
        signal.signal(signal.SIGHUP, previous)
        control.close()


def _watch_server(tmp_path, control, monkeypatch):
    import os
    from types import SimpleNamespace

    from app.m4_control.ipc import Server

    path = tmp_path / "control.sock"
    monkeypatch.setenv("M4_CONTROL_SOCKET", str(path))
    monkeypatch.setenv("M4_CONTROL_UID", str(os.getuid()))
    catalog = SimpleNamespace(deletion_epoch=0, validate=lambda *_: None)
    server = Server(path, control, catalog, os.getuid())
    threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
    return server


def test_r3_watch_reconnect_cannot_renew_stale_health(tmp_path, sidecar, monkeypatch):
    import time

    from e2e_support import build_generation, doc, readyz

    from app.m4_control.ipc import Client, request

    build_generation(sidecar, [doc("song", "s1")])

    def observe(_backend):
        state = readyz(sidecar)
        assert state["ready"]
        return state["gen"], 1, state["seq"], state["lag_ms"]

    def packets(previous):
        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline:
            pairs = [client.current for client in clients]
            if all(pair and pair[1]["name"] not in previous for pair in pairs):
                return [pair[1] for pair in pairs]
            time.sleep(0.01)
        pytest.fail("four confirmed watches expected")

    def commit(packet):
        return request("commit", name=packet["name"], epoch=packet["state"]["epoch"],
                       stamp=packet["stamp"])

    control = make_control(tmp_path, time.monotonic, observe=observe)
    server = _watch_server(tmp_path, control, monkeypatch)
    clients = [Client() for _ in range(4)]
    try:
        for client in clients:
            client.thread.start()
        initial = packets(set())
        assert all(client.ready() for client in clients)
        with commit(initial[0]) as response:
            assert response["valid"]
        sidecar.kill()
        time.sleep(2.2)
        renewed = packets({packet["name"] for packet in initial})
        assert all(client.ready() is None for client in clients)
        assert not control.snapshot()["healthy"]
        for packet in renewed:
            with pytest.raises(control_module().ControlUnavailable), commit(packet):
                pytest.fail("expired watch committed")
        sidecar.restart()
        assert control.tick()["healthy"]
        deadline = time.monotonic() + 1
        while not all(client.ready() for client in clients) and time.monotonic() < deadline:
            time.sleep(0.01)
        assert all(client.ready() for client in clients)
        with commit(clients[0].ready()) as response:
            assert response["valid"]
    finally:
        for client in clients:
            client.stop.set()
        server.shutdown()
        server.server_close()
        control.close()
        for client in clients:
            client.close()


def test_r3_delayed_ack_does_not_block_next_epoch(tmp_path, monkeypatch):
    import socket
    import time
    from concurrent.futures import ThreadPoolExecutor

    from app.m4_control.ipc import send, unpack

    control = make_control(tmp_path, time.monotonic)
    server = _watch_server(tmp_path, control, monkeypatch)
    try:
        with (ThreadPoolExecutor(1) as pool, socket.socket(socket.AF_UNIX) as sock,
              sock.makefile("rb") as stream):
            sock.settimeout(3)
            sock.connect(server.server_address)
            send(sock, op="watch")
            old = unpack(stream)
            epoch = old["state"]["epoch"]
            start = time.monotonic()
            future = pool.submit(control.switch, "sqlite")
            with control.cv:
                assert control.cv.wait_for(lambda: control.epoch != epoch, timeout=1)
            send(sock, ack=epoch)
            assert not unpack(stream)["confirmed"]
            new = unpack(stream)
            assert new["state"]["epoch"] == epoch + 1
            send(sock, ack=epoch + 1)
            assert unpack(stream)["confirmed"]
            assert time.monotonic() - start < 0.5
            result = future.result(timeout=1)
            assert result["acked"] == [old["name"]] and not result["isolated"]
            control.join("mute", auto_ack=False)
            future = pool.submit(control.switch, "tantivy_sidecar", wait=0.25)
            send(sock, ack=unpack(stream)["state"]["epoch"])
            assert unpack(stream)["confirmed"]
            result = future.result(timeout=1)
            assert result["acked"] == [old["name"]] and result["isolated"] == ["mute"]
    finally:
        server.shutdown()
        server.server_close()
        control.close()


def test_r4_default_switch_keeps_healthy_watches_ready(tmp_path, monkeypatch):
    import socket
    import time
    from concurrent.futures import ThreadPoolExecutor

    from app.m4_control import ipc

    control = make_control(tmp_path, time.monotonic)
    server = _watch_server(tmp_path, control, monkeypatch)
    clients = [ipc.Client() for _ in range(3)]
    epoch = control.epoch + 1
    unpack = ipc.unpack
    local = threading.local()
    replies = {}

    def record(stream):
        packet = unpack(stream)
        if "state" in packet:
            local.watch = packet
        elif "confirmed" in packet and local.watch["state"]["epoch"] == epoch:
            replies.setdefault(local.watch["name"], (
                round((time.monotonic() - start) * 1000, 2), packet["confirmed"],
                packet["refreshed"],
            ))
        return packet

    monkeypatch.setattr(ipc, "unpack", record)
    try:
        for client in clients:
            client.thread.start()
        deadline = time.monotonic() + 1
        while not all(c.ready() for c in clients):
            assert time.monotonic() < deadline
            time.sleep(0.005)
        names = {c.ready()["name"] for c in clients}
        with (ThreadPoolExecutor(1) as pool, socket.socket(socket.AF_UNIX) as mute,
              mute.makefile("rb") as stream):
            mute.settimeout(3)
            mute.connect(server.server_address)
            ipc.send(mute, op="watch")
            old = unpack(stream)
            ipc.send(mute, ack=old["state"]["epoch"])
            assert unpack(stream)["confirmed"]
            start = time.monotonic()
            future = pool.submit(control.switch, "sqlite")
            assert unpack(stream)["state"]["epoch"] == epoch
            with control.cv:
                assert control.cv.wait_for(
                    lambda: all(control.workers[n].epoch == epoch for n in names), timeout=1
                )
                registered = (time.monotonic() - start) * 1000
            while not names.issubset(replies) and time.monotonic() - start < 3:
                time.sleep(0.005)
            print(f"registered_ms={registered:.2f} first_replies={list(replies.values())}")
            assert replies.keys() == names
            assert all(ms < 500 and confirmed is True for ms, confirmed, _ in replies.values())
            while not all(c.ready() for c in clients):
                assert time.monotonic() - start < 0.5
                time.sleep(0.005)
            while True:
                for client in clients:
                    packet = client.ready()
                    assert packet and packet["state"]["epoch"] == epoch
                    assert packet["name"] in names and packet["state"]["healthy"]
                if future.done():
                    break
                if time.monotonic() - start < 1.9:
                    assert not control.workers[old["name"]].isolated
                time.sleep(0.01)
            result = future.result()
            print(f"switch_ms={result['elapsed_ms']}")
            assert 2000 <= result["elapsed_ms"] <= 3000
            assert result["isolated"] == [old["name"]] and set(result["acked"]) == names
            assert all(c.current[0] > replies[c.ready()["name"]][2] for c in clients)
            assert all(control.workers[n].ready() for n in names)
    finally:
        for client in clients:
            client.stop.set()
        server.shutdown()
        server.server_close()
        control.close()
        for client in clients:
            client.close()
