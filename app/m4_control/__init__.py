"""每个状态目录唯一的持久化路由权威（Control）与共享提交围栏。

通过排他目录锁确保单进程独占 control.db，维护单调递增的路由 epoch，并通过 commit.lock
（读共享、切换排他）把后端切换与 Edge 响应提交隔离开；回切 SQLite 前必须核验 rollback 证据。
"""

import fcntl
import os
import signal
import sqlite3
import threading
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

from app.m4_sync.wal import DeletionKeeper
from app.m4_sync.wal import KeeperUnavailable as DeletionUnavailable

from .gate import AI_COOLDOWN_S, AI_QUEUE_CAPACITY, AI_WINDOW_LIMIT, AI_WINDOW_SECONDS, AiGate

__all__ = [
    "ACK_TIMEOUT_S",
    "AI_COOLDOWN_S",
    "AI_QUEUE_CAPACITY",
    "AI_WINDOW_LIMIT",
    "AI_WINDOW_SECONDS",
    "BROADCAST_INTERVAL_S",
    "READY_STALE_S",
    "SWITCH_BUDGET_S",
    "AiGate",
    "Control",
    "ControlUnavailable",
    "DeletionUnavailable",
    "Deletions",
    "EpochConflict",
    "Lease",
    "Worker",
]
BROADCAST_INTERVAL_S = 0.5
READY_STALE_S = ACK_TIMEOUT_S = 2.0
SWITCH_BUDGET_S = 3.0
BACKENDS = ("sqlite", "tantivy_sidecar")


class ControlUnavailable(RuntimeError):
    pass


class EpochConflict(ControlUnavailable):
    pass


class Deletions:
    def __init__(self, directory, *, connect=sqlite3.connect, epoch=0, **options):
        self.keeper = DeletionKeeper(directory, connect=connect, **options)
        self.epoch = epoch

    def check(self, refs, *, expected_epoch=None):
        if expected_epoch is not None and (
            type(expected_epoch) is not int or expected_epoch != self.epoch
        ):
            raise DeletionUnavailable("epoch")
        return self.keeper.check(refs, self.epoch)["valid"]

    def close(self):
        self.keeper.close()


class Lease:
    def __init__(self, worker, gen):
        self.worker = worker
        self.gen = gen
        self.rev = worker.control.revision
        self.seq = worker.watermark
        self.active = True

    def release(self):
        with self.worker.control.cv:
            self.active = False
            self.worker.leases.discard(self)


class Worker:
    """在控制面注册的单个 Edge 工作进程视图，跟踪其已确认的 epoch、隔离状态与读租约。"""
    def __init__(self, control, name, auto_ack):
        self.control, self.name, self.auto_ack = control, name, auto_ack
        self.closed = self.isolated = False
        self.leases = set()
        self.receive(control.snapshot())

    def receive(self, state):
        self.state = state.copy()
        self.received = self.control.refreshed

    def __getattr__(self, key):
        if key in self.state:
            return self.state[key]
        raise AttributeError(key)

    def snapshot(self):
        with self.control.cv:
            return dict(self.state, healthy=self.ready())

    def ready(self):
        with self.control.cv:
            return (
                not self.closed
                and not self.isolated
                and self.control.live()
                and self.healthy
                and self.control.healthy
                and self.epoch == self.control.epoch
                and 0 <= self.control.clock() - self.received <= READY_STALE_S
            )

    def ack(self, epoch=None):
        with self.control.cv:
            if self.closed or (
                epoch is not None and (type(epoch) is not int or epoch != self.control.epoch)
            ):
                return False
            self.isolated = False
            self.receive(self.control.snapshot())
            self.control.cv.notify_all()
            return True

    @contextmanager
    def commit(self, *, wait=True, epoch=None):
        """以共享锁进入提交围栏，并确认当前仍处于预期 epoch 且 worker 未过期或被隔离。"""
        expected = self.epoch if epoch is None else epoch
        with self.control.fence(fcntl.LOCK_SH, wait):
            if type(expected) is not int or expected != self.control.epoch:
                raise EpochConflict
            if not self.ready():
                raise ControlUnavailable
            yield

    def lease(self, gen=None):
        with self.control.cv:
            if not self.ready() or (self.generation and gen and gen != self.generation):
                raise ControlUnavailable
            lease = Lease(self, gen or self.generation)
            self.leases.add(lease)
            return lease

    def cancel(self):
        with self.control.cv:
            count = len(self.leases)
            for lease in tuple(self.leases):
                lease.release()
            return count

    def close(self):
        with self.control.cv:
            self.closed = True
            self.cancel()
            if self.control.workers.get(self.name) is self:
                del self.control.workers[self.name]
            self.control.cv.notify_all()


class Control:
    """M4 控制面核心状态机：管理后端路由切换、周期健康广播与 worker 确认/隔离。"""
    def __init__(
        self,
        state_dir,
        *,
        config_path=None,
        clock=time.monotonic,
        rollback_ready=False,
        observe=None,
        deletions=None,
    ):
        self.root = Path(state_dir).absolute()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.root.resolve() != self.root:
            raise ControlUnavailable
        self.pid = os.getpid()
        self.cv = threading.Condition()
        self.switching = threading.Lock()
        self.workers = {}
        self.clock = clock
        self.config = Path(config_path) if config_path else None
        self.rollback_ready = rollback_ready
        self.observe = observe
        self.deleted = deletions if deletions is not None else Deletions(self.root)
        self.closed = self.healthy = False
        self.generation = None
        self.watermark = self.revision = self.lag_ms = 0
        self.last = clock()
        self.refreshed = self.last
        self.owner = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(self.owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.write_lock():
                path = self.root / "control.db"
                marker = self.root / ".initialized"
                if path.is_symlink() or (marker.exists() and not path.is_file()):
                    raise ControlUnavailable
                self.db = sqlite3.connect(path, check_same_thread=False)
                self.db.execute("PRAGMA synchronous=FULL")
                self.db.execute(
                    "CREATE TABLE IF NOT EXISTS routing(id INTEGER PRIMARY KEY,epoch INTEGER,backend TEXT,blocked INTEGER)"
                )
                row = self.db.execute(
                    "SELECT epoch,backend,blocked FROM routing WHERE id=1"
                ).fetchone()
                if not row and marker.exists():
                    raise ControlUnavailable
                self.epoch, previous, self.blocked = row or (0, "sqlite", False)
                self.backend = self.read_config() if self.config else previous
                if row and previous != self.backend:
                    if self.backend == "sqlite" and not self.proven():
                        self.backend = previous
                        self.blocked = True
                    else:
                        self.blocked = False
                self.persist(self.backend, self.blocked)
                marker.touch(exist_ok=True)
                self.gate = AiGate(self.db, clock, restarting=bool(row))
                self.refresh()
        except BaseException as exc:
            if hasattr(self, "db"):
                self.db.close()
            os.close(self.owner)
            if isinstance(exc, (OSError, sqlite3.Error)):
                raise ControlUnavailable from exc
            raise

    @property
    def enhancement(self):
        return self.backend != "sqlite" and self.healthy

    def live(self):
        return not self.closed and os.getpid() == self.pid

    def proven(self):
        return (
            self.rollback_ready() if callable(self.rollback_ready) else self.rollback_ready
        ) is True

    def read_config(self):
        try:
            if not self.config or self.config.is_symlink():
                raise ControlUnavailable
            values = [
                line.split("=", 1)[1].strip()
                for line in self.config.read_text().splitlines()
                if line.startswith("SEARCH_BACKEND=")
            ]
            if len(values) != 1 or values[0] not in BACKENDS:
                raise ControlUnavailable
            return values[0]
        except (OSError, UnicodeError) as exc:
            raise ControlUnavailable from exc

    def persist(self, backend, blocked=False, advance=True):
        epoch = self.epoch + int(advance)
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO routing VALUES(1,?,?,?)", (epoch, backend, blocked)
            )
        self.epoch, self.backend, self.blocked = epoch, backend, blocked

    @contextmanager
    def fence(self, mode, wait):
        if not self.live():
            raise ControlUnavailable
        fd = os.open(self.root / "commit.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            try:
                fcntl.flock(fd, mode if wait else mode | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ControlUnavailable from exc
            if not self.live():
                raise ControlUnavailable
            yield
        finally:
            os.close(fd)

    def write_lock(self, *, wait=True):
        return self.fence(fcntl.LOCK_EX, wait)

    def ai_gate(self):
        return self.gate

    def deletions(self):
        return self.deleted

    def refresh(self):
        self.healthy = False
        if self.blocked or not self.live():
            return
        if self.observe:
            try:
                self.generation, self.revision, self.watermark, self.lag_ms = self.observe(
                    self.backend
                )
            except (RuntimeError, ValueError, OSError, sqlite3.Error):
                return
        self.refreshed = self.clock()
        self.healthy = True

    def snapshot(self):
        with self.cv:
            return {
                "epoch": self.epoch,
                "backend": self.backend,
                "generation": self.generation,
                "watermark": self.watermark,
                "lag_ms": self.lag_ms,
                "healthy": (self.healthy and self.live()
                            and 0 <= self.clock() - self.refreshed <= READY_STALE_S),
            }

    def join(self, worker_id, *, auto_ack=True):
        with self.cv:
            if not self.live() or worker_id in self.workers or len(self.workers) >= 8:
                raise ControlUnavailable
            worker = Worker(self, worker_id, auto_ack)
            self.workers[worker_id] = worker
            return worker

    def lease_count(self):
        with self.cv:
            return sum(len(w.leases) for w in self.workers.values())

    def tick(self):
        with self.cv:
            if self.clock() - self.last < BROADCAST_INTERVAL_S or not self.live():
                return None
            self.last = self.clock()
            self.refresh()
            state = self.snapshot()
            for worker in self.workers.values():
                if not worker.isolated and worker.epoch == self.epoch:
                    worker.receive(state)
            self.cv.notify_all()
            return state

    @contextmanager
    def switch_lock(self, start):
        # 切换路由走信号路径，绝不能无限死等慢写者或卡死的提交锁；超过预算即自锁 blocked=True
        with ExitStack() as locks:
            if not self.switching.acquire(blocking=False):
                raise ControlUnavailable
            locks.callback(self.switching.release)
            publication = locks.enter_context(ExitStack())
            while True:
                try:
                    publication.enter_context(self.write_lock(wait=False))
                    break
                except ControlUnavailable:
                    if (
                        not self.live()
                        or time.monotonic() - start >= SWITCH_BUDGET_S - ACK_TIMEOUT_S - 0.1
                    ):
                        self.healthy = False
                        self.blocked = True
                        raise
                    time.sleep(0.005)
            yield publication

    def switch(self, backend, *, reason="manual", wait=ACK_TIMEOUT_S):
        """推进 epoch 并切换活动后端；回切 sqlite 前若未通过 proven() 校验则拒绝并置 blocked。"""
        if backend not in BACKENDS:
            raise ControlUnavailable
        start = time.monotonic()
        with self.switch_lock(start) as publication, self.cv:
            previous = self.epoch
            if backend == self.backend and not self.blocked:
                return {"switched": False, "reason": "unchanged", "backend": backend}
            refused = backend == "sqlite" and not self.proven()
            with self.gate.lock:
                self.persist(self.backend if refused else backend, refused, not refused)
            self.generation = None
            self.watermark = self.lag_ms = self.revision = 0
            self.refresh()
            live = [w for w in self.workers.values() if not w.isolated]
            for w in live:
                w.cancel()
                if w.auto_ack or refused:
                    w.ack()
            self.last = self.clock()
            self.cv.notify_all()
            if refused:
                return {"switched": False, "reason": "rollback_not_ready", "backend": self.backend}
            # 新 epoch 已落盘且旧租约全部取消；放开排他提交锁让新请求可拿共享锁，切换本身仍由 switching 串行
            publication.close()
            deadline = min(start + SWITCH_BUDGET_S, time.monotonic() + min(wait, ACK_TIMEOUT_S))
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                # owner 主循环此时阻塞在 reload_config 上，等待 worker ACK 期间顺手驱动周期健康刷新
                if self.cv.wait_for(
                    lambda: all(w.closed or w.epoch == self.epoch for w in live),
                    timeout=min(remaining, BROADCAST_INTERVAL_S),
                ):
                    break
                if time.monotonic() < deadline:
                    self.tick()
            acked, isolated = [], []
            for w in live:
                if not w.closed:
                    w.isolated = w.epoch != self.epoch
                    (isolated if w.isolated else acked).append(w.name)
            return {
                "switched": self.healthy,
                "from": previous,
                "to": self.epoch,
                "backend": backend,
                "acked": acked,
                "isolated": isolated,
                "reason": reason,
                "elapsed_ms": int((time.monotonic() - start) * 1000),
            }

    def reload_config(self):
        return self.switch(self.read_config(), reason="reload")

    def install_signal_handlers(self):
        signal.signal(signal.SIGHUP, lambda *_: self.reload_config())

    def close(self, *, clean=True):
        with self.cv:
            if not self.live():
                return
            self.closed = True
            for w in list(self.workers.values()):
                w.close()
            try:
                self.gate.close(clean)
            finally:
                self.deleted.close()
                self.db.close()
                os.close(self.owner)
