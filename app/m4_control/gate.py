"""控制面本地 AI 请求准入闸门（有界 FIFO + 滑动窗口限流 + 跨重启冷却）。

磁盘只记录尝试时间戳、内核 boot_id 和上次优雅退出标记，绝不持久化任何词条；
遇到异常崩溃、宿主机重启或单调时钟倒退，立即强制 60 秒冷却并清空旧窗口记录。
"""

import os
import sqlite3
import threading
from collections import deque
from pathlib import Path

AI_QUEUE_CAPACITY = 16
AI_WINDOW_LIMIT = 10
AI_WINDOW_SECONDS = AI_COOLDOWN_S = 60.0


class AiGate:
    def __init__(self, db, clock, *, restarting=False):
        self.db, self.clock = db, clock
        self.lock = threading.RLock()
        self.pid = os.getpid()
        self.queue = deque()
        self.denied = 0
        self.busy = self.closed = False
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        self.last = clock()
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS attempts(t REAL NOT NULL)")
            db.execute(
                "CREATE TABLE IF NOT EXISTS timer(boot TEXT, last REAL, until REAL, clean INTEGER)"
            )
            row = db.execute("SELECT * FROM timer").fetchone()
            self.until = self.last + AI_COOLDOWN_S if restarting else 0
            if row:
                if not row[3] or row[0] != boot or self.last < row[1]:
                    self.until = self.last + AI_COOLDOWN_S
                    db.execute("DELETE FROM attempts")
                else:
                    self.until = row[2]
            db.execute("DELETE FROM timer")
            db.execute("INSERT INTO timer VALUES (?,?,?,0)", (boot, self.last, self.until))

    def _now(self):
        now = self.clock()
        if now < self.last:
            self.until = now + AI_COOLDOWN_S
            self.queue.clear()
            # 时钟回拨时旧时间戳已不可信，整段冷却覆盖原窗口并清空尝试表
            with self.db:
                self.db.execute("DELETE FROM attempts")
        self.last = now
        return now

    def cooling(self):
        with self.lock:
            return self._now() < self.until

    def available(self):
        return os.getpid() == self.pid and not self.closed and not self.cooling()

    def admit(self, worker, event, expires):
        with self.lock:
            if not self.available() or len(self.queue) >= AI_QUEUE_CAPACITY:
                self.denied += 1
                return False
            self.queue.append((worker, event, expires))
            return True

    def take(self):
        with self.lock:
            if not self.available() or self.busy:
                return None
            while self.queue:
                worker, _event, expires = self.queue[0]
                now = self._now()
                if now < self.until:
                    return None
                if (
                    worker._closed
                    or worker.circuit_open
                    or (expires is not None and expires <= now)
                ):
                    self.queue.popleft()
                    continue
                if worker.paused():
                    return None
                try:
                    with self.db:
                        self.db.execute(
                            "DELETE FROM attempts WHERE t<=?", (now - AI_WINDOW_SECONDS,)
                        )
                        if (
                            self.db.execute("SELECT count(*) FROM attempts").fetchone()[0]
                            >= AI_WINDOW_LIMIT
                        ):
                            return None
                        self.db.execute("INSERT INTO attempts VALUES (?)", (now,))
                except sqlite3.Error:
                    self.denied += 1
                    return None
                self.busy = True
                return self.queue.popleft()
            return None

    def finish(self, *, failed=False):
        with self.lock:
            if failed:
                self.until = self._now() + AI_COOLDOWN_S
            self.busy = False

    def stats(self):
        with self.lock:
            now = self._now()
            count = (
                0
                if self.closed
                else self.db.execute(
                    "SELECT count(*) FROM attempts WHERE t>?", (now - AI_WINDOW_SECONDS,)
                ).fetchone()[0]
            )
            return {
                "queued": len(self.queue),
                "in_flight": int(self.busy),
                "window": count,
                "cooldown_ms": max(0, int((self.until - now) * 1000)),
                "denied": self.denied,
            }

    def close(self, clean):
        with self.lock:
            self.closed = True
            self.queue.clear()
            with self.db:
                self.db.execute(
                    "UPDATE timer SET last=?,until=?,clean=?",
                    (self._now(), self.until, clean and not self.busy),
                )
