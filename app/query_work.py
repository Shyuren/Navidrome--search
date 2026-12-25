"""查询增强链路的时间预算与线程池取消协调。

把同步 SQLite 查询放进线程池运行，同时用 ContextVar 向下透传截止时间与取消事件；
即使外层请求超时先返回原始结果，这里也会等工作线程真正退出后再释放并发槽位，
避免后台失控堆积孤儿 SQLite 线程。
"""

import asyncio
import math
import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar
from functools import partial

query_deadline = ContextVar("query_deadline", default=None)
_query_cancellations = ContextVar("query_cancellations", default=())


class QueryBudget:
    """单次检索的软/硬超时闸门，附带独立的 20ms 本地重排时间配额。

    soft（默认 60ms）到达后只跳过低优先级召回（子串/容错/长尾）；
    hard（默认 100ms）或继承自外层的 deadline 到达后立即中断 SQLite 查询。
    """

    def __init__(self, *, clock=time.monotonic, cancel_event=None, soft_ms=60, hard_ms=100):
        for duration in (soft_ms, hard_ms):
            if type(duration) not in (int, float) or not math.isfinite(duration):
                raise ValueError("Query durations must be finite numbers")
        self.clock = clock
        self.cancel_event = cancel_event if cancel_event is not None else threading.Event()
        self._inherited_cancellations = _query_cancellations.get()
        started = clock()
        self._soft = started + min(soft_ms, 60) / 1000
        self._hard = started + min(hard_ms, 100) / 1000
        self._rank_seconds = 0.020
        self._rank_lock = threading.Lock()

    def cancelled(self):
        return self.cancel_event.is_set() or any(
            event.is_set() for event in (*self._inherited_cancellations, *_query_cancellations.get())
        )

    def check_cancelled(self):
        if self.cancelled():
            raise asyncio.CancelledError

    def stop(self, *, low_priority=False):
        now = self.clock()
        inherited = query_deadline.get()
        if now >= self._hard or (inherited is not None and time.monotonic() >= inherited):
            return "hard"
        if low_priority and now >= self._soft:
            return "soft"
        return None

    @contextmanager
    def rank_window(self):
        """互斥借出剩余的重排时间窗口，退出时把未用完的时间还回配额池。"""
        started = self.clock()
        with self._rank_lock:
            allowance = self._rank_seconds
            self._rank_seconds = 0
        inherited = query_deadline.get()
        if inherited is not None:
            allowance = min(allowance, max(0, inherited - time.monotonic()))
        try:
            yield started, started + allowance
        finally:
            elapsed = max(0, self.clock() - started)
            with self._rank_lock:
                self._rank_seconds += max(0, allowance - elapsed)


def remaining_seconds(default):
    deadline = query_deadline.get()
    if deadline is None:
        return default
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Query deadline exceeded")
    return min(default, remaining)


async def query_worker(function, *args, timeout=1.0, **kwargs):
    """在工作线程执行同步查询，并叠加当前上下文的最早截止时间与取消信号。"""
    deadline = time.monotonic() + timeout
    inherited = query_deadline.get()
    token = query_deadline.set(min(deadline, inherited) if inherited is not None else deadline)
    cancellation = threading.Event()
    cancellation_token = _query_cancellations.set((*_query_cancellations.get(), cancellation))
    task = asyncio.create_task(asyncio.to_thread(partial(function, *args, **kwargs)))
    try:
        return await asyncio.wait_for(asyncio.shield(task), remaining_seconds(timeout))
    except (asyncio.CancelledError, TimeoutError):
        cancellation.set()
        # 必须等实际工作线程退出再放手，这样外层搜索/AI 任务的并发名额才不会提前释放；
        # 此时调用方可能已经降级返回原始搜索结果了
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except Exception:  # noqa: BLE001 -- observe worker failure during cancellation
                break
        if not task.cancelled():
            task.exception()
        raise
    finally:
        _query_cancellations.reset(cancellation_token)
        query_deadline.reset(token)
