"""Deadlines for optional query work; cancellation never abandons a worker."""

import asyncio
import time
from contextvars import ContextVar
from functools import partial

query_deadline = ContextVar("query_deadline", default=None)


def remaining_seconds(default):
    deadline = query_deadline.get()
    if deadline is None:
        return default
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Query deadline exceeded")
    return min(default, remaining)


async def query_worker(function, *args, timeout=1.0, **kwargs):
    deadline = time.monotonic() + timeout
    inherited = query_deadline.get()
    token = query_deadline.set(min(deadline, inherited) if inherited is not None else deadline)
    task = asyncio.create_task(asyncio.to_thread(partial(function, *args, **kwargs)))
    try:
        return await asyncio.wait_for(asyncio.shield(task), remaining_seconds(timeout))
    except (asyncio.CancelledError, TimeoutError):
        # The owning search/AI task keeps its slot until the real thread exits.
        # A caller may already have returned its original response meanwhile.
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
        query_deadline.reset(token)
