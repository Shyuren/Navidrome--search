"""Optional ID service dispatch after caller scope authorization."""
import asyncio
import inspect
import threading
from concurrent.futures import Future, InvalidStateError
from contextvars import copy_context
from itertools import islice

from app.subsonic_codec import VERIFY_LIMIT, fail, render
from app.subsonic_contract import Bypass, Request, Result, Wire

_events = set()
_event_threads = threading.BoundedSemaphore(4)


# 异步遥测通知走独立 4 线程有界队列，慢回调绝不阻塞搜索响应，取消时手动关闭协程
def notify(callback, event):
    """Bound optional event work; slow hooks never hold up a search response.

    Hooks receive only anonymous operation/outcome labels, never query, IDs,
    scope, caller credentials, free text exceptions, or upstream payloads.
    """
    if callback is None or len(_events) >= 64 or not _event_threads.acquire(blocking=False):
        return

    work = Future()
    context = copy_context()
    payload = dict(event)

    def invoke():
        value = None
        try:
            value = context.run(callback, payload)
        except (Exception, asyncio.CancelledError):  # noqa: BLE001 -- optional telemetry
            return
        finally:
            try:
                work.set_result(value)
            except InvalidStateError:
                # The owning loop cancelled delivery before the hook returned.
                if inspect.iscoroutine(value):
                    value.close()
            finally:
                _event_threads.release()

    async def deliver():
        try:
            value = await asyncio.wrap_future(work)
            if inspect.isawaitable(value):
                await value
        except Exception:  # noqa: BLE001 -- optional telemetry is best effort
            return

    def finished(task):
        _events.discard(task)
        # If cancellation won after publication, the loop owns coroutine cleanup.
        if task.cancelled() and not work.cancel():
            value = work.result()
            if inspect.iscoroutine(value):
                value.close()

    # Reserve a slot until the real hook returns, even if delivery is cancelled.
    # A daemon exits after each invocation and cannot hold up process shutdown.
    try:
        threading.Thread(target=invoke, name="subsonic-event", daemon=True).start()
    except RuntimeError:
        _event_threads.release()
        return
    task = asyncio.create_task(deliver())
    _events.add(task)
    task.add_done_callback(finished)


# 鉴权通过后的增强调度入口：search 不可用返协议错，search2/3 不可用退回原请求透传
async def dispatch(req, services, deadline):
    if not isinstance(req, Request):
        return req
    bypass = Bypass(req.method, req.path, req.params, req.body)
    settings = services.settings
    if settings is None or settings.subsonic_search_mode != 'ids':
        return bypass
    if req.op not in settings.subsonic_methods:
        return fail(req.meta, 0, 'Search unavailable', req.format) if req.op == 'search' else bypass
    if req.scope is None:
        return bypass
    unavailable = fail(req.meta, 0, 'Search unavailable', req.format) if req.op == 'search' else bypass
    if services.recall is None or services.hydrate is None:
        return unavailable
    scope = req.scope
    if not scope.target <= scope.allowed:
        return fail(scope.envelope, 70, 'Library not accessible', req.format)
    if settings.m3_library_ids is not None and not scope.target <= settings.m3_library_ids:
        return unavailable
    if not scope.target:
        return render(req, scope.envelope, Result({}))
    if any(page.offset + page.count > VERIFY_LIMIT for page in req.groups.values()):
        return fail(scope.envelope, 0, 'Verification window incomplete', req.format)
    try:
        async with asyncio.timeout_at(deadline):
            candidates = await services.recall(req, scope, deadline)
            if candidates is None:
                return unavailable
            candidates = tuple(islice(candidates, VERIFY_LIMIT + 1))
            if len(candidates) > VERIFY_LIMIT:
                return fail(scope.envelope, 0, 'Verification window incomplete', req.format)
            result = await services.hydrate(req, scope, candidates, deadline)
            if isinstance(result, Wire):
                return result
            # 只在明确的读超时时回退原请求，不拼接已完成的前缀或掩盖拒权。
            if isinstance(result, Result) and not result.complete and result.reason == 'timeout':
                return unavailable
            wire = render(req, scope.envelope, result)
            notify(services.observe, {'operation': req.op, 'outcome': result.reason
                                     if result.reason in {'complete', 'cap', 'unavailable'}
                                     else 'incomplete'})
            if (result.complete and not any(result.groups.values())
                    and getattr(settings, 'm3_ai_enabled', False)):
                notify(services.enqueue, {'operation': req.op, 'outcome': 'empty'})
            return wire
    except Exception:  # noqa: BLE001 -- optional service failure cannot enter legacy expansion
        return unavailable
