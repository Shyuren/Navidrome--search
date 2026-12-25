"""M4 Edge ASGI 工作进程入口：预热双后端读路径，并在发出响应头前同步过控制面提交围栏。

Edge 进程本身无写权限，通过长连 watch 接收控制面最新路由快照；所有搜索请求在真正向
客户端发送 http.response.start 前，必须建立 commit 连接让控制面复核代次与已查引用，
若期间发生切代或删除则立刻改回 503，防止把过期数据发出去。
"""

import asyncio
import json
import os
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import replace

from starlette.responses import JSONResponse

from app.config import Settings
from app.m4_edge.wire import checked_refs, routed_generation
from app.proxy import create_app as proxy
from app.search_backend import create_search_backend

from . import ControlUnavailable
from .ipc import Client, peer


@asynccontextmanager
async def commit(packet):
    """在发送 HTTP 响应头期间持有一条控制面 commit 连接，借此钉住共享提交围栏。"""
    reader, writer = await asyncio.open_unix_connection(os.environ["M4_CONTROL_SOCKET"], limit=1024)
    try:
        peer(writer.get_extra_info("socket"), int(os.environ["M4_CONTROL_UID"]))
        writer.write(
            json.dumps(
                {
                    "v": 1,
                    "op": "commit",
                    "name": packet["name"],
                    "stamp": packet["stamp"],
                    "refs": sorted(checked_refs.get() or ()),
                    "epoch": packet["state"]["epoch"],
                }
            ).encode()
            + b"\n"
        )
        await writer.drain()
        if json.loads(await reader.readline()) != {"v": 1, "valid": True}:
            raise ControlUnavailable
        yield
    finally:
        writer.close()


class Edge:
    """ASGI 包装器：非搜索路径透传给 sqlite 代理，搜索路径按控制面快照路由并加提交围栏。"""
    def __init__(self):
        settings = Settings.from_env()
        self.client = Client()
        local = replace(
            settings, search_backend="sqlite", native_search_mode="ids", subsonic_search_mode="ids"
        )
        self.apps = {
            "sqlite": proxy(local, indexer=create_search_backend(local)),
            "tantivy_sidecar": proxy(replace(local, search_backend="tantivy_sidecar")),
        }
        for app in self.apps.values():
            app.state.m3_managed = True

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            await receive()
            async with AsyncExitStack() as stack:
                for app in self.apps.values():
                    await stack.enter_async_context(app.router.lifespan_context(app))
                self.client.thread.start()
                stack.callback(self.client.close)
                await send({"type": "lifespan.startup.complete"})
                await receive()
            await send({"type": "lifespan.shutdown.complete"})
            return
        path = scope["path"].rstrip("/")
        packet = self.client.ready()
        if path == "/readyz":
            return await JSONResponse({"ready": bool(packet)}, status_code=200 if packet else 503)(
                scope, receive, send
            )
        if path not in ("/api/song", "/api/artist", "/api/album") and not path.startswith(
            "/rest/search"
        ):
            return await self.apps["sqlite"](scope, receive, send)
        unavailable = JSONResponse({"status": "unavailable"}, status_code=503)
        if not packet:
            return await unavailable(scope, receive, send)
        app = self.apps[packet["state"]["backend"]]
        app.state.m3_epoch = packet["stamp"][1]
        token = routed_generation.set(packet["stamp"][0])
        evidence = checked_refs.set(set())
        rejected = False

        async def fenced(message):
            nonlocal rejected
            if rejected:
                return
            if message["type"] != "http.response.start":
                return await send(message)
            started = False
            try:
                async with asyncio.timeout(0.3), commit(packet):
                    started = True
                    await send(message)
            except (OSError, RuntimeError, ValueError):
                if started:
                    raise
                rejected = True
                await unavailable(scope, receive, send)

        try:
            await app(scope, receive, fenced)
        finally:
            checked_refs.reset(evidence)
            routed_generation.reset(token)


def create_app():
    return Edge()
