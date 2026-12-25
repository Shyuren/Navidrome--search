"""M4 控制面 owner 守护进程入口。

启动 owner.sock IPC 服务、定时广播健康快照、响应 SIGHUP 热切配置，并在启用增量时托管
后台 delta 任务；首次初始化目录与协调器绑定必须显式传 `bootstrap` 子命令完成。
"""

import asyncio
import os
import signal
import sys
import threading
from pathlib import Path

from app.config import Settings
from app.m3_alias_worker import create_worker

from . import BROADCAST_INTERVAL_S, Control, ControlUnavailable
from .catalog import Catalog
from .ipc import Server


async def main():
    root = Path(os.getenv("M4_STATE_DIR", "/var/lib/nd-search/control"))
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.umask(0o027)
    settings = Settings.from_env()
    catalog = Catalog(root, settings)
    if sys.argv[1:] == ["bootstrap"]:
        print(catalog.bind(bootstrap=True).log.owner)
        catalog.close()
        return
    config = os.getenv("M4_CONFIG", "/etc/nd-search/search.env")
    control = Control(
        root, config_path=config, observe=catalog.observe, rollback_ready=catalog.proven
    )
    stop = asyncio.Event()
    reload = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    loop.add_signal_handler(signal.SIGHUP, reload.set)
    alias = create_worker(settings, gate=control.ai_gate())
    path = Path(os.getenv("M4_LISTEN", "/run/nd-search/control/owner.sock"))
    with Server(path, control, catalog, int(os.environ["M4_EDGE_UID"]), alias) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        task = asyncio.create_task(alias.run(stop))
        delta = None
        if settings.m3_delta_enabled:
            from scripts.m3_delta import run_delta

            delta = asyncio.create_task(run_delta([], control=control))
            delta.add_done_callback(lambda _: stop.set())
        try:
            due = loop.time() + BROADCAST_INTERVAL_S
            while not stop.is_set():
                try:
                    await asyncio.wait_for(reload.wait(), max(0, due - loop.time()))
                except TimeoutError:
                    await asyncio.to_thread(control.tick)
                    due = control.last + BROADCAST_INTERVAL_S
                else:
                    reload.clear()
                    try:
                        await asyncio.to_thread(control.reload_config)
                    except ControlUnavailable:
                        print("Configuration unavailable", file=sys.stderr)
        finally:
            stop.set()
            if delta:
                delta.cancel()
                await asyncio.gather(delta, return_exceptions=True)
            await task
            server.shutdown()
            thread.join()
            path.unlink(missing_ok=True)
            control.close()
            catalog.close()
            if delta and not delta.cancelled() and delta.result():
                raise ControlUnavailable


if __name__ == "__main__":
    asyncio.run(main())
