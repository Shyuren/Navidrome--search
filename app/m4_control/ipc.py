"""基于 Linux Unix Socket SO_PEERCRED 鉴权的控制面 IPC 服务端与 Edge 客户端。

支持四类操作：watch（持久推送路由与健康状态）、commit（响应发出前钉住共享提交围栏，
直到客户端发完响应头关闭连接才释放）、check（跨进程查墓碑）和 ai（提交脱敏公开词）。
"""

import fcntl
import os
import socket
import socketserver
import struct
import threading
import time
from contextlib import contextmanager
from uuid import uuid4

from app.m4_sync.docs import encode
from app.m4_sync.wal import unpack

from . import READY_STALE_S, ControlUnavailable


def send(sock, **fields):
    sock.sendall(encode(dict(v=1, **fields)) + b"\n")


def peer(sock, uid):
    """通过内核 SO_PEERCRED 校验对端真实 UID，拒绝非预期用户进程连入控制 socket，返回对端 PID。"""
    pid, actual, _ = struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    if actual != uid:
        raise ControlUnavailable
    return pid


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        sock = self.connection
        sock.settimeout(0.75)
        server = self.server
        control = server.control
        try:
            pid = peer(sock, server.uid)
            msg = unpack(self.rfile)
            op = msg.pop("op")
            if op == "watch":
                self.watch(control, str(pid) + "-" + uuid4().hex)
            elif op == "ai":
                tokens = msg["tokens"]
                if isinstance(tokens, list) and server.alias and server.alias.enabled:
                    from app.m3_alias_worker import MAX_REFS, PUBLIC_TOKENS, AliasEvent

                    if not 1 <= len(tokens) <= MAX_REFS or not set(tokens) <= PUBLIC_TOKENS:
                        return
                    ok = server.alias.gate.admit(
                        server.alias, AliasEvent(tuple(tokens), (), 1.0), time.monotonic() + 5
                    )
                    send(sock, accepted=ok)
            elif op == "check":
                send(sock, **server.catalog.check(**msg))
            elif op == "commit":
                with control.cv:
                    worker = control.workers[msg["name"]]
                    if not worker.name.startswith(str(pid) + "-"):
                        return
                with worker.commit(epoch=msg["epoch"], wait=False):
                    if msg["stamp"] != server.stamp():
                        return
                    server.catalog.validate(control.backend, msg["stamp"], msg.get("refs", []))
                    if not worker.ready():
                        return
                    send(sock, valid=True)
                    # 阻塞读 1 字节直到 Edge 发完 http.response.start 后主动关连接，期间一直持共享围栏锁
                    sock.recv(1)
        except (OSError, RuntimeError, ValueError, TypeError, KeyError, RecursionError):
            return

    def watch(self, control, name):
        worker = control.join(name, auto_ack=False)
        self.connection.settimeout(2.1)
        try:
            while control.live():
                with control.cv:
                    state = control.snapshot()
                    stamp = self.server.stamp()
                    last = control.last
                send(self.connection, name=name, state=state, stamp=stamp)
                ack = unpack(self.rfile).get("ack")
                if type(ack) is not int or ack != state["epoch"]:
                    return
                refreshed = self.confirm(worker, state, stamp, last)
                valid = refreshed is not None
                send(self.connection, confirmed=valid, refreshed=refreshed)
                if not valid:
                    continue
                with control.cv:
                    control.cv.wait_for(
                        lambda last=last, state=state: (
                            control.last != last
                            or control.epoch != state["epoch"]
                            or control.closed
                        ),
                        timeout=2,
                    )
                    if control.last == last and control.epoch == state["epoch"]:
                        return
        finally:
            worker.close()

    def confirm(self, worker, state, stamp, last):
        control = worker.control
        epoch = state["epoch"]
        with control.cv:
            if control.epoch != epoch or control.last != last or not worker.ack(epoch):
                return None
            # 并发切换可能短暂持有排他锁；这里小步退让而不阻塞广播，且只返回与本次 ACK 绑定的观测时间
            deadline = time.monotonic() + READY_STALE_S
            while control.live() and control.epoch == epoch and control.last == last:
                try:
                    with control.fence(fcntl.LOCK_SH, False):
                        if (
                            not worker.isolated
                            and state == control.snapshot()
                            and stamp == self.server.stamp()
                        ):
                            return worker.received
                        return None
                except ControlUnavailable:
                    if time.monotonic() >= deadline:
                        break
                    control.cv.wait(0.01)
            return None


class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    request_queue_size = 64

    def __init__(self, path, control, catalog, uid, alias=None):
        self.slots = threading.BoundedSemaphore(80)
        self.control, self.catalog, self.uid, self.alias = control, catalog, uid, alias
        if path.is_socket():
            path.unlink()
        super().__init__(str(path), Handler)
        path.chmod(0o660)

    def process_request(self, request, client_address):
        if not self.slots.acquire(False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()

    def stamp(self):
        c = self.control
        return [c.generation, c.revision, c.watermark, self.catalog.deletion_epoch]


@contextmanager
def request(op, **params):
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.01 if op == "ai" else 0.5)
            sock.connect(os.environ["M4_CONTROL_SOCKET"])
            peer(sock, int(os.environ["M4_CONTROL_UID"]))
            send(sock, op=op, **params)
            with sock.makefile("rb") as stream:
                response = unpack(stream)
                yield response
    except (OSError, ValueError, KeyError, RuntimeError) as exc:
        raise ControlUnavailable from exc


class RemoteGate:
    """Edge 侧 AI 闸门代理：仅把脱敏公开词发给控制面，真正调外部模型只在控制面进程执行。"""

    def admit(self, worker, event, expires):
        try:
            with request("ai", tokens=event.normalized_public_tokens) as response:
                return response.get("accepted") is True
        except ControlUnavailable:
            return False

    def take(self):
        return None

    def stats(self):
        return {"queued": 0}


class Client:
    """Edge 侧后台监听线程：断线自动重连控制面 watch 流，本地缓存最近 2 秒内确认过的路由快照。"""
    def __init__(self):
        self.stop = threading.Event()
        self.current = None
        self.thread = threading.Thread(target=self.listen, daemon=True)

    def listen(self):
        while not self.stop.is_set():
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                    sock.settimeout(READY_STALE_S)
                    sock.connect(os.environ["M4_CONTROL_SOCKET"])
                    peer(sock, int(os.environ["M4_CONTROL_UID"]))
                    send(sock, op="watch")
                    with sock.makefile("rb") as stream:
                        while not self.stop.is_set():
                            packet = unpack(stream)
                            if self.current and self.current[1] != packet:
                                self.current = None
                            send(sock, ack=packet["state"]["epoch"])
                            sock.settimeout(READY_STALE_S + 0.5)
                            confirmed = unpack(stream)
                            sock.settimeout(READY_STALE_S)
                            self.current = (
                                (confirmed["refreshed"], packet)
                                if confirmed.get("confirmed") is True
                                else None
                            )
            except (OSError, KeyError, ValueError, RuntimeError):
                self.current = None
                self.stop.wait(0.1)

    def ready(self):
        pair = self.current
        if pair and 0 <= time.monotonic() - pair[0] <= READY_STALE_S and pair[1]["state"]["healthy"]:
            return pair[1]
        return None

    def close(self):
        self.stop.set()
        self.thread.join(2.1)


class DeletionReader:
    def __init__(self, scope):
        self.identity = [scope.index_identity, scope.source_token]
        self.epoch = None
        self.lookup([])

    def lookup(self, refs):
        with request(
            "check", identity=self.identity, refs=refs, expected_epoch=self.epoch
        ) as result:
            self.epoch = result["epoch"]
            return result["valid"]

    def deletion(self, kind, entity_id, instance):
        return None if self.lookup([[kind, entity_id]]) else self.epoch
