"""Fake Linux UDS HTTP/1.1 sidecar double for the M4 T-17 Edge lock tests.

The double speaks only the closed v1 transport boundary frozen by T-14
(``contracts/m4/README.md``): one Content-Length delimited frame per request,
no URL parameters, no chunked bodies, no redirects and no unknown headers.
Every frame is recorded so a test can assert routing, envelope fields and
transport discipline without importing a single T-17 production module.

Frozen expectations the tests rely on::

    query socket  POST /v1/acquire /v1/search /v1/rank /v1/check /v1/release
    query socket  GET  /readyz /metrics
    admin socket  POST /v1/begin /v1/batch /v1/delta /v1/publish /v1/status
                       /v1/abort

A backend call that fails here must surface as a safe degradation at the
entry, never as an exception that escapes to the caller.
"""

import hashlib
import json
import re
import socket
import threading
import time
from dataclasses import dataclass
from pathlib import Path

QUERY_SOCKET = "query.sock"
ADMIN_SOCKET = "admin.sock"
MAX_REQUEST_BYTES = 32 * 1024
MAX_BATCH_BYTES = 8 * 1024 * 1024
MAX_REPLY_BYTES = 512 * 1024
RID = re.compile(r"[0-9a-f]{32}")
HEX64 = re.compile(r"[0-9a-f]{64}")

POST_ROUTES = {
    "/v1/acquire", "/v1/search", "/v1/rank", "/v1/check", "/v1/release",
    "/v1/begin", "/v1/batch", "/v1/delta", "/v1/publish", "/v1/status", "/v1/abort",
}
GET_ROUTES = {"/readyz", "/metrics"}
CONNECTION_HEADERS = {"host", "content-type", "content-length", "connection"}
FORBIDDEN_HEADERS = {
    "authorization", "proxy-authorization", "x-nd-authorization", "cookie",
    "set-cookie", "user-agent", "accept-encoding", "transfer-encoding", "te",
    "trailer", "upgrade", "x-forwarded-for", "x-real-ip", "remote-user",
}


QUERY_BUDGET_MS = 100
ADMIN_BUDGET_MS = 5000


def envelope_of(frame, *, max_budget=QUERY_BUDGET_MS):
    """Return the merged public envelope or raise a contract assertion."""
    assert frame.json is not None, f"{frame.target} must carry a JSON body"
    body = frame.json
    assert body.get("v") == 1, f"{frame.target} needs v=1"
    rid = body.get("rid")
    assert isinstance(rid, str) and RID.fullmatch(rid), f"{frame.target} rid must be 32 hex"
    budget = body.get("budget_ms")
    assert type(budget) is int and 0 <= budget <= max_budget, \
        f"{frame.target} budget_ms {budget!r}"
    assert frame.rid == rid
    return body


def keys_of(frame):
    return set(frame.json or ())


def assert_transport_discipline(frames, *, batch_limit=MAX_BATCH_BYTES):
    """Every recorded frame is a legal v1 request with no caller data leaks."""
    seen = set()
    for frame in frames:
        if frame.method == "GET":
            assert frame.target in GET_ROUTES, frame.target
            assert frame.body == b"", frame.target
            assert not frame.target.endswith("/")
            names = {name for name, _ in frame.headers}
            assert names <= CONNECTION_HEADERS, f"GET {frame.target} headers {names}"
        else:
            assert frame.method == "POST", frame.method
            assert frame.target in POST_ROUTES, frame.target
            assert "?" not in frame.target
            names = {name for name, _ in frame.headers}
            assert not names & FORBIDDEN_HEADERS, f"{frame.target} leaked {names & FORBIDDEN_HEADERS}"
            assert names <= CONNECTION_HEADERS, f"{frame.target} sent {names - CONNECTION_HEADERS}"
            assert frame.header("host") == "localhost", frame.header("host")
            assert frame.header("content-type") == "application/json"
            assert frame.header("content-length") == str(len(frame.body))
            limit = batch_limit if frame.target == "/v1/batch" else MAX_REQUEST_BYTES
            assert len(frame.body) <= limit
            admin = frame.target in {"/v1/begin", "/v1/batch", "/v1/delta",
                                     "/v1/publish", "/v1/status", "/v1/abort"}
            envelope_of(frame, max_budget=ADMIN_BUDGET_MS if admin else QUERY_BUDGET_MS)
            assert RID.fullmatch(frame.rid) and frame.rid not in seen, "rid must be fresh"
            seen.add(frame.rid)


def assert_no_caller_data(frames, *secrets):
    """Wire frames never carry credentials, query text, row IDs or header copies."""
    forbidden = {"password", "pass", "token", "salt", "cookie", "authorization",
                 "headers", "url", "params", "user", "auth"}
    for frame in frames:
        body = frame.json or {}
        assert not set(body) & forbidden, body.keys() & forbidden
        text = frame.body.decode("utf-8", "replace")
        for secret in secrets:
            if secret:
                assert secret not in text, secret


@dataclass(frozen=True)
class Frame:
    method: str
    target: str
    headers: tuple
    body: bytes
    json: object
    rid: str | None
    budget_ms: int | None
    at: float

    def header(self, name):
        for key, value in self.headers:
            if key == name:
                return value
        return None

    @property
    def search(self):
        return self.json or {}


class FakeSidecar:
    """Threaded UDS server; scripts replies per route and records every frame."""

    def __init__(self, directory, *, query=QUERY_SOCKET, admin=ADMIN_SOCKET):
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        self.query_path = directory / query
        self.admin_path = directory / admin
        self.path = self.query_path
        self._sockets = []
        self._threads = []
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self.frames = []
        self.hits = []
        self.order = None
        self.ready = True
        self._routes = {}
        self._failures = {}
        self._delays = {}
        self._drops = {}
        self._served = 0
        self.batch_hashes = []
        self.published = None

    # -- lifecycle -------------------------------------------------------
    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *exc):
        self.stop()
        return False

    def start(self):
        for path in (self.query_path, self.admin_path):
            if Path(path).exists():
                Path(path).unlink()
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            server.bind(str(path))
            server.listen(64)
            server.settimeout(0.05)
            self._sockets.append(server)
            thread = threading.Thread(target=self._accept, args=(server,), daemon=True)
            thread.start()
            self._threads.append(thread)

    def stop(self):
        self._stop.set()
        for server in self._sockets:
            try:
                server.close()
            except OSError:
                pass
        for thread in self._threads:
            thread.join(timeout=2)
        for path in (self.query_path, self.admin_path):
            try:
                Path(path).unlink()
            except OSError:
                pass

    # -- scripting -------------------------------------------------------
    def reply(self, route, payload, *, status=200, content_type=None):
        self._routes[route] = (status, payload, content_type)
        return self

    def raw(self, route, body, *, status=200, content_type="application/json"):
        self._routes[route] = (status, body, content_type)
        return self

    def fail(self, route, *, status=500, times=None):
        self._failures[route] = (status, times)
        return self

    def delay(self, route, seconds):
        self._delays[route] = seconds
        return self

    def drop(self, route, *, times=1):
        self._drops[route] = times
        return self

    def hit(self, kind, ident, library=1, *, score=10, lane="literal", span=(0, 1),
            role="title", relation=None, related=None, confidence=3, evidence=None):
        key = {"kind": kind, "id": str(ident)}
        proof = evidence if evidence is not None else [{
            "lane": lane, "start": span[0], "end": span[1], "role": role,
            "relation": relation, "related": related, "confidence": confidence}]
        self.hits.append({"key": key, "library": str(library), "score": score,
                          "mask": 1, "evidence": proof})
        return self

    def frames_for(self, route):
        with self._lock:
            return [frame for frame in self.frames if frame.target == route]

    def wait_for(self, count, timeout=5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                if len(self.frames) >= count:
                    return True
            time.sleep(0.005)
        return False

    def reset(self):
        with self._lock:
            self.frames.clear()
            self._routes.clear()
            self._failures.clear()
            self._delays.clear()
            self._drops.clear()
            self.hits.clear()
            self.order = None

    # -- serving ---------------------------------------------------------
    def _accept(self, server):
        while not self._stop.is_set():
            try:
                connection, _ = server.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            threading.Thread(target=self._serve, args=(connection,), daemon=True).start()

    def _serve(self, connection):
        connection.settimeout(5)
        buffer = b""
        try:
            while not self._stop.is_set():
                frame, buffer = self._read(connection, buffer)
                if frame is None:
                    return
                with self._lock:
                    self.frames.append(frame)
                    self._served += 1
                if self._handle(connection, frame) is False:
                    return
        finally:
            try:
                connection.close()
            except OSError:
                pass

    def _read(self, connection, buffer):
        while b"\r\n\r\n" not in buffer:
            try:
                chunk = connection.recv(65536)
            except (TimeoutError, OSError):
                return None, b""
            if not chunk:
                return None, b""
            buffer += chunk
            if len(buffer) > MAX_BATCH_BYTES + MAX_REQUEST_BYTES:
                return None, b""
        head, _, rest = buffer.partition(b"\r\n\r\n")
        lines = head.split(b"\r\n")
        method, target, _version = lines[0].decode("ascii").split(" ")
        headers = []
        for line in lines[1:]:
            name, _, value = line.partition(b":")
            headers.append((name.strip().decode("ascii").lower(),
                            value.strip().decode("latin-1")))
        names = [name for name, _ in headers]
        if "transfer-encoding" in names:
            return None, b""
        length = 0
        for name, value in headers:
            if name == "content-length":
                length = int(value)
        while len(rest) < length:
            try:
                chunk = connection.recv(65536)
            except (TimeoutError, OSError):
                return None, b""
            if not chunk:
                return None, b""
            rest += chunk
        body, rest = rest[:length], rest[length:]
        payload = None
        if body:
            try:
                payload = json.loads(body)
            except ValueError:
                payload = None
        rid = payload.get("rid") if isinstance(payload, dict) else None
        budget = payload.get("budget_ms") if isinstance(payload, dict) else None
        return Frame(method, target, tuple(headers), body, payload, rid, budget,
                     time.monotonic()), rest

    def _handle(self, connection, frame):
        delay = self._delays.get(frame.target)
        if delay:
            time.sleep(delay)
        if self._drops.get(frame.target, 0):
            self._drops[frame.target] -= 1
            return False
        failure = self._failures.get(frame.target)
        if failure is not None and failure[1] != 0:
            status, times = failure
            if times is None:
                times = -1
            self._failures[frame.target] = (status, times - 1 if times > 0 else times)
            self._write(connection, status, {"v": 1, "rid": frame.rid, "error": "unavailable"})
            return True
        status, payload, content_type = self._reply(frame)
        if isinstance(payload, str):
            payload = payload.encode()
        if isinstance(payload, bytes):
            self._write_raw(connection, status, payload, content_type or "application/json")
        else:
            self._write(connection, status, payload)
        return True

    def _reply(self, frame):
        scripted = self._routes.get(frame.target)
        if scripted is not None:
            status, payload, content_type = scripted
            if callable(payload) and not isinstance(payload, (bytes, str)):
                payload = payload(frame)
            return status, payload, content_type
        rid = frame.rid or "0" * 32
        route = frame.target
        if route == "/v1/acquire":
            return 200, {"v": 1, "rid": rid, "lease": "lease-1", "gen": "gen-1",
                         "rev": 1, "seq": 1, "ttl_ms": 2000}, None
        if route == "/v1/search":
            body = frame.json or {}
            kinds = set(body.get("kinds") or ())
            hits = [hit for hit in self.hits
                    if not kinds or hit["key"]["kind"] in kinds]
            limit = body.get("limit")
            if type(limit) is int and limit >= 0:
                hits = hits[:limit]
            return 200, {"v": 1, "rid": rid, "gen": "gen-1", "rev": 1,
                         "seq": 1, "hits": hits, "cut": []}, None
        if route == "/v1/rank":
            body = frame.json or {}
            indices = self.order if self.order is not None else list(
                range(len(body.get("accepted", ()))))
            return 200, {"v": 1, "rid": rid, "order": indices, "folded": []}, None
        if route == "/v1/check":
            return 200, {"v": 1, "rid": rid, "valid": True, "epoch": 1}, None
        if route == "/v1/release":
            return 200, {"v": 1, "rid": rid, "released": True}, None
        if route == "/v1/begin":
            return 200, {"v": 1, "rid": rid, "tx": "tx-1"}, None
        if route == "/v1/batch":
            body = frame.json or {}
            if HEX64.fullmatch(str(body.get("sha256", ""))):
                self.batch_hashes.append(body["sha256"])
            return 200, {"v": 1, "rid": rid, "next_part": body.get("part", 0) + 1}, None
        if route == "/v1/delta":
            events = (frame.json or {}).get("events") or ()
            return 200, {"v": 1, "rid": rid, "applied": len(events),
                         "visible": len(events)}, None
        if route == "/v1/status":
            digest = hashlib.sha256(b"".join(
                bytes.fromhex(value) for value in self.batch_hashes)).hexdigest()
            return 200, {"v": 1, "rid": rid, "next_part": len(self.batch_hashes),
                         "digest": digest, "state": "verified"}, None
        if route == "/v1/publish":
            self.published = frame.json
            return 200, {"v": 1, "rid": rid, "gen": "gen-2", "visible": 3}, None
        if route == "/v1/abort":
            return 200, {"v": 1, "rid": rid, "aborted": True}, None
        if route == "/readyz":
            return 200, {"v": 1, "ready": self.ready, "gen": "gen-1", "seq": 1,
                         "lag_ms": 0, "schema": "c" * 64,
                         "reason": "ok" if self.ready else "unready"}, None
        if route == "/metrics":
            return 200, b'# TYPE m4_rpc_total counter\nm4_rpc_total{lane="query"} 1\n', \
                "text/plain; version=0.0.4"
        return 404, {"v": 1, "rid": rid, "error": "not_found"}, None

    def _write(self, connection, status, payload):
        body = json.dumps(payload, separators=(",", ":")).encode()
        self._write_raw(connection, status, body, "application/json")

    def _write_raw(self, connection, status, body, content_type="application/json"):
        head = (f"HTTP/1.1 {status} X\r\n"
                f"Content-Type: {content_type}\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: keep-alive\r\n\r\n").encode()
        try:
            connection.sendall(head + body)
        except OSError:
            pass


class Clock:
    """Monotonic clock double: breaker windows advance without sleeping."""

    def __init__(self, value=1000.0):
        self.value = float(value)

    def __call__(self):
        return self.value

    def advance(self, seconds):
        self.value += float(seconds)
        return self.value
