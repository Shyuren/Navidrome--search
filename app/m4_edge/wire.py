"""面向 query.sock / admin.sock 两个私有 Unix Socket 的严格 HTTP/1.1 客户端池。

强制校验对端 SO_PEERCRED UID、禁止任何疑似凭据/JWT/Cookie 字符串穿过线协议、
按冻结 JSON Schema 校验全部请求与响应 DTO，并用 ContextVar 追踪每次 check 验证过的引用。
"""

import json
import os
import re
import secrets
import select
import socket
import struct
import threading
import time
from contextvars import ContextVar
from pathlib import Path
from urllib.parse import unquote

from .schema import DEFS, ERRORS, ROUTES

checked_refs = ContextVar("checked_refs", default=None)
routed_generation = ContextVar("routed_generation", default=None)

PRIVATE = re.compile(
    r"(?:^|[^a-z0-9_])(?:bearer\s+\S|enc:[a-f0-9]+|"
    r"(?:password|passwd|(?:client_)?secret|(?:(?:access|refresh)_)?token|salt|"
    r"authorization|cookie|api[_-]?key)['\"]?\s*[:=]\s*['\"]?[^\s'\"&;])|"
    r"(?:^|[^a-z0-9_-])(?:ey[a-z0-9_-]+|ew[a-z0-9_-]+|e30)\.[a-z0-9_-]+\.[a-z0-9_-]+|"
    r"(?:^|[?&;\s])(?:session|auth|user|username)\s*=\s*[^\s&;]|"
    r"(?:[?&;]\s*[upts]\s*=\s*|^\s*[upts]=)[^\s&;]|"
    r"(?:^|[\s{,])['\"]?[upts]['\"]?\s*[:=]\s*[^\s&;,]+[&;,\s]+['\"]?[upts]['\"]?\s*[:=]",
    re.ASCII | re.IGNORECASE,
)
BASIC = re.compile(
    r"(?:^|[^a-z0-9_])basic\s+([a-z0-9+/]{4,}|[a-z0-9+/]{3}=)", re.ASCII | re.IGNORECASE
)
BASE64_COLON = re.compile(
    r"(?:[A-Za-z0-9+/]{4})*(?:O[g-v]|[A-Za-z0-9+/][DTjz][o-r]|[A-Za-z0-9+/]{2}[AEIMQUYcgkosw048]6)"
)
ENCODED_KEY = re.compile(
    r"(?:^|[?&;\s])([a-zA-Z0-9_+-]*%[a-zA-Z0-9_%+-]*)\s*=\s*[^\s&;]", re.ASCII
)


def has_credentials(text):
    """检测文本中是否夹带凭据、JWT、Subsonic 认证参数或 Basic Base64（校验三种对齐偏移的冒号位）。"""
    if PRIVATE.search(text):
        return True
    if any(len(match[1]) % 4 != 1 and BASE64_COLON.match(match[1]) for match in BASIC.finditer(text)):
        return True
    if "%" in text and "=" in text:
        for match in ENCODED_KEY.finditer(text):
            key = unquote(match[1]).strip(" \t\r\n\v\f")
            if re.fullmatch("[a-zA-Z_-]+", key) and PRIVATE.match(f"?{key}=x"):
                return True
    return False


def require(condition):
    if not condition:
        raise ValueError("Invalid sidecar data")


def validate(value, spec):
    """按冻结 DTO 使用的 JSON Schema 子集做严格递归校验，并叠加跨字段语义不变量检查。"""
    if "$ref" in spec:
        return validate(value, DEFS[spec["$ref"].split("/")[-1]])
    if "anyOf" in spec:
        return validate(value, spec["anyOf"][int(value is None)])
    if "enum" in spec:
        require(value in spec["enum"])
        return
    kind = spec["type"]
    if kind == "object":
        props = spec["properties"]
        require(type(value) is dict and set(spec["required"]) <= value.keys() <= props.keys())
        for key, rule in props.items():
            if key in value:
                validate(value[key], rule)
        if "mask" in value:
            lanes = {e["lane"] for e in value["evidence"]}
            for bit, lane in ((32, "work_kb"), (64, "semantic")):
                require(bool(value["mask"] & bit) == (lane in lanes))
        if value.get("lane") == "work_kb":
            require(value["role"] in ("title", "writer") and value["related"] is None)
        if "libraries" in value:
            require(
                value["libraries"] == sorted(value["libraries"]) and "*" not in value["libraries"]
            )
        if "year_min" in value and None not in (value["year_min"], value["year_max"]):
            require(value["year_min"] <= value["year_max"])
        if "lane" in value:
            require(
                value["start"] < value["end"]
                and (value["relation"] is None) == (value["related"] is None)
            )
        if "kept" in value:
            require(value["kept"] != value["dropped"])
        if "events" in value:
            require(all(e["seq"] == value["from"] + i for i, e in enumerate(value["events"])))
        if "ready" in value:
            require(
                value["ready"] == (value["reason"] == "ok")
                and (not value["ready"] or value["gen"] is not None)
            )
        if "op" in value:
            require(all(d["key"] == value["key"] for d in value["doc"] or []))
            require((value["op"] == "delete") == (value["doc"] is None))
    elif kind == "array":
        require(
            type(value) is list
            and spec.get("minItems", 0) <= len(value) <= spec.get("maxItems", 2**31)
        )
        for item in value:
            validate(item, spec["items"])
        if spec.get("uniqueItems"):
            require(len(set(value)) == len(value))
    elif kind == "integer":
        require(type(value) is int and spec["minimum"] <= value <= spec["maximum"])
    elif kind == "string":
        require(
            type(value) is str
            and spec.get("minLength", 0) <= len(value) <= spec["maxLength"]
            and re.fullmatch(spec["pattern"], value)
        )
        require(
            len(value.encode()) <= spec.get("x-bytes", spec["maxLength"])
            and not has_credentials(value)
        )
    elif kind == "boolean":
        require(type(value) is bool)
    else:
        require(kind == "null" and value is None)


def canonical(value, spec):
    """按 Schema 属性顺序规范化 DTO 并省去等于默认值的可选字段，保证跨语言序列化哈希一致。"""
    if "$ref" in spec:
        spec = DEFS[spec["$ref"].split("/")[-1]]
    if "anyOf" in spec:
        return canonical(value, spec["anyOf"][int(value is None)])
    if "properties" in spec:
        return {
            key: canonical(value[key], rule)
            for key, rule in spec["properties"].items()
            if key in value and ("default" not in rule or value[key] != rule["default"])
        }
    if "items" in spec:
        return [canonical(v, spec["items"]) for v in value]
    return value


def encode(value):
    if isinstance(value, dict):
        for marker, name in (
            ("ready", "Ready"),
            ("semantic_mode", "Search"),
            ("edges", "Doc"),
            ("rows", "Batch"),
            ("events", "Delta"),
        ):
            if marker in value and set(DEFS[name]["required"]) <= value.keys():
                validate(value, DEFS[name])
                value = canonical(value, DEFS[name])
                break
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs))
    return obj


def remaining(end):
    left = end - time.monotonic()
    if left <= 0:
        raise TimeoutError
    return left


class Busy(ValueError):
    pass


def receive(sock, end):
    """在截止时间前手写解析单条 HTTP/1.1 响应：限头 8 KiB、体 512 KiB、禁 chunked/压缩与重复 JSON 键。"""
    def read():
        sock.settimeout(remaining(end))
        chunk = sock.recv(65536)
        if not chunk:
            raise ConnectionError
        return chunk

    data = bytearray()
    while b"\r\n\r\n" not in data:
        require(len(data) < 8192)
        data.extend(read())
    head, _, body = data.partition(b"\r\n\r\n")
    require(len(head) <= 8192)
    line, *headers = head.decode("ascii").split("\r\n")
    require(re.fullmatch(r"HTTP/1\.1 [0-9]{3} [ -~]*", line))
    status = int(line[9:12])
    fields = {}
    for header in headers:
        name, sep, val = header.partition(":")
        name = name.lower()
        require(sep and re.fullmatch("[a-z0-9-]+", name) and name not in fields)
        fields[name] = val.strip(" \t").lower()
    length = fields.get("content-length", "")
    require(re.fullmatch("[1-9][0-9]{0,5}", length) and int(length) <= 512 * 1024)
    require(not {"transfer-encoding", "content-encoding", "upgrade"} & fields.keys())
    require(fields.get("content-type") in {"application/json", "application/json; charset=utf-8"})
    while len(body) < int(length):
        body.extend(read())
    require(len(body) == int(length))
    return (
        status,
        json.loads(body.decode("utf8"), object_pairs_hook=unique),
        fields.get("connection", "keep-alive") == "keep-alive",
    )


class Pool:
    """私有 Unix Socket 连接池（admin 最多 2 并发/5s 上限，query 最多 8 并发/100ms 上限，最多复用 4 条空闲连接）。"""
    def __init__(self, path, admin=False):
        self.path = str(Path(path).with_name("admin.sock") if admin else path)
        self.admin = admin
        self.slots = threading.BoundedSemaphore(2 if admin else 8)
        self.lock = threading.Lock()
        self.idle = []
        self.closed = False
        self.uid = int(os.getenv("SEARCH_SIDECAR_UID", os.geteuid()))

    def close(self):
        with self.lock:
            self.closed = True
            while self.idle:
                self.idle.pop().close()

    def connect(self, end):
        with self.lock:
            require(not self.closed)
            while self.idle:
                sock = self.idle.pop()
                if not select.select([sock], [], [], 0)[0]:
                    return sock
                sock.close()
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.settimeout(min(0.01, remaining(end)))
            sock.connect(self.path)
            peer = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
            require(struct.unpack("3i", peer)[1] == self.uid)
            return sock
        except BaseException:
            sock.close()
            raise

    def call(self, route, *, end=None, tagged=False, **params):
        group, method, path, request, reply = ROUTES[route]
        if route == "acquire" and tagged and routed_generation.get() is not None:
            params["gen"] = routed_generation.get()
        require((group == "admin") == self.admin)
        cap = 5 if self.admin else 0.1
        end = min(end or float("inf"), time.monotonic() + cap)
        if not self.slots.acquire(timeout=min(0.005, remaining(end))):
            raise Busy
        sock = None
        try:
            sock = self.connect(end)
            rid = secrets.token_hex(16)
            data = b""
            if request:
                budget = int(remaining(end) * 1000)
                require(budget > 0)
                obj = dict(v=1, rid=rid, budget_ms=budget, **params)
                validate(obj, DEFS[request])
                data = encode(obj)
                require(len(data) <= (8388608 if route in ("batch", "delta") else 32768))
            header = f"{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {len(data)}\r\n\r\n"
            sock.settimeout(remaining(end))
            sock.sendall(header.encode() + data)
            status, result, reusable = receive(sock, end)
            if status != 200:
                try:
                    validate(result, DEFS["Failure"])
                    require(result["rid"] in (None, rid) and ERRORS[result["error"]] == status)
                except ValueError:
                    if status >= 500:
                        raise ConnectionError from None
                    raise
                if status >= 500:
                    raise ConnectionError
                if status == 429:
                    raise Busy
                raise ValueError("Sidecar rejected request")
            validate(result, DEFS[reply])
            require(not request or result["rid"] == rid)
            remaining(end)
            refs = checked_refs.get()
            if route == "check" and refs is not None and result["valid"]:
                refs.update((key["kind"], key["id"]) for key in params["refs"])
            with self.lock:
                if reusable and not self.closed and len(self.idle) < 4:
                    self.idle.append(sock)
                    sock = None
            return result
        finally:
            if sock is not None:
                sock.close()
            self.slots.release()
