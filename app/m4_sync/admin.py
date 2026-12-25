"""面向 Rust sidecar admin.sock 的短连接 HTTP/1.1 同步客户端与序列号换算。

仅承载 begin / batch / delta / publish / status / abort 六个管理接口，
严格校验 SO_PEERCRED UID、JSON 重复键与响应体 schema，并把本地 0 起始事件号
与线协议 1 起始序列号（wire_seq / local_seq）的边界换算集中在此。
"""

import http.client
import json
import os
import re
import secrets
import socket
import struct

from app.m4_edge.schema import ERRORS, ROUTES

from .docs import MAX_PART_BYTES, encode, unsigned, valid_text


class CoordinatorUnready(RuntimeError):
    status_code = None


class CoordinatorBusy(CoordinatorUnready):
    status_code = 429


class CoordinatorRejected(RuntimeError):
    def __init__(self, op, status_code, error, request_id, *, part=None, row_index=None, field=None):
        self.op = op
        self.status_code = status_code
        self.error = error
        self.request_id = request_id
        self.part = part if unsigned(part) else None
        self.row_index = row_index
        self.field = field
        details = (f"{key}={value}" for key, value in vars(self).items() if value is not None)
        super().__init__(" ".join(details))


class CoordinatorConflict(RuntimeError):
    status_code = 409


class SequenceGap(ValueError):
    pass


def hex64(value):
    return isinstance(value, str) and bool(re.fullmatch("[0-9a-f]{64}", value))


def unique(items):
    if len(items) != len(dict(items)):
        raise CoordinatorUnready
    return dict(items)


def validate_reply(op, data):
    fields = {
        "begin": {"tx": valid_text},
        "batch": {"next_part": unsigned},
        "delta": {"applied": unsigned, "visible": unsigned},
        "publish": {"gen": valid_text, "visible": unsigned},
        "abort": {"aborted": lambda v: v is True},
        "status": {
            "next_part": unsigned,
            "digest": hex64,
            "state": lambda v: v in ("building", "verified", "published", "aborted"),
        },
    }[op]
    if data.keys() != fields.keys() or not all(check(data[k]) for k, check in fields.items()):
        raise CoordinatorUnready
    return data


class Admin:
    """admin.sock 同步调用器：每次请求独立建连并带 Connection: close，避免陈旧连接状态串扰。"""
    def __init__(self, path, uid=None):
        self.path = str(path)
        self.uid = os.getuid() if uid is None else uid

    def call(self, op, body):
        if op not in ROUTES or ROUTES[op][0] != "admin":
            raise ValueError("operation")
        rid = secrets.token_hex(16)
        raw = encode(dict(v=1, rid=rid, budget_ms=5000, **body))
        if len(raw) > (MAX_PART_BYTES if op in ("batch", "delta") else 32768):
            raise ValueError("size")
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                sock.settimeout(5)
                sock.connect(self.path)
                if (
                    struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))[
                        1
                    ]
                    != self.uid
                ):
                    raise CoordinatorUnready
                sock.sendall(
                    (
                        f"POST /v1/{op} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {len(raw)}\r\nConnection: close\r\n\r\n"
                    ).encode()
                    + raw
                )
                with http.client.HTTPResponse(sock) as response:
                    response.begin()
                    headers = response.headers
                    lengths = headers.get_all("Content-Length", [])
                    if (
                        len(lengths) != 1
                        or not lengths[0].isdigit()
                        or int(lengths[0]) > 524288
                        or "Transfer-Encoding" in headers
                        or "Content-Encoding" in headers
                        or headers.get_content_type() != "application/json"
                    ):
                        raise CoordinatorUnready
                    data = json.loads(response.read().decode(), object_pairs_hook=unique)
                    if (
                        not isinstance(data, dict)
                        or type(data.get("v")) is not int
                        or data.pop("v") != 1
                        or "rid" not in data
                    ):
                        raise CoordinatorUnready
                    reply_id = data.pop("rid")
                    if reply_id is not None and reply_id != rid:
                        raise CoordinatorUnready
                    error = data.get("error")
                    if (
                        set(data) == {"error"}
                        and isinstance(error, str)
                        and ERRORS.get(error) == response.status
                    ):
                        if response.status in (400, 403, 413, 422):
                            raise CoordinatorRejected(
                                op, response.status, error, rid, part=body.get("part")
                            )
                        if response.status == 429:
                            raise CoordinatorBusy
                    if reply_id != rid:
                        raise CoordinatorUnready
                    if response.status == 409 and data in (
                        {"error": "stale"},
                        {"error": "conflict"},
                    ):
                        raise CoordinatorConflict
                    if response.status != 200:
                        raise CoordinatorUnready
                    return validate_reply(op, data)
        except (OSError, http.client.HTTPException, ValueError, RecursionError):
            raise CoordinatorUnready from None


def wire_seq(local):
    """把本地事件日志序号（空日志为 -1，首条事件为 0）平移 +1 成 Rust 侧 0=空 的线协议序列号。"""
    if type(local) is not int or not -1 <= local < 2**63 - 1:
        raise SequenceGap
    return local + 1


def local_seq(wire):
    if not unsigned(wire):
        raise SequenceGap
    return wire - 1


def active_revision(path, uid, generation, visible):
    """向 query.sock 短暂借用一次只读租约，反查已发布代次在指定 visible 序列号下的物理 rev。"""
    from app.m4_edge.wire import Pool

    pool = Pool(path)
    pool.uid = uid
    try:
        lease = pool.call("acquire", gen=generation)
        try:
            if lease["gen"] != generation or lease["seq"] != visible:
                raise CoordinatorConflict
            return lease["rev"]
        finally:
            pool.call("release", lease=lease["lease"])
    except (OSError, ValueError, TimeoutError) as exc:
        raise CoordinatorUnready from exc
    finally:
        pool.close()
