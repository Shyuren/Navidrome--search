"""Shared harness for the M4 T-18 real-binary acceptance tests.

Frozen deployment contract exercised here (T-18 must implement it)::

    search-sidecar serve
        SEARCH_SIDECAR_DATA_DIR        writable generations directory (owner only)
        SEARCH_SIDECAR_QUERY_SOCK      query socket path (created 0660)
        SEARCH_SIDECAR_ADMIN_SOCK      admin socket path (created 0660)
        SEARCH_SIDECAR_OWNER           the 64 lowercase hex persistent owner
        SEARCH_SIDECAR_SCHEMA          the 64 lowercase hex schema hash
        SEARCH_SIDECAR_QUERY_UIDS      comma separated Linux UIDs for the query socket
        SEARCH_SIDECAR_ADMIN_UIDS      comma separated Linux UIDs for the admin socket
    search-sidecar probe --sock PATH

The serve process binds ``query.sock`` and ``admin.sock`` at the given paths with
mode 0660 and accepts only peers whose ``SO_PEERCRED`` UID is in the matching
allowlist.  The owner is written into the data directory on the first open and
every later ``begin`` must carry that same owner.  The binary is discovered from ``SEARCH_SIDECAR_BIN``,
``$CARGO_TARGET_DIR/{debug,release}/search-sidecar`` or
``rust/search-sidecar/target/{debug,release}/search-sidecar``.  The locked tests
never build Rust: a missing binary is a clean T-18 red, not a skip.

Wire helpers speak the frozen v1 transport (one Content-Length delimited
HTTP/1.1 frame, no URL parameters, no chunked bodies).  ``begin/batch/publish``
use the contract hash chain ``sha256(b"".join(bytes.fromhex(part_sha)))``.
"""

import hashlib
import json
import os
import re
import secrets
import signal
import socket
import stat
import struct
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

import pytest

QUERY_SOCKET = "query.sock"
ADMIN_SOCKET = "admin.sock"
QUERY_BUDGET_MS = 100
ADMIN_BUDGET_MS = 5000
MAX_REPLY_BYTES = 512 * 1024
READY_STALE_S = 2.0
BROADCAST_INTERVAL_S = 0.5
SWITCH_BUDGET_S = 3.0
RID = re.compile(r"[0-9a-f]{32}")
HEX64 = re.compile(r"[0-9a-f]{64}")
LABEL_ENUMS = {
    "method": {"acquire", "search", "rank", "check", "release", "begin", "batch", "delta",
               "publish", "status", "abort", "readyz", "metrics"},
    "kind": {"song", "album", "artist"},
    "outcome": {"ok", "invalid", "denied", "stale", "conflict", "size", "schema", "busy",
                "unready", "corrupt", "deadline"},
    "lane": {"literal", "combination", "pinyin", "typo", "longtail"},
}


def repo_root():
    return Path(__file__).resolve().parents[3]


def schema_hex():
    """The single frozen schema hash shared with the Rust binary."""
    from app.m4_edge.schema import SCHEMA

    return SCHEMA


def sidecar_binary():
    candidates = []
    override = os.environ.get("SEARCH_SIDECAR_BIN")
    if override:
        candidates.append(Path(override))
    target = os.environ.get("CARGO_TARGET_DIR")
    if target:
        for profile in ("debug", "release"):
            candidates.append(Path(target) / profile / "search-sidecar")
    base = repo_root() / "rust" / "search-sidecar" / "target"
    for profile in ("debug", "release"):
        candidates.append(base / profile / "search-sidecar")
    for path in candidates:
        if path.is_file() and os.access(path, os.X_OK):
            return path
    return None


def require_sidecar():
    binary = sidecar_binary()
    if binary is None:
        pytest.fail(MISSING_SIDECAR)
    return binary


@dataclass(frozen=True)
class Reply:
    status: int
    headers: dict
    body: bytes
    sock: str
    target: str

    @property
    def text(self):
        return self.body.decode("utf-8", "replace")

    @property
    def json(self):
        if not self.body:
            return None
        return json.loads(self.text, object_pairs_hook=_unique)


def _unique(pairs):
    value = dict(pairs)
    assert len(value) == len(pairs), "duplicate JSON keys are forbidden"
    return value


def _recv_until(sock, marker, deadline):
    data = bytearray()
    while marker not in data:
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("sidecar response deadline")
        sock.settimeout(left)
        chunk = sock.recv(65536)
        if not chunk:
            raise ConnectionError("sidecar closed the connection")
        data.extend(chunk)
        if len(data) > MAX_REPLY_BYTES + 8192:
            raise AssertionError("sidecar reply exceeded the 512 KiB bound")
    return bytes(data)


def uds_request(path, method, target, body=None, *, timeout=5.0):
    """One strict v1 frame over a Linux UDS; returns a parsed :class:`Reply`."""
    payload = b"" if body is None else json.dumps(
        body, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
    assert isinstance(target, str) and target.startswith("/") and "?" not in target
    accept = "Accept: text/plain; version=0.0.4\r\n" if target == "/metrics" else ""
    header = (
        f"{method} {target} HTTP/1.1\r\n"
        f"Host: localhost\r\n{accept}"
        "Content-Type: application/json\r\n"
        f"Content-Length: {len(payload)}\r\n\r\n"
    ).encode()
    deadline = time.monotonic() + timeout
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(timeout)
        sock.connect(str(path))
        sock.sendall(header + payload)
        raw = _recv_until(sock, b"\r\n\r\n", deadline)
        head, _, body = raw.partition(b"\r\n\r\n")
        lines = head.decode("ascii").split("\r\n")
        match = re.fullmatch(r"HTTP/1\.1 ([0-9]{3}) [ -~]*", lines[0])
        assert match, f"malformed status line: {lines[0]!r}"
        status = int(match.group(1))
        headers = {}
        for line in lines[1:]:
            name, sep, value = line.partition(":")
            assert sep and name.lower() not in headers, f"bad duplicate header {line!r}"
            headers[name.strip().lower()] = value.strip()
        length = int(headers.get("content-length", "0"))
        assert length <= MAX_REPLY_BYTES, f"{target} reply length {length}"
        data = bytearray(body)
        while len(data) < length:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("sidecar body deadline")
            sock.settimeout(left)
            chunk = sock.recv(min(65536, length - len(data)))
            if not chunk:
                raise ConnectionError("sidecar closed during body")
            data.extend(chunk)
    assert "transfer-encoding" not in headers and "content-encoding" not in headers
    return Reply(status, headers, bytes(data[:length]), str(path), target)


def call(path, route, *, admin=False, budget_ms=None, **fields):
    budget = ADMIN_BUDGET_MS if admin else QUERY_BUDGET_MS
    if budget_ms is not None:
        budget = budget_ms
    envelope = {"v": 1, "rid": secrets.token_hex(16), "budget_ms": budget}
    envelope.update(fields)
    reply = uds_request(path, "POST", route, envelope)
    if reply.json is not None:
        assert reply.json.get("rid") in (None, envelope["rid"]), route
    if reply.status == 200:
        assert reply.json["rid"] == envelope["rid"], route
    return reply


def assert_ok(reply):
    assert reply.status == 200, f"{reply.target} -> {reply.status} {reply.text[:300]}"
    assert reply.json is not None
    return reply.json


def readyz(sidecar, timeout=5.0):
    return uds_request(sidecar.query_path, "GET", "/readyz", timeout=timeout).json


def metrics(sidecar):
    return uds_request(sidecar.query_path, "GET", "/metrics")


def peer_credentials(path):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(2.0)
        sock.connect(str(path))
        pid, uid, gid = struct.unpack(
            "3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    return pid, uid, gid


class Sidecar:
    """Owns one ``search-sidecar serve`` process and its two private sockets."""

    def __init__(self, binary, root, *, uid_allowlist=None, owner=None, env=None):
        self.binary = Path(binary)
        self.root = Path(root)
        self.run_dir = self.root / "run"
        self.data_dir = self.root / "data"
        self.query_path = self.run_dir / QUERY_SOCKET
        self.admin_path = self.run_dir / ADMIN_SOCKET
        self.uid_allowlist = uid_allowlist
        self.owner = owner or secrets.token_hex(32)
        self.extra_env = dict(env or {})
        self.proc = None
        self._stderr = None

    def start(self, *, wait_ready=True, timeout=15.0):
        self.run_dir.mkdir(mode=0o750, parents=True, exist_ok=True)
        os.chmod(self.run_dir, 0o750)
        self.data_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        allow = self.uid_allowlist
        if allow is None:
            allow = str(os.geteuid())
        if isinstance(allow, (tuple, list, set)):
            allow = ",".join(str(v) for v in allow)
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "SEARCH_SIDECAR_DATA_DIR": str(self.data_dir),
            "SEARCH_SIDECAR_QUERY_SOCK": str(self.query_path),
            "SEARCH_SIDECAR_ADMIN_SOCK": str(self.admin_path),
            "SEARCH_SIDECAR_OWNER": self.owner,
            "SEARCH_SIDECAR_SCHEMA": schema_hex(),
            "SEARCH_SIDECAR_QUERY_UIDS": allow,
            "SEARCH_SIDECAR_ADMIN_UIDS": allow,
            "RUST_BACKTRACE": "1",
        }
        env.update(self.extra_env)
        self._stderr = (self.root / "sidecar.err").open("wb")
        self.proc = subprocess.Popen(
            [str(self.binary), "serve"], env=env, stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=self._stderr, close_fds=True,
            start_new_session=True,
        )
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                break
            if (self.query_path.exists() and self.admin_path.exists()
                    and (not wait_ready or self._ready(deadline))):
                return self
            time.sleep(0.02)
        self.fail("sidecar did not become ready")

    def _ready(self, deadline):
        try:
            reply = readyz(self, timeout=max(0.05, deadline - time.monotonic()))
            return isinstance(reply, dict) and reply.get("v") == 1
        except (OSError, ValueError, TimeoutError, ConnectionError):
            return False

    def stderr_tail(self, limit=4000):
        try:
            return (self.root / "sidecar.err").read_text("utf-8", "replace")[-limit:]
        except OSError:
            return ""

    def fail(self, message):
        code = None if self.proc is None else self.proc.poll()
        self.stop()
        pytest.fail(f"{message} (exit={code}); stderr: {self.stderr_tail()}")

    def kill(self):
        if self.proc is not None and self.proc.poll() is None:
            os.kill(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=10)
        if self._stderr is not None:
            self._stderr.close()
            self._stderr = None

    def stop(self):
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=5)
            if self._stderr is not None:
                self._stderr.close()
                self._stderr = None

    def restart(self, *, wait_ready=True, timeout=15.0):
        self.stop()
        for name in (QUERY_SOCKET, ADMIN_SOCKET):
            Path(self.run_dir, name).unlink(missing_ok=True)
        self.proc = None
        return self.start(wait_ready=wait_ready, timeout=timeout)

    def assert_sockets(self):
        assert stat.S_IMODE(self.run_dir.stat().st_mode) == 0o750, \
            "run directory must be 0750"
        for path in (self.query_path, self.admin_path):
            assert path.exists(), path
            mode = stat.S_IMODE(path.stat().st_mode)
            assert mode == 0o660, f"{path.name} mode {mode:04o}"
            assert path.stat().st_uid == os.geteuid()

    def close(self):
        self.stop()

    def __enter__(self):
        return self.start()

    def __exit__(self, *_exc):
        self.close()


MISSING_SIDECAR = (
    "T-18 missing 'search-sidecar serve': no executable at "
    "$CARGO_TARGET_DIR/{debug,release}/search-sidecar or "
    "rust/search-sidecar/target/{debug,release}/search-sidecar; "
    "the locked E2E suite only runs against the real Rust binary"
)


class _Unavailable:
    """Stand-in for the sidecar fixture so the red lands inside the test body."""

    def __getattr__(self, name):
        raise AssertionError(MISSING_SIDECAR)


@pytest.fixture
def sidecar(tmp_path):
    binary = sidecar_binary()
    if binary is None:
        yield _Unavailable()
        return
    process = Sidecar(binary, tmp_path).start()
    try:
        yield process
    finally:
        process.close()


def key(kind, ident):
    return {"kind": kind, "id": ident}


def doc(kind, ident, *, library="1", name="晴天", instance=None, edges=(), **extra):
    value = {
        "key": key(kind, ident),
        "library": library,
        "instance": ident if instance is None else instance,
        "name": name,
        "aliases": [],
        "genres": [],
        "year": None,
        "duration_ms": None,
        "version": "unknown",
        "mbid": None,
        "isrc": None,
        "edges": list(edges),
    }
    value.update(extra)
    return value


def edge(to_kind, to_id, role="primary"):
    return {"to": key(to_kind, to_id), "role": role, "relation": to_id}


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False).encode()


def part_sha(rows):
    return hashlib.sha256(encode(rows)).hexdigest()


def chain_digest(hashes):
    return hashlib.sha256(b"".join(bytes.fromhex(h) for h in hashes)).hexdigest()


def begin(sidecar, gen, *, parent=None, base_seq=0, owner=None):
    body = assert_ok(call(
        sidecar.admin_path, "/v1/begin", admin=True, gen=gen, parent=parent,
        base_seq=base_seq, schema=schema_hex(),
        owner=owner or sidecar.owner))
    return body["tx"]


def sidecar_owner_for(settings):
    """The owner a real Python search backend binds to its data directory.

    ``TantivySidecarBackend`` derives this from the frozen source identity and
    sends it on every ``begin``; a manually started sidecar must share it.
    """
    from app.search_backend import create_search_backend

    backend = create_search_backend(settings)
    try:
        return backend.source_identity.source_key
    finally:
        backend.close()


def send_batch(sidecar, tx, part, rows):
    digest = part_sha(rows)
    body = assert_ok(call(
        sidecar.admin_path, "/v1/batch", admin=True, tx=tx, part=part,
        sha256=digest, rows=rows))
    assert body["next_part"] == part + 1
    return digest


def publish(sidecar, tx, hashes, *, parent=None, through=0, counts=(0, 0, 0)):
    return assert_ok(call(
        sidecar.admin_path, "/v1/publish", admin=True, tx=tx, parent=parent,
        through=through, counts=list(counts), digest=chain_digest(hashes)))


def build_generation(sidecar, rows, *, parts=1, gen=None, parent=None, base_seq=0,
                     through=0, counts=None):
    """Publish one generation from rows split into ``parts`` sequential batches."""
    gen = gen or secrets.token_hex(16)
    tx = begin(sidecar, gen, parent=parent, base_seq=base_seq)
    assert rows, "a generation needs at least one document"
    width = max(1, (len(rows) + parts - 1) // parts)
    hashes = []
    for part, start in enumerate(range(0, len(rows), width)):
        chunk = rows[start:start + width]
        if chunk:
            hashes.append(send_batch(sidecar, tx, part, chunk))
    counts = counts or (
        sum(row["key"]["kind"] == "song" for row in rows),
        sum(row["key"]["kind"] == "album" for row in rows),
        sum(row["key"]["kind"] == "artist" for row in rows),
    )
    reply = publish(sidecar, tx, hashes, parent=parent, through=through, counts=counts)
    return gen, tx, hashes, reply


def acquire(sidecar, gen):
    return assert_ok(call(sidecar.query_path, "/v1/acquire", gen=gen))


def search(sidecar, lease, *, libraries=("1",), kinds=("song",), query="晴天", limit=10,
           min_seq=0, filters=None):
    return assert_ok(call(
        sidecar.query_path, "/v1/search", lease=lease["lease"], gen=lease["gen"],
        min_seq=min_seq, libraries=list(libraries), kinds=list(kinds), q=query,
        filters=filters or {"ids": [], "year_min": None, "year_max": None, "genres": []},
        limit=limit))


def rank(sidecar, lease, accepted):
    return assert_ok(call(
        sidecar.query_path, "/v1/rank", lease=lease["lease"], accepted=accepted))


def check(sidecar, lease, refs):
    return assert_ok(call(
        sidecar.query_path, "/v1/check", lease=lease["lease"], rev=lease["rev"],
        refs=[key(kind, ident) for kind, ident in refs]))


def release(sidecar, lease):
    return call(sidecar.query_path, "/v1/release", lease=lease["lease"])


def metrics_labels(text):
    """Yield ``(name, {label: value})`` for every Prometheus sample."""
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        family, _, sample = line.partition("{")
        if sample:
            labels, _, value = sample.partition("}")
            name = family.strip()
        else:
            name, _, value = line.partition(" ")
            labels = ""
        parsed = dict(re.findall(r'([a-zA-Z_][a-zA-Z0-9_]*)="([^"]*)"', labels))
        yield name.strip(), parsed, value.strip()
