"""Frozen fixtures for the M4 T-16 Python sync/coordinator lock tests.

Nothing here imports ``app.m4_sync``. The test modules delay that import so the
only failure before implementation is ``ModuleNotFoundError`` or a missing
symbol, never a broken fixture.

Two things are frozen by this helper and must stay independent of the code
under test:

* the source rows consumed by the real M3 sources (``app.sync_sources`` and
  ``app.navidrome_db_source``), so the API and DB traversals can be compared
  byte for byte;
* a Linux UDS admin double speaking only the closed v1 transport from
  ``contracts/m4/v1.schema.json`` (integers for rev/seq/from/applied/visible/
  next_part, 5000 ms admin budget, ``v=1`` plus fresh 32-hex ``rid``), with
  drop/reply-loss injection for crash recovery tests.
"""

import http.server
import json
import re
import socketserver
import sqlite3
import threading
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

RID = re.compile(r"[0-9a-f]{32}")
HEX64 = re.compile(r"[0-9a-f]{64}")
ADMIN_BUDGET_MS = 5000
POST_ROUTES = (
    "/v1/begin", "/v1/batch", "/v1/delta", "/v1/publish", "/v1/status", "/v1/abort",
)
FRAME_KEYS = {
    "/v1/begin": {"v", "rid", "budget_ms", "gen", "parent", "base_seq", "schema", "owner"},
    "/v1/batch": {"v", "rid", "budget_ms", "tx", "part", "sha256", "rows"},
    "/v1/delta": {"v", "rid", "budget_ms", "gen", "rev", "from", "events"},
    "/v1/publish": {"v", "rid", "budget_ms", "tx", "parent", "through", "counts", "digest"},
    "/v1/status": {"v", "rid", "budget_ms", "tx"},
    "/v1/abort": {"v", "rid", "budget_ms", "tx"},
}
NANOS = "2026-12-13T04:05:06.123456789Z"


def compact(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _hash(value):
    return sha256(compact(value).encode()).hexdigest()


def _unique(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("duplicate JSON key")
    return value


@dataclass(frozen=True)
class Frame:
    method: str
    target: str
    headers: dict
    body: bytes
    json: object
    rid: str | None
    budget_ms: int | None


def song_row(ident="s1", *, title="夜曲", library=1, album_id="a1", artist_id="ar1",
             album_artist_id="ar1", genres=None, genre=None, year=2005, created=None):
    row = {
        "id": ident, "title": title, "artist": "周杰伦", "album": "叶惠美",
        "libraryId": library, "albumId": album_id, "artistId": artist_id,
        "albumArtistId": album_artist_id, "year": year,
        "createdAt": created or NANOS, "updatedAt": created or NANOS,
    }
    if genres is not None:
        row["genres"] = genres
    if genre is not None:
        row["genre"] = genre
    return row


def album_row(ident="a1", *, name="叶惠美", library=1, artist_id="ar1", created=None):
    return {
        "id": ident, "name": name, "artist": "周杰伦", "artistId": artist_id,
        "libraryId": library, "createdAt": created or NANOS, "updatedAt": created or NANOS,
    }


def artist_row(ident="ar1", *, name="周杰伦", library=1, created=None):
    return {
        "id": ident, "name": name, "libraryId": library,
        "createdAt": created or NANOS, "updatedAt": created or NANOS,
    }


def api_sections():
    """One library, one artist, two albums, two songs.

    ``s1`` carries a 0.64.2 genres object array, ``s2`` a blank scalar
    ``genre``; both must project to the same stream as the SQLite source.
    The dual-source fixture keeps one genre because Navidrome's SQLite
    ``media_file.genre`` column is scalar; multiple API genres are covered
    by the API-only assertion in ``test_sync_projection.py``.
    """
    return {
        "song": [
            song_row("s1", genres=[{"id": "g1", "name": "流行"}]),
            song_row("s2", title="稻香", album_id="a2", genre="   ", year=2008),
        ],
        "album": [album_row("a1"), album_row("a2", name="魔杰座")],
        "artist": [artist_row("ar1")],
    }


def build_navidrome_db(path, sections=None):
    """Minimal Navidrome catalog with the columns the DB source whitelists."""
    sections = sections or api_sections()
    path = Path(path)
    connection = sqlite3.connect(path)
    try:
        connection.executescript(
            """
            CREATE TABLE library (id INTEGER PRIMARY KEY, name TEXT);
            CREATE TABLE artist (id TEXT PRIMARY KEY, name TEXT, sort_name TEXT,
                                 mbid TEXT, library_id INTEGER);
            CREATE TABLE album (id TEXT PRIMARY KEY, name TEXT, artist TEXT, artist_id TEXT,
                                library_id INTEGER);
            CREATE TABLE media_file (
                id TEXT PRIMARY KEY, title TEXT, artist TEXT, album TEXT, subtitle TEXT,
                album_id TEXT, artist_id TEXT, album_artist_id TEXT, library_id INTEGER,
                missing INTEGER DEFAULT 0, year INTEGER, genre TEXT, updated_at TEXT);
            INSERT INTO library VALUES (1, 'Music');
            """
        )
        for row in sections["artist"]:
            connection.execute(
                "INSERT INTO artist (id,name,library_id) VALUES (?,?,?)",
                (row["id"], row["name"], row.get("libraryId")),
            )
        for row in sections["album"]:
            connection.execute(
                "INSERT INTO album (id,name,artist,artist_id,library_id) VALUES (?,?,?,?,?)",
                (row["id"], row["name"], row.get("artist", ""), row.get("artistId"),
                 row.get("libraryId")),
            )
        for row in sections["song"]:
            genre = row.get("genre")
            if genre is None and row.get("genres"):
                genre = row["genres"][0]["name"]
            connection.execute(
                "INSERT INTO media_file (id,title,artist,album,album_id,artist_id,"
                "album_artist_id,library_id,year,genre,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (row["id"], row.get("title", ""), row.get("artist", ""), row.get("album", ""),
                 row.get("albumId"), row.get("artistId"), row.get("albumArtistId"),
                 row.get("libraryId"), row.get("year"), genre, row.get("updatedAt")),
            )
        connection.commit()
    finally:
        connection.close()
    return path


async def collect_api(sections=None):
    """Read the real API source end to end, through a mock HTTP transport."""
    import httpx

    from app.sync_sources import NavidromeApiSyncSource

    sections = sections or api_sections()

    def handler(request):
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json={"token": "token"})
        kind = request.url.path.rsplit("/", 1)[-1]
        page = sections[kind]
        return httpx.Response(200, json=page, headers={"x-total-count": str(len(page))})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    source = NavidromeApiSyncSource("http://nav.example", "user", "secret", client=client)
    try:
        records, edges = [], []
        async for batch in source.iter_full_batches():
            records.extend((*batch.songs, *batch.albums, *batch.artists))
            edges.extend(batch.artist_edges)
        return records, edges
    finally:
        await client.aclose()


async def collect_db(path):
    """Read the real SQLite source end to end."""
    from app.navidrome_db_source import NavidromeDbSyncSource

    source = NavidromeDbSyncSource(path)
    records, edges = [], []
    async for batch in source.iter_catalog_batches():
        records.extend((*batch.songs, *batch.albums, *batch.artists))
        edges.extend(batch.artist_edges)
    return records, edges


class _Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        return

    def do_GET(self):
        self.server.owner._serve(self, body=None)

    def do_POST(self):
        length = self.headers.get("Content-Length")
        if length is None or "Transfer-Encoding" in self.headers:
            self.server.owner.frames.append(
                Frame("POST", self.path, dict(self.headers.items()), b"", None, None, None)
            )
            self._reply(400, {"v": 1, "rid": None, "error": "invalid"})
            return
        body = self.rfile.read(int(length))
        self.server.owner._serve(self, body=body)

    def _reply(self, status, payload):
        raw = compact(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _drop(self):
        self.close_connection = True


class _UnixServer(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True
    allow_reuse_address = True


class FakeAdmin:
    """Threaded admin-socket double; scripts replies and records every frame."""

    def __init__(self, directory, name="admin.sock"):
        self.path = Path(directory) / name
        self.frames = []
        self.failures = {}
        self.txs = {}
        self.generations = {}
        self._counter = 0
        self._lock = threading.RLock()
        self._server = None
        self._thread = None

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._server = _UnixServer(str(self.path), _Handler)
        self._server.owner = self
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)
        return False

    def frames_for(self, target):
        return [frame for frame in self.frames if frame.target == target]

    def fail(self, target, mode, count=1):
        """mode: ``drop`` (before handling) or ``drop_after`` (reply lost)."""
        self.failures[target] = [mode, count]

    def _consume_failure(self, target):
        plan = self.failures.get(target)
        if not plan or plan[1] <= 0:
            return None
        plan[1] -= 1
        return plan[0]

    def _serve(self, handler, *, body):
        target = handler.path
        method = handler.command
        envelope = None
        if body is not None:
            try:
                envelope = json.loads(body, object_pairs_hook=_unique)
            except ValueError:
                envelope = None
        frame = Frame(method, target, dict(handler.headers.items()), body or b"", envelope,
                      envelope.get("rid") if isinstance(envelope, dict) else None,
                      envelope.get("budget_ms") if isinstance(envelope, dict) else None)
        with self._lock:
            self.frames.append(frame)
            mode = self._consume_failure(target)
        if mode == "drop":
            handler._drop()
            return
        if mode == "conflict":
            handler._reply(409, {"v": 1, "rid": frame.rid, "error": "stale"})
            return
        status, payload = self._route(target, envelope)
        if mode == "drop_after":
            handler._drop()
            return
        handler._reply(status, payload)

    def _route(self, target, envelope):
        if target not in POST_ROUTES:
            return 404, {"v": 1, "rid": None, "error": "invalid"}
        rid = envelope.get("rid") if isinstance(envelope, dict) else None
        problem = self._check_envelope(target, envelope)
        if problem is not None:
            return 400, {"v": 1, "rid": rid, "error": problem}
        handler = getattr(self, "_" + target.rsplit("/", 1)[-1])
        return handler(envelope)

    @staticmethod
    def _check_envelope(target, envelope):
        if not isinstance(envelope, dict) or set(envelope) != FRAME_KEYS[target]:
            return "invalid"
        if envelope.get("v") != 1:
            return "invalid"
        rid = envelope.get("rid")
        if not isinstance(rid, str) or not RID.fullmatch(rid):
            return "invalid"
        budget = envelope.get("budget_ms")
        if type(budget) is not int or not 0 <= budget <= ADMIN_BUDGET_MS:
            return "invalid"
        return None

    def _conflict(self, rid, error="conflict"):
        return 409, {"v": 1, "rid": rid, "error": error}

    def _begin(self, envelope):
        gen = envelope["gen"]
        parent = envelope["parent"]
        base_seq = envelope["base_seq"]
        if (not isinstance(gen, str) or not gen or (parent is not None and not isinstance(parent, str))
                or type(base_seq) is not int or base_seq < 0
                or not isinstance(envelope["schema"], str) or not HEX64.fullmatch(envelope["schema"])
                or not isinstance(envelope["owner"], str) or not HEX64.fullmatch(envelope["owner"])):
            return 400, {"v": 1, "rid": envelope["rid"], "error": "invalid"}
        if gen in self.generations:
            tx = self.generations[gen]
            state = self.txs[tx]
            if (state["parent"], state["base_seq"]) != (parent, base_seq):
                return self._conflict(envelope["rid"])
            return 200, {"v": 1, "rid": envelope["rid"], "tx": tx}
        self._counter += 1
        tx = f"tx{self._counter}"
        self.generations[gen] = tx
        self.txs[tx] = {
            "gen": gen, "parent": parent, "base_seq": base_seq, "next_part": 0,
            "parts": [], "digest": sha256(b"").hexdigest(), "state": "building",
            "revision": 0, "last_events": None, "last_reply": None, "through": None,
        }
        return 200, {"v": 1, "rid": envelope["rid"], "tx": tx}

    def _state_for(self, tx):
        state = self.txs.get(tx)
        if state is None:
            return None
        return state

    def _batch(self, envelope):
        state = self._state_for(envelope["tx"])
        if state is None or state["state"] != "building":
            return self._conflict(envelope["rid"], "stale")
        part = envelope["part"]
        rows = envelope["rows"]
        digest = envelope["sha256"]
        if (type(part) is not int or not isinstance(rows, list) or not 1 <= len(rows) <= 2048
                or not isinstance(digest, str) or not HEX64.fullmatch(digest)):
            return 400, {"v": 1, "rid": envelope["rid"], "error": "invalid"}
        if _hash(rows) != digest:
            return 400, {"v": 1, "rid": envelope["rid"], "error": "schema"}
        if part < state["next_part"]:
            stored = state["parts"][part]
            if stored[0] != digest:
                return self._conflict(envelope["rid"])
            return 200, {"v": 1, "rid": envelope["rid"], "next_part": part + 1}
        if part != state["next_part"]:
            return self._conflict(envelope["rid"], "stale")
        state["parts"].append((digest, rows))
        state["digest"] = sha256(
            b"".join(bytes.fromhex(item[0]) for item in state["parts"])
        ).hexdigest()
        state["next_part"] = part + 1
        return 200, {"v": 1, "rid": envelope["rid"], "next_part": part + 1}

    def _delta(self, envelope):
        gen = envelope["gen"]
        tx = self.generations.get(gen)
        state = self._state_for(tx) if tx else None
        if state is None or state["state"] != "building":
            return self._conflict(envelope["rid"], "stale")
        events = envelope["events"]
        start = envelope["from"]
        revision = envelope["rev"]
        if (type(revision) is not int or type(start) is not int or not isinstance(events, list)
                or not 1 <= len(events) <= 512):
            return 400, {"v": 1, "rid": envelope["rid"], "error": "invalid"}
        if any(type(event.get("seq")) is not int for event in events):
            return 400, {"v": 1, "rid": envelope["rid"], "error": "invalid"}
        if [event["seq"] for event in events] != list(range(start, start + len(events))):
            return 400, {"v": 1, "rid": envelope["rid"], "error": "invalid"}
        if state["last_events"] == (revision, start, events):
            return 200, {"v": 1, "rid": envelope["rid"], **state["last_reply"]}
        if revision != state["revision"] + 1:
            return self._conflict(envelope["rid"], "stale")
        state["revision"] = revision
        state["last_events"] = (revision, start, events)
        state["last_reply"] = {"applied": len(events), "visible": start + len(events)}
        return 200, {"v": 1, "rid": envelope["rid"], **state["last_reply"]}

    def _publish(self, envelope):
        state = self._state_for(envelope["tx"])
        if state is None or state["state"] != "building":
            return self._conflict(envelope["rid"], "stale")
        through = envelope["through"]
        counts = envelope["counts"]
        digest = envelope["digest"]
        if (type(through) is not int or through < 0 or not isinstance(counts, list)
                or len(counts) != 3 or any(type(item) is not int or item < 0 for item in counts)
                or not isinstance(digest, str) or not HEX64.fullmatch(digest)):
            return 400, {"v": 1, "rid": envelope["rid"], "error": "invalid"}
        if digest != state["digest"]:
            return self._conflict(envelope["rid"])
        state["state"] = "published"
        state["through"] = through
        return 200, {"v": 1, "rid": envelope["rid"], "gen": state["gen"], "visible": through}

    def _status(self, envelope):
        state = self._state_for(envelope["tx"])
        if state is None:
            return self._conflict(envelope["rid"], "stale")
        return 200, {"v": 1, "rid": envelope["rid"], "next_part": state["next_part"],
                     "digest": state["digest"], "state": state["state"]}

    def _abort(self, envelope):
        state = self._state_for(envelope["tx"])
        if state is None:
            return self._conflict(envelope["rid"], "stale")
        state["state"] = "aborted"
        return 200, {"v": 1, "rid": envelope["rid"], "aborted": True}


def assert_frame_discipline(frames):
    """Every admin frame is a legal v1 request with a fresh rid and 5 s budget."""
    seen = set()
    for frame in frames:
        assert frame.method == "POST", frame.method
        assert frame.target in POST_ROUTES, frame.target
        assert "?" not in frame.target, frame.target
        assert set(frame.json or {}) == FRAME_KEYS[frame.target], frame.json
        assert frame.json["v"] == 1, frame.json
        assert frame.json["rid"] == frame.rid and RID.fullmatch(frame.rid), frame.rid
        assert frame.rid not in seen, "rid must be fresh per RPC"
        seen.add(frame.rid)
        assert type(frame.budget_ms) is int and 0 <= frame.budget_ms <= ADMIN_BUDGET_MS
        assert frame.headers.get("Content-Length") == str(len(frame.body))
        assert frame.headers.get("Content-Type") == "application/json"
