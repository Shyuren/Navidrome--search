"""Navidrome 0.64.2 HTTP double and the Edge application harness.

Only network and catalog candidates are controlled: the real proxy handlers,
authorization, hydration and response assembly run. Native and Subsonic
payloads are rendered through the project's own codec so the double cannot
drift from the frozen wire shapes.
"""

from contextlib import asynccontextmanager

import httpx

KINDS = ("song", "album", "artist")
CREDS = {"u": "caller", "t": "token", "s": "salt", "c": "client", "v": "1.16.1"}
NAMESPACE = "http://subsonic.org/restapi"


def meta():
    from app.subsonic_contract import Meta

    return Meta(status="ok", version="1.16.1", type="navidrome",
                server_version="0.64.2", open_subsonic=True, namespace=NAMESPACE)


def serialize(group, fmt="json"):
    from app.subsonic_codec import serialize as encode

    tags = {"artist": "ArtistID3", "album": "AlbumID3", "song": "Child"}
    return encode(meta(), group, fmt, tags)


def song_row(ident="s1", *, library=1, title="晴天", album="叶惠美", album_id="a1",
             artist="周杰伦", artist_id="ar1", **extra):
    return {"id": ident, "title": title, "album": album, "albumId": album_id,
            "artist": artist, "artistId": artist_id, "isDir": False,
            "musicFolderId": str(library), "duration": 269,
            "artists": [{"id": artist_id, "role": "main"}],
            "starred": "2024-01-02T03:04:05Z", "userRating": 5, "playCount": 7,
            **extra}


def album_row(ident="a1", *, library=1, name="叶惠美", artist="周杰伦",
              artist_id="ar1", **extra):
    return {"id": ident, "name": name, "artist": artist, "artistId": artist_id,
            "isDir": True, "musicFolderId": str(library), "year": 2003,
            "starred": "2024-01-02T03:04:05Z", "userRating": 4, "playCount": 9,
            **extra}


def artist_row(ident="ar1", *, library=1, name="周杰伦", **extra):
    return {"id": ident, "name": name, "musicFolderId": str(library),
            "starred": "2024-01-02T03:04:05Z", "userRating": 3, **extra}


class World:
    """Two libraries, one caller, separate baseline search rows."""

    def __init__(self, *, allowed=(1,), rows=None):
        self.libraries = (1, 2)
        self.allowed = tuple(allowed)
        self.folder_plan = []
        self.rows = {
            "song": [song_row("s1", library=1, album_id="a1"),
                     song_row("s2", library=2, album_id="a2", artist_id="ar2"),
                     song_row("s9", library=1, title="龙卷风", album_id="a9")],
            "album": [album_row("a1", library=1), album_row("a2", library=2, artist_id="ar2"),
                      album_row("a9", library=1, name="范特西")],
            "artist": [artist_row("ar1", library=1), artist_row("ar2", library=2)],
        }
        if rows:
            self.rows.update(rows)
        # Baseline (pass-through) results differ from the hydrated rows so a
        # leaked partial enhancement is distinguishable.
        self.search_rows = {
            "song": [song_row("baseline-song", library=1, title="基线")],
            "album": [album_row("baseline-album", library=1, name="基线")],
            "artist": [artist_row("baseline-artist", library=1, name="基线")],
        }
        self.native_status = None
        self.subsonic_status = None
        self.fail_reads = 0
        self.keepalives = 0

    def folders(self):
        if self.folder_plan:
            self._last_folder = tuple(self.folder_plan.pop(0))
            return self._last_folder
        if getattr(self, "_last_folder", None) is not None:
            return self._last_folder
        return self.allowed

    def rows_for(self, kind, ids):
        table = self.rows[kind]
        by_id = {row["id"]: row for row in table}
        return [by_id[value] for value in ids
                if value in by_id and self.visible(by_id[value])]

    def visible(self, row):
        library = row.get("musicFolderId")
        return library is None or str(library) in {str(value) for value in self.allowed}


class Upstream:
    """httpx.MockTransport handler for the six entry points."""

    def __init__(self, world=None):
        self.world = world or World()
        self.calls = []
        self.id_batches = []
        self.object_reads = []
        self.folder_reads = []
        self.baseline_reads = []
        self.second_batch = None
        self._id_calls = {}

    def __call__(self, request):
        path = request.url.path.rstrip("/") or "/"
        self.calls.append(request)
        if path == "/api/keepalive":
            self.world.keepalives += 1
            return httpx.Response(200, json=[])
        if path.startswith("/api/"):
            return self._native(path.rsplit("/", 1)[-1], request)
        if path.startswith("/rest/"):
            return self._subsonic(path.rsplit("/", 1)[-1].removesuffix(".view"), request)
        return httpx.Response(404, json={"error": "not_found"})

    def _native(self, kind, request):
        if kind not in KINDS:
            return httpx.Response(404, json={"error": "not_found"})
        if self.world.native_status:
            return httpx.Response(self.world.native_status, json={"error": "denied"})
        ids = request.url.params.get_list("id")
        if ids:
            self.id_batches.append((kind, tuple(ids)))
            rows = self.world.rows_for(kind, ids)
            calls = self._id_calls.get(kind, 0)
            self._id_calls[kind] = calls + 1
            if calls >= 1 and self.second_batch is not None:
                rows = self.second_batch(kind, rows)
            if self.world.fail_reads:
                self.world.fail_reads -= 1
                return httpx.Response(500, json={"error": "read_failed"})
        else:
            self.baseline_reads.append((kind, tuple(request.url.params.multi_items())))
            rows = list(self.world.search_rows[kind])
        return httpx.Response(200, json=rows, headers={
            "X-Total-Count": str(len(rows)), "Content-Range": "0-19/20"})

    def _subsonic(self, op, request):
        fmt = request.url.params.get("f", "json")
        if self.world.subsonic_status:
            return httpx.Response(self.world.subsonic_status, content=b"denied")
        if op == "getMusicFolders":
            allowed = self.world.folders()
            self.folder_reads.append(allowed)
            rows = [{"id": str(value), "name": f"Library {value}"} for value in allowed]
            wire = serialize({"musicFolders": {"musicFolder": rows}}, fmt)
            return httpx.Response(200, content=wire.body, headers=dict(wire.headers))
        if op in {"getSong", "getAlbum", "getArtist"}:
            ident = request.url.params.get("id", "")
            kind = op[3:].lower()
            rows = self.world.rows_for(kind, [ident])
            self.object_reads.append((kind, ident))
            if not rows:
                return httpx.Response(404, content=b"")
            group = {kind: rows[0]}
            if kind == "album":
                group["song"] = [
                    row for row in self.world.rows["song"]
                    if row.get("albumId") == ident and self.world.visible(row)
                ]
            wire = serialize(group, fmt)
            return httpx.Response(200, content=wire.body, headers=dict(wire.headers))
        if op in {"search", "search2", "search3"}:
            self.baseline_reads.append((op, tuple(request.url.params.multi_items())))
            groups = {}
            for kind in KINDS:
                rows = []
                for row in self.world.search_rows[kind]:
                    payload = dict(row)
                    payload.pop("musicFolderId", None)
                    rows.append(payload)
                groups[kind] = rows
            key = {"search": "searchResult", "search2": "searchResult2",
                   "search3": "searchResult3"}[op]
            wire = serialize({key: groups}, fmt)
            return httpx.Response(200, content=wire.body, headers=dict(wire.headers))
        return httpx.Response(404, content=b"")


def subsonic_query(op="search3", *, fmt="json", method="GET", extra=(), creds=CREDS):
    pairs = [(k, v) for k, v in creds.items()] + [("query", "晴天"), ("f", fmt)]
    pairs.extend(extra)
    return op, method, pairs


def settings_values(tmp_path, sidecar, **overrides):
    values = {
        "navidrome_url": "http://upstream",
        "index_db_path": str(tmp_path / "index.db"),
        "ai_alias_cache_path": str(tmp_path / "aliases.db"),
        "search_backend": "tantivy_sidecar",
        "search_sidecar_socket": str(sidecar.query_path),
        "native_search_mode": "ids",
        "subsonic_search_mode": "ids",
        "native_search_entity_allowlist": KINDS,
        "subsonic_methods": ("search", "search2", "search3"),
        "search_enhancement_timeout_seconds": 0.8,
        "local_query_timeout_seconds": 0.5,
        "max_concurrent_searches": 4,
    }
    values.update(overrides)
    return values


def make_settings(tmp_path, sidecar, **overrides):
    from app.config import Settings

    return Settings(**settings_values(tmp_path, sidecar, **overrides))


@asynccontextmanager
async def edge_client(tmp_path, sidecar, upstream, **overrides):
    """Real proxy app with the sidecar backend and a mocked Navidrome."""
    from app.proxy import create_app

    settings = make_settings(tmp_path, sidecar, **overrides)
    app = create_app(settings, transport=httpx.MockTransport(upstream))
    app.state.m3_managed = True
    # Route epoch published by the coordinator; a stale CheckReply is a drop.
    app.state.m3_epoch = 1
    async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://proxy",
            headers={"x-nd-authorization": "Bearer caller-A",
                     "cookie": "session=caller-secret"}) as client:
        yield client, app
