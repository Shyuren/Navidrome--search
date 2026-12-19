"""Bounded catalog batches from Navidrome's public metadata APIs."""

import asyncio
import hashlib
import json
import re
import secrets
import sqlite3
import tempfile
import time
import zlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, closing
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Protocol
from urllib.parse import urlsplit

import httpx

from app.catalog_models import (
    AlbumProjection,
    ArtistEdge,
    ArtistProjection,
    SongProjection,
    SourceIdentity,
)
from app.catalog_schema import NORMALIZER_VERSION

USER_AGENT = "NavidromeSearchProxy/1.0"


def _created_key(row, entity_id):
    from app.catalog_delta import stamp_time

    # Preserve ID-only rows and legacy decimal sort tokens. A traversal
    # cannot switch between these and timestamp ordering.
    if "createdAt" not in row and "created_at" not in row:
        return None, entity_id
    value = _field(row, "created_at", "createdAt")
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,19}", value):
        return value, entity_id
    return stamp_time(value), entity_id


class CatalogDigest:
    """A resumable hash chain over projected records and role evidence."""

    def __init__(self, state=None):
        self.state = bytes.fromhex(state) if state else bytes(32)
        if len(self.state) != 32:
            raise ValueError("Invalid catalog digest state")

    def update(self, value):
        self.state = hashlib.sha256(self.state + value).digest()

    def hexdigest(self):
        return self.state.hex()


def batch_digest(batch, digest):
    for kind, records in (("song", batch.songs), ("album", batch.albums),
                          ("artist", batch.artists), ("edge", batch.artist_edges)):
        for record in records:
            digest.update(json.dumps((kind, asdict(record)), sort_keys=True).encode())


class Inventory:
    """Disk-backed distinct source identities, including non-public rows."""

    def __init__(self, db):
        self.db = db
        db.execute("CREATE TABLE inventory(kind TEXT, id TEXT, library INTEGER, "
                   "PRIMARY KEY(kind,id,library)) WITHOUT ROWID")

    def add(self, kind, ident, library):
        # Preserve unscoped records separately from any authorized library.
        self.db.execute("INSERT OR IGNORE INTO inventory VALUES(?,?,?)",
                        (kind, ident, library if library is not None else -1))

    def summary(self, source_key, libraries):
        counts = dict.fromkeys(("song", "album", "artist"), 0)
        digest = CatalogDigest()
        digest.update(json.dumps([source_key, sorted(libraries)]).encode())
        previous = None
        for kind, ident, library in self.db.execute(
            "SELECT kind,id,library FROM inventory ORDER BY kind,id,library"
        ):
            if previous != (kind, ident):
                counts[kind] += 1
                previous = kind, ident
            digest.update(json.dumps([kind, ident, library]).encode())
        return counts, digest.hexdigest()


@dataclass(frozen=True)
class SyncCapabilities:
    incremental: bool = True
    resumable: bool = True
    library_artist: bool = False
    album_enumeration: bool = False
    artist_enumeration: bool = False


@dataclass(frozen=True)
class SyncBatch:
    songs: tuple[SongProjection, ...] = ()
    albums: tuple[AlbumProjection, ...] = ()
    artists: tuple[ArtistProjection, ...] = ()
    artist_edges: tuple[ArtistEdge, ...] = ()
    checkpoint: dict = field(default_factory=dict)
    complete: bool = False


class CatalogSyncSource(Protocol):
    def source_proof(self) -> dict: ...

    async def probe_identity(self) -> tuple[SourceIdentity, SyncCapabilities]: ...

    def iter_full_batches(self, checkpoint=None) -> AsyncIterator[SyncBatch]: ...

    def iter_incremental_batches(
        self, since_checkpoint=None, **kwargs,
    ) -> AsyncIterator[SyncBatch]: ...


def version_tags(title: str, subtitle: str = "") -> tuple[str, ...]:
    text = f"{title} {subtitle}"
    return tuple(tag for tag in ("live", "instrumental", "karaoke", "remix", "cover")
                 if re.search(rf"(?<![a-z]){tag}(?![a-z])", text, re.IGNORECASE))


def _field(row, snake, camel=None):
    return row.get(camel or snake, row.get(snake))


def source_id(value):
    if type(value) is int:
        value = str(value)
    if not isinstance(value, str) or not value.strip() or len(value) > 255:
        raise ValueError("Invalid source ID")
    return value


def validate_projection(record):
    values = asdict(record)
    for key, value in values.items():
        if key in {"song_id", "album_id", "artist_id"}:
            if value is not None:
                source_id(value)
        elif key in {"library_id", "disc_number", "track_number", "year", "duration_ms",
                     "total_tracks"}:
            maximum = 9999 if key == "year" else 2**53 - 1
            if value is not None and (type(value) is not int or not 0 <= value <= maximum):
                raise ValueError(f"Invalid narrow integer: {key}")
        elif key == "missing":
            if type(value) is not bool:
                raise ValueError("Invalid missing flag")
        elif key in {"genres", "version_tags"}:
            if (not isinstance(value, (tuple, list)) or len(value) > 32
                    or any(not isinstance(item, str) or len(item) > 255 for item in value)):
                raise ValueError(f"Invalid narrow string list: {key}")
        elif value is not None and (not isinstance(value, str) or len(value) > 4096):
            raise ValueError(f"Invalid narrow text: {key}")
    return record


def missing_flag(row):
    value = row.get("missing", False)
    if type(value) not in (bool, int) or value not in (0, 1):
        raise ValueError("Invalid missing flag")
    return bool(value)


def role_edges(row, kind, *, scalar_lists=False):
    """Only documented ID fields establish relations; display names never do."""
    if kind not in {"song", "album"}:
        return ()
    library = _field(row, "library_id", "libraryId")
    result = set()
    fields = (
        ("artist_id", "artistId", "main" if kind == "song" else "album-artist"),
        ("album_artist_id", "albumArtistId", "album-artist"),
        ("featured_artist_ids", "featuredArtistIds", "featured"),
        ("writer_ids", "writerIds", "writer"),
    )
    for snake, camel, role in fields:
        value = _field(row, snake, camel)
        if value is None:
            continue
        is_list = isinstance(value, (tuple, list))
        if snake.endswith("_ids"):
            if not is_list and not scalar_lists:
                raise ValueError(f"Invalid artist ID list: {camel}")
        elif is_list:
            raise ValueError(f"Invalid artist ID: {camel}")
        items = value if is_list else (value,)
        if len(items) > 32:
            raise ValueError("Unbounded artist relation")
        for identity in items:
            result.add(ArtistEdge(source_id(identity), source_id(row["id"]), kind, role, library))
    return tuple(sorted(result, key=lambda edge: (edge.role, edge.artist_id)))


def album_projection(row):
    return validate_projection(AlbumProjection(
        source_id(row["id"]), row.get("name") or "", row.get("artist") or "",
        _field(row, "library_id", "libraryId"), missing_flag(row),
        _field(row, "release_date", "releaseDate"), _field(row, "album_type", "albumType"),
        _field(row, "release_group_mbid", "releaseGroupMbid"),
        _field(row, "total_tracks", "songCount"), row.get("completeness"),
    ))


def artist_projection(row):
    return validate_projection(ArtistProjection(
        source_id(row["id"]), row.get("name") or "", _field(row, "library_id", "libraryId"),
        missing_flag(row), _field(row, "sort_name", "sortName"), row.get("mbid"),
    ))


def _genre_names(row):
    values = row.get("genres")
    if values is None:
        values = row.get("genre")
        if values is None:
            return ()
        if not isinstance(values, str):
            raise ValueError("Invalid genre")
    if isinstance(values, str):
        values = (values,) if values.strip() else ()
    if not isinstance(values, (list, tuple)) or len(values) > 32:
        raise ValueError("Invalid genres container")
    objects = bool(values) and isinstance(values[0], dict)
    names = {}
    for value in values:
        if objects:
            if not isinstance(value, dict) or value.keys() - {"name", "id"}:
                raise ValueError("Invalid genre object")
            if "id" in value:
                if not isinstance(value["id"], str):
                    raise ValueError("Invalid genre ID")
                source_id(value["id"])
            value = value.get("name")
        if not isinstance(value, str) or len(value) > 255 or not value.strip():
            raise ValueError("Invalid genre name")
        names[value.strip()] = None
    return tuple(names)


def song_projection(row: dict) -> SongProjection:
    duration = row.get("duration")
    if duration is not None and (type(duration) not in (int, float) or not 0 <= duration < 2**43):
        raise ValueError("Invalid duration seconds")
    if not isinstance(row.get("title", ""), str) or not isinstance(row.get("subtitle", ""), str):
        raise TypeError("Invalid title or subtitle")
    return validate_projection(SongProjection(
        song_id=source_id(row["id"]), title=row.get("title") or "",
        artist=row.get("artist") or "", album=row.get("album") or "",
        library_id=row.get("libraryId") if row.get("libraryId") is not None else row.get("library_id"),
        missing=missing_flag(row),
        version_tags=version_tags(row.get("title") or "", row.get("subtitle") or ""),
        album_id=(source_id(_field(row, "album_id", "albumId"))
                  if _field(row, "album_id", "albumId") is not None else None),
        disc_number=_field(row, "disc_number", "discNumber"),
        track_number=_field(row, "track_number", "trackNumber"), year=row.get("year"),
        duration_ms=(row.get("duration_ms") if "duration_ms" in row else
                     int(row["duration"] * 1000) if row.get("duration") is not None else None),
        genres=_genre_names(row),
        recording_mbid=_field(row, "recording_mbid", "mbid"), isrc=row.get("isrc"),
    ))


class NavidromeApiSyncSource:
    def __init__(self, base_url, username, password, *, client=None, page_size=500,
                 max_page_bytes=16 * 1024 * 1024, dedicated_worker=False):
        if page_size <= 0 or max_page_bytes <= 0:
            raise ValueError("Page limits must be positive")
        self.base_url = base_url.rstrip("/")
        self.username, self.password = username, password
        self.client = client
        self.page_size, self.max_page_bytes = page_size, max_page_bytes
        self.token = None
        self._proof = None
        self._coverage_totals = {}
        self._delta_lock = asyncio.Lock()
        self._delta_next_request = None
        self._delta_clock = None
        self._delta_forbidden = False
        self._dedicated_worker = dedicated_worker
        # Native endpoints live at the server root; Subsonic honors the configured prefix.
        url = urlsplit(self.base_url)
        self.api_url = f"{url.scheme}://{url.netloc}/api"

    @asynccontextmanager
    async def _client(self):
        if self.client is not None:
            yield self.client
        else:
            async with httpx.AsyncClient(trust_env=False, timeout=30) as client:
                yield client

    async def _json(self, client, method, url, *, bounded_encoding=False, **kwargs):
        headers = {"User-Agent": USER_AGENT, **kwargs.pop("headers", {})}
        if self._dedicated_worker and not bounded_encoding:
            bounded_encoding = True
            headers["Accept-Encoding"] = "identity"
            now = time.monotonic()
            wait = max(0, (self._delta_next_request or now) - now)
            if wait:
                await asyncio.sleep(wait)
            self._delta_clock = time.monotonic
            self._delta_next_request = time.monotonic() + 1
        # Stream and enforce the decoded byte budget before parsing or retaining a page.
        async with client.stream(method, url, headers=headers, **kwargs) as response:
            if self._dedicated_worker and response.status_code == 429:
                retry = self._retry_delay(response.headers.get("retry-after"))
                if self._delta_clock is time.monotonic:
                    self._delta_next_request = max(self._delta_next_request, time.monotonic() + retry)
            response.raise_for_status()
            content = await self._read_page(response, bounded_encoding)
            payload = json.loads(content)
            total = response.headers.get("x-total-count")
            if total is None and "/" in response.headers.get("content-range", ""):
                total = response.headers["content-range"].rsplit("/", 1)[-1]
            self._last_total = int(total) if total is not None else None
            if self._last_total is not None and self._last_total < 0:
                raise ValueError("Invalid metadata total count")
            refreshed = response.headers.get("x-nd-authorization")
            if refreshed:
                self.token = refreshed.removeprefix("Bearer ")
            return payload

    async def _read_page(self, response, bounded_encoding):
        content = bytearray()
        encoding = response.headers.get("content-encoding", "identity").lower()
        limit = min(self.max_page_bytes, 8 * 1024 * 1024) if bounded_encoding else self.max_page_bytes
        if bounded_encoding and not response.is_stream_consumed:
            if encoding not in {"identity", "gzip"}:
                raise ValueError("Unsupported metadata content encoding")
            decoder = zlib.decompressobj(16 + zlib.MAX_WBITS) if encoding == "gzip" else None
            wire_size = 0
            async for chunk in response.aiter_raw(chunk_size=16 * 1024):
                wire_size += len(chunk)
                if wire_size > limit:
                    raise ValueError("Encoded metadata page exceeds byte budget")
                if decoder is not None:
                    try:
                        chunk = decoder.decompress(chunk, limit - len(content) + 1)
                    except zlib.error as exc:
                        raise ValueError("Invalid compressed metadata page") from exc
                if len(content) + len(chunk) > limit:
                    raise ValueError("Decoded metadata page exceeds byte budget")
                content.extend(chunk)
            if decoder is not None and (not decoder.eof or decoder.unused_data):
                raise ValueError("Invalid compressed metadata page")
            return content
        async for chunk in response.aiter_bytes():
            if len(content) + len(chunk) > limit:
                raise ValueError("Decoded metadata page exceeds byte budget")
            content.extend(chunk)
        return content

    async def _music_folders(self, request=None):
        salt = secrets.token_hex(8)
        token = hashlib.md5((self.password + salt).encode(), usedforsecurity=False).hexdigest()
        async with self._client() as client:
            call = request or self._json
            payload = await call(
                client, "GET", f"{self.base_url}/rest/getMusicFolders.view",
                params={"u": self.username, "t": token, "s": salt, "v": "1.16.1",
                        "c": "NavidromeSearchProxy", "f": "json"},
            )
            if payload.get("subsonic-response", {}).get("status") != "ok":
                raise RuntimeError("Music folder probe failed")
            self._capture_delta_instance(payload)
            wrapper = payload["subsonic-response"].get("musicFolders")
            if not isinstance(wrapper, dict):
                raise TypeError("Missing authoritative music folders")
            folders = wrapper.get("musicFolder", [])
            if not isinstance(folders, list) or any(
                not isinstance(folder, dict) or type(folder.get("id")) is not int
                or folder["id"] < 1 for folder in folders
            ):
                raise ValueError("Invalid authoritative music folders")
            return sorted({folder["id"] for folder in folders})

    async def probe_identity(self):
        self.authorized_libraries = await self._music_folders()
        identity, _ = self.delta_identity()
        return identity, SyncCapabilities(album_enumeration=True, artist_enumeration=True)

    def delta_identity(self):
        from app.catalog_delta import canonical_source_url

        key = hashlib.sha256(f"{self.base_url}\n{self.username}".encode()).hexdigest()
        instance = getattr(self, "_delta_instance", {})
        if instance:
            key = hashlib.sha256(json.dumps((key, instance), sort_keys=True).encode()).hexdigest()
        self._identity = SourceIdentity(key, self.base_url, self.username)
        return self._identity, {
            "source_key": key, "canonical_url": canonical_source_url(self.base_url),
            "schema": "navidrome-native-narrow-v1", "normalizer": NORMALIZER_VERSION,
            "libraries": self.authorized_libraries, "id_generation": key,
            "instance_uuid": None, **instance,
        }

    def source_proof(self):
        if self._proof is None:
            raise RuntimeError("Probe the API snapshot before requesting its proof")
        return dict(self._proof)

    async def refresh_proof(self, *, reprobe_libraries=False):
        # Hashes detect drift; only an authoritative total proves coverage.
        digest = CatalogDigest()
        libraries = set()
        high = ""
        self._coverage_totals.clear()
        with closing(sqlite3.connect("")) as db:
            inventory = Inventory(db)
            async for batch in self.iter_full_batches():
                batch_digest(batch, digest)
                high = batch.checkpoint.get("updated_at", high)
                for kind, records in (("song", batch.songs), ("album", batch.albums),
                                      ("artist", batch.artists)):
                    for record in records:
                        inventory.add(kind, getattr(record, kind + "_id"), record.library_id)
                        if record.library_id is not None:
                            libraries.add(record.library_id)
            if reprobe_libraries:
                self.authorized_libraries = await self._music_folders()
            _, identity = self.delta_identity()
            counts, ids = inventory.summary(identity["source_key"], identity["libraries"])
        self._proof = {**identity,
                       "inventory_digest": ids,
                       "observed_libraries": sorted(libraries),
                       "authoritative_counts": dict(self._coverage_totals),
                       "scan": digest.hexdigest(), "normalizer": NORMALIZER_VERSION,
                       "counts": counts, "updated_at": high}
        return self.source_proof()

    @staticmethod
    def _retry_delay(header):
        if header is None:
            return 1.0
        try:
            if header.isdecimal():
                return max(1.0, float(header))
            retry_at = parsedate_to_datetime(header)
            return max(1.0, (retry_at - datetime.now(UTC)).total_seconds())
        except (OverflowError, TypeError, ValueError):
            return 1.0

    async def iter_delta_batches(self, checkpoint, deadline, *, clock, sleep):
        from app.catalog_delta import ScanRefused, canonical_stamp, stamp_time

        cutoff = checkpoint.get("updated_at")
        lower = stamp_time(cutoff) - timedelta(minutes=5) if cutoff else None
        page_size = min(500, max(250, self.page_size))
        pages = 0

        async def request(client, method, url, *, is_page=False, **kwargs):
            nonlocal pages
            while True:
                now = clock()
                wake = now if self._delta_next_request is None else self._delta_next_request
                if wake >= deadline or now >= deadline:
                    raise ScanRefused("deadline")
                if is_page:
                    if pages >= 20:
                        raise ScanRefused("page_limit")
                    pages += 1
                if wake > now:
                    await sleep(wake - now)
                if clock() >= deadline:
                    raise ScanRefused("deadline")
                self._delta_next_request = clock() + 1
                headers = {"Accept-Encoding": "identity", **kwargs.pop("headers", {})}
                kwargs["headers"] = headers
                try:
                    async with asyncio.timeout(deadline - clock()):
                        value = await self._json(client, method, url, bounded_encoding=True, **kwargs)
                    if clock() >= deadline:
                        raise ScanRefused("deadline")
                    if not is_page and isinstance(value, dict):
                        self._capture_delta_instance(value)
                    return value
                except httpx.HTTPStatusError as exc:
                    if exc.response.status_code == 403:
                        self._delta_forbidden = True
                    if exc.response.status_code != 429:
                        raise
                    retry = self._retry_delay(exc.response.headers.get("retry-after"))
                    self._delta_next_request = max(self._delta_next_request, clock() + retry)

        async with self._delta_slot(deadline, clock):
            if self._delta_forbidden:
                raise ScanRefused("forbidden")
            if clock is not self._delta_clock:
                self._delta_clock = clock
                self._delta_next_request = None
            authorized = await self._music_folders(request=request)
            previous = (checkpoint.get("proof") or {}).get("libraries")
            self.authorized_libraries = authorized
            if previous is not None and authorized != previous:
                raise ScanRefused("manifest_libraries")
            async with self._client() as client:
                if self.token is None:
                    login = await request(client, "POST", f"{self.base_url}/auth/login",
                                          json={"username": self.username, "password": self.password})
                    self.token = login.get("token")
                    if not isinstance(self.token, str) or not self.token:
                        raise ScanRefused("native_login")

                async def page(kind, offset):
                    payload = await request(
                        client, "GET", f"{self.api_url}/{kind}", is_page=True,
                        headers={"X-ND-Authorization": f"Bearer {self.token}"},
                        params={"_start": offset, "_end": offset + page_size,
                                "_sort": "updated_at", "_order": "DESC"},
                    )
                    if (not isinstance(payload, list) or len(payload) > page_size
                            or any(not isinstance(row, dict) or "id" not in row for row in payload)):
                        raise ScanRefused("invalid_page")
                    return payload, self._last_total

                for kind, projection in (("song", song_projection), ("album", album_projection),
                                         ("artist", artist_projection)):
                    offset = 0
                    seen = set()
                    boundaries = []
                    upper = last = None
                    observed_total = None
                    while True:
                        payload, total = await page(kind, offset)
                        end = offset + len(payload)
                        if (offset and observed_total != total) or total is None or end > total or (
                            len(payload) < page_size and end != total
                        ):
                            raise ScanRefused("page_coverage")
                        prior_totals = (checkpoint.get("proof") or {}).get("authoritative_counts", {})
                        if prior_totals.get(kind) is not None and total < prior_totals[kind]:
                            raise ScanRefused("coverage_changed")
                        observed_total = total
                        boundaries.append(hashlib.sha256(json.dumps(
                            payload, sort_keys=True, separators=(",", ":")).encode()).digest())
                        records, edges = [], []
                        below = False
                        for row in payload:
                            stamp = stamp_time(_field(row, "updated_at", "updatedAt"))
                            identity = source_id(row["id"])
                            if (last is not None and stamp > last) or identity in seen:
                                raise ScanRefused("page_drift")
                            last = stamp
                            if upper is None:
                                upper = stamp
                            seen.add(identity)
                            if lower is not None and stamp < lower:
                                below = True
                            else:
                                subtitle = row.get("subtitle", "")
                                if not isinstance(subtitle, str) or len(subtitle) > 4096:
                                    raise ScanRefused("field_limit")
                                records.append(projection(row))
                                edges.extend(role_edges(row, kind))
                        if records:
                            yield SyncBatch(**{kind + "s": tuple(records)},
                                            artist_edges=tuple(edges), checkpoint={
                                                "updated_at": canonical_stamp(upper),
                                            })
                        offset = end
                        if below or end == total:
                            break
                    # Offset pages have no server-side snapshot token. Recheck
                    # each consumed boundary when crossing a page boundary.
                    if len(boundaries) > 1:
                        for index, signature in enumerate(boundaries):
                            payload, total = await page(kind, index * page_size)
                            if observed_total != total or signature != hashlib.sha256(json.dumps(
                                payload, sort_keys=True, separators=(",", ":")
                            ).encode()).digest():
                                raise ScanRefused("page_drift")
            after = await self._music_folders(request=request)
            self.authorized_libraries = after
            if after != authorized:
                raise ScanRefused("manifest_libraries")

    @asynccontextmanager
    async def _delta_slot(self, deadline, clock):
        from app.catalog_delta import ScanRefused

        if clock() >= deadline:
            raise ScanRefused("deadline")
        try:
            async with asyncio.timeout(deadline - clock()):
                await self._delta_lock.acquire()
        except TimeoutError as exc:
            raise ScanRefused("deadline") from exc
        try:
            yield
        finally:
            self._delta_lock.release()

    def _capture_delta_instance(self, payload):
        payload = payload.get("subsonic-response", payload)
        if not isinstance(payload, dict):
            return
        if self._dedicated_worker and payload.get("isAdmin") is True:
            from app.catalog_delta import ScanRefused

            self._delta_forbidden = True
            raise ScanRefused("forbidden")
        evidence = getattr(self, "_delta_instance", {})
        value = payload.get("instanceUuid")
        if isinstance(value, str) and re.fullmatch(r"[a-fA-F0-9-]{36}", value):
            evidence["instance_uuid"] = value.lower()
        value = payload.get("idGeneration")
        if type(value) is int and value >= 0:
            evidence["id_generation"] = value
        self._delta_instance = evidence

    async def _page(self, client, start, sort, kind="song"):
        if self.token is None:
            login = await self._json(client, "POST", f"{self.base_url}/auth/login",
                                     json={"username": self.username, "password": self.password})
            self._capture_delta_instance(login)
            self.token = login.get("token")
            if not isinstance(self.token, str) or not self.token:
                raise RuntimeError("Native login returned no token")
        for attempt in range(4):
            try:
                page = await self._json(
                    client, "GET", f"{self.api_url}/{kind}",
                    headers={"X-ND-Authorization": f"Bearer {self.token}"},
                    params={"_start": start, "_end": start + self.page_size,
                            **({} if sort == "default" else {"_sort": sort}),
                            "_order": "DESC" if sort == "updated_at" else "ASC"},
                )
                break
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code not in {429, 502, 503, 504} or attempt == 3:
                    raise
            except httpx.TransportError:
                if attempt == 3:
                    raise
            await asyncio.sleep(2 ** attempt)
        if (not isinstance(page, list) or len(page) > self.page_size
                or any(not isinstance(row, dict) or not row.get("id") for row in page)):
            raise ValueError("Invalid metadata page")
        return page

    def iter_catalog_batches(self, checkpoint, *, expected_totals):
        # CatalogBuilder seeds new stages with id. Only an untouched seed
        # may adopt the proof order without invalidating the hash chain.
        if (checkpoint.get("kind") == "song" and not checkpoint.get("start")
                and checkpoint.get("chain") == CatalogDigest().hexdigest()):
            checkpoint = {**checkpoint, "sort": "created_at"}
        return self.iter_full_batches(checkpoint, expected_totals=expected_totals)

    async def iter_full_batches(self, checkpoint=None, *, expected_totals=None):
        from app.catalog_delta import newest_delta_stamp

        checkpoint = checkpoint or {}
        kinds = ("song", "album", "artist")
        phase = checkpoint.get("kind", "song")
        if phase not in kinds:
            raise ValueError("Invalid full-sync checkpoint kind")
        high = checkpoint.get("updated_at", "")
        async with self._client() as client:
            for kind in kinds[kinds.index(phase):]:
                start = int(checkpoint.get("start", 0)) if kind == phase else 0
                sort = checkpoint.get("sort", "created_at") if kind == phase else "created_at"
                # A disk set keeps retry de-duplication bounded in RAM. It is not
                # serialized into the resume checkpoint; generation upserts are idempotent.
                with tempfile.TemporaryDirectory(prefix="catalog-seen-") as temporary:
                    seen = sqlite3.connect(Path(temporary) / "ids.db")
                    try:
                        seen.execute("CREATE TABLE ids(id TEXT, library INTEGER, signature TEXT, "
                                     "PRIMARY KEY(id,library)) WITHOUT ROWID")
                        seen.execute("CREATE TABLE traversal(id TEXT, library INTEGER, "
                                     "PRIMARY KEY(id,library)) WITHOUT ROWID")
                        resume = checkpoint if kind == phase else {}
                        async for batch in self._full_kind(client, kind, start, sort, kinds,
                                                           seen, resume, expected_totals):
                            high = newest_delta_stamp(high, (batch.checkpoint.get("updated_at"),))
                            yield replace(batch, checkpoint={**batch.checkpoint, "updated_at": high})
                    finally:
                        seen.close()

    async def _full_kind(self, client, kind, start, sort, kinds, seen, resume, expected_totals):
        from app.catalog_delta import newest_delta_stamp

        sort_epoch = resume.get("sort_epoch", 0)
        total = resume.get("total")
        scanned = start
        previous_key = (resume.get("last_id") or None) if sort == "id" else None
        previous_page = None
        if start:
            if "page_start" not in resume or "page_signature" not in resume:
                raise ValueError("API resume boundary lacks page proof")
            boundary = await self._page(client, resume["page_start"], sort, kind)
            if sort != "id" and boundary:
                last = boundary[-1]
                previous_key = _created_key(last, source_id(last["id"]))
            if hashlib.sha256(json.dumps(boundary, sort_keys=True).encode()).hexdigest() != resume[
                "page_signature"
            ] or (self._last_total is not None and self._last_total != total):
                raise ValueError("API resume page boundary changed")
        while True:
            try:
                page = await self._page(client, start, sort, kind)
            except httpx.HTTPStatusError as exc:
                # A resumed prefix is absent from the temporary ID set.
                # Never splice a new order onto it or emit it twice.
                fallback = {"created_at": "id", "id": "default"}
                if exc.response.status_code != 500 or sort not in fallback or resume.get("start"):
                    raise
                sort, start = fallback[sort], 0
                sort_epoch += 1
                # Previously emitted IDs suppress duplicate consumer writes only.
                # They never establish coverage for the restarted traversal.
                seen.execute("DELETE FROM traversal")
                total = previous_key = previous_page = None
                scanned = 0
                continue
            observed_total = self._last_total
            if observed_total is not None:
                if total is not None and total != observed_total:
                    raise ValueError("Metadata total changed during traversal")
                total = observed_total
            end = start + len(page)
            done = len(page) < self.page_size or end == total
            if total is not None and (end > total or (done and end != total)):
                raise ValueError("Incomplete metadata page contradicts total count")
            if expected_totals is not None:
                expected = expected_totals[kind]
                if end > expected or ((total is not None or done) and total != expected):
                    raise ValueError("Metadata totals differ from the source proof")
            page_signature = hashlib.sha256(json.dumps(page, sort_keys=True).encode()).hexdigest()
            if page and page_signature == previous_page:
                raise ValueError("Metadata endpoint repeated a page")
            previous_page = page_signature
            records = []
            for row in page:
                entity_id = source_id(row["id"])
                key = entity_id if sort == "id" else _created_key(row, entity_id)
                if previous_key is not None:
                    if sort != "id" and type(key[0]) is not type(previous_key[0]):
                        raise ValueError("Inconsistent createdAt ordering")
                    if key < previous_key or (key == previous_key and kind != "artist"):
                        raise ValueError(
                            "Metadata ordering or equal-timestamp page boundary is invalid"
                        )
                previous_key = key
                canonical = ({k: v for k, v in row.items() if k not in {"library_id", "libraryId"}}
                             if kind == "artist" else row)
                library = _field(row, "library_id", "libraryId") if kind == "artist" else -1
                library = library if library is not None else -1
                signature = hashlib.sha256(json.dumps(canonical, sort_keys=True).encode()).hexdigest()
                previous = seen.execute("SELECT signature FROM ids WHERE id=?",
                                        (entity_id,)).fetchone()
                if previous is not None and previous[0] != signature:
                    raise ValueError("Source row changed across page/sort retry")
                if not seen.execute("INSERT OR IGNORE INTO traversal VALUES(?,?)",
                                    (entity_id, library)).rowcount:
                    raise ValueError("Metadata traversal repeated an ID")
                scanned += 1
                if seen.execute("INSERT OR IGNORE INTO ids VALUES(?,?,?)",
                                (entity_id, library, signature)).rowcount:
                    records.append(row)
            start = end
            if done and seen.execute("SELECT 1 FROM ids LEFT JOIN traversal USING(id,library) "
                                     "WHERE traversal.id IS NULL LIMIT 1").fetchone():
                raise ValueError("Restarted traversal did not reconcile previously observed IDs")
            values = {}
            if kind == "song":
                values["songs"] = tuple(song_projection(row) for row in records)
            elif kind == "album":
                values["albums"] = tuple(album_projection(row) for row in records)
            else:
                values["artists"] = tuple(artist_projection(row) for row in records)
            edges = []
            if kind in {"song", "album"}:
                for row in records:
                    edges.extend(role_edges(row, kind))
            next_checkpoint = {"kind": kind, "start": start, "sort": sort,
                               "sort_epoch": sort_epoch,
                               "scanned": scanned, "page_signature": page_signature,
                               "page_start": start-len(page), "total": total,
                               "last_id": str(page[-1]["id"]) if page else ""}
            if done and kind != "artist":
                next_checkpoint = {"kind": kinds[kinds.index(kind) + 1], "sort": "created_at"}
            next_checkpoint["updated_at"] = newest_delta_stamp(
                "", (_field(row, "updated_at", "updatedAt") for row in page))
            yield SyncBatch(**values, artist_edges=tuple(edges),
                            checkpoint=next_checkpoint, complete=done and kind == "artist")
            if done:
                self._coverage_totals[kind] = total
                break


    async def iter_incremental_batches(self, since_checkpoint=None, max_pages=100):
        from app.catalog_delta import stamp_time

        cutoff = (since_checkpoint or {}).get("updated_at", "")
        bound = high = stamp_time(cutoff) if cutoff else None
        async with self._client() as client:
            for position in range(max_pages):
                try:
                    page = await self._page(client, position * self.page_size, "updated_at")
                except httpx.HTTPStatusError as exc:
                    if exc.response.status_code != 500 or position == 0:
                        raise
                    yield SyncBatch(checkpoint=dict(since_checkpoint or {}), complete=False)
                    return
                eligible = []
                for row in page:
                    stamp = stamp_time(_field(row, "updated_at", "updatedAt"))
                    if bound is None or stamp > bound:
                        eligible.append(row)
                        high = stamp if high is None else max(high, stamp)
                complete = len(page) < self.page_size or len(eligible) < len(page)
                yield SyncBatch(songs=tuple(song_projection(row) for row in eligible),
                                checkpoint={"updated_at": high.raw if complete and high else cutoff},
                                complete=complete)
                if complete:
                    return
            if max_pages <= 0:
                yield SyncBatch(checkpoint=dict(since_checkpoint or {}), complete=False)
