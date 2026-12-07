"""Change-triggered, resumable metadata synchronization and local search.

HTTP prefers native paginated APIs and falls back to Subsonic traversal. Sources
share a batch/checkpoint writer so a future same-host readonly source can plug in.
SQLite and normalization run in workers; no full-library snapshot is retained.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import re
import secrets
from collections import Counter
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from typing import Any, Protocol
from uuid import uuid4

import httpx

from app.index_db import IndexDatabase, IndexWriter
from app.query_aliases import QueryAliases, parse_targets
from app.search_ranking import (
    SearchTerms,
    WorkEntity,
    WorkTarget,
    distinctive_title,
    normalized_text,
    rank_songs,
    work_lookup_anchors,
)
from app.search_text import (
    _JAPANESE_KANJI,  # noqa: F401 -- preserve existing module export
    _normalize,
    _spellings,
    _variants,
    strip_query_quotes,
)

__all__ = ["IndexerError", "SearchIndexer", "resolve_query", "set_default_indexer"]

_LOGGER = logging.getLogger(__name__)
_WRITE_BATCH_SIZE = 500
_PROGRESS_INTERVAL = 5000


class IndexerError(RuntimeError):
    """A Subsonic API error or an invalid metadata response."""


async def _worker(function, *args):
    # to_thread cannot stop an already running SQLite operation. Wait for it
    # before rolling back or closing the writer, including on cancellation.
    task = asyncio.create_task(asyncio.to_thread(function, *args))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        try:
            await task
        finally:
            raise


def _object(value: Any, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise IndexerError(f"Invalid Subsonic {label}: expected an object")
    return value


def _objects(value: Any, label: str) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        raise IndexerError(f"Invalid Subsonic {label}: expected an array")
    return [_object(item, label) for item in value]


def _complete_children(
    parent: dict[str, Any], key: str, count_key: str, warnings: Counter,
) -> list[dict[str, Any]]:
    children = _objects(parent.get(key, []), key)
    count = parent.get(count_key)
    if count is not None and (type(count) is not int or count != len(children)):
        warnings["count mismatches"] += 1
    return children


def _text(value: Any) -> str:
    return value if isinstance(value, str) else ""


def _identifier(value: Any, label: str) -> str:
    if isinstance(value, bool) or not isinstance(value, (str, int)) or not str(value).strip():
        raise IndexerError(f"Invalid Subsonic {label}: missing id")
    return str(value)


def _timestamp(value: Any) -> str | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC).isoformat(timespec="microseconds")
    except ValueError:
        return None


class SyncSource(Protocol):
    """Extension point: source-owned traversal, writer-owned durable checkpoints.

    A future readonly navidrome.db adapter implements this interface, writes
    bounded batches and updates writer.progress['cursor'] before commit_batch().
    It must provide a stable change marker before supporting offset resumption.
    """

    name: str

    async def synchronize(self, writer: IndexWriter) -> None: ...


class _NativePaginationError(IndexerError):
    """An offset is no longer safe to resume without restarting this kind."""


class _NativeSortError(IndexerError):
    """This kind does not honor the requested timestamp ordering."""


class NativeApiSource:
    name = "navidrome"

    async def _request_page(self, kind: str, offset: int, sort: str) -> httpx.Response:
        params = {"_start": offset, "_end": offset + self.indexer.page_size,
                  "_order": "DESC" if sort == "updated_at" else "ASC"}
        if sort != "default":
            params["_sort"] = sort
        for attempt in range(4):
            try:
                response = await self.client.get(
                    f"{self.indexer.base_url}/api/{kind[:-1]}",
                    headers={"X-ND-Authorization": f"Bearer {self.token}"},
                    params=params,
                )
                refreshed = response.headers.get("x-nd-authorization", "")
                if refreshed:
                    self.token = refreshed.removeprefix("Bearer ")
                response.raise_for_status()
                return response
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code not in {429, 502, 503, 504} or attempt == 3:
                    raise
            except httpx.TransportError:
                if attempt == 3:
                    raise
            await asyncio.sleep(2 ** attempt)
        raise AssertionError("Native page retry loop exhausted")

    def __init__(self, indexer: SearchIndexer, client: httpx.AsyncClient, token: str):
        self.indexer = indexer
        self.client = client
        self.token = token
        self._page_requested = False

    async def _page(
        self, kind: str, offset: int, sort: str, expected_total: int | None,
    ) -> tuple[list[dict], int | None]:
        if self._page_requested and self.indexer.page_delay_ms:
            await asyncio.sleep(self.indexer.page_delay_ms / 1000)
        self._page_requested = True
        response = await self._request_page(kind, offset, sort)
        try:
            page = response.json()
        except ValueError as exc:
            raise IndexerError("Native metadata endpoint returned invalid JSON") from exc
        if not isinstance(page, list) or any(not isinstance(item, dict) for item in page):
            raise IndexerError("Native metadata endpoint returned an invalid page")
        if len(page) > self.indexer.page_size:
            raise _NativePaginationError("Native metadata endpoint ignored pagination")
        total = expected_total
        total_header = response.headers.get("x-total-count")
        if sort == "default" and total_header is None:
            raise _NativePaginationError("Native default ordering requires X-Total-Count")
        if total_header is not None:
            try:
                total = int(total_header)
            except ValueError as exc:
                raise _NativePaginationError(
                    "Native metadata endpoint returned an invalid total",
                ) from exc
            if total < 0 or (expected_total is not None and total != expected_total):
                raise _NativePaginationError("Native metadata total changed during synchronization")
        if total is not None and (
            offset + len(page) > total
            or (len(page) < self.indexer.page_size and offset + len(page) < total)
        ):
            raise _NativePaginationError("Native metadata endpoint returned an incomplete page")
        return page, total

    async def _reset_kind(self, writer: IndexWriter, kind: str, sort: str) -> None:
        # Keep other kinds and committed rows. Clear the unsafe offset, total,
        # page signature and provisional watermark together, durably for retries.
        progress = writer.progress
        cursor = progress["cursor"]
        for key in list(cursor):
            if key == kind or key.startswith(f"{kind}_"):
                del cursor[key]
        cursor[f"{kind}_sort"] = sort
        if progress["full"]:
            # Rows committed before a total change must be seen again before
            # cleanup can keep them; other kinds retain their own generations.
            progress.setdefault("generations", {})[kind] = uuid4().hex
        progress["high_watermarks"].pop(kind, None)
        if sort == "updated_at" and kind in progress["watermarks"]:
            progress["high_watermarks"][kind] = progress["watermarks"][kind]
        await _worker(writer.commit_batch)

    async def synchronize(self, writer: IndexWriter) -> None:
        progress = writer.progress
        cursor = progress["cursor"]
        for kind in ("artists", "albums", "songs"):
            if cursor.get(f"{kind}_done"):
                continue
            sort = cursor.get(f"{kind}_sort")
            if sort not in {"id", "updated_at", "created_at", "default"}:
                # Qualified primary keys in older checkpoints were ignored by
                # the upstream whitelist. Discard only this kind's unsafe offset.
                if isinstance(sort, str) and sort.endswith(".id"):
                    sort = "created_at"
                else:
                    sort = ("id" if progress["full"] or not progress["watermarks"].get(kind)
                            else "updated_at")
                await self._reset_kind(writer, kind, sort)
            while True:
                try:
                    if sort == "default" and progress.get("scan") is None:
                        raise IndexerError("Native default ordering requires an upstream scan marker")
                    await self._synchronize_kind(writer, kind, sort)
                    break
                except (httpx.HTTPStatusError, _NativeSortError) as exc:
                    status = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else None
                    if sort == "updated_at":
                        next_sort = "id"
                    elif sort == "id" and status in {400, 500}:
                        next_sort = "created_at"
                    elif sort == "created_at" and (
                        isinstance(exc, _NativeSortError) or status in {400, 404, 405, 422, 500, 501}
                    ):
                        next_sort = "default"
                    else:
                        raise
                    _LOGGER.info("Native %s %s sort unavailable; restarting with %s at offset 0",
                                 kind, sort, next_sort)
                    sort = next_sort
                    await self._reset_kind(writer, kind, sort)
                except _NativePaginationError:
                    await self._reset_kind(writer, kind, sort)
                    raise

    async def _synchronize_kind(self, writer: IndexWriter, kind: str, sort: str) -> None:
        progress = writer.progress
        cursor = progress["cursor"]
        offset = cursor.get(kind, 0)
        cutoff = progress["watermarks"].get(kind) if sort == "updated_at" else None
        previous = cursor.get(f"{kind}_timestamp")
        previous_created = cursor.get(f"{kind}_created_at")
        previous_id = cursor.get(f"{kind}_id")
        while True:
            page, total = await self._page(kind, offset, sort, cursor.get(f"{kind}_total"))
            signature = hashlib.sha256(json.dumps(page, sort_keys=True).encode()).hexdigest()
            if page and offset and signature == cursor.get(f"{kind}_page"):
                raise _NativePaginationError("Native metadata endpoint repeated a page")
            eligible = []
            stopped = False
            for record in page:
                stamp = _timestamp(record.get("updatedAt", record.get("updated_at")))
                if sort == "updated_at":
                    if stamp is None or (previous is not None and stamp > previous):
                        raise _NativeSortError("Native metadata is not ordered by updated_at DESC")
                    previous = stamp
                elif sort == "created_at":
                    created = _timestamp(record.get("createdAt", record.get("created_at")))
                    if created is None or (previous_created is not None and created < previous_created):
                        raise _NativeSortError("Native metadata is not ordered by created_at ASC")
                    previous_created = created
                elif sort == "id":
                    source_id = record.get("id")
                    if (isinstance(source_id, (str, int)) and not isinstance(source_id, bool)
                            and str(source_id).strip()):
                        source_id = str(source_id)
                        if previous_id is not None and source_id <= previous_id:
                            raise _NativePaginationError("Native metadata is not ordered by id ASC")
                        previous_id = source_id
                if stamp is None:
                    cursor[f"{kind}_no_watermark"] = True
                # Validate the whole page's ordering, including rows below the
                # inclusive cutoff, before committing any part of this page.
                if cutoff is not None and stamp < cutoff:
                    stopped = True
                if not stopped:
                    eligible.append(record)
            cursor[f"{kind}_total"] = total
            for start in range(0, len(eligible), _WRITE_BATCH_SIZE):
                batch = eligible[start:start + _WRITE_BATCH_SIZE]
                await _worker(writer.add_records, kind, batch)
                offset += len(batch)
                cursor[kind] = offset
                cursor[f"{kind}_page"] = signature
                for record in batch:
                    stamp = _timestamp(record.get("updatedAt", record.get("updated_at")))
                    if stamp is not None:
                        high = progress["high_watermarks"].get(kind)
                        progress["high_watermarks"][kind] = max(high or stamp, stamp)
                        cursor[f"{kind}_timestamp"] = stamp
                    if sort == "created_at":
                        cursor[f"{kind}_created_at"] = _timestamp(
                            record.get("createdAt", record.get("created_at")),
                        )
                    source_id = record.get("id")
                    if (isinstance(source_id, (str, int)) and not isinstance(source_id, bool)
                            and str(source_id).strip()):
                        cursor[f"{kind}_id"] = str(source_id)
                await _worker(writer.commit_batch)
                self.indexer._log_progress(writer.song_count)
            if stopped or len(page) < self.indexer.page_size:
                cursor[f"{kind}_done"] = True
                if cursor.get(f"{kind}_no_watermark"):
                    progress["high_watermarks"].pop(kind, None)
                await _worker(writer.commit_batch)
                break


class SubsonicApiSource:
    name = "subsonic"

    def __init__(self, indexer: SearchIndexer, client: httpx.AsyncClient):
        self.indexer = indexer
        self.client = client

    async def synchronize(self, writer: IndexWriter) -> None:
        await self.indexer._fetch_subsonic(writer, self.client)


class SearchIndexer:
    def __init__(
        self,
        base_url: str,
        username: str = "",
        password: str = "",
        refresh_interval: float = 300,
        page_size: int = 500,
        *,
        custom_aliases_path: str | Path | None = None,
        db_path: str | Path = "/data/search_index.db",
        max_query_variants: int = 8,
        page_delay_ms: int = 0,
        full_reconcile_hours: float = 24,
        navidrome_db_path: str | Path | None = None,
        source: SyncSource | None = None,
    ) -> None:
        if not math.isfinite(refresh_interval) or refresh_interval <= 0:
            raise ValueError("refresh_interval must be positive and finite")
        if type(page_size) is not int or page_size <= 0:
            raise ValueError("page_size must be a positive integer")
        if type(page_delay_ms) is not int or page_delay_ms < 0:
            raise ValueError("page_delay_ms must be a nonnegative integer")
        if not math.isfinite(full_reconcile_hours) or full_reconcile_hours <= 0:
            raise ValueError("full_reconcile_hours must be positive and finite")
        if max_query_variants < 1:
            raise ValueError("max_query_variants must be positive")
        if not str(db_path).strip() or str(db_path) == ":memory:":
            raise ValueError("db_path must be a persistent SQLite file")
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.refresh_interval = refresh_interval
        self.page_size = page_size
        self.page_delay_ms = page_delay_ms
        self.full_reconcile_hours = full_reconcile_hours
        self.navidrome_db_path = Path(navidrome_db_path) if navidrome_db_path else None
        self._source = source
        self._warnings: Counter = Counter()
        self._next_progress = _PROGRESS_INTERVAL
        self.max_query_variants = max_query_variants
        self.custom_aliases_path = Path(custom_aliases_path) if custom_aliases_path else None
        self._query_aliases = QueryAliases(self.custom_aliases_path)
        # Do not persist usernames, passwords, tokens or upstream response bodies.
        source_key = hashlib.sha256(f"{self.base_url}\n{username}".encode()).hexdigest()
        self._database = IndexDatabase(db_path, source_key)
        self._refresh_lock = asyncio.Lock()
        self._sync_status = "idle"

    @staticmethod
    def _load_aliases(custom_path: Path | None = None) -> dict[str, dict[str, tuple[str, ...]]]:
        groups: dict[str, dict[str, list[str]]] = {
            kind: {} for kind in ("artists", "albums", "songs")
        }
        paths = [Path(__file__).with_name("aliases.json")]
        if custom_path is not None:
            paths.append(custom_path)
        for path in paths:
            try:
                with path.open(encoding="utf-8") as source:
                    data = json.load(source)
            except (OSError, ValueError, UnicodeError) as exc:
                raise IndexerError(f"Unable to read aliases from {path}") from exc
            if not isinstance(data, dict) or data.keys() - groups.keys():
                raise IndexerError(f"Invalid alias groups in {path}")
            for kind, entries in data.items():
                if not isinstance(entries, dict):
                    raise IndexerError(f"Invalid {kind} aliases in {path}: expected an object")
                for canonical, alternatives in entries.items():
                    if (not isinstance(canonical, str) or not canonical.strip()
                            or not isinstance(alternatives, list)
                            or any(not isinstance(name, str) or not name.strip()
                                   for name in alternatives)):
                        raise IndexerError(f"Invalid {kind} alias entry in {path}")
                    groups[kind].setdefault(canonical, []).extend(alternatives)

        aliases: dict[str, dict[str, tuple[str, ...]]] = {}
        for kind, group in groups.items():
            entries: dict[str, tuple[str, ...]] = {}
            for canonical, alternatives in group.items():
                # Match either a canonical tag or one of its translated spellings.
                # Aliases remain scoped to their metadata kind.
                names = (canonical, *alternatives)
                forms = tuple(dict.fromkeys(form for name in names for form in _variants(name)))
                for name in names:
                    for spelling in _spellings(name):
                        for form in (spelling, spelling.replace(" ", "")):
                            entries[form] = tuple(dict.fromkeys((*entries.get(form, ()), *forms)))
            aliases[kind] = entries
        return aliases

    async def _request(
        self, client: httpx.AsyncClient, method: str, **parameters: str
    ) -> dict[str, Any]:
        salt = secrets.token_hex(8)
        token = hashlib.md5((self.password + salt).encode("utf-8"), usedforsecurity=False).hexdigest()
        response = await client.get(
            f"{self.base_url}/rest/{method}.view",
            params={
                "u": self.username,
                "t": token,
                "s": salt,
                "v": "1.16.1",
                "c": "navidrome-chinese-search",
                "f": "json",
                **parameters,
            },
        )
        response.raise_for_status()
        try:
            payload = response.json()
        except ValueError as exc:
            raise IndexerError(f"Subsonic {method} returned invalid JSON") from exc
        envelope = _object(_object(payload, method).get("subsonic-response"), method)
        if envelope.get("status") != "ok":
            error = envelope.get("error")
            if isinstance(error, dict):
                # Upstream free-form messages may echo authentication parameters.
                # Keep only a validated error code so IndexerError stays loggable.
                code = error.get("code")
                detail = f"error code {code}" if type(code) is int else "unknown error code"
            else:
                detail = "missing success status or malformed error"
            raise IndexerError(f"Subsonic {method} failed ({detail})")
        return envelope

    async def initialize(self) -> None:
        """Open the persisted index without rebuilding it or contacting Navidrome."""
        await _worker(self._database.initialize)

    def status(self) -> dict:
        """Safe public status; call in a worker, just like resolve_query."""
        return {**self._database.status(), "sync_status": self._sync_status}

    def close(self) -> None:
        """Release cached readers after the refresh task has stopped."""
        self._database.close()

    @staticmethod
    def _entity_forms(
        kind: str, value: str, aliases: Mapping[str, Mapping[str, tuple[str, ...]]],
    ) -> tuple[str, ...]:
        forms = dict.fromkeys(_variants(value))
        for spelling in _spellings(value):
            for key in (spelling, spelling.replace(" ", "")):
                forms.update(dict.fromkeys(aliases.get(kind, {}).get(key, ())))
        return tuple(forms)

    async def _scan_status(self, client: httpx.AsyncClient) -> dict | None:
        try:
            response = await self._request(client, "getScanStatus")
        except (httpx.HTTPError, IndexerError) as exc:
            _LOGGER.info("Scan status unavailable; using conservative full traversal (%s)",
                         type(exc).__name__)
            return None
        status = response.get("scanStatus")
        if not isinstance(status, dict):
            return None
        if status.get("scanning") is True:
            raise IndexerError("Upstream scan is still running; retry after it finishes")
        if status.get("error"):
            raise IndexerError("Upstream reported an unsuccessful scan; retrying later")
        last_scan, count = status.get("lastScan"), status.get("count")
        if (not isinstance(last_scan, (str, int)) or isinstance(last_scan, bool)
                or not str(last_scan).strip() or type(count) is not int or count < 0):
            return None
        return {"lastScan": last_scan, "count": count}

    def _local_source(self) -> SyncSource | None:
        # Intentionally reserved: do not read an unversioned live Navidrome DB.
        # A future readonly adapter can be returned here or injected as source=.
        if self.navidrome_db_path is None:
            _LOGGER.debug("NAVIDROME_DB_PATH not configured; using HTTP API synchronization")
        else:
            _LOGGER.warning("Local Navidrome DB adapter unavailable; using HTTP API synchronization")
        return None

    async def _http_source(self, client: httpx.AsyncClient) -> SyncSource:
        try:
            response = await client.post(
                f"{self.base_url}/auth/login",
                json={"username": self.username, "password": self.password},
            )
            response.raise_for_status()
            payload = response.json()
            token = payload.get("token") if isinstance(payload, dict) else None
            if not isinstance(token, str) or not token.strip():
                raise IndexerError("Native login returned no token")
            return NativeApiSource(self, client, token)
        except (httpx.HTTPError, ValueError, IndexerError) as exc:
            _LOGGER.info("Native login unavailable; falling back to Subsonic API (%s)",
                         type(exc).__name__)
            return SubsonicApiSource(self, client)

    def _log_progress(self, count: int) -> None:
        if count >= self._next_progress:
            _LOGGER.info("Search index sync progress: %d songs", count)
            self._next_progress = (count // _PROGRESS_INTERVAL + 1) * _PROGRESS_INTERVAL

    async def refresh(self) -> None:
        """Check for changes, then commit resumable metadata/FTS batches."""
        async with self._refresh_lock:
            self._sync_status = "syncing"
            writer = None
            self._warnings.clear()
            self._next_progress = _PROGRESS_INTERVAL
            try:
                # Query dictionaries are independent of the metadata checkpoint.
                # Keep the legacy column for compatibility with version-3 indexes.
                state = await _worker(self._database.sync_state)
                async with httpx.AsyncClient(timeout=httpx.Timeout(30.0, connect=10.0),
                                             trust_env=False) as client:
                    scan = await self._scan_status(client)
                    last_full = state["last_full_sync"]
                    due = (not last_full or datetime.now(UTC) - datetime.fromisoformat(last_full)
                           >= timedelta(hours=self.full_reconcile_hours))
                    progress = state["progress"]
                    # A checkpoint without a scan marker cannot resume. Keep
                    # it for the next reconciliation if the complete index is current.
                    marked_progress = progress and progress.get("scan") is not None
                    if (scan is not None and scan == state["scan"] and state["ready"]
                            and not due and not marked_progress):
                        self._sync_status = "idle"
                        _LOGGER.info("Search index unchanged; skipping synchronization")
                        return
                    source = self._source or self._local_source() or await self._http_source(client)
                    full = (not state["ready"] or due or scan is None
                            or source.name != "navidrome")
                    writer = IndexWriter(self._database, lambda kind, value: _variants(value))
                    options = {
                        "backend": source.name, "scan": scan,
                        "aliases_hash": state["aliases_hash"],
                        "page_size": self.page_size, "full": full,
                        "watermarks": state["watermarks"],
                    }
                    await _worker(writer.begin, options)
                    try:
                        await source.synchronize(writer)
                    except httpx.HTTPStatusError as exc:
                        if (source.name != "navidrome"
                                or exc.response.status_code not in {404, 405, 501}):
                            raise
                        _LOGGER.info("Native metadata API unavailable; falling back to Subsonic API")
                        await _worker(writer.close)
                        writer = IndexWriter(self._database, lambda kind, value: _variants(value))
                        options.update(backend="subsonic", full=True)
                        await _worker(writer.begin, options)
                        await SubsonicApiSource(self, client).synchronize(writer)
                    if scan is not None:
                        end_scan = await self._scan_status(client)
                        if end_scan is None:
                            raise IndexerError("Upstream scan unavailable after synchronization; retrying")
                        if end_scan["count"] != scan["count"]:
                            # Publish the traversal, but keep unseen rows until a
                            # stable full reconciliation. No completed marker means
                            # the next refresh must fetch changes using our watermarks.
                            writer.progress["skip_generation_cleanup"] = True
                            writer.progress["scan"] = None
                            _LOGGER.warning("Upstream song count changed during synchronization; "
                                            "publishing index without generation cleanup, "
                                            "next refresh will synchronize changes")
                        else:
                            writer.progress["scan"] = end_scan
                    # Enumeration completed: only now can safe cleanup begin.
                    writer.progress["enumerated"] = True
                    await _worker(writer.commit_batch)
                    while not await _worker(writer.cleanup_batch):
                        pass
                    counts = await _worker(writer.commit)
                self._sync_status = "idle"
                _LOGGER.info("Search index refreshed: %d songs, %d artists, %d albums",
                             counts["songs"], counts["artists"], counts["albums"])
            except asyncio.CancelledError:
                self._sync_status = "cancelled"
                raise
            except Exception:
                self._sync_status = "failed"
                raise
            finally:
                if writer is not None:
                    if writer.skipped_songs:
                        self._warnings["invalid songs skipped"] += writer.skipped_songs
                    await _worker(writer.close)
                if self._warnings:
                    _LOGGER.warning("Search index metadata warnings: %s", "; ".join(
                        f"{key}={count}" for key, count in sorted(self._warnings.items())
                    ))

    async def _fetch_subsonic(self, writer: IndexWriter, client: httpx.AsyncClient) -> None:
        response = await self._request(client, "getArtists")
        artists = _object(response.get("artists"), "artists")
        artist_refs = {}
        for group in _objects(artists.get("index", []), "artist indexes"):
            for artist in _objects(group.get("artist", []), "artists"):
                try:
                    artist_refs[_identifier(artist.get("id"), "artist")] = artist
                except IndexerError:
                    self._warnings["invalid artists skipped"] += 1
        cursor = writer.progress["cursor"]
        resume = (cursor.get("artist", 0), cursor.get("album", 0), cursor.get("song", 0))
        seen_albums = set()
        for artist_offset, (artist_id, artist_ref) in enumerate(sorted(artist_refs.items())):
            if artist_offset < resume[0]:
                continue
            response = await self._request(client, "getArtist", id=artist_id)
            artist = _object(response.get("artist"), "artist")
            artist_name = _text(artist.get("name")) or _text(artist_ref.get("name"))
            await _worker(writer.add_artist, artist_id, artist_name)
            album_refs = {}
            for album in _complete_children(artist, "album", "albumCount", self._warnings):
                try:
                    album_refs[_identifier(album.get("id"), "album")] = album
                except IndexerError:
                    self._warnings["invalid albums skipped"] += 1
            for album_offset, (album_id, album_ref) in enumerate(sorted(album_refs.items())):
                if artist_offset == resume[0] and album_offset < resume[1]:
                    continue
                if album_id in seen_albums:
                    continue
                seen_albums.add(album_id)
                response = await self._request(client, "getAlbum", id=album_id)
                album = _object(response.get("album"), "album")
                album_name = _text(album.get("name")) or _text(album_ref.get("name"))
                album_artist = _text(album.get("artist")) or artist_name
                await _worker(writer.add_album, album_id, album_name, album_artist)
                records = _complete_children(album, "song", "songCount", self._warnings)
                start = resume[2] if (artist_offset, album_offset) == resume[:2] else 0
                size = min(self.page_size, _WRITE_BATCH_SIZE)
                for offset in range(start, len(records), size):
                    songs = [
                        (song.get("id"), _text(song.get("title")),
                         _text(song.get("artist")) or album_artist,
                         _text(song.get("album")) or album_name, album_artist)
                        for song in records[offset:offset + size]
                    ]
                    await _worker(writer.add_songs, songs)
                    cursor.update(artist=artist_offset, album=album_offset, song=offset + len(songs))
                    await _worker(writer.commit_batch)
                    self._log_progress(writer.song_count)
                    if self.page_delay_ms:
                        await asyncio.sleep(self.page_delay_ms / 1000)
                cursor.update(artist=artist_offset, album=album_offset + 1, song=0)
                await _worker(writer.commit_batch)
            cursor.update(artist=artist_offset + 1, album=0, song=0)
            await _worker(writer.commit_batch)

    async def run(self) -> None:
        """Refresh immediately, then periodically; cancellation propagates to the caller."""
        while True:
            try:
                await self.refresh()
            except Exception as exc:  # noqa: BLE001 -- retry all refresh failures without secrets
                # HTTP exception text can contain the token-bearing request URL.
                if isinstance(exc, IndexerError):
                    detail = str(exc)
                    detail = re.sub(r"https?://\S+", "[REDACTED]", detail,
                                    flags=re.IGNORECASE)
                    for credential in (self.password, self.username):
                        if credential:
                            detail = detail.replace(credential, "[REDACTED]")
                elif isinstance(exc, httpx.HTTPStatusError):
                    detail = f"HTTPStatusError: HTTP {exc.response.status_code}"
                else:
                    detail = type(exc).__name__
                _LOGGER.warning("Search index refresh failed; retaining previous index (%s)",
                                detail)
            await asyncio.sleep(self.refresh_interval)

    def work_rules(self, raw_query, *, kind=None):
        if kind not in (None, "songs") or self.max_query_variants <= 1:
            return None
        self._query_aliases.custom_path = self.custom_aliases_path
        groups = self._query_aliases.expand_by_kind(
            strip_query_quotes(raw_query), kind=kind, limit=32, include_complete=True)
        targets = tuple(value for value in groups.get("songs", ()) if isinstance(value, WorkTarget))
        entities = tuple(dict.fromkeys(value for group in ("albums", "artists")
                                       for value in groups.get(group, ())))
        return targets, entities, bool(groups.get("complete_works"))

    def resolve_work(self, raw_query, rules, suggestions, *, limit):
        """Intersect static and model work targets with the current library."""
        targets, entities, _ = rules
        if suggestions:
            targets = (*targets, *parse_targets(suggestions["song_queries"], 25))
            entities = (*entities, *suggestions["entity_aliases"])
        unique = {}
        for target in targets:
            key = normalized_text(target), normalized_text(target.artist)
            unique.setdefault(key, target)
        targets = tuple(unique.values())
        entities = tuple(dict.fromkeys(entities))
        result = SearchTerms([raw_query], targets=targets, titles=targets, entities=entities)
        core = {}
        for target in targets:
            candidates = self._database.work_songs(target, self._work_forms(target))
            matched = [song for song in candidates if target.matches(song)]
            if not matched and target.artist and candidates and distinctive_title(target):
                target = WorkTarget(str(target))
                matched = candidates
            ranked = rank_songs(matched, str(target))
            if ranked:
                core.setdefault(ranked[0]["id"], target)
                if len(core) == limit:
                    break

        aliases = [
            (WorkEntity(name), self._work_forms(name))
            for phrase, name in {normalized_text(value): value for value in entities}.items()
            if len(phrase) >= 3
        ]
        # Allow enough candidates to offset overlap with the core tracks.
        tagged = self._database.work_entity_songs(aliases, limit=limit)
        tagged = [(id_, entity) for id_, entity in tagged.items() if id_ not in core]
        core_count = min(len(core), max((limit * 2 + 2) // 3, limit - len(tagged)))
        result.song_ids = list(core.items())[:core_count] + tagged[:limit - core_count]
        return result

    def _work_forms(self, value):
        literal = self._query_forms((value, str(value).replace("～", "〜"),
                                     str(value).replace("〜", "～")))
        return literal, self._query_forms(work_lookup_anchors(value))

    def has_exact_music_name(self, query):
        return self._database.has_exact_music_name(self._query_forms([query]))

    def resolve_query(self, raw_query: str, *, kind: str | None = None) -> list[str]:
        """Return the original query and bounded FTS-ranked real metadata values."""
        query = strip_query_quotes(raw_query)
        normalized = _normalize(query)
        if (not normalized or len(raw_query) > 256 or self.max_query_variants == 1
                or (len(normalized) == 1 and normalized.isascii() and normalized.isalpha())
                or kind not in (None, "songs", "artists", "albums")):
            return [raw_query]
        # Do not abbreviate input: "Lemonade" must not match every "l" initial.
        self._query_aliases.custom_path = self.custom_aliases_path
        groups = self._query_aliases.expand_by_kind(query, kind=kind, limit=self.max_query_variants)
        targets = [value for value in groups.get("songs", ()) if isinstance(value, WorkTarget)]
        titles = list(groups.get("songs", ()))
        entities = [value for group in ("artists", "albums") for value in groups.get(group, ())]
        result = SearchTerms([raw_query], targets=targets, titles=titles, entities=entities)
        # Reserve bounded cross-language queries and give each work target one
        # slot before considering alternate recordings of a single title.
        if targets:
            for entity in entities:
                if entity not in ("Gundam", "ガンダム"):
                    continue
                matches = self._database.resolve(
                    "", self._query_forms([entity]), limit=2, kind=kind,
                    cache_token=self._query_aliases._stamp)
                if len(matches) > 1 and len(result) < self.max_query_variants:
                    term = matches[1] if kind == "songs" else entity
                    if term not in result:
                        result.append(term)
            for target in targets:
                names = self._database.work_titles(
                    target, self._query_forms([target]), limit=1,
                    cache_token=self._query_aliases._stamp)
                if names and len(result) < self.max_query_variants and names[0] not in result:
                    result.append(names[0])
        for group, candidates in groups.items():
            if len(result) >= self.max_query_variants:
                return result
            if not candidates or targets:
                continue
            forms = self._query_forms(candidates)
            matches = self._database.resolve(
                "", forms, limit=self.max_query_variants, kind=kind, match_kind=group,
                cache_token=self._query_aliases._stamp)
            result.extend(name for name in matches[1:] if name not in result
                          and len(result) < self.max_query_variants)
        if len(result) >= self.max_query_variants:
            return result
        matches = self._database.resolve(
            raw_query, self._query_forms([query]), limit=self.max_query_variants, kind=kind,
            cache_token=self._query_aliases._stamp)
        result.extend(name for name in matches[1:] if name not in result
                          and len(result) < self.max_query_variants)
        return result

    @staticmethod
    def _query_forms(candidates) -> tuple[str, ...]:
        return SearchIndexer._cached_query_forms(tuple(candidates))

    @staticmethod
    @lru_cache(maxsize=1024)
    def _cached_query_forms(candidates: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(dict.fromkeys(
            form for candidate in candidates for spelling in _spellings(candidate)
            for form in (spelling, spelling.replace(" ", "")) if form
        ))

    def local_hit_count(self, query: str, *, limit: int) -> int:
        """Count bounded song/artist matches, including exact-name matches."""
        query = strip_query_quotes(query)
        self._query_aliases.custom_path = self.custom_aliases_path
        groups = self._query_aliases.expand_by_kind(query, limit=self.max_query_variants)
        hits = self._database.match_ids(self._query_forms([query]), limit=limit)
        for kind in ("artists", "songs"):
            if len(hits) >= limit:
                break
            if groups.get(kind):
                hits.update(self._database.match_ids(
                    self._query_forms(groups[kind]), limit=limit, kinds=(kind,)))
        return min(len(hits), limit)

    def candidate_terms(self, candidate: str, *, kind: str) -> list[str]:
        forms = self._query_forms([candidate])
        return self._database.resolve("", forms, limit=self.max_query_variants, kind=kind)[1:]

    def verify_candidates(self, candidates: list[str]) -> list[str]:
        """AI strings are usable only when literal spellings match real metadata."""
        verified = []
        for candidate in candidates[:5]:
            forms = tuple(dict.fromkeys(form for spelling in _spellings(candidate)
                                        for form in (spelling, spelling.replace(" ", "")) if form))
            if self._database.hit_count(forms, limit=1, include_albums=True, require_ready=True):
                verified.append(candidate)
        return verified


_default_indexer: SearchIndexer | None = None


def set_default_indexer(indexer: SearchIndexer | None) -> None:
    """Install the index used by the module-level resolver; None clears it."""
    global _default_indexer
    _default_indexer = indexer


def resolve_query(raw_query: str) -> list[str]:
    """Resolve against the default index, or preserve input before initialization."""
    indexer = _default_indexer
    return indexer.resolve_query(raw_query) if indexer is not None else [raw_query]
