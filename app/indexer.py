"""Persistent, locally searched metadata from the Subsonic JSON API.

``base_url`` includes any deployment prefix. Traversal deliberately omits
musicFolderId to fetch all folders visible to the indexing account. SQLite writes,
normalization and alias loading run in workers; no full-library Python snapshot
is retained. The synchronous resolver must also be called in a worker by ASGI.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import re
import secrets
import unicodedata
from collections.abc import Mapping
from functools import lru_cache
from pathlib import Path
from typing import Any

import httpx
from pypinyin import Style, lazy_pinyin
from zhconv import convert

from app.index_db import IndexDatabase, IndexWriter

__all__ = ["IndexerError", "SearchIndexer", "resolve_query", "set_default_indexer"]

_LOGGER = logging.getLogger(__name__)
_WRITE_BATCH_SIZE = 500
_PROGRESS_INTERVAL = 5000
# Common Japanese shinjitai and music-library characters not all covered by
# zhconv. This deliberately stays small; it is not Japanese transliteration.
_JAPANESE_KANJI = str.maketrans({
    "師": "师", "澤": "泽", "沢": "泽", "櫻": "樱", "桜": "樱", "駅": "站",
    "楽": "乐", "黒": "黑", "広": "广", "國": "国", "圀": "国", "円": "圆",
    "図": "图", "関": "关", "気": "气", "聲": "声", "戀": "恋",
    "変": "变", "帰": "归", "売": "卖", "読": "读", "竜": "龙", "龍": "龙",
    "斉": "齐", "斎": "斋", "辺": "边", "邊": "边", "浜": "滨", "濱": "滨",
    "実": "实", "學": "学", "栄": "荣", "榮": "荣", "夢": "梦",
    "鉄": "铁", "鐵": "铁", "続": "续", "續": "续", "緑": "绿", "綠": "绿",
    "歩": "步", "歳": "岁", "嵗": "岁", "恵": "惠", "徳": "德",
    "靑": "青", "靜": "静", "駆": "驱", "壊": "坏", "涙": "泪",
    "眞": "真", "髙": "高", "﨑": "崎",
})


class IndexerError(RuntimeError):
    """A Subsonic API error or an invalid metadata response."""


def strip_query_quotes(value: str) -> str:
    """Unwrap the paired double quotes used by some clients for search terms."""
    value = value.strip()
    if len(value) >= 2 and value.startswith('"') and value.endswith('"'):
        return value[1:-1].strip()
    return value


def _normalize(value: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


def _latin_initials(value: str) -> str:
    # Preserve Japanese and punctuation, abbreviating only Latin words.
    return re.sub(r"[A-Za-z]+", lambda match: match[0][0], value)


def _simplified(value: str) -> str:
    return convert(_normalize(value).translate(_JAPANESE_KANJI), "zh-cn")


def _spellings(value: str) -> tuple[str, ...]:
    normalized = _normalize(value)
    return tuple(dict.fromkeys((normalized, convert(normalized, "zh-cn"),
                                convert(normalized, "zh-tw"), _simplified(value))))


@lru_cache(maxsize=16384)
def _variants(value: str) -> tuple[str, ...]:
    variants: dict[str, None] = {}
    # Phrase dictionaries use simplified Chinese. Transliteration of traditional
    # spellings alone misreads e.g. 重慶 / 長安 / 音樂 / 銀行.
    text = _simplified(value)
    for candidate in (
        *_spellings(value),
        "".join(lazy_pinyin(text, errors=lambda part: part)),
        "".join(lazy_pinyin(text, style=Style.FIRST_LETTER, errors=_latin_initials)),
    ):
        normalized = _normalize(candidate)
        if normalized:
            variants[normalized] = None
            variants[normalized.replace(" ", "")] = None
    return tuple(variants)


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


def _complete_children(parent: dict[str, Any], key: str, count_key: str) -> list[dict[str, Any]]:
    children = _objects(parent.get(key, []), key)
    count = parent.get(count_key)
    if count is not None and (isinstance(count, bool) or not isinstance(count, int)
                              or count != len(children)):
        raise IndexerError(f"Incomplete Subsonic {key}: count does not match metadata")
    return children


def _text(value: Any) -> str:
    return value if isinstance(value, str) else ""


def _identifier(value: Any, label: str) -> str:
    if isinstance(value, bool) or not isinstance(value, (str, int)) or str(value) == "":
        raise IndexerError(f"Invalid Subsonic {label}: missing id")
    return str(value)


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
    ) -> None:
        if not math.isfinite(refresh_interval) or refresh_interval <= 0:
            raise ValueError("refresh_interval must be positive and finite")
        if page_size <= 0:
            raise ValueError("page_size must be positive")
        if max_query_variants < 1:
            raise ValueError("max_query_variants must be positive")
        if not str(db_path).strip() or str(db_path) == ":memory:":
            raise ValueError("db_path must be a persistent SQLite file")
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.refresh_interval = refresh_interval
        self.page_size = page_size
        self.max_query_variants = max_query_variants
        self.custom_aliases_path = Path(custom_aliases_path) if custom_aliases_path else None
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

    async def refresh(self) -> None:
        """Stream a complete library into one transaction, rolling back failures."""
        async with self._refresh_lock:
            self._sync_status = "syncing"
            writer = None
            try:
                aliases = await _worker(self._load_aliases, self.custom_aliases_path)
                writer = IndexWriter(self._database,
                                     lambda kind, value: self._entity_forms(kind, value, aliases))
                await _worker(writer.begin)
                await self._fetch_library(writer)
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
                    await _worker(writer.close)

    async def _fetch_library(self, writer: IndexWriter) -> None:
        songs: list[tuple[str, str, str, str, str]] = []
        seen_artists: set[str] = set()
        seen_albums: set[str] = set()
        next_progress = _PROGRESS_INTERVAL

        async def flush() -> None:
            nonlocal next_progress
            if songs:
                count = await _worker(writer.add_songs, songs)
                songs.clear()
                if count >= next_progress:
                    _LOGGER.info("Search index sync progress: %d songs, %d artists, %d albums",
                                 count, len(seen_artists), len(seen_albums))
                    next_progress = (count // _PROGRESS_INTERVAL + 1) * _PROGRESS_INTERVAL

        async with httpx.AsyncClient(timeout=httpx.Timeout(30.0, connect=10.0),
                                     trust_env=False) as client:
            response = await self._request(client, "getArtists")
            artists = _object(response.get("artists"), "artists")
            for group in _objects(artists.get("index", []), "artist indexes"):
                for artist_ref in _objects(group.get("artist", []), "artists"):
                    artist_id = _identifier(artist_ref.get("id"), "artist")
                    if artist_id in seen_artists:
                        continue
                    seen_artists.add(artist_id)
                    response = await self._request(client, "getArtist", id=artist_id)
                    artist = _object(response.get("artist"), "artist")
                    artist_name = _text(artist.get("name")) or _text(artist_ref.get("name"))
                    await _worker(writer.add_artist, artist_id, artist_name)
                    for album_ref in _complete_children(artist, "album", "albumCount"):
                        album_id = _identifier(album_ref.get("id"), "album")
                        if album_id in seen_albums:
                            continue
                        seen_albums.add(album_id)
                        response = await self._request(client, "getAlbum", id=album_id)
                        album = _object(response.get("album"), "album")
                        album_name = _text(album.get("name")) or _text(album_ref.get("name"))
                        album_artist = _text(album.get("artist")) or artist_name
                        await _worker(writer.add_album, album_id, album_name, album_artist)
                        for song in _complete_children(album, "song", "songCount"):
                            title = _text(song.get("title"))
                            if not title.strip():
                                raise IndexerError("Invalid Subsonic song: missing title")
                            song_id = _identifier(song.get("id"), "song")
                            song_artist = _text(song.get("artist")) or album_artist
                            song_album = _text(song.get("album")) or album_name
                            songs.append((song_id, title, song_artist, song_album, album_artist))
                            if len(songs) >= _WRITE_BATCH_SIZE:
                                await flush()
            await flush()

    async def run(self) -> None:
        """Refresh immediately, then periodically; cancellation propagates to the caller."""
        while True:
            try:
                await self.refresh()
            except Exception as exc:  # noqa: BLE001 -- retry all refresh failures without secrets
                # HTTP exception text can contain the token-bearing request URL.
                if isinstance(exc, IndexerError):
                    detail = str(exc)
                    detail = re.sub(r"https?://\S+", "[redacted URL]", detail,
                                    flags=re.IGNORECASE)
                    for credential in (self.password, self.username):
                        if credential:
                            detail = detail.replace(credential, "[redacted]")
                elif isinstance(exc, httpx.HTTPStatusError):
                    detail = f"HTTPStatusError: HTTP {exc.response.status_code}"
                else:
                    detail = type(exc).__name__
                _LOGGER.warning("Search index refresh failed; retaining previous index (%s)",
                                detail)
            await asyncio.sleep(self.refresh_interval)

    def resolve_query(self, raw_query: str, *, kind: str | None = None) -> list[str]:
        """Return the original query and bounded FTS-ranked real metadata values."""
        query = strip_query_quotes(raw_query)
        normalized = _normalize(query)
        if (not normalized or len(raw_query) > 256 or self.max_query_variants == 1
                or (len(normalized) == 1 and normalized.isascii() and normalized.isalpha())
                or kind not in (None, "songs", "artists", "albums")):
            return [raw_query]
        # Do not abbreviate input: "Lemonade" must not match every "l" initial.
        forms = tuple(dict.fromkeys(form for spelling in _spellings(query)
                                    for form in (spelling, spelling.replace(" ", "")) if form))
        return self._database.resolve(raw_query, forms, limit=self.max_query_variants, kind=kind)


_default_indexer: SearchIndexer | None = None


def set_default_indexer(indexer: SearchIndexer | None) -> None:
    """Install the index used by the module-level resolver; None clears it."""
    global _default_indexer
    _default_indexer = indexer


def resolve_query(raw_query: str) -> list[str]:
    """Resolve against the default index, or preserve input before initialization."""
    indexer = _default_indexer
    return indexer.resolve_query(raw_query) if indexer is not None else [raw_query]
