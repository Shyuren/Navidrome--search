"""Immutable, locally searched metadata snapshots from the Subsonic JSON API.

``base_url`` is the Navidrome root URL (including any deployment prefix).
The all-artists traversal deliberately does not select a musicFolderId: Subsonic
then returns every music folder available to the configured account. ``page_size``
is accepted for API compatibility; this traversal uses no paginated endpoints.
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
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from types import MappingProxyType
from typing import Any

import httpx
from pypinyin import Style, lazy_pinyin
from zhconv import convert

__all__ = ["IndexerError", "SearchIndexer", "resolve_query", "set_default_indexer"]

_LOGGER = logging.getLogger(__name__)
_MAX_RESULTS = 20


class IndexerError(RuntimeError):
    """A Subsonic API error or an invalid metadata response."""


def _normalize(value: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


def _latin_initials(value: str) -> str:
    # Preserve Japanese and punctuation, abbreviating only Latin words.
    return re.sub(r"[A-Za-z]+", lambda match: match[0][0], value)


def _spellings(value: str) -> tuple[str, ...]:
    normalized = _normalize(value)
    return tuple(dict.fromkeys((normalized, convert(normalized, "zh-cn"), convert(normalized, "zh-tw"))))


@lru_cache(maxsize=16384)
def _variants(value: str) -> tuple[str, ...]:
    variants: dict[str, None] = {}
    # Phrase dictionaries use simplified Chinese. Transliteration of traditional
    # spellings alone misreads e.g. 重慶 / 長安 / 音樂 / 銀行.
    text = convert(_normalize(value), "zh-cn")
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


@dataclass(frozen=True)
class _Snapshot:
    postings: Mapping[str, tuple[str, ...]]
    scoped_postings: Mapping[str, Mapping[str, tuple[str, ...]]]


_EMPTY_SNAPSHOT = _Snapshot(MappingProxyType({}), MappingProxyType({}))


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
    ) -> None:
        if not math.isfinite(refresh_interval) or refresh_interval <= 0:
            raise ValueError("refresh_interval must be positive and finite")
        if page_size <= 0:
            raise ValueError("page_size must be positive")
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.refresh_interval = refresh_interval
        self.page_size = page_size
        self.custom_aliases_path = Path(custom_aliases_path) if custom_aliases_path else None
        self._snapshot = _EMPTY_SNAPSHOT
        self._refresh_lock = asyncio.Lock()
        self._aliases = self._load_aliases()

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
                detail = f"{error.get('code', 'unknown')}: {error.get('message', 'request failed')}"
            else:
                detail = "missing success status or malformed error"
            raise IndexerError(f"Subsonic {method} failed ({detail})")
        return envelope

    async def refresh(self) -> None:
        """Fetch a complete library; raise on failure without changing the snapshot."""
        async with self._refresh_lock:
            aliases = await asyncio.to_thread(self._load_aliases, self.custom_aliases_path)
            songs: list[tuple[str, str, str]] = []
            metadata: list[tuple[str, str]] = []
            seen_artists: set[str] = set()
            seen_albums: set[str] = set()
            async with httpx.AsyncClient(timeout=httpx.Timeout(30.0, connect=10.0)) as client:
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
                        metadata.append(("artists", artist_name))
                        for album_ref in _complete_children(artist, "album", "albumCount"):
                            album_id = _identifier(album_ref.get("id"), "album")
                            if album_id in seen_albums:
                                continue
                            seen_albums.add(album_id)
                            response = await self._request(client, "getAlbum", id=album_id)
                            album = _object(response.get("album"), "album")
                            album_name = _text(album.get("name")) or _text(album_ref.get("name"))
                            album_artist = _text(album.get("artist")) or artist_name
                            metadata.extend((("albums", album_name), ("artists", album_artist)))
                            for song in _complete_children(album, "song", "songCount"):
                                title = _text(song.get("title"))
                                if not title:
                                    raise IndexerError("Invalid Subsonic song: missing title")
                                song_artist = _text(song.get("artist")) or album_artist
                                song_album = _text(song.get("album")) or album_name
                                songs.append((title, song_artist, song_album))
                                # Also associate compilation tracks with their album artist.
                                if album_artist and album_artist != song_artist:
                                    songs.append((title, album_artist, song_album))
            snapshot = self._build_snapshot(songs, metadata, aliases=aliases)
            self._aliases = aliases
            self._snapshot = snapshot
            _LOGGER.info("Search index refreshed: %d songs, %d keys", len(songs), len(snapshot.postings))

    def _build_snapshot(
        self, songs: list[tuple[str, str, str]], metadata: list[tuple[str, str]],
        *, aliases: Mapping[str, Mapping[str, tuple[str, ...]]] | None = None,
    ) -> _Snapshot:
        alias_groups = self._aliases if aliases is None else aliases
        postings: dict[str, dict[str, None]] = {}
        scoped: dict[str, dict[str, dict[str, None]]] = {
            kind: {} for kind in ("songs", "artists", "albums")
        }

        def add(
            kind: str, value: str, targets: tuple[str, ...], *, scope: str
        ) -> None:
            if not value.strip():
                return
            forms = dict.fromkeys(_variants(value))
            aliases = alias_groups.get(kind, {})
            for spelling in _spellings(value):
                for key in (spelling, spelling.replace(" ", "")):
                    forms.update(dict.fromkeys(aliases.get(key, ())))
            for form in forms:
                matches = postings.setdefault(form, {})
                for target in targets:
                    if target and len(matches) < _MAX_RESULTS:
                        matches[target] = None
                matches = scoped[scope].setdefault(form, {})
                for target in targets:
                    if target and len(matches) < _MAX_RESULTS:
                        matches[target] = None

        # Reserve bounded postings for song titles before adding metadata fallbacks.
        for title, _, _ in songs:
            add("songs", title, (title,), scope="songs")
        for title, artist, album in songs:
            add("artists", artist, (title,), scope="songs")
            add("albums", album, (title,), scope="songs")
        for _, artist, album in songs:
            add("artists", artist, (artist,), scope="artists")
            add("albums", album, (album,), scope="albums")
        for kind, value in metadata:
            add(kind, value, (value,), scope=kind)
        return _Snapshot(
            MappingProxyType({key: tuple(values) for key, values in postings.items()}),
            MappingProxyType({
                kind: MappingProxyType({key: tuple(values) for key, values in entries.items()})
                for kind, entries in scoped.items()
            }),
        )

    async def run(self) -> None:
        """Refresh immediately, then periodically; cancellation propagates to the caller."""
        while True:
            try:
                await self.refresh()
            except Exception:
                _LOGGER.warning("Search index refresh failed; retaining previous snapshot", exc_info=True)
            await asyncio.sleep(self.refresh_interval)

    def resolve_query(self, raw_query: str, *, kind: str | None = None) -> list[str]:
        """Return the original query and up to 19 matching real metadata values."""
        result = [raw_query]
        if not raw_query.strip():
            return result
        # Index entries already contain pinyin and initials. Abbreviating an
        # English query here would make e.g. "Lemonade" match any "l" entry.
        forms = tuple(dict.fromkeys(form for spelling in _spellings(raw_query)
                                    for form in (spelling, spelling.replace(" ", ""))))
        snapshot = self._snapshot
        postings = snapshot.postings if kind is None else snapshot.scoped_postings.get(kind, {})
        seen = {raw_query}

        def append(targets: tuple[str, ...]) -> bool:
            for target in targets:
                if target not in seen:
                    seen.add(target)
                    result.append(target)
                    if len(result) == _MAX_RESULTS:
                        return True
            return False

        # Exact spellings, aliases and transliterations take priority over partials.
        for form in forms:
            if append(postings.get(form, ())):
                return result
        for key, targets in postings.items():
            if any(form in key for form in forms) and append(targets):
                break
        return result


_default_indexer: SearchIndexer | None = None


def set_default_indexer(indexer: SearchIndexer | None) -> None:
    """Install the index used by the module-level resolver; None clears it."""
    global _default_indexer
    _default_indexer = indexer


def resolve_query(raw_query: str) -> list[str]:
    """Resolve against the default index, or preserve input before initialization."""
    indexer = _default_indexer
    return indexer.resolve_query(raw_query) if indexer is not None else [raw_query]
