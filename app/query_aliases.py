"""Small, atomically replaced query dictionaries, independent of metadata sync."""

import json
import threading
from pathlib import Path

from app.search_ranking import WorkTarget
from app.search_text import _normalize, _variants


def unique_targets(values):
    result = []
    seen = set()
    for value in values:
        key = (str(value), getattr(value, "artist", None), isinstance(value, WorkTarget))
        if key not in seen:
            seen.add(key)
            result.append(value)
    return result


def parse_targets(values, limit):
    if not isinstance(values, list) or len(values) > limit:
        raise ValueError("Invalid song query list")
    targets = []
    for value in values:
        artist = None
        if isinstance(value, dict):
            if value.keys() - {"title", "artist"}:
                raise ValueError("Invalid song query fields")
            artist = value.get("artist")
            if "artist" in value and (not isinstance(artist, str)
                    or not artist.strip() or len(artist) > 256):
                raise ValueError("Invalid song query artist")
            value = value.get("title")
        if not isinstance(value, str) or not value.strip() or len(value) > 256:
            raise ValueError("Invalid song query title")
        targets.append(WorkTarget(value.strip(), artist))
    return unique_targets(targets)


KINDS = ("artists", "albums", "songs")


def load_groups(paths):
    groups = {kind: {} for kind in (*KINDS, "song_queries", "complete_works")}
    for path in paths:
        with path.open(encoding="utf-8") as source:
            data = json.load(source)
        if not isinstance(data, dict) or data.keys() - groups.keys():
            raise ValueError("Invalid alias groups")
        for kind, entries in data.items():
            if not isinstance(entries, dict):
                raise ValueError("Invalid alias group")  # noqa: TRY004 -- malformed JSON document
            for canonical, alternatives in entries.items():
                if (not isinstance(canonical, str) or not canonical.strip()
                        or not isinstance(alternatives, list)):
                    raise ValueError("Invalid alias entry")
                if kind == "complete_works":
                    if alternatives:
                        raise ValueError("Complete work markers must be empty lists")
                    groups[kind][canonical.strip()] = []
                elif kind == "song_queries":
                    if len(canonical) > 256 or not 1 <= len(alternatives) <= 32:
                        raise ValueError("Song queries require 1-32 bounded core titles")
                    targets = parse_targets(alternatives, 32)
                    groups[kind][canonical.strip()] = targets
                else:
                    if any(not isinstance(name, str) or not name.strip() for name in alternatives):
                        raise ValueError("Invalid alias entry")
                    groups[kind].setdefault(canonical.strip(), []).extend(
                        name.strip() for name in alternatives)
    return groups


def _lookup(groups):
    lookup = {group: {} for group in (*KINDS, "complete_works")}

    def add(group, trigger, candidates):
        for form in _variants(trigger):
            values = lookup[group].setdefault(form, [])
            values[:] = unique_targets([*values, *candidates])

    for group in KINDS:
        for canonical, alternatives in groups[group].items():
            names = tuple(dict.fromkeys((canonical, *alternatives)))
            for name in names:
                add(group, name, names)
                if (group == "albums" and canonical in groups["song_queries"]
                        and name not in groups["song_queries"]):
                    add("songs", name, groups["song_queries"][canonical])
    for trigger, targets in groups["song_queries"].items():
        # Register only the work/meme spelling. Targets never point back to a
        # work, and are not recursively expanded into unrelated rules.
        add("songs", trigger, targets)
    for trigger in groups["complete_works"]:
        add("complete_works", trigger, [trigger])
    return lookup


class QueryAliases:
    def __init__(self, custom_path=None, *, builtin_path=None, builtin_queries_path=None):
        self.builtin_path = builtin_path or Path(__file__).with_name("aliases.json")
        self.builtin_queries_path = builtin_queries_path or (
            Path(__file__).with_name("work_aliases.json") if builtin_path is None else None)
        self.custom_path = custom_path
        self._lock = threading.Lock()
        self._stamp = None
        self._lookup = {kind: {} for kind in KINDS}

    def expand_by_kind(self, query, *, kind=None, limit=8, include_complete=False):
        # Stat only the small dictionaries per query. Include inode/size so atomic
        # replacements and coarse timestamp filesystems are handled as well.
        with self._lock:
            builtin_paths = [self.builtin_path]
            if self.builtin_queries_path:
                builtin_paths.append(Path(self.builtin_queries_path))
            paths = list(builtin_paths)
            if self.custom_path:
                paths.append(Path(self.custom_path))
            try:
                stamp = tuple((str(path), stat.st_mtime_ns, stat.st_ino, stat.st_size)
                              for path in paths for stat in (path.stat(),))
            except OSError:
                stamp = tuple(str(path) for path in paths)
            if stamp != self._stamp:
                try:
                    lookup = _lookup(load_groups(paths))
                except (OSError, ValueError, UnicodeError):
                    # Keep the last complete snapshot, including on partial writes.
                    # Retry only when mtime changes; no user text or paths logged.
                    if self._stamp is None:
                        # A missing custom file must not disable built-in aliases.
                        try:
                            self._lookup = _lookup(load_groups(builtin_paths))
                        except (OSError, ValueError, UnicodeError):
                            pass
                else:
                    self._lookup = lookup
                self._stamp = stamp
            normalized = _normalize(query)
            keys = (normalized, normalized.replace(" ", ""))
            # Native songs can also search songs by translated artist/album.
            kinds = KINDS if kind in (None, "songs") else (kind,)
            if include_complete:
                kinds = (*kinds, "complete_works")
            return {
                group: unique_targets(name for key in keys
                                      for name in self._lookup.get(group, {}).get(key, ()))[:limit]
                for group in kinds
            }

    def expand(self, query, *, kind=None, limit=8):
        groups = self.expand_by_kind(query, kind=kind, limit=limit)
        return list(dict.fromkeys(name for names in groups.values() for name in names))[:limit]
