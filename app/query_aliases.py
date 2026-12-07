"""Small, atomically replaced query dictionaries, independent of metadata sync."""

import json
import threading
from pathlib import Path

from app.search_text import _normalize, _variants

KINDS = ("artists", "albums", "songs")


def load_groups(paths):
    groups = {kind: {} for kind in KINDS}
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
                        or not isinstance(alternatives, list)
                        or any(not isinstance(name, str) or not name.strip()
                               for name in alternatives)):
                    raise ValueError("Invalid alias entry")
                groups[kind].setdefault(canonical.strip(), []).extend(
                    name.strip() for name in alternatives)
    return groups


class QueryAliases:
    def __init__(self, custom_path=None, *, builtin_path=None):
        self.builtin_path = builtin_path or Path(__file__).with_name("aliases.json")
        self.custom_path = custom_path
        self._lock = threading.Lock()
        self._stamp = None
        self._lookup = {kind: {} for kind in KINDS}

    def expand_by_kind(self, query, *, kind=None, limit=8):
        # Stat only the two small files per query. Include inode/size so atomic
        # replacements and coarse timestamp filesystems are handled as well.
        with self._lock:
            paths = [self.builtin_path]
            if self.custom_path:
                paths.append(Path(self.custom_path))
            try:
                stamp = tuple((str(path), stat.st_mtime_ns, stat.st_ino, stat.st_size)
                              for path in paths for stat in (path.stat(),))
            except OSError:
                stamp = tuple(str(path) for path in paths)
            if stamp != self._stamp:
                try:
                    groups = load_groups(paths)
                    lookup = {group: {} for group in KINDS}
                    for group, entries in groups.items():
                        for canonical, alternatives in entries.items():
                            names = tuple(dict.fromkeys((canonical, *alternatives)))
                            for name in names:
                                for form in _variants(name):
                                    values = lookup[group].setdefault(form, [])
                                    for candidate in names:
                                        if candidate not in values:
                                            values.append(candidate)
                except (OSError, ValueError, UnicodeError):
                    # Keep the last complete snapshot, including on partial writes.
                    # Retry only when mtime changes; no user text or paths logged.
                    if self._stamp is None:
                        # A missing custom file must not disable built-in aliases.
                        try:
                            groups = load_groups([self.builtin_path])
                            for group, entries in groups.items():
                                for canonical, alternatives in entries.items():
                                    for name in (canonical, *alternatives):
                                        for form in _variants(name):
                                            self._lookup[group].setdefault(form, []).append(canonical)
                        except (OSError, ValueError, UnicodeError):
                            pass
                else:
                    self._lookup = lookup
                self._stamp = stamp
            normalized = _normalize(query)
            keys = (normalized, normalized.replace(" ", ""))
            # Native songs can also search songs by translated artist/album.
            kinds = KINDS if kind in (None, "songs") else (kind,)
            return {
                group: list(dict.fromkeys(name for key in keys
                                         for name in self._lookup.get(group, {}).get(key, ())))[:limit]
                for group in kinds
            }

    def expand(self, query, *, kind=None, limit=8):
        groups = self.expand_by_kind(query, kind=kind, limit=limit)
        return list(dict.fromkeys(name for names in groups.values() for name in names))[:limit]
