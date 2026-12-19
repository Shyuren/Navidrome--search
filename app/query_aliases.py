"""Small, atomically replaced query dictionaries, independent of metadata sync."""

import json
import threading
from pathlib import Path

from app.search_text import _normalize, _variants

KINDS = ("artists", "albums", "songs")


def load_groups(paths):
    from app.m4_sync.isolation import safe

    groups = {kind: {} for kind in (*KINDS, "song_queries")}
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
                if not safe(canonical) or not all(map(safe, alternatives)):
                    continue
                if kind == "song_queries":
                    if (len(canonical) > 256 or not 1 <= len(alternatives) <= 3
                            or any(len(name) > 256 for name in alternatives)):
                        raise ValueError("Song queries require 1-3 bounded core titles")
                    # A custom rule replaces the same trigger, keeping its fan-out
                    # bounded. Existing bidirectional groups still append aliases.
                    groups[kind][canonical.strip()] = list(dict.fromkeys(
                        name.strip() for name in alternatives))
                else:
                    groups[kind].setdefault(canonical.strip(), []).extend(
                        name.strip() for name in alternatives)
    return groups


def _lookup(groups):
    lookup = {group: {} for group in KINDS}

    def add(group, trigger, candidates):
        for form in _variants(trigger):
            values = lookup[group].setdefault(form, [])
            values.extend(candidate for candidate in candidates if candidate not in values)

    for group in KINDS:
        for canonical, alternatives in groups[group].items():
            names = tuple(dict.fromkeys((canonical, *alternatives)))
            for name in names:
                add(group, name, names)
    for trigger, targets in groups["song_queries"].items():
        # Register only the work/meme spelling. Targets never point back to a
        # work, and are not recursively expanded into unrelated rules.
        add("songs", trigger, targets)
    return lookup


def bind_catalog_aliases(connection, catalog_version, custom_path=None, verified=()):
    """Bind dictionary proposals only after reconciling actual catalog names.

    Ambiguous same-name IDs stay pending. Work/meme entries remain directional;
    none of these proposals changes an entity's own name-to-lexeme references.
    """
    from app.catalog_schema import MAX_FORM_LENGTH, MAX_FORMS_PER_NAME, NORMALIZER_VERSION

    paths = [Path(__file__).with_name("aliases.json"),
             Path(__file__).with_name("work_aliases.json")]
    if custom_path:
        paths.append(Path(custom_path))
    groups = load_groups(paths)

    def targets(kind, names):
        found = set()
        for name in names:
            found.update(row[0] for row in connection.execute("""
                SELECT e.upstream_id FROM lexeme l
                JOIN entity_lexeme el ON el.lexeme_id=l.pk
                JOIN catalog_entity e ON e.pk=el.entity_pk
                WHERE l.key=? AND e.kind=? AND e.missing=0
                """, (f"{NORMALIZER_VERSION}:{_normalize(name)}", kind)))
        return found

    def bind(kind, names, candidates):
        if len(candidates) != 1:
            for name in names:
                connection.execute("INSERT OR IGNORE INTO alias_pending VALUES(?,?,?)",
                                   (kind, name, "ambiguous" if candidates else "absent"))
            return
        target = next(iter(candidates))
        for name in names:
            forms = tuple(dict.fromkeys(form[:MAX_FORM_LENGTH] for form in _variants(name)))
            key = f"{NORMALIZER_VERSION}:alias:{_normalize(name)}"
            connection.execute("INSERT OR IGNORE INTO lexeme(key) VALUES(?)",
                               (key,))
            lexeme = connection.execute("SELECT pk FROM lexeme WHERE key=?",
                                        (key,)).fetchone()[0]
            for form in forms[:MAX_FORMS_PER_NAME]:
                inserted = connection.execute("""INSERT OR IGNORE INTO lexeme_form
                    (lexeme_id,form_type,form) VALUES(?,'alias',?) RETURNING pk""",
                    (lexeme, form)).fetchone()
                if inserted:
                    connection.execute("INSERT INTO lexeme_trigram(rowid,form,lexeme_id) "
                                       "VALUES(?,?,?)", (inserted[0], form, lexeme))
                form_id = connection.execute("SELECT pk FROM lexeme_form "
                                             "WHERE lexeme_id=? AND form=?",
                                             (lexeme, form)).fetchone()[0]
                connection.execute("""INSERT OR IGNORE INTO alias_target
                    (form_id,target_kind,target_id,catalog_version) VALUES(?,?,?,?)""",
                    (form_id, kind, target, catalog_version))

    for plural in KINDS:
        kind = plural[:-1]
        for canonical, alternatives in groups[plural].items():
            names = tuple(dict.fromkeys((canonical, *alternatives)))
            bind(kind, names, targets(kind, names))
    for trigger, names in groups["song_queries"].items():
        for name in names:
            bind("song", (trigger,), targets("song", (name,)))
    for kind, ident, aliases in verified:
        bind(kind, aliases, {ident})


class QueryAliases:
    def __init__(self, custom_path=None, *, builtin_path=None, builtin_queries_path=None):
        self.builtin_path = builtin_path or Path(__file__).with_name("aliases.json")
        self.builtin_queries_path = builtin_queries_path or (
            Path(__file__).with_name("work_aliases.json") if builtin_path is None else None)
        self.custom_path = custom_path
        self._lock = threading.Lock()
        self._stamp = None
        self._lookup = {kind: {} for kind in KINDS}

    def expand_by_kind(self, query, *, kind=None, limit=8):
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
            return {
                group: list(dict.fromkeys(name for key in keys
                                         for name in self._lookup.get(group, {}).get(key, ())))[:limit]
                for group in kinds
            }

    def expand(self, query, *, kind=None, limit=8):
        groups = self.expand_by_kind(query, kind=kind, limit=limit)
        return list(dict.fromkeys(name for names in groups.values() for name in names))[:limit]
