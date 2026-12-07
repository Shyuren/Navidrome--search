"""Request-local title constraints and stable song relevance ordering."""

import re
import unicodedata
from functools import lru_cache

from app.search_text import _simplified


@lru_cache(maxsize=8192)
def normalized_text(value):
    text = _simplified(str(value or ""))
    return " ".join("".join(
        " " if char != "∞" and unicodedata.category(char)[0] in "PS" else char for char in text
    ).split())


def contains_phrase(text, phrase):
    if not phrase:
        return False
    # Word boundaries prevent English targets such as Time from matching Sometimes.
    if phrase.isascii():
        return re.search(r"(?<!\w)" + re.escape(phrase) + r"(?!\w)", text) is not None
    if phrase[-1:].isdigit():
        return re.search(re.escape(phrase) + r"(?!\d)", text) is not None
    return phrase in text


_ARTIST_JOIN = re.compile(r"\s*[/&:;、]\s*|\b(?:feat(?:uring)?\.?|with|from)\s+", re.IGNORECASE)
_ARTIST_QUALIFIER = re.compile(r"\([^()]*\)|\[[^\[\]]*\]")


@lru_cache(maxsize=4096)
def artist_names(value):
    text = unicodedata.normalize("NFKC", str(value or ""))
    names = {normalized_text(text)}
    for name in _ARTIST_JOIN.split(text):
        primary = normalized_text(_ARTIST_QUALIFIER.sub(" ", name))
        names.add(normalized_text(name))
        if len(primary) >= 3:
            names.add(primary)
    return names - {""}


def distinctive_title(value):
    title = normalized_text(value)
    if re.search(r"[ぁ-ヿ㐀-鿿]", title):
        return len(title.replace(" ", "")) >= 4
    return (len(title.replace(" ", "")) >= 7 and " " in title
            or len(title) >= 5 and any(char in title for char in "φ∞")
            or len(title) >= 8 and len(re.findall(r"[a-z][A-Z]", value)) >= 2)


def work_lookup_anchors(value):
    # The v3 index stores literal punctuation. Also look up significant
    # fragments so equivalent punctuation can be checked against real titles.
    text = unicodedata.normalize("NFKC", str(value))
    parts = re.findall(r"[^\W_]+(?:∞[^\W_]+)*", text)
    if len(parts) < 2:
        return ()
    return tuple(sorted((part for part in parts if len(part) >= 4), key=len, reverse=True)[:2])


class WorkTarget(str):
    """A string-compatible core title carrying a directed artist constraint."""

    def __new__(cls, title, artist=None):
        instance = super().__new__(cls, title)
        instance.artist = artist.strip() if artist else None
        return instance

    def title_matches(self, title):
        title, target = normalized_text(title), normalized_text(self)
        if target and not target.isascii() and len(target) <= 2:
            return title == target or title.startswith(target + " ")
        return contains_phrase(title, target)

    def matches(self, item):
        return self.title_matches(item.get("title")) and (
            self.artist is None or not artist_names(self.artist).isdisjoint(artist_names(item.get("artist")))
        )


class WorkEntity:
    def __init__(self, name, album_id=None):
        self.name = name
        self.phrase = normalized_text(name)
        self.album_id = album_id

    def matches(self, item):
        return any(contains_phrase(normalized_text(item.get(field)), self.phrase)
                   for field in ("title", "album"))


class SearchTerms(list):
    """Resolved strings and ranking metadata from the same alias snapshot."""

    def __init__(self, terms, *, targets=(), titles=(), entities=()):
        super().__init__(terms)
        self.targets = tuple(targets)
        self.titles = tuple(titles)
        self.entities = tuple(entities)


_VERSION = re.compile(
    r"\b(live|remix|piano|off vocal|backing tracks?|instrumental|karaoke|tv[ -]?size)\b"
    r"|纯音乐|纯音楽|伴奏|钢琴|现场", re.IGNORECASE,
)
_STOP_WORDS = frozenset(["a", "an", "the", "we", "are", "is", "am", "be", "of", "to", "and", "or", "in", "on", "at", "for", "my", "your", "our", "i", "you"])


def rank_songs(items, query, titles=(), entities=(), core_ids=()):
    """Keep ties stable and rank whole titles ahead of broad entity matches."""
    original = normalized_text(query)
    targets = tuple(dict.fromkeys(normalized_text(title) for title in (query, *titles)))
    entity_terms = tuple(normalized_text(entity) for entity in entities)

    def score(item):
        title = normalized_text(item.get("title"))
        version = bool(_VERSION.search(title))
        if title and title in targets:
            return (0 if not version else 2, 0)
        if any(contains_phrase(title, target) for target in targets if target != original):
            return (1 if not version else 2, 0)
        metadata = [title, normalized_text(item.get("album")),
                    normalized_text(item.get("artist"))]
        if any(contains_phrase(field, term) for field in metadata for term in entity_terms):
            return (3, version)
        if any(contains_phrase(field, original) for field in metadata):
            return (4, version)
        # English stop-word overlap cannot outrank any meaningful target hit.
        for target in targets:
            words = set(re.findall(r"[a-z]+", target)) - _STOP_WORDS
            if words and all(contains_phrase(title, word) for word in words):
                return (5, version)
        return (6, version)

    ordered = sorted(items, key=score)
    directed = [target for target in titles if isinstance(target, WorkTarget)]
    if not directed and not core_ids:
        return ordered
    first, rest, seen = [], [], set()
    core_order = {id_: i for i, id_ in enumerate(core_ids)}
    for item in ordered:
        fields = item.attrib if hasattr(item, "attrib") else item
        match = next((i for i, target in enumerate(directed) if target.matches(fields)), None)
        if str(fields.get("id")) in core_order:
            first.append((core_order[str(fields["id"])], item))
            if match is not None:
                seen.add(match)
            continue
        if match is not None and match not in seen:
            seen.add(match)
            first.append((len(core_order) + match, item))
        else:
            rest.append(item)
    return [item for _, item in sorted(first, key=lambda pair: pair[0])] + rest
