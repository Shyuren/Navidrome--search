"""Conservative Native query parsing and authorization-aware result ordering."""

import json
import re
from dataclasses import dataclass
from itertools import groupby
from urllib.parse import unquote_plus

from app.catalog_models import EntityRef
from app.indexer import strip_query_quotes
from app.search_rank import rank_ids


@dataclass(frozen=True)
class NativeSearch:
    kind: str
    term: str
    params: tuple
    start: int
    end: int
    sort: str | None
    restrict_ids: frozenset[str] | None = None
    has_library_filter: bool = False
    fallback_filters: str | None = None


def encode_envelope(data):
    return json.dumps(data, ensure_ascii=False).replace("+", r"\u002b").replace("%", r"\u0025")


def parse_envelope(value):
    # Plain JSON preserves literal + and %. Only encoded envelopes receive the
    # extra decode; malformed escapes are rejected unless '%' is literal text.
    try:
        data = json.loads(value)
    except ValueError:
        if re.search(r"%(?![0-9a-fA-F]{2})", value):
            raise ValueError("Invalid envelope escape") from None
        data = json.loads(unquote_plus(value))
    if re.search(r"%(?![0-9a-fA-F]{2}|[^A-Za-z0-9]|$)", value):
        raise ValueError("Invalid envelope escape")
    if not isinstance(data, dict):
        raise TypeError("Invalid envelope object")
    return data


def parse_search(path, method, query):
    match = re.fullmatch(r"/api/(song|album|artist)/?", path)
    if method != "GET" or not match:
        return None
    kind = match[1]
    text_keys = {"title" if kind == "song" else "name", "q", "query"}
    filters = {"id", "album_id", "artist_id", "library_id", "year", "genre_id", "starred"}
    supported = text_keys | filters | {"_start", "_end", "_sort", "_order",
                                        "_filters", "filter", "_filter"}
    if any(key not in supported for key, _ in query):
        return None
    first = dict(reversed(query))
    for key in ("_start", "_end", "_sort", "_order", "_filters", "filter", "_filter"):
        if sum(name == key for name, _ in query) > 1:
            return None
    try:
        envelopes = {key: parse_envelope(value) for key, value in query
                     if key in {"_filters", "filter", "_filter"}}
        if any(set(data) - text_keys - filters for data in envelopes.values()):
            return None
        if any("id" in data for key, data in envelopes.items() if key != "_filters"):
            return None
        from app.native_hydrate import valid_id

        restrictions = [value for name, value in query if name == "id"]
        for data in envelopes.values():
            if "id" in data:
                ids = data["id"]
                ids = [ids] if isinstance(ids, str) else ids
                if not isinstance(ids, list) or any(not isinstance(v, str) for v in ids):
                    return None
                if any(value.strip() and not valid_id(value) for value in ids):
                    return None
                if not restrictions:
                    restrictions = ids
        if any(value.strip() and not valid_id(value) for value in restrictions):
            return None
        restrict_ids = frozenset(value for value in restrictions if value.strip()) or None
        libraries = [value for name, value in query if name == "library_id"]
        libraries.extend(data["library_id"] for data in envelopes.values() if "library_id" in data)
        if libraries and (len(libraries) != 1 or isinstance(libraries[0], bool)
                          or not str(libraries[0]).isdigit() or int(libraries[0]) <= 0):
            return None
        direct = text_keys & first.keys()
        envelope_keys = set().union(*(text_keys & data.keys() for data in envelopes.values()))
        if len(direct | envelope_keys) != 1:
            return None
        key = next(iter(direct | envelope_keys))
        values = [data[key] for data in envelopes.values() if key in data]
        if direct:
            term = first[key]
        elif len(values) == 1:
            term = values[0]
        else:
            return None
        if not isinstance(term, str):
            return None
        term = strip_query_quotes(term)
        if not term or len(term) > 256:
            return None
        start, end = int(first.get("_start", "0")), int(first.get("_end", "20"))
        if start < 0 or end < start:
            return None
        sort = first.get("_sort")
        if sort is not None and sort not in {"relevance", "title" if kind == "song" else "name", "id"}:
            return None
        if "_order" in first and (sort is None or first["_order"] not in {"ASC", "DESC"}):
            return None
        params = []
        for name, value in query:
            if name in text_keys or name in {"_start", "_end"}:
                continue
            if sort == "relevance" and name in {"_sort", "_order"}:
                continue
            if name in envelopes:
                value = encode_envelope({k: v for k, v in envelopes[name].items() if k != key})
            params.append((name, value))
        # 0.64.2 ignores singular envelopes. Mirror unambiguous restrictions
        # for hydration while retaining the client's legacy parameter.
        fallback_filters = None
        if len(envelopes) == 1 and "_filters" not in envelopes:
            data = next(iter(envelopes.values()))
            remaining = {k: v for k, v in data.items() if k != key}
            if not data.keys() & first.keys():
                fallback_filters = encode_envelope(data)
                if remaining:
                    params.append(("_filters", encode_envelope(remaining)))
        return NativeSearch(kind, term, tuple(params), start, end, sort, restrict_ids,
                            has_library_filter=bool(libraries), fallback_filters=fallback_filters)
    except (ValueError, TypeError, StopIteration):
        return None


def ordered_entities(candidates, entities, spec, budget):
    if spec.sort and spec.sort != "relevance":
        # Retain upstream comparison semantics. Only resolve equal-key runs.
        if any(spec.sort not in row or row[spec.sort] is None for row in entities):
            return entities
        ordered = []
        for _, group in groupby(entities, key=lambda row: row.get(spec.sort)):
            ordered.extend(sorted(group, key=lambda row: row["id"]))
        return ordered
    visible = {row["id"]: row for row in entities}

    def allowed(hit, proof):
        row = visible.get(hit.entity_id)
        if row is None:
            return False
        if proof.relation_id is None:
            return True
        library = row.get("libraryId", row.get("library_id"))
        if type(library) is not int or library != proof.library_id:
            return False
        if proof.field == "album":
            return row.get("albumId") == proof.relation_id
        if proof.role != "main":
            return False
        if "artists" in row:
            artists = row["artists"]
            if not isinstance(artists, list):
                return False
            actual = [item["id"] for item in artists if isinstance(item, dict)
                      and item.get("role") == "main" and isinstance(item.get("id"), str)]
            if hit.kind == "song" and len(actual) != len(artists):
                return False
        else:
            actual = [row.get("artistId")]
        if proof.relation_id not in actual:
            return False
        if hit.kind == "album":
            return True
        # Recording folding requires proof of every main credit on both sides.
        return hit.main_artists_complete and set(actual) == {
            item.relation_id for item in hit.main_artists}

    ranked = rank_ids(candidates, authorized_ids=frozenset(
        EntityRef(spec.kind, value) for value in visible), evidence_allowed=allowed, budget=budget)
    if ranked.truncated:
        raise ValueError("Ranking deadline")
    if any(hit.evidence for hit in candidates.hits):
        return [visible[ref.upstream_id] for ref in ranked.ids]
    # Evidence-free candidate providers define their own stable preselection;
    # they receive no relationship scores or recording folding.
    return [visible[value] for value in dict.fromkeys(hit.entity_id for hit in candidates.hits)
            if value in visible]
