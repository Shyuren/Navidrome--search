"""Navidrome 网页端 /api/{song,album,artist} 查询解析与授权后重排。

解析采取保守策略：遇到不支持的参数、重复分页字段、畸形 JSON envelope 或非法排序时
一律返回 None 让代理原样透传给上游，宁可不增强也绝不改变客户端原有过滤语义。
"""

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
    """序列化 _filters JSON 时转义 + 和 %，避免经过再次 URL 解码时被当成空格或百分号转义。"""
    return json.dumps(data, ensure_ascii=False).replace("+", r"\u002b").replace("%", r"\u0025")


def parse_envelope(value):
    # 纯 JSON 允许直接包含字面量 + 和 %；只有外层仍带 URL 编码时才补一次 unquote_plus，
    # 同时拒绝畸形百分号转义，防止上游和代理对同一过滤参数解析出不同含义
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
    """保守识别可增强的 Native 搜索 GET 请求，抽出搜索词、分页、排序和原过滤条件。"""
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
        # Navidrome 0.64.2 会忽略单数名 filter/_filter envelope；这里把无歧义的非文本过滤镜像到
        # _filters 供回源水合生效，同时保留客户端原参数以便降级透传时原样转发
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
    """按用户请求的排序或授权相关性重排水合后的实体列表。

    若客户端指定了 title/name/id 排序，则尊重上游排序并只对同键值片段按 id 稳定归并；
    若是 relevance 排序，则只用上游实际返回的 libraryId / albumId / artists 校验过的证据重排。
    """
    if spec.sort and spec.sort != "relevance":
        # 保留上游数据库的排序语义（如区域化/大小写规则），只对相邻同键值组按 id 打破平局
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
        # 同录音折叠要求本地索引与上游水合返回的主歌手集合完全一致，缺一不可
        return hit.main_artists_complete and set(actual) == {
            item.relation_id for item in hit.main_artists}

    ranked = rank_ids(candidates, authorized_ids=frozenset(
        EntityRef(spec.kind, value) for value in visible), evidence_allowed=allowed, budget=budget)
    if ranked.truncated:
        raise ValueError("Ranking deadline")
    if any(hit.evidence for hit in candidates.hits):
        return [visible[ref.upstream_id] for ref in ranked.ids]
    # 不带证据的候选提供方（如某些简化适配层）自带稳定预选顺序，不做关系打分或录音折叠
    return [visible[value] for value in dict.fromkeys(hit.entity_id for hit in candidates.hits)
            if value in visible]
