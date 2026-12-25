"""在单个已校验 v5 SQLite 读租约上执行有界多路 ID 召回。

按字面 -> 多词组合 -> 拼音 -> 低优先级（子串 / 代表曲 / 错字同音 / 长尾别名）的顺序
逐路推进，每一路都有独立的候选数和展开形态上限，并随时响应 SQLite progress handler 的
取消与软/硬超时中断，把召回耗时和内存控制在固定界内。
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass, replace

from app.catalog_models import (
    CandidateHit,
    CandidateSet,
    MatchEvidence,
    SearchRequest,
    StaticFilters,
)
from app.search_text import (
    HAN,
    VERSION_TERMS,
    QueryTerm,
    _normalize,
    _simplified,
    _spellings,
    aligned_pinyin,
    edit_distance,
    fts_literal,
    fuzzy_spellings,
    pinyin_syllables,
    search_terms,
)

KINDS = ("song", "album", "artist")
# 每路配置：(该路总候选上限, (song, album, artist) 初始配额, 该路最多打开的 lexeme_form 数)
ROUTES = {
    "literal": (100, (50, 25, 25), 128),
    "combination": (80, (40, 20, 20), 128),
    "pinyin": (60, (30, 15, 15), 112),
    "typo": (40, (20, 10, 10), 96),
    "longtail": (30, (16, 7, 7), 48),
}
MAX_FORMS = 512
MAX_CANDIDATES = 300
GROUP_FLOOR = 30
_LITERAL_TYPES = ("original", "simplified", "traditional", "segmented")
_MAX_ANCHORS = 12
_MAX_MAIN_ARTISTS = 3

# 召回期初排与 search_rank 授权精排共用的基础分值表
MATCH_POINTS = {
    "exact": 100, "simplified": 96, "traditional": 96, "alias": 78,
    "prefix": 60, "pinyin": 54, "mixed": 54, "fuzzy-pinyin": 46,
    "initials": 34, "typo": 38, "homophone": 32, "longtail": 30,
    "version": 28, "substring": 12,
}
ROLE_POINTS = {"main": 12, "featured": 6, "album-artist": 2, "writer": -18, "unknown": -18}
_HIGH_MATCHES = {"exact", "simplified", "traditional", "alias", "prefix", "version"}


def evidence_points(kind, evidence):
    points = MATCH_POINTS.get(evidence.match_type, 0)
    if evidence.match_type in ("exact", "simplified", "traditional"):
        points -= {"album": 10, "artist": 8}.get(evidence.field, 0)
    if evidence.field == "artist" and kind != "artist":
        points += ROLE_POINTS.get(evidence.role, 0)
    return points - evidence.cost


class SearchStopped(Exception):
    def __init__(self, reason):
        self.reason = reason


class RecallControl:
    """把 QueryBudget 桥接到 SQLite set_progress_handler，实现 SQL 执行中途可打断。"""
    def __init__(self, budget):
        self.budget = budget
        self.low_priority = False
        self._interrupt = None

    def check(self):
        self.budget.check_cancelled()
        reason = self.budget.stop(low_priority=self.low_priority)
        if reason:
            raise SearchStopped(reason)

    def progress(self):
        if self.budget.cancelled():
            self._interrupt = "cancel"
        else:
            self._interrupt = self.budget.stop(low_priority=self.low_priority)
        return int(self._interrupt is not None)

    def interrupted(self, exc):
        if getattr(exc, "sqlite_errorcode", None) != sqlite3.SQLITE_INTERRUPT:
            return
        reason, self._interrupt = self._interrupt, None
        if reason == "cancel":
            raise asyncio.CancelledError from exc
        elif reason is not None:
            self.budget.check_cancelled()
            raise SearchStopped(reason) from exc


def _string_ids(values, container):
    return isinstance(values, container) and all(
        isinstance(value, str) and 0 < len(value) <= 255 for value in values)


def _integers(values):
    return isinstance(values, tuple) and all(type(value) is int for value in values)


def validate_request(request):
    if not isinstance(request, SearchRequest) or not isinstance(request.query, str):
        raise TypeError("Search requires a text query")
    if request.kind is not None and request.kind not in KINDS:
        raise ValueError("Unknown search kind")
    if type(request.limit) is not int or (
        request.limit_per_kind is not None and type(request.limit_per_kind) is not int
    ):
        raise TypeError("Candidate limits must be integers")
    if request.library_ids is not None and not _integers(request.library_ids):
        raise TypeError("Library IDs must be a tuple of integers")
    if request.restrict_ids is not None and (
        request.kind is None or not _string_ids(request.restrict_ids, frozenset)
    ):
        raise ValueError("An ID restriction requires one kind and a frozen set of IDs")
    filters = request.static_filters
    if not isinstance(filters, StaticFilters):
        raise TypeError("Expected static search filters")
    if filters.album_ids is not None and not _string_ids(filters.album_ids, tuple):
        raise TypeError("Album filters require a tuple of IDs")
    if filters.years is not None and not _integers(filters.years):
        raise TypeError("Year filters require a tuple of integers")


def _empty(request):
    return (request.limit <= 0 or request.library_ids == () or request.restrict_ids == frozenset()
            or request.limit_per_kind is not None and request.limit_per_kind <= 0
            or request.static_filters.album_ids == () or request.static_filters.years == ())


def _json(values):
    return json.dumps(tuple(values), separators=(",", ":"))


def _prefix_end(value):
    """计算 UTF-8 码点序前缀范围查询的开区间上界，配合 B-tree 范围扫描替代 LIKE 'x%'。"""
    # SQLite BINARY 排序与 UTF-8 码点顺序一致，跳过 UTF-16 代理区 U+D800..U+DFFF
    for index in range(len(value) - 1, -1, -1):
        code = ord(value[index])
        if code < 0x10FFFF:
            return value[:index] + chr(0xE000 if code == 0xD7FF else code + 1)
    return None


@dataclass(frozen=True)
class _Form:
    id: int
    lexeme: int
    type: str
    text: str
    name: str
    frequency: int


@dataclass(frozen=True)
class _Match:
    form: _Form
    type: str
    route: str
    cost: int = 0

    def evidence(self, term, field, library, *, role=None, relation=None):
        return MatchEvidence(term.span, term.text, self.route, self.type, field,
                             role, relation, library, self.cost)


@dataclass(frozen=True)
class _Entity:
    pk: int
    kind: str
    id: str
    name: str
    library: int | None
    source_version: int
    lexeme: int
    tags: str | None
    duration: int | None
    mbid: str | None
    isrc: str | None
    album_id: str | None

    @property
    def field(self):
        return "title" if self.kind == "song" else self.kind

    def hit(self, evidence):
        return CandidateHit(self.kind, self.id, self.name, self.library, evidence,
                            tuple(json.loads(self.tags)) if self.tags else (),
                            self.duration, self.mbid, self.isrc)


@dataclass
class _Part:
    term: QueryTerm
    names: dict[int, _Match]
    aliases: dict[str, _Match]
    owners: dict[int, tuple[_Entity, _Match]]
    frequency: int
    version: str | None


def _strongest(kind, evidence):
    """按查询 span 压缩证据：每个 span 最多留 2 条不同字段/曲库的最强证明，控住候选体量。"""
    by_span = defaultdict(list)
    for item in evidence:
        by_span[item.span].append(item)
    strongest = []
    for values in by_span.values():
        distinct = {}
        for item in sorted(values, key=lambda e: (-evidence_points(kind, e),
                                                   e.relation_id is not None,
                                                   e.library_id or 0, e.field, e.match_type)):
            distinct.setdefault((item.field, item.role, item.relation_id, item.library_id), item)
        strongest.extend(tuple(distinct.values())[:2])
    return tuple(strongest)


class _Recall:
    """单次召回的状态机，在同一读租约内缓存已展开形态、归属实体与墓碑检查结果。"""
    def __init__(self, lease, request, control, query):
        self.lease = lease
        self.request = request
        self.control = control
        self.query = query
        self.libraries = None if request.library_ids is None else _json(request.library_ids)
        self.kinds = KINDS if request.kind is None else (request.kind,)
        self.partitions = tuple(query.partitions())
        self.reason = "complete"
        self.opened = set()
        self.route_forms = defaultdict(set)
        self.route_ids = defaultdict(set)
        self.form_cache = {}
        self.owner_cache = {}
        self.deletion_cache = {}
        self.hits = {}
        self.instance = ""
        self.version = next((VERSION_TERMS.get(term.text) for term in reversed(query.terms)
                             if term.text in VERSION_TERMS), None)

    def stop(self, reason):
        if self.reason == "complete":
            self.reason = reason

    def rows(self, sql, parameters=(), *, deletion=False):
        self.control.check()
        connection = self.lease.deletions if deletion else self.lease.connection
        with closing(connection.cursor()) as cursor:
            cursor.execute(sql, parameters)
            results = []
            for row in cursor:
                self.control.check()
                results.append(row)
            return results

    def visible_entities(self, entities):
        """过滤已被运行时墓碑标记删除的实体；手动测试源允许更新的 source_version 复活旧墓碑。"""
        unknown = {(entity.kind, entity.id) for entity in entities
                   if (entity.kind, entity.id) not in self.deletion_cache}
        if unknown:
            rows = self.rows("""SELECT d.kind,d.entity_id,max(d.epoch)
                FROM json_each(?) ids CROSS JOIN catalog_deletion d
                ON d.kind=json_extract(ids.value,'$[0]') AND d.entity_id=json_extract(ids.value,'$[1]')
                WHERE d.instance_key IN ('',?) GROUP BY d.kind,d.entity_id""",
                (_json(unknown), self.instance), deletion=True)
            epochs = {(kind, entity_id): epoch for kind, entity_id, epoch in rows}
            self.deletion_cache.update((key, epochs.get(key)) for key in unknown)
        for entity in entities:
            epoch = self.deletion_cache[(entity.kind, entity.id)]
            if epoch is None or (not self.instance and entity.source_version > epoch):
                yield entity

    def eligible(self, *, restrictive, kind):
        conditions = ["c.missing=0", "c.kind=?"]
        params = [kind]
        filters = self.request.static_filters
        if restrictive:
            for column, values in (("upstream_id", self.request.restrict_ids),
                                   ("album_id", filters.album_ids), ("year", filters.years)):
                if values is not None:
                    conditions.append(f"c.{column} IN (SELECT value FROM json_each(?))")
                    params.append(_json(values))
        return " AND ".join(conditions), tuple(params)

    def library_projection(self):
        predicate = ""
        params = ()
        if self.libraries is not None:
            predicate = "AND l.library_id IN (SELECT value FROM json_each(?))"
            params = (self.libraries,)
        return ("(SELECT l.library_id FROM entity_library l WHERE l.entity_pk=c.pk "
                + predicate + " ORDER BY l.library_id LIMIT 1)"), params

    def entities(self, source, *, kind, limit, order, restrictive=True,
                 conditions=(), edge_library=None):
        if limit <= 0:
            return ()
        visible, filter_params = self.eligible(restrictive=restrictive, kind=kind)
        if edge_library:
            library_params = ()
            library = edge_library
            membership = (f" AND {edge_library}>0 AND EXISTS (SELECT 1 FROM entity_library l "
                          f"WHERE l.entity_pk=c.pk AND l.library_id={edge_library})")
            if self.libraries is not None:
                membership += f" AND {edge_library} IN (SELECT value FROM json_each(?))"
                filter_params += (self.libraries,)
        else:
            library, library_params = self.library_projection()
            membership = " AND library_id IS NOT NULL" if self.libraries is not None else ""
        extra = "".join(f" AND ({where})" for where, _ in conditions)
        extra_params = tuple(value for _, values in conditions for value in values)
        rows = self.rows(f"""SELECT c.pk,c.kind,c.upstream_id,c.name,{library} AS library_id,
                c.source_version,(SELECT lexeme_id FROM entity_lexeme WHERE entity_pk=c.pk LIMIT 1),
                c.version_tags,c.duration_ms,c.recording_mbid,c.isrc,c.album_id
            {source} WHERE {visible}{membership}{extra} ORDER BY {order} LIMIT ?""",
            (*library_params, *filter_params, *extra_params, limit))
        return tuple(self.visible_entities([_Entity(*row) for row in rows]))

    def forms(self, route, source, condition, params, *, order, kind=None, limit=None):
        """统一受控地从 lexeme_form 取形态，扣减全局 MAX_FORMS 和分路配额，触顶时记 stop_reason='cap'。"""
        key = (route, source, condition, params, kind, limit)
        if key in self.form_cache:
            return self.form_cache[key]
        opened = self.route_forms[route]
        remaining = min(MAX_FORMS - len(self.opened), ROUTES[route][2] - len(opened))
        if remaining <= 0:
            self.stop("cap")
            return ()
        limit = min(remaining, limit) if limit is not None else remaining
        if kind is not None:
            if kind == "alias":
                condition += " AND EXISTS (SELECT 1 FROM alias_target a WHERE a.form_id=f.pk)"
            else:
                condition += """ AND EXISTS (SELECT 1 FROM entity_lexeme el
                    CROSS JOIN catalog_entity c ON c.pk=el.entity_pk
                    WHERE el.lexeme_id=f.lexeme_id AND c.kind=? AND c.missing=0"""
                params += (kind,)
                if self.libraries is not None:
                    condition += """ AND EXISTS (SELECT 1 FROM entity_library l
                        WHERE l.entity_pk=c.pk AND l.library_id IN (SELECT value FROM json_each(?)))"""
                    params += (self.libraries,)
                condition += ")"
        rows = self.rows(f"""SELECT f.pk,f.lexeme_id,f.form_type,f.form,l.key,
                coalesce(s.document_frequency,0) {source}
            CROSS JOIN lexeme l ON l.pk=f.lexeme_id
            LEFT JOIN lexeme_stat s ON s.lexeme_id=f.lexeme_id
            WHERE {condition} ORDER BY {order} LIMIT ?""", (*params, limit))
        if len(rows) == limit:
            self.stop("cap")
        result = tuple(_Form(pk, lexeme, form_type, form, name.split(":", 1)[-1], frequency)
                       for pk, lexeme, form_type, form, name, frequency in rows)
        ids = {form.id for form in result}
        self.opened.update(ids)
        opened.update(ids)
        self.form_cache[key] = result
        return result

    def seek(self, route, form_type, value, *, kind=None, prefix=False, limit=None):
        condition = "f.form_type=? AND f.form=?"
        params = (form_type, value)
        if prefix:
            upper = _prefix_end(value)
            condition = "f.form_type=? AND f.form>? AND instr(f.form,?)=1"
            params = (form_type, value, value)
            if upper:
                condition += " AND f.form<?"
                params += (upper,)
        return self.forms(route, "FROM lexeme_form f INDEXED BY form_seek", condition,
                          params, order="f.form,f.lexeme_id", kind=kind, limit=limit)

    def substrings(self, route, value, kind, limit):
        """子串召回：1~2 字符走 short_posting 编码表，3 字符及以上走 FTS5 trigram，绝不退回全表 LIKE。"""
        types = _json(_LITERAL_TYPES)
        if len(value) < 3:
            return self.forms(route, """FROM short_posting p CROSS JOIN lexeme_form f
                ON f.lexeme_id=p.lexeme_id""",
                "p.token=? AND instr(f.form,?)>1 AND f.form_type IN (SELECT value FROM json_each(?))",
                (value, value, types), order="p.lexeme_id", kind=kind, limit=limit)
        return self.forms(route, """FROM lexeme_trigram t CROSS JOIN lexeme_form f
            ON f.pk=t.rowid""",
            "lexeme_trigram MATCH ? AND instr(f.form,?)>1 "
            "AND f.form_type IN (SELECT value FROM json_each(?))",
            (fts_literal(value), value, types), order="t.rowid", kind=kind, limit=limit)

    def literal(self, term, kind, route, limit, *, phase="exact"):
        spellings = _spellings(term.text)
        variants = tuple(dict.fromkeys((*spellings, *(text.replace(" ", "") for text in spellings))))
        types = _LITERAL_TYPES if HAN.search(term.text) else _LITERAL_TYPES[:1]
        if phase == "exact":
            for form_type in types:
                for value in variants:
                    for form in self.seek(route, form_type, value[:64], kind=kind, limit=limit):
                        original = _normalize(form.name)
                        if len(value) > 64 and _simplified(original) != _simplified(term.text):
                            continue
                        if form.type == "original" and original == term.text:
                            match = "exact"
                        else:
                            match = "simplified" if HAN.search(term.text) else "prefix"
                        yield _Match(form, match, "literal")
            return
        for value in variants:
            if phase == "prefix":
                for form in self.seek(route, "original", value, kind=kind, prefix=True, limit=limit):
                    yield _Match(form, "prefix", "literal")
            else:
                for form in self.substrings(route, value, kind, limit):
                    yield _Match(form, "substring", "literal")

    def aliases(self, term, route):
        variants = tuple(dict.fromkeys((*_spellings(term.text), term.text.replace(" ", ""))))
        for value in variants:
            yield from self.seek(route, "alias", value, kind="alias", limit=_MAX_ANCHORS)

    def alias_entities(self, form, kind, limit, *, restrictive=True, conditions=()):
        return self.entities("""FROM alias_target a CROSS JOIN catalog_entity c
            ON c.kind=a.target_kind AND c.upstream_id=a.target_id""",
            kind=kind, limit=limit, order="a.target_id",
            restrictive=restrictive, conditions=(
                ("a.form_id=? AND a.target_kind=? AND a.catalog_version=?",
                 (form.id, kind, self.lease.generation_id)), *conditions))

    def postings(self, form, kind, limit, *, restrictive=True, conditions=()):
        return self.entities("""FROM entity_lexeme el INDEXED BY lexeme_entities
            CROSS JOIN catalog_entity c ON c.pk=el.entity_pk""",
            kind=kind, limit=limit, order="el.entity_pk", restrictive=restrictive,
            conditions=(("el.lexeme_id=?", (form.lexeme,)), *conditions))

    def phonetic(self, term, kind, route, limit, *, partial=True):
        """全拼、首字母、中英混拼及平翘舌/前后鼻音模糊拼音召回，均须通过 aligned_pinyin 逐字核验。"""
        text = term.text.replace(" ", "")
        if (not text.isascii() and not HAN.search(text)) or not text.isalpha() or len(text) < 2:
            return
        if all(HAN.fullmatch(character) for character in text):
            return
        mixed = bool(HAN.search(text))
        key = "".join(pinyin_syllables(text)) if mixed else text
        for form_type, match in (("pinyin", "mixed" if mixed else "pinyin"), ("initials", "initials")):
            if mixed and form_type == "initials":
                continue
            for form in self.seek(route, form_type, key, kind=kind, limit=limit):
                if form_type == "initials" or aligned_pinyin(text, form.name):
                    yield _Match(form, match, "pinyin")
        if partial and len(key) >= 3:
            for form in self.seek(route, "pinyin", key, kind=kind, prefix=True, limit=limit):
                if aligned_pinyin(text, form.name):
                    yield _Match(form, "mixed" if mixed else "pinyin", "pinyin", 4)
        if mixed or len(key) < 3:
            return
        for variant in dict.fromkeys(fuzzy_spellings(key)):
            self.control.check()
            for form in self.seek(route, "pinyin", variant, kind=kind, limit=limit):
                if aligned_pinyin(text, form.name, fuzzy=True):
                    yield _Match(form, "fuzzy-pinyin", "pinyin", 2)

    def approximate(self, term, kind, route, limit, *, corroborated=False):
        """基于删字邻域（SymSpell 思路）与低频 2-gram 的 1~2 步错字/同音纠错召回。

        长度>=5 时才放开距离 2，且要求命中至少一个低频（df<=24）共有双字切片；
        两字纯汉字高频同音词在无多词佐证（corroborated=False）时跳过，防止噪音泛滥。
        """
        value = _simplified(term.text)
        length = len(value)
        if not 2 <= length <= 32 or not value.isalnum():
            return
        han = all(HAN.fullmatch(character) for character in value)
        distance = 2 if length >= 5 else 1
        keys = tuple(dict.fromkeys((value, *(value[:i] + value[i+1:] for i in range(length)))))
        matches = {}
        for key in keys:
            for form in self.forms(route, """FROM typo_key k INDEXED BY typo_seek
                CROSS JOIN lexeme_form f ON f.lexeme_id=k.lexeme_id AND f.form=k.base_form""",
                "k.delete_key=? AND f.form_type IN (SELECT value FROM json_each(?))",
                (key, _json(_LITERAL_TYPES[:3])), order="k.lexeme_id", kind=kind, limit=limit):
                matches[form.lexeme] = form
        for key in keys[1:]:
            for form in self.seek(route, "original", key, kind=kind, limit=limit):
                matches[form.lexeme] = form
        if distance == 2:
            grams = tuple(dict.fromkeys(value[i:i+2] for i in range(length - 1)))
            frequencies = self.rows("""SELECT s.term,s.document_frequency FROM json_each(?) q
                CROSS JOIN posting_stat s ON s.term=q.value
                WHERE s.document_frequency<=? ORDER BY s.document_frequency,s.term LIMIT ?""",
                (_json(grams), 24, 3))
            for gram, _ in frequencies:
                for form in self.forms(route, """FROM short_posting p CROSS JOIN lexeme_form f
                    ON f.lexeme_id=p.lexeme_id""",
                    "p.token=? AND f.form_type=? AND instr(f.form,?)>0",
                    (gram, "original", gram), order="p.lexeme_id", kind=kind, limit=limit):
                    matches[form.lexeme] = form
        syllables = pinyin_syllables(value) if han else ()
        if han:
            for form in self.seek(route, "pinyin", "".join(syllables), kind=kind, limit=limit):
                matches[form.lexeme] = form
        common = False
        if han and length == 2 and not corroborated:
            count = self.rows("""SELECT coalesce(sum(s.document_frequency),0)
                FROM lexeme_form f INDEXED BY form_seek CROSS JOIN lexeme_stat s ON s.lexeme_id=f.lexeme_id
                WHERE f.form_type=? AND f.form=?""", ("pinyin", "".join(syllables)))[0][0]
            common = count > 8
        for form in matches.values():
            self.control.check()
            name = _simplified(form.name)
            edits = edit_distance(value, name, distance)
            if not 0 < edits <= distance:
                continue
            if edits == 2:
                shared = (value[i:i+2] for i in range(length - 1) if value[i:i+2] in name)
                if not any(self.rows("SELECT 1 FROM posting_stat WHERE term=? AND document_frequency<=?",
                                     (gram, 24)) for gram in shared):
                    continue
            homophone = bool(han and pinyin_syllables(name) == syllables)
            if homophone and common:
                continue
            yield _Match(form, "homophone" if homophone else "typo",
                         "homophone" if homophone else "typo", 4 * edits)

    def remaining(self, route, kind, quota):
        return quota - len(self.route_ids[route, kind])

    def add(self, route, entity, evidence):
        identity = (entity.kind, entity.id)
        self.route_ids[route, entity.kind].add(identity)
        if identity in self.hits:
            _, prior = self.hits[identity]
            evidence = prior + evidence
        self.hits[identity] = (entity, _strongest(entity.kind, evidence))

    def direct(self, route, kind, quota, *, substring=False):
        term = self.query.whole
        if route == "literal":
            if substring:
                remaining = self.remaining(route, kind, quota)
                if remaining > 0:
                    forms = self.literal(term, kind, route, remaining + 1, phase="substring")
                    self.direct_forms(forms, term, route, kind, quota)
                return
            forms = self.literal(term, kind, route, quota)
            if kind != "song":
                forms = (*forms, *(_Match(form, "alias", "literal")
                                   for form in self.aliases(term, route)))
        elif route == "pinyin":
            forms = self.phonetic(term, kind, route, quota)
        elif route == "typo":
            forms = self.approximate(term, kind, route, quota)
        else:
            forms = (_Match(form, "longtail", route) for form in self.aliases(term, route))
        self.direct_forms(forms, term, route, kind, quota)
        if route == "literal" and self.remaining(route, kind, quota) > 0:
            forms = self.literal(term, kind, route, self.remaining(route, kind, quota) + 1,
                                 phase="prefix")
            self.direct_forms(forms, term, route, kind, quota)

    def direct_forms(self, forms, term, route, kind, quota):
        seen = set()
        for match in forms:
            remaining = self.remaining(route, kind, quota)
            if remaining <= 0:
                self.stop("cap")
                break
            form = match.form
            key = (form.lexeme, form.type == "alias")
            if key in seen:
                continue
            seen.add(key)
            if form.type == "alias":
                entities = self.alias_entities(form, kind, remaining + 1)
            else:
                entities = self.postings(form, kind, remaining + 1)
            for entity in entities:
                if self.remaining(route, kind, quota) <= 0:
                    self.stop("cap")
                    break
                evidence = [match.evidence(term, entity.field, entity.library)]
                if kind == "artist" and entity.library is not None and (
                    self.request.library_ids is None or len(self.request.library_ids) > 1
                ):
                    condition, params = "", ()
                    if self.libraries is not None:
                        condition = "AND library_id IN (SELECT value FROM json_each(?))"
                        params = (self.libraries,)
                    other = self.rows(f"""SELECT library_id FROM entity_library
                        WHERE entity_pk=? AND library_id>? {condition} ORDER BY library_id LIMIT 1""",
                        (entity.pk, entity.library, *params))
                    if other:
                        evidence.append(match.evidence(term, entity.field, other[0][0]))
                self.add(route, entity, tuple(evidence))

    def owner_entities(self, match, kind):
        key = (match.form.id, kind)
        if key not in self.owner_cache:
            lookup = self.alias_entities if match.form.type == "alias" else self.postings
            rows = lookup(match.form, kind, _MAX_ANCHORS + 1, restrictive=False)
            if len(rows) > _MAX_ANCHORS:
                self.stop("cap")
            self.owner_cache[key] = rows[:_MAX_ANCHORS]
        return self.owner_cache[key]

    def part(self, term, kind, *, mode):
        names, aliases, owners = {}, {}, {}
        fields = {"song": ("song", "album", "artist"), "album": ("album", "artist")}[kind]
        for field in fields:
            matches = list(self.literal(term, field, "combination", _MAX_ANCHORS))
            if self.version and field == "song":
                matches.extend(match for match in self.literal(
                    term, field, "combination", _MAX_ANCHORS, phase="prefix")
                    if (suffix := match.form.text[len(term.text):])
                    and (suffix[0].isspace() or not suffix[0].isalnum()))
            if mode in ("phonetic", "approximate"):
                matches.extend(self.phonetic(term, field, "combination", _MAX_ANCHORS, partial=False))
            if mode == "approximate":
                matches.extend(self.approximate(term, field, "combination", _MAX_ANCHORS,
                                                corroborated=True))
            if field != "song":
                matches.extend(_Match(form, "alias", "literal")
                               for form in self.aliases(term, "combination"))
            for match in sorted(matches, key=lambda m: (-MATCH_POINTS[m.type] + m.cost, m.form.id)):
                if field != kind:
                    for entity in self.owner_entities(match, field):
                        owners.setdefault(entity.pk, (entity, match))
                elif match.form.type == "alias":
                    for entity in self.owner_entities(match, field):
                        aliases.setdefault(entity.id, match)
                else:
                    names.setdefault(match.form.lexeme, match)
        frequency = (sum(max(match.form.frequency, 1) for match in names.values())
                     + len(aliases) + len(owners))
        return _Part(term, names, aliases, owners, frequency, VERSION_TERMS.get(term.text))

    def requirements(self, part):
        predicates, parameters = [], []
        if part.names:
            predicates.append("EXISTS (SELECT 1 FROM entity_lexeme el WHERE el.entity_pk=c.pk "
                              "AND el.lexeme_id IN (SELECT value FROM json_each(?)))")
            parameters.append(_json(part.names))
        if part.aliases:
            predicates.append("c.upstream_id IN (SELECT value FROM json_each(?))")
            parameters.append(_json(part.aliases))
        if part.version:
            predicates.append("EXISTS (SELECT 1 FROM json_each(c.version_tags) WHERE value=?)")
            parameters.append(part.version)
        for owner_kind, table, source, target in (
            ("album", "song_album", "album_pk", "song_pk"),
            ("artist", "artist_edge", "artist_pk", "entity_pk"),
        ):
            ids = [pk for pk, (entity, _) in part.owners.items() if entity.kind == owner_kind]
            if ids:
                role = " AND r.role<>'unknown'" if owner_kind == "artist" else ""
                predicates.append(f"""EXISTS (SELECT 1 FROM {table} r WHERE r.{target}=c.pk
                    AND r.{source} IN (SELECT value FROM json_each(?)) AND r.library_id>0{role}
                    AND EXISTS (SELECT 1 FROM entity_library l WHERE l.entity_pk=c.pk
                        AND l.library_id=r.library_id)
                    AND EXISTS (SELECT 1 FROM entity_library l WHERE l.entity_pk=r.{source}
                        AND l.library_id=r.library_id))""")
                parameters.append(_json(ids))
        return " OR ".join(predicates), tuple(parameters)

    def related(self, anchor, kind, limit, conditions, *, representative=False):
        if anchor.kind == "album":
            source = """FROM song_album r INDEXED BY album_songs CROSS JOIN catalog_entity c
                ON c.pk=r.song_pk"""
            owner, order, role = "album_pk", "r.library_id,r.song_pk", ""
        else:
            source = "FROM artist_edge r CROSS JOIN catalog_entity c ON c.pk=r.entity_pk"
            owner, order = "artist_pk", "r.entity_pk,r.role,r.library_id"
            role = " AND r.role='main'" if representative else " AND r.role<>'unknown'"
        checks = (f"r.{owner}=?{role} AND EXISTS (SELECT 1 FROM entity_library l "
                  f"WHERE l.entity_pk=r.{owner} AND l.library_id=r.library_id)")
        return self.entities(source, kind=kind, limit=limit, order=order,
                             edge_library="r.library_id",
                             conditions=((checks, (anchor.pk,)), *conditions))

    def proof_matches(self, entity, parts):
        """反查命中的组合实体是否在同一曲库下真正满足所有切分片段，且多片段必须命中至少两个字段。"""
        artists = {pk for part in parts for pk, (owner, _) in part.owners.items()
                   if owner.kind == "artist"}
        albums = {pk for part in parts for pk, (owner, _) in part.owners.items()
                  if owner.kind == "album"}
        edges = {}
        if artists:
            rows = self.rows("""SELECT artist_pk,role FROM artist_edge r
                WHERE entity_pk=? AND library_id=? AND artist_pk IN (SELECT value FROM json_each(?))
                AND role<>'unknown' AND EXISTS (SELECT 1 FROM entity_library l
                    WHERE l.entity_pk=r.artist_pk AND l.library_id=r.library_id)
                ORDER BY artist_pk,role LIMIT ?""",
                (entity.pk, entity.library, _json(artists), len(artists) * 5))
            for pk, role in rows:
                if pk not in edges or ROLE_POINTS[role] > ROLE_POINTS[edges[pk]]:
                    edges[pk] = role
        if albums:
            edges.update((pk, None) for (pk,) in self.rows("""SELECT album_pk FROM song_album r
                WHERE song_pk=? AND library_id=? AND album_pk IN (SELECT value FROM json_each(?))
                AND EXISTS (SELECT 1 FROM entity_library l
                    WHERE l.entity_pk=r.album_pk AND l.library_id=r.library_id)
                ORDER BY album_pk LIMIT ?""", (entity.pk, entity.library, _json(albums), len(albums))))
        evidence = []
        for part in parts:
            matches = []
            match = part.names.get(entity.lexeme) or part.aliases.get(entity.id)
            if match:
                matches.append(match.evidence(part.term, entity.field, entity.library))
            if part.version and entity.tags and part.version in json.loads(entity.tags):
                matches.append(MatchEvidence(part.term.span, part.term.text, "combination",
                                             "version", "version", library_id=entity.library))
            for pk, role in edges.items():
                if pk in part.owners:
                    owner, match = part.owners[pk]
                    matches.append(match.evidence(part.term, owner.kind, entity.library,
                                                  role=role, relation=owner.id))
            if not matches:
                return ()
            evidence.extend(matches)
        if len(parts) > 1 and len({item.field for item in evidence}) < 2:
            return ()
        return _strongest(entity.kind, evidence)

    def combination(self, kind, quota, *, mode="literal"):
        """多词组合召回：挑文档频次最低的片段做驱动锚点，其余片段下推为 SQL 过滤条件求交。"""
        if kind == "artist":
            return
        if mode == "representative":
            if len(self.query.terms) == 1:
                part = self.part(self.query.whole, kind, mode="literal")
                self.intersect((part,), part, kind, min(quota, 12), representative=True)
            return
        for partition in self.partitions:
            if self.remaining("combination", kind, quota) <= 0:
                self.stop("cap")
                return
            parts = [self.part(term, kind, mode=mode) for term in partition]
            if any(not part.frequency and part.version is None for part in parts):
                continue
            start = min((part for part in parts if part.frequency),
                        key=lambda part: (part.frequency, -len(part.term.text)), default=None)
            if start is not None:
                self.intersect(parts, start, kind, quota)

    def intersect(self, parts, start, kind, quota, *, representative=False):
        checks = tuple(self.requirements(part) for part in parts if part is not start)
        sources = []
        if not representative:
            sources.extend((self.postings, (match.form, kind)) for match in start.names.values())
            sources.extend((self.alias_entities, (match.form, kind))
                           for match in dict.fromkeys(start.aliases.values()))
        sources.extend((self.related, (owner, kind)) for owner, _ in start.owners.values())
        seen = set()
        for lookup, args in sources:
            remaining = self.remaining("combination", kind, quota)
            if remaining <= 0:
                if not representative:
                    self.stop("cap")
                break
            options = {"representative": representative} if lookup == self.related else {}
            for entity in lookup(*args, remaining + 1, conditions=checks, **options):
                if (entity.pk, entity.library) in seen:
                    continue
                seen.add((entity.pk, entity.library))
                if self.remaining("combination", kind, quota) <= 0:
                    self.stop("cap")
                    break
                evidence = self.proof_matches(entity, parts)
                if evidence:
                    self.add("combination", entity, evidence)

    def groups(self, route, execute):
        total, initial, _ = ROUTES[route]
        if len(self.kinds) == 1:
            execute(self.kinds[0], total)
            return
        allocation = dict(zip(KINDS, initial, strict=True))
        # literal 路先给 album 和 artist 留足保底名额（GROUP_FLOOR），避免海量单曲把歌手/专辑挤出总配额；
        # 首轮用不完的名额在下面第二轮再按需回补给已经吃满的分组
        order = ("album", "artist", "song") if route == "literal" else KINDS
        remaining = total - sum(len(self.route_ids[route, kind]) for kind in self.kinds)
        for kind in order:
            used = len(self.route_ids[route, kind])
            if remaining <= 0:
                break
            quota = used + remaining if kind == order[-1] else allocation[kind]
            if route == "literal" and kind != "song":
                quota = max(quota, GROUP_FLOOR)
            if quota > used:
                execute(kind, min(quota, used + remaining))
                remaining -= len(self.route_ids[route, kind]) - used
        for kind in order[:-1]:
            used = len(self.route_ids[route, kind])
            if remaining <= 0:
                break
            if used >= allocation[kind]:
                execute(kind, used + remaining)
                remaining -= len(self.route_ids[route, kind]) - used

    def enough(self):
        requested = min(self.request.limit, self.request.limit_per_kind or MAX_CANDIDATES)
        high_confidence = defaultdict(int)
        for entity, evidence in self.hits.values():
            if any(e.match_type in _HIGH_MATCHES for e in evidence):
                high_confidence[entity.kind] += 1
        return all(high_confidence[kind] >= requested for kind in self.kinds)

    def discover(self):
        """按优先级执行各路召回：高置信路由跑完后切换 low_priority，受 soft 超时约束按需跳过长尾。"""
        proof = self.rows("SELECT source_key,source_kind FROM ingest_checkpoint LIMIT 1")
        if proof and proof[0][1] != "manual":
            self.instance = proof[0][0]
        self.groups("literal", lambda kind, quota: self.direct("literal", kind, quota))
        self.groups("combination", self.combination)
        self.groups("pinyin", lambda kind, quota: self.direct("pinyin", kind, quota))
        if self.partitions:
            self.groups("combination", lambda kind, quota: self.combination(kind, quota,
                                                                           mode="phonetic"))
        self.control.low_priority = True
        self.control.check()
        self.groups("literal", lambda kind, quota: self.direct("literal", kind, quota,
                                                               substring=True))
        self.groups("combination", lambda kind, quota: self.combination(kind, quota,
                                                                       mode="representative"))
        if not self.enough():
            self.groups("typo", lambda kind, quota: self.direct("typo", kind, quota))
            if len(self.query.terms) > 1:
                self.groups("combination", lambda kind, quota: self.combination(kind, quota,
                                                                               mode="approximate"))
            self.groups("longtail", lambda kind, quota: self.direct("longtail", kind, quota))
        else:
            self.stop("cap")

    def add_recording_proof(self, entity, hit):
        """为选中的歌曲补齐主歌手与完整正式专辑元数据证据，供 search_rank 折叠同录音使用。"""
        if entity.kind != "song" or entity.library is None:
            return hit
        # pending_edge 保留了本曲库里所有声明过的主歌手（含未能解析的）；
        # 多读 1 行并与解析成功数对比，才能确定 main_artists_complete 没被上限或过滤偷偷截断
        rows = self.rows("""SELECT a.pk,a.kind,a.upstream_id,a.name,p.library_id,a.source_version,
                NULL,NULL,NULL,NULL,NULL,NULL
            FROM pending_edge p INDEXED BY pending_entity
            LEFT JOIN catalog_entity a ON a.kind='artist' AND a.upstream_id=p.artist_id
                AND a.missing=0 AND p.library_id=?
                AND EXISTS (SELECT 1 FROM artist_edge r WHERE r.artist_pk=a.pk
                            AND r.entity_pk=? AND r.role='main' AND r.library_id=p.library_id)
                AND EXISTS (SELECT 1 FROM entity_library l
                            WHERE l.entity_pk=a.pk AND l.library_id=p.library_id)
            WHERE p.entity_kind='song' AND p.entity_id=? AND p.role='main'
            LIMIT ?""", (entity.library, entity.pk, entity.id, _MAX_MAIN_ARTISTS + 1))
        artists = tuple(self.visible_entities([
            _Entity(*row) for row in rows[:_MAX_MAIN_ARTISTS] if row[0] is not None
        ]))
        complete = len(artists) == len(rows) <= _MAX_MAIN_ARTISTS
        main_artists = tuple(MatchEvidence((0, 0), a.name, "metadata", "main-artist",
                                          "artist", "main", a.id, entity.library) for a in artists)
        release = None
        if entity.album_id and complete and len(artists) == 1:
            rows = self.rows("""SELECT a.pk,a.kind,a.upstream_id,a.name,r.library_id,a.source_version,
                    NULL,NULL,NULL,NULL,NULL,NULL
                FROM song_album r CROSS JOIN catalog_entity a ON a.pk=r.album_pk
                WHERE r.song_pk=? AND r.library_id=? AND a.missing=0
                AND a.completeness='complete' AND lower(a.album_type)='album'
                AND EXISTS (SELECT 1 FROM entity_library l
                            WHERE l.entity_pk=a.pk AND l.library_id=r.library_id)
                AND EXISTS (SELECT 1 FROM artist_edge ae WHERE ae.entity_pk=a.pk
                            AND ae.artist_pk=? AND ae.role='main' AND ae.library_id=r.library_id)
                ORDER BY a.pk LIMIT 1""", (entity.pk, entity.library, artists[0].pk))
            albums = tuple(self.visible_entities([_Entity(*row) for row in rows]))
            if albums:
                release = MatchEvidence((0, 0), albums[0].name, "metadata", "complete-release",
                                        "album", None, albums[0].id, entity.library)
        return replace(hit, main_artists=main_artists, release=release, main_artists_complete=complete)

    def select(self, *, hard=False):
        """按初排顺序截取候选并保障多类型查询的每类保底名额；hard 超时后只留完整覆盖的高置信命中。"""
        def sort_key(pair):
            entity, evidence = pair
            strongest = max(evidence_points(entity.kind, e) for e in evidence)
            fields = {e.field for e in evidence}
            return -len(fields), -strongest, entity.kind, entity.id

        ordered = sorted(self.hits.values(), key=sort_key)
        if hard:
            required = set().union(*(range(*term.span) for term in self.query.terms))
            verified = []
            for entity, evidence in ordered:
                high = tuple(item for item in evidence if item.match_type in _HIGH_MATCHES
                             and item.role != "writer")
                coverage = set().union(*(range(*item.span) for item in high))
                if required <= coverage:
                    verified.append((entity, high))
            ordered = verified
        limit = min(self.request.limit, MAX_CANDIDATES)
        group_limit = min(self.request.limit_per_kind or MAX_CANDIDATES, limit)
        counts = defaultdict(int)
        reserved, extra = [], []
        for pair in ordered:
            kind = pair[0].kind
            if counts[kind] >= group_limit:
                self.stop("cap")
                continue
            if len(self.kinds) > 1 and counts[kind] < GROUP_FLOOR:
                reserved.append(pair)
            else:
                extra.append(pair)
            counts[kind] += 1
        if len(reserved) + len(extra) > limit:
            self.stop("cap")
        selected = (reserved + extra)[:limit]
        return sorted(selected, key=sort_key)

    def result(self, selected):
        return CandidateSet(
            hits=tuple(selected), generation_id=self.lease.generation_id,
            revision=self.lease.revision, truncated=self.reason != "complete",
            stop_reason=self.reason, opened_forms=len(self.opened),
            route_counts=tuple((route, kind, len(self.route_ids[route, kind]))
                               for route in ROUTES for kind in self.kinds),
            route_form_counts=tuple((route, len(self.route_forms[route])) for route in ROUTES),
            query_spans=tuple(term.span for term in self.query.terms), version_intent=self.version,
        )


def recall_ids(lease, request, control):
    """召回入口：校验请求、驱动分路召回、补齐录音证据并在 hard 超时时收口为高置信子集。"""
    if lease.manifest is None:
        return CandidateSet(stop_reason="unavailable")
    control.check()
    query = search_terms(request.query)
    state = _Recall(lease, request, control, query)
    try:
        control.check()
    except SearchStopped as exc:
        state.stop(exc.reason)
        return state.result(())
    if _empty(request) or not query.terms:
        return state.result(())
    if query.truncated:
        state.stop("cap")

    def discover():
        try:
            state.discover()
        except sqlite3.DatabaseError as exc:
            control.interrupted(exc)
            raise

    hard = False
    try:
        discover()
    except SearchStopped as exc:
        state.stop(exc.reason)
        hard = exc.reason == "hard"
    control.low_priority = False
    selected = state.select(hard=hard)
    hits = [entity.hit(evidence) for entity, evidence in selected]
    if not hard:
        try:
            for index, ((entity, _), hit) in enumerate(zip(selected, hits, strict=True)):
                control.check()
                hits[index] = state.add_recording_proof(entity, hit)
        except sqlite3.DatabaseError as exc:
            try:
                control.interrupted(exc)
            except SearchStopped as stopped:
                state.stop(stopped.reason)
                hard = stopped.reason == "hard"
            else:
                raise
        except SearchStopped as exc:
            state.stop(exc.reason)
            hard = exc.reason == "hard"
    if hard:
        high = {(entity.kind, entity.id): evidence
                for entity, evidence in state.select(hard=True)}
        hits = [replace(hit, evidence=high[hit.kind, hit.entity_id]) for hit in hits
                if (hit.kind, hit.entity_id) in high]
    control.budget.check_cancelled()
    return state.result(hits)
