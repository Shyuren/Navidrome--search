"""Shared text forms for persistent metadata and in-memory query aliases."""

import re
import unicodedata
from dataclasses import dataclass
from functools import lru_cache

from pypinyin import Style, lazy_pinyin
from zhconv import convert

# Common Japanese shinjitai not fully covered by zhconv.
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


def strip_query_quotes(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value.startswith('"') and value.endswith('"'):
        return value[1:-1].strip()
    return value


def _normalize(value: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


def _latin_initials(value: str) -> str:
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


@lru_cache(maxsize=16384)
def catalog_forms(value: str) -> tuple[tuple[str, str], ...]:
    """Typed, bounded forms; the complete normalized name remains the lexeme key."""
    normalized = _normalize(value)
    simplified = _simplified(value)
    syllables = lazy_pinyin(simplified, errors=lambda part: part)
    candidates = (
        ("original", normalized),
        ("simplified", simplified),
        ("traditional", convert(normalized, "zh-tw")),
        ("segmented", " ".join(re.findall(r"[\u3400-\u9fff]|[^\W_\u3400-\u9fff]+", simplified))),
        ("pinyin", "".join(syllables)),
        ("pinyin-syllables", " ".join(syllables)),
        ("initials", "".join(lazy_pinyin(
            simplified, style=Style.FIRST_LETTER, errors=_latin_initials))),
    )
    forms = {}
    for kind, form in candidates:
        form = _normalize(form)[:64]
        if form:
            forms.setdefault(form, kind)
        compact = form.replace(" ", "")
        if compact:
            forms.setdefault(compact, kind)
    return tuple((kind, form) for form, kind in list(forms.items())[:12])


HAN = re.compile(r"[\u3400-\u9fff]")
_QUERY_TOKEN = re.compile(r'"([^"]*)"|([^\s"]+)')
VERSION_TERMS = {
    "live": "live", "现场": "live", "現場": "live",
    "instrumental": "instrumental", "伴奏": "instrumental",
    "karaoke": "karaoke", "卡拉ok": "karaoke", "卡拉 ok": "karaoke",
    "cover": "cover", "翻唱": "cover", "remix": "remix", "混音": "remix",
}
_FUZZY_START = (("z", "zh"), ("c", "ch"), ("s", "sh"), ("n", "l"))
_FUZZY_END = (("an", "ang"), ("en", "eng"), ("in", "ing"))


@dataclass(frozen=True)
class QueryTerm:
    text: str
    span: tuple[int, int]


@dataclass(frozen=True)
class QueryText:
    terms: tuple[QueryTerm, ...]
    truncated: bool

    @property
    def whole(self):
        return self.join(self.terms)

    @staticmethod
    def join(terms):
        return QueryTerm(" ".join(term.text for term in terms),
                         (terms[0].span[0], terms[-1].span[1]))

    def partitions(self):
        if len(self.terms) >= 2:
            cuts = list(range(1, len(self.terms)))
            # Keep the two end cuts for a full name next to a title, then the middle.
            cuts = dict.fromkeys((cuts[0], cuts[-1], cuts[len(cuts) // 2]))
            for cut in cuts:
                yield self.join(self.terms[:cut]), self.join(self.terms[cut:])
            if len(self.terms) > 2:
                yield self.terms
        elif self.terms:
            term = self.terms[0]
            middle = len(term.text) // 2
            if 4 <= len(term.text) <= 16 and all(HAN.fullmatch(c) for c in term.text):
                cuts = (middle, middle + 1, middle - 1)
            elif 4 <= len(term.text) <= 24 and term.text.isascii() and term.text.isalpha():
                cuts = (middle, middle + 1)
            else:
                return
            start, end = term.span
            for cut in cuts:
                if 1 < cut < len(term.text) - 1:
                    yield (QueryTerm(term.text[:cut], (start, start + cut)),
                           QueryTerm(term.text[cut:], (start + cut, end)))


def search_terms(query: str) -> QueryText:
    normalized = _normalize(query[:256].replace("\0", " "))
    tokens = []
    for match in _QUERY_TOKEN.finditer(normalized):
        group = 1 if match[1] is not None else 2
        value = match[group]
        text = value.strip()
        if any(character.isalnum() for character in text):
            start = match.start(group) + len(value) - len(value.lstrip())
            tokens.append(QueryTerm(text, (start, start + len(text))))
    return QueryText(tuple(tokens[:8]), len(query) > 256 or len(tokens) > 8)


def fts_literal(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def pinyin_syllables(value: str) -> tuple[str, ...]:
    return tuple(lazy_pinyin(_simplified(value), errors=lambda part: list(part)))


def fuzzy_spellings(value: str):
    """Over-generate possible keys. Verify against actual indexed syllables."""
    for left, right in (*_FUZZY_START, *_FUZZY_END):
        for source, target in ((left, right), (right, left)):
            for index in range(len(value)):
                if value.startswith(source, index):
                    yield value[:index] + target + value[index + len(source):]


def aligned_pinyin(query: str, name: str, *, fuzzy=False):
    """Consume Han characters and Latin syllables in order on the same form."""
    name = _simplified(name).replace(" ", "")
    query = _simplified(query).replace(" ", "")
    if not HAN.search(name):
        return False
    syllables = pinyin_syllables(name)
    if len(name) != len(syllables):
        return False
    remainder = query
    used_fuzzy = False
    for character, syllable in zip(name, syllables, strict=True):
        if not remainder:
            return used_fuzzy == fuzzy
        if HAN.match(remainder):
            if remainder[0] != character:
                return False
            remainder = remainder[1:]
            continue
        alternatives = [syllable]
        if fuzzy and not used_fuzzy:
            for pairs, at_start in ((_FUZZY_START, True), (_FUZZY_END, False)):
                for left, right in pairs:
                    for source, target in ((left, right), (right, left)):
                        if (at_start and syllable.startswith(source)
                                and (len(source) > len(target) or not syllable.startswith(target))):
                            alternatives.append(target + syllable[len(source):])
                        elif not at_start and syllable.endswith(source):
                            alternatives.append(syllable[:-len(source)] + target)
        matched = next((value for value in sorted(set(alternatives), key=len, reverse=True)
                        if remainder.startswith(value)), None)
        if matched is None:
            return False
        used_fuzzy |= matched != syllable
        remainder = remainder[len(matched):]
    return not remainder and used_fuzzy == fuzzy


def edit_distance(left: str, right: str, limit: int) -> int:
    """Banded optimal-string-alignment distance, including adjacent transpositions."""
    outside = limit + 1
    if abs(len(left) - len(right)) > limit:
        return outside
    before_previous = None
    previous = {column: column for column in range(min(len(right), limit) + 1)}
    for row, character in enumerate(left, 1):
        current = {0: row} if row <= limit else {}
        for column in range(max(1, row - limit), min(len(right), row + limit) + 1):
            current[column] = min(
                previous.get(column, outside) + 1, current.get(column - 1, outside) + 1,
                previous.get(column - 1, outside) + (character != right[column - 1]),
            )
            if (before_previous is not None and column > 1 and character == right[column - 2]
                    and left[row - 2] == right[column - 1]):
                current[column] = min(current[column], before_previous.get(column - 2, outside) + 1)
        if min(current.values(), default=outside) > limit:
            return outside
        before_previous, previous = previous, current
    return previous.get(len(right), outside)
