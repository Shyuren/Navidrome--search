"""持久索引与内存别名表共用的文本归一化、分词和拼音匹配工具。

所有建库、查询改写、拼音对齐和错字编辑距离都走这里的同一套规范，
避免写入索引和查询检索各自归一化导致“库里有却搜不到”。
"""

import re
import unicodedata
from dataclasses import dataclass
from functools import lru_cache

from pypinyin import Style, lazy_pinyin
from zhconv import convert

# zhconv 对部分日文新字体/旧字体（如 沢/桜/駅/髙）覆盖不全，建索引与查词前先统一映射到简体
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
    """仅剥离最外层成对双引号与空白；Subsonic 全库同步常传 query=\"\"，剥离后即为空串。"""
    value = value.strip()
    if len(value) >= 2 and value.startswith('"') and value.endswith('"'):
        return value[1:-1].strip()
    return value


def _normalize(value: str) -> str:
    """NFKC 折合全角/兼容字符，转 casefold 并将连续空白压成单个空格。"""
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


def _latin_initials(value: str) -> str:
    return re.sub(r"[A-Za-z]+", lambda match: match[0][0], value)


def _simplified(value: str) -> str:
    """先做日文汉字映射再转简体，确保日曲汉字和中文查询落在同一键上。"""
    return convert(_normalize(value).translate(_JAPANESE_KANJI), "zh-cn")


def _spellings(value: str) -> tuple[str, ...]:
    normalized = _normalize(value)
    return tuple(dict.fromkeys((normalized, convert(normalized, "zh-cn"),
                                convert(normalized, "zh-tw"), _simplified(value))))


@lru_cache(maxsize=16384)
def _variants(value: str) -> tuple[str, ...]:
    """生成原拼写、简繁、全拼、首字母及其去空格版本，用于索引和别名双向反查。"""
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
    """为目录词条生成带类型的有界检索形态，最多保留 12 条且单条截断到 64 字符。

    完整的归一化原名仍由上层作为 lexeme 主键保留，截断形态只用于 B-tree 索引控体积。
    """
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
        """把复合查询拆成“歌手+歌名”或“歌名+版本”等子段组合，供组合召回做交集。

        多词优先保留首尾切分（常见于“歌手 歌名”或“歌名 歌手”）和中间切分；
        无空格的纯汉字或纯英文连写则只在合理长度内按中点附近试探，防止组合爆炸。
        """
        if len(self.terms) >= 2:
            cuts = list(range(1, len(self.terms)))
            # 首尾切分覆盖“单字/短名 + 长标题”或“长标题 + 尾词”，再补一个中点切分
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
    """把原查询切成最多 8 个有效词项并记录字符跨度，超 256 字符或超 8 词时标记 truncated。"""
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
    """转义成 FTS5 双引号字面量，避免连字符、括号、AND/OR 等被当成查询语法报错。"""
    return '"' + value.replace('"', '""') + '"'


def pinyin_syllables(value: str) -> tuple[str, ...]:
    return tuple(lazy_pinyin(_simplified(value), errors=lambda part: list(part)))


def fuzzy_spellings(value: str):
    """按平翘舌和前后鼻音做单点替换，过度生成候选拼音；必须由 aligned_pinyin 按真实音节二次核验。"""
    for left, right in (*_FUZZY_START, *_FUZZY_END):
        for source, target in ((left, right), (right, left)):
            for index in range(len(value)):
                if value.startswith(source, index):
                    yield value[:index] + target + value[index + len(source):]


def aligned_pinyin(query: str, name: str, *, fuzzy=False):
    """按字序同步消费汉字与拼音音节，防止“连拼串跨字错位凑巧匹配”。

    要求目标名与音节逐字对齐（不支持无汉字目标），开启 fuzzy 时整条查询最多容忍
    一处平翘舌或前后鼻音偏差，避免高频短拼音误召回大量无关曲目。
    """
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
    """带带宽限制的 OSA 编辑距离（允许相邻两字互换），超过 limit 立即早停返回 limit+1。"""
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
