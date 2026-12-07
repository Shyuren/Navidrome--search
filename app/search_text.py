"""Shared text forms for persistent metadata and in-memory query aliases."""

import re
import unicodedata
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
