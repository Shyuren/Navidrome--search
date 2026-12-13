"""Run with PYTHONPATH=. using the reference environment, offline only."""
import json
from pathlib import Path

from pypinyin import constants, lazy_pinyin
from zhconv.zhconv import getdict

from app.search_text import _JAPANESE_KANJI

chars = list(map(chr, range(0x110000)))
pinyin = {
    word: " ".join(lazy_pinyin(word))
    for word in [*map(chr, constants.PINYIN_DICT), *constants.PHRASES_DICT]
}
tables = [
    {c: c.casefold() for c in chars if c.casefold() != c},
    {chr(k): v for k, v in _JAPANESE_KANJI.items()},
    getdict("zh-cn"),
    getdict("zh-tw"),
    pinyin,
]
Path(__file__).with_name("tables.json").write_text(
    json.dumps(tables, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
)
