"""Only explicit language tags authorize phonetic expansion."""

import re
import unicodedata as ud
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path

import pypinyin
import zhconv
from pypinyin import lazy_pinyin

KANA = dict(
    zip(
        "あいうえおかきくけこさしすせそたちつてとなにぬねのはひふへほまみむめもやゆよらりるれろわをんがぎぐげござじずぜぞだぢづでどばびぶべぼぱぴぷぺぽゔぁぃぅぇぉ",
        [
            "a",
            "i",
            "u",
            "e",
            "o",
            "ka",
            "ki",
            "ku",
            "ke",
            "ko",
            "sa",
            "shi",
            "su",
            "se",
            "so",
            "ta",
            "chi",
            "tsu",
            "te",
            "to",
            "na",
            "ni",
            "nu",
            "ne",
            "no",
            "ha",
            "hi",
            "fu",
            "he",
            "ho",
            "ma",
            "mi",
            "mu",
            "me",
            "mo",
            "ya",
            "yu",
            "yo",
            "ra",
            "ri",
            "ru",
            "re",
            "ro",
            "wa",
            "o",
            "n",
            "ga",
            "gi",
            "gu",
            "ge",
            "go",
            "za",
            "ji",
            "zu",
            "ze",
            "zo",
            "da",
            "ji",
            "zu",
            "de",
            "do",
            "ba",
            "bi",
            "bu",
            "be",
            "bo",
            "pa",
            "pi",
            "pu",
            "pe",
            "po",
            "vu",
            "a",
            "i",
            "u",
            "e",
            "o",
        ],
        strict=True,
    )
)
PAIRS = {
    "しぇ": "she",
    "ちぇ": "che",
    "じぇ": "je",
    "てぃ": "ti",
    "でぃ": "di",
    "ふぁ": "fa",
    "ふぃ": "fi",
    "ふぇ": "fe",
    "ふぉ": "fo",
    "うぃ": "wi",
    "うぇ": "we",
    "うぉ": "wo",
}
for first in "きぎしじちにひびぴみり":
    for small, end in zip("ゃゅょ", "auo"):
        PAIRS[first + small] = KANA[first][:-1] + ("" if first in "しじち" else "y") + end


def hepburn(text):
    text = "".join(chr(ord(c) - 96) if "ァ" <= c <= "ヶ" else c for c in text.replace(" ", ""))
    result = ""
    double = False
    while text:
        ch = text[0]
        if ch == "っ":
            double = True
            text = text[1:]
            continue
        if ch == "ー" and result and result[-1] in "aiueo":
            result += result[-1]
            text = text[1:]
            continue
        pair = PAIRS.get(text[:2])
        part = pair or KANA.get(ch)
        if not part:
            return ""
        if double:
            result += "t" if part.startswith("ch") else part[0]
            double = False
        result += part
        text = text[2 if pair else 1 :]
    return "" if double else result


def norm(raw):
    text = ud.normalize("NFKC", raw).casefold()
    # Hepburn's syllabic n separator is optional in search keys.
    text = re.sub(r"(?<=n)['’](?=[aiueoy])", "", text)
    return " ".join(
        "".join(
            " " if ud.category(c).startswith("P") and c not in "#&" else c for c in text
        ).split()
    )


def keys(raw, locale="und"):
    base = norm(raw)
    lang = locale.split("-")[0].lower()
    forms = {
        "norm": base,
        "hans": zhconv.convert(base, "zh-cn"),
        "hant": zhconv.convert(base, "zh-tw"),
    }
    if lang == "zh" and re.search("[一-鿿]", base) and not re.search("[ぁ-ヿ]", base):
        forms["pinyin"] = "".join(lazy_pinyin(forms["hans"])).replace(" ", "")
    if lang == "ja" and (roman := hepburn(base)):
        forms["hepburn"] = roman
    return forms


def dictionary_digest():
    digest = sha256((ud.unidata_version + version("pypinyin") + version("zhconv")).encode())
    for path in [
        Path(__file__),
        Path(zhconv.__file__).with_name("zhcdict.json"),
        Path(pypinyin.__file__).with_name("pinyin_dict.json"),
        Path(pypinyin.__file__).with_name("phrases_dict.json"),
    ]:
        digest.update(path.read_bytes())
    return digest.hexdigest()
