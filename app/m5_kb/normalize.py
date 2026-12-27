"""作品知识库专用的多语言归一化与音译展开（仅在显式语言标签授权时生成拼音或平文式罗马音）。

未标明语言（und）的词条绝不猜测音译，避免把日语汉字误转成汉语拼音或把英文误当罗马音。
"""

import re
import unicodedata as ud
from difflib import SequenceMatcher
from functools import cache, lru_cache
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
    """将纯假名字符串转为 Hepburn 罗马音（处理促音 っ 与长音 ー）；遇到非假名字符直接返回空串。"""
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
    # Hepburn 罗马音里拨音 n 后面的撇号（如 shin'ichi）在检索键中视作可选分隔符直接去掉
    text = re.sub(r"(?<=n)['’](?=[aiueoy])", "", text)
    return " ".join(
        "".join(
            " " if ud.category(c).startswith("P") and c not in "#&" else c for c in text
        ).split()
    )


JAPANESE = re.compile(r"[ぁ-ヿ一-鿿々]")


@cache
def _cutlet():
    from cutlet import Cutlet

    converter = Cutlet()
    converter.use_foreign_spelling = False
    return converter


@cache
def _kakasi():
    from pykakasi import kakasi

    return kakasi()


@lru_cache(maxsize=8192)
def _reading(base):
    reading = norm(_cutlet().romaji(base))
    # UniDic 遇到未登录词时可能原样保留汉字。只补缺字，不替换已消歧的助词和读音。
    if JAPANESE.search(reading):
        reading = re.sub(
            r"[ぁ-ヿ一-鿿々]+",
            lambda m: "".join(item["hepburn"] for item in _kakasi().convert(m[0])),
            reading,
        )
    return norm(reading)


def _fold_vowels(text):
    text = text.translate(str.maketrans("ōūē", "oue"))
    return re.sub(r"o[ou]|uu|ee", lambda m: m[0][0], text)


# Recording-only equivalents (OpenCC JPVariants and common simplified forms).
# Keep public norm keys byte-compatible with the sidecar.
_JAPANESE_FORMS = str.maketrans(
    "焰晓樱泽实惠龙剑乐梦声遥绘风飞归终爱泪苍蓝红莲华车证战机动响愿绝对无远边乡国学体传变气广岛读时见恋开",
    "焔暁桜沢実恵竜剣楽夢声遥絵風飛帰終愛涙蒼藍紅蓮華車証戦機動響願絶対無遠辺郷国学体伝変気広島読時見恋開",
)
_SIMPLIFIED_FORMS = {target: source for source, target in _JAPANESE_FORMS.items()}
_JAPANESE_FORMS.update({
    ord(zhconv.convert(chr(source), "zh-tw")): target
    for source, target in _JAPANESE_FORMS.items()
    if len(zhconv.convert(chr(source), "zh-tw")) == 1
})


@lru_cache(maxsize=8192)
def japanese_form(text):
    return text.translate(_JAPANESE_FORMS)


def simplified_form(text):
    return japanese_form(text).translate(_SIMPLIFIED_FORMS)


@lru_cache(maxsize=8192)
def title_form(text):
    return re.sub(r"(?<=[一-鿿])之(?=[一-鿿])", "の", japanese_form(text))


@lru_cache(maxsize=8192)
def romaji_keys(text):
    """录音匹配专用的分词、紧凑键。紧凑键不写入公开人物和作品别名表。"""
    base = title_form(norm(text))
    reading = _reading(base) if JAPANESE.search(base) else base
    reading = " ".join(reading.replace("~", " ").split())
    folded = _fold_vowels(reading)
    return folded, folded.replace(" ", "")


def _loanword_sounds(word):
    word = re.sub("vu(?=[aeio])", "v", word)
    word = word.replace("ph", "f").replace("sh", "s").replace("zi", "ji")
    word = re.sub("ge$", "j", word)
    word = word.translate(str.maketrans("lvfcqze", "rbhkksi"))
    return re.sub(r"(.)\1+", r"\1", word)


def kana_reading_matches(main, kana):
    """仅接受首音、辅音顺序和整体读音同时相符的片假名注音。"""
    roman = hepburn(kana)
    base = romaji_keys(main)[1] if JAPANESE.search(main) else main.replace(" ", "")
    if not roman or not re.fullmatch("[a-z]+", base):
        return False
    reading = _loanword_sounds(roman)
    # 英语词尾非卷舌 r 常转成长音，复数 s 仍保留。
    base = re.sub(r"(?<=[aeiou])r(?=s?$)", "", base)
    for th in ("s", "t") if "th" in base else ("t",):
        source = _loanword_sounds(base.replace("th", th))
        if source == reading:
            return True
        # 片假名可在辅音间插入元音，但不能丢失元音群或截短末尾复合元音。
        if len(re.findall("[aeiou]+", reading)) < len(re.findall("[aeiou]+", source)):
            continue
        if tail := re.search(r"[aeiou]{2,}$", source):
            ending = re.search(r"[aeiou]+$", reading)
            if not ending or len(ending[0]) != len(tail[0]) or ending[0][0] != tail[0][0]:
                continue
        skeleton = re.sub("[aeiou]", "", source)
        if (source[0] == reading[0] and len(skeleton) >= 2
                and skeleton == re.sub("[aeiou]", "", reading)
                and SequenceMatcher(None, source, reading).ratio() >= 0.7):
            return True
    return False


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
    if lang == "ja" and JAPANESE.search(base):
        roman = hepburn(base) or _reading(base)
        if roman and not JAPANESE.search(roman):
            forms["hepburn"] = roman
    return forms


def dictionary_digest():
    """把本文件与 pypinyin/zhconv 词典字节一起哈希作 norm_version。

    注意：改动本文件（包含注释）都会改变 norm_version，导致 open_kb 拒绝加载旧快照，需重新 build。
    """
    packages = ("pypinyin", "zhconv", "cutlet", "fugashi", "unidic-lite", "pykakasi")
    digest = sha256(ud.unidata_version.encode())
    for package in packages:
        digest.update(f"{package}={version(package)}\n".encode())
    for path in [
        Path(__file__),
        Path(zhconv.__file__).with_name("zhcdict.json"),
        Path(pypinyin.__file__).with_name("pinyin_dict.json"),
        Path(pypinyin.__file__).with_name("phrases_dict.json"),
    ]:
        digest.update(path.read_bytes())
    return digest.hexdigest()
