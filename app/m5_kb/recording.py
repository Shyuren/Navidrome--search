"""Offline recording keys. Never change the public sidecar dictionary for these."""

import re
from functools import lru_cache

from .normalize import _fold_vowels, _loanword_sounds, norm, romaji_keys, title_form


def _compact(reading):
    # Fold particles before joining words. Never rewrite ha/he inside names.
    reading = re.sub(r"\b(?:ha|he|wo)\b", lambda m: {"ha": "wa", "he": "e", "wo": "o"}[m[0]], reading)
    reading = re.sub(r"[^a-z0-9]", "", _fold_vowels(reading))
    for src, dst in (("shi", "si"), ("chi", "ti"), ("tsu", "tu"), ("ji", "zi"), ("fu", "hu")):
        reading = reading.replace(src, dst)
    return reading


@lru_cache(maxsize=16384)
def recording_readings(text):
    """Bounded alternate lexical readings for titles only, never public name keys."""
    base = title_form(norm(text))
    primary = romaji_keys(base)[0]
    readings = {primary}
    # UniDic prefers the ordinary reading over poetic readings, and nan over nani.
    for word, default, alternate in (("永久", "eikyu", "towa"), ("何", "nan", "nani")):
        if word in base:
            readings.update(re.sub(rf"\b{default}\b", alternate, r) for r in tuple(readings))
    return tuple(sorted(readings))


@lru_cache(maxsize=16384)
def compact_readings(text):
    return frozenset(filter(None, map(_compact, recording_readings(text))))


def loanword_key(text):
    return _loanword_sounds(re.sub("qua", "kuo", text))


def romanized_loanword(left, right):
    """A transcribed loanword may itself be tagged in Latin script."""
    if not (re.fullmatch("[a-z]{5,}", left) and re.fullmatch("[a-z]{5,}", right)):
        return False
    # Require an explicit kana transcription clue before folding two Latin words.
    if not (("kuo" in left and "qua" in right) or ("kuo" in right and "qua" in left)):
        return False
    return loanword_key(left) == loanword_key(right)
