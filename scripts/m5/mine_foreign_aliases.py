"""Mine query aliases from public shards. Use mine --offline for cache-only replay."""

import argparse
import json
import re
import sys
import unicodedata
from collections import Counter, defaultdict
from pathlib import Path

import httpx
import zhconv

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.m4_sync.isolation import safe
from app.m5_kb.sources import cache, wikidata
from scripts.m5.rebuild_m7_kb import _rows

ARTIST = """
  { VALUES ?job { wd:Q639669 wd:Q177220 wd:Q36834 wd:Q753110 }
    ?item wdt:P106 ?job }
  UNION { VALUES ?type { wd:Q215380 wd:Q5741069 wd:Q2088357 }
          ?item wdt:P31 ?type }
  UNION { ?item wdt:P434 ?mbid }
"""
SONG = """
  VALUES ?type { wd:Q7366 wd:Q134556 wd:Q105543609 wd:Q2188189 }
  ?item wdt:P31 ?type ; wdt:P175 ?performer .
  ?performer (rdfs:label|skos:altLabel) ?artist .
"""
QUERY = """
SELECT DISTINCT ?item ?lookup ?name %s WHERE {
  VALUES ?lookup { {values} }
  ?item (rdfs:label|skos:altLabel) ?lookup .
  { %s }
  ?item (rdfs:label|skos:altLabel) ?name .
  FILTER(LANGMATCHES(LANG(?name), "zh"))
}
"""
HAN = re.compile("[㐀-鿿]")
GENERIC = set("歌曲 单曲 音乐 原声 原曲 主题曲 插曲 乐队 歌手 音乐家 专辑 未知 组合".split())
SUFFIX = re.compile(r"\s*\((?:[^()]{0,30}的)?(?:歌曲|单曲|音乐|乐队|歌手|音乐家|组合|乐团|作曲家)\)$")


def simplified(text):
    return zhconv.convert(unicodedata.normalize("NFKC", text), "zh-cn").strip()


def clean(text):
    name = SUFFIX.sub("", simplified(text)).strip()
    if (2 <= len(HAN.findall(name)) and len(name) <= 256 and name not in GENERIC
            and safe(name) and not re.search("[()ぁ-ヿ가-힣]", name)):
        return name


def key(text):
    return "".join(simplified(text).casefold().split())


def scan(parts):
    paths = sorted(parts.glob("*.json"))
    cache.check(paths)
    # Only artist references are needed, scoped to their library and held in RAM.
    names = {}
    for row in _rows(paths):
        ref = row.get("key", {})
        if ref.get("kind") == "artist":
            names[row.get("library"), ref["id"]] = row["name"]
    counts, pairs, native = Counter(), defaultdict(set), set()
    for row in _rows(paths):
        if row.get("key", {}).get("kind", row.get("kind", "song")) != "song":
            continue
        title = row.get("title") or row.get("name")
        if not safe(title):
            continue
        title = title.strip()
        if HAN.search(title):
            native.add(key(title))
        singers = {row.get("artist")}
        for edge in row.get("edges", []):
            ref = edge["to"]
            if ref["kind"] == "artist" and edge["role"] in ("artist", "primary"):
                singers.add(names.get((row.get("library"), ref["id"])))
        for artist in sorted({s.strip() for s in singers if safe(s) and len(s) <= 256}):
            counts[artist] += 1
            if len(title) <= 256:
                pairs[title].add(artist)
    cache.check(counts)
    return counts, pairs, native


def literal(text):
    # All-Han Japanese names also occur in the catalog. Require an exact
    # foreign-language label even for these, keeping the native collision set.
    if re.search("[ぁ-ヿ]", text) or re.fullmatch("[㐀-鿿 ]+", text):
        languages = ("ja",)
    elif re.search("[가-힣]", text):
        languages = ("ko",)
    else:
        languages = ("en", "ja", "ko", "fr", "de", "es", "it", "pt", "ru")
    raw = json.dumps(text, ensure_ascii=False)
    return " ".join(f"{raw}@{language}" for language in languages)


def rows(source, names, *, songs=False):
    query = QUERY % (("?artist", SONG) if songs else ("", ARTIST))
    entries = ((name, literal(name)) for name in names)
    for batch, sparql in wikidata._batches(entries, 40, query):
        for row in wikidata._query(source, sparql):
            lookup = row["lookup"]["value"]
            cell = row["name"]
            if lookup in batch and cell["xml:lang"].lower().split("-")[0] == "zh":
                alias = clean(cell["value"])
                if alias and alias != lookup:
                    yield lookup, alias, row


def mine(parts, source):
    counts, pairs, native = scan(parts)
    matches = defaultdict(lambda: defaultdict(set))
    for artist, alias, row in rows(source, (a for a, _ in counts.most_common())):
        matches[artist][row["item"]["value"]].add(alias)
    artists = {a: sorted(next(iter(items.values())))
               for a, items in matches.items() if len(items) == 1}
    by_alias = defaultdict(set)
    for title, alias, row in rows(source, sorted(pairs), songs=True):
        performer = row["artist"]["value"]
        if performer in pairs[title]:
            by_alias[alias].add((title, performer))
    songs, ambiguous = defaultdict(list), {}
    for alias, hits in sorted(by_alias.items()):
        if (key(alias) in native or len(HAN.findall(alias)) <= 2
                or len({title for title, _ in hits}) > 1):
            ambiguous[alias] = [
                dict(title=t, artist=a, artist_aliases=artists.get(a, []))
                for t, a in sorted(hits)
            ]
        else:
            songs[next(iter(hits))[0]].append(alias)
    return dict(artists=artists, songs=dict(songs), ambiguous_songs=ambiguous)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    cmd = parser.add_subparsers(required=True).add_parser("mine")
    for option in ("parts", "cache", "output"):
        cmd.add_argument("--" + option, type=Path, required=True)
    cmd.add_argument("--offline", action="store_true")
    cmd.add_argument("--user-agent", default="Navidrome-Chinese-Search/0.1 (alias mining)")
    args = parser.parse_args()
    with httpx.Client(headers={"User-Agent": args.user_agent}, follow_redirects=False) as client:
        result = mine(args.parts, cache.PublicRequests(args.cache, None if args.offline else client))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    cache.publish(args.output, cache.canonical(result) + b"\n")


if __name__ == "__main__":
    main()
