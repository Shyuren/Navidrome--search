"""Public anime song credits. Clip lengths and media URLs never enter the KB."""

import re
from collections import defaultdict
from dataclasses import dataclass, field

from ..normalize import JAPANESE, norm
from . import wikidata
from .cache import check

API = "https://anisongdb.com/api/"
ROLES = {"artists": "performer", "composers": "composer", "arrangers": "arranger"}


def usable(text):
    return (isinstance(text, str) and len(text) <= 256 and norm(text)
            and not re.search(r"[\x00-\x1f\x7f-\x9f]", text))


def relation(value):
    match = re.fullmatch(r"(Opening|Ending|Insert Song)(?:\s+[0-9]+)?", value.strip())
    if match:
        return {"Opening": "op", "Ending": "ed", "Insert Song": "insert"}[match[1]]


@dataclass
class Track:
    number: int
    name: str
    relation: str
    credits: dict[str, list[int]]


@dataclass
class Anime:
    names: list[str]
    year: int | None
    media: str
    tracks: list[Track] = field(default_factory=list)


@dataclass
class Catalog:
    anime: dict[int, Anime]
    people: dict[int, list[str]]
    works: dict[int, wikidata.Bridge]
    musicians: dict[int, wikidata.Bridge]

    def stats(self):
        return dict(anime=len(self.anime), tracks=sum(len(a.tracks) for a in self.anime.values()),
                    people=len(self.people), work_bridges=len(self.works),
                    musician_bridges=len(self.musicians))


def _index(data):
    check(isinstance(data, dict) and data)
    for key, entry in data.items():
        check(re.fullmatch("[1-9][0-9]{0,11}", key) and isinstance(entry, dict))
        check(isinstance(entry.get("linked_ids"), dict))


def _batch(data, ids):
    check(isinstance(data, list))
    found = set()
    for row in data:
        check(isinstance(row, dict) and row.get("annId") in ids)
        check(isinstance(row.get("songType"), str) and isinstance(row.get("songName"), str))
        check(type(row.get("annSongId")) is int and row["annSongId"] > 0)
        found.add(row["annId"])
        for group in ROLES:
            members = row.get(group) or []
            check(isinstance(members, list))
            for member in members:
                check(isinstance(member, dict) and isinstance(member.get("names"), list)
                      and type(member.get("id")) is int and member["id"] > 0)
    check(found == ids)


def _anime(entry, row):
    year = re.search(r"\b(?:19|20)\d\d\b", row.get("animeVintage") or "")
    media = {"TV": "tv", "Movie": "movie"}.get(row.get("animeType"), "anime")
    names = []
    for obj in (entry, row):
        for name in (obj.get("animeENName"), obj.get("animeJPName"), *(obj.get("animeAltName") or [])):
            if usable(name) and name not in names:
                names.append(name)
    return Anime(names, int(year[0]) if year else None, media)


def load(cache):
    """Same deterministic traversal for online resume and strictly offline replay."""
    index = cache.get_json(API + "annid_linked_ids", _index)
    ids = sorted(map(int, index))
    anime, people = {}, defaultdict(list)
    for start in range(0, len(ids), 500):
        batch = ids[start:start + 500]
        rows = cache.get_json(API + "ann_ids_request",
                              lambda data, ids=set(batch): _batch(data, ids),
                              payload={"ann_ids": batch})
        for row in sorted(rows, key=lambda r: r["annSongId"]):
            ann = row["annId"]
            if ann not in anime:
                anime[ann] = _anime(index[str(ann)], row)
            rel = relation(row["songType"])
            if not rel or not usable(row["songName"]):
                continue
            credits = defaultdict(list)
            for group, role in ROLES.items():
                for artist in row.get(group) or []:
                    pid = artist["id"]
                    for name in artist["names"]:
                        if usable(name) and name not in people[pid]:
                            people[pid].append(name)
                    if people[pid] and pid not in credits[role]:
                        credits[role].append(pid)
            if credits["performer"]:
                anime[ann].tracks.append(Track(row["annSongId"], row["songName"], rel, credits))
    return Catalog(anime, people, wikidata.works(cache, index), wikidata.musicians(cache, people))


def locale(name):
    return "ja" if JAPANESE.search(name) else "en"
