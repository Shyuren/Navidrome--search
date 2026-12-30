"""Public anime song credits. Clip lengths and media URLs never enter the KB."""

import re
from collections import defaultdict
from dataclasses import dataclass, field

from ..build import person_alias_key
from ..match import (
    _aligned_title, _artist_names, _main_title, performer_title_match, title_candidates,
    title_stem, versions,
)
from ..normalize import JAPANESE, hepburn, keys, norm, romaji_keys
from ..recording import compact_readings, loanword_key
from . import wikidata
from .cache import check

API = "https://anisongdb.com/api/"
ROLES = {"artists": "performer", "composers": "composer", "arrangers": "arranger"}


def usable(text):
    return (
        isinstance(text, str)
        and len(text) <= 256
        and norm(text)
        and not re.search(r"[\x00-\x1f\x7f-\x9f]", text)
    )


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
    aliases: tuple[str, ...] = ()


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
    solo_members: dict[int, list[str]] = field(default_factory=dict)
    solo_bridges: dict[int, wikidata.Bridge] = field(default_factory=dict)

    def stats(self):
        return dict(
            anime=len(self.anime),
            tracks=sum(len(a.tracks) for a in self.anime.values()),
            people=len(self.people),
            work_bridges=len(self.works),
            musician_bridges=len(self.musicians),
        )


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
                check(
                    isinstance(member, dict)
                    and isinstance(member.get("names"), list)
                    and type(member.get("id")) is int
                    and member["id"] > 0
                )
    check(found == ids)


def _anime(entry, row):
    year = re.search(r"\b(?:19|20)\d\d\b", row.get("animeVintage") or "")
    media = {"TV": "tv", "Movie": "movie"}.get(row.get("animeType"), "anime")
    names = []
    for obj in (entry, row):
        for name in (
            obj.get("animeENName"),
            obj.get("animeJPName"),
            *(obj.get("animeAltName") or []),
        ):
            if usable(name) and name not in names:
                names.append(name)
    return Anime(names, int(year[0]) if year else None, media)


def distinctive(name):
    return JAPANESE.search(name) or len(name.split()) > 1


def solo_member(artist):
    members = artist.get("members")
    count = artist.get("member_count")
    if (artist.get("type") == "group" and isinstance(members, list) and len(members) == 1
            and (count is None or (type(count) is int and count == 1))
            and isinstance(members[0], dict) and isinstance(members[0].get("names"), list)):
        return members[0]


def load(cache):
    """Same deterministic traversal for online resume and strictly offline replay."""
    index = cache.get_json(API + "annid_linked_ids", _index)
    ids = sorted(map(int, index))
    anime, people = {}, defaultdict(list)
    solo_members = defaultdict(list)
    member_people = {}
    for start in range(0, len(ids), 500):
        batch = ids[start : start + 500]
        rows = cache.get_json(
            API + "ann_ids_request",
            lambda data, ids=set(batch): _batch(data, ids),
            payload={"ann_ids": batch},
        )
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
                    if group == "artists" and (member := solo_member(artist)):
                        names = [n for n in member["names"] if usable(n)]
                        aliases = [n for n in names if distinctive(n) or (
                            len(member["names"]) == 1 and len(n.strip()) >= 6
                        )]
                        for name in aliases:
                            if name not in solo_members[pid]:
                                solo_members[pid].append(name)
                        mid = member.get("id")
                        if names and type(mid) is int and mid > 0 and mid != pid:
                            member_people.setdefault(mid, (pid, aliases or names[:1]))
                            if mid not in credits[role]:
                                credits[role].append(mid)
            if credits["performer"]:
                names = (row.get("songJPName"), row.get("songKana"), row.get("songENName"))
                aliases = tuple(n for n in names if usable(n) and n != row["songName"])
                anime[ann].tracks.append(Track(row["annSongId"], row["songName"], rel, credits, aliases))
    # Keep the two cached Wikidata batch sequences stable before adding member-only people.
    works = wikidata.works(cache, index)
    musicians = wikidata.musicians(cache, people)
    solo_bridges = wikidata.musicians(cache, solo_members)
    for mid, (pid, names) in member_people.items():
        if people[mid]:
            people[mid].extend(name for name in names if name not in people[mid])
        else:
            people[mid] = names
            if pid in solo_bridges:
                musicians[mid] = solo_bridges[pid]
    return Catalog(anime, people, works, musicians, solo_members, solo_bridges)


def locale(name):
    return "ja" if JAPANESE.search(name) else "en"


def _aliases(bridge):
    return sorted((lang, name) for lang, name in bridge.names if usable(name)) if bridge else []


def _work_key(name):
    return norm(name).replace(" ", "")


def title_key(name):
    return romaji_keys(_main_title(title_stem(name))[0])[1]


def discovery_keys(name):
    result = {title_key(name)}
    for candidate in title_candidates(name):
        main = _main_title(candidate)[0]
        result.update(compact_readings(main))
        if re.fullmatch("[ァ-ヺー]{3,}", main) or re.fullmatch("[a-z]{4,}", main):
            result.add("loan:" + loanword_key(hepburn(main) or main))
    return result - {"", "loan:"}


def _compatible(wid, media):
    return not (
        (media == "movie" and wid.startswith("tmdb:tv:"))
        or (media == "tv" and wid.startswith("tmdb:movie:"))
    )


class WorkIndex:
    def __init__(self, db):
        self.ids = dict(db.execute("SELECT public_id,id FROM identity JOIN work ON id=wid"))
        self.namespaces = defaultdict(set)
        for public_id, wid in self.ids.items():
            self.namespaces[wid].add(public_id.rpartition(":")[0])
        self.info = {
            wid: (media, year)
            for wid, media, year in db.execute("SELECT wid,media_type,year FROM work")
        }
        self.aliases = defaultdict(set)
        for wid, name in db.execute(
            "SELECT entity_id,norm FROM alias WHERE kind='work' AND priority<=1 "
            "AND form IN ('norm','hans','hant')"
        ):
            if not wid.startswith("series:"):
                self.aliases[_work_key(name)].add(wid)
        self.primary = {_work_key(name) for (name,) in db.execute("SELECT title FROM work")}

    def resolve(self, ann, anime, bridge):
        fallback = f"anisongdb:anime:{ann}"
        external = bridge.ids if bridge else set()
        matched = {self.ids[key] for key in external | {fallback} if key in self.ids}
        if matched:
            if len(matched) != 1:
                return None
            wid = matched.pop()
            if any(
                key.rpartition(":")[0] in self.namespaces[wid] and self.ids.get(key) != wid
                for key in external
            ):
                return None
            return wid if _compatible(wid, anime.media) else None
        names = anime.names + [name for _, name in _aliases(bridge)]
        namespaces = {key.rpartition(":")[0] for key in external}
        if anime.year:
            for name in names:
                for wid in self.aliases.get(_work_key(name), ()):
                    media, year = self.info[wid]
                    if (
                        year
                        and abs(year - anime.year) <= 1
                        and media in ("anime", "tv", "movie")
                        and (media == anime.media or "anime" in (media, anime.media))
                        and _compatible(wid, anime.media)
                        and namespaces.isdisjoint(self.namespaces[wid])
                    ):
                        matched.add(wid)
        if len(matched) > 1:
            return None
        if matched:
            return matched.pop()
        tmdb = {key for key in external if key.startswith("tmdb:")}
        if len(tmdb) == 1:
            key = next(iter(tmdb))
            if _compatible(key, anime.media):
                return key
        return fallback

    def define(self, wid, anime):
        name = anime.names[0]
        if _work_key(name) in self.primary:
            name = f"{name[:200]} ({wid})"
        self.primary.add(_work_key(name))
        media = wid.split(":")[1] if wid.startswith("tmdb:") else anime.media
        return dict(
            kind="work", id=wid, name=name, locale=locale(name), media=media, year=anime.year
        )


class Recordings:
    """Index just the performers touched by this import, including prior additions."""

    def __init__(self, db):
        self.db = db
        self.by_artist = {}
        self.added = set()
        self.by_title = defaultdict(dict)
        self.reused = set()

    def candidates(self, pid):
        if pid not in self.by_artist:
            entries = defaultdict(set)
            for rid, title, version, alias in self.db.execute(
                """SELECT rid,title,version,raw FROM performer JOIN recording USING(rid)
                   LEFT JOIN alias ON entity_id=rid AND form='norm' AND priority<=1
                   WHERE pid=?""",
                (pid,),
            ):
                if not versions(title, version):
                    entries[rid].add(norm(title))
                    if alias and not versions(alias, version):
                        entries[rid].add(norm(alias))
            self.by_artist[pid] = entries
        return self.by_artist[pid]

    def resolve(self, track, performers):
        name = norm(track.name)
        # AnisongDB distinguishes different arrangements with a subtitle.
        # Only use bare-title expansion against old recordings, never to collapse two new cuts.
        found = set()
        for pid in performers:
            for rid, names in self.candidates(pid).items():
                if any(_aligned_title(name, alias) or name == alias for alias in names):
                    found.add(rid)
        if len(found) > 1:
            return None
        if found:
            rid = found.pop()
            owners = {
                p for (p,) in self.db.execute("SELECT pid FROM performer WHERE rid=?", (rid,))
            }
            if owners != performers:
                return None
            self.reused.add(rid)
            return rid
        main, subtitle = _main_title(name)
        key = (
            frozenset(performers),
            romaji_keys(main)[1],
            romaji_keys(subtitle)[1] if subtitle else None,
        )
        aliases = self.by_title[key]
        found = {
            rid for alias, rid in aliases.items() if name == alias or _aligned_title(name, alias)
        }
        if len(found) > 1:
            return None
        if found:
            rid = found.pop()
        else:
            rid = f"anisongdb:recording:{track.number}"
            self.added.add(rid)
        aliases[name] = rid
        return rid


def _artist_keys(names):
    result = set()
    for name in names:
        result.add(norm(name))
        if re.fullmatch("[a-z]+ [a-z]+", norm(name)) or JAPANESE.search(name):
            result.update(_artist_names(name))
    return result


class Importer:
    """Accumulate public dump facts, preserving old canonical identities and provenance."""

    def __init__(self, db, catalog):
        self.catalog = catalog
        self.works = WorkIndex(db)
        self.recordings = Recordings(db)
        self.artists = defaultdict(set)
        self.occupied = defaultdict(set)
        self.pending_solo = []
        for pid, name, form, priority in db.execute(
            "SELECT entity_id,norm,form,priority FROM alias WHERE kind='person'"
        ):
            self.occupied[person_alias_key(name)].add(pid)
            if priority <= 1 and form in ("norm", "hans", "hant", "hepburn"):
                self.artists[name].add(pid)
        self.people = {}
        self.by_qid = {}
        self.known = {uid for (uid,) in db.execute("SELECT id FROM entity")}
        self.facts = defaultdict(list)
        self.stats = defaultdict(int)

    def names(self, number):
        names = self.catalog.people[number]
        return names + [name for _, name in _aliases(self.catalog.musicians.get(number))]

    def related(self, anime, titles):
        for track in anime.tracks:
            for spelling in (track.name, *track.aliases):
                for key in discovery_keys(spelling):
                    for name, singers in titles.get(key, ()):
                        if not performer_title_match(name, spelling):
                            continue
                        if (not singers and not key.startswith("loan:")) or any(
                            singers & _artist_keys(self.names(num))
                            for num in track.credits["performer"]
                        ):
                            return True
        return False

    def aliases(self, rows, uid, names, bridge):
        for name in names:
            rows.append(dict(kind="alias", id=uid, name=name, locale=locale(name), verified=True))
        for lang, name in _aliases(bridge):
            self.facts["wikidata", bridge.qid].append(
                dict(kind="alias", id=uid, name=name, locale=lang, verified=True)
            )

    def reserve(self, pid, name, lang):
        forms = {person_alias_key(key) for key in keys(name, lang).values()}
        for key in forms:
            self.occupied[key].add(pid)
        return forms

    def person(self, number, rows):
        if number in self.people:
            return self.people[number]
        names = self.catalog.people[number]
        bridge = self.catalog.musicians.get(number)
        lookup = self.names(number)
        if any(distinctive(name) for name in lookup):
            lookup = [name for name in lookup if not re.fullmatch("[a-z]+", norm(name))]
        keys = _artist_keys(lookup)
        matches = {pid for key in keys for pid in self.artists.get(key, ())}
        # A character project (e.g. "REIRA starring ...") can have its own MBID.
        # Prefer a unique original credit over conflicting bridge-only stage names.
        if len(matches) > 1:
            direct = {pid for name in names for pid in self.artists.get(norm(name), ())}
            if len(direct) == 1:
                matches = direct
        if bridge and bridge.qid in self.by_qid:
            matches.add(self.by_qid[bridge.qid])
        if len(matches) > 1:
            self.people[number] = None
            self.stats["ambiguous_people"] += 1
            return None
        pid = next(iter(matches), f"anisongdb:artist:{number}")
        if pid not in self.known:
            rows.append(dict(kind="person", id=pid, name=names[0], locale=locale(names[0])))
            self.known.add(pid)
        if bridge:
            self.by_qid[bridge.qid] = pid
        self.people[number] = pid
        self.aliases(rows, pid, names, bridge)
        for name in names:
            self.reserve(pid, name, locale(name))
        for lang, name in _aliases(bridge):
            self.reserve(pid, name, lang)

        # Reserve all candidates first so later identities win over member aliases
        # and two competing projects cannot claim the same member by traversal order.
        members = self.catalog.solo_members.get(number, [])
        solo = self.catalog.solo_bridges.get(number)
        candidates = [(rows, locale(name), name) for name in members]
        for lang, name in _aliases(solo):
            if distinctive(name):
                candidates.append((self.facts["wikidata", solo.qid], lang, name))
        for target, lang, name in candidates:
            forms = self.reserve(pid, name, lang)
            row = dict(kind="alias", id=pid, name=name, locale=lang, verified=True)
            self.pending_solo.append((target, row, forms))
        return pid

    def add_track(self, rows, wid, track):
        if versions(track.name, "studio"):
            self.stats["versions_skipped"] += 1
            return
        performers = {self.person(n, rows) for n in track.credits["performer"]}
        if not performers or None in performers:
            return
        rid = self.recordings.resolve(track, performers)
        if not rid:
            self.stats["ambiguous_tracks"] += 1
            return
        if rid not in self.known:
            # A clip and the full recording have different durations. Keep unknown;
            # never copy a catalog user's timings or an anime cut into a public proof.
            rows.append(
                dict(
                    kind="recording",
                    id=rid,
                    name=track.name,
                    locale=locale(track.name),
                    duration=None,
                )
            )
            rows.extend(dict(kind="performer", rid=rid, pid=pid) for pid in sorted(performers))
            self.known.add(rid)
        else:
            self.aliases(rows, rid, [track.name], None)
        self.aliases(rows, rid, track.aliases, None)
        rows.append(dict(kind="edge", rid=rid, wid=wid, relation=track.relation))
        self.stats["edges"] += 1
        for role in ("composer", "arranger"):
            for number in track.credits.get(role, ()):
                pid = self.person(number, rows)
                if pid:
                    rows.append(dict(kind="credit", rid=rid, pid=pid, role=role))

    def ingest(self, titles):
        for ann, anime in sorted(self.catalog.anime.items()):
            bridge = self.catalog.works.get(ann)
            wid = self.works.resolve(ann, anime, bridge)
            if not wid or not anime.names:
                self.stats["unresolved_anime"] += 1
                continue
            if wid not in self.works.info and not self.related(anime, titles):
                continue
            rows = self.facts["anisongdb", ann]
            if wid not in self.known:
                rows.append(self.works.define(wid, anime))
                self.known.add(wid)
                self.stats["new_works"] += 1
            self.aliases(rows, wid, anime.names, bridge)
            # 同一部作品单列原曲和带副标题的另一剪辑时，不能把两种关系都挂到
            # 无副标题的 RID。保留独立原曲，待有版本证据再接纳歧义剪辑。
            exact = {(frozenset(t.credits["performer"]), norm(t.name)) for t in anime.tracks}
            for track in anime.tracks:
                main, subtitle = _main_title(norm(track.name))
                if subtitle and (frozenset(track.credits["performer"]), main) in exact:
                    self.stats["alternate_cuts_skipped"] += 1
                    continue
                self.add_track(rows, wid, track)
            self.stats["included_anime"] += 1
        for target, row, forms in self.pending_solo:
            if all(self.occupied[key] == {row["id"]} for key in forms):
                target.append(row)
        self.pending_solo.clear()
        return dict(
            self.stats,
            reused_recordings=len(self.recordings.reused),
            new_recordings=len(self.recordings.added),
        )

    def pages(self):
        for (source, number), rows in sorted(self.facts.items()):
            if not rows:
                continue
            seed = dict(
                source=source,
                route="dump",
                id=str(number),
                revision="m7-r1",
                locale="und",
                page=1,
                pages=1,
                fields=sorted({r["kind"] for r in rows}),
                license="CC0" if source == "wikidata" else "unspecified",
            )
            yield seed, {"facts": rows}
