"""公开外部数据源（MusicBrainz / TMDB / VGMdb / Bangumi）及授权 dump 的事实适配器。

只消费 seed 白名单允许的字段，把不同站点的 JSON 统一转换成带来源、修订号、许可证与
字段摘要的规范事实记录，供 m5_kb.build 离线写入 proof 表。
"""

import re

from .cache import DUMP_ONLY, check, digest

# 元组第一项为必填字段，第二项为可选字段；未声明字段直接拒收，避免悄悄升级成证据
FIELDS = {
    "work": ("id name media", "year parent edition"),
    "person": ("id name", ""),
    "recording": ("id name", "duration year version"),
    "alias": ("id name", "verified"),
    "link": ("id other", ""),
    "performer": ("rid pid", "identity"),
    "track": ("rid release album disc track", "catalog"),
    "credit": ("rid pid role", "weak"),
    "edge": ("rid wid relation", "weak"),
    "participation": ("wid pid role", ""),
}


def adapt(seed, data):
    source = seed["source"]
    route = seed["route"]
    public_id = f"{source}:{route}:{seed['id']}"
    if route == "dump":
        check(set(data) == {"facts"} and type(data["facts"]) is list)
        rows = data["facts"]
    else:
        if route != "persons":
            check(str(data.get("id", data.get("link", "").split("/")[-1])) == seed["id"])
        for obj in data if route == "persons" else [data]:
            check(obj.keys() <= set(seed["fields"]))
        rows = ADAPTERS[source](route, public_id, data)
    for row in rows:
        kind = row["kind"]
        check(kind in FIELDS)
        required, optional = (set(part.split()) for part in FIELDS[kind])
        check(required <= row.keys() <= required | optional | {"kind", "field", "origin", "locale"})
        field = row.get("field", kind)
        if route == "dump":
            check(field in seed["fields"] and kind in seed["fields"])
        origin = row.get("origin", source)
        check(origin in ADAPTERS if source not in DUMP_ONLY else origin == source)
        yield {
            "source": source,
            "public_id": public_id,
            "revision": seed["revision"],
            "field": field,
            "license": seed["license"],
            "origin": origin,
            "locale": row.get("locale", seed["locale"]),
            "digest": digest(row),
            "row": row,
        }


def person(pid, name, field):
    return {"kind": "person", "id": pid, "name": name, "field": field}


def bangumi(route, uid, obj):
    if route == "persons":
        for p in obj:
            pid = f"bangumi:person:{p['id']}"
            yield person(pid, p["name"], "persons")
            yield {
                "kind": "participation",
                "wid": uid.replace(":persons:", ":subject:"),
                "pid": pid,
                "role": p["relation"],
                "field": "relation",
            }
        return
    yield {
        "kind": "work",
        "id": uid,
        "name": obj["name"],
        "media": {2: "anime", 4: "game", 6: "tv"}.get(obj["type"], "other"),
        "field": "name",
        "locale": "ja" if re.search("[ぁ-ヿ]", obj["name"]) else "und",
    }
    if obj.get("name_cn"):
        yield {
            "kind": "alias",
            "id": uid,
            "name": obj["name_cn"],
            "locale": "zh",
            "field": "name_cn",
            "verified": True,
        }
    for entry in obj.get("infobox", []):
        if entry["key"] == "别名":
            for item in entry["value"]:
                yield {"kind": "alias", "id": uid, "name": item["v"], "field": "infobox"}


def tmdb(route, uid, obj):
    if route == "person":
        yield person(uid, obj["name"], "name")
        for alias in obj.get("also_known_as", []):
            yield {"kind": "alias", "id": uid, "name": alias, "field": "also_known_as"}
        return
    key = "title" if route == "movie" else "name"
    date = obj.get("release_date" if route == "movie" else "first_air_date")
    yield {
        "kind": "work",
        "id": uid,
        "name": obj["original_" + key],
        "media": route,
        "year": int(date[:4]) if date else None,
        "field": "original_" + key,
        "locale": obj.get("original_language", "und"),
    }
    if obj.get(key):
        yield {"kind": "alias", "id": uid, "name": obj[key], "field": key, "verified": True}
    for tr in obj.get("translations", {}).get("translations", []):
        if tr["data"].get(key):
            yield {
                "kind": "alias",
                "id": uid,
                "name": tr["data"][key],
                "locale": tr["iso_639_1"],
                "field": "translations",
                "verified": True,
            }
    for p in obj.get("credits", {}).get("crew", []):
        pid = f"tmdb:person:{p['id']}"
        yield person(pid, p["name"], "credits")
        yield {
            "kind": "participation",
            "wid": uid,
            "pid": pid,
            "role": p["job"],
            "field": "credits",
        }


def mb(route, uid, obj):
    if route == "release":
        catalogs = {
            x["catalog-number"] for x in obj.get("label-info", []) if x.get("catalog-number")
        }
        for disc in obj["media"]:
            for t in disc["tracks"]:
                rec = t["recording"]
                rid = "mb:recording:" + rec["id"]
                yield from mb("recording", rid, rec)
                yield {
                    "kind": "track",
                    "rid": rid,
                    "release": uid,
                    "album": obj["title"],
                    "disc": disc["position"],
                    "track": t["position"],
                    "catalog": next(iter(catalogs)) if len(catalogs) == 1 else "",
                    "field": "media",
                }
        return
    if route == "work":
        yield {"kind": "work", "id": uid, "name": obj["title"], "media": "other", "field": "title"}
    else:
        date = obj.get("first-release-date")
        yield {
            "kind": "recording",
            "id": uid,
            "name": obj["title"],
            "duration": obj.get("length"),
            "year": int(date[:4]) if date else None,
            "field": "title",
        }
        for credit in obj.get("artist-credit", []):
            p = credit["artist"]
            pid = "mb:artist:" + p["id"]
            yield person(pid, p["name"], "artist-credit")
            yield {"kind": "performer", "pid": pid, "rid": uid, "field": "artist-credit"}
    for rel in obj.get("relations", []):
        role = rel["type"]
        if role == "performance" and route == "recording" and "work" in rel:
            wid = "mb:work:" + rel["work"]["id"]
            yield {
                "kind": "work",
                "id": wid,
                "name": rel["work"]["title"],
                "media": "other",
                "field": "relations",
            }
            yield {
                "kind": "edge",
                "rid": uid,
                "wid": wid,
                "relation": "other",
                "field": "relations",
            }
        if role == "performance" and route == "work" and "recording" in rel:
            rid = "mb:recording:" + rel["recording"]["id"]
            yield {
                "kind": "recording",
                "id": rid,
                "name": rel["recording"]["title"],
                "field": "relations",
            }
            yield {
                "kind": "edge",
                "rid": rid,
                "wid": uid,
                "relation": "other",
                "field": "relations",
            }
        if "artist" in rel and role in ("composer", "lyricist", "arranger", "conductor"):
            pid = "mb:artist:" + rel["artist"]["id"]
            yield person(pid, rel["artist"]["name"], "relations")
            if route == "recording":
                yield {"kind": "credit", "rid": uid, "pid": pid, "role": role, "field": "relations"}
            else:
                yield {
                    "kind": "participation",
                    "wid": uid,
                    "pid": pid,
                    "role": role,
                    "field": "relations",
                }


def vgmdb(route, uid, obj):
    for i, disc in enumerate(obj["discs"], 1):
        for j, t in enumerate(disc["tracks"], 1):
            rid = f"{uid}:disc:{i}:track:{j}"
            names = t["names"]
            name = names.get("Japanese") or names.get("English") or names[min(names)]
            duration = t.get("track_length")
            seconds = (
                sum(int(v) * 60**k for k, v in enumerate(reversed(duration.split(":"))))
                if duration
                else None
            )
            yield {
                "kind": "recording",
                "id": rid,
                "name": name,
                "duration": seconds * 1000 if seconds else None,
                "field": "discs",
                "locale": "ja" if "Japanese" in names else "und",
            }
            for locale, alias in names.items():
                if alias != name:
                    yield {
                        "kind": "alias",
                        "id": rid,
                        "name": alias,
                        "locale": {"English": "en", "Japanese": "ja"}.get(locale, "und"),
                        "field": "discs",
                    }
            yield {
                "kind": "track",
                "rid": rid,
                "release": uid,
                "album": obj["name"],
                "disc": i,
                "track": j,
                "catalog": obj.get("catalog") or "",
                "field": "discs",
            }
            for group, role in [
                ("composers", "composer"),
                ("lyricists", "lyricist"),
                ("arrangers", "arranger"),
                ("performers", None),
            ]:
                for artist in t.get(group, []):
                    check(re.fullmatch("artist/[0-9]+", artist["link"]))
                    pid = "vgmdb:" + artist["link"].replace("/", ":")
                    yield person(pid, artist["name"], "discs")
                    yield (
                        {"kind": "credit", "rid": rid, "pid": pid, "role": role, "field": "discs"}
                        if role
                        else {"kind": "performer", "rid": rid, "pid": pid, "field": "discs"}
                    )


ADAPTERS = {"mb": mb, "tmdb": tmdb, "vgmdb": vgmdb, "bangumi": bangumi}
