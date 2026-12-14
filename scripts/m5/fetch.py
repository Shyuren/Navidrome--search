"""Run with only public seeds and the public cache mounted."""

import argparse
import fcntl
import math
import os
import random
import re
import sys
import time
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from app.m5_kb.build import response_fields, validated_facts
from app.m5_kb.normalize import norm
from app.m5_kb.sources.cache import (
    ROUTES,
    canonical,
    check,
    decode,
    digest,
    inventory,
    publish,
    read_page,
    seed_key,
    store_page,
)


def url(seed):
    seed_key(seed)
    source = seed["source"]
    host, paths = ROUTES[source]
    check(seed["route"] in paths)
    path = paths[seed["route"]]
    path = path.format(id=seed["id"]) if "{id}" in path else path + seed["id"]
    query = {
        "tmdb": "?language=" + seed["locale"] + "&append_to_response=credits,translations",
        "mb": "?fmt=json&inc="
        + {
            "recording": "artists+releases+work-rels+artist-rels",
            "release": "recordings+artist-credits",
            "work": "artist-rels+recording-rels",
        }.get(seed["route"], ""),
        "vgmdb": "?format=json",
    }.get(source, "")
    return "https://" + host + path + query


def retry_delay(value, now=None):
    if not value:
        return 0
    if value.isascii() and value.isdigit():
        return int(value)
    try:
        return max(0, parsedate_to_datetime(value).timestamp() - (time.time() if now is None else now))
    except (ValueError, TypeError, OverflowError):
        return 0


def _validate_response(seed, data):
    # Validate containers even when empty: adapters may skip falsey optional fields.
    source, route = seed["source"], seed["route"]
    check(isinstance(data, list if route == "persons" else dict))
    try:
        response_fields(seed, data)
        if route != "persons":
            if source == "vgmdb" and "link" in data:
                check(data["link"] == "album/" + seed["id"])
            else:
                check(str(data["id"]) == seed["id"])
        if source == "bangumi":
            if route == "persons":
                for person in data:
                    check(type(person["id"]) is int and person["id"] > 0)
            else:
                check(type(data["type"]) is int and data["type"] > 0)
                check(isinstance(data.get("name_cn", ""), str))
                check(isinstance(data.get("infobox", []), list))
                for entry in data.get("infobox", []):
                    if entry["key"] == "别名":
                        check(isinstance(entry["value"], list))
        elif source == "tmdb":
            for field in ("name", "title", "release_date", "first_air_date"):
                check(data.get(field) is None or isinstance(data[field], str))
            check(isinstance(data.get("also_known_as", []), list))
            check(isinstance(data.get("translations", {}).get("translations", []), list))
            check(isinstance(data.get("credits", {}).get("crew", []), list))
            for person in data.get("credits", {}).get("crew", []):
                check(type(person["id"]) is int and person["id"] > 0)
        elif source == "mb":
            for field in ("media", "artist-credit", "relations", "label-info"):
                check(isinstance(data.get(field, []), list))
            for disc in data.get("media", []):
                check(isinstance(disc["tracks"], list))
        elif source == "vgmdb":
            check(data.get("catalog") is None or isinstance(data["catalog"], str))
            check(isinstance(data["discs"], list))
            for disc in data["discs"]:
                check(isinstance(disc["tracks"], list))
                for track in disc["tracks"]:
                    check(isinstance(track["names"], dict) and track["names"])
                    duration = track.get("track_length")
                    check(duration is None or isinstance(duration, str))
                    for field in ("composers", "lyricists", "arrangers", "performers"):
                        check(isinstance(track.get(field, []), list))
        for proof in validated_facts(seed, data):
            if "name" in proof["row"]:
                check(norm(proof["row"]["name"]))
    except (KeyError, TypeError, AttributeError, IndexError, OverflowError) as exc:
        raise ValueError("invalid public response") from exc


def _deadline(path):
    if not path.exists():
        return 0
    raw = path.read_bytes()
    if not raw:  # Older clients only touched the file at request time.
        return path.stat().st_mtime + 2
    state = decode(raw)
    check(isinstance(state, dict) and set(state) == {"next_allowed_at"})
    deadline = state["next_allowed_at"]
    check(type(deadline) in (int, float) and math.isfinite(deadline) and deadline >= 0)
    return deadline


def fetch(seeds, root, *, transport=None, sleep=time.sleep, clock=None):
    approved = inventory(seeds)
    for seed in approved.values():
        url(seed)
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    # One writer across CLI invocations sharing this public cache.
    with (root / ".fetch.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        _refresh(root, seeds, approved, transport, sleep, clock or time.time)


def _refresh(root, seeds, approved, transport, sleep, clock):
    pointer = root / "manifest.json"
    old = decode(pointer.read_bytes())["objects"] if pointer.exists() else {}
    generation = digest([sorted(approved), old])
    cursor = root / (".cursor-" + generation)
    cursor.mkdir(exist_ok=True)
    objects = {}
    with httpx.Client(
        transport=transport, trust_env=False, follow_redirects=False, timeout=20
    ) as client:
        for key, seed in approved.items():
            checkpoint = cursor / key
            if checkpoint.exists():
                page = decode(checkpoint.read_bytes())
                _validate_response(seed, read_page(root, page))
                objects[key] = page
                continue
            source = seed["source"]
            last = root / (".last-" + source)
            headers = {"User-Agent": "Navidrome-KB/1.0", "Accept": "application/json"}
            token = (
                os.environ.get("M5_" + source.upper() + "_TOKEN")
                if source in ("tmdb", "bangumi")
                else None
            )
            if token:
                headers["Authorization"] = "Bearer " + token
            previous = old.get(key)
            if previous and previous["etag"]:
                check(re.fullmatch(r'(?:W/)?"[a-zA-Z0-9._-]{1,128}"', previous["etag"]))
                headers["If-None-Match"] = previous["etag"]
            deadline = _deadline(last)
            if (remaining := deadline - clock()) > 0:
                sleep(remaining)
            for attempt in range(4):
                deadline = clock() + 2
                publish(last, canonical({"next_allowed_at": deadline}))
                # Explicit request avoids forwarding cookies from earlier responses.
                response = client.send(httpx.Request("GET", url(seed), headers=headers))
                if response.status_code == 304 and previous:
                    _validate_response(seed, read_page(root, previous))
                    objects[key] = previous
                    break
                if response.status_code == 200:
                    raw = response.content
                    etag = response.headers.get("etag")
                    if token:
                        check(token.encode() not in raw and token not in (etag or ""))
                    if etag and not re.fullmatch(r'(?:W/)?"[a-zA-Z0-9._-]{1,128}"', etag):
                        etag = None
                    _validate_response(seed, decode(raw))
                    objects[key] = store_page(root, raw, etag, int(clock()))
                    break
                if response.status_code != 429 and not 500 <= response.status_code < 600:
                    raise ValueError("public request failed")
                now = clock()
                delay = max(
                    deadline - now,
                    retry_delay(response.headers.get("Retry-After"), now),
                    2**attempt + random.random(),
                )
                publish(last, canonical({"next_allowed_at": now + delay}))
                if attempt == 3:
                    raise ValueError("public request failed")
                sleep(delay)
            publish(checkpoint, canonical(objects[key]))
    publish(
        pointer,
        canonical({"seeds": seeds, "objects": objects, "inventory": digest(sorted(approved))}),
    )
    for key in approved:
        (cursor / key).unlink()
    cursor.rmdir()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("seeds", type=Path)
    parser.add_argument("cache", type=Path)
    args = parser.parse_args()
    try:
        fetch(decode(args.seeds.read_bytes()), args.cache)
    except (ValueError, OSError, KeyError, TypeError, AttributeError, httpx.HTTPError):
        sys.exit("public refresh failed")
