"""公开数据抓取种子的冻结清单与内容寻址本地缓存（严禁混入任何私有曲库输入）。

每页原始响应按 SHA-256 存盘并用 NFC 规范 JSON 校验重复键与 NaN，确保 build 阶段
只读到经 manifest.json 锁定、未被篡改的公开页面。
"""

import json
import os
import re
import tempfile
import time
from hashlib import sha256
from pathlib import Path
from unicodedata import normalize

import httpx

PARSER = "1"
DUMP_ONLY = {"anisongdb", "wikidata"}
ROUTES = {
    "bangumi": ("api.bgm.tv", {"subject": "/v0/subjects/", "persons": "/v0/subjects/{id}/persons"}),
    "vgmdb": ("vgmdb.info", {"album": "/album/"}),
    "tmdb": ("api.themoviedb.org", {"movie": "/3/movie/", "tv": "/3/tv/", "person": "/3/person/"}),
    "mb": (
        "musicbrainz.org",
        {"recording": "/ws/2/recording/", "release": "/ws/2/release/", "work": "/ws/2/work/"},
    ),
}
UUID = r"[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}"


def check(ok):
    if not ok:
        raise ValueError("invalid public data")


def unique(pairs):
    data = dict(pairs)
    check(len(data) == len(pairs))
    return data


def decode(raw):
    return json.loads(
        normalize("NFC", raw.decode("utf8")),
        object_pairs_hook=unique,
        parse_constant=lambda _: check(False),
    )


def canonical(data):
    return normalize(
        "NFC",
        json.dumps(
            data, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        ),
    ).encode()


def digest(data):
    return sha256(canonical(data)).hexdigest()


def sync(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        tmp.write(data)
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, path)
    sync(path.parent)


def seed_key(seed):
    check(
        set(seed)
        == {"source", "route", "id", "revision", "locale", "page", "pages", "license", "fields"}
    )
    source = seed["source"]
    if source in DUMP_ONLY:
        check(seed["route"] == "dump")
    else:
        check(source in ROUTES and seed["route"] in (*ROUTES[source][1], "dump"))
    check(re.fullmatch(UUID if source == "mb" else "[1-9][0-9]{0,11}", seed["id"]))
    check(re.fullmatch("[a-z]{2,3}(-[A-Z]{2})?", seed["locale"]))
    for field in ("license", "revision"):
        check(re.fullmatch("[A-Za-z0-9_.-]{1,64}", seed[field]))
    check(
        seed["license"] in {"approved", "CC0", "CC-BY", "CC-BY-SA", "synthetic"}
        or (source == "anisongdb" and seed["license"] == "unspecified")
    )
    check(
        type(seed["fields"]) is list
        and seed["fields"]
        and all(re.fullmatch("[a-zA-Z0-9_.-]+", f) for f in seed["fields"])
    )
    check(
        type(seed["page"]) is type(seed["pages"]) is int
        and 1 <= seed["page"] <= seed["pages"] <= 100000
    )
    check(seed["route"] == "dump" or seed["pages"] == 1)
    return digest(seed)


def inventory(seeds):
    check(type(seeds) is list and seeds)
    keys = {seed_key(s): s for s in seeds}
    check(len(keys) == len(seeds))
    groups = {}
    for s in seeds:
        key = tuple(s[k] for k in ("source", "route", "id", "revision", "locale"))
        count, pages = groups.setdefault(key, (s["pages"], set()))
        check(count == s["pages"] and s["page"] not in pages)
        pages.add(s["page"])
    check(all(len(pages) == n for n, pages in groups.values()))
    return keys


def store_page(root, raw, etag=None, fetched=0):
    root = Path(root)
    root.mkdir(exist_ok=True, parents=True)
    key = sha256(raw).hexdigest()
    publish(root / key, raw)
    return {"sha256": key, "etag": etag, "fetched": fetched, "parser": PARSER}


def read_page(root, page):
    check(set(page) == {"sha256", "parser", "etag", "fetched"} and page["parser"] == PARSER)
    key = page["sha256"]
    check(re.fullmatch("[0-9a-f]{64}", key))
    path = Path(root) / key
    check(not path.is_symlink())
    raw = path.read_bytes()
    check(sha256(raw).hexdigest() == key)
    return decode(raw)


def pages(root):
    root = Path(root)
    manifest = decode((root / "manifest.json").read_bytes())
    check(set(manifest) == {"seeds", "objects", "inventory"})
    seeds = inventory(manifest["seeds"])
    check(
        digest(sorted(seeds)) == manifest["inventory"]
        and seeds.keys() == manifest["objects"].keys()
    )
    for key, seed in seeds.items():
        yield seed, read_page(root, manifest["objects"][key])


class PublicRequests:
    """One immutable response per request. Without a client, only replay cached pages."""

    def __init__(self, root, client=None, *, sleep=time.sleep):
        self.root = Path(root)
        self.client = client
        self.sleep = sleep

    def get_json(self, url, validate, *, params=None, payload=None):
        key = digest([url, params, payload])
        path = self.root / (key + ".json")
        if path.exists():
            record = decode(path.read_bytes())
            data = record["data"]
            check(record["digest"] == digest([key, data]))
            validate(data)
            return data
        if self.client is None:
            raise FileNotFoundError(f"incomplete fetch: {path}")
        self.root.mkdir(parents=True, exist_ok=True)
        for attempt in range(5):
            self.sleep(1.0)
            try:
                response = self.client.request(
                    "GET" if payload is None else "POST",
                    url,
                    params=params,
                    json=payload,
                    timeout=70.0,
                )
                response.raise_for_status()
                data = decode(response.content)
                validate(data)
            except (httpx.TransportError, httpx.HTTPStatusError, ValueError) as exc:
                if attempt == 4:
                    raise
                delay = 2 ** (attempt + 1)
                if isinstance(exc, httpx.HTTPStatusError):
                    if exc.response.status_code not in (408, 429, 500, 502, 503, 504):
                        raise
                    retry = exc.response.headers.get("Retry-After", "")
                    if retry.isdecimal():
                        delay = max(delay, int(retry))
                self.sleep(delay)
            else:
                publish(path, canonical({"digest": digest([key, data]), "data": data}))
                return data
