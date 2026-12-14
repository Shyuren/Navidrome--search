import pytest

from app.m5_kb.build import build, open_kb
from app.m5_kb.sources.cache import canonical, digest, inventory, store_page

RID = "mb:recording:00000000-0000-4000-8000-000000000001"
PID = "vgmdb:artist:1"
WID = "bangumi:subject:2"
FACTS = [
    {"kind": "work", "id": WID, "name": "作品", "media": "anime"},
    {"kind": "person", "id": PID, "name": "作者"},
    {"kind": "recording", "id": RID, "name": "Star", "duration": 180000, "year": 2020},
    {"kind": "performer", "rid": RID, "pid": PID},
    {
        "kind": "track",
        "release": "vgmdb:album:2",
        "rid": RID,
        "catalog": "V-1",
        "album": "Stars OST",
        "disc": 1,
        "track": 1,
    },
    {"kind": "edge", "rid": RID, "wid": WID, "relation": "op"},
    {"kind": "credit", "rid": RID, "pid": PID, "role": "composer"},
    {"kind": "alias", "id": WID, "name": "Series", "locale": "en", "verified": True},
]
PIN = {
    "selector": RID,
    "target": WID,
    "version": "studio",
    "action": "pin",
    "relation": "op",
    "reason": "review",
    "citation": "vgmdb:album:2",
}


def cache(path, rows=FACTS, reverse=False):
    seeds = [
        {
            "source": "bangumi",
            "route": "dump",
            "id": "1",
            "revision": "1",
            "locale": "zh",
            "page": i,
            "pages": 2,
            "license": "synthetic",
            "fields": [
                "work",
                "person",
                "recording",
                "alias",
                "link",
                "edge",
                "credit",
                "track",
                "performer",
            ],
        }
        for i in (1, 2)
    ]
    if reverse:
        seeds.reverse()
    keys = inventory(seeds)
    objects = {
        k: store_page(path, canonical({"facts": rows[i::2]}), fetched=100 if reverse else 0)
        for i, k in enumerate(keys)
    }
    manifest = {"seeds": seeds, "inventory": digest(sorted(keys)), "objects": objects}
    (path / "manifest.json").write_bytes(canonical(manifest))
    return manifest


@pytest.fixture
def snapshot(tmp_path):
    connections = []

    def create(rows=FACTS, rules=None):
        cache(tmp_path, rows)
        path = tmp_path / "rules.yaml"
        path.write_bytes(canonical({"rules": rules or []}))
        build(tmp_path, tmp_path, path)
        db = open_kb(tmp_path)
        connections.append(db)
        return db

    yield create
    for db in connections:
        db.close()
