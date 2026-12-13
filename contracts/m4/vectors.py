"""Regenerate golden.json and hashes.json with the standard library."""

import json
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).parent


def compact(x):
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"))


cases = []


def add(k, obj, valid=True):
    cases.append([k, compact(obj), valid])


def bad(k, obj, **changes):
    for field, value in changes.items():
        add(k, {**obj, field: value}, False)


h = "ab" * 32
r = {"v": 1, "rid": h[:32]}
p = dict(**r, budget_ms=100)
g = {"gen": "g"}
l = {"lease": "l"}
t = {"tx": "g"}
s = dict(**g, rev=2, seq=3)
key = {"kind": "song", "id": "s"}
artist = {"kind": "artist", "id": "a"}
edge = {"to": artist, "role": "primary", "relation": "a"}
doc = {
    "key": key,
    "library": "1",
    "instance": "s",
    "name": '夜"曲\\🎧',
    "aliases": ["夜曲"],
    "genres": ["流行"],
    "year": 2005,
    "duration_ms": 230000,
    "version": "studio",
    "mbid": None,
    "isrc": None,
    "edges": [edge],
}
ev = {
    "lane": "combination",
    "start": 0,
    "end": 2,
    "role": "main",
    "relation": "a",
    "related": artist,
    "confidence": 3,
}
hit = {"key": key, "library": "1", "score": -1, "mask": 2, "evidence": [ev]}
accepted = {"hit": 0, "proof": [0], "primary_complete": True}
pair = {"kept": 0, "dropped": 1}
f = {"ids": [], "year_min": None, "year_max": None, "genres": []}
event = {"seq": 4, "key": key, "op": "put", "doc": [doc]}
delete = {"seq": 5, "key": key, "op": "delete", "doc": None}
for k, v in zip(
    ["Key", "Edge", "Doc", "Evidence", "Hit", "Accepted", "Pair", "Filter", "Event"],
    [key, edge, doc, ev, hit, accepted, pair, f, event],
    strict=True,
):
    add(k, v)
rows = [[doc], [dict(doc, name="第二首", key=dict(key, id="2"), instance="2")]]
payloads = list(map(compact, rows))
hashes = [sha256(x.encode()).digest() for x in payloads]
digest = sha256(b"".join(hashes)).hexdigest()
(HERE / "hashes.json").write_text(compact([payloads, [x.hex() for x in hashes], digest]) + "\n")
search = dict(
    **p, **l, **g, min_seq=0, libraries=["1"], kinds=["song"], q="歌手", filters=f, limit=300
)
batch = dict(**p, **t, part=0, sha256=hashes[0].hex(), rows=rows[0])
delta = dict(**p, **g, rev=2, **{"from": 4}, events=[event, delete])
publish = dict(**p, **t, parent=None, through=5, counts=[2, 0, 0], digest=digest)
ready = {"v": 1, "ready": True, "gen": "g", "seq": 3, "lag_ms": 0, "schema": h, "reason": "ok"}
add("Ready", ready)
add("Ready", dict(ready, ready=False, gen=None, reason="unready"))
cases.append(["Metrics", "nd_ready 1\n", True])
for k, a, b in [
    ("Acquire", g, dict(**l, **s, ttl_ms=2000)),
    ("Search", search, dict(**s, hits=[hit], cut=["soft"])),
    ("Rank", dict(**l, accepted=[accepted]), {"order": [0], "folded": []}),
    ("Check", dict(**l, rev=2, refs=[key]), {"valid": True, "epoch": 0}),
    ("Release", l, {"released": True}),
    ("Begin", dict(**g, parent=None, base_seq=0, schema=h, owner=h), t),
    ("Batch", batch, {"next_part": 1}),
    ("Delta", delta, {"applied": 5, "visible": 5}),
    ("Publish", publish, dict(**g, visible=5)),
    ("Status", t, {"next_part": 2, "digest": digest, "state": "published"}),
    ("Abort", t, {"aborted": True}),
]:
    for kind, obj in [(k, {**p, **a}), (k + "Reply", {**r, **b})]:
        add(kind, obj)
        bad(kind, obj, unexpected=None)
for code in [
    "invalid",
    "denied",
    "stale",
    "conflict",
    "size",
    "schema",
    "busy",
    "unready",
    "corrupt",
    "deadline",
]:
    add("Failure", {"v": 1, "rid": None, "error": code})
for field, values in {
    "v": [0, 2, True, 1.0],
    "rid": ["A" * 32, "a" * 31, None],
    "budget_ms": [-1, 2**63, 2**64, False, 1.0],
    "libraries": [[], None, ["*"], ["a", "a"], ["b", "a"], list(map(str, range(257)))],
    "kinds": [[], ["song", "song"], ["bad"]],
    "limit": [0, 301, 1.5],
    "q": [
        "",
        "a" * 257,
        "🎧" * 257,
        "\n",
        "\x85",
        "Bearer secret",
        "Basic YTpi",
        "p=enc:abcd",
        "?u=x&t=y",
        "password: xyz",
        "Cookie: foo",
        "api_key=abc",
    ],
    "gen": ["", "é" * 129, "x\0", "\x7f", "A" * 32768],
}.items():
    for val in values:
        bad("Search", search, **{field: val})
for field in ["libraries", "q", "filters"]:
    add("Search", {k: v for k, v in search.items() if k != field}, False)
for field in ["user", "password", "ip", "token", "cookie", "authorization", "favorite", "history"]:
    bad("Search", search, **{field: "secret"})
for val in [1, 300]:
    add(
        "Search",
        dict(
            search,
            limit=val,
            q="🎧" * 256,
            gen="é" * 128,
            libraries=[f"{i:03}" for i in range(256)],
            budget_ms=2**63 - 1,
        ),
    )
bad("Filter", f, year_min=-1)
bad("Search", search, filters=dict(f, year_min=2, year_max=1))
bad("Key", key, kind="track")
bad("Edge", edge, role="main")
bad(
    "Doc",
    doc,
    name="界" * 1366,
    aliases=["a"] * 65,
    genres=["a"] * 65,
    edges=[edge] * 513,
    version="other",
    private=True,
)
bad("Evidence", ev, confidence=4, role="admin", lane="other", end=0, related=None)
bad("Hit", hit, score=2**31, mask=32, text="hidden")
bad("Accepted", accepted, proof=[-1], primary_complete=1)
bad("Pair", pair, dropped=0)
bad("Event", event, doc=[dict(doc, key=artist)], op="delete")
for docs in [None, []]:
    bad("Event", event, doc=docs)
bad("Batch", batch, rows=[], sha256=h)
bad("Delta", delta, events=[], rev=1.0)
bad("Delta", delta, events=[event, dict(delete, seq=6)])
bad("Publish", publish, counts=[1, 2], digest="A" * 64)
bad("Ready", ready, ready=False, reason="bad", schema=h[:-1])
bad("Failure", dict(**r, error="busy"), error="unknown")
for k, obj, frag in [
    ("Search", search, '"v":1'),
    ("Search", search, '"ids":[]'),
    ("Batch", batch, '"kind":"artist"'),
]:
    cases.append([k, compact(obj).replace(frag, frag + "," + frag), False])
cases.append(["Search", '{"v":1,"\\u0076":1,' + compact(search)[7:], False])
cases.append(["Key", '["song","s"]', False])
cases.append(["Key", '{"kind":"song","id":"x"}{}', False])
cases.append(["Doc", compact(doc).replace('"mbid":null,', ""), False])
for n in [2048, 2049]:
    data = [doc] * n
    add(
        "Batch",
        dict(batch, rows=data, sha256=sha256(compact(data).encode()).hexdigest()),
        n == 2048,
    )
for n in [512, 513]:
    add("Delta", dict(delta, events=[dict(delete, seq=i + 4) for i in range(n)]), n == 512)
cases.extend(
    [
        ["Metrics", 'nd_calls{method="search",lane="literal",kind="song",outcome="ok"} 42\n', True],
        ["Metrics", 'nd_calls{rid="private"} 1\n', False],
        ["Metrics", 'nd_calls{kind="song",kind="album"} 1\n', False],
        ["Metrics", 'nd_calls{method="private"} 1\n', False],
    ]
)

# Append only. Keep the original two-part digest and all legacy cases intact.
work = {
    "work_id": "w",
    "title": "作品",
    "aliases": ["別名"],
    "media_type": "anime",
    "relation": "op",
    "source": "kb",
    "confidence": 1000,
}
credit = {"role": "composer", "name": "作曲", "aliases": ["C"]}
embedding = {"model_id": "m", "dim": 4096, "quant": "int8", "vector_id": "v"}
extended = dict(doc, works=[work], credits=[credit], embedding_ref=embedding)
add("Doc", extended)
add("Delta", dict(delta, events=[dict(event, doc=[extended]), delete]))
mixed = [doc, extended]
extended_batch = dict(batch, rows=mixed, sha256=sha256(compact(mixed).encode()).hexdigest())
add("Batch", extended_batch)
bad("Batch", extended_batch, sha256=batch["sha256"])
for field, item, changes in [
    (
        "works",
        work,
        {
            "media_type": "music",
            "relation": "intro",
            "source": "user",
            "confidence": 1001,
            "title": "",
            "aliases": ["x"] * 17,
            "work_id": "token=x",
        },
    ),
    ("credits", credit, {"role": "singer", "name": "Bearer fake", "aliases": ["x"] * 9}),
    (
        "embedding_ref",
        embedding,
        {"quant": "float", "dim": 0, "model_id": "", "vector_id": "auth=x"},
    ),
]:

    def wrap(value, field=field):
        return dict(doc, **{field: value if field == "embedding_ref" else [value]})

    for key_name in item:
        add("Doc", wrap({k: v for k, v in item.items() if k != key_name}), False)
    for key_name, value in dict(changes, unknown=True).items():
        add("Doc", wrap(dict(item, **{key_name: value})), False)
    fragment = compact(item)[1:].split(",")[0]
    cases.append(["Doc", compact(wrap(item)).replace(fragment, fragment + "," + fragment), False])
    add("Doc", wrap(list(item.values())), False)
bad("Doc", doc, works=[work] * 33, credits=[credit] * 33, embedding_ref=dict(embedding, dim=4097))
bad("Doc", doc, works=None, credits=None, embedding_ref=dict(embedding, dim=True))
for value in ["", "界" * 257, "a\x80", "password=x"]:
    for field in ["title", "aliases"]:
        bad("Doc", doc, works=[dict(work, **{field: [value] if field == "aliases" else value})])
    for field in ["name", "aliases"]:
        bad("Doc", doc, credits=[dict(credit, **{field: [value] if field == "aliases" else value})])
for value in [-1, True, 0.5]:
    bad("Doc", doc, works=[dict(work, confidence=value)])
add(
    "Doc",
    dict(
        doc,
        works=[dict(work, title="界" * 256, aliases=["a"] * 16, confidence=0)] * 32,
        credits=[dict(credit, aliases=["a"] * 8)] * 32,
    ),
)
for quant in ["bin", "f16"]:
    add("Doc", dict(doc, embedding_ref=dict(embedding, dim=1, quant=quant)))
for mode in ["auto", "hybrid"]:
    add("Search", dict(search, semantic_mode=mode))
for mode in [None, "on", "token=x"]:
    bad("Search", search, semantic_mode=mode)
add("Ready", dict(ready, kb_version="v2", embedding_model="model"))
for value in [123, "secret=x", "a\n"]:
    bad("Ready", ready, kb_version=value, embedding_model=value)
lanes = []
for mask, lane in [(32, "work_kb"), (64, "semantic")]:
    evidence = dict(ev, lane=lane)
    lanes.append(evidence)
    add("Evidence", evidence)
    add("Hit", dict(hit, mask=mask, evidence=[evidence]))
    bad("Hit", hit, evidence=[evidence])
add("SearchReply", dict(**r, **s, hits=[dict(hit, mask=127, evidence=[ev, *lanes])], cut=[]))
bad("Hit", hit, mask=128)
(HERE / "golden.json").write_text("[\n" + ",\n".join(map(compact, cases)) + "\n]\n")
