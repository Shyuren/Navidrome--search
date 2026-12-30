"""从冻结的本地公开缓存离线构建并发布不可变作品知识库快照（work_kb.db）。

构建全程挂上 sys.addaudithook 禁止任何网络 socket 或子进程执行（100% 离线可复现）；
按确定性逻辑内容哈希生成 kb_version，置 0444 只读并以内容寻址目录 + 原子替换 CURRENT 发布。
"""

import os
import re
import sqlite3
import sys
import tempfile
from collections import defaultdict
from contextlib import closing, contextmanager
from hashlib import file_digest, sha256
from pathlib import Path

from app.m4_edge.wire import DEFS, validate

from .normalize import dictionary_digest, keys, norm
from .recording import compact_readings
from .schema import PUBLIC, immutable
from .sources import adapt
from .sources.cache import canonical, check, decode, digest, pages, publish, sync

RULES = "1"
ROLES = ("composer", "lyricist", "arranger", "conductor", "other")
RELATIONS = ("op", "ed", "theme", "insert", "ost", "other")
TABLES = [
    "meta",
    "entity",
    "identity",
    "work",
    "person",
    "recording",
    "alias",
    "release_track",
    "performer",
    "proof",
    "credit",
    "work_recording",
    "evidence",
    "participation",
    "override_rule",
]
_active = 0


def _audit(event, args):
    # offline() 上下文激活期间，任何网络 socket 或外部进程调用都会被审计钩子当场拦死
    if _active and (
        event.startswith("socket.")
        or event in ("subprocess.Popen", "os.system", "os.posix_spawn", "os.exec")
    ):
        raise PermissionError("offline build")


sys.addaudithook(_audit)


@contextmanager
def offline():
    global _active
    _active += 1
    try:
        yield
    finally:
        _active -= 1


def public(value):
    validate(value, DEFS["Id"])
    check(
        re.fullmatch(r"(?:mb|bangumi|vgmdb|tmdb):[a-z0-9_-]+(?::[A-Za-z0-9_.-]+)+", value)
        or re.fullmatch(r"anisongdb:(?:anime|artist|recording):[1-9][0-9]{0,11}", value)
    )
    return value


def response_fields(seed, raw):
    """在适配器丢弃空可选字段之前，先对原始公开接口 JSON 做字段类型校验。"""
    source, route = seed["source"], seed["route"]
    if route == "dump":
        return

    def text(value, empty=False, nullable=False):
        check((value is None and nullable) or
              (type(value) is str and (empty or bool(value.strip()))))

    def fields(obj, names, empty=False, nullable=False):
        check(type(obj) is dict)
        for key in names:
            if key in obj:
                text(obj[key], empty, nullable)

    def items(obj, key):
        check(type(obj) is dict)
        value = obj.get(key, [])
        check(type(value) is list)
        return value

    def integer(value, low=1, high=2**63 - 1, nullable=False):
        check((value is None and nullable) or
              (type(value) is int and low <= value <= high))

    def mb_object(obj):
        fields(obj, ("id", "title", "name"))
        fields(obj, ("first-release-date", "date"), True, True)
        if "length" in obj:
            integer(obj["length"], 0, 86400000, True)
        if "position" in obj:
            integer(obj["position"])
        for key in ("artist-credit", "relations", "media", "tracks", "releases", "label-info"):
            for child in items(obj, key):
                check(type(child) is dict)
                if key == "relations":
                    text(child["type"])
                mb_object(child)
        for key in ("artist", "recording", "work"):
            if key in obj:
                mb_object(obj[key])
        fields(obj, ("catalog-number", "joinphrase"), True, True)

    check(type(raw) is (list if route == "persons" else dict))
    if source == "mb":
        mb_object(raw)
    elif source == "tmdb":
        fields(raw, ("original_title", "original_name", "original_language"))
        fields(raw, ("title", "name", "release_date", "first_air_date"), True, True)
        if "also_known_as" in raw:
            aliases = raw["also_known_as"]
            check(type(aliases) is list)
            for alias in aliases:
                text(alias)
        for container, key in (("translations", "translations"), ("credits", "crew")):
            obj = raw.get(container, {})
            check(type(obj) is dict)
            for child in items(obj, key):
                check(type(child) is dict)
                if container == "translations":
                    fields(child, ("iso_639_1",))
                    fields(child["data"], ("title", "name"), True, True)
                else:
                    integer(child["id"])
                    fields(child, ("name", "job"))
    elif source == "bangumi":
        if route == "persons":
            for child in raw:
                fields(child, ("name", "relation"))
                integer(child["id"])
        else:
            fields(raw, ("name",))
            fields(raw, ("name_cn",), True)
            integer(raw["type"])
            for entry in items(raw, "infobox"):
                fields(entry, ("key",))
                if entry["key"] == "别名":
                    check(type(entry["value"]) is list)
                    for alias in entry["value"]:
                        fields(alias, ("v",))
    elif source == "vgmdb":
        fields(raw, ("name",))
        fields(raw, ("catalog",), True, True)
        for disc in items(raw, "discs"):
            for track in items(disc, "tracks"):
                check(type(track) is dict)
                names = track["names"]
                check(type(names) is dict and names)
                for locale, value in names.items():
                    text(locale)
                    text(value)
                fields(track, ("track_length",), True, True)
                for key in ("composers", "lyricists", "arrangers", "performers"):
                    for artist in items(track, key):
                        fields(artist, ("name", "link"))


def validated_facts(seed, raw):
    try:
        response_fields(seed, raw)
        yield from _validated_facts(seed, raw)
    except (KeyError, TypeError, AttributeError, IndexError, OverflowError) as exc:
        raise ValueError("invalid public response") from exc


def _validated_facts(seed, raw):
    found = False
    for proof in adapt(seed, raw):
        found = True
        for k, v in proof["row"].items():
            if k in ("id", "rid", "wid", "pid", "other", "parent", "release"):
                public(v)
            elif k in ("verified", "weak"):
                check(type(v) is bool)
            elif k in ("duration", "year", "disc", "track"):
                upper = 86400000 if k == "duration" else 9999 if k == "year" else 2**63 - 1
                lower = 0 if k == "duration" else 1
                check((v is None and k in ("duration", "year")) or
                      (type(v) is int and lower <= v <= upper))
            elif k != "catalog" or v != "":
                validate(v, DEFS["Query"])
                check(v.strip())
        check(re.fullmatch("[A-Za-z]{2,3}(-[a-zA-Z]+)*", proof["locale"]))
        yield proof
    check(found)


def read_facts(cache, db):
    for seed, raw in pages(cache):
        for proof in validated_facts(seed, raw):
            _save_proof(db, proof)


def _save_proof(db, proof):
    db.execute(
        "INSERT OR IGNORE INTO proof VALUES(?,?,?,?,?,?,?,?,?)",
        (digest(proof), proof["source"], proof["public_id"], proof["revision"],
         proof["field"], proof["digest"], proof["license"], proof["origin"],
         canonical(proof).decode()),
    )


def foreign_groups(path):
    raw = path if isinstance(path, bytes) else Path(path).read_bytes()
    artists = decode(raw)["artists"]
    check(isinstance(artists, dict))
    for trigger, names in artists.items():
        check(isinstance(names, list))
        for name in [trigger, *names]:
            validate(name, DEFS["Query"])
            check(norm(name))
        yield [trigger, *names]


def person_alias_key(value):
    return norm(value).replace(" ", "")


def _foreign_people(db, path):
    # Resolve both dictionary orientations against the original snapshot only.
    owners, occupied = defaultdict(set), defaultdict(set)
    for pid, key, form, priority in db.execute(
        "SELECT entity_id,norm,form,priority FROM alias WHERE kind='person'"
    ):
        occupied[person_alias_key(key)].add(pid)
        if form in ("norm", "hans", "hant") and priority <= 1:
            owners[key].add(pid)
    pending = []
    for group in foreign_groups(path):
        for raw in group:
            if not re.search("[一-鿿]", raw) or re.search("[ぁ-ヿ]", raw):
                continue
            ids = {pid for name in group if name != raw for pid in owners.get(norm(name), ())}
            if not ids:
                continue
            forms = keys(raw, "zh")
            for key in forms.values():
                occupied[person_alias_key(key)].update(ids)
            if len(ids) == 1:
                pending.append((next(iter(ids)), raw, forms, digest(group)))
    for pid, raw, forms, revision in pending:
        if any(occupied[person_alias_key(key)] != {pid} for key in forms.values()):
            continue
        row = dict(kind="alias", id=public(pid), name=raw, locale="zh", verified=True)
        _save_proof(db, dict(source="foreign_aliases", public_id="foreign_aliases:artists:" + revision,
                             revision=revision, field="artists", digest=digest(row),
                             license="unspecified", origin="foreign_aliases", locale="zh", row=row))
        db.executemany(
            "INSERT INTO alias VALUES('person',?,'zh',?,?,?,0,1) "
            "ON CONFLICT DO UPDATE SET priority=min(priority,1)",
            ((pid, raw, key, form) for form, key in forms.items()),
        )


def facts(db):
    for proof_id, raw in db.execute("SELECT proof_id,fact FROM proof ORDER BY proof_id"):
        proof = decode(raw.encode())
        yield proof_id, proof["row"], proof["locale"]


def entities(db):
    # 仅允许显式 link 交叉链接做并查集合并同一实体，绝不靠同名标题或共同参演盲目合并
    parent = {}

    def resolve(key):
        while key in parent:
            key = parent[key]
        return key

    known = set()
    for _, r, _ in facts(db):
        if r["kind"] == "link":
            a, b = sorted((resolve(r["id"]), resolve(r["other"])))
            if a != b:
                parent[b] = a
        if r["kind"] in ("work", "person", "recording"):
            known.add(r["id"])
    grouped = defaultdict(list)
    for _, r, locale in facts(db):
        if r["kind"] == "link":
            check({r["id"], r["other"]} <= known)
        if r["kind"] in ("work", "person", "recording", "alias"):
            check(r["id"] in known)
            grouped[resolve(r["id"])].append((r, locale))
    for uid, rows in grouped.items():
        definitions = [r for r, _ in rows if r["kind"] != "alias"]

        def one(field, default=None, definitions=definitions):
            values = {r[field] for r in definitions if r.get(field) is not None}
            check(len(values) <= 1)
            return next(iter(values), default)

        kind = one("kind")
        name = min((r["id"], r["name"]) for r in definitions)[1]
        check(norm(name))
        db.execute("INSERT INTO entity VALUES(?,?)", (uid, kind))
        if kind == "work":
            check(one("media") in ("anime", "game", "tv", "movie", "other"))
            check(len({r.get("edition") for r in definitions}) == 1)
            ancestor = one("parent")
            ancestor = resolve(ancestor) if ancestor else None
            check(ancestor != uid)
            db.execute(
                "INSERT INTO work VALUES(?,?,?,?,?)",
                (uid, name, one("media"), one("year"), ancestor),
            )
        elif kind == "person":
            db.execute("INSERT INTO person VALUES(?,?)", (uid, name))
        else:
            db.execute(
                "INSERT INTO recording VALUES(?,?,?,?,?,?)",
                (uid, name, norm(name), one("duration"), one("year"), one("version", "studio")),
            )
        for r, locale in rows:
            rank = 0 if r["kind"] != "alias" else (1 if r.get("verified") else 2)
            forms = keys(r["name"], locale)
            if kind == "recording" and rank <= 1:
                # Private lookup only. The Rust dictionary exports work/person aliases.
                for compact in sorted(compact_readings(r["name"])):
                    db.execute(
                        "INSERT OR IGNORE INTO alias VALUES(?,?,?,?,?,'compact',0,?)",
                        (kind, uid, locale, compact, compact, rank),
                    )
            for form, key in forms.items():
                check(key)
                db.execute(
                    "INSERT INTO alias VALUES(?,?,?,?,?,?,0,?) ON CONFLICT DO UPDATE SET priority=min(priority,excluded.priority)",
                    (kind, uid, locale, r["name"], key, form, rank),
                )
    db.executemany("INSERT INTO identity VALUES(?,?)", ((k, resolve(k)) for k in known))
    db.execute("""UPDATE alias SET ambiguous=1 WHERE (form,norm,kind) IN
                   (SELECT form,norm,kind FROM alias GROUP BY form,norm,kind HAVING count(DISTINCT entity_id)>1)""")
    # 同一人名的原名、简体或繁体只要撞到另一个人物实体，即标为 ambiguous=1，禁止弱名直接绑录音
    db.execute("""UPDATE alias SET ambiguous=1
                  WHERE kind='person' AND form IN ('norm','hans','hant') AND norm IN (
                      SELECT norm FROM alias
                      WHERE kind='person' AND form IN ('norm','hans','hant')
                      GROUP BY norm HAVING count(DISTINCT entity_id)>1
                  )""")
    return resolve


def relations(db, resolve):
    for proof, row, _ in facts(db):
        r = {k: resolve(v) if k in ("rid", "wid", "pid") else v for k, v in row.items()}
        kind = r["kind"]
        if kind == "performer":
            identity = r.get("identity", "artist")
            check(identity in ("artist", "verified_character"))
            db.execute(
                "INSERT OR IGNORE INTO performer VALUES(?,?,?)", (r["rid"], r["pid"], identity)
            )
        elif kind == "participation":
            db.execute(
                "INSERT INTO participation VALUES(?,?,?,?)", (r["wid"], r["pid"], r["role"], proof)
            )
        elif kind == "track":
            values = (
                r["release"],
                norm(r.get("catalog", "")),
                r["disc"],
                r["track"],
                r["rid"],
                norm(r["album"]),
            )
            db.execute("INSERT OR IGNORE INTO release_track VALUES(?,?,?,?,?,?)", values)
            check(
                db.execute(
                    "SELECT 1 FROM release_track WHERE (release_id,catalog_no,disc,track_no,rid,album_norm)=(?,?,?,?,?,?)",
                    values,
                ).fetchone()
            )
        elif kind in ("edge", "credit"):
            target, relation = (
                (r["wid"], r["relation"]) if kind == "edge" else (r["pid"], r["role"])
            )
            check(relation in (RELATIONS if kind == "edge" else ROLES))
            check(
                db.execute("SELECT kind FROM entity WHERE id=?", (target,)).fetchone()
                == ("work" if kind == "edge" else "person",)
            )
            db.execute("INSERT INTO evidence VALUES(?,?,?,?)", (r["rid"], target, relation, proof))
    for rid, target, rel, proof, n, kind in db.execute("""SELECT rid,target,relation,min(proof_id),
        count(DISTINCT CASE WHEN NOT coalesce(json_extract(fact,'$.row.weak'),0) THEN origin END),kind
        FROM evidence JOIN proof USING(proof_id) JOIN entity ON target=id GROUP BY rid,target,relation"""):
        confidence = (700, 950, 990)[min(n, 2)]
        if kind == "work":
            db.execute(
                "INSERT INTO work_recording VALUES(?,?,?,?,?)",
                (target, rid, rel, proof, confidence),
            )
        else:
            db.execute("INSERT INTO credit VALUES(?,?,?,?)", (rid, target, rel, confidence))


def _curated_data(path):
    data = decode(Path(path).read_bytes()) if path else {"rules": []}
    check(isinstance(data, dict) and {"rules"} <= data.keys() <= {"rules", "examples", "artists", "songs"}
          and all(type(v) is list for v in data.values()))
    for section, fields in (("artists", {"id", "names"}),
                            ("songs", {"rid", "wid", "pid", "name", "relation", "citation"})):
        for item in data.get(section, ()):
            check(isinstance(item, dict) and set(item) == fields)
            for key in fields & {"id", "rid", "pid", "wid", "citation"}:
                public(item[key])
    return data


def curated_facts(db, data):
    """Apply reviewed additions only to catalogs containing the named public IDs."""
    if not (data.get("artists") or data.get("songs")):
        return
    ids = {item[k] for item in data.get("songs", ()) for k in ("wid", "pid", "rid")}
    ids.update(item["id"] for item in data.get("artists", ()))
    known, performers, edges = {}, set(), set()
    for _, row, _ in facts(db):
        if row.get("id") in ids and row["kind"] in ("person", "work", "recording"):
            known[row["id"]] = row
        if row.get("rid") in ids:
            if row["kind"] == "performer":
                performers.add((row["rid"], row["pid"]))
            elif row["kind"] == "edge":
                edges.add((row["rid"], row["wid"], row["relation"]))

    def add(item, citation, row, locale="und"):
        _save_proof(db, dict(source="curated", public_id=citation, revision=digest(item),
                             field=row["kind"], digest=digest(row), license="unspecified",
                             origin="curated", locale=locale, row=row))

    for item in data.get("artists", ()):
        check(type(item["names"]) is list and item["names"])
        pid = item["id"]
        for name in item["names"]:
            validate(name, DEFS["Query"])
            check(norm(name))
            if pid in known:
                check(known[pid]["kind"] == "person")
                locale = "zh" if re.search("[一-鿿]", name) else "und"
                add(item, pid, dict(kind="alias", id=pid, name=name, verified=True), locale)
    for item in data.get("songs", ()):
        rid, wid, pid, citation = (item[k] for k in ("rid", "wid", "pid", "citation"))
        name, rel = item["name"], item["relation"]
        validate(name, DEFS["Query"])
        check(norm(name) and rel in RELATIONS and rid.startswith("anisongdb:recording:"))
        if pid not in known or wid not in known:
            continue
        check(known[pid]["kind"] == "person" and known[wid]["kind"] == "work")
        if rid in known:
            check(known[rid]["kind"] == "recording" and norm(known[rid]["name"]) == norm(name)
                  and (rid, pid) in performers)
        else:
            add(item, citation, dict(kind="recording", id=rid, name=name))
            add(item, citation, dict(kind="performer", rid=rid, pid=pid))
        if (rid, wid, rel) not in edges:
            add(item, citation, dict(kind="edge", rid=rid, wid=wid, relation=rel))


def overrides(db, path, resolve):
    data = path if isinstance(path, dict) else _curated_data(path)
    pins = {}
    for section in ("rules", "examples"):
        for rule in data.get(section, []):
            check(
                set(rule)
                == {"selector", "version", "target", "relation", "action", "reason", "citation"}
            )
            for v in rule.values():
                validate(v, DEFS["Query"])
                check(v.strip() and not re.search(r"[*?\[\]]", v))
            rid = resolve(public(rule["selector"]))
            target = resolve(public(rule["target"]))
            action, rel, version = rule["action"], rule["relation"], rule["version"]
            check(action in ("deny", "pin") and rel in ROLES + RELATIONS)
            check(re.fullmatch("[a-z0-9_-]+", version))
            public(rule["citation"])
            if section == "examples":
                continue
            check(
                db.execute(
                    "SELECT 1 FROM recording WHERE rid=? AND version=?", (rid, version)
                ).fetchone()
            )
            check(
                db.execute(
                    "SELECT 1 FROM evidence WHERE rid=? AND target=? AND relation=?",
                    (rid, target, rel),
                ).fetchone()
            )
            if (
                action == "pin"
                and rel in RELATIONS
                and db.execute("SELECT 1 FROM work WHERE wid=?", (target,)).fetchone()
            ):
                check(pins.setdefault((rid, target), rel) == rel)
            db.execute(
                "INSERT INTO override_rule VALUES(?,?,?,?,?,?,?,?)",
                (digest(rule), rid, action, target, rel, version, rule["reason"], rule["citation"]),
            )
    # Supplemental facts are already hashed into input_digest with their provenance.
    return digest({k: sorted(data[k], key=digest) for k in ("rules", "examples") if k in data})


def _dual_themes(db):
    # AniSongDB can list the same cut as an opening and a later ending. Keep
    # both proofs, project one role so the Rust conflict filter retains the work.
    db.execute("""DELETE FROM work_recording AS ed WHERE ed.relation='ed'
        AND EXISTS (SELECT 1 FROM work_recording op JOIN proof p USING(proof_id)
                    WHERE op.rid=ed.rid AND op.wid=ed.wid AND op.relation='op'
                    AND op.confidence>=ed.confidence AND p.source='anisongdb')
        AND ed.proof_id IN (SELECT proof_id FROM proof WHERE source='anisongdb')
        AND NOT EXISTS (SELECT 1 FROM override_rule WHERE selector=ed.rid AND target=ed.wid)
    """)


def logical_digest(db):
    stream = sha256()
    for table in TABLES:
        columns = db.execute(f"PRAGMA table_info({table})").fetchall()
        order = ",".join(c[1] for c in sorted(columns, key=lambda c: c[5]) if c[5])
        where = "WHERE key <> 'kb_version'" if table == "meta" else ""
        for row in db.execute(f"SELECT * FROM {table} {where} ORDER BY {order}"):
            stream.update(canonical([table, dict(zip((c[1] for c in columns), row))]) + b"\n")
    return stream.hexdigest()


def checksum(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def rules_digest():
    """汇总构库/匹配核心源码的 SHA-256 作为 rules_version。

    注意：改动所列文件（含注释）都会改变 rules_version，open_kb 打开旧快照时会因不匹配而拒绝，需重建快照。
    """
    root = Path(__file__).parent
    return digest(
        [
            RULES,
            *(
                checksum(root / file)
                for file in (
                    "build.py",
                    "match.py",
                    "recording.py",
                    "m6_album.py",
                    "bindings.py",
                    "sources/__init__.py",
                    "sources/cache.py",
                    "sources/anisongdb.py",
                    "m6_discovery/l1.py",
                    "m6_discovery/l2.py",
                    "m6_discovery/pipeline.py",
                )
            ),
        ]
    )


_SEQUEL = re.compile(
    r"^(?:(?:the )?(?:movie|film|special|ova|oad|ona|season|part|chapter|episode|final|"
    r"second|third|fourth|destiny|freedom|alternative|extra|sequel|recap|theatrical|"
    r"unlimited|progressive|alicization|[ivx]+|[1-9]\d*(?:nd|rd|th)?|s\d+|r\d+)\b|"
    r"劇場版|剧场版|特別編|特别篇|第[一二三四五六七八九十0-9]+[季期])"
)


def aggregate_subseries(db):
    """Attach whole unparented subtrees, preserving the cap at every ancestor."""
    from .m6_album import validate_kb_series

    graph = validate_kb_series(db)
    check(graph.ok)
    sizes = {uid: len(group) for uid, group in graph.closures.items()}
    info = {uid: (media, year or 9999, parent) for uid, media, year, parent in db.execute(
        "SELECT wid,media_type,year,parent_wid FROM work"
    )}
    parents = {uid: row[2] for uid, row in info.items()}
    roots = defaultdict(set)
    names = []
    for uid, raw in db.execute(
        "SELECT entity_id,raw FROM alias WHERE kind='work' AND form='norm' "
        "AND priority<=1 AND ambiguous=0"
    ):
        media, _, _ = info[uid]
        if media not in ("anime", "tv", "movie"):
            continue
        name = " ".join(raw.casefold().split())
        names.append((uid, name))
        if media != "movie" and len(name) >= 4 and (
            " " in name or re.search("[ぁ-ヿ一-鿿]", name) or len(name) >= 7
        ):
            roots[name].add(uid)
    groups = defaultdict(set)
    breadth = defaultdict(set)
    root_lengths = {}
    for child, title in names:
        for boundary in re.finditer(r"\s*[:：–—]|\s+", title):
            prefix = title[:boundary.start()]
            ids = roots.get(prefix)
            if not ids or len(ids) != 1:
                continue
            root = next(iter(ids))
            if root == child:
                continue
            breadth[root].add(child)
            if parents[child] or (info[root][1] != 9999 and info[root][1] > info[child][1]):
                continue
            tail = title[boundary.end():].strip()
            if tail and (_SEQUEL.match(tail) or boundary[0].strip() or tail.startswith("- ")):
                groups[root].add(child)
                root_lengths[root] = min(root_lengths.get(root, len(prefix)), len(prefix))

    # Prefer the earliest main series. Count every proposed descendant before
    # attaching any child, so an oversized franchise cannot absorb a first batch.
    def oversized(root):
        seen = set()
        todo = [root]
        while todo:
            uid = todo.pop()
            if uid in seen:
                continue
            seen.add(uid)
            if len(seen) > 20 or len(breadth.get(uid, ())) >= 20:
                return True
            todo.extend(graph.closures[uid][1:])
            todo.extend(groups.get(uid, ()))
        return False

    for root in sorted(groups, key=lambda uid: (info[uid][1], root_lengths[uid], uid)):
        if oversized(root):
            continue
        chain = []
        node = root
        while node:
            chain.append(node)
            node = parents[node]
        children = {c for c in groups[root] if not parents[c] and c not in chain}
        weight = sum(sizes[c] for c in children)
        if not children or sizes[chain[-1]] + weight > 20:
            continue
        for child in sorted(children):
            db.execute("UPDATE work SET parent_wid=? WHERE wid=? AND parent_wid IS NULL",
                       (root, child))
            parents[child] = root
        for node in chain:
            sizes[node] += weight
    result = validate_kb_series(db)
    check(result.ok and result.max_closure <= 24)
    return result


def build(cache, root, curated=None, *, strict=False, foreign_aliases=None, aggregate_series=False):
    """离线构建并原子发布不可变 work_kb.db；strict=True 时在封存 meta 前强制校验发布门禁。"""
    with offline():
        root = Path(root)
        root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=root) as stage:
            path = Path(stage) / "work_kb.db"
            with closing(sqlite3.connect(path)) as db:
                db.executescript(PUBLIC)
                db.execute("BEGIN")
                db.execute("PRAGMA defer_foreign_keys=ON")
                read_facts(cache, db)
                data = _curated_data(curated)
                curated_facts(db, data)
                resolve = entities(db)
                if foreign_aliases:
                    _foreign_people(db, foreign_aliases)
                relations(db, resolve)
                inputs = sha256()
                for (proof,) in db.execute("SELECT proof_id FROM proof ORDER BY proof_id"):
                    inputs.update(bytes.fromhex(proof))
                meta = {
                    "schema": digest(PUBLIC),
                    "norm_version": dictionary_digest(),
                    "rules_version": rules_digest(),
                    "input_digest": inputs.hexdigest(),
                    "overrides": overrides(db, data, resolve),
                }
                _dual_themes(db)
                if strict:
                    from .m6_album import validate_publish

                    validate_publish(db)
                if aggregate_series:
                    aggregate_subseries(db)
                db.executemany("INSERT INTO meta VALUES(?,?)", meta.items())
                version = logical_digest(db)
                db.execute("INSERT INTO meta VALUES(?,?)", ("kb_version", version))
                check(not db.execute("PRAGMA foreign_key_check").fetchone())
                db.commit()
                check(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)])
                check(db.execute("PRAGMA journal_mode=DELETE").fetchone() == ("delete",))
            path.chmod(0o444)
            sync(path)
            key = checksum(path)
            directory = root / key
            directory.mkdir(exist_ok=True)
            target = directory / path.name
            if target.exists():
                check(checksum(target) == key)
            else:
                os.replace(path, target)
            sync(directory)
            sync(root)
            publish(root / "CURRENT", canonical({"sha256": key, "kb_version": version}))
            return version


def open_kb(root):
    """通过 CURRENT 指针只读打开已封存快照，核对文件哈希及 schema/rules/norm 三重版本一致。"""
    root = Path(root)
    pointer = decode((root / "CURRENT").read_bytes())
    key = pointer["sha256"]
    check(re.fullmatch("[0-9a-f]{64}", key))
    path = root / key / "work_kb.db"
    check(checksum(path) == key)
    db = immutable(path)
    try:
        meta = dict(db.execute("SELECT * FROM meta"))
        check(
            meta["kb_version"] == pointer["kb_version"]
            and meta["schema"] == digest(PUBLIC)
            and meta["rules_version"] == rules_digest()
            and meta["norm_version"] == dictionary_digest()
        )
        return db
    except BaseException:
        db.close()
        raise
