"""协调器侧的 sidecar 本地暂存日志（journal）、断点续传、重放校验与发布围栏。

构建新代次时先把所有文档与边落盘到私有 SQLite（stages/docs/parts/deleted），
再分批上传到 Rust sidecar 并逐段校验 SHA-256 哈希链，断网或重启都能幂等重放，
并保证回滚旧代次时不会把已经标删（deleted）的实体重新带回线上。
"""

import fcntl
import hashlib
import json
import os
import secrets
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from types import SimpleNamespace

from app.catalog_models import ArtistProjection, GenerationManifest

from .schema import DEFS, SCHEMA
from .wire import encode, require, validate

KINDS = ("song", "album", "artist")


def document(kind, row):
    """把窄投影行转为满足冻结 Doc Schema 的 sidecar 文档对象（歌曲自动挂上专辑边）。"""
    ident = getattr(row, kind + "_id")
    require(type(row.library_id) is int and row.library_id > 0 and not row.missing)
    tags = getattr(row, "version_tags", ())
    edges = []
    if kind == "song" and row.album_id:
        edges.append(
            {"to": {"kind": "album", "id": row.album_id}, "role": "album", "relation": row.album_id}
        )
    doc = {
        "key": {"kind": kind, "id": ident},
        "library": str(row.library_id),
        "instance": ident,
        "name": row.title if kind == "song" else row.name,
        "aliases": [],
        "genres": list(getattr(row, "genres", ())),
        "year": getattr(row, "year", None),
        "duration_ms": getattr(row, "duration_ms", None),
        "version": next((t for t in tags if t in DEFS["Version"]["enum"]), "unknown"),
        "mbid": getattr(
            row, {"song": "recording_mbid", "album": "release_group_mbid", "artist": "mbid"}[kind]
        ),
        "isrc": getattr(row, "isrc", None),
        "edges": edges,
    }
    validate(doc, DEFS["Doc"])
    return doc


class Catalog:
    @contextmanager
    def publication(self, exclusive=False):
        fd = os.open(self.directory, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(fd, (fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH) | fcntl.LOCK_NB)
            yield
        finally:
            os.close(fd)

    @contextmanager
    def db(self, write=False):
        require(not self.journal.is_symlink())
        uri = self.journal.absolute().as_uri() + ("?mode=rwc" if write else "?mode=ro")
        with closing(sqlite3.connect(uri, uri=True, timeout=0.005)) as db:
            if write:
                db.executescript("""
                CREATE TABLE IF NOT EXISTS state(owner TEXT PRIMARY KEY, active TEXT, previous TEXT, seq INTEGER);
                CREATE TABLE IF NOT EXISTS stages(stage TEXT PRIMARY KEY,tx TEXT, parent TEXT, base INTEGER,
                  proof TEXT DEFAULT '{}', cursor TEXT DEFAULT '{}', evidence TEXT, manifest TEXT);
                CREATE TABLE IF NOT EXISTS docs(stage TEXT, kind TEXT, id TEXT, library TEXT, data BLOB,
                  PRIMARY KEY(stage,kind,id,library));
                CREATE TABLE IF NOT EXISTS artists(stage TEXT, id TEXT, data TEXT, PRIMARY KEY(stage,id));
                CREATE TABLE IF NOT EXISTS parts(stage TEXT,part INTEGER,hash TEXT,PRIMARY KEY(stage,part));
                CREATE TABLE IF NOT EXISTS deleted(kind TEXT,id TEXT,seq INTEGER,PRIMARY KEY(kind,id));
                """)
                db.execute("BEGIN IMMEDIATE")
                if "sent" not in {r[1] for r in db.execute("PRAGMA table_info(docs)")}:
                    db.execute("ALTER TABLE docs ADD COLUMN sent INTEGER NOT NULL DEFAULT 0")
                    # 老版本遗留的半截 stage 没有按行发送回执，置 sent=-1 拒绝模糊重放
                    db.execute("""
                        UPDATE docs SET sent=-1 WHERE stage IN (
                            SELECT stage FROM parts JOIN stages USING(stage) WHERE manifest IS NULL
                        )""")
                db.execute(
                    "INSERT INTO state SELECT ?,NULL,NULL,0 WHERE NOT EXISTS(SELECT 1 FROM state)",
                    (self.source_identity.source_key,),
                )
                db.commit()
            require(
                db.execute("SELECT owner FROM state").fetchall()
                == [(self.source_identity.source_key,)]
            )
            with db:
                yield db

    def route(self):
        if not self.journal.exists():
            return os.environ.get("SEARCH_SIDECAR_GENERATION", "active"), 0
        with self.db() as db:
            manifest, seq = db.execute(
                "SELECT manifest,seq FROM state LEFT JOIN stages ON stage=active"
            ).fetchone()
            if manifest:
                current = GenerationManifest.from_dict(json.loads(manifest))
                require(current.source_identity == self.source_identity and current.verified)
                return current.generation_id, seq
            return "active", seq

    def check_local(self, result, refs):
        gen, _ = self.route()
        require(gen == "active" or gen == result.generation_id)
        if self.journal.exists():
            with self.db() as db:
                for ref in refs:
                    require(
                        not db.execute(
                            "SELECT 1 FROM deleted WHERE kind=? AND id=?", ref
                        ).fetchone()
                    )

    def active_manifest(self):
        if self.journal.exists():
            with self.db() as db:
                row = db.execute(
                    "SELECT manifest FROM stages JOIN state ON stage=active"
                ).fetchone()
                if row:
                    manifest = GenerationManifest.from_dict(json.loads(row[0]))
                    require(manifest.source_identity == self.source_identity and manifest.verified)
                    return manifest
        return None

    @contextmanager
    def read_lease(self, *, allow_disabled=False):
        """用内存库组装轻量历史锚点（前 64 首曲目的 MBID/ISRC），供 CatalogBuilder 探测 DB 身份复用。"""
        from app.catalog_schema import CATALOG_SCHEMA_VERSION

        require(allow_disabled)
        if not self.active_manifest():
            yield SimpleNamespace(connection=None)
            return
        with self.db() as db, closing(sqlite3.connect(":memory:")) as previous:
            proof, evidence, stage = db.execute(
                "SELECT proof,evidence,stage FROM stages JOIN state ON active=stage"
            ).fetchone()
            proof = json.loads(proof)
            require(evidence)
            previous.executescript(f"""
                PRAGMA user_version={CATALOG_SCHEMA_VERSION};
                CREATE TABLE ingest_checkpoint(source_key,library_ids,source_kind);
                CREATE TABLE build_state(singleton,proof);
                CREATE TABLE catalog_entity(kind,upstream_id,recording_mbid,isrc);
            """)
            previous.execute(
                "INSERT INTO ingest_checkpoint VALUES(?,?,?)",
                (proof["source_key"], json.dumps(proof["libraries"]), json.loads(evidence)["kind"]),
            )
            previous.execute("INSERT INTO build_state VALUES(1,?)", (json.dumps(proof),))
            for (data,) in db.execute(
                "SELECT data FROM docs WHERE stage=? AND kind='song' ORDER BY id LIMIT 64", (stage,)
            ):
                doc = json.loads(data)
                previous.execute(
                    "INSERT INTO catalog_entity VALUES('song',?,?,?)",
                    (doc["key"]["id"], doc["mbid"], doc["isrc"]),
                )
            yield SimpleNamespace(connection=previous)

    def observed_ready(self, observation, required):
        if not observation or not self.journal.exists():
            return False
        source, revision, libraries, successful = observation
        with self.publication(), self.db() as db:
            manifest = self.active_manifest()
            if not manifest or not successful or source != self.source_identity:
                return False
            proof, evidence, seq = db.execute(
                "SELECT proof,evidence,seq FROM stages JOIN state ON active=stage"
            ).fetchone()
            if not evidence or json.loads(evidence)["kind"] not in {"api", "db"}:
                return False
            coverage = frozenset(json.loads(proof)["libraries"])
            if (
                not coverage
                or libraries != coverage
                or (required is not None and not required <= coverage)
            ):
                return False
            ready = self.query.call("readyz")
            if (
                not ready["ready"]
                or ready["gen"] != manifest.generation_id
                or ready["schema"] != SCHEMA
            ):
                return False
            lease = self.query.call("acquire", gen=manifest.generation_id)
            try:
                return (
                    lease["gen"] == manifest.generation_id
                    and str(lease["rev"]) == str(revision)
                    and lease["seq"] >= seq
                    and type(self.epoch()) is int
                )
            finally:
                self.query.call("release", lease=lease["lease"])

    def begin_generation(self, source_identity):
        require(source_identity.persistent().source_key)
        stage = secrets.token_hex(16)
        with self.publication(True), self.db(True) as db:
            parent, seq = self.route()
            if parent == "active":
                parent = None
            reply = self.admin.call(
                "begin",
                gen=stage,
                parent=parent,
                base_seq=seq,
                schema=SCHEMA,
                owner=self.source_identity.source_key,
            )
            db.execute(
                "INSERT INTO stages(stage,tx,parent,base) VALUES(?,?,?,?)",
                (stage, reply["tx"], parent, seq),
            )
        return Session(self, stage, reply["tx"])

    def resume_generation(self, stage_id):
        row = None
        if self.journal.exists():
            with self.db() as db:
                row = db.execute(
                    "SELECT tx,proof,cursor FROM stages WHERE stage=? AND manifest IS NULL",
                    (stage_id,),
                ).fetchone()
        session = Session(self, stage_id, row[0] if row else stage_id)
        state = session.status()
        if not row:
            # 仅存在远端而本地无归属记录的 stage 不能继续写入，立即关闭会话
            session.release()
            return session, {}, {}
        with self.db() as db:
            session.compare(db, state)
        return session, json.loads(row[1]), json.loads(row[2])

    def publish_generation(self, session):
        require(session.backend is self and not session.closed and session.manifest)
        stage = session._generation_id
        with self.publication(True), self.db(True) as db:
            parent, base = db.execute(
                "SELECT parent,base FROM stages WHERE stage=?", (stage,)
            ).fetchone()
            gen, seq = self.route()
            require((parent or "active", base) == (gen, seq))
            state = session.status()
            session.compare(db, state)
            manifest = session.manifest
            payload = {
                "tx": session.tx,
                "parent": parent,
                "through": seq,
                "counts": [
                    db.execute(
                        "SELECT count(*) FROM docs WHERE stage=? AND kind=?", (stage, k)
                    ).fetchone()[0]
                    for k in KINDS
                ],
                "digest": state["digest"],
            }
            try:
                reply = self.admin.call("publish", **payload)
            except OSError:
                # 首轮 publish 响应可能丢在网络上但服务端已完成切代；先查 status 核对摘要再幂等重发
                remote = self.admin.call("status", tx=session.tx)
                require(remote["state"] in {"verified", "published"})
                session.compare(db, remote)
                reply = self.admin.call("publish", **payload)
            require(reply["visible"] >= seq)
            published = GenerationManifest(
                reply["gen"],
                self.source_identity,
                True,
                manifest.song_count,
                manifest.album_count,
                manifest.artist_count,
            )
            db.execute(
                "UPDATE stages SET manifest=? WHERE stage=?",
                (json.dumps(published.to_dict()), stage),
            )
            db.execute("UPDATE state SET previous=active,active=?,seq=?", (stage, reply["visible"]))
        session.release()
        return published

    def rollback_generation(self):
        with self.db() as db:
            row = db.execute(
                "SELECT stage,proof,evidence FROM stages JOIN state ON stage=previous"
            ).fetchone()
            require(row)
            # 禁止回滚到包含已墓碑删除实体的旧代次，防已删曲目复活
            require(
                not db.execute(
                    """SELECT 1 FROM docs d JOIN deleted t
                        ON d.kind=t.kind AND d.id=t.id WHERE d.stage=? LIMIT 1""",
                    (row[0],),
                ).fetchone()
            )
            session = self.begin_generation(self.source_identity)
            try:
                session.prepare(json.loads(row[1]))
                with self.db(True) as target:
                    target.execute(
                        "INSERT INTO docs(stage,kind,id,library,data) SELECT ?,kind,id,library,data FROM docs WHERE stage=?",
                        (session._generation_id, row[0]),
                    )
                    target.execute(
                        "UPDATE stages SET evidence=? WHERE stage=?",
                        (row[2], session._generation_id),
                    )
                session.verify()
                return self.publish_generation(session)
            finally:
                session.release()

    def mark_deleted(self, kind, entity_id):
        key = {"kind": kind, "id": entity_id}
        validate(key, DEFS["Key"])
        with self.publication(True):
            gen, seq = self.route()
            lease = self.query.call("acquire", gen=gen, tagged=gen == "active")
            try:
                require(gen == "active" or gen == lease["gen"])
                seq = max(seq, lease["seq"]) + 1
                with self.db(True) as db:
                    db.execute(
                        "INSERT OR REPLACE INTO deleted VALUES(?,?,?)", (kind, entity_id, seq)
                    )
                    db.execute("UPDATE state SET seq=?", (seq,))
                self.admin.call(
                    "delta",
                    gen=lease["gen"],
                    rev=lease["rev"],
                    events=[{"seq": seq, "key": key, "op": "delete", "doc": None}],
                    **{"from": seq},
                )
            finally:
                self.query.call("release", lease=lease["lease"])


class Session:
    def __init__(self, backend, stage, tx):
        self.backend = backend
        self._generation_id = stage
        self.tx = tx
        self.closed = False
        self.manifest = None

    def status(self):
        require(not self.closed)
        state = self.backend.admin.call("status", tx=self.tx)
        require(state["state"] in {"building", "verified"})
        return state

    def compare(self, db, state):
        digest = hashlib.sha256()
        n = 0
        for part, h in db.execute(
            "SELECT part,hash FROM parts WHERE stage=? ORDER BY part", (self._generation_id,)
        ):
            require(part == n)
            digest.update(bytes.fromhex(h))
            n += 1
        require(n == state["next_part"] and digest.hexdigest() == state["digest"])

    def save(self, **values):
        require(not self.closed)
        with self.backend.db(True) as db:
            for name, value in values.items():
                require(name in {"proof", "cursor", "evidence"})
                db.execute(
                    f"UPDATE stages SET {name}=? WHERE stage=?",
                    (json.dumps(value), self._generation_id),
                )

    def prepare(self, proof):
        from app.sync_sources import CatalogDigest

        require(not self.manifest and proof.get("libraries"))
        self.scan = proof.get("scan")
        self.ingestion = CatalogDigest()
        self.save(proof=proof)

    def record_proof(self, proof, source_kind, capabilities, *, delta_checkpoint=None):
        with self.backend.db() as db:
            require(
                json.loads(
                    db.execute(
                        "SELECT proof FROM stages WHERE stage=?", (self._generation_id,)
                    ).fetchone()[0]
                )
                == proof
            )
        self.save(
            evidence={
                "kind": source_kind,
                "capabilities": capabilities,
                "checkpoint": delta_checkpoint,
            }
        )

    def store(self, db, kind, records):
        for row in records:
            if kind == "artist" and row.library_id is None:
                # 无曲库归属的 API 歌手先暂存到 artists 表，等 reconcile 阶段由同曲库歌曲/专辑边绑定
                require(not row.missing)
                db.execute(
                    "INSERT INTO artists VALUES(?,?,?)",
                    (self._generation_id, row.artist_id, json.dumps(row.to_dict())),
                )
                continue
            doc = document(kind, row)
            key = self._generation_id, kind, doc["instance"], doc["library"]
            if not db.execute(
                "INSERT OR IGNORE INTO docs(stage,kind,id,library,data) VALUES(?,?,?,?,?)",
                (*key, encode(doc)),
            ).rowcount:
                require(
                    db.execute(
                        "SELECT data FROM docs WHERE stage=? AND kind=? AND id=? AND library=?", key
                    ).fetchone()[0]
                    == encode(doc)
                )
                continue
            yield doc

    def send(self, db, docs):
        stage = self._generation_id
        part = db.execute("SELECT count(*) FROM parts WHERE stage=?", (stage,)).fetchone()[0]
        rows = []
        size = 0

        def post():
            nonlocal part
            digest = hashlib.sha256(encode(rows)).hexdigest()
            try:
                response = self.backend.admin.call(
                    "batch", tx=self.tx, part=part, sha256=digest, rows=rows
                )
            except OSError:
                # 网络异常只允许用同一 part 幂等键和完全相同的行重放，不允许悄悄跳段
                state = self.status()
                require(state["next_part"] in (part, part + 1))
                response = self.backend.admin.call(
                    "batch", tx=self.tx, part=part, sha256=digest, rows=rows
                )
            require(response["next_part"] == part + 1)
            db.execute("INSERT INTO parts VALUES(?,?,?)", (stage, part, digest))
            db.executemany(
                "UPDATE docs SET sent=1 WHERE stage=? AND kind=? AND id=? AND library=?",
                ((stage, d["key"]["kind"], d["instance"], d["library"]) for d in rows),
            )
            part += 1

        for doc in docs:
            length = len(encode(doc)) + 1
            if rows and (len(rows) >= 2048 or size + length > 8387584):
                post()
                rows = []
                size = 0
            rows.append(doc)
            size += length
        if rows:
            post()

    def upsert(self, kind, rows):
        require(not self.closed and not self.manifest)
        with self.backend.db(True) as db:
            docs = self.store(db, kind, rows)
            # 带曲库归属的歌手没有出边可以直接流式发送；歌曲和专辑可能后续追加边，留到 verify 统一发送
            if kind == "artist":
                self.send(db, docs)
            else:
                for _ in docs:
                    pass

    def upsert_songs(self, songs):
        self.upsert("song", songs)

    def upsert_albums(self, albums):
        self.upsert("album", albums)

    def upsert_artists(self, artists):
        self.upsert("artist", artists)

    def edges(self, db, edges):
        for edge in edges:
            require(edge.entity_kind in ("song", "album"))
            key = self._generation_id, edge.entity_kind, edge.entity_id, str(edge.library_id)
            row = db.execute(
                "SELECT data,sent FROM docs WHERE stage=? AND kind=? AND id=? AND library=?", key
            ).fetchone()
            require(row)
            doc = json.loads(row[0])
            role = {"main": "primary", "album-artist": "album_artist", "": "artist"}.get(
                edge.role, edge.role
            )
            item = {
                "to": {"kind": "artist", "id": edge.artist_id},
                "role": role,
                "relation": edge.artist_id,
            }
            if item in doc["edges"]:
                continue
            require(not row[1])
            doc["edges"].append(item)
            validate(doc, DEFS["Doc"])
            db.execute(
                "UPDATE docs SET data=? WHERE stage=? AND kind=? AND id=? AND library=?",
                (encode(doc), *key),
            )

    def upsert_edges(self, edges):
        require(not self.closed and not self.manifest)
        with self.backend.db(True) as db:
            self.edges(db, edges)

    def apply_batch(self, batch):
        from app.sync_sources import batch_digest

        require(not self.closed and not self.manifest)
        if getattr(self, "scan", None):
            batch_digest(batch, self.ingestion)
            if batch.complete:
                require(self.scan == self.ingestion.hexdigest())
        with self.backend.db(True) as db:
            for kind in KINDS:
                for _ in self.store(db, kind, getattr(batch, kind + "s")):
                    pass
            self.edges(db, batch.artist_edges)
            db.execute(
                "UPDATE stages SET cursor=? WHERE stage=?",
                (json.dumps(batch.checkpoint), self._generation_id),
            )

    def reconcile(self, aliases=None):
        from app.query_aliases import _normalize, load_groups

        require(not self.closed and not self.manifest)
        paths = [Path(__file__).parents[1] / name for name in ("aliases.json", "work_aliases.json")]
        builtin = load_groups(paths)
        custom = load_groups([Path(aliases)] if aliases else [])
        with self.backend.db(True) as db:
            stage = self._generation_id
            # 只有明确指向该歌手的同曲库关系边，才能把无曲库归属的 API 歌手绑定到对应曲库
            rows = db.execute(
                """SELECT DISTINCT a.data,d.library FROM docs d,
              json_each(CAST(d.data AS TEXT),'$.edges') e JOIN artists a
              ON a.id=json_extract(e.value,'$.to.id') AND a.stage=d.stage
              WHERE d.stage=? AND json_extract(e.value,'$.to.kind')='artist'
              AND NOT EXISTS(SELECT 1 FROM docs x WHERE x.stage=d.stage AND x.kind='artist'
              AND x.id=a.id AND x.library=d.library)""",
                (stage,),
            )
            for data, library in rows:
                artist = ArtistProjection.from_dict(
                    {**json.loads(data), "library_id": int(library)}
                )
                list(self.store(db, "artist", [artist]))
            db.create_function("normalize", 1, _normalize)
            db.execute(
                "CREATE TEMP TABLE names AS SELECT kind,id,normalize(json_extract(CAST(data AS TEXT),'$.name')) name FROM docs WHERE stage=?",
                (stage,),
            )
            db.execute("CREATE INDEX lookup ON names(kind,name)")

            def bind(kind, names, spellings, *, versions=False):
                ids = {
                    r[0]
                    for name in names
                    for r in db.execute(
                        "SELECT id FROM names WHERE kind=? AND name=?", (kind, _normalize(name))
                    )
                }
                if not ids or (not versions and len(ids) != 1):
                    return
                for ident in sorted(ids)[:64]:
                    attach(kind, ident, spellings)

            def attach(kind, ident, spellings):
                for row, data, sent in db.execute(
                    "SELECT rowid,data,sent FROM docs WHERE stage=? AND kind=? AND id=?",
                    (stage, kind, ident),
                ).fetchall():
                    doc = json.loads(data)
                    doc["aliases"] = list(dict.fromkeys([*doc["aliases"], *spellings]))
                    require(not sent or encode(doc) == data)
                    db.execute("UPDATE docs SET data=? WHERE rowid=?", (encode(doc), row))

            for kind in KINDS:
                curated = builtin[kind + "s"]
                extra = custom[kind + "s"]
                for name, other in curated.items():
                    if kind == "song" or name not in extra:
                        bind(kind, [name, *other], [name, *other], versions=kind == "song")
                for name, other in extra.items():
                    names = [name, *curated.get(name, ()), *other]
                    bind(kind, names, names)
            overrides = custom["song_queries"]
            for trigger, names in (builtin["song_queries"] | overrides).items():
                for name in names:
                    bind("song", [name], [trigger], versions=trigger not in overrides)

    def verify(self):
        require(not self.closed)
        stage = self._generation_id
        with self.backend.db(True) as db:
            db.execute("BEGIN IMMEDIATE")
            self.compare(db, self.status())
            require(
                not db.execute(
                    "SELECT 1 FROM docs WHERE stage=? AND sent<0 LIMIT 1", (stage,)
                ).fetchone()
            )
            proof = json.loads(
                db.execute("SELECT proof FROM stages WHERE stage=?", (stage,)).fetchone()[0]
            )
            counts = {
                k: db.execute(
                    "SELECT count(DISTINCT id) FROM docs WHERE stage=? AND kind=?", (stage, k)
                ).fetchone()[0]
                for k in KINDS
            }
            require(counts == proof["counts"])
            require(
                all(
                    int(row[0]) in proof["libraries"]
                    for row in db.execute(
                        "SELECT DISTINCT library FROM docs WHERE stage=?", (stage,)
                    )
                )
            )
            require(
                not db.execute(
                    """SELECT 1 FROM docs d, json_each(CAST(d.data AS TEXT),'$.edges') e
                WHERE d.stage=? AND NOT EXISTS(SELECT 1 FROM docs x WHERE x.stage=d.stage
                AND x.kind=json_extract(e.value,'$.to.kind') AND x.id=json_extract(e.value,'$.to.id')
                AND x.library=d.library) LIMIT 1""",
                    (stage,),
                ).fetchone()
            )
            self.send(
                db,
                (
                    json.loads(row[0])
                    for row in db.execute(
                        "SELECT data FROM docs WHERE stage=? AND sent=0 ORDER BY rowid", (stage,)
                    )
                ),
            )
            self.compare(db, self.status())
        self.manifest = GenerationManifest(
            stage, self.backend.source_identity, True, *(counts[k] for k in KINDS)
        )
        return self.manifest

    def abort(self):
        require(not self.closed)
        require(self.backend.admin.call("abort", tx=self.tx)["aborted"])
        with self.backend.db(True) as db:
            for table in ("docs", "parts", "artists", "stages"):
                db.execute(f"DELETE FROM {table} WHERE stage=?", (self._generation_id,))
        self.release()

    def release(self):
        self.closed = True
