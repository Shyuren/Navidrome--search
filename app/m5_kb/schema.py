"""作品知识库公开快照（PUBLIC）与私密实例绑定库（PRIVATE）的 SQLite DDL 定义。

PUBLIC 存纯公开影视/动漫/游戏作品、人物、录音及证据链，构建完成后冻结只读；
PRIVATE 存单个 Navidrome 实例的歌曲匹配结果与覆盖率统计，严禁把私有曲库信息混进 PUBLIC。
"""

import sqlite3
from pathlib import Path

PUBLIC = """
PRAGMA foreign_keys=ON;
CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE entity(id TEXT PRIMARY KEY,kind TEXT NOT NULL);
CREATE TABLE identity(public_id TEXT PRIMARY KEY,id TEXT REFERENCES entity);
CREATE TABLE work(wid TEXT PRIMARY KEY REFERENCES entity,title TEXT,media_type TEXT,year INTEGER,parent_wid TEXT REFERENCES work);
CREATE TABLE person(pid TEXT PRIMARY KEY REFERENCES entity,name TEXT);
CREATE TABLE recording(rid TEXT PRIMARY KEY REFERENCES entity,title TEXT,title_norm TEXT,duration_ms INTEGER,year INTEGER,version TEXT);
CREATE INDEX titles ON recording(title_norm,rid);
CREATE TABLE alias(kind TEXT,entity_id TEXT REFERENCES entity,locale TEXT,raw TEXT,norm TEXT,form TEXT,ambiguous INTEGER,priority INTEGER,PRIMARY KEY(kind,entity_id,locale,raw,form));
CREATE INDEX lookup ON alias(form,norm,kind,entity_id);
CREATE INDEX names ON alias(entity_id,priority,locale,raw);
CREATE TABLE release_track(release_id TEXT,catalog_no TEXT,disc INTEGER,track_no INTEGER,rid TEXT REFERENCES recording,album_norm TEXT,PRIMARY KEY(release_id,disc,track_no));
CREATE INDEX catalog ON release_track(catalog_no,disc,track_no,rid);
CREATE INDEX albums ON release_track(album_norm,rid);
CREATE INDEX tracks ON release_track(rid);
CREATE TABLE performer(rid TEXT REFERENCES recording,pid TEXT REFERENCES person,identity_kind TEXT,PRIMARY KEY(rid,pid));
CREATE INDEX artists ON performer(pid,rid);
CREATE TABLE proof(proof_id TEXT PRIMARY KEY,source TEXT,public_id TEXT,revision TEXT,field TEXT,digest TEXT,license TEXT,origin TEXT,fact TEXT);
CREATE TABLE credit(rid TEXT REFERENCES recording,pid TEXT REFERENCES person,role TEXT,confidence INTEGER,PRIMARY KEY(rid,pid,role));
CREATE TABLE work_recording(wid TEXT REFERENCES work,rid TEXT REFERENCES recording,relation TEXT,proof_id TEXT REFERENCES proof,confidence INTEGER,PRIMARY KEY(wid,rid,relation));
CREATE INDEX works ON work_recording(rid,wid);
CREATE TABLE evidence(rid TEXT REFERENCES recording,target TEXT REFERENCES entity,relation TEXT,proof_id TEXT REFERENCES proof,PRIMARY KEY(rid,target,relation,proof_id));
CREATE TABLE participation(wid TEXT REFERENCES work,pid TEXT REFERENCES person,role TEXT,proof_id TEXT REFERENCES proof,PRIMARY KEY(wid,pid,role,proof_id));
CREATE TABLE override_rule(rule_id TEXT PRIMARY KEY,selector TEXT REFERENCES recording,action TEXT,target TEXT REFERENCES entity,relation TEXT,version TEXT,reason TEXT,citation TEXT);
CREATE INDEX rules ON override_rule(selector,target);
"""
PRIVATE = """
CREATE TABLE IF NOT EXISTS binding(instance TEXT,library TEXT,song TEXT,projection TEXT,kb_version TEXT,rid TEXT,scores TEXT,reason TEXT,refs TEXT,slots TEXT,truncated INTEGER,confidence INTEGER,locale TEXT,missing TEXT,sample INTEGER,PRIMARY KEY(instance,library,song,projection,kb_version));
CREATE INDEX IF NOT EXISTS matches ON binding(kb_version,rid);
CREATE TABLE IF NOT EXISTS coverage(publication INTEGER,instance TEXT,kb_version TEXT,locale TEXT,missing TEXT,total INTEGER,accepted INTEGER,sampled INTEGER,correct INTEGER,PRIMARY KEY(publication,instance,kb_version,locale,missing));
"""


def immutable(path):
    """以只读且 immutable=1 模式打开已封存的公开快照库（要求无未合并 WAL，绝不改写磁盘文件）。"""
    db = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    db.execute("PRAGMA foreign_keys=ON")
    return db
