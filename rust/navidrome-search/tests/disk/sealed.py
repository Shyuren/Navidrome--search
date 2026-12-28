"""Offline projection oracle using the repository's Python definitions and DDL."""
import ast
import json
import re
import sqlite3
import sys
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from types import ModuleType

repo = Path(__file__).resolve().parents[4]
root = Path(sys.argv[1])
sys.path.insert(0, str(repo))


def definitions(path, names, namespace):
    tree = ast.parse((repo / 'app' / path).read_text())
    tree.body = [node for node in tree.body if (
        getattr(node, 'name', None) in names or
        isinstance(node, ast.Assign) and getattr(node.targets[0], 'id', None) in names
    )]
    exec(compile(tree, path, 'exec'), namespace)


edge = ModuleType('app.m4_edge')
edge.__path__ = [str(repo / 'app/m4_edge')]
sys.modules[edge.__name__] = edge
from app.m4_edge.wire import DEFS, has_credentials, validate
from app.m5_kb.schema import PRIVATE, PUBLIC
from app.m5_kb.m6_contract import ALBUM_SCORE_MIN


def check(value):
    assert value


docs = ModuleType('docs')
docs.__dict__.update(json=json, re=re, has_credentials=has_credentials)
definitions('m4_sync/docs.py', {'PROPERTY_ORDER', 'KINDS', 'VERSIONS', 'MAX_DOC_EDGES',
            'encode', 'canonical_doc', 'validate', 'unsigned', 'valid_text', 'valid_key'}, vars(docs))
definitions('m5_kb/build.py', {'ROLES', 'RELATIONS'}, globals())
definitions('m5_kb/match.py', {'Match', 'edges'}, globals())
definitions('m5_kb/bindings.py', {'ALBUM_PRIVATE', 'ProjectionKey', 'Projection', 'projection_key',
            'display', 'work_ref', 'project_match', 'merge_album_projection', 'Bindings'}, globals())
version = 'a' * 64
public = root / 'work_kb.db'
kb = sqlite3.connect(public)
kb.executescript(PUBLIC)
versions = json.loads((repo / 'rust/search-runtime/src/knowledge/aliases/versions.json').read_text())
kb.executemany('INSERT INTO meta VALUES(?,?)', zip(['schema','rules_version','norm_version','kb_version'], [*versions,version]))
kb.executescript("""
INSERT INTO entity VALUES('seed','work'),('author','person');
INSERT INTO work VALUES('seed','高达SEED','anime',NULL,NULL);
INSERT INTO person VALUES('author','Composer');
INSERT INTO alias VALUES('work','seed','zh','高达SEED','高达seed','norm',0,0),
 ('person','author','en','Composer','composer','norm',0,0);
""")
private = root / 'bindings.db'
bindings = sqlite3.connect(private)
bindings.executescript(PRIVATE + ALBUM_PRIVATE)
cases = {
    'pin-zero': ('recording:pin-zero', 0),
    'pin-absent': ('recording:pin-absent', 849),
    'album-null-rid': (None, 0),
    'album-empty-rid': ('', 0),
}
oracle_cases = {}
for row in json.load(sys.stdin):
    if row['key']['kind'] != 'song':
        continue
    row = {key: row[key] for key in docs.PROPERTY_ORDER}
    song = row['key']['id']
    if song in cases:
        row.update(year=2002, duration_ms=123456, genres=['Anime'], mbid='mb', isrc='isrc')
        oracle_cases[song] = projection_key('fixture', row, version)
        continue
    index = int(song[1:3])
    rid = f'recording:{index+1}'
    relation = 'insert' if index >= 16 else 'op'
    kb.execute("INSERT OR IGNORE INTO entity VALUES(?,'recording')", (rid,))
    kb.execute('INSERT OR IGNORE INTO recording(rid) VALUES(?)', (rid,))
    kb.execute("INSERT OR IGNORE INTO credit VALUES(?,'author','composer',970)", (rid,))
    kb.execute("INSERT OR IGNORE INTO work_recording VALUES('seed',?,?,NULL,990)", (rid,relation))
    works, credits = edges(kb, rid, 980)
    projection = project_match(kb, Match(works=works, credits=credits))
    row.update(year=2002, duration_ms=123456, genres=['Anime'], mbid='mb', isrc='isrc')
    key = projection_key('fixture', row, version)
    bindings.execute("INSERT INTO binding VALUES(?,?,?,?,?,?,'[]','accepted',?,?,?,?, 'ja','',NULL)",
                     (*key.values(),rid,docs.encode(projection.wire()).decode(),json.dumps(projection.slots),projection.truncated,980))
assert oracle_cases.keys() == cases.keys()
kb.executescript("""
INSERT INTO entity VALUES('pin-work','work'),('recording:pin-zero','recording'),
 ('recording:pin-absent','recording');
INSERT INTO work VALUES('pin-work','Pin Fixture','anime',NULL,NULL);
INSERT INTO alias VALUES('work','pin-work','en','Pin Fixture','pin fixture','norm',0,0);
INSERT INTO recording(rid) VALUES('recording:pin-zero'),('recording:pin-absent');
INSERT INTO work_recording VALUES('pin-work','recording:pin-zero','op',NULL,0),
 ('pin-work','recording:pin-zero','ed',NULL,990),
 ('pin-work','recording:pin-zero','theme',NULL,990),
 ('pin-work','recording:pin-absent','op',NULL,990);
INSERT INTO credit VALUES('recording:pin-zero','author','composer',0),
 ('recording:pin-zero','author','arranger',970),
 ('recording:pin-absent','author','composer',970);
INSERT INTO override_rule(rule_id,selector,action,target,relation) VALUES
 ('pin-op','recording:pin-zero','pin','pin-work','op'),
 ('pin-ed','recording:pin-zero','pin','pin-work','ed'),
 ('deny-ed','recording:pin-zero','deny','pin-work','ed'),
 ('pin-composer','recording:pin-zero','pin','author','composer');
""")
expected = []
for song, (rid, confidence) in cases.items():
    key = oracle_cases[song]
    works, credits = edges(kb, rid, confidence) if rid else ((), ())
    base = Match(works=works, credits=credits)
    if rid:
        projection = project_match(kb, base)
    else:
        album_edge = ('pin-work', 'ost', 900)
        bindings.execute('INSERT INTO album_work VALUES(?,?,?,?,?,?,?,?)', (*key.values(), *album_edge))
        projection = merge_album_projection(kb, base, [album_edge])
    bindings.execute("INSERT INTO binding VALUES(?,?,?,?,?,?,'[]','accepted',?,?,?,?, 'ja','',NULL)",
                     (*key.values(), rid, docs.encode(projection.wire()).decode(),
                      json.dumps(projection.slots), projection.truncated, confidence))
    expected.append(projection)
bindings.commit()
oracle = Bindings(private, kb, readonly=True)
assert oracle.lookup(oracle_cases.values()) == expected
oracle.close()
pin, unpinned, album_null, album_empty = expected
assert [(work['relation'], work['source'], work['confidence']) for work in pin.works] == [('op', 'curated', 1000)]
assert pin.slots == [('author', 'composer', 1000)]
assert unpinned == Projection()
assert album_null == album_empty and [work['relation'] for work in album_null.works] == ['ost']
for db in (kb, bindings):
    db.commit()
    db.close()
for path in (public, private):
    path.chmod(0o444)
digest = sha256(public.read_bytes()).hexdigest()
(root / digest).mkdir()
public.rename(root / digest / public.name)
(root / 'CURRENT').write_text(json.dumps(dict(sha256=digest,kb_version=version)))
