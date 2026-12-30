"""Exercise the production WAL poller and HTTP reader using only local fixtures."""

import json
import fcntl
import signal
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import closing, contextmanager
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen

repo = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(repo))
from app.m5_kb.schema import PUBLIC

binary, scenario = sys.argv[1:]
version = 'a' * 64
schema, rules, current_norm = json.loads((repo / 'rust/search-runtime/src/knowledge/aliases/versions.json').read_text())
norm = current_norm if scenario == "worker" else '6760c72ca892ef1cfe5d9599b380e9b49c3a20187c8b4e85815b7273b520018b'


def encode(obj):
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode()


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def snapshot(v, aliases=True):
    path = public / 'build.db'
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript(PUBLIC)
        db.executemany('INSERT INTO meta VALUES(?,?)', dict(
            kb_version=v, schema=schema, rules_version=rules, norm_version=norm).items())
        db.executescript("""
            INSERT INTO entity VALUES('seed','work'),('recording:1','recording');
            INSERT INTO work VALUES('seed','高达SEED','anime',NULL,NULL);
            INSERT INTO recording VALUES('recording:1','Aurora','aurora',NULL,NULL,'studio');
            INSERT INTO identity VALUES('mb:recording:track','recording:1');
            INSERT INTO proof(proof_id) VALUES('proof');
            INSERT INTO work_recording VALUES('seed','recording:1','op','proof',990);
        """)
        if aliases:
            db.executescript("""
                INSERT INTO alias VALUES('work','seed','zh','高达SEED','高达seed','norm',0,0),
                    ('recording','recording:1','en','Aurora','aurora','norm',0,0);
            """)
    key = digest(path)
    (public / key).mkdir()
    path.chmod(0o400)
    path.rename(public / key / 'work_kb.db')
    (public / 'next').write_bytes(encode(dict(sha256=key, kb_version=v)))
    (public / 'next').replace(public / 'CURRENT')
    return key


class Origin(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    disable_nagle_algorithm = True

    def do_GET(self):
        # A fallback search can never produce a hit. Only rehydrate exact ids.
        ids = parse_qs(urlsplit(self.path).query).get('id', [])
        rows = [dict(id=i, title='Aurora', libraryId=1) for i in ids if i == 'zlast']
        body = encode(rows)
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(body)


@contextmanager
def launch(pin=version):
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        addr = '127.0.0.1:%s' % sock.getsockname()[1]
    env = dict(SONARA_LISTEN_ADDR=addr, SONARA_URL=f'http://127.0.0.1:{origin.server_port}',
               SONARA_STATE_DIR=str(root / 'state'), SONARA_DB_PATH=str(root / 'music.db'),
               SONARA_WORK_KB_DIR=str(public), SONARA_REBIND_DIR=str(work),
               SONARA_POLL_SECONDS='1', M3_LIBRARY_IDS='1', M3_STOCK_VERIFIED_VERSION='0.64.2')
    if pin:
        env['SONARA_WORK_KB_VERSION'] = pin
    with log.open('ab') as output:
        proc = subprocess.Popen([binary], env=env, stderr=output)
    try:
        yield proc, 'http://' + addr
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                assert proc.wait(8) == 0
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()


def read(server, path='/statusz'):
    with urlopen(server[1] + path, timeout=4) as response:
        return json.load(response)


def wait(server, condition):
    state = None
    for _ in range(400):
        assert server[0].poll() is None, log.read_text()
        try:
            state = read(server)
        except OSError:
            pass
        else:
            if state['ready'] and condition(state):
                return state
        time.sleep(.05)
    raise AssertionError((state, log.read_text()[-1000:]))


def shard():
    task, base = job.read_text().splitlines()
    lines = (work / 'tasks' / (task + '.jsonl')).read_bytes().splitlines()
    return json.loads(lines[0]), list(map(json.loads, lines[1:])), work / base


def submit():
    env, tasks, base = shard()
    target = candidates / env['task_digest']
    if scenario == 'worker':
        subprocess.run([sys.executable, '-B', repo / 'scripts/m5/offline_rebind_worker.py',
                        '--job', work, public], check=True)
        return target
    # Standard-library fixture so the locked suite does not require Python matchers.
    candidates.mkdir(exist_ok=True)
    stage = candidates / 'building'
    stage.mkdir()
    key = env['kb_sha256']
    shared = candidates / '.public' / key
    if not shared.exists():
        shutil.copytree(public / key, shared / key)
        shutil.copyfile(public / 'CURRENT', shared / 'CURRENT')
    shutil.copyfile(shared / 'CURRENT', stage / 'CURRENT')
    path = stage / 'bindings.db'
    shutil.copyfile(base, path)
    results = []
    with closing(sqlite3.connect(path)) as db, db:
        db.execute('''CREATE TABLE IF NOT EXISTS album_work(instance,library,song,projection,
            kb_version,wid,relation,confidence,PRIMARY KEY(instance,library,song,projection,
            kb_version,wid,relation))''')
        for t in tasks:
            song = t['song_id']
            hit = scenario == 'batches' and song == 'zlast'
            refs = ('{"works":[{"work_id":"seed","title":"高达SEED","aliases":[],"media_type":"anime",'
                    '"relation":"op","source":"kb","confidence":980}]}') if hit else '{}'
            row = [env['source_instance'], '1', song, t['base_digest'], version,
                   'recording:1' if hit else None, '[]', 'accepted' if hit else 'missing',
                   refs, '[]', 0, 980 if hit else 0, 'und', '', None]
            db.execute('INSERT INTO binding VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)', row)
            results.append(dict(task_id=t['task_id'], base_digest=t['base_digest'], member_digest=None,
                                status='matched' if hit else 'evaluated_empty',
                                result_digest=sha256(encode([[row, None]])).hexdigest()))
    keys = ('source_instance owner_fingerprint kb_version kb_sha256 rules_version norm_version '
            'alias_version base_generation base_visible_seq policy_version task_digest').split()
    bundle = {name: env[name] for name in keys}
    bundle.update(schema='nd-search-bundle/v1', bindings_sha256=digest(path))
    (stage / 'bundle.json').write_bytes(encode(bundle))
    (stage / 'receipt.json').write_bytes(encode(dict(
        schema='nd-search-binding-receipt/v1', results=results, task_digest=target.name,
        bundle_sha256=digest(stage / 'bundle.json'), bindings_sha256=digest(path))))
    stage.rename(target)
    return target


def searchable(server, term):
    # Assert the first ranked result even when optional recall reports a partial page.
    rows = read(server, '/api/song?q=' + term + '&_start=0&_end=1')
    assert [row['id'] for row in rows] == ['zlast'], (rows, read(server)['search_counts'])
    assert read(server)['search_counts']['native_fallback'] == 0


def unchanged(server, first):
    for _ in range(45):
        state = read(server)
        assert state['ready'] and state['generation'] == first['generation'] and not state['errors'], state
        time.sleep(.06)
    searchable(server, 'Aurora')


def rejected_restart(pin):
    with launch(pin) as server:
        assert server[0].wait(8) == 1 and 'HTTP service failed' in log.read_text()


def stale_batches(server, key):
    active = submit()
    bound = wait(server, lambda s: s['kb_version'] == version and s['last_poll'] == 'ok'
                 and job.exists() and shard()[2] == active / 'bindings.db')
    assert music.execute('SELECT count(*) FROM media_file').fetchone() == (769,)
    for index in range(3):
        # Hold the poller between polls until both the output and WAL commit exist.
        server[0].send_signal(signal.SIGSTOP)
        try:
            previous = shard()[0]['base_visible_seq']
            stale = submit()
            with music:
                music.execute("INSERT INTO media_file VALUES(?,'Cloud',1,?,NULL)",
                              (f'wal{index}', f'2026-12-27T10:00:0{index + 1}Z'))
        finally:
            server[0].send_signal(signal.SIGCONT)
        state = wait(server, lambda s: s['last_poll'] == 'ok' and job.exists()
                     and shard()[0]['base_visible_seq'] > previous)
        assert state['generation'] == bound['generation'] and not state['errors'], state
        assert not stale.exists() and not (work / 'tasks' / (stale.name + '.jsonl')).exists()
        assert list(candidates.glob('*/bindings.db')) == [active / 'bindings.db']
        assert digest(active / 'bindings.db') == shard()[0]['base_bindings_sha256']
    final = submit()
    state = wait(server, lambda s: s['generation'] != bound['generation'] and s['last_poll'] == 'ok')
    assert not state['errors'] and not active.exists()
    assert list(candidates.glob('*/bindings.db')) == [final / 'bindings.db']
    assert digest(public / key / 'work_kb.db') == digest(candidates / '.public' / key / key / 'work_kb.db') == key
    with closing(sqlite3.connect(f'file:{final}/bindings.db?mode=ro', uri=True)) as db:
        assert db.execute('SELECT count(*) FROM binding').fetchone() == (512,)


def orphan_restart(key):
    with launch() as server:
        first = wait(server, lambda _: job.exists())
    # Crash after removing a stale task, with another valid job awaiting acceptance.
    queued = submit()
    orphan = candidates / ('d' * 64)
    shutil.copytree(queued, orphan)
    stage = candidates / 'tmpabc_1234'
    stage.mkdir()
    for name in ('CURRENT', 'bindings.db'):
        shutil.copyfile(queued / name, stage / name)
    link = candidates / ('e' * 64)
    link.symlink_to(public, target_is_directory=True)
    with launch() as server:
        state = wait(server, lambda s: s['generation'] != first['generation'] and not job.exists()
                     and not orphan.exists() and not stage.exists())
        assert state['kb_version'] == version and not state['errors']
        assert list(candidates.glob('*/bindings.db')) == [queued / 'bindings.db']
        assert link.is_symlink() and digest(public / key / 'work_kb.db') == key


def rejected_redelivery():
    marker = work / 'REJECTED'
    with launch() as server:
        first = wait(server, lambda _: job.exists())
        candidates.mkdir()
        with closing_fd(candidates) as fd:
            fcntl.flock(fd, fcntl.LOCK_EX)
            target = submit()
            saved = shutil.copytree(target, root / 'redelivery')
            wait(server, lambda _: marker.exists())
            assert target.is_dir() and not job.exists()
        wait(server, lambda _: not target.exists())
        assert marker.read_text() == target.name
    saved.rename(target)
    with launch() as server:
        wait(server, lambda _: not target.exists())
        unchanged(server, first)
        assert not job.exists() and log.read_text().count(target.name) == 1


@contextmanager
def closing_fd(path):
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        yield fd
    finally:
        os.close(fd)


def exercise():
    if scenario == 'orphans':
        return orphan_restart(snapshot(version))
    if scenario == 'redelivery':
        snapshot(version, False)
        return rejected_redelivery()
    key = snapshot(version, scenario != 'aliases')
    current = (public / 'CURRENT').read_bytes()
    with launch() as server:
        first = wait(server, lambda _: job.exists())
        env, tasks, base = shard()
        if scenario == 'stale':
            return stale_batches(server, key)
        if scenario == 'pin':
            snapshot('b' * 64)
            # A fixed A must refuse the new target even with no active bindings yet.
            unchanged(server, first)
            assert not job.exists() and not candidates.exists()
            assert (work / 'tasks' / (env['task_digest'] + '.jsonl')).exists()
            (public / 'CURRENT').write_bytes(current)
            wait(server, lambda _: job.exists())
            assert shard()[0]['task_digest'] == env['task_digest']
            submit()
            bound = wait(server, lambda s: s['kb_version'] == version and not job.exists())
            other = next(p for p in public.iterdir() if p.is_dir() and p.name != key)
            (public / 'CURRENT').write_bytes(encode(dict(sha256=other.name, kb_version='b' * 64)))
            unchanged(server, bound)
        elif scenario == 'base':
            # Keep both a skip-eligible five-key hit and a foreign projection outside the shard.
            base.chmod(0o600)
            with closing(sqlite3.connect(base)) as db, db:
                db.executemany('''INSERT INTO binding(instance,library,song,projection,kb_version,refs)
                    VALUES(?,'1',?,?,?,'{"works":[{}]}')''', [
                    (env['source_instance'], tasks[0]['song_id'], tasks[0]['base_digest'], version),
                    (env['source_instance'], 'outside', '0' * 64, version)])
            base.chmod(0o400)
            unchanged(server, first)
            assert not job.exists() and not candidates.exists()
        elif scenario == 'aliases':
            target = submit()
            marker = work / 'REJECTED'
            wait(server, lambda _: marker.exists())
            assert marker.read_text() == target.name and not job.exists()
            unchanged(server, first)
            assert log.read_text().count(target.name) == 1
        else:
            before = first
            for index in range(4):
                wait(server, lambda _: job.exists())
                assert len(shard()[1]) == (256 if index < 3 else 1)
                target = submit()
                before = wait(server, lambda s: s['generation'] != before['generation'] and s['last_poll'] == 'ok'
                              and not (work / 'tasks' / (target.name + '.jsonl')).exists()
                              and list(candidates.glob('*/bindings.db')) == [target / 'bindings.db'])
                assert before['kb_version'] == version and not before['errors']
                assert len(list(candidates.rglob('work_kb.db'))) == 1
                assert len(list((root / 'state/index/generations').iterdir())) <= 2
                assert digest(public / key / 'work_kb.db') == key
                # One initial inventory plus the current rebind. Full stage and
                # shadow documents dwarf the receipts, which remain durable.
                state_dir = root / 'state'
                assert len(list(state_dir.glob('outbox-*'))) == 2
                assert len([p for p in state_dir.iterdir() if p.is_file()
                            and len(p.name) == 64 and p.stat().st_size > 100_000]) == 4
            with closing(sqlite3.connect(f'file:{target}/bindings.db?mode=ro', uri=True)) as db:
                assert db.execute('SELECT count(*),count(rid) FROM binding').fetchone() == (769, 1)
            searchable(server, '%E9%AB%98%E8%BE%BEseed')
    if scenario == 'pin':
        rejected_restart(version)
        rejected_restart('b' * 64)
        (public / 'CURRENT').write_bytes(current)
        with launch() as server:
            wait(server, lambda s: s['generation'] == bound['generation'])
    if scenario == 'aliases':
        with launch() as server:
            wait(server, lambda s: s['generation'] == first['generation'])
            unchanged(server, first)
            assert log.read_text().count(target.name) == 1
    if scenario in ('batches', 'worker'):
        with launch() as server:
            state = wait(server, lambda s: s['last_poll'] == 'ok')
            assert state['generation'] == before['generation'] and not job.exists(), state
            searchable(server, '%E9%AB%98%E8%BE%BEseed')
            print('4 batches, 769 rows, one shared public DB, one active binding, recovered', state['generation'])


with tempfile.TemporaryDirectory() as folder, ThreadingHTTPServer(('127.0.0.1', 0), Origin) as origin:
    os.umask(0o077)
    threading.Thread(target=origin.serve_forever, daemon=True).start()
    root = Path(folder)
    public, work, log = root / 'snapshot', root / 'rebind', root / 'log'
    candidates, job = work / 'candidates', work / 'JOB'
    public.mkdir()
    with closing(sqlite3.connect(root / 'music.db')) as music:
        music.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE property(key,value);
            INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1');
            CREATE TABLE library(id INTEGER PRIMARY KEY);
            INSERT INTO library VALUES(1);
            CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at,recording_mbid);
            CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at);
            CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at);
            CREATE INDEX songs ON media_file(updated_at,id);
            CREATE INDEX artists ON artist(updated_at,id);
            CREATE INDEX albums ON album(updated_at,id);
            INSERT INTO media_file VALUES('zlast','Aurora',1,'2026-12-27T10:00:00Z','track');
        """)
        if scenario == 'base':
            music.execute("INSERT INTO media_file VALUES('other','Cloud',1,'2026-12-27T10:00:00Z',NULL)")
            music.commit()
        if scenario in ('batches', 'worker'):
            music.executemany("INSERT INTO media_file VALUES(?,'Cloud',1,'2026-12-27T10:00:00Z',NULL)",
                              [(f's{i:04}',) for i in range(768)])
            music.commit()
        if scenario == 'stale':
            music.executemany("INSERT INTO media_file VALUES(?,'Cloud',1,'2026-12-27T10:00:00Z',NULL)",
                              [(f's{i:04}',) for i in range(768)])
            music.commit()
        try:
            exercise()
        except BaseException:
            if log.exists():
                print(log.read_text()[-1500:], file=sys.stderr)
            raise
