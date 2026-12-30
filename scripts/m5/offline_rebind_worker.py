"""Consume one Rust JSONL shard (envelope first), leaving ACK to the publisher.

Usage: offline_rebind_worker.py SHARD SNAPSHOT BASE_BINDINGS CANDIDATE_ROOT
Optional --facts points to a local object keyed by album task id, each value
containing fact_version and a list of cleaned FactSet objects under facts.
Without --facts, v1 album tasks resolve only against this shard's pinned KB.
"""

import argparse
import fcntl
import json
import os
import re
import shutil
import sys
import tempfile
from contextlib import closing
from hashlib import sha256
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from app.m4_sync import docs
from app.m5_kb.bindings import Bindings, projection_key
from app.m5_kb.build import checksum, offline, open_kb
from app.m5_kb.m6_album import POLICY_VERSION, album_member_digest, resolve_album
from app.m5_kb.m6_contract import CONTRACT_VERSION, AlbumSeed, FactSet
from app.m5_kb.m6_discovery.recall import recall, snapshot_facts
from app.m5_kb.match import Song
from app.m5_kb.delta import emit_delta_bundle
from app.m5_kb.supplement import rebind_local

DIGESTS = "owner_fingerprint kb_sha256 rules_version norm_version alias_version base_bindings_sha256".split()
COUNTERS = "base_logical_revision base_physical_revision base_visible_seq authorization_epoch deletion_epoch".split()
LABELS = "source_key source_instance base_generation policy_version kb_version".split()
MANIFEST = "source_instance owner_fingerprint kb_version kb_sha256 rules_version norm_version alias_version base_generation base_visible_seq policy_version task_digest".split()
MEMBER = {"library", "song_id", "song", "doc"}
WHERE = "WHERE instance=? AND library=? AND song=? AND projection=? AND kb_version=?"


def require(condition):
    if not condition:
        raise ValueError("invalid binding shard or snapshot")


def encode(value):
    return json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode()


def digest(value):
    return sha256(encode(value)).hexdigest()


def unique(pairs):
    result = dict(pairs)
    require(len(pairs) == len(result))
    return result


def valid_hash(value):
    return isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value)


def validate_member(member, identity, album_id):
    doc, fields = member["doc"], member["song"]
    require(set(fields) == set(Song.__dataclass_fields__))
    song = Song(**fields)
    require(song.authorized is True and song.deleted is False)
    require(song.sample_correct is None or type(song.sample_correct) is bool)
    for field in ("disc", "track", "duration_ms", "year"):
        if field in ("disc", "track") or fields[field] is not None:
            require(docs.unsigned(fields[field]))
    for field in ("title", "artist", "album", "recording_id", "artist_id", "catalog", "locale"):
        require(docs.valid_text(fields[field], False))
    require(song.version in (*docs.VERSIONS, "unknown", "studio"))
    key = projection_key(identity["source_instance"], doc, identity["kb_version"])
    require((key.library, key.song) == (member["library"], member["song_id"]))
    targets = [edge["to"] for edge in doc["edges"] if edge["role"] == "album"]
    require(targets == ([] if album_id is None else [{"kind": "album", "id": album_id}]))
    return key


def members(task):
    return task["members"] if task["kind"] == "album" else [task]


def validate_task(task, identity):
    if task["kind"] == "binding":
        require(
            set(task)
            == MEMBER
            | set(
                "kind task_id entity_instance base_digest authorized deleted isolation_state album_id member_digest".split()
            )
        )
        require(
            task["authorized"] is True
            and task["deleted"] is False
            and task["isolation_state"] == "V"
        )
        require(
            task["member_digest"] is None
            or (task["album_id"] and valid_hash(task["member_digest"]))
        )
        key = validate_member(task, identity, task["album_id"])
        require(
            task["entity_instance"] == task["doc"]["instance"]
            and key.projection == task["base_digest"]
        )
    else:
        require(
            task["kind"] == "album"
            and set(task)
            == set(
                "kind task_id library album_id album_instance source_rev member_digest fact_version album_policy_version seed members flags".split()
            )
        )
        require(set(task["seed"]) == set(AlbumSeed.__dataclass_fields__))
        seed = AlbumSeed(**task["seed"])
        require(
            task["album_policy_version"] == POLICY_VERSION
            and task["flags"] == []
            and task["seed"]["flags"] == []
        )
        require(
            all(
                docs.valid_text(task[key])
                for key in ("album_instance", "source_rev", "fact_version")
            )
        )
        require(
            seed.instance == identity["source_instance"] and seed.source_rev == task["source_rev"]
        )
        require(seed.library == task["library"] and seed.album_id == task["album_id"])
        require(
            docs.valid_text(seed.public_title, False)
            and (seed.year is None or docs.unsigned(seed.year))
        )
        require(task["members"] and isinstance(task["members"], list))
        for member in task["members"]:
            require(set(member) == MEMBER and member["library"] == task["library"])
            validate_member(member, identity, seed.album_id)
        require(seed.member_digest == task["member_digest"] == album_member_digest(task["members"]))
    require(
        task["task_id"]
        == digest([identity, {key: value for key, value in task.items() if key != "task_id"}])
    )


def load(path):
    raw = path.read_bytes()
    header, payload = raw.split(b"\n", 1)
    envelope = json.loads(header, object_pairs_hook=unique)
    require(encode(envelope) == header and envelope["schema"] == "nd-search-binding-tasks/v1")
    identity = {key: envelope[key] for key in DIGESTS + COUNTERS + LABELS}
    require(
        set(envelope)
        == set(identity) | {"schema", "shard_id", "task_count", "payload_sha256", "task_digest"}
    )
    require(all(valid_hash(identity[key]) for key in DIGESTS))
    require(all(docs.unsigned(identity[key]) for key in COUNTERS))
    require(all(docs.valid_text(identity[key]) for key in LABELS))
    require(
        envelope["payload_sha256"] == sha256(payload).hexdigest()
        and docs.valid_text(envelope["shard_id"])
    )
    require(
        envelope["task_digest"]
        == digest({key: value for key, value in envelope.items() if key != "task_digest"})
    )
    require(payload.endswith(b"\n"))
    tasks = [json.loads(line, object_pairs_hook=unique) for line in payload[:-1].split(b"\n")]
    require(type(envelope["task_count"]) is int and len(tasks) == envelope["task_count"])
    require(payload == b"".join(encode(task) + b"\n" for task in tasks))
    previous = ""
    seen = set()
    for task in tasks:
        validate_task(task, identity)
        require(task["task_id"] > previous)
        previous = task["task_id"]
        for member in members(task):
            key = member["library"], member["song_id"]
            require(key not in seen)
            seen.add(key)
    return envelope, tasks


def result(db, instance, task):
    values = []
    status = "evaluated_empty"
    for member in members(task):
        key = db.key(instance, member["doc"])
        (row,) = db.db.execute("SELECT * FROM binding " + WHERE, key.values())
        album = db.db.execute("SELECT * FROM album_work " + WHERE, key.values()).fetchone()
        db._read(row)
        values.append([list(row), list(album) if album else None])
        if row["rid"] or album:
            status = "matched"
        elif row["reason"] not in ("missing", "unconfirmed") and status != "matched":
            status = "rejected"
    return dict(
        task_id=task["task_id"],
        status=status,
        base_digest=task.get("base_digest", task["member_digest"]),
        member_digest=task["member_digest"],
        result_digest=digest(values),
    )


def bind(stage, snapshot, envelope, tasks, facts):
    instance = envelope["source_instance"]
    with closing(open_kb(snapshot)) as kb, closing(Bindings(stage / "bindings.db", kb)) as db:
        meta = dict(kb.execute("SELECT * FROM meta"))
        require(
            all(
                meta[key] == envelope[key]
                for key in ("kb_version", "rules_version", "norm_version")
            )
        )
        db.update(
            instance,
            ((task["doc"], Song(**task["song"])) for task in tasks if task["kind"] == "binding"),
        )
        local = None
        for task in tasks:
            if task["kind"] != "album":
                continue
            seed = AlbumSeed(**task["seed"])
            if facts is None:
                require(task["fact_version"] == CONTRACT_VERSION)
                if local is None:
                    local = snapshot_facts(kb)
                candidates, _ = recall(seed, local_facts=local, cache=None,
                                       bangumi_client=None, tmdb_client=None)
            else:
                entry = facts[task["task_id"]]
                require(entry["fact_version"] == task["fact_version"])
                candidates = [FactSet(**item) for item in entry["facts"]]
            decision = resolve_album(
                candidates,
                seed,
                task["members"],
                kb=kb,
                fact_version=task["fact_version"],
                policy_version=task["album_policy_version"],
                member_digest=task["member_digest"],
            )
            db.update_with_album(
                instance,
                (
                    (member["doc"], Song(**member["song"]), decision, task["library"])
                    for member in members(task)
                ),
            )
        require(db.db.execute("PRAGMA quick_check").fetchone()[0] == "ok")
        return [result(db, instance, task) for task in tasks]


def copy_snapshot(source, target, expected):
    require(source.resolve(strict=True) == source.absolute() and source.is_file())
    before = source.stat()
    for suffix in ("-wal", "-shm", "-journal"):
        require(not os.path.lexists(str(source) + suffix))
    shutil.copyfile(source, target)
    with target.open("rb") as stream:
        require(stream.read(20)[18:] == b"\x01\x01")
    require(checksum(target) == expected)
    for suffix in ("-wal", "-shm", "-journal"):
        require(not os.path.lexists(str(source) + suffix))
    after = source.stat()
    require(
        all(
            getattr(before, key) == getattr(after, key)
            for key in ("st_dev", "st_ino", "st_size", "st_mtime_ns")
        )
    )


def sync(path):
    handle = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)


def publish(args, envelope, tasks, facts):
    args.output = args.output.absolute()
    args.output.mkdir(mode=0o700, exist_ok=True)
    require(
        args.output.resolve() == args.output.absolute() and args.output.stat().st_mode & 0o077 == 0
    )
    sync(args.output.parent)
    # The publisher takes the exclusive directory lock before retiring old bases.
    handle = os.open(args.output, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(handle, fcntl.LOCK_EX)
        if args.job:
            require(args.shard.is_file() and job_matches(args, envelope))
        return publish_locked(args, envelope, tasks, facts)
    finally:
        os.close(handle)


def job_matches(args, envelope):
    root = args.output.parent
    return (root / "JOB").read_text(encoding="ascii").splitlines() == [
        envelope["task_digest"], str(args.bindings.relative_to(root))
    ]


def shared_snapshot(args, envelope):
    # One sealed, content-addressed copy per public version, even across mounts.
    key = envelope["kb_sha256"]
    current = args.snapshot / "CURRENT"
    require(current.resolve(strict=True) == current.absolute())
    pointer = json.loads(current.read_bytes(), object_pairs_hook=unique)
    require(pointer == dict(sha256=key, kb_version=envelope["kb_version"]))
    shared = args.output / ".public"
    shared.mkdir(mode=0o700, exist_ok=True)
    require(shared.resolve(strict=True) == shared and shared.stat().st_mode & 0o077 == 0)
    sync(args.output)
    target = shared / key
    if not os.path.lexists(target):
        with tempfile.TemporaryDirectory(dir=shared) as name:
            stage = Path(name)
            public = stage / key
            public.mkdir(mode=0o700)
            copy_snapshot(args.snapshot / key / "work_kb.db", public / "work_kb.db", key)
            (stage / "CURRENT").write_bytes(encode(pointer))
            for path in (stage / "CURRENT", public / "work_kb.db"):
                path.chmod(0o400)
                sync(path)
            sync(public)
            sync(stage)
            stage.rename(target)
        sync(shared)
    db = target / key / "work_kb.db"
    require(db.resolve(strict=True) == db and db.stat().st_mode & 0o222 == 0)
    require((target / "CURRENT").resolve(strict=True) == target / "CURRENT")
    require((target / "CURRENT").read_bytes() == encode(pointer))
    return target


def publish_locked(args, envelope, tasks, facts):
    target = args.output / envelope["task_digest"]
    snapshot = shared_snapshot(args, envelope)
    with tempfile.TemporaryDirectory(dir=args.output) as name:
        stage = Path(name)
        (stage / "CURRENT").write_bytes((snapshot / "CURRENT").read_bytes())
        copy_snapshot(args.bindings, stage / "bindings.db", envelope["base_bindings_sha256"])
        results = bind(stage, snapshot, envelope, tasks, facts)
        bundle = {key: envelope[key] for key in MANIFEST}
        bundle.update(schema="nd-search-bundle/v1", bindings_sha256=checksum(stage / "bindings.db"))
        (stage / "bundle.json").write_bytes(encode(bundle))
        receipt = dict(
            schema="nd-search-binding-receipt/v1",
            task_digest=target.name,
            bundle_sha256=digest(bundle),
            bindings_sha256=bundle["bindings_sha256"],
            results=results,
        )
        (stage / "receipt.json").write_bytes(encode(receipt))
        for path in stage.rglob("*"):
            if path.is_file():
                path.chmod(0o400)
                sync(path)
        sync(stage)
        try:
            if os.path.lexists(target):
                raise FileExistsError(target)
            stage.rename(target)
        except OSError:
            if not target.is_dir():
                raise
            require(target.resolve() == target.absolute())
            require(
                {path.relative_to(stage) for path in stage.rglob("*")}
                == {path.relative_to(target) for path in target.rglob("*")}
            )
            for path in stage.rglob("*"):
                if path.is_file():
                    old = target / path.relative_to(stage)
                    require(old.resolve() == old.absolute() and checksum(path) == checksum(old))
        sync(args.output)
    return target


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("shard", "snapshot", "bindings", "output"):
        parser.add_argument(key, nargs="?", type=Path)
    parser.add_argument("--facts", type=Path)
    parser.add_argument("--diff-from", type=Path)
    parser.add_argument("--emit-delta-bundle", type=Path)
    parser.add_argument("--local-library", action="store_true",
                        help="SHARD is a local base JSON/JSONL/SQLite export; OUTPUT is a new bindings.db")
    parser.add_argument("--source-instance")
    parser.add_argument("--library")
    parser.add_argument("--job", action="store_true", help="use the Sonara job in REBIND_DIR SNAPSHOT")
    args = parser.parse_args(argv)
    if bool(args.diff_from) != bool(args.emit_delta_bundle):
        parser.error("--diff-from and --emit-delta-bundle must be used together")
    if args.local_library:
        if not all((args.shard, args.snapshot, args.bindings, args.output,
                    args.source_instance, args.library)) or args.job or args.facts:
            parser.error("local mode requires BASE_DOCS SNAPSHOT OLD_BINDINGS NEW_BINDINGS --source-instance --library")
        with closing(open_kb(args.snapshot)) as kb:
            pointer = json.loads((args.snapshot / "CURRENT").read_bytes())
            rebind_local(args.snapshot / pointer["sha256"] / "work_kb.db", args.bindings,
                         args.shard, args.output, source_instance=args.source_instance, library=args.library)
            if args.diff_from:
                emit_delta_bundle(args.diff_from, args.output, args.emit_delta_bundle,
                                  source_instance=args.source_instance, library=args.library,
                                  kb_version=pointer["kb_version"], kb=kb)
        print(args.output)
        return
    if args.job:
        if not args.shard or not args.snapshot or args.bindings or args.output:
            parser.error("expected --job REBIND_DIR SNAPSHOT")
        root = args.shard.absolute()
        job = root / "JOB"
        if not job.exists():
            print("No Sonara rebind job is ready yet.")
            return
        require(root.resolve(strict=True) == root and root.stat().st_mode & 0o077 == 0)
        require(job.resolve(strict=True) == job and job.is_file() and job.stat().st_size < 256)
        task, base = job.read_text(encoding="ascii").splitlines()
        require(re.fullmatch(r"[a-f0-9]{64}", task) is not None)
        require(base == "empty.db" or re.fullmatch(r"candidates/[a-f0-9]{64}/bindings.db", base) is not None)
        args.shard = root / "tasks" / f"{task}.jsonl"
        args.bindings = root / base
        args.output = root / "candidates"
    if args.shard is None:
        return
    require(args.shard.resolve(strict=True) == args.shard.absolute() and args.shard.is_file())
    if not args.shard.stat().st_size:
        return
    if not all((args.snapshot, args.bindings, args.output)):
        parser.error("expected SHARD SNAPSHOT BASE_BINDINGS CANDIDATE_ROOT")
    envelope, tasks = load(args.shard)
    libraries = {member["library"] for task in tasks for member in members(task)}
    if args.diff_from:
        require(len(libraries) == 1)
    facts = json.loads(args.facts.read_bytes(), object_pairs_hook=unique) if args.facts else None
    require(not args.facts or isinstance(facts, dict))
    target = publish(args, envelope, tasks, facts)
    if args.diff_from:
        with closing(open_kb(args.snapshot)) as kb:
            emit_delta_bundle(args.diff_from, target / "bindings.db", args.emit_delta_bundle,
                              source_instance=envelope["source_instance"], library=next(iter(libraries)),
                              kb_version=envelope["kb_version"], kb=kb)
    print(target)


if __name__ == "__main__":
    os.umask(0o077)
    with offline():
        main()
