use super::sqlite::Connection;
use super::*;
use serde_json::json;
use std::{
    fs,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    process::Command,
};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "bundle-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn identity() -> Identity {
    Identity {
        source_key: "key".into(),
        source_instance: "source".into(),
        owner_fingerprint: sha("owner"),
        base_generation: "gen".into(),
        base_logical_revision: LogicalRevision(10),
        base_physical_revision: PhysicalRevision(14),
        base_visible_seq: VisibleSeq(120),
        authorization_epoch: AuthEpoch(7),
        deletion_epoch: DeletionEpoch(3),
        policy_version: "v1".into(),
        kb_version: sha("version"),
        kb_sha256: sha("kb"),
        rules_version: sha("rules"),
        norm_version: sha("norm"),
        alias_version: sha("alias"),
        base_bindings_sha256: sha("base"),
    }
}
fn task(index: usize) -> Task {
    let id = format!("s{index}");
    let doc: Doc = serde_json::from_value(json!({"key":{"kind":"song",
            "id":id},
            "library":"1",
            "instance":"track",
            "name":"水の証",
            "aliases":[],
            "genres":[],
            "year":null,
            "duration_ms":null,
            "version":"studio",
            "mbid":null,
            "isrc":null,
            "edges":[]}))
    .unwrap();
    let song = serde_json::from_value(json!({"title":doc.name,
            "artist":"",
            "album":"",
            "recording_id":"",
            "artist_id":"",
            "catalog":"",
            "disc":0,
            "track":0,
            "year":null,
            "duration_ms":null,
            "version":"studio",
            "authorized":true,
            "deleted":false,
            "locale":"ja",
            "sample_correct":null}))
    .unwrap();
    Task::Binding(Box::new(BindingTask {
        task_id: String::new(),
        base_digest: crate::projection_sha256(&doc).unwrap(),
        entity_instance: doc.instance.clone(),
        authorized: true,
        deleted: false,
        isolation_state: "V".into(),
        album_id: None,
        member_digest: None,
        member: Member {
            doc,
            song,
            song_id: id,
            library: "1".into(),
        },
    }))
}
#[test]
fn queue_restart_and_idempotence() {
    let temp = Temp::new();
    let path = temp.0.join("queue");
    for count in [127, 128, 129] {
        let queue = TaskQueue::open(&path).unwrap();
        let mut tasks: Vec<_> = (0..count).map(task).collect();
        let shard = queue.enqueue(identity(), tasks.clone()).unwrap();
        tasks.push(task(0));
        tasks.reverse();
        assert_eq!(queue.enqueue(identity(), tasks).unwrap(), shard);
        assert_eq!(shard.tasks.len(), count);
        drop(queue);
        let file =
            fs::File::open(path.join(format!("{}.jsonl", shard.envelope.task_digest))).unwrap();
        file.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(86400))
            .unwrap();
        let queue = TaskQueue::open(&path).unwrap();
        assert_eq!(queue.load(&shard.envelope.task_digest).unwrap(), shard);
        let mut changed = shard.tasks.clone();
        let Task::Binding(first) = &mut changed[0] else {
            unreachable!()
        };
        first.member.song.artist = "other".into();
        assert!(queue.enqueue(identity(), changed).is_err());
    }
    use search_sidecar::{recall::Engine, Retrieval};
    let doc = task(0).members()[0].doc.clone();
    let engine = Engine::memory(vec![doc.clone()]).unwrap();
    let reply = engine
        .search(wire::Search {
            v: 1,
            rid: "0".repeat(32),
            budget_ms: 100,
            lease: "lease".into(),
            gen: "g".into(),
            min_seq: 0,
            libraries: vec![doc.library],
            kinds: vec![Kind::Song],
            q: doc.name,
            filters: wire::Filter {
                ids: vec![],
                genres: vec![],
                year_min: None,
                year_max: None,
            },
            limit: 10,
            semantic_mode: wire::SemanticMode::Off,
        })
        .unwrap();
    assert_eq!(reply.hits[0].key, doc.key);
    assert_eq!(TaskQueue::open(&path).unwrap().pending().unwrap().len(), 3);
}
fn proof(_task: &AlbumTask, member: &Member) -> Option<AlbumProof> {
    Some(AlbumProof {
        wid: "work0".into(),
        score: 900,
        runner: 750,
        required_components: true,
        eligible: member.song_id == "extra",
    })
}
#[test]
fn edge_limits() {
    let temp = Temp::new();
    let path = temp.0.join("public.db");
    Connection::fixture(
        &path,
        "CREATE TABLE work(wid,title,media_type);
        CREATE TABLE recording(rid); INSERT INTO recording VALUES('recording');
        CREATE TABLE person(pid,name); CREATE TABLE credit(pid,rid,role,confidence);
        CREATE TABLE work_recording(wid,rid,relation,confidence);
        CREATE TABLE alias(entity_id,form,raw,priority,locale);
        CREATE TABLE override_rule(selector,target,relation,action)",
    );
    for size in 1..=33 {
        Connection::fixture(
            &path,
            &format!(
                "INSERT INTO work VALUES('w{size}','Title','anime');
            INSERT INTO person VALUES('p{size}','Name');
            INSERT INTO work_recording VALUES('w{size}','recording','op',900);
            INSERT INTO credit VALUES('p{size}','recording','composer',950)"
            ),
        );
        if size >= 31 {
            let db = Connection::immutable(&path).unwrap();
            let count = size.min(32);
            assert_eq!(
                projection::project_fixture(&db, &task(1).members()[0]).unwrap(),
                (count, count, 2 * (size - count))
            );
        }
    }
}

#[test]
fn album_limits() {
    for (score, runner, ok) in [(899, 0, false), (900, 751, false), (900, 750, true)] {
        assert_eq!(
            AlbumProof {
                wid: "w".into(),
                score,
                runner,
                required_components: true,
                eligible: true
            }
            .qualifies(),
            ok
        );
    }
}
fn manifest(shard: &Shard, bindings_sha256: String) -> BundleManifest {
    let identity = &shard.envelope.identity;
    BundleManifest {
        schema: crate::BundleSchema::V1,
        source_instance: identity.source_instance.clone(),
        owner_fingerprint: identity.owner_fingerprint.clone(),
        kb_version: identity.kb_version.clone(),
        kb_sha256: identity.kb_sha256.clone(),
        rules_version: identity.rules_version.clone(),
        norm_version: identity.norm_version.clone(),
        alias_version: identity.alias_version.clone(),
        base_generation: identity.base_generation.clone(),
        base_visible_seq: identity.base_visible_seq,
        policy_version: identity.policy_version.clone(),
        task_digest: shard.envelope.task_digest.clone(),
        bindings_sha256,
    }
}
fn public_sql() -> String {
    let identity = identity();
    format!("CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT);INSERT INTO meta VALUES('schema','{PUBLIC_SCHEMA}'),('kb_version','{}'),('rules_version','{}'),('norm_version','{}');CREATE TABLE work(wid TEXT PRIMARY KEY,parent_wid TEXT REFERENCES work);
    CREATE TABLE proof(proof_id TEXT PRIMARY KEY);
    CREATE TABLE work_recording(wid TEXT,rid TEXT,relation TEXT,proof_id TEXT,confidence INTEGER);",identity.kb_version,identity.rules_version,identity.norm_version)
}
#[test]
fn public_metadata_and_closure() {
    let temp = Temp::new();
    let path = temp.0.join("kb");
    let manifest = manifest(
        &Shard::new(identity(), vec![task(1)]).unwrap(),
        sha("private"),
    );
    Connection::fixture(&path, &public_sql());
    for size in 1..=25 {
        let parent = if size == 1 { "NULL" } else { "'1'" };
        Connection::fixture(
            &path,
            &format!("INSERT INTO work VALUES('{size}',{parent})"),
        );
        if size >= 23 {
            assert_eq!(
                projection::public(&Connection::immutable(&path).unwrap(), &manifest).is_ok(),
                size <= 24
            );
        }
    }
    Connection::fixture(&path, "DELETE FROM work");
    for key in ["schema", "rules_version", "norm_version", "kb_version"] {
        Connection::fixture(
            &path,
            &format!("UPDATE meta SET value='bad' WHERE key='{key}'"),
        );
        assert!(projection::public(&Connection::immutable(&path).unwrap(), &manifest).is_err());
        fs::remove_file(&path).unwrap();
        Connection::fixture(&path, &public_sql());
    }
    Connection::fixture(&path, "DELETE FROM meta WHERE key='rules_version'");
    assert!(projection::public(&Connection::immutable(&path).unwrap(), &manifest).is_err());
}
fn write(path: &Path, value: impl Serialize) {
    fs::write(path, canonical(value).unwrap()).unwrap();
}
fn hash(path: &Path) -> String {
    sha(fs::read(path).unwrap())
}
const TABLES: &str = "CREATE TABLE binding(instance TEXT,library TEXT,song TEXT,
projection TEXT,kb_version TEXT,rid TEXT,scores TEXT,reason TEXT,refs TEXT,
slots TEXT,truncated INTEGER,confidence INTEGER,locale TEXT,missing TEXT,sample INTEGER,
PRIMARY KEY(instance,library,song,projection,kb_version));
CREATE TABLE album_work(instance TEXT,library TEXT,song TEXT,projection TEXT,kb_version TEXT,wid TEXT,relation TEXT,confidence INTEGER,
PRIMARY KEY(instance,library,song,projection,kb_version,wid,relation));";
#[test]
fn rejection_matrix() {
    let temp = Temp::new();
    let root = &temp.0;
    let base = root.join("base.db");
    let public = root.join("work_kb.db");
    Connection::fixture(&public, &public_sql());
    Connection::fixture(&base, TABLES);
    let mut identity = identity();
    identity.kb_sha256 = hash(&public);
    identity.base_bindings_sha256 = hash(&base);
    let queue = TaskQueue::open(&root.join("queue")).unwrap();
    let shard = queue.enqueue(identity.clone(), vec![task(1)]).unwrap();
    let id = &shard.envelope.task_digest;
    let candidate = root.join(id);
    let kb = candidate.join(&identity.kb_sha256);
    fs::create_dir_all(&kb).unwrap();
    fs::rename(public, kb.join("work_kb.db")).unwrap();
    let current = candidate.join("CURRENT");
    write(
        &current,
        json!({"sha256":identity.kb_sha256,"kb_version":identity.kb_version}),
    );
    let path = candidate.join("bindings.db");
    fs::copy(&base, &path).unwrap();
    let Task::Binding(binding) = &shard.tasks[0] else {
        unreachable!()
    };
    let key = &binding.base_digest;
    let version = &identity.kb_version;
    Connection::fixture(&path,&format!("INSERT INTO binding VALUES('source','1','s1','{key}','{version}',NULL,'[]','missing','{{}}','[]',0,0,'ja','artist,album,duration_ms,year',NULL)"));
    let row = json!([
        "source",
        "1",
        "s1",
        key,
        version,
        null,
        "[]",
        "missing",
        "{}",
        "[]",
        0,
        0,
        "ja",
        "artist,album,duration_ms,year",
        null
    ]);
    let bundle = candidate.join("bundle.json");
    let receipt = candidate.join("receipt.json");
    let seal = |owner: &str| {
        let mut manifest = manifest(&shard, hash(&path));
        manifest.owner_fingerprint = owner.into();
        write(&bundle, &manifest);
        write(
            &receipt,
            json!({"schema":"nd-search-binding-receipt/v1",
            "task_digest":id,
            "bundle_sha256":hash(&bundle),
            "bindings_sha256":hash(&path),
            "results":[{"task_id":binding.task_id,
            "base_digest":key,
            "member_digest":null,
            "status":"evaluated_empty",
            "result_digest":digest(json!([[row,null]])).unwrap()}]}),
        );
    };
    seal(&identity.owner_fingerprint);
    let verifier = CandidateVerifier {
        root,
        queue: &queue,
        base_bindings: &base,
        rules_version: &identity.rules_version,
        norm_version: &identity.norm_version,
        album_proof: &proof,
    };
    let verify = || verifier.verify(id, &shard);
    for directory in [&candidate, &kb] {
        let extra = directory.join("extra.txt");
        fs::write(&extra, "unexpected").unwrap();
        assert!(matches!(verify(), Err(Error::Invalid)));
        fs::remove_file(&extra).unwrap();
        fs::create_dir(&extra).unwrap();
        assert!(matches!(verify(), Err(Error::Invalid)));
        fs::remove_dir(&extra).unwrap();
        symlink(&bundle, &extra).unwrap();
        assert!(matches!(verify(), Err(Error::Invalid)));
        fs::remove_file(&extra).unwrap();
    }
    let checked = verify().unwrap();
    assert_eq!(checked.receipt.results[0].status, Status::EvaluatedEmpty);
    for field in serde_json::to_value(&identity)
        .unwrap()
        .as_object()
        .unwrap()
        .keys()
    {
        let mut changed = serde_json::to_value(&identity).unwrap();
        changed[field] = if changed[field].is_number() {
            json!(999)
        } else {
            json!(sha("changed"))
        };
        let mut live = shard.clone();
        live.envelope.identity = serde_json::from_value(changed).unwrap();
        assert!(matches!(checked.recheck(&queue, &live), Err(Error::Stale)));
    }
    for (field, value) in [
        ("library", json!("2")),
        ("entity_instance", json!("changed")),
        ("base_digest", json!(sha("title"))),
        ("album_id", json!("new")),
        ("member_digest", json!(sha("members"))),
        ("deleted", json!(true)),
        ("authorized", json!(false)),
        ("isolation_state", json!("D")),
        ("isolation_state", json!("P")),
        ("isolation_state", json!("S")),
    ] {
        let mut live = shard.clone();
        let mut value_task = serde_json::to_value(&live.tasks[0]).unwrap();
        value_task[field] = value;
        live.tasks[0] = serde_json::from_value(value_task).unwrap();
        assert!(verifier.verify(id, &live).is_err());
    }
    let restarted = TaskQueue::open(&root.join("queue")).unwrap();
    let mut deleted = shard.clone();
    deleted.tasks.clear();
    deleted.envelope.identity.deletion_epoch = DeletionEpoch(4);
    assert!(checked.recheck(&restarted, &deleted).is_err());
    let mut live = shard.clone();
    let Task::Binding(changed) = &mut live.tasks[0] else {
        unreachable!()
    };
    changed.member.doc.instance = "new".into();
    assert!(checked.recheck(&queue, &live).is_err());
    assert!(verifier.verify("../escape", &shard).is_err());
    for suffix in ["wal", "shm", "journal"] {
        let side = candidate.join(format!("bindings.db-{suffix}"));
        fs::write(&side, "pending").unwrap();
        assert!(verify().is_err());
        fs::remove_file(side).unwrap();
    }
    assert!(checked.recheck(&queue, &shard).is_err());
    let saved = root.join("old");
    fs::rename(&path, &saved).unwrap();
    symlink(&saved, &path).unwrap();
    assert!(verify().is_err());
    fs::remove_file(&path).unwrap();
    fs::rename(saved, &path).unwrap();
    seal(&sha("wrong"));
    assert!(verify().is_err());
    seal(&identity.owner_fingerprint);
    let raw = fs::read(&current).unwrap();
    write(
        &current,
        json!({"sha256":sha("wrong"),"kb_version":version}),
    );
    assert!(verify().is_err());
    fs::write(&current, raw).unwrap();
    for results in [
        json!([]),
        json!([checked.receipt.results[0], checked.receipt.results[0]]),
    ] {
        let mut altered = serde_json::to_value(&checked.receipt).unwrap();
        altered["results"] = results;
        write(&receipt, altered);
        assert!(verify().is_err());
    }
    let original = fs::read(&path).unwrap();
    for mutation in [
        "UPDATE binding SET rid='ghost',confidence=950,reason='accepted'",
        "UPDATE binding SET slots='[[\"p\",\"composer\",849]]'",
        "UPDATE binding SET truncated=1",
        "UPDATE binding SET kb_version='old'",
        "UPDATE binding SET projection='other'",
        "ALTER TABLE album_work RENAME COLUMN wid TO bad",
        "INSERT INTO binding SELECT instance,library,'extra',projection,kb_version,rid,scores,reason,refs,slots,truncated,confidence,locale,missing,sample FROM binding",
        "INSERT INTO binding SELECT instance,library,song,'another',kb_version,rid,scores,reason,refs,slots,truncated,confidence,locale,missing,sample FROM binding",
    ] {
        Connection::fixture(&path, mutation);
        seal(&identity.owner_fingerprint);
        assert!(verify().is_err(), "{mutation}");
        fs::write(&path, &original).unwrap();
    }
    seal(&identity.owner_fingerprint);
    verify().unwrap();
    let sealed = root.join(format!("queue/{id}.jsonl"));
    let bytes = fs::read_to_string(&sealed).unwrap();
    for altered in [
        bytes.replacen("{", "{\"schema\":\"fake\",", 1),
        bytes.replace("水の証", "changed"),
        bytes.replace("\"task_count\":1", "\"task_count\":2"),
    ] {
        fs::write(&sealed, altered).unwrap();
        assert!(queue.load(id).is_err());
    }
    fs::remove_file(sealed).unwrap();
    assert!(verify().is_err());
}

#[test]
#[ignore = "requires offline Python matching dependencies"]
fn python_interop() {
    let temp = Temp::new();
    let root = &temp.0;
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let python = |script: &str| {
        let mut cmd = Command::new("python");
        cmd.current_dir(repo)
            .env("PYTHONPATH", repo)
            .arg("-B")
            .arg(script);
        cmd
    };
    let reference = "rust/search-runtime/src/knowledge/bundle/reference.py";
    let worker = "scripts/m5/offline_rebind_worker.py";
    assert!(python(worker).status().unwrap().success());
    assert!(python(reference).arg(root).status().unwrap().success());
    let meta: Value = serde_json::from_slice(&fs::read(root.join("meta")).unwrap()).unwrap();
    let mut raw = serde_json::to_value(identity()).unwrap();
    for (key, value) in meta.as_object().unwrap() {
        if key != "schema" {
            raw[key] = value.clone();
        }
    }
    let identity: Identity = serde_json::from_value(raw).unwrap();
    let tasks: Vec<Task> = serde_json::from_slice(&fs::read(root.join("tasks")).unwrap()).unwrap();
    let queue = TaskQueue::open(&root.join("queue")).unwrap();
    let output = root.join("output");
    let base = root.join("base.db");
    let verifier = CandidateVerifier {
        root: &output,
        queue: &queue,
        base_bindings: &base,
        rules_version: &identity.rules_version,
        norm_version: &identity.norm_version,
        album_proof: &proof,
    };
    for count in [127, 128, 129, tasks.len()] {
        let shard = queue
            .enqueue(identity.clone(), tasks[..count].to_vec())
            .unwrap();
        let id = &shard.envelope.task_digest;
        let facts = root.join("facts");
        let mut records = json!({});
        for task in &shard.tasks {
            if let Task::Album(album) = task {
                records[&album.task_id] = json!({"fact_version":"v1",
            "facts":[{"canonical_name":"Sky World",
            "media":"anime",
            "public_ids":{"bangumi":"1"},
            "evidence":["authority"]}]});
            }
        }
        write(&facts, records);
        let run = || {
            python(worker)
                .arg(root.join(format!("queue/{id}.jsonl")))
                .arg(root)
                .arg(&base)
                .arg(&output)
                .arg("--facts")
                .arg(&facts)
                .status()
                .unwrap()
                .success()
        };
        assert!(run());
        if count == 127 {
            assert!(run());
        }
        if count == tasks.len() {
            assert!(python(reference)
                .arg(root)
                .arg(output.join(id))
                .status()
                .unwrap()
                .success());
        }
        let verified = verifier.verify(id, &shard).unwrap();
        assert_eq!(verified.receipt.results.len(), count);
        if count == tasks.len() {
            let mut changed = shard.clone();
            let album = changed
                .tasks
                .iter_mut()
                .find_map(|task| match task {
                    Task::Album(album) => Some(album),
                    _ => None,
                })
                .unwrap();
            album.members.pop();
            assert!(verified.recheck(&queue, &changed).is_err());
            let mut cross = tasks.last().unwrap().clone();
            let Task::Album(album) = &mut cross else {
                unreachable!()
            };
            album.members[0].library = "2".into();
            assert!(Shard::new(identity.clone(), vec![cross]).is_err());
        }
    }
}

#[test]
fn worker_offline_for_24_hours() {
    let temp = Temp::new();
    let path = temp.0.join("queue");
    let queue = TaskQueue::with_limits(&path, 8, 2).unwrap();
    let mut live = identity();
    let tasks = vec![task(1)];
    for minute in 0..24 * 60 {
        live.base_visible_seq = VisibleSeq(120 + minute);
        let result = queue.enqueue(live.clone(), tasks.clone());
        if minute < 8 {
            result.unwrap();
        } else {
            assert!(matches!(result, Err(Error::QueueFull)));
        }
        assert_eq!(queue.pending().unwrap().len(), (minute as usize + 1).min(8));
    }
    assert_eq!(queue.rejected(), 24 * 60 - 8);
    assert_eq!(fs::read_dir(&path).unwrap().count(), 8);
    let first = queue.enqueue(identity(), tasks.clone()).unwrap();
    assert_eq!(queue.rejected(), 24 * 60 - 8);
    let worker = fs::File::open(&path).unwrap();
    worker.try_lock().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        sender.send(queue.enqueue(live, tasks)).unwrap();
    });
    assert!(matches!(
        receiver.recv_timeout(std::time::Duration::from_secs(2)),
        Ok(Err(Error::QueueBusy))
    ));
    writer.join().unwrap();
    let reader = TaskQueue::open(&path).unwrap();
    assert_eq!(reader.load(&first.envelope.task_digest).unwrap(), first);
    use search_sidecar::{recall::Engine, Retrieval};
    let doc = first.tasks[0].members()[0].doc.clone();
    let engine = Engine::memory(vec![doc.clone()]).unwrap();
    let reply = engine
        .search(wire::Search {
            v: 1,
            rid: "0".repeat(32),
            budget_ms: 100,
            lease: "lease".into(),
            gen: "g".into(),
            min_seq: 0,
            libraries: vec![doc.library],
            kinds: vec![Kind::Song],
            q: doc.name,
            filters: wire::Filter {
                ids: vec![],
                genres: vec![],
                year_min: None,
                year_max: None,
            },
            limit: 10,
            semantic_mode: wire::SemanticMode::Off,
        })
        .unwrap();
    assert_eq!(reply.hits[0].key, doc.key);
}

#[test]
fn retries_survive_restart_and_release_capacity() {
    let temp = Temp::new();
    let path = temp.0.join("queue");
    let open = || TaskQueue::with_limits(&path, 1, 2).unwrap();
    let first = open().enqueue(identity(), vec![task(1)]).unwrap();
    let id = &first.envelope.task_digest;
    for _ in 0..2 {
        assert!(open().record_failure(id).unwrap());
        assert_eq!(open().enqueue(identity(), vec![task(1)]).unwrap(), first);
    }
    let queue = open();
    assert!(!queue.record_failure(id).unwrap());
    assert_eq!(queue.exhausted(), 1);
    assert!(queue.record_failure(id).is_err());
    assert!(open().pending().unwrap().is_empty());
    assert_eq!(fs::read_dir(&path).unwrap().count(), 0);
    let next = queue.enqueue(identity(), vec![task(2)]).unwrap();
    assert!(queue.record_failure(&next.envelope.task_digest).unwrap());
    queue.acknowledge(&next.envelope.task_digest).unwrap();
    assert_eq!(fs::read_dir(&path).unwrap().count(), 0);
}
