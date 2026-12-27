use super::*;
use crate::isolation::Record;
use search_sidecar::store::{cut_at, Boundary};
use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    time::Instant,
};
struct Temp(PathBuf);
impl Temp {
    fn new(seed: usize) -> Self {
        let root = if Path::new("/dev/shm").is_dir() {
            PathBuf::from("/dev/shm")
        } else {
            std::env::temp_dir()
        };
        let path = root.join(format!("v310-{}-{seed}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn open(&self, create: bool) -> PublishAuthority {
        // A concurrent fixture process may briefly inherit directory FDs
        // between fork and exec. Wait for CLOEXEC before simulating restart.
        if !create {
            for dir in ["control", "index"] {
                File::open(self.0.join(dir)).unwrap().lock().unwrap();
            }
        }
        PublishAuthority::open(
            &self.0,
            journal::Source {
                key: "api",
                url: "local",
                user: "test",
                index: "disk",
            },
            &hash(b"schema"),
            create,
            |s| s.libraries == BTreeSet::from(["1".into()]),
        )
        .unwrap_or_else(|e| panic!("open {:?} {e:?}", self.0))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn policy() -> Policy {
    Policy {
        version: "p".into(),
        ..Default::default()
    }
}
struct Source(sync::Scope, Vec<Record>);
impl Source {
    fn new(w: &PublishAuthority, seed: usize) -> Self {
        let b = w.binding().unwrap();
        let scope = sync::Scope {
            source_kind: sync::SourceKind::Api,
            source_key: b.source_key,
            source_instance: b.source_instance,
            owner_fingerprint: b.owner_fingerprint,
            instance_uuid: "uuid".into(),
            canonical_url: Some("local".into()),
            db_file: None,
            db_identity: None,
            libraries: BTreeSet::from(["1".into()]),
            observed_libraries: BTreeSet::from(["1".into()]),
            schema: "s".into(),
            id_generation: "1".into(),
            normalizer: "n".into(),
            capabilities: BTreeSet::from(["all".into()]),
            authorization_epoch: AuthEpoch(0),
        };
        Self(scope,["live","gone"].map(|id|Record{doc:serde_json::from_value(serde_json::json!({"key":{"kind":"song","id":id},"name":"yesterday","library":"1","instance":format!("i{seed}{id}"),"genres":[],"aliases":[],"edges":[],"version":"unknown"})).unwrap(),updated_at:1,copies:vec![]}).to_vec())
    }
    fn stage(&mut self, w: &PublishAuthority, g: &str) -> Candidate {
        let pair = sync::InventoryPair::read(self, &policy()).unwrap();
        w.stage(g.into(), &pair, &policy(), 0).unwrap()
    }
    fn full(&mut self, w: &mut PublishAuthority, g: &str) {
        let c = self.stage(w, g);
        w.publish_full(c, None).unwrap();
    }
    fn delete(&mut self, w: &mut PublishAuthority) {
        let gone = self.1.pop().unwrap();
        w.inventory(
            self,
            &policy(),
            1,
            BTreeSet::from([Identity::of(&gone.doc)]),
        )
        .unwrap();
    }
}
impl sync::Source for Source {
    fn scan(&mut self, _: Option<i64>) -> sync::Result<sync::Scan> {
        Ok(sync::Scan {
            before: self.0.clone(),
            after: self.0.clone(),
            scan: "scan".into(),
            complete: true,
            stable: true,
            authoritative_counts: sync::Counts {
                song: self.1.len(),
                artist: 0,
                album: 0,
            },
            rows: self.1.clone(),
        })
    }
}
fn verify(w: &PublishAuthority, g: &str, r: u64, l: u64, q: u64, d: u64) {
    let budget = Budget::default();
    let lease = w.acquire(false, &budget).unwrap();
    let s = lease.session().stamp();
    assert_eq!(
        (
            &*s.generation,
            s.physical_revision.0,
            s.logical_revision.0,
            s.visible_seq.0,
            s.deletion_epoch.0
        ),
        (g, r, l, q, d)
    );
    assert_eq!(s.kb_version, "none");
    assert_eq!(s.bindings_digest, hash(&[]));
    assert_eq!(s.alias_version, "none");
    assert_eq!(s, w.active().unwrap().unwrap().stamp);
    let result = lease
        .session()
        .search(
            SearchPlan {
                libraries: vec!["1".into()],
                kinds: vec![Kind::Song],
                q: "yesterday".into(),
                filters: Filter {
                    ids: vec![],
                    genres: vec![],
                    year_min: None,
                    year_max: None,
                },
                limit: 10,
                offset: 0,
                semantic_mode: SemanticMode::Off,
                diversity: Default::default(),
            },
            &budget,
        )
        .unwrap();
    assert_eq!(result.stamp, s);
    assert_eq!(result.hits.len(), if d == 0 { 2 } else { 1 });
    assert!(result.hits.iter().any(|h| h.key.id == "live"));
}
#[test]
fn catch_up_and_fences() {
    let dir = Temp::new(99999);
    let mut w = dir.open(true);
    let mut src = Source::new(&w, 0);
    src.full(&mut w, "g");
    let old = w.active().unwrap().unwrap();
    let pending = src.stage(&w, "child");
    let gone = src.1.pop().unwrap();
    let cp = w.checkpoint().unwrap();
    let out = w.outbox(&cp, false).unwrap();
    let mut stage = out
        .inventory(
            &cp,
            &mut src,
            &policy(),
            1,
            BTreeSet::from([Identity::of(&gone.doc)]),
        )
        .unwrap();
    w.dispatch(&out).unwrap();
    assert_eq!(w.retry(&stage).unwrap(), w.retry(&stage).unwrap());
    stage.events[0].seq += 2;
    assert!(w.retry(&stage).is_err());
    stage.events[0].seq -= 2;
    stage.frame.push(' ');
    assert!(w.retry(&stage).is_err());
    w.publish_full(pending, None).unwrap();
    verify(&w, "child", 3, 0, 1, 1);
    w.rollback(&old, "back".into()).unwrap();
    drop(w);
    let w = dir.open(false);
    verify(&w, "back", 4, 0, 1, 1);
    src.1.push(gone);
    let pair = sync::InventoryPair::read(&mut src, &policy()).unwrap();
    assert!(w.stage("bad".into(), &pair, &policy(), 1).is_err());
}
fn crash<T: std::fmt::Debug + Eq + Send + 'static>(target: T, f: impl FnOnce()) {
    let err = catch_unwind(AssertUnwindSafe(f)).expect_err("cut not reached");
    match err.downcast::<T>() {
        Ok(p) => assert_eq!(target, *p),
        Err(e) => std::panic::resume_unwind(e),
    }
}
fn runtime(point: Cut, f: impl FnOnce()) {
    CUT.set(Some(point));
    crash(point, f);
}
fn disk(point: Boundary, f: impl FnOnce()) {
    cut_at(Some(point));
    crash(point, f);
}
fn trial(seed: usize, point: usize) {
    let dir = self::Temp::new(seed);
    let mut w = dir.open(true);
    let mut src = Source::new(&w, seed);
    use super::Cut::*;
    use Boundary::*;
    let early = [
        Stage, Staged, Bundle, Checked, Catch, Caught, Private, Written, Intent, Writing, Synced,
        Prepared, Receipt, Received,
    ];
    let build = [Build, Built, Verify, Verified, Temp, Flush, Sync, Rename];
    let delta = [FenceStart, FenceEnd, Pending, Durable, Update, Updated];
    let mut rollback = false;
    if matches!(point, 2 | 3) {
        return bundle_trial(&dir, w, src, early[point]);
    }
    if point < 14 {
        runtime(early[point], || src.full(&mut w, "g"));
    } else if point < 22 {
        disk(build[point - 14], || src.full(&mut w, "g"));
    } else {
        src.full(&mut w, "g");
        let old = w.active().unwrap().unwrap();
        match point {
            22..=27 => disk(delta[point - 22], || src.delete(&mut w)),
            28..=29 => runtime([Ack, Acked][point - 28], || src.delete(&mut w)),
            30..=33 => {
                src.delete(&mut w);
                runtime([Rollback, Replayed, Switch, Switched][point - 30], || {
                    w.rollback(&old, "back".into()).unwrap();
                });
                rollback = point == 33;
            }
            34..=36 => {
                runtime(Receipt, || src.delete(&mut w));
                drop(w);
                runtime([Recover, Reconcile, Recovered][point - 34], || {
                    dir.open(false);
                });
                w = dir.open(false);
            }
            _ => unreachable!(),
        }
    }
    drop(w);
    let mut w = dir.open(false);
    if point < 11 {
        assert!(w.active().unwrap().is_none());
        src.full(&mut w, "g");
    }
    if point < 22 {
        verify(&w, "g", 1, 0, 0, 0);
        src.delete(&mut w);
    }
    let (g, r, l) = if rollback {
        ("back", 3, 0)
    } else {
        ("g", 2, 1)
    };
    verify(&w, g, r, l, 1, 1);
    if point < 22 {
        return;
    }
    src.1[0].doc.year = Some(2001);
    src.1[0].updated_at += 1;
    w.poll(&mut src, &policy(), 2).unwrap();
    verify(&w, g, r + 1, l + 1, 2, 1);
}
#[test]
fn crash_matrix() {
    let start = Instant::now();
    std::thread::scope(|scope| {
        for worker in 0..6 {
            scope.spawn(move || {
                for round in (worker..100).step_by(6) {
                    for point in 0..37 {
                        trial(round * 37 + point, point);
                    }
                }
            });
        }
    });
    eprintln!("V310_MATRIX 37 x 100: {:?}", start.elapsed());
}

fn bundle_trial(dir: &Temp, mut w: PublishAuthority, mut src: Source, point: Cut) {
    use crate::knowledge::bundle as kb;
    use serde_json::json;
    src.full(&mut w, "base");
    let candidate = src.stage(&w, "kb");
    let root = &dir.0;
    let doc = src.1[0].doc.clone();
    let key = projection_sha256(&doc).unwrap();
    let row = json!([
        src.0.source_instance,
        "1",
        "live",
        key,
        hash(b"version"),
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
    let status=std::process::Command::new("python3").args(["-B","-c",r#"
import sqlite3,sys,json,shutil
schema,version,rules,norm,row=sys.argv[1:]
with sqlite3.connect("public") as db:
 db.executescript("""
 CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT);
 CREATE TABLE work(wid TEXT PRIMARY KEY,parent_wid TEXT);
 CREATE TABLE proof(proof_id TEXT PRIMARY KEY);
 CREATE TABLE work_recording(wid,rid,relation,proof_id,confidence);
 CREATE TABLE alias(form,norm,kind,entity_id,priority,locale,raw,ambiguous);
 INSERT INTO alias VALUES('norm','example','work','work1',0,'en','example',0);
 """)
 db.executemany("INSERT INTO meta VALUES(?,?)",zip(["schema","kb_version","rules_version","norm_version"],[schema,version,rules,norm]))
with sqlite3.connect("base.db") as db:
 db.executescript("""
 CREATE TABLE binding(instance,library,song,projection,kb_version,rid,scores,reason,refs,slots,truncated,confidence,locale,missing,sample,PRIMARY KEY(instance,library,song,projection,kb_version));
 CREATE TABLE album_work(instance,library,song,projection,kb_version,wid,relation,confidence,PRIMARY KEY(instance,library,song,projection,kb_version,wid,relation));
 """)
shutil.copyfile("base.db","private")
with sqlite3.connect("private") as db:
 db.execute("INSERT INTO binding VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",json.loads(row))
"#,kb::PUBLIC_SCHEMA,&hash(b"version"),&hash(b"rules"),&hash(b"norm"),&row.to_string()]).current_dir(root).status().unwrap();
    assert!(status.success());
    let file_hash = |p: &Path| hash(&fs::read(p).unwrap());
    let id = kb::Identity {
        source_key: "api".into(),
        source_instance: src.0.source_instance.clone(),
        owner_fingerprint: src.0.owner_fingerprint.clone(),
        base_generation: "base".into(),
        base_logical_revision: LogicalRevision(0),
        base_physical_revision: PhysicalRevision(1),
        base_visible_seq: VisibleSeq(0),
        authorization_epoch: AuthEpoch(0),
        deletion_epoch: DeletionEpoch(0),
        policy_version: "p".into(),
        kb_version: hash(b"version"),
        kb_sha256: file_hash(&root.join("public")),
        rules_version: hash(b"rules"),
        norm_version: hash(b"norm"),
        alias_version: hash(b"alias"),
        base_bindings_sha256: file_hash(&root.join("base.db")),
    };
    let task=kb::Task::Binding(Box::new(kb::BindingTask{task_id:String::new(),entity_instance:doc.instance.clone(),base_digest:key.clone(),authorized:true,deleted:false,isolation_state:"V".into(),album_id:None,member_digest:None,member:kb::Member{song_id:"live".into(),library:"1".into(),song:serde_json::from_value(json!({"title":doc.name,"artist":"","album":"","recording_id":"","artist_id":"","catalog":"","disc":0,"track":0,"year":null,"duration_ms":null,"version":"unknown","authorized":true,"deleted":false,"locale":"ja","sample_correct":null})).unwrap(),doc}}));
    let queue = kb::TaskQueue::open(&root.join("queue")).unwrap();
    let live = queue.enqueue(id.clone(), vec![task]).unwrap();
    let task_digest = live.envelope.task_digest.clone();
    let folder = root.join(&task_digest);
    let public = folder.join(&id.kb_sha256);
    fs::create_dir_all(&public).unwrap();
    fs::rename(root.join("public"), public.join("work_kb.db")).unwrap();
    fs::rename(root.join("private"), folder.join("bindings.db")).unwrap();
    let bindings_sha256 = file_hash(&folder.join("bindings.db"));
    let manifest = SnapshotBundle {
        schema: BundleSchema::V1,
        source_instance: id.source_instance,
        owner_fingerprint: id.owner_fingerprint,
        kb_version: id.kb_version,
        kb_sha256: id.kb_sha256,
        bindings_sha256,
        rules_version: id.rules_version,
        norm_version: id.norm_version,
        alias_version: id.alias_version,
        base_generation: id.base_generation,
        base_visible_seq: id.base_visible_seq,
        policy_version: id.policy_version,
        task_digest,
    };
    fs::write(
        folder.join("CURRENT"),
        json!({"kb_version":manifest.kb_version,"sha256":manifest.kb_sha256}).to_string(),
    )
    .unwrap();
    fs::write(folder.join("bundle.json"), bytes(&manifest).unwrap()).unwrap();
    fs::write(folder.join("receipt.json"),json!({"schema":"nd-search-binding-receipt/v1","task_digest":manifest.task_digest,"bundle_sha256":digest(&manifest).unwrap(),"bindings_sha256":manifest.bindings_sha256,"results":[{"task_id":live.tasks[0].id(),"base_digest":key,"member_digest":null,"status":"evaluated_empty","result_digest":digest(&json!([[row,null]])).unwrap()}]}).to_string()).unwrap();
    let verifier = CandidateVerifier {
        root,
        queue: &queue,
        base_bindings: &root.join("base.db"),
        rules_version: &manifest.rules_version,
        norm_version: &manifest.norm_version,
        album_proof: &|_, _| None,
    };
    runtime(point, || {
        w.publish_full(candidate, Some((&verifier, &live))).unwrap();
    });
    drop(w);
    let mut w = dir.open(false);
    if point != Cut::Receipt {
        verify(&w, "base", 1, 0, 0, 0);
        let c = src.stage(&w, "kb");
        w.publish_full(c, Some((&verifier, &live))).unwrap();
    }
    let stamp = w
        .acquire(true, &Budget::default())
        .unwrap()
        .session()
        .stamp();
    assert_eq!(stamp.generation, "kb");
    assert_eq!(
        (
            stamp.physical_revision.0,
            stamp.logical_revision.0,
            stamp.visible_seq.0,
            stamp.deletion_epoch.0
        ),
        (2, 0, 0, 0)
    );
    assert_eq!(stamp.kb_version, manifest.kb_version);
    assert_eq!(stamp.bindings_digest, manifest.bindings_sha256);
    assert_eq!(stamp.alias_version, manifest.alias_version);
    src.delete(&mut w);
    drop(w);
    let w = dir.open(false);
    let lease = w.acquire(true, &Budget::default()).unwrap();
    let end = lease.session().stamp();
    assert_eq!(end.deletion_epoch.0, 1);
    assert_eq!(end.visible_seq.0, 1);
    assert_eq!(w.catalog.documents().unwrap().len(), 1);
}
#[test]
fn binding_lost_receipt() {
    let dir = Temp::new(99998);
    let w = dir.open(true);
    let src = Source::new(&w, 13);
    bundle_trial(&dir, w, src, Cut::Receipt);
}

#[test]
fn revoked_unwritten_intent_does_not_wedge_next_generation() {
    let dir = Temp::new(99997);
    let mut w = dir.open(true);
    let mut src = Source::new(&w, 1);
    runtime(Cut::Prepared, || src.full(&mut w, "never"));
    w.control.revoke().unwrap();
    drop(w);
    let mut w = dir.open(false);
    assert!(w.control.pending().unwrap().is_none());
    assert!(w.active().unwrap().is_none());
    src.0.authorization_epoch = AuthEpoch(1);
    src.full(&mut w, "fresh");
    verify(&w, "fresh", 1, 0, 0, 0);
}
#[test]
fn refuse_identity_drift_and_corrupt_shadow() {
    let dir = Temp::new(99996);
    let mut w = dir.open(true);
    let mut src = Source::new(&w, 1);
    src.full(&mut w, "g");
    let scope = src.0.clone();
    src.0.source_instance = "old".into();
    let pair = sync::InventoryPair::read(&mut src, &policy()).unwrap();
    assert!(w.stage("old".into(), &pair, &policy(), 0).is_err());
    src.0 = scope;
    src.0.libraries.insert("2".into());
    src.0.observed_libraries = src.0.libraries.clone();
    src.1[0].doc.library = "2".into();
    let pair = sync::InventoryPair::read(&mut src, &policy()).unwrap();
    assert!(w.stage("other".into(), &pair, &policy(), 0).is_err());
    let mut m = w.active().unwrap().unwrap();
    m.stamp.owner_fingerprint = hash(b"other");
    assert!(w.rollback(&m, "forged".into()).is_err());
    drop(w);
    fs::write(dir.0.join(m.shadow_digest), b"{}").unwrap();
    assert!(PublishAuthority::open(
        &dir.0,
        journal::Source {
            key: "api",
            url: "local",
            user: "test",
            index: "disk"
        },
        &hash(b"schema"),
        false,
        |_| true
    )
    .is_err());
}
