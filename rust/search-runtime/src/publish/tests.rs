use super::*;
use crate::isolation::Record;
use search_sidecar::store::{cut_with_observer, Boundary};
use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    time::Instant,
};
mod fingerprint;
pub(super) use fingerprint::capture;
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
    verify_snapshot(w, g, r, l, q, d, None);
}
fn verify_snapshot(
    w: &PublishAuthority,
    g: &str,
    r: u64,
    l: u64,
    q: u64,
    d: u64,
    kb: Option<&SnapshotBundle>,
) {
    let budget = Budget::default();
    let lease = w.acquire(kb.is_some(), &budget).unwrap();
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
    if let Some(kb) = kb {
        assert_eq!(s.kb_version, kb.kb_version);
        assert_eq!(s.bindings_digest, kb.bindings_sha256);
        assert_eq!(s.alias_version, kb.alias_version);
    } else {
        assert_eq!(s.kb_version, "none");
        assert_eq!(s.bindings_digest, hash(&[]));
        assert_eq!(s.alias_version, "none");
    }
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
    cut_with_observer(Some(point), capture);
    crash(point, f);
}
#[derive(Clone, Copy, Debug)]
enum Fault {
    Runtime(Cut),
    Store(Boundary),
}
impl Fault {
    fn inject(self, f: impl FnOnce()) {
        match self {
            Self::Runtime(p) => runtime(p, f),
            Self::Store(p) => disk(p, f),
        }
    }
}
#[derive(Clone, Copy, Debug)]
enum Case {
    Initial(Fault),
    BundleAt(Cut),
    Delete(Fault),
    Back(Fault),
    CatchUp(Cut),
    Restart(Fault, Fault),
    Abort,
    Retry,
}
fn cases() -> Vec<Case> {
    use super::Cut::*;
    use Boundary::*;
    use Case::*;
    use Fault::*;
    let mut cases = vec![Abort, Retry];
    cases.extend(
        [
            Stage,
            Staged,
            Catch,
            Caught,
            Private,
            SourceSaved,
            Written,
            Intent,
            Writing,
            IntentSynced,
            Synced,
            Prepared,
            Receipt,
            Received,
        ]
        .map(|p| Initial(Runtime(p))),
    );
    cases.extend(
        [
            BeginSaved,
            FileSynced,
            PartSaved,
            PartRegistered,
            PartMoved,
            Build,
            Built,
            Verify,
            Verified,
            Temp,
            Flush,
            Sync,
            Rename,
        ]
        .map(|p| Initial(Store(p))),
    );
    cases.extend([Bundle, Checked, SourceSaved, Receipt].map(BundleAt));
    cases.extend(
        [
            FenceStart, FenceEnd, Pending, Durable, Update, Updated, Temp, Flush, Rename,
        ]
        .map(|p| Delete(Store(p))),
    );
    cases.extend(
        [
            Private,
            SourceSaved,
            Written,
            Writing,
            IntentSynced,
            IntentSaved,
            Synced,
            Prepared,
            Ack,
            Acked,
        ]
        .map(|p| Delete(Runtime(p))),
    );
    cases.extend(
        [
            Rollback, Replayed, Switch, Private, Written, Writing, Synced, Prepared, Switched,
        ]
        .map(|p| Back(Runtime(p))),
    );
    cases.extend([PartMoved, Built, Verified, Temp, Flush, Rename].map(|p| Back(Store(p))));
    cases.extend([Written, Prepared, Received].map(CatchUp));
    cases.extend(
        [Recover, Reconcile, Recovered, Acked].map(|p| Restart(Runtime(Receipt), Runtime(p))),
    );
    cases.extend([Updated, Flush, Rename].map(|p| Restart(Store(Durable), Store(p))));
    cases
}
fn trial(seed: usize, case: Case) {
    use Case::*;
    use Fault::*;
    let dir = Temp::new(seed);
    fingerprint::watch(&dir.0);
    let mut w = dir.open(true);
    let mut src = Source::new(&w, seed);
    match case {
        BundleAt(p) => return bundle_trial(&dir, w, src, p),
        Abort => {
            runtime(Cut::Prepared, || src.full(&mut w, "never"));
            w.control.revoke().unwrap();
            drop(w);
            runtime(Cut::Recovered, || {
                dir.open(false);
            });
            w = dir.open(false);
            assert!(w.control.pending().unwrap().is_none());
            assert!(w.active().unwrap().is_none());
            src.0.authorization_epoch = AuthEpoch(1);
            src.full(&mut w, "fresh");
            verify(&w, "fresh", 1, 0, 0, 0);
            return;
        }
        Initial(f) => {
            f.inject(|| src.full(&mut w, "g"));
            drop(w);
            if matches!(
                f,
                Store(Boundary::Build | Boundary::Built | Boundary::Verify)
            ) {
                let stage = dir
                    .0
                    .join("index/generations/g")
                    .read_dir()
                    .unwrap()
                    .map(|e| e.unwrap().path())
                    .find(|p| p.is_dir())
                    .expect("stage lost during unwind");
                if !matches!(f, Store(Boundary::Build)) {
                    assert!(stage.join("meta.json").is_file());
                }
            }
            w = dir.open(false);
            if !matches!(
                f,
                Runtime(Cut::Prepared | Cut::Receipt | Cut::Received)
                    | Store(
                        Boundary::Build
                            | Boundary::Built
                            | Boundary::Verify
                            | Boundary::Verified
                            | Boundary::Temp
                            | Boundary::Flush
                            | Boundary::Sync
                            | Boundary::Rename
                    )
            ) {
                assert!(w.active().unwrap().is_none());
                src.full(&mut w, "g");
            }
            verify(&w, "g", 1, 0, 0, 0);
            src.delete(&mut w);
            verify(&w, "g", 2, 1, 1, 1);
            return;
        }
        _ => src.full(&mut w, "g"),
    }
    let old = w.active().unwrap().unwrap();
    let mut expected = ("g", 2, 1);
    let mut retry = None;
    match case {
        Delete(f) => f.inject(|| src.delete(&mut w)),
        Back(f) => {
            src.delete(&mut w);
            f.inject(|| {
                w.rollback(&old, "back".into()).unwrap();
            });
            if !matches!(
                f,
                Runtime(
                    Cut::Rollback
                        | Cut::Replayed
                        | Cut::Switch
                        | Cut::Private
                        | Cut::Written
                        | Cut::Writing
                        | Cut::Synced
                ) | Store(Boundary::PartMoved)
            ) {
                expected = ("back", 3, 0);
            }
        }
        CatchUp(p) => {
            let candidate = src.stage(&w, "child");
            src.delete(&mut w);
            runtime(p, || {
                w.publish_full(candidate, None).unwrap();
            });
            if p != Cut::Written {
                expected = ("child", 3, 0);
            }
        }
        Restart(first, second) => {
            first.inject(|| src.delete(&mut w));
            drop(w);
            second.inject(|| {
                dir.open(false);
            });
            w = dir.open(false);
        }
        Retry => {
            let cp = w.checkpoint().unwrap();
            let gone = src.1.pop().unwrap();
            let out = w.outbox(&cp, false).unwrap();
            retry = Some(
                out.inventory(
                    &cp,
                    &mut src,
                    &policy(),
                    1,
                    BTreeSet::from([Identity::of(&gone.doc)]),
                )
                .unwrap(),
            );
            runtime(Cut::Ack, || {
                w.dispatch(&out).unwrap();
            });
        }
        _ => unreachable!(),
    }
    drop(w);
    let mut w = dir.open(false);
    let (g, r, l) = expected;
    verify(&w, g, r, l, 1, 1);
    if let Some(mut stage) = retry {
        assert_eq!(w.retry(&stage).unwrap(), w.retry(&stage).unwrap());
        stage.frame.push(' ');
        assert!(w.retry(&stage).is_err());
        drop(w);
        w = dir.open(false);
        verify(&w, g, r, l, 1, 1);
    }
    src.1[0].doc.year = Some(2001);
    src.1[0].updated_at += 1;
    w.poll(&mut src, &policy(), 2).unwrap();
    verify(&w, g, r + 1, l + 1, 2, 1);
}
#[test]
fn crash_matrix() {
    let start = Instant::now();
    let cases = cases();
    let run = |round: usize| {
        let mut raw = BTreeSet::new();
        let mut stable = BTreeSet::new();
        let mut representatives = Vec::new();
        for &case in &cases {
            let (full, witness) = fingerprint::measure(|| trial(round, case));
            if stable.insert(witness.clone()) {
                assert!(raw.insert(full), "duplicate file fingerprint at {case:?}");
                representatives.push((format!("{case:?}"), witness));
            }
        }
        assert!(raw.len() >= 30, "only {} independent cuts", raw.len());
        representatives
    };
    let first = run(0);
    std::thread::scope(|scope| {
        for worker in 1..=6 {
            let first = &first;
            let run = &run;
            scope.spawn(move || {
                for round in (worker..100).step_by(6) {
                    assert_eq!(&run(round), first);
                }
            });
        }
    });
    writeln!(
        std::io::stderr().lock(),
        "V310_MATRIX {} distinct / {} cuts x 100: {:?}",
        first.len(),
        cases.len(),
        start.elapsed()
    )
    .unwrap();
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
    verify_snapshot(&w, "kb", 2, 0, 0, 0, Some(&manifest));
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
    verify_snapshot(&w, "kb", 3, 1, 1, 1, Some(&manifest));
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

#[test]
fn isolation_freeze_requires_receipted_full_before_delta() {
    for (i, cut) in [
        None,
        Some(Cut::Synced),
        Some(Cut::Receipt),
        Some(Cut::Received),
    ]
    .into_iter()
    .enumerate()
    {
        let dir = Temp::new(80000 + i);
        let mut w = dir.open(true);
        let mut src = Source::new(&w, i);
        src.full(&mut w, "parent");
        let old = w.checkpoint().unwrap();
        let stale = src.stage(&w, "stale");
        let out = w.outbox(&old, false).unwrap();
        let mut changed = policy();
        changed.version = "p2".into();
        assert!(w.poll(&mut src, &changed, 1).is_err());
        let frozen = out.current().unwrap();
        assert!(frozen.frozen && frozen.disabled);
        assert_eq!(frozen.reason, "isolation");
        assert!(w.publish_full(stale, None).is_err());
        assert!(w.poll(&mut src, &policy(), 2).is_err());
        assert!(w.acquire(false, &Budget::default()).is_err());
        if cut.is_none() {
            drop(w);
            w = dir.open(false);
            assert!(w.poll(&mut src, &changed, 2).is_err());
            assert!(w.acquire(false, &Budget::default()).is_err());
        }
        src.1.pop().unwrap();
        let pair = sync::InventoryPair::read(&mut src, &changed).unwrap();
        let candidate = w.stage("child".into(), &pair, &changed, 3).unwrap();
        if let Some(point) = cut {
            let probe = candidate.cp.clone();
            runtime(point, || {
                w.publish_full(candidate, None).unwrap();
            });
            assert_eq!(out.current().unwrap(), frozen);
            assert!(w.outbox(&probe, false).unwrap().current().unwrap().frozen);
            drop(w);
            w = dir.open(false);
            if point == Cut::Synced {
                assert!(w.checkpoint().is_err());
                let retry = w.stage("child".into(), &pair, &changed, 3).unwrap();
                w.publish_full(retry, None).unwrap();
            }
        } else {
            w.publish_full(candidate, None).unwrap();
        }
        assert_eq!(out.current().unwrap(), frozen);
        let cp = w.checkpoint().unwrap();
        assert!(!cp.frozen && !cp.disabled);
        assert_eq!(cp.policy_version, changed.version);
        verify(&w, "child", 2, 0, 0, 1);
        src.1[0].doc.year = Some(2001);
        src.1[0].updated_at += 1;
        w.poll(&mut src, &changed, 4).unwrap();
        drop(w);
        verify(&dir.open(false), "child", 3, 1, 1, 1);
    }
}

#[test]
fn streaming_comparison_rejects_slot_and_content_corruption() {
    let dir = Temp::new(110001);
    let mut w = dir.open(true);
    let mut source = Source::new(&w, 1);
    source.full(&mut w, "base");
    let cp = w.checkpoint().unwrap();
    let docs = w.catalog.documents().unwrap();
    let compare = |cp: &Checkpoint, rows: Vec<Doc>, sealed: bool, code: &str| {
        let result = w.compare_with(cp, sealed, |visit| rows.into_iter().try_for_each(visit));
        if code.is_empty() {
            result.unwrap();
            return;
        }
        assert!(result.is_err());
        let diag = w.diagnostic();
        assert_eq!((diag.stage, diag.subcode), ("publish.compare", code));
    };
    let mut other = docs[0].clone();
    other.key.id = "substitution".into();
    compare(&cp, vec![other.clone(), docs[1].clone()], false, "extra");
    compare(&cp, docs[..1].to_vec(), false, "missing");
    compare(&cp, vec![docs[0].clone(); 2], false, "duplicate");
    let mut more = docs.clone();
    more.push(other);
    compare(&cp, more, false, "extra");
    let mut private = cp.clone();
    private.rows[0].public = None;
    compare(&private, docs.clone(), false, "extra");
    let mut across = cp.clone();
    let mut second = across.rows[0].clone();
    second.identity.library = "2".into();
    second.identity.instance = "second".into();
    let d = second.public.as_mut().unwrap();
    d.library = "2".into();
    d.instance = "second".into();
    across.rows.insert(1, second);
    let mut rows: Vec<_> = super::docs(&across).cloned().collect();
    compare(&across, rows.clone(), false, "");
    rows[1].instance = rows[0].instance.clone();
    compare(&across, rows, false, "instance");
    compare(&cp, docs.clone(), true, "instance");
    let mut canonical = docs.clone();
    for d in &mut canonical {
        d.instance.clone_from(&d.key.id);
    }
    compare(&cp, canonical, true, "");
    let mut rows = docs.clone();
    rows[0].edges.push(wire::Edge {
        to: docs[1].key.clone(),
        role: wire::EdgeRole::Primary,
        relation: "changed".into(),
    });
    compare(&cp, rows, false, "edges");
    let mut rows = docs.clone();
    rows[0].aliases.push("changed".into());
    compare(&cp, rows, false, "fields");
    let mut rows = docs;
    rows[0].year = Some(2000);
    compare(&cp, rows, false, "fields");
}

#[test]
fn reader_budget_unknown_and_cold_receipt_recovery() {
    assert_eq!(Budget::HARD, std::time::Duration::from_millis(100));
    let dir = Temp::new(110002);
    let mut w = dir.open(true);
    let mut src = Source::new(&w, 2);
    READER_DELAY.set(150);
    src.full(&mut w, "base");
    let diag = w.diagnostic();
    assert!(diag.publish_reader_acquire_ms >= 150 && diag.publish_finish_written);
    let c = src.stage(&w, "next");
    READER_DELAY.set(5010);
    assert!(w.publish_full(c, None).is_err());
    let d = w.diagnostic();
    assert_eq!(
        (d.stage, d.subcode, d.publish_observation),
        ("publish.reader", "deadline", "unknown")
    );
    assert!(
        d.publish_catalog_applied
            && !d.publish_finish_written
            && d.publish_reader_acquire_ms >= 5000
    );
    assert_eq!(
        (
            d.publish_expected_docs,
            d.publish_readback_docs,
            d.publish_compare_checked
        ),
        (2, 2, 2)
    );
    assert_eq!(w.catalog.reader_counts().unwrap().0, 0);
    let pending = w.control.pending().unwrap().unwrap();
    assert_eq!(w.catalog.readback().unwrap().unwrap().generation, "next");
    assert_ne!(w.active().unwrap().unwrap(), pending.target);
    drop(w);
    for _ in 0..2 {
        let w = dir.open(false);
        assert!(w.control.pending().unwrap().is_none());
        assert_eq!(w.active().unwrap().unwrap(), pending.target);
        verify(&w, "next", 2, 0, 0, 0);
    }
}

#[test]
fn seal_and_shadow_byte_integrity() {
    let dir = Temp::new(110003);
    let mut w = dir.open(true);
    let mut src = Source::new(&w, 3);
    let c = src.stage(&w, "base");
    let corrupt = |id: &str| {
        let path = dir.0.join(id);
        let mut data = fs::read(&path).unwrap();
        let i = data.windows(9).position(|s| s == b"yesterday").unwrap();
        data[i] = b'Y';
        fs::write(path, data).unwrap();
    };
    corrupt(&c.sealed);
    assert!(w.publish_full(c, None).is_err());
    assert_eq!(w.diagnostic().subcode, "seal");
    src.full(&mut w, "base");
    let m = w.active().unwrap().unwrap();
    let cp = w.checkpoint().unwrap();
    corrupt(&m.shadow_digest);
    assert!(w.confirm(&m, Some(&cp)).is_err());
    assert_eq!(w.diagnostic().stage, "publish.shadow");
    assert!(w.evidence(&m).is_err());
}

#[test]
fn outbox_exact_baseline_and_scope_conflict() {
    let dir = Temp::new(110004);
    let w = dir.open(true);
    let cp = Source::new(&w, 4).stage(&w, "base").cp;
    let path = dir.0.join("baseline");
    drop(Outbox::open(&path, &cp).unwrap());
    let mut changed = cp.clone();
    changed.updated_at += 1;
    assert!(matches!(
        Outbox::open_traced(&path, &changed, true, |_| {}),
        Err(sync::Error::Conflict)
    ));
    assert_eq!(
        Outbox::open(&path, &changed).unwrap().current().unwrap(),
        cp
    );
    changed.proof.scope.source_key.push('x');
    assert!(matches!(
        Outbox::open(&path, &changed),
        Err(sync::Error::Conflict)
    ));
    assert_eq!(
        Outbox::open_traced(&path, &cp, true, |_| {})
            .unwrap()
            .current()
            .unwrap(),
        cp
    );
}

struct IncrementOnly(Source, usize, Option<sync::Error>);
impl sync::Source for IncrementOnly {
    fn scan(&mut self, lower: Option<i64>) -> sync::Result<sync::Scan> {
        assert!(lower.is_some(), "unexpected full inventory");
        self.1 += 1;
        if let Some(e) = self.2.take() {
            return Err(e);
        }
        let mut scan = self.0.scan(lower)?;
        scan.scan = format!("scan-{}", self.1);
        Ok(scan)
    }
}

#[test]
fn bounded_overlap_survives_restart_and_private_changes_use_outbox() {
    let dir = Temp::new(81001);
    let mut w = dir.open(true);
    let mut src = Source::new(&w, 1);
    src.full(&mut w, "bounded");
    let mut src = IncrementOnly(src, 0, None);
    let cp = w.checkpoint().unwrap();
    assert_eq!(digest(&cp).unwrap(), hash(&bytes(&cp).unwrap()));
    let mut cursor = w.poll_cursor(&cp, &policy(), &Default::default()).unwrap();
    let db =
        sync::SealedDb::open(&dir.0.join(format!("outbox-{}", hash(b"bounded"))), false).unwrap();
    let files = || {
        dir.0
            .read_dir()
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<BTreeSet<_>>()
    };
    let before = files();
    let baseline = db.query("SELECT body FROM checkpoint", &[]).unwrap();
    w.reset_diagnostic();
    for i in 1..=3 {
        assert!(w
            .poll_incremental(&mut cursor, &mut src, &policy(), i)
            .unwrap()
            .is_none());
        assert_eq!(src.1, i as usize);
        assert_eq!(files(), before);
        assert_eq!(
            db.query("SELECT body FROM checkpoint", &[]).unwrap(),
            baseline
        );
        assert!(db
            .query("SELECT digest FROM outbox", &[])
            .unwrap()
            .is_empty());
        assert_eq!(w.diagnostic().publish_compare_checked, 0);
        assert_eq!(w.active().unwrap().unwrap().stamp, stamp(&cp).unwrap());
    }
    drop(w);
    let mut w = dir.open(false);
    let live = w.checkpoint().unwrap();
    assert_eq!(live.proof.scan, "scan-3");
    let mut cursor = w
        .poll_cursor(&live, &policy(), &Default::default())
        .unwrap();
    src.0 .1[0].updated_at += 1;
    let next = w
        .poll_incremental(&mut cursor, &mut src, &policy(), 4)
        .unwrap()
        .unwrap();
    let next = next.checkpoint();
    assert_eq!(next.position, live.position);
    assert_ne!(next.rows, live.rows);
    assert_eq!(
        db.query("SELECT length(expected),state FROM outbox", &[])
            .unwrap(),
        [["64", "done"]]
    );
    assert_eq!(&w.checkpoint().unwrap(), next);
}

#[test]
fn poll_errors_never_request_inventory() {
    for (n, e) in [
        sync::Error::Storage,
        sync::Error::Isolation("member.blank", "song"),
        sync::Error::Binding,
        sync::Error::Deadline,
        sync::Error::Pending,
        sync::Error::Receipt,
    ]
    .into_iter()
    .enumerate()
    {
        let dir = Temp::new(81002 + n);
        let mut w = dir.open(true);
        let mut src = Source::new(&w, 1);
        src.full(&mut w, "original");
        let cp = w.checkpoint().unwrap();
        let mut cursor = w.poll_cursor(&cp, &policy(), &Default::default()).unwrap();
        let mut src = IncrementOnly(src, 0, Some(e));
        let mut wrong = policy();
        wrong.version = "other".into();
        assert!(matches!(
            w.poll_incremental(&mut cursor, &mut src, &wrong, 1),
            Err(sync::Error::Binding)
        ));
        assert_eq!(src.1, 0);
        let error = w
            .poll_incremental(&mut cursor, &mut src, &policy(), 1)
            .err()
            .unwrap();
        assert_ne!(error, sync::Error::InventoryDue);
        assert_eq!(src.1, 1);
        let active = dir.0.join("index/active.json");
        fs::write(&active, b"bad").unwrap();
        assert!(w
            .poll_incremental(&mut cursor, &mut src, &policy(), 2)
            .is_err());
        assert_eq!(src.1, 1);
    }
}

#[test]
fn legacy_shadow_missing_beyond_first_page_upgrades_once() {
    struct Tail {
        source: Source,
        passes: usize,
        polls: usize,
    }
    impl sync::Source for Tail {
        fn scan(&mut self, lower: Option<i64>) -> sync::Result<sync::Scan> {
            let mut scan = self.source.scan(lower)?;
            if let Some(lower) = lower {
                self.polls += 1;
                assert!(scan.rows[0].updated_at >= lower && scan.rows[499].updated_at < lower);
                scan.authoritative_counts.song = 501;
                scan.rows.retain(|r| r.updated_at >= lower);
            } else {
                self.passes += 1;
            }
            Ok(scan)
        }
        fn take_missing_rows(&mut self) -> sync::MissingRows {
            sync::MissingRows::from([(
                ("song".into(), "track0500".into()),
                sync::MissingRow {
                    libraries: vec!["1".into()],
                    raw: serde_json::json!({"id":"track0500","missing":true}),
                },
            )])
        }
    }
    let dir = Temp::new(115014);
    let mut w = dir.open(true);
    let mut source = Source::new(&w, 0);
    let template = source.1.pop().unwrap();
    source.1 = (0..500)
        .map(|i| {
            let mut r = template.clone();
            r.doc.key.id = format!("track{i:04}");
            r.updated_at = if i == 0 {
                1_000_000_000_000
            } else {
                697_000_000_000
            };
            r
        })
        .collect();
    // Seal the 288a37cd layout before publication so all digests cover legacy bytes.
    let mut candidate = source.stage(&w, "legacy");
    assert_eq!(
        serde_json::to_value(&candidate.cp.proof).unwrap()["missing_counts"]["song"],
        0
    );
    candidate.cp.proof.missing_counts = None;
    candidate.sealed = w.save_json(&(&candidate.cp, &candidate.base)).unwrap();
    w.publish_full(candidate, None).unwrap();
    let old = w.active().unwrap().unwrap();
    let bytes = fs::read(dir.0.join(&old.shadow_digest)).unwrap();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    for field in ["missing_counts", "missing_keys"] {
        assert!(json["proof"].get(field).is_none());
    }
    drop(w);
    let mut w = dir.open(false);
    let ready = |w: &PublishAuthority, g: &str| {
        let budget = Budget::default();
        let lease = w.acquire(false, &budget).unwrap();
        assert_eq!(lease.session().stamp().generation, g);
    };
    ready(&w, "legacy");
    let cursor = |w: &PublishAuthority| {
        w.current_checkpoint()
            .unwrap()
            .into_cursor(w, &policy(), &sync::Cancellation::default())
            .unwrap()
    };
    let (cp, mut c) = cursor(&w);
    assert_eq!(serde_json::to_vec(&cp).unwrap(), bytes);
    let mut tail = Tail {
        source,
        passes: 0,
        polls: 0,
    };
    assert!(matches!(
        w.poll_incremental(&mut c, &mut tail, &policy(), 1),
        Err(sync::Error::InventoryDue)
    ));
    ready(&w, "legacy");
    let pair = sync::InventoryPair::read(&mut tail, &policy()).unwrap();
    assert_eq!((tail.passes, tail.polls), (2, 1));
    let candidate = w
        .stage_owned("upgraded".into(), pair, &policy(), 1)
        .unwrap();
    ready(&w, "legacy");
    w.publish_full(candidate, None).unwrap();
    ready(&w, "upgraded");
    let (cp, mut c) = cursor(&w);
    assert_eq!(cp.proof.missing_counts.unwrap().song, 1);
    let active = w.active().unwrap();
    for now in 2..=3 {
        assert!(w
            .poll_incremental(&mut c, &mut tail, &policy(), now)
            .unwrap()
            .is_none());
        assert_eq!(w.active().unwrap(), active);
        ready(&w, "upgraded");
    }
    assert_eq!((tail.passes, tail.polls), (2, 3));
}

#[test]
fn legacy_missing_masks_deleted_song_until_double_inventory() {
    struct Tail {
        source: Source,
        passes: usize,
        polls: usize,
    }
    impl sync::Source for Tail {
        fn scan(&mut self, lower: Option<i64>) -> sync::Result<sync::Scan> {
            let mut scan = self.source.scan(lower)?;
            if let Some(lower) = lower {
                self.polls += 1;
                assert!(scan.rows[0].updated_at >= lower && scan.rows[499].updated_at < lower);
                assert_eq!(scan.authoritative_counts.song, 500);
                scan.authoritative_counts.song += 1;
                scan.rows.retain(|r| r.updated_at >= lower);
            } else {
                self.passes += 1;
            }
            Ok(scan)
        }
        fn take_missing_rows(&mut self) -> sync::MissingRows {
            sync::MissingRows::from([(
                ("song".into(), "track0501".into()),
                sync::MissingRow {
                    libraries: vec!["1".into()],
                    raw: serde_json::json!({"id":"track0501","missing":true}),
                },
            )])
        }
    }
    let dir = Temp::new(115015);
    let mut w = dir.open(true);
    let mut source = Source::new(&w, 0);
    let template = source.1.pop().unwrap();
    source.1 = (0..501)
        .map(|i| {
            let mut r = template.clone();
            r.doc.key.id = format!("track{i:04}");
            r.updated_at = if i == 0 {
                1_000_000_000_000
            } else {
                697_000_000_000
            };
            r
        })
        .collect();
    // Seal the 288a37cd layout before publication so all digests cover legacy bytes.
    let mut candidate = source.stage(&w, "legacy");
    assert_eq!(
        serde_json::to_value(&candidate.cp.proof).unwrap()["missing_counts"]["song"],
        0
    );
    candidate.cp.proof.missing_counts = None;
    candidate.sealed = w.save_json(&(&candidate.cp, &candidate.base)).unwrap();
    w.publish_full(candidate, None).unwrap();
    let old = w.active().unwrap().unwrap();
    let bytes = fs::read(dir.0.join(&old.shadow_digest)).unwrap();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    for field in ["missing_counts", "missing_keys"] {
        assert!(json["proof"].get(field).is_none());
    }
    drop(w);
    let mut w = dir.open(false);
    let ready = |w: &PublishAuthority, g: &str| {
        let budget = Budget::default();
        let lease = w.acquire(false, &budget).unwrap();
        assert_eq!(lease.session().stamp().generation, g);
    };
    ready(&w, "legacy");
    let cursor = |w: &PublishAuthority| {
        w.current_checkpoint()
            .unwrap()
            .into_cursor(w, &policy(), &sync::Cancellation::default())
            .unwrap()
    };
    let (cp, mut c) = cursor(&w);
    assert_eq!(serde_json::to_vec(&cp).unwrap(), bytes);
    let searchable = |w: &PublishAuthority| {
        let budget = Budget::default();
        let lease = w.acquire(false, &budget).unwrap();
        let result = lease
            .session()
            .search(
                SearchPlan {
                    libraries: vec!["1".into()],
                    kinds: vec![Kind::Song],
                    q: "yesterday".into(),
                    filters: Filter {
                        ids: vec!["track0500".into()],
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
        result.hits.iter().any(|h| h.key.id == "track0500")
    };
    assert!(searchable(&w));
    // The legacy snapshot filtered track0501. Removing an older visible song
    // leaves exactly as many physical records as the old visible count.
    assert_eq!(cp.proof.authoritative_counts.song, 501);
    assert!(cp.proof.missing_counts.is_none());
    assert_eq!(source.1.pop().unwrap().doc.key.id, "track0500");
    let mut tail = Tail {
        source,
        passes: 0,
        polls: 0,
    };
    assert!(matches!(
        w.poll_incremental(&mut c, &mut tail, &policy(), 1),
        Err(sync::Error::InventoryDue)
    ));
    ready(&w, "legacy");
    let pair = sync::InventoryPair::read(&mut tail, &policy()).unwrap();
    assert_eq!((tail.passes, tail.polls), (2, 1));
    let candidate = w
        .stage_owned("upgraded".into(), pair, &policy(), 1)
        .unwrap();
    ready(&w, "legacy");
    w.publish_full(candidate, None).unwrap();
    ready(&w, "upgraded");
    let (cp, mut c) = cursor(&w);
    assert_eq!(cp.proof.authoritative_counts.song, 500);
    assert!(!cp.rows.iter().any(|r| r.identity.id == "track0500"));
    assert!(!searchable(&w));
    assert_eq!(cp.proof.missing_counts.unwrap().song, 1);
    let active = w.active().unwrap();
    for now in 2..=3 {
        assert!(w
            .poll_incremental(&mut c, &mut tail, &policy(), now)
            .unwrap()
            .is_none());
        assert_eq!(w.active().unwrap(), active);
        ready(&w, "upgraded");
    }
    assert_eq!((tail.passes, tail.polls), (2, 3));
}

#[test]
fn legacy_unknown_counts_preserve_first_incremental_403_and_freeze() {
    let dir = Temp::new(81603);
    let mut w = dir.open(true);
    let mut source = Source::new(&w, 1);
    let mut candidate = source.stage(&w, "legacy");
    candidate.cp.proof.missing_counts = None;
    candidate.sealed = w.save_json(&(&candidate.cp, &candidate.base)).unwrap();
    w.publish_full(candidate, None).unwrap();
    drop(w);

    let mut w = dir.open(false);
    w.acquire(false, &Budget::default()).unwrap();
    let (cp, mut cursor) = w
        .current_checkpoint()
        .unwrap()
        .into_cursor(&w, &policy(), &Default::default())
        .unwrap();
    assert!(cp.proof.missing_counts.is_none());
    // IncrementOnly rejects any full request. Forbidden is the API's HTTP 403.
    let mut src = IncrementOnly(source, 0, Some(sync::Error::Forbidden));
    assert!(matches!(
        w.poll_incremental(
            &mut cursor,
            &mut src,
            &policy(),
            cp.last_full_inventory_at + 1
        ),
        Err(sync::Error::Forbidden)
    ));
    assert_eq!(src.1, 1);
    assert!(w.acquire(false, &Budget::default()).is_err());
    let out = w.outbox(&cp, false).unwrap();
    let frozen = out.current().unwrap();
    assert!(frozen.frozen && frozen.disabled);
    assert_eq!(frozen.reason, "forbidden");
    for row in &cp.rows {
        assert!(out.fenced(&row.identity).unwrap());
    }
}

#[test]
fn restart_rejects_outbox_exclusion_corruption_before_poll() {
    struct WithMissing(Source);
    impl sync::Source for WithMissing {
        fn scan(&mut self, lower: Option<i64>) -> sync::Result<sync::Scan> {
            let mut scan = self.0.scan(lower)?;
            if lower.is_some() {
                scan.authoritative_counts.song += 1;
            }
            Ok(scan)
        }
        fn take_missing_rows(&mut self) -> sync::MissingRows {
            sync::MissingRows::from([(
                ("song".into(), "absent".into()),
                sync::MissingRow {
                    libraries: vec!["1".into()],
                    raw: serde_json::json!({"id":"absent","missing":true}),
                },
            )])
        }
    }
    for case in 0..4 {
        let dir = Temp::new(117000 + case);
        let mut w = dir.open(true);
        let mut source = WithMissing(Source::new(&w, 0));
        source.0 .1[0].updated_at = 1_000_000_000_000;
        let pair = sync::InventoryPair::read(&mut source, &policy()).unwrap();
        let candidate = w.stage_owned("r7".into(), pair, &policy(), 0).unwrap();
        w.publish_full(candidate, None).unwrap();
        let cp = w.checkpoint().unwrap();
        assert_eq!(cp.proof.counts.song, 2);
        assert_eq!(cp.proof.missing_counts.as_ref().unwrap().song, 1);
        drop(w);
        let path = dir.0.join(format!("outbox-{}", hash(b"r7")));
        let db = sync::SealedDb::open(&path, false).unwrap();
        let original = db
            .query("SELECT body FROM checkpoint", &[])
            .unwrap()
            .remove(0)
            .remove(0);
        let mut value: serde_json::Value = serde_json::from_str(&original).unwrap();
        let proof = &mut value["proof"];
        match case {
            0 => proof["missing_counts"]["song"] = 0.into(),
            1 => proof["missing_keys"] = serde_json::json!({}),
            2 => proof["missing_keys"] = serde_json::json!({"song":{"other":["1"]}}),
            _ => {
                proof.as_object_mut().unwrap().remove("missing_keys");
                proof.as_object_mut().unwrap().remove("missing_counts");
            }
        }
        let corrupt: Checkpoint = serde_json::from_value(value).unwrap();
        let body = serde_json::to_string(&corrupt).unwrap();
        if case == 0 {
            assert_eq!(body.len(), original.len());
            assert_eq!(
                body.bytes()
                    .zip(original.bytes())
                    .filter(|(a, b)| a != b)
                    .count(),
                1
            );
        }
        if case < 2 {
            assert!(Outbox::open(":memory:".as_ref(), &corrupt).is_err());
            assert!(corrupt.window(&policy(), &Default::default()).is_err());
        }
        db.query("UPDATE checkpoint SET body=?", &[&body]).unwrap();
        drop(db);
        assert_eq!(source.0 .1.pop().unwrap().doc.key.id, "gone");
        assert_eq!(
            sync::Source::scan(&mut source, Some(0))
                .unwrap()
                .authoritative_counts
                .song,
            2
        );
        assert!(Outbox::open(&path, &cp).is_err());
        for name in ["control", "index"] {
            File::open(dir.0.join(name)).unwrap().lock().unwrap();
        }
        assert!(PublishAuthority::open(
            &dir.0,
            journal::Source {
                key: "api",
                url: "local",
                user: "test",
                index: "disk",
            },
            &hash(b"schema"),
            false,
            |s| s.libraries == BTreeSet::from(["1".into()])
        )
        .is_err());
    }
}

#[test]
fn missing_only_inventory_replays_and_survives_idle_polls() {
    struct WithMissing(Source);
    impl sync::Source for WithMissing {
        fn scan(&mut self, lower: Option<i64>) -> sync::Result<sync::Scan> {
            let mut scan = self.0.scan(lower)?;
            if lower.is_some() {
                scan.authoritative_counts.song += 1;
            }
            Ok(scan)
        }
        fn take_missing_rows(&mut self) -> sync::MissingRows {
            sync::MissingRows::from([(
                ("song".into(), "absent".into()),
                sync::MissingRow {
                    libraries: vec!["1".into()],
                    raw: serde_json::json!({"id":"absent","missing":true}),
                },
            )])
        }
    }
    for interrupted in [false, true] {
        let dir = Temp::new(118000 + usize::from(interrupted));
        let mut w = dir.open(true);
        let mut base = Source::new(&w, 0);
        base.full(&mut w, "r8");
        let cp = w.checkpoint().unwrap();
        assert_eq!(cp.proof.counts.song, 2);
        assert_eq!(cp.proof.missing_counts.as_ref().unwrap().song, 0);
        let mut source = WithMissing(base);
        if interrupted {
            let out = w.outbox(&cp, false).unwrap();
            let stage = out
                .inventory(&cp, &mut source, &policy(), 1, BTreeSet::new())
                .unwrap();
            assert!(stage.events.is_empty());
            assert!(out.pending().unwrap().is_some());
            drop(out);
            drop(w);
            w = dir.open(false);
        } else {
            w.inventory(&mut source, &policy(), 1, BTreeSet::new())
                .unwrap();
        }
        let live = w.checkpoint().unwrap();
        assert_eq!(live.position, cp.position);
        assert_eq!(live.proof.missing_counts.as_ref().unwrap().song, 1);
        drop(w);
        let mut w = dir.open(false);
        assert_eq!(w.checkpoint().unwrap(), live);
        for now in 2..=4 {
            assert_eq!(w.poll(&mut source, &policy(), now).unwrap(), live);
        }
        assert_eq!(w.checkpoint().unwrap(), live);
    }
}

#[test]
fn same_second_missing_swap_cannot_reuse_stale_shadow() {
    struct Missing(Source, &'static str);
    impl sync::Source for Missing {
        fn scan(&mut self, lower: Option<i64>) -> sync::Result<sync::Scan> {
            self.0.scan(lower)
        }
        fn take_missing_rows(&mut self) -> sync::MissingRows {
            sync::MissingRows::from([(
                ("song".into(), self.1.into()),
                sync::MissingRow {
                    libraries: vec!["1".into()],
                    raw: serde_json::json!({"id": self.1,"missing":true}),
                },
            )])
        }
    }
    let dir = Temp::new(119000);
    let mut w = dir.open(true);
    let mut src = Missing(Source::new(&w, 0), "a");
    let pair = sync::InventoryPair::read(&mut src, &policy()).unwrap();
    let candidate = w.stage_owned("r9".into(), pair, &policy(), 1).unwrap();
    w.publish_full(candidate, None).unwrap();
    let shadow = w.checkpoint().unwrap();
    src.1 = "b";
    let live = w
        .inventory(&mut src, &policy(), 1, BTreeSet::new())
        .unwrap();
    assert_eq!(live.position, shadow.position);
    drop(w);
    assert_eq!(dir.open(false).checkpoint().unwrap(), live);
    let path = dir.0.join(format!("outbox-{}", hash(b"r9")));
    let db = sync::SealedDb::open(&path, false).unwrap();
    let original = db
        .query("SELECT body FROM checkpoint", &[])
        .unwrap()
        .remove(0)
        .remove(0);
    let body = serde_json::to_string(&shadow).unwrap();
    assert_eq!(body.len(), original.len());
    assert_eq!(
        original
            .bytes()
            .zip(body.bytes())
            .filter(|(a, b)| a != b)
            .collect::<Vec<_>>(),
        vec![(b'b', b'a')]
    );
    db.query("UPDATE checkpoint SET body=?", &[&body]).unwrap();
    drop(db);
    assert!(Outbox::open(&path, &shadow).is_err());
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
        |s| s.libraries == BTreeSet::from(["1".into()])
    )
    .is_err());
}

mod cold;
