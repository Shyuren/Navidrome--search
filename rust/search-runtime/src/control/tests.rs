use super::*;
use search_sidecar::wire::{Event, Op};
use std::{
    fs,
    io::Write,
    path::PathBuf,
    process::Command,
    sync::{Barrier, LazyLock},
};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let root = if Path::new("/dev/shm").is_dir() {
            PathBuf::from("/dev/shm")
        } else {
            std::env::temp_dir()
        };
        let dir = root.join(format!(
            "control-{}-{}",
            std::process::id(),
            ID.fetch_add(1, SeqCst)
        ));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
    fn open(&self, create: bool) -> CoordinatorControl {
        CoordinatorControl::open(&self.0, source(), create).unwrap()
    }
    fn active(&self) -> CoordinatorControl {
        let c = self.open(true);
        let p = initial(&c);
        c.prepare(p).unwrap();
        c.publish(applied).unwrap();
        c.refresh(|_| true).unwrap();
        c
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap()
    }
}
fn source() -> Source<'static> {
    Source {
        key: "test",
        url: "local",
        user: "reader",
        index: "index",
    }
}
fn initial(c: &CoordinatorControl) -> PublishIntent {
    let b = c.binding().unwrap();
    PublishIntent {
        forward: None,
        target: Manifest {
            stamp: ReadStamp {
                source_key: b.source_key,
                source_instance: b.source_instance,
                owner_fingerprint: b.owner_fingerprint,
                generation: "g1".into(),
                logical_revision: LogicalRevision(0),
                physical_revision: PhysicalRevision(12),
                visible_seq: VisibleSeq(0),
                authorization_epoch: AuthEpoch(0),
                deletion_epoch: DeletionEpoch(0),
                policy_version: "policy".into(),
                kb_version: "kb".into(),
                bindings_digest: hash(b"bindings"),
                alias_version: "v1".into(),
            },
            source_digest: hash(b"source"),
            chain_digest: chain_digest(&[]),
            shadow_digest: hash(b"shadow"),
        },
        body: Body::Publish {
            tx: "tx".into(),
            parent: None,
            through: 0,
            counts: vec![0; 3],
            digest: chain_digest(&[]),
        },
        fences: vec![],
    }
}
fn evidence(m: &Manifest) -> Box<Evidence> {
    Box::new(Evidence {
        active: m.clone(),
        latest: m.clone(),
        reader: m.stamp.clone(),
        private_source: b"source".to_vec(),
        parts: vec![],
        shadow: b"shadow".to_vec(),
    })
}
fn applied(p: &PublishIntent) -> Observation {
    Observation::Applied(evidence(&p.target), p.receipt())
}
fn deletion(c: &CoordinatorControl, n: u64) -> SourceFence {
    SourceFence {
        source_instance: c.binding().unwrap().source_instance,
        entity: InstanceRef {
            library: 1,
            kind: Kind::Song,
            entity_id: "id".into(),
            entity_instance: "old".into(),
        },
        source_delete_seq: n,
        ever_public: false,
    }
}
fn delta(c: &CoordinatorControl) -> PublishIntent {
    let mut p = initial(c);
    let mut f = deletion(c, 20);
    f.ever_public = true;
    let s = &mut p.target.stamp;
    s.visible_seq = VisibleSeq(1);
    s.logical_revision = LogicalRevision(1);
    s.physical_revision = PhysicalRevision(13);
    s.deletion_epoch = DeletionEpoch(1);
    p.body = Body::Delta {
        gen: s.generation.clone(),
        rev: 12,
        from: 1,
        events: vec![Event {
            seq: 1,
            key: f.entity.key(),
            op: Op::Delete,
            doc: None,
        }],
    };
    p.fences.push(f);
    p
}
struct Reader(ReadStamp);
impl SearchSession for Reader {
    fn stamp(&self) -> ReadStamp {
        self.0.clone()
    }
    fn search(&self, _: SearchPlan, _: &Budget) -> std::result::Result<CandidateSet, SearchError> {
        unreachable!()
    }
    fn rank(&self, _: VerifiedHits, _: &Budget) -> std::result::Result<RankedSet, SearchError> {
        unreachable!()
    }
    fn check(&self, _: &[EntityRef]) -> std::result::Result<(), SearchError> {
        Ok(())
    }
}
fn reader(s: &ReadStamp) -> Result<Reader> {
    Ok(Reader(s.clone()))
}

#[test]
fn competing_process() {
    if let Some(path) = std::env::var_os("CONTROL_TEST_LOCK") {
        for _ in 0..100 {
            assert!(CoordinatorControl::open(Path::new(&path), source(), false).is_err());
        }
        return;
    }
    let d = Temp::new();
    let c = d.active();
    assert!(CoordinatorControl::open(&d.0, source(), false).is_err());
    assert!(Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "control::tests::competing_process"])
        .env("CONTROL_TEST_LOCK", &d.0)
        .status()
        .unwrap()
        .success());
    drop(c);
    assert_eq!(d.open(false).snapshot().routing_epoch, RoutingEpoch(2));
}

#[test]
fn lost_reply_and_replay() {
    let d = Temp::new();
    let c = d.active();
    let p = delta(&c);
    c.prepare(p.clone()).unwrap();
    assert!(c.publish(|_| Observation::Unknown).unwrap().is_none());
    drop(c);
    let c = d.open(false);
    assert_eq!(c.snapshot().recovery, RecoveryState::Recovering);
    assert!(c.acquire(reader).is_err());
    c.recover(|_| Observation::Unwritten(Some(evidence(&initial_manifest(&p)))))
        .unwrap();
    assert_eq!(c.snapshot().recovery, RecoveryState::Prepared);
    drop(c);
    let c = d.open(false);
    assert_eq!(c.recover(applied).unwrap(), Some(p.receipt()));
    drop(c);
    for epoch in 4..8 {
        let c = d.open(false);
        assert_eq!(c.snapshot().routing_epoch, RoutingEpoch(epoch));
        c.verify_active(&evidence(&p.target)).unwrap();
        assert_eq!(c.prepare(p.clone()).unwrap(), Some(p.receipt()));
        assert_eq!(c.snapshot().stamp.as_ref(), Some(&p.target.stamp));
        c.inspect(|l| {
            assert!(l.event(LocalSeq(0)).is_some());
            assert!(l.event(LocalSeq(1)).is_none());
            assert!(l.source_fence(&p.fences[0].entity).is_some());
        })
        .unwrap();
        let mut changed = p.clone();
        changed.fences[0].source_delete_seq += 1;
        assert!(c.prepare(changed).is_err());
    }
}
fn initial_manifest(p: &PublishIntent) -> Manifest {
    let mut m = p.target.clone();
    m.stamp.logical_revision = LogicalRevision(0);
    m.stamp.physical_revision = PhysicalRevision(12);
    m.stamp.visible_seq = VisibleSeq(0);
    m.stamp.deletion_epoch = DeletionEpoch(0);
    m
}
#[test]
fn rejects_gaps_mismatches_and_historical_publish() {
    let d = Temp::new();
    let c = d.active();
    let p = delta(&c);
    let mut gap = p.clone();
    if let Body::Delta { events, .. } = &mut gap.body {
        events[0].seq = 2;
    }
    assert!(c.prepare(gap).is_err());
    c.verify_active(&evidence(&initial(&c).target)).unwrap();
    c.prepare(p.clone()).unwrap();
    for i in 0..3 {
        let mut e = evidence(&p.target);
        match i {
            0 => e.reader.physical_revision = PhysicalRevision(14),
            1 => e.shadow.clear(),
            _ => e.active.stamp.generation = "retired".into(),
        }
        assert!(c.recover(|_| Observation::Applied(e, p.receipt())).is_err());
        assert_eq!(c.snapshot().recovery, RecoveryState::Blocked);
        assert!(c.acquire(reader).is_err());
    }
    drop(c);
    assert!(CoordinatorControl::open(
        &d.0,
        Source {
            user: "other",
            ..source()
        },
        false
    )
    .is_err());
    fs::remove_file(d.0.join("journal.db")).unwrap();
    for create in [true, false] {
        assert!(CoordinatorControl::open(&d.0, source(), create).is_err())
    }
}
#[test]
fn private_fence_and_isolation() {
    let d = Temp::new();
    let c = d.active();
    let f = deletion(&c, 2);
    c.delete(std::slice::from_ref(&f)).unwrap();
    c.delete(std::slice::from_ref(&f)).unwrap();
    assert_eq!(
        c.snapshot().stamp.as_ref().unwrap().deletion_epoch,
        DeletionEpoch(1)
    );
    assert!(c.inspect(|l| l.event(LocalSeq(0)).is_none()).unwrap());
    assert!(c
        .acquire(reader)
        .unwrap()
        .commit(std::slice::from_ref(&f.entity), |_| true, || panic!())
        .is_err());
    let mut new = f.entity.clone();
    new.entity_instance = "new".into();
    c.acquire(reader)
        .unwrap()
        .commit(&[new], |_| true, || Ok(()))
        .unwrap();
    assert!(c.delete(&[deletion(&c, 1)]).is_err());
    c.isolate().unwrap();
    drop(c);
    let c = d.open(false);
    assert_eq!(c.snapshot().recovery, RecoveryState::Blocked);
    assert!(c.inspect(|l| l.source_fence(&f.entity).is_some()).unwrap());
}
static BASE: LazyLock<Instant> = LazyLock::new(Instant::now);
#[test]
fn stale_boundary() {
    static MS: AtomicUsize = AtomicUsize::new(0);
    let d = Temp::new();
    let mut c = d.active();
    c.clock = || *BASE + Duration::from_millis(MS.load(SeqCst) as u64);
    c.gate.write().unwrap().healthy = None;
    c.refresh(|_| true).unwrap();
    MS.store(1999, SeqCst);
    let lease = c.acquire(reader).unwrap();
    MS.store(2000, SeqCst);
    assert!(lease.commit(&[], |_| true, || panic!()).is_err());
    assert!(c.acquire(reader).is_err());
    MS.store(2001, SeqCst);
    assert!(c.acquire(reader).is_err());
}

#[test]
fn ten_thousand_header_races() {
    const HEADER: &[u8] = b"HTTP/1.1 200 OK\r\n\r\n";
    let d = Temp::new();
    let mut c = d.active();
    static TICKS: AtomicUsize = AtomicUsize::new(0);
    c.clock = || *BASE + Duration::from_millis(TICKS.load(SeqCst) as u64);
    c.gate.write().unwrap().healthy = Some(*BASE);
    let barrier = Barrier::new(2);
    let transport = Mutex::new(Vec::new());
    let send = || transport.lock().unwrap().write_all(HEADER);
    let f = deletion(&c, 0);
    thread::scope(|scope| {
        scope.spawn(|| {
            for i in 0..10000 {
                let lease = c.acquire(reader).unwrap();
                if i % 5 == 3 {
                    lease
                        .commit(
                            &[],
                            |_| true,
                            || {
                                barrier.wait();
                                barrier.wait();
                                send()
                            },
                        )
                        .unwrap();
                } else {
                    barrier.wait();
                    barrier.wait();
                    if i % 5 == 4 && i % 3 == 1 {
                        assert!(lease
                            .commit(
                                &[],
                                |_| {
                                    TICKS.fetch_add(300, SeqCst);
                                    true
                                },
                                send
                            )
                            .is_err());
                    } else if i % 5 == 4 && i % 3 == 0 {
                        drop(lease)
                    } else {
                        assert!(lease.commit(&[], |_| true, send).is_err());
                    }
                }
                barrier.wait();
                barrier.wait();
            }
        });
        for i in 0..10000 {
            barrier.wait();
            match i % 5 {
                0 => {
                    let mut f = f.clone();
                    f.source_delete_seq = i;
                    c.delete(&[f]).unwrap();
                }
                1 => c.revoke().unwrap(),
                2 => {
                    let mut p = initial(&c);
                    let old = c.snapshot().stamp.clone().unwrap();
                    p.target.stamp = old.clone();
                    p.target.stamp.generation = format!("gen{i}");
                    if let Body::Publish { parent, .. } = &mut p.body {
                        *parent = Some(old.generation);
                    }
                    c.prepare(p).unwrap();
                }
                3 => assert!(c.gate.try_write().is_err()),
                _ if i % 3 == 2 => {
                    TICKS.fetch_add(2000, SeqCst);
                }
                _ => (),
            }
            barrier.wait();
            match i % 5 {
                2 => {
                    c.publish(applied).unwrap();
                }
                3 => {
                    c.revoke().unwrap();
                    assert_eq!(*transport.lock().unwrap(), HEADER);
                }
                _ => (),
            }
            barrier.wait();
            assert_eq!(c.readers.load(SeqCst), 0);
            let mut headers = transport.lock().unwrap();
            if i % 5 != 3 {
                assert!(headers.is_empty())
            }
            headers.clear();
            c.refresh(|_| true).unwrap();
            barrier.wait();
        }
    });
}

#[test]
fn missing_tail_blocks_restart() {
    let d = Temp::new();
    let c = d.active();
    c.revoke().unwrap();
    c.inspect(|log| log.owner.truncate_tail()).unwrap();
    drop(c);
    assert!(CoordinatorControl::open(&d.0, source(), false).is_err());
}
#[test]
fn switch_drains_and_blocks_unproved_rollback() {
    let d = Temp::new();
    let c = d.active();
    let m = initial(&c).target;
    let lease = c.acquire(reader).unwrap();
    thread::scope(|scope| {
        let switch = scope.spawn(|| c.switch("tantivy", || Some(*evidence(&m))));
        while !lease.cancelled() && !switch.is_finished() {
            thread::yield_now();
        }
        assert!(lease.commit(&[], |_| true, || panic!()).is_err());
        switch.join().unwrap().unwrap();
    });
    c.switch("tantivy", || panic!()).unwrap();
    assert_eq!(c.snapshot().routing_epoch, RoutingEpoch(2));
    assert!(c.switch("sqlite", || None).is_err());
    assert_eq!(c.snapshot().routing_epoch, RoutingEpoch(2));
    drop(c);
    let c = d.open(false);
    assert_eq!(c.snapshot().backend, "tantivy");
    assert_eq!(c.snapshot().recovery, RecoveryState::Blocked);
}
#[test]
fn pending_revoke_prevents_engine_write() {
    let d = Temp::new();
    let c = d.active();
    c.prepare(delta(&c)).unwrap();
    c.revoke().unwrap();
    assert!(c.publish(|_| panic!()).is_err());
}

#[test]
fn stage_reply_retained_and_abort_scoped() {
    let d = Temp::new();
    let c = d.open(true);
    let begin = StageIntent {
        generation: "g1".into(),
        body: StageBody::Begin {
            gen: "g1".into(),
            parent: None,
            base_seq: 0,
            schema: hash(b"schema"),
            owner: c.binding().unwrap().owner_fingerprint,
        },
    };
    assert!(c.prepare_stage(begin.clone()).unwrap().is_none());
    drop(c);
    let c = d.open(false);
    assert_eq!(c.snapshot().recovery, RecoveryState::Recovering);
    let reply = StageReply::Begin { tx: "tx".into() };
    c.confirm_stage(reply.clone()).unwrap();
    assert_eq!(c.prepare_stage(begin).unwrap(), Some(reply));
    c.prepare_stage(StageIntent {
        generation: "g1".into(),
        body: StageBody::Abort { tx: "tx".into() },
    })
    .unwrap();
    c.confirm_stage(StageReply::Abort { aborted: true })
        .unwrap();
    drop(c);
    let c = d.open(false);
    assert!(c.prepare(initial(&c)).is_err());
}
#[test]
fn wildcard_is_library_scoped_and_refs_are_bounded() {
    let d = Temp::new();
    let c = d.active();
    let mut f = deletion(&c, 1);
    let mut key = f.entity.clone();
    f.entity.entity_instance.clear();
    c.delete(&[f]).unwrap();
    assert!(c
        .acquire(reader)
        .unwrap()
        .commit(std::slice::from_ref(&key), |_| true, || panic!())
        .is_err());
    key.library += 1;
    c.acquire(reader)
        .unwrap()
        .commit(std::slice::from_ref(&key), |_| true, || Ok(()))
        .unwrap();
    assert!(c
        .acquire(reader)
        .unwrap()
        .commit(&vec![key; 2049], |_| true, || panic!())
        .is_err());
}

#[test]
fn forwarded_delta_maps_child_to_parent_receipt() {
    let d = Temp::new();
    let c = d.active();
    let mut p = delta(&c);
    p.forward = Some(Forward {
        child: "child".into(),
        logical: LogicalRevision(1),
        parent_digest: hash(&p.canonical().unwrap()),
    });
    c.prepare(p.clone()).unwrap();
    drop(c);
    let c = d.open(false);
    c.recover(applied).unwrap();
    c.inspect(|log| {
        let (forward, revision, r) = log.forwarded("child", LogicalRevision(1)).unwrap();
        assert_eq!(forward.parent_digest, hash(&p.canonical().unwrap()));
        assert_eq!(revision, p.target.stamp.logical_revision);
        assert_eq!(*r, p.receipt());
    })
    .unwrap();
}
#[test]
fn isolation_and_failed_transport_release_reader() {
    let d = Temp::new();
    let c = d.active();
    let error = c.acquire(reader).unwrap().commit(
        &[],
        |_| true,
        || Err(std::io::ErrorKind::BrokenPipe.into()),
    );
    assert!(matches!(error, Err(Failure::Io(_))));
    let lease = c.acquire(reader).unwrap();
    c.isolate().unwrap();
    assert!(lease.commit(&[], |_| true, || panic!()).is_err());
    assert_eq!(c.readers.load(SeqCst), 0);
}

#[test]
fn confirmed_batch_cannot_revive_deleted_instance() {
    use search_sidecar::wire::{hex, Doc, Version};
    let d = Temp::new();
    let c = d.open(true);
    let mut p = initial(&c);
    let f = deletion(&c, 1);
    let rows = vec![Doc {
        key: f.entity.key(),
        library: "1".into(),
        instance: "old".into(),
        name: "song".into(),
        aliases: vec![],
        genres: vec![],
        year: None,
        duration_ms: None,
        version: Version::Studio,
        mbid: None,
        isrc: None,
        edges: vec![],
        works: vec![],
        credits: vec![],
        embedding_ref: None,
    }];
    let part = part_sha256(&rows).unwrap();
    let stage = |body| StageIntent {
        generation: "g1".into(),
        body,
    };
    c.prepare_stage(stage(StageBody::Begin {
        gen: "g1".into(),
        parent: None,
        base_seq: 0,
        schema: hash(b"schema"),
        owner: c.binding().unwrap().owner_fingerprint,
    }))
    .unwrap();
    c.confirm_stage(StageReply::Begin { tx: "tx".into() })
        .unwrap();
    c.prepare_stage(stage(StageBody::Batch {
        tx: "tx".into(),
        part: 0,
        sha256: hex(&part),
        rows,
    }))
    .unwrap();
    c.confirm_stage(StageReply::Batch { next_part: 1 }).unwrap();
    p.target.chain_digest = chain_digest(&[part]);
    if let Body::Publish { digest, counts, .. } = &mut p.body {
        *digest = p.target.chain_digest.clone();
        *counts = vec![0, 0, 1];
    }
    c.delete(&[f]).unwrap();
    drop(c);
    let c = d.open(false);
    p.target.stamp.deletion_epoch = DeletionEpoch(1);
    assert!(c.prepare(p).is_err());
    assert!(c.pending().unwrap().is_none());
    assert!(c.snapshot().stamp.is_none());
    assert!(c.publish(|_| panic!()).is_err());
}

#[test]
fn stale_prepare_settles_only_after_unwritten_proof() {
    let d = Temp::new();
    let c = d.active();
    let mut p = delta(&c);
    let mut old = initial(&c).target;
    c.prepare(p.clone()).unwrap();
    c.revoke().unwrap();
    assert!(c.publish(|_| panic!()).is_err());
    drop(c);
    let c = d.open(false);
    c.recover(|_| Observation::Unknown).unwrap();
    assert_eq!(c.pending().unwrap(), Some(p.clone()));
    old.stamp.authorization_epoch = AuthEpoch(1);
    c.recover(|_| Observation::Unwritten(Some(evidence(&old))))
        .unwrap();
    assert!(c.pending().unwrap().is_none());
    drop(c);
    let c = d.open(false);
    assert!(c.pending().unwrap().is_none());
    assert_eq!(c.snapshot().stamp.as_ref(), Some(&old.stamp));
    c.inspect(|l| {
        assert!(l.receipt(&p).unwrap().is_none());
        assert!(l.event(LocalSeq(0)).is_none());
        assert!(l.source_fence(&p.fences[0].entity).is_none());
    })
    .unwrap();
    c.verify_active(&evidence(&old)).unwrap();
    p.target.stamp.authorization_epoch = AuthEpoch(1);
    assert!(c.prepare(p.clone()).unwrap().is_none());
    assert_eq!(c.publish(applied).unwrap(), Some(p.receipt()));
}

#[test]
fn late_success_cannot_override_newer_probe_failure() {
    static NOW: LazyLock<Instant> = LazyLock::new(Instant::now);
    static MS: AtomicUsize = AtomicUsize::new(0);
    let d = Temp::new();
    let mut c = d.active();
    c.clock = || *NOW + Duration::from_millis(MS.load(SeqCst) as u64);
    for advance in [1, 0] {
        c.refresh(|_| {
            MS.fetch_add(advance, SeqCst);
            c.refresh(|_| false).unwrap();
            assert!(c.acquire(reader).is_err());
            true
        })
        .unwrap();
        assert!(c.acquire(reader).is_err());
        c.refresh(|_| true).unwrap();
        assert!(c.acquire(reader).is_ok());
    }
}

#[test]
fn isolated_revoked_prepare_requires_proof_and_switch() {
    let d = Temp::new();
    let c = d.active();
    let mut p = delta(&c);
    let mut old = initial(&c).target;
    c.prepare(p.clone()).unwrap();
    c.revoke().unwrap();
    c.isolate().unwrap();
    drop(c);

    let c = d.open(false);
    assert_eq!(c.snapshot().recovery, RecoveryState::Blocked);
    assert!(c.recover(|_| Observation::Unknown).is_err());
    assert!(c.recover(applied).is_err());
    assert!(c.recover(|_| Observation::Unwritten(None)).is_err());
    assert_eq!(c.pending().unwrap(), Some(p.clone()));
    assert!(c.switch("sqlite", || panic!()).is_err());
    old.stamp.authorization_epoch = AuthEpoch(1);
    c.recover(|_| Observation::Unwritten(Some(evidence(&old))))
        .unwrap();
    assert!(c.pending().unwrap().is_none());
    assert_eq!(c.snapshot().recovery, RecoveryState::Blocked);
    drop(c);

    let c = d.open(false);
    assert_eq!(c.snapshot().recovery, RecoveryState::Blocked);
    assert!(c.pending().unwrap().is_none());
    assert!(c.inspect(|l| l.receipt(&p)).unwrap().unwrap().is_none());
    p.target.stamp.authorization_epoch = AuthEpoch(1);
    assert!(c.prepare(p.clone()).is_err());
    c.switch("sqlite", || Some(*evidence(&old))).unwrap();
    assert!(c.prepare(p.clone()).unwrap().is_none());
    assert_eq!(c.publish(applied).unwrap(), Some(p.receipt()));
}

#[test]
fn restart_publication_matrix() {
    for active in [false, true] {
        for pending in [false, true] {
            for blocked in [false, true] {
                let d = Temp::new();
                let c = if active { d.active() } else { d.open(true) };
                let mut p = if active { delta(&c) } else { initial(&c) };
                let mut old = active.then(|| initial(&c).target);
                if pending {
                    c.prepare(p.clone()).unwrap();
                    c.revoke().unwrap();
                    if let Some(m) = &mut old {
                        m.stamp.authorization_epoch = AuthEpoch(1);
                    }
                }
                if blocked {
                    c.isolate().unwrap();
                }
                drop(c);

                let c = d.open(false);
                let expected = if blocked {
                    RecoveryState::Blocked
                } else if pending {
                    RecoveryState::Recovering
                } else {
                    RecoveryState::Boot
                };
                assert_eq!(c.snapshot().recovery, expected);
                assert_eq!(c.snapshot().stamp.is_some(), active);
                c.refresh(|_| true).unwrap();
                assert!(c.acquire(reader).is_err());
                if pending {
                    assert!(c.resume_boot().is_err());
                    assert_eq!(c.pending().unwrap(), Some(p.clone()));
                    c.recover(|_| Observation::Unwritten(old.as_ref().map(evidence)))
                        .unwrap();
                    assert!(c.pending().unwrap().is_none());
                    p.target.stamp.authorization_epoch = AuthEpoch(1);
                    if !active {
                        p.target.stamp.generation = "g2".into();
                        if let Body::Publish { tx, .. } = &mut p.body {
                            *tx = "fresh".into();
                        }
                    }
                }
                drop(c);

                let c = d.open(false);
                assert!(c.pending().unwrap().is_none());
                assert_eq!(c.inspect(|l| l.route.blocked).unwrap(), blocked);
                if let Some(m) = &old {
                    assert!(c.resume_boot().is_err());
                    if blocked {
                        assert!(c.verify_active(&evidence(m)).is_err());
                        c.switch("sqlite", || Some(*evidence(m))).unwrap();
                    } else {
                        c.verify_active(&evidence(m)).unwrap();
                    }
                } else {
                    if blocked {
                        c.resume_boot().unwrap();
                    }
                    assert_eq!(c.snapshot().recovery, RecoveryState::Boot);
                    assert!(c.snapshot().stamp.is_none());
                    c.refresh(|_| true).unwrap();
                    assert!(c.acquire(reader).is_err());
                }
                drop(c);

                let c = d.open(false);
                assert_eq!(c.snapshot().recovery, RecoveryState::Boot);
                if let Some(m) = &old {
                    c.verify_active(&evidence(m)).unwrap();
                }
                assert!(c.prepare(p.clone()).unwrap().is_none());
                c.refresh(|_| true).unwrap();
                assert!(c.acquire(reader).is_err());
                assert_eq!(c.publish(applied).unwrap(), Some(p.receipt()));
                assert_eq!(c.snapshot().stamp, Some(p.target.stamp));
                c.refresh(|_| true).unwrap();
                assert!(c.acquire(reader).is_ok());
            }
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn reopen_while_child_holds_inherited_directory_fd() {
    use std::io::Read;
    use std::os::fd::AsRawFd;
    use std::os::unix::{net::UnixStream, process::CommandExt};
    use std::time::Duration;

    unsafe extern "C" {
        fn read(fd: i32, buf: *mut u8, len: usize) -> isize;
        fn write(fd: i32, buf: *const u8, len: usize) -> isize;
    }

    let d = Temp::new();
    let mut owner = d.active();
    for _ in 0..50 {
        let (mut parent, child) = UnixStream::pair().unwrap();
        for socket in [&parent, &child] {
            socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
        }
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "control::tests::competing_process"])
            .env("CONTROL_TEST_LOCK", &d.0)
            .stdout(std::process::Stdio::null());
        let fd = child.as_raw_fd();
        // SAFETY: child stays alive throughout spawn. Only async-signal-safe
        // syscalls use the inherited fd and a single stack byte before exec.
        unsafe {
            command.pre_exec(move || {
                let mut byte = 1;
                if write(fd, &byte, 1) != 1 || read(fd, &mut byte, 1) != 1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let process = std::thread::spawn(move || command.status().unwrap());
        parent.read_exact(&mut [0]).unwrap();
        drop(owner);
        let reopened = CoordinatorControl::open(&d.0, source(), false);
        parent.write_all(&[1]).unwrap();
        assert!(process.join().unwrap().success());
        owner = reopened.unwrap();
        assert!(CoordinatorControl::open(&d.0, source(), false).is_err());
    }
}

#[test]
fn continuous_heartbeat_preserves_reads_and_real_fences() {
    let d = Temp::new();
    let c = d.active();
    let start = Barrier::new(5);
    thread::scope(|scope| {
        scope.spawn(|| {
            start.wait();
            for _ in 0..20_000 {
                c.refresh(|_| true).unwrap();
            }
        });
        for _ in 0..4 {
            scope.spawn(|| {
                start.wait();
                for _ in 0..2500 {
                    c.acquire(reader)
                        .unwrap()
                        .commit(&[], |_| true, || Ok(()))
                        .unwrap();
                }
            });
        }
    });
    for revoke in [false, true] {
        let leases: Vec<_> = (0..64).map(|_| c.acquire(reader).unwrap()).collect();
        if revoke {
            c.revoke().unwrap();
        } else {
            c.refresh(|_| false).unwrap();
        }
        for lease in leases {
            assert!(lease.commit(&[], |_| true, || panic!()).is_err());
        }
        c.refresh(|_| true).unwrap();
    }
}
