use super::*;
use search_sidecar::{
    wire::{batch_hash, digest, hex, Batch, Begin, Doc, Publish},
    Store,
};
use std::{fs, time::Duration};

#[test]
fn lease_lifecycle_and_fences() {
    let root = std::env::temp_dir().join(format!("session-v3-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    let hash = "a".repeat(64);
    let catalog = Arc::new(Catalog::open(&root, &hash, &hash).unwrap());
    let rid = "0".repeat(32);
    let tx = catalog
        .begin(Begin {
            v: 1,
            rid: rid.clone(),
            budget_ms: 5000,
            gen: "gen".into(),
            parent: None,
            base_seq: 0,
            schema: hash.clone(),
            owner: hash.clone(),
        })
        .unwrap()
        .tx;
    let rows:Vec<Doc>=serde_json::from_value(serde_json::json!([{"key":{"kind":"song","id":"song1"},"library":"lib","instance":"song1","name":"yesterday","aliases":[],"genres":[],"version":"unknown","edges":[]}])).unwrap();
    let part = batch_hash(&rows).unwrap();
    catalog
        .batch(Batch {
            v: 1,
            rid: rid.clone(),
            budget_ms: 5000,
            tx: tx.clone(),
            part: 0,
            sha256: hex(&part),
            rows,
        })
        .unwrap();
    catalog
        .publish(Publish {
            v: 1,
            rid,
            budget_ms: 5000,
            tx,
            parent: None,
            through: 0,
            counts: vec![1, 0, 0],
            digest: digest(&[part]),
        })
        .unwrap();
    let stamp = ReadStamp {
        generation: "gen".into(),
        owner_fingerprint: hash,
        source_key: "key".into(),
        source_instance: "instance".into(),
        logical_revision: LogicalRevision(9),
        physical_revision: PhysicalRevision(1),
        visible_seq: VisibleSeq(0),
        authorization_epoch: AuthEpoch(2),
        deletion_epoch: DeletionEpoch(3),
        policy_version: "p".into(),
        kb_version: String::new(),
        bindings_digest: String::new(),
        alias_version: "a".into(),
    };
    let acquire = |s: ReadStamp| {
        InProcessSession::acquire(
            catalog.clone(),
            SessionFence {
                current: Arc::new(move || (s.clone(), RoutingEpoch(4))),
                disabled: Arc::default(),
            },
            false,
            &Budget::default(),
        )
    };
    let mut bad = stamp.clone();
    bad.generation = "wrong".into();
    assert!(matches!(acquire(bad), Err(SearchError::Stale)));
    let mut bad = stamp.clone();
    bad.physical_revision = PhysicalRevision(0);
    assert!(matches!(acquire(bad), Err(SearchError::Stale)));
    let mut session = acquire(stamp.clone()).unwrap();
    let r = &session.guard.reader;
    std::thread::sleep(Duration::from_millis(2010));
    assert_eq!(
        catalog.validate_reader(r, &stamp.owner_fingerprint, None),
        Err(Error::Stale)
    );
    session.close().unwrap();
    session.close().unwrap();
    let plan = || SearchPlan {
        libraries: vec!["lib".into()],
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
    };
    for i in 0..512 {
        let session = acquire(stamp.clone()).unwrap();
        let hits = session.search(plan(), &session.budget).unwrap();
        assert_eq!(hits.hits[0].key.id, "song1");
        if i % 2 == 0 {
            session.cancel();
            assert_eq!(session.check(&[]), Err(SearchError::Cancelled));
            continue;
        }
        let ranked = session
            .rank(
                VerifiedHits {
                    stamp: hits.stamp,
                    accepted: vec![Accepted {
                        hit: 0,
                        proof: vec![0],
                        primary_complete: true,
                    }],
                },
                &session.budget,
            )
            .unwrap();
        assert_eq!(ranked.order, [0]);
        session.check(&[hits.hits[0].key.clone()]).unwrap();
    }
    {
        let session = acquire(stamp.clone()).unwrap();
        let hits = session.search(plan(), &session.budget).unwrap();
        assert_eq!(catalog.reader_counts().unwrap(), (1, 1, 0));
        assert!(session.search(plan(), &session.budget).is_err());
        let mut wrong = hits.stamp.clone();
        wrong.authorization_epoch = AuthEpoch(99);
        assert!(matches!(
            session.rank(
                VerifiedHits {
                    stamp: wrong,
                    accepted: vec![]
                },
                &session.budget
            ),
            Err(SearchError::Stale)
        ));
        assert!(matches!(
            session.rank(
                VerifiedHits {
                    stamp: hits.stamp,
                    accepted: vec![Accepted {
                        hit: 0,
                        proof: vec![99],
                        primary_complete: true
                    }]
                },
                &session.budget
            ),
            Err(SearchError::Engine(Error::Invalid))
        ));
    }
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let s = acquire(stamp.clone()).unwrap();
        s.search(plan(), &s.budget).unwrap();
        s.check(&[]).unwrap();
        panic!("simulated response failure")
    }));
    assert!(panic.is_err());
    assert_eq!(catalog.reader_counts().unwrap(), (0, 0, 0));
    for _ in 0..10_000 {
        drop(acquire(stamp.clone()).unwrap());
    }
    assert_eq!(catalog.reader_counts().unwrap(), (0, 0, 0));
}

#[test]
fn runtime_policy_matches_socket_and_honours_custom_quotas() {
    let b = Budget::default();
    let rows = [
        ("a", false),
        ("a", false),
        ("b", false),
        ("c", true),
        ("d", true),
    ];
    let socket = AtomicBool::new(false);
    let mut control = Control(&b, &b, Default::default());
    for limit in 1..=200 {
        assert_eq!(control.page(&rows, limit), socket.page(&rows, limit));
    }
    control.2.other_quota = 2.try_into().unwrap();
    assert_eq!(control.page(&rows, 5).unwrap(), [0, 2, 3, 4, 1]);
    b.cancel();
    assert!(control.cancelled());
}
