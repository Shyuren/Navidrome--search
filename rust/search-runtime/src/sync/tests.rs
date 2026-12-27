use super::*;
use std::{
    fs,
    path::PathBuf,
    time::{Duration, Instant},
};
use wire::{Edge, EdgeRole, Key, Version};
struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let p = std::env::temp_dir().join(format!("v308-{}-{name}", std::process::id()));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn scope() -> Scope {
    Scope {
        source_kind: SourceKind::Api,
        source_key: "api".into(),
        source_instance: "source".into(),
        owner_fingerprint: "owner".into(),
        instance_uuid: "uuid".into(),
        canonical_url: Some("https://example.invalid".into()),
        db_file: None,
        db_identity: None,
        libraries: BTreeSet::from(["1".into()]),
        observed_libraries: BTreeSet::from(["1".into()]),
        schema: "1".into(),
        id_generation: "1".into(),
        normalizer: "n".into(),
        capabilities: BTreeSet::from(["all".into()]),
        authorization_epoch: AuthEpoch(1),
    }
}
fn policy() -> Policy {
    Policy {
        version: "p".into(),
        ..Default::default()
    }
}
fn row(k: Kind, id: &str) -> Record {
    Record {
        doc: Doc {
            key: Key {
                kind: k,
                id: id.into(),
            },
            library: "1".into(),
            instance: id.into(),
            name: id.into(),
            aliases: vec![],
            genres: vec![],
            year: None,
            duration_ms: None,
            version: Version::Unknown,
            mbid: None,
            isrc: None,
            edges: vec![],
            works: vec![],
            credits: vec![],
            embedding_ref: None,
        },
        updated_at: 1000 * SECOND,
        copies: vec![],
    }
}
fn edge(k: Kind, id: &str) -> Edge {
    let album = k == Kind::Album;
    Edge {
        to: Key {
            kind: k,
            id: id.into(),
        },
        role: if album {
            EdgeRole::Album
        } else {
            EdgeRole::Primary
        },
        relation: if album { "album" } else { "main" }.into(),
    }
}
#[derive(Clone)]
struct Fake(Vec<Record>);
impl Source for Fake {
    fn scan(&mut self, lower: Option<i64>) -> Result<Scan> {
        let count = |k| {
            self.0
                .iter()
                .filter(|r| r.doc.key.kind == k)
                .map(|r| &r.doc.key.id)
                .collect::<BTreeSet<_>>()
                .len()
        };
        let mut before = scope();
        before
            .libraries
            .extend(self.0.iter().map(|r| r.doc.library.clone()));
        before.observed_libraries = before.libraries.clone();
        Ok(Scan {
            after: before.clone(),
            before,
            scan: "physical".into(),
            complete: true,
            stable: true,
            authoritative_counts: Counts {
                song: count(Kind::Song),
                album: count(Kind::Album),
                artist: count(Kind::Artist),
            },
            rows: self
                .0
                .iter()
                .filter(|r| lower.is_none_or(|t| r.updated_at >= t))
                .cloned()
                .collect(),
        })
    }
}
fn base(pair: &InventoryPair, p: &Policy) -> Checkpoint {
    Checkpoint::baseline(
        pair,
        p,
        Position {
            generation: "g".into(),
            logical_rev: LogicalRevision(3),
            physical_rev: PhysicalRevision(7),
            seq: -1,
        },
        Binding {
            kb_version: "v".into(),
            bindings_digest: "d".into(),
            alias_version: "a".into(),
        },
        DeletionEpoch(1),
        0,
    )
    .unwrap()
}
fn setup(src: &mut impl Source, p: &Policy) -> (Checkpoint, Outbox) {
    let cp = base(&InventoryPair::read(src, p).unwrap(), p);
    let store = Outbox::open(":memory:".as_ref(), &cp).unwrap();
    (cp, store)
}
struct Engine {
    position: Position,
    frame: Vec<u8>,
    lost: bool,
    shadow: bool,
    calls: usize,
    docs: BTreeMap<String, Doc>,
}
impl Engine {
    fn new(cp: &Checkpoint) -> Self {
        Self {
            position: cp.position.clone(),
            frame: vec![],
            lost: false,
            shadow: false,
            calls: 0,
            docs: cp
                .rows
                .iter()
                .map(|r| (r.identity.key(), r.public.clone().unwrap()))
                .collect(),
        }
    }
}
impl Coordinator for Engine {
    fn recover(&mut self, _: &StagedDelta) -> Result<Position> {
        Ok(self.position.clone())
    }
    fn verify(&mut self, c: &Checkpoint, readback: bool) -> Result<()> {
        if readback
            && (self.shadow
                || self.position != c.position
                || self.docs
                    != c.rows
                        .iter()
                        .filter_map(|r| Some((r.identity.key(), r.public.clone()?)))
                        .collect())
        {
            return Err(Error::Receipt);
        }
        Ok(())
    }
    fn apply(&mut self, bytes: &[u8], digest: &str) -> Result<Receipt> {
        self.calls += 1;
        let d: wire::Delta = serde_json::from_slice(bytes).unwrap();
        if d.from == self.position.wire()?.0 + 1 {
            assert_eq!(d.rev, self.position.physical_rev.0);
            self.position.logical_rev.0 += 1;
            self.position.physical_rev.0 += 1;
            for e in &d.events {
                self.position.seq += 1;
                assert_eq!(e.seq, self.position.wire()?.0);
                let k = format!("{}:{}", isolation::kind(e.key.kind), e.key.id);
                if let Some(docs) = &e.doc {
                    self.docs.insert(k, docs[0].clone());
                } else {
                    assert!(self.docs.remove(&k).is_some());
                }
            }
            self.frame = bytes.to_vec();
        } else if bytes != self.frame {
            return Err(Error::Conflict);
        }
        if std::mem::take(&mut self.lost) {
            return Err(Error::Receipt);
        }
        Ok(Receipt {
            position: self.position.clone(),
            applied: d.events.len() as u64,
            visible: self.position.wire()?,
            digest: digest.into(),
        })
    }
}
#[test]
fn ten_thousand_polls() {
    let p = policy();
    let mut src = Fake(vec![
        row(Kind::Album, "a"),
        row(Kind::Album, "b"),
        row(Kind::Artist, "ar"),
    ]);
    src.0[0].doc.edges.push(edge(Kind::Artist, "ar"));
    let (mut cp, db) = setup(&mut src, &p);
    let mut engine = Engine::new(&cp);
    let (mut seq, mut rev, mut h) = (-1, 0, 1000 * SECOND);
    let mut fences = BTreeSet::new();
    for n in 0..10_000 {
        if n % 100 == 0 {
            let mut drift = source_tests::pages("drift");
            drift.api.at_watermark(cp.updated_at);
            assert_eq!(db.poll(&cp, &mut drift, &p, n as i64), Err(Error::Drift));
            assert_eq!(drift.api.request_count(), 4);
            assert_eq!(db.current().unwrap(), cp);
        }
        let mode = n % 10;
        let mut removed = BTreeSet::new();
        let mut changed = true;
        match mode {
            0 => {
                let mut s = row(Kind::Song, &format!("s{n}"));
                h += 400 * SECOND;
                s.updated_at = h;
                s.doc.edges.push(edge(Kind::Album, "a"));
                src.0.push(s);
            }
            1..=3 => {
                let r = &mut src.0[mode - 1];
                r.updated_at = h - (300 + mode as i64) * SECOND;
                r.doc.name = format!("late{n}");
                changed = mode != 3;
            }
            4 => {
                src.0[3].doc.edges[0] = edge(Kind::Album, "b");
            }
            5 => {
                src.0[2].updated_at = h;
                src.0[2].doc.name = format!("artist{n}");
            }
            6 => {
                h += SECOND;
                src.0[3].updated_at = h;
                changed = false
            }
            7 => {
                let s = src.0.pop().unwrap();
                removed.insert(Identity::of(&s.doc));
                fences.extend(removed.clone());
            }
            _ => changed = false,
        }
        let s = if mode == 7 {
            db.inventory(&cp, &mut src, &p, n as i64, removed)
        } else {
            db.poll(&cp, &mut src, &p, n as i64)
        }
        .unwrap();
        assert_eq!(s.events.len(), usize::from(changed));
        if mode == 4 {
            assert_eq!(s.affected_albums, BTreeSet::from(["a".into(), "b".into()]))
        }
        if mode == 5 {
            assert!(s.affected_albums.contains("a"))
        }
        assert_eq!(
            s.digest,
            digest(&(&cp, &s.checkpoint, &s.events, &s.affected_albums)).unwrap()
        );
        assert_eq!(db.poll(&cp, &mut src, &p, 0), Err(Error::Pending));
        if mode == 4 && n % 100 == 4 {
            engine.lost = true;
            assert_eq!(db.dispatch(&mut engine), Err(Error::Receipt));
            assert_eq!(db.current().unwrap(), cp);
            assert_eq!(db.pending().unwrap().unwrap(), s);
            engine.shadow = true;
            assert_eq!(db.dispatch(&mut engine), Err(Error::Receipt));
            engine.shadow = false;
        }
        let calls = engine.calls;
        cp = db.dispatch(&mut engine).unwrap();
        assert_eq!(engine.calls - calls, usize::from(changed));
        seq += i64::from(changed);
        rev += u64::from(changed);
        assert_eq!(cp.position.seq, seq);
        assert_eq!(cp.position.logical_rev.0, 3 + rev);
        assert_eq!(cp.position.physical_rev.0, 7 + rev);
        assert_eq!(cp.position.wire().unwrap().0, (seq + 1) as u64);
        assert_eq!(cp.updated_at, h);
        assert_eq!(cp, s.checkpoint);
        assert_eq!(
            engine.docs.keys().cloned().collect::<BTreeSet<_>>(),
            src.0.iter().map(|r| Identity::of(&r.doc).key()).collect()
        );
        assert_eq!(db.fence_count().unwrap(), fences.len());
        for id in &s.removed {
            assert!(db.fenced(id).unwrap());
        }
    }
    assert_eq!(db.fences().unwrap(), fences);
}

#[test]
fn restart_replays_exactly_once() {
    let dir = Temp::new("restart");
    let path = dir.0.join("outbox");
    let mut src = Fake(vec![row(Kind::Song, "s")]);
    let p = policy();
    let (cp, _) = setup(&mut src, &p);
    let mut engine = Engine::new(&cp);
    src.0[0].doc.name = "changed".into();
    let db = Outbox::open(&path, &cp).unwrap();
    let stage = db.poll(&cp, &mut src, &p, 1).unwrap();
    drop(db);
    let db = Outbox::open(&path, &cp).unwrap();
    assert_eq!(db.pending().unwrap().unwrap(), stage);
    engine.lost = true;
    assert!(db.dispatch(&mut engine).is_err());
    drop(db);
    let db = Outbox::open(&path, &cp).unwrap();
    assert_eq!(db.dispatch(&mut engine).unwrap(), stage.checkpoint);
    assert_eq!(engine.frame, stage.frame.as_bytes());
    assert_eq!(engine.position.seq, 0);
    assert_eq!(db.poll(&cp, &mut src, &p, 1), Err(Error::Conflict));
}

#[test]
fn conflicting_replay_and_gap_keep_checkpoint() {
    let dir = Temp::new("conflict");
    let path = dir.0.join("outbox");
    let mut src = Fake(vec![row(Kind::Song, "s")]);
    let p = policy();
    let (cp, _) = setup(&mut src, &p);
    let db = Outbox::open(&path, &cp).unwrap();
    src.0[0].doc.name = "changed".into();
    let stage = db.poll(&cp, &mut src, &p, 1).unwrap();
    let mut engine = Engine::new(&cp);
    engine.position.seq += 2;
    assert_eq!(db.dispatch(&mut engine), Err(Error::Conflict));
    assert_eq!(engine.calls, 0);
    let log = sqlite::Db::open(&path, false).unwrap();
    let mut events = stage.events.clone();
    events[0].doc.as_mut().unwrap()[0].name = "different".into();
    let payload = serde_json::to_string(&events).unwrap();
    log.query("UPDATE outbox SET events=?", &[&payload])
        .unwrap();
    assert_eq!(db.pending(), Err(Error::Conflict));
    assert_eq!(db.current().unwrap(), cp);
}

#[test]
fn boundaries() {
    let p = policy();
    for n in [512, 513] {
        let mut src = Fake(vec![row(Kind::Song, "seed")]);
        let (cp, db) = setup(&mut src, &p);
        src.0
            .extend((0..n).map(|i| row(Kind::Song, &i.to_string())));
        let stage = db.poll(&cp, &mut src, &p, 1);
        if n == 512 {
            assert_eq!(stage.unwrap().events.len(), 512)
        } else {
            assert!(matches!(stage,Err(Error::CandidateRequired(c)) if c.reason=="events"));
            assert!(db.pending().unwrap().is_none())
        }
    }
    for n in [2048, 2049] {
        let mut src = Fake(
            (1..=n)
                .map(|i| {
                    let mut r = row(Kind::Song, "s");
                    r.doc.library = i.to_string();
                    r
                })
                .collect(),
        );
        let (cp, db) = setup(&mut src, &p);
        src.0[0].doc.name = "changed".into();
        let stage = db.poll(&cp, &mut src, &p, 1);
        if n == 2048 {
            assert_eq!(stage.unwrap().events[0].doc.as_ref().unwrap().len(), n)
        } else {
            assert!(matches!(stage,Err(Error::CandidateRequired(c)) if c.reason=="key_docs"))
        }
    }
    let mut src = Fake(vec![row(Kind::Song, "seed")]);
    let (cp, db) = setup(&mut src, &p);
    src.0.extend((0..32).map(|i| {
        let mut r = row(Kind::Song, &i.to_string());
        r.doc.genres = vec!["g".repeat(4096); 64];
        r
    }));
    assert!(
        matches!(db.poll(&cp,&mut src,&p,1),Err(Error::CandidateRequired(c)) if c.reason=="event_bytes")
    );
}

#[path = "s02.rs"]
mod s02;

#[path = "source_tests.rs"]
mod source_tests;
