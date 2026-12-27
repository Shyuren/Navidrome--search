use super::*;
use isolation::{Approval, State};
use search_sidecar::{store::Catalog, Store};
use sqlite::Db;
use std::fs;
use wire::Op;
struct Fixture {
    db: Db,
    scope: Scope,
    drift: bool,
    swap: bool,
}
fn table(k: Kind) -> &'static str {
    match k {
        Kind::Song => "media_file",
        Kind::Album => "album",
        Kind::Artist => "artist",
    }
}
impl Fixture {
    fn create(dir: &Temp) -> WalSource<Self> {
        let path = dir.0.join("source.db");
        let mut s = scope();
        s.source_kind = SourceKind::Db;
        s.canonical_url = None;
        s.db_file = Some(path.to_str().unwrap().into());
        let db = Db::open(&path, false).unwrap();
        for sql in [
            "PRAGMA journal_mode=WAL",
            "CREATE TABLE library(id INTEGER)",
            "INSERT INTO library VALUES(1)",
            "CREATE TABLE property(key TEXT,value TEXT)",
            "INSERT INTO property VALUES('InstanceUUID','uuid'),('IDGeneration','1')",
        ] {
            db.query(sql, &[]).unwrap();
        }
        for t in ["media_file", "album", "artist"] {
            db.query(
                &format!("CREATE TABLE {t}(id TEXT PRIMARY KEY,updated_at TEXT,payload TEXT)"),
                &[],
            )
            .unwrap();
            db.query(&format!("CREATE INDEX i_{t} ON {t}(updated_at,id)"), &[])
                .unwrap();
        }
        WalSource {
            path,
            projection: Self {
                db,
                scope: s,
                drift: false,
                swap: false,
            },
            page_size: 500,
        }
    }
    fn write(&self, r: &Record) {
        let payload = serde_json::to_string(&(&r.doc, &r.copies)).unwrap();
        self.db
            .query(
                &format!(
                    "INSERT OR REPLACE INTO {} VALUES(?,'1970-01-01T00:16:40.000000000Z',?)",
                    table(r.doc.key.kind)
                ),
                &[&r.doc.key.id, &payload],
            )
            .unwrap();
    }
}
impl WalProjection for Fixture {
    fn probe(&mut self) -> Result<Scope> {
        Ok(self.scope.clone())
    }
    fn records(&mut self, k: Kind, id: &str, updated_at: i64) -> Result<Vec<Record>> {
        let rows = self.db.query(
            &format!("SELECT payload FROM {} WHERE id=?", table(k)),
            &[id],
        )?;
        let (doc, copies) = serde_json::from_str(&rows[0][0]).unwrap();
        if self.drift {
            self.db
                .query("INSERT INTO property VALUES('scan','active')", &[])?;
        }
        if std::mem::take(&mut self.swap) {
            let path = self.scope.db_file.as_ref().unwrap();
            fs::rename(path, format!("{path}.old")).unwrap();
            fs::copy(format!("{path}.old"), path).unwrap();
        }
        Ok(vec![Record {
            doc,
            copies,
            updated_at,
        }])
    }
}
#[test]
fn active_wal_read_only() {
    let dir = Temp::new("wal");
    let mut src = Fixture::create(&dir);
    for i in 0..501 {
        src.projection.write(&row(Kind::Song, &i.to_string()));
    }
    let bytes =
        || [dir.0.join("source.db"), dir.0.join("source.db-wal")].map(|p| fs::read(p).unwrap());
    let before = bytes();
    let ro = Db::open(&src.path, true).unwrap();
    for sql in [
        "VACUUM",
        "PRAGMA wal_checkpoint",
        "CREATE INDEX invalid ON media_file(id)",
        "PRAGMA query_only=OFF",
        "DELETE FROM property",
        "SELECT payload FROM artist",
    ] {
        assert!(ro.query(sql, &[]).is_err(), "{sql}")
    }
    let scan = src.scan(Some(1000 * SECOND)).unwrap();
    assert_eq!(scan.rows.len(), 501);
    assert_eq!(before, bytes());
    src.projection.drift = true;
    assert!(matches!(src.scan(None), Err(Error::Drift)));
    src.projection.drift = false;
    src.projection.swap = true;
    assert!(matches!(src.scan(None), Err(Error::Drift)));
}
fn catalog_roundtrip(dir: &Temp, inv: &Inventory, expected: &[Record]) {
    let rows = inv.public();
    let h = "a".repeat(64);
    let rid = "0".repeat(32);
    let open = || Catalog::open(&dir.0, &h, &h).unwrap();
    let c = open();
    let tx = c
        .begin(wire::Begin {
            v: 1,
            rid: rid.clone(),
            budget_ms: 5000,
            gen: "g".into(),
            parent: None,
            base_seq: 0,
            schema: h.clone(),
            owner: h.clone(),
        })
        .unwrap()
        .tx;
    let batch = wire::Batch {
        v: 1,
        rid: rid.clone(),
        budget_ms: 5000,
        tx: tx.clone(),
        part: 0,
        sha256: wire::hex(&crate::part_sha256(&rows).unwrap()),
        rows: rows.clone(),
    };
    let raw = wire::Message::Batch(batch.clone()).encode().unwrap();
    assert!(matches!(wire::decode("Batch",&raw),Ok(wire::Message::Batch(v)) if v==batch));
    c.batch(batch).unwrap();
    let counts = [Kind::Song, Kind::Album, Kind::Artist]
        .map(|k| rows.iter().filter(|d| d.key.kind == k).count() as u64);
    c.publish(wire::Publish {
        v: 1,
        rid: rid.clone(),
        budget_ms: 5000,
        tx,
        parent: None,
        through: 0,
        counts: counts.into(),
        digest: inv.public_chain().unwrap(),
    })
    .unwrap();
    let verify = |c: &Catalog| {
        let mut actual = c.documents().unwrap();
        actual.sort_by_key(Identity::of);
        assert_eq!(rows, actual);
        let lease = c
            .acquire(wire::Acquire {
                v: 1,
                rid: rid.clone(),
                budget_ms: 5000,
                gen: "g".into(),
            })
            .unwrap();
        for r in expected {
            let key = &r.doc.key;
            let present = rows.iter().any(|d| &d.key == key);
            assert_eq!(
                c.check(wire::Check {
                    v: 1,
                    rid: rid.clone(),
                    budget_ms: 5000,
                    lease: lease.lease.clone(),
                    rev: lease.rev,
                    refs: vec![key.clone()]
                })
                .unwrap()
                .valid,
                present
            );
        }
    };
    verify(&c);
    drop(c);
    verify(&open())
}
#[test]
fn s02_six_stages() {
    let dir = Temp::new("six");
    let mut src = Fixture::create(&dir);
    let mut p = policy();
    let mut records: Vec<_> = (0..8).map(|i| row(Kind::Song, &format!("s{i}"))).collect();
    records.extend([
        row(Kind::Album, "bad"),
        row(Kind::Album, "ok"),
        row(Kind::Artist, "ar"),
    ]);
    for (i, r) in records[..10].iter_mut().enumerate() {
        r.doc.edges.push(edge(Kind::Artist, "ar"));
        if i < 8 {
            let album = if i == 6 { "bad" } else { "ok" };
            r.doc.edges.push(edge(Kind::Album, album));
            r.copies.push(album.into());
            if i >= 6 {
                r.doc.name = "Twin".into()
            }
        }
    }
    let normal = records.clone();
    let mut third = None;
    let mut fourth = None;
    let mut fifth = None;
    for stage in 1..=6 {
        match stage {
            2 => {
                for (i, shape, raw) in [
                    (0, "lead92", "\u{92}Zero"),
                    (1, "inner10x3", "A\x10\x10\x10B"),
                    (2, "inner8d-space", "C\u{8d} D"),
                    (3, "inner92", "E\u{92}F"),
                    (8, "space-90", "G \u{90}H"),
                    (4, "private", "Test token:dummy"),
                    (5, "private", "Other password:dummy"),
                ] {
                    records[i].doc.name = raw.into();
                    if i != 5 {
                        p.verified_names.push(Approval {
                            source_key: "api".into(),
                            identity: Identity::of(&records[i].doc),
                            shape: shape.into(),
                            display: "Safe".into(),
                            aliases: vec!["Approved".into()],
                        })
                    }
                }
                records[6].copies = vec![records[8].doc.name.clone()];
            }
            3 => records[8] = normal[8].clone(),
            4 => records[6] = normal[6].clone(),
            5 => {
                src.projection
                    .db
                    .query("DELETE FROM media_file WHERE id='s0'", &[])
                    .unwrap();
            }
            6 => records[1..6].clone_from_slice(&normal[1..6]),
            _ => (),
        }
        let updated = match stage {
            1 => &records[..],
            2 => &records[..9],
            3 => &records[8..9],
            4 => &records[6..7],
            5 => &records[..0],
            _ => &records[1..6],
        };
        for r in updated {
            src.projection.write(r)
        }
        let pair = InventoryPair::read(&mut src, &p).unwrap();
        let inv = &pair.first;
        let docs = inv.public();
        let n = [State::V, State::C, State::S, State::P, State::D]
            .map(|s| inv.rows.iter().filter(|r| r.state == s).count());
        assert_eq!(
            n,
            [
                [11, 0, 0, 0, 0],
                [4, 5, 1, 1, 0],
                [5, 4, 1, 1, 0],
                [5, 4, 1, 1, 0],
                [5, 3, 1, 1, 0],
                [10, 0, 0, 0, 0]
            ][stage - 1]
        );
        assert_eq!(
            (
                docs.len(),
                docs.iter().map(|d| d.edges.len()).sum::<usize>()
            ),
            [(11, 18), (10, 16), (10, 16), (10, 16), (9, 14), (10, 16)][stage - 1]
        );
        for (i, r) in normal.iter().enumerate() {
            let found = docs.iter().find(|d| d.key == r.doc.key);
            if (i == 0 && stage >= 5) || (i == 5 && (2..6).contains(&stage)) {
                assert!(found.is_none());
                continue;
            }
            let d = found.unwrap();
            assert_eq!(d.edges, r.doc.edges);
            let expected = match (i, stage) {
                (0, 2..=4) => "Zero",
                (1, 2..=5) => "A B",
                (2, 2..=5) => "C D",
                (3, 2..=5) => "E F",
                (4, 2..=5) => "Safe",
                (8, 2) => "G H",
                _ => &r.doc.name,
            };
            assert_eq!(d.name, expected);
            let aliases = match (i, stage) {
                (1, 2..=5) => vec!["AB"],
                (2, 2..=5) => vec!["CD"],
                (3, 2..=5) => vec!["EF"],
                (4, 2..=5) => vec!["Approved"],
                (8, 2) => vec!["GH"],
                _ => vec![],
            };
            assert_eq!(d.aliases, aliases);
        }
        if stage == 2 {
            assert_eq!(
                inv.rows
                    .iter()
                    .find(|r| r.identity.id == "s5")
                    .unwrap()
                    .source_edges
                    .len(),
                2
            );
            assert!(!String::from_utf8(encode(&inv.rows).unwrap())
                .unwrap()
                .contains("dummy"))
        }
        catalog_roundtrip(&Temp::new(&format!("stage{stage}")), inv, &normal);
        match stage {
            3 => third = Some((inv.public_chain().unwrap(), inv.proof.scan.clone())),
            4 => {
                let (chain, scan) = third.take().unwrap();
                assert_eq!(chain, inv.public_chain().unwrap());
                assert_ne!(scan, inv.proof.scan);
                fourth = Some(base(&pair, &p))
            }
            5 => {
                let old = fourth.take().unwrap();
                let store = Outbox::open(&dir.0.join("log"), &old).unwrap();
                let id = Identity::of(&normal[0].doc);
                let staged = store
                    .inventory(&old, &mut src, &p, 5, BTreeSet::from([id.clone()]))
                    .unwrap();
                assert_eq!(staged.events.len(), 1);
                assert_eq!(staged.events[0].op, Op::Delete);
                assert_eq!(store.fences().unwrap(), BTreeSet::from([id]));
                fifth = Some(base(&pair, &p))
            }
            6 => {
                let old = fifth.take().unwrap();
                let store = Outbox::open(&dir.0.join("recovery"), &old).unwrap();
                assert!(
                    matches!(store.poll(&old,&mut src,&p,6),Err(Error::CandidateRequired(c)) if c.disabled)
                );
                assert!(store.current().unwrap().disabled);
                assert!(store.pending().unwrap().is_none());
            }
            _ => (),
        }
    }
}

#[test]
fn wal_lookback_compares_utc_nanoseconds() {
    let dir = Temp::new("wal-offsets");
    let mut src = Fixture::create(&dir);
    for (id, time) in [
        ("before", "2026-01-01T06:59:57-05:00"),
        ("edge", "2026-01-01T06:59:58-05:00"),
        ("nano", "2026-01-01 19:59:58.000000001+08:00"),
        ("early", "2026-01-01 19:59:57.999999999+08:00"),
        ("high", "2026-01-01T12:05:00Z"),
    ] {
        src.projection.write(&row(Kind::Song, id));
        src.projection
            .db
            .query("UPDATE media_file SET updated_at=? WHERE id=?", &[time, id])
            .unwrap();
    }
    let (cp, _) = setup(&mut src, &policy());
    assert_eq!(cp.updated_at, timestamp("2026-01-01T12:05:00Z").unwrap());
    let lower = cp.lower().unwrap();
    let mut read = |lo| {
        src.scan(Some(lo))
            .unwrap()
            .rows
            .into_iter()
            .map(|r| (r.doc.key.id, r.updated_at))
            .collect::<BTreeMap<_, _>>()
    };
    let mut expected = BTreeMap::from([
        ("edge".into(), lower),
        ("nano".into(), lower + 1),
        ("high".into(), cp.updated_at),
    ]);
    assert_eq!(read(lower), expected);
    expected.remove("edge");
    assert_eq!(read(lower + 1), expected);
}
