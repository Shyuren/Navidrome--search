use search_sidecar::{ingest::Importer, store::Catalog, wire::*, Store};
use std::{fs, path::PathBuf, sync::Arc};
fn rid() -> String {
    "a".repeat(32)
}
fn owner() -> String {
    "b".repeat(64)
}
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "store-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn open(&self) -> Catalog {
        Catalog::open(&self.0, &owner(), &owner()).unwrap()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap()
    }
}
fn doc(instance: &str) -> Doc {
    serde_json::from_value(serde_json::json!({"key":{"kind":"song","id":"x"},"library":"1","name":"曲","instance":instance,"aliases":[],"genres":[],"version":"unknown","edges":[],"works":[{"work_id":"w","title":"曲","aliases":[],"media_type":"game","relation":"op","source":"tag","confidence":800}],"credits":[{"role":"composer","name":"名","aliases":[]}],"embedding_ref":{"model_id":"m","dim":2,"quant":"bin","vector_id":"v"}})).unwrap()
}
fn begin(g: &str, p: Option<&str>) -> Begin {
    Begin {
        v: 1,
        rid: rid(),
        budget_ms: 5000,
        gen: g.into(),
        parent: p.map(Into::into),
        schema: owner(),
        owner: owner(),
        base_seq: 0,
    }
}
fn batch(g: &str, i: &str) -> Batch {
    let rows = vec![doc(i)];
    Batch {
        v: 1,
        rid: rid(),
        budget_ms: 5000,
        tx: g.into(),
        part: 0,
        sha256: hex(&batch_hash(&rows).unwrap()),
        rows,
    }
}
fn publish(g: &str, p: Option<&str>) -> Publish {
    Publish {
        v: 1,
        rid: rid(),
        budget_ms: 5000,
        tx: g.into(),
        parent: p.map(Into::into),
        through: 0,
        counts: vec![1, 0, 0],
        digest: digest(&[batch_hash(&[doc("old")]).unwrap()]),
    }
}
fn install(c: &Catalog, g: &str, p: Option<&str>) -> Result<(), Error> {
    c.begin(begin(g, p))?;
    c.batch(batch(g, "old"))?;
    c.publish(publish(g, p))?;
    Ok(())
}
fn lease(c: &Catalog, g: &str) -> Result<AcquireReply, Error> {
    c.acquire(Acquire {
        v: 1,
        rid: rid(),
        budget_ms: 100,
        gen: g.into(),
    })
}
fn status(c: &Catalog) -> StatusReply {
    c.status(Status {
        v: 1,
        rid: rid(),
        budget_ms: 100,
        tx: "b".into(),
    })
    .unwrap()
}
#[test]
fn owner_lock_parts_and_cas() {
    let t = Temp::new();
    let c = t.open();
    assert!(Catalog::open(&t.0, &owner(), &owner()).is_err());
    assert!(c.begin(begin("../escape", None)).is_err());
    assert!(c
        .begin(Begin {
            owner: "c".repeat(64),
            ..begin("b", None)
        })
        .is_err());
    c.begin(begin("b", None)).unwrap();
    assert_eq!(
        c.batch(Batch {
            part: 1,
            ..batch("b", "old")
        }),
        Err(Error::Conflict)
    );
    assert_eq!(c.publish(publish("b", None)), Err(Error::Conflict));
    for _ in 0..2 {
        assert_eq!(c.batch(batch("b", "old")).unwrap().next_part, 1)
    }
    assert_eq!(c.batch(batch("b", "new")), Err(Error::Conflict));
    assert_eq!(c.publish(publish("b", Some("bad"))), Err(Error::Conflict));
    drop(c);
    assert!(Catalog::open(&t.0, &"c".repeat(64), &owner()).is_err());
    let c = t.open();
    assert_eq!(status(&c).next_part, 1);
    fs::write(t.0.join("owner"), "changed").unwrap();
    assert!(c.batch(batch("b", "old")).is_err());
    assert!(c.publish(publish("b", None)).is_err());
}
#[test]
fn every_sync_reopens_consistently() {
    let mut seen = [false; 3];
    for n in 1..40 {
        let t = Temp::new();
        let c = t.open();
        install(&c, "a", None).unwrap();
        c.fail_after_sync(n);
        let done = install(&c, "b", Some("a")).is_ok();
        drop(c);
        let c = t.open();
        if lease(&c, "b").is_ok() {
            assert_eq!(status(&c).state, State::Published);
            seen[2] |= !done
        } else {
            lease(&c, "a").unwrap();
            if let Ok(s) = c.status(Status {
                v: 1,
                rid: rid(),
                budget_ms: 100,
                tx: "b".into(),
            }) {
                match s.state {
                    State::Building => seen[0] = true,
                    State::Verified => seen[1] = true,
                    _ => panic!(),
                }
            }
        }
        if done {
            break;
        }
    }
    assert_eq!(seen, [true; 3]);
}
fn delta(g: &str, r: u64, n: u64, i: Option<&str>) -> Delta {
    Delta {
        v: 1,
        rid: rid(),
        budget_ms: 5000,
        gen: g.into(),
        rev: r,
        from: n,
        events: vec![Event {
            seq: n,
            key: doc("old").key,
            op: if i.is_some() { Op::Put } else { Op::Delete },
            doc: i.map(|s| vec![doc(s)]),
        }],
    }
}
#[test]
fn deletion_rollback_and_m5() {
    let t = Temp::new();
    let c = t.open();
    install(&c, "a", None).unwrap();
    install(&c, "b", Some("a")).unwrap();
    let l = lease(&c, "b").unwrap();
    assert_eq!(c.documents().unwrap(), [doc("old")]);
    for d in [
        delta("a", l.rev, 1, None),
        delta("b", l.rev + 1, 1, None),
        delta("b", l.rev, 2, None),
    ] {
        assert_eq!(c.delta(d), Err(Error::Conflict))
    }
    for _ in 0..2 {
        assert_eq!(c.delta(delta("b", l.rev, 1, None)).unwrap().visible, 1)
    }
    assert!(
        !c.check(Check {
            v: 1,
            rid: rid(),
            budget_ms: 50,
            lease: l.lease,
            rev: l.rev,
            refs: vec![doc("old").key]
        })
        .unwrap()
        .valid
    );
    c.rollback("a", "c", l.rev + 1).unwrap();
    let r = lease(&c, "c").unwrap().rev;
    assert!(r > l.rev + 1);
    assert!(c.documents().unwrap().is_empty());
    assert!(c.delta(delta("c", r, 2, Some("old"))).is_err());
    c.delta(delta("c", r, 2, Some("new"))).unwrap();
    drop(c);
    let c = t.open();
    assert_eq!(c.documents().unwrap(), [doc("new")]);
    let path = c.tombstone_path().unwrap();
    fs::write(&path, "corrupt").unwrap();
    assert!(lease(&c, "c").is_err());
    drop(c);
    fs::remove_file(path).unwrap();
    assert!(Catalog::open(&t.0, &owner(), &owner()).is_err());
}
#[test]
fn lease_gc_and_foreign_assets() {
    let t = Temp::new();
    let c = Arc::new(t.open());
    install(&c, "a", None).unwrap();
    let l = lease(&c, "a").unwrap();
    let pin = c.snapshot(&l.lease).unwrap();
    let other = c.clone();
    std::thread::spawn(move || {
        install(&other, "b", Some("a")).unwrap();
        install(&other, "c", Some("b")).unwrap();
        other.gc().unwrap()
    })
    .join()
    .unwrap();
    let dir = t.0.join("generations");
    c.release(Release {
        v: 1,
        rid: rid(),
        budget_ms: 100,
        lease: l.lease,
    })
    .unwrap();
    c.gc().unwrap();
    assert!(dir.join("a").exists());
    drop(pin);
    c.gc().unwrap();
    assert!(!dir.join("a").exists());
    assert!(dir.join("b").exists());
    fs::rename(dir.join("b"), dir.join("original")).unwrap();
    std::os::unix::fs::symlink(dir.join("original"), dir.join("b")).unwrap();
    let _ = c.gc();
    assert!(dir.join("original").exists());
    assert!(c.rollback("b", "d", 3).is_err());
}
#[test]
fn corrupt_generation_fails_closed() {
    let t = Temp::new();
    let c = t.open();
    install(&c, "a", None).unwrap();
    drop(c);
    fs::write(t.0.join("generations/a/0.json"), "bad").unwrap();
    assert!(Catalog::open(&t.0, &owner(), &owner()).is_err());
}
#[test]
fn wal_public_pages_and_digest() {
    let t = Temp::new();
    let path = t.0.join("navidrome.db");
    let w = rusqlite::Connection::open(&path).unwrap();
    w.execute_batch("pragma journal_mode=wal;create table user(password);create table library(id,name);insert into library values(1,'L');create table media_file(id text primary key,title,library_id,path,artist,album,updated_at);create table album(id,name,library_id,artist);create table artist(id,name,library_id);insert into media_file values('z','Z',1,'secret','','',''),('a','A',1,'secret','','','');").unwrap();
    let db = Importer::open(&path).unwrap();
    for sql in [
        "select * from media_file",
        "select * from artist",
        "select password from user",
        "select path from media_file",
        "attach ':memory:' as x",
        "delete from album",
    ] {
        assert!(!db.permits(sql), "{sql}")
    }
    let mut parts = vec![];
    let sum = db
        .scan("b", "old", 1, |b| {
            parts.push(b);
            Ok(())
        })
        .unwrap();
    let mut hashes = vec![];
    for (b, id) in parts.iter().zip(["a", "z"]) {
        assert_eq!(b.rows[0].key.id, id);
        let h = batch_hash(&b.rows).unwrap();
        assert_eq!(b.sha256, hex(&h));
        hashes.push(h)
    }
    assert_eq!(parts.len(), 2);
    assert_eq!(sum, digest(&hashes));
    assert!(db
        .scan("b", "old", 1, |_| {
            assert_eq!(
                w.query_row("pragma wal_checkpoint(truncate)", [], |r| r
                    .get::<_, i32>(0))
                    .unwrap(),
                0
            );
            w.execute("update media_file set title='X'", []).unwrap();
            Ok(())
        })
        .is_err())
}
#[test]
fn seal_limits_and_delta_recovery() {
    use std::time::Duration;
    assert!(!Catalog::seal_due(511, Duration::from_millis(249)));
    assert!(Catalog::seal_due(512, Duration::ZERO));
    assert!(Catalog::seal_due(1, Duration::from_millis(250)));
    for n in 1..30 {
        let t = Temp::new();
        let c = t.open();
        install(&c, "a", None).unwrap();
        let rev = lease(&c, "a").unwrap().rev;
        c.fail_after_sync(n);
        let d = delta("a", rev, 1, None);
        let done = c.delta(d.clone()).is_ok();
        drop(c);
        let c = t.open();
        let l = lease(&c, "a").unwrap();
        assert_eq!(l.seq == 1, c.documents().unwrap().is_empty());
        assert_eq!(c.delta(d).unwrap().visible, 1);
        if done {
            return;
        }
    }
    panic!()
}
#[test]
fn replaced_inode_and_symlink_are_never_collected() {
    let t = Temp::new();
    let c = t.open();
    install(&c, "a", None).unwrap();
    install(&c, "b", Some("a")).unwrap();
    install(&c, "c", Some("b")).unwrap();
    let p = t.0.join("generations/a/0.json");
    fs::rename(&p, p.with_extension("save")).unwrap();
    fs::write(&p, "foreign").unwrap();
    let _ = c.gc();
    assert_eq!(fs::read(&p).unwrap(), b"foreign");
    std::os::unix::fs::symlink(t.0.join("generations/a"), t.0.join("generations/d")).unwrap();
    assert!(c.begin(begin("d", Some("c"))).is_err());
}

#[test]
fn mmap_reopen_does_not_read_batch_content() {
    use std::time::{Duration, SystemTime};
    let t = Temp::new();
    let c = t.open();
    install(&c, "a", None).unwrap();
    drop(c);
    let dir = t.0.join("generations/a");
    let path = dir.join("tantivy");
    assert!(path.join("meta.json").is_file());
    let idx = search_sidecar::index::open_mmap(&path).unwrap();
    assert!(!idx.searchable_segment_ids().unwrap().is_empty());
    drop(idx);
    let batch = dir.join("0.json");
    fs::File::options()
        .write(true)
        .open(&batch)
        .unwrap()
        .set_times(
            fs::FileTimes::new().set_accessed(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
        )
        .unwrap();
    let before = fs::metadata(&batch).unwrap().accessed().unwrap();
    let c = t.open();
    lease(&c, "a").unwrap();
    assert_eq!(c.documents().unwrap(), [doc("old")]);
    assert_eq!(fs::metadata(batch).unwrap().accessed().unwrap(), before);
    drop(c);
    fs::remove_file(path.join("meta.json")).unwrap();
    assert!(Catalog::open(&t.0, &owner(), &owner()).is_err());
}

#[test]
fn pending_put_recovers_once_on_both_sides_of_segment_commit() {
    for fail in [2, 3] {
        let t = Temp::new();
        let c = t.open();
        install(&c, "a", None).unwrap();
        let d = delta("a", 1, 1, Some("replacement"));
        c.fail_after_sync(fail);
        assert!(c.delta(d.clone()).is_err());
        drop(c);
        let c = t.open();
        assert_eq!(lease(&c, "a").unwrap().rev, 2);
        assert_eq!(c.documents().unwrap(), [doc("replacement")]);
        assert_eq!(c.delta(d).unwrap().visible, 1);
        assert_eq!(lease(&c, "a").unwrap().rev, 2);
    }
}
