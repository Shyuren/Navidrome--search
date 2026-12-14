use search_sidecar::{
    ingest::projection_digest,
    store::{base_doc, BindingProjection, KbIdentity},
    wire::*,
};
use serde_json::json;
fn doc() -> Doc {
    serde_json::from_value(json!({"key":{"kind":"song","id":"s"},"library":"lib","instance":"src","name":"曲","aliases":[],"genres":[],"version":"unknown","edges":[],"works":[{"work_id":"w","title":"作品","aliases":[],"media_type":"anime","relation":"op","source":"kb","confidence":950}],"credits":[{"role":"composer","name":"作者","aliases":[]}]})).unwrap()
}
#[test]
fn base_projection_removes_all_extensions_and_preserves_digest() {
    let full = doc();
    let base = base_doc(&full);
    assert!(base.works.is_empty() && base.credits.is_empty());
    assert_eq!(base.embedding_ref, full.embedding_ref);
    assert_eq!(
        projection_digest(&full).unwrap(),
        projection_digest(&base).unwrap()
    );
}
#[test]
fn binding_slots_are_ordered_and_must_match_roles() {
    let d = doc();
    let mut p = BindingProjection {
        works: d.works.clone(),
        credits: d.credits.clone(),
        slots: vec![("person:p".into(), CreditRole::Lyricist, 950)],
    };
    assert!(p.validate().is_err());
    p.slots[0].1 = CreditRole::Composer;
    p.validate().unwrap();
    p.slots[0].2 = 849;
    assert!(p.validate().is_err());
}
#[test]
fn identity_requires_complete_versioned_binding() {
    let mut i = KbIdentity {
        version: "a".repeat(64),
        source_instance: "src".into(),
        bindings_digest: "b".repeat(64),
        dictionary_digest: "c".repeat(64),
        format: 1,
    };
    i.validate().unwrap();
    i.format = 2;
    assert!(i.validate().is_err());
}

use search_sidecar::{recall::Engine, Store};
use std::{
    fs,
    path::PathBuf,
    sync::{atomic::AtomicBool, Arc},
};
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "t23-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
struct Hook;
impl search_sidecar::store::KbSnapshot for Hook {
    fn identity(&self) -> KbIdentity {
        KbIdentity {
            version: "a".repeat(64),
            source_instance: "src".into(),
            bindings_digest: "b".repeat(64),
            dictionary_digest: "c".repeat(64),
            format: 1,
        }
    }
    fn lookup(&self, d: &Doc) -> Result<BindingProjection, Error> {
        let r = doc();
        Ok(if d.name == "曲" {
            BindingProjection {
                works: r.works,
                credits: r.credits,
                slots: vec![("person:p".into(), CreditRole::Composer, 950)],
            }
        } else {
            BindingProjection::default()
        })
    }
    fn mount(
        &self,
        _: &str,
        _: u64,
        _: u64,
        rows: &[Doc],
    ) -> Result<Arc<dyn search_sidecar::store::KbReader>, Error> {
        for r in rows {
            assert_eq!(r.works.is_empty(), r.name != "曲");
        }
        Ok(Arc::new(Hook))
    }
}
impl search_sidecar::store::KbReader for Hook {
    fn search(&self, e: &Engine, r: Search, c: &AtomicBool) -> Result<SearchReply, Error> {
        e.search_cancel(r, c)
    }
    fn rank(&self, e: &Engine, r: Rank, c: &AtomicBool) -> Result<RankReply, Error> {
        e.rank_cancel(r, c)
    }
}
fn start(c: &search_sidecar::store::Catalog) -> Batch {
    c.begin(Begin {
        v: 1,
        rid: "0".repeat(32),
        budget_ms: 5000,
        gen: "g".into(),
        parent: None,
        base_seq: 0,
        schema: "b".repeat(64),
        owner: "b".repeat(64),
    })
    .unwrap();
    Batch {
        v: 1,
        rid: "0".repeat(32),
        budget_ms: 5000,
        tx: "g".into(),
        part: 0,
        sha256: hex(&batch_hash(&[doc()]).unwrap()),
        rows: vec![doc()],
    }
}
fn install(c: &search_sidecar::store::Catalog) {
    let b = start(c);
    c.batch(b.clone()).unwrap();
    c.batch(b).unwrap();
    c.publish(Publish {
        v: 1,
        rid: "0".repeat(32),
        budget_ms: 5000,
        tx: "g".into(),
        parent: None,
        through: 0,
        counts: vec![1, 0, 0],
        digest: digest(&[batch_hash(&[doc()]).unwrap()]),
    })
    .unwrap();
}
fn acquire(c: &search_sidecar::store::Catalog, enhanced: bool) -> Result<AcquireReply, Error> {
    c.acquire_endpoint(
        Acquire {
            v: 1,
            rid: "0".repeat(32),
            budget_ms: 100,
            gen: "g".into(),
        },
        enhanced,
    )
}
#[test]
fn real_store_strips_base_reconstructs_wire_and_recovers_tuple() {
    use search_sidecar::store::Catalog;
    let t = Temp::new();
    let c = Catalog::open_with_kb(&t.0, &"b".repeat(64), &"b".repeat(64), Some(Arc::new(Hook)))
        .unwrap();
    install(&c);
    assert_eq!(c.kb_version().unwrap(), Some("a".repeat(64)));
    assert!(c.documents().unwrap()[0].works.is_empty());
    let part = fs::read_to_string(t.0.join("generations/g/0.json")).unwrap();
    assert!(!part.contains("作品") && !part.contains("作者"));
    let a = acquire(&c, true).unwrap();
    let base = acquire(&c, false).unwrap();
    assert_eq!((a.rev, a.seq), (base.rev, base.seq));
    drop(c);
    let c = Catalog::open_with_kb(&t.0, &"b".repeat(64), &"b".repeat(64), Some(Arc::new(Hook)))
        .unwrap();
    assert_eq!(c.kb_version().unwrap(), Some("a".repeat(64)));
    c.disable_kb().unwrap();
    assert!(acquire(&c, true).is_err());
    assert!(acquire(&c, false).is_ok());
    assert_eq!(c.kb_version().unwrap(), None);
}
#[test]
fn binding_conflict_is_rejected_before_part_is_written() {
    let t = Temp::new();
    let c = search_sidecar::store::Catalog::open_with_kb(
        &t.0,
        &"b".repeat(64),
        &"b".repeat(64),
        Some(Arc::new(Hook)),
    )
    .unwrap();
    let mut b = start(&c);
    b.rows[0].credits[0].role = CreditRole::Lyricist;
    b.sha256 = hex(&batch_hash(&b.rows).unwrap());
    assert!(c.batch(b).is_err());
    assert!(!t.0.join("generations/g/0.json").exists());
}
#[test]
fn put_without_confirmed_binding_clears_base_and_replays_exactly() {
    let t = Temp::new();
    let c = search_sidecar::store::Catalog::open_with_kb(
        &t.0,
        &"b".repeat(64),
        &"b".repeat(64),
        Some(Arc::new(Hook)),
    )
    .unwrap();
    install(&c);
    let mut row = base_doc(&doc());
    row.name = "new".into();
    let d = Delta {
        v: 1,
        rid: "0".repeat(32),
        budget_ms: 5000,
        gen: "g".into(),
        rev: acquire(&c, false).unwrap().rev,
        from: 1,
        events: vec![Event {
            seq: 1,
            key: row.key.clone(),
            op: Op::Put,
            doc: Some(vec![row]),
        }],
    };
    c.delta(d.clone()).unwrap();
    c.delta(d).unwrap();
    assert!(c.documents().unwrap()[0].credits.is_empty());
    assert_eq!(c.current().unwrap().1, 1);
}

#[test]
fn crash_at_each_publish_sync_restores_only_a_complete_combination() {
    use search_sidecar::store::Catalog;
    let mut completed = false;
    for n in 1..32 {
        let t = Temp::new();
        let c = Catalog::open_with_kb(&t.0, &"b".repeat(64), &"b".repeat(64), Some(Arc::new(Hook)))
            .unwrap();
        let b = start(&c);
        c.batch(b).unwrap();
        c.fail_after_sync(n);
        let result = c.publish(Publish {
            v: 1,
            rid: "0".repeat(32),
            budget_ms: 5000,
            tx: "g".into(),
            parent: None,
            through: 0,
            counts: vec![1, 0, 0],
            digest: digest(&[batch_hash(&[doc()]).unwrap()]),
        });
        drop(c);
        let c = Catalog::open_with_kb(&t.0, &"b".repeat(64), &"b".repeat(64), Some(Arc::new(Hook)))
            .unwrap();
        if c.current().is_ok() {
            assert_eq!(c.kb_version().unwrap(), Some("a".repeat(64)));
            assert!(c.documents().unwrap()[0].works.is_empty());
            acquire(&c, true).unwrap();
        } else {
            assert!(acquire(&c, true).is_err());
        }
        if result.is_ok() {
            completed = true;
            break;
        }
    }
    assert!(completed);
}
#[test]
fn lease_cannot_cross_entry_and_hot_disable_preserves_base_writes() {
    use search_sidecar::store::Catalog;
    let t = Temp::new();
    let c = Catalog::open_with_kb(&t.0, &"b".repeat(64), &"b".repeat(64), Some(Arc::new(Hook)))
        .unwrap();
    install(&c);
    let lease = acquire(&c, true).unwrap();
    let q:Search=serde_json::from_value(json!({"v":1,"rid":"0".repeat(32),"gen":"g","lease":lease.lease,"budget_ms":100,"libraries":["lib"],"kinds":["song"],"q":"曲","min_seq":0,"filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":10})).unwrap();
    assert!(c
        .search_endpoint(q.clone(), false, &AtomicBool::new(false))
        .is_err());
    c.disable_kb().unwrap();
    c.search_endpoint(q, true, &AtomicBool::new(false)).unwrap();
    let row = base_doc(&doc());
    let d = Delta {
        v: 1,
        rid: "0".repeat(32),
        budget_ms: 5000,
        gen: "g".into(),
        rev: lease.rev,
        from: 1,
        events: vec![Event {
            seq: 1,
            key: row.key.clone(),
            op: Op::Put,
            doc: Some(vec![row]),
        }],
    };
    c.delta(d).unwrap();
    assert!(acquire(&c, false).is_ok());
    drop(c);
    let c = Catalog::open(&t.0, &"b".repeat(64), &"b".repeat(64)).unwrap();
    assert_eq!(c.current().unwrap().1, 1);
    assert_eq!(c.kb_version().unwrap(), None);
}
struct Observed {
    identity: KbIdentity,
    work: String,
    person: String,
    mounted: Arc<std::sync::Mutex<Vec<Doc>>>,
}
impl search_sidecar::store::KbSnapshot for Observed {
    fn identity(&self) -> KbIdentity {
        self.identity.clone()
    }
    fn lookup(&self, d: &Doc) -> Result<BindingProjection, Error> {
        let mut p = search_sidecar::store::KbSnapshot::lookup(&Hook, d)?;
        for w in &mut p.works {
            w.work_id.clone_from(&self.work);
        }
        for s in &mut p.slots {
            s.0.clone_from(&self.person);
        }
        Ok(p)
    }
    fn mount(
        &self,
        _: &str,
        _: u64,
        _: u64,
        rows: &[Doc],
    ) -> Result<Arc<dyn search_sidecar::store::KbReader>, Error> {
        let index = tantivy::Index::create_in_ram(search_sidecar::index::schema());
        search_sidecar::index::build(&index, rows.to_vec())?;
        // Observe the committed records independently of the sidecar's private reader.
        use tantivy::schema::Value;
        #[derive(serde::Deserialize)]
        struct Record {
            doc: Doc,
        }
        let field = index.schema().get_field("record").unwrap();
        let searcher = index.reader().unwrap().searcher();
        let mut docs = Vec::new();
        for segment in searcher.segment_readers() {
            let store = segment.get_store_reader(1).unwrap();
            for id in segment.doc_ids_alive() {
                let row = store.get::<tantivy::TantivyDocument>(id).unwrap();
                let bytes = row.get_first(field).unwrap().as_bytes().unwrap();
                docs.push(serde_json::from_slice::<Record>(bytes).unwrap().doc);
            }
        }
        *self.mounted.lock().unwrap() = docs;
        Ok(Arc::new(Hook))
    }
}
#[test]
fn t23_uds_child() {
    let Some(root) = std::env::var_os("T23_SERVER_CHILD") else {
        return;
    };
    let root = PathBuf::from(root);
    let config = search_sidecar::ingest::WorkKbConfig::from_env()
        .unwrap()
        .unwrap();
    let hook = Arc::new(Observed {
        identity: config.identity,
        work: "w".into(),
        person: "person:p".into(),
        mounted: Arc::new(std::sync::Mutex::new(vec![])),
    });
    let c = search_sidecar::store::Catalog::open_with_kb(
        &root.join("data"),
        &"b".repeat(64),
        &"b".repeat(64),
        Some(hook.clone()),
    )
    .unwrap();
    install(&c);
    drop(c);
    let disable = Arc::new(AtomicBool::new(false));
    let trigger = disable.clone();
    let marker = root.join("disable");
    std::thread::spawn(move || {
        while !marker.exists() {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        trigger.store(true, std::sync::atomic::Ordering::Release);
    });
    let opts = [
        ("data-dir", root.join("data").display().to_string()),
        ("owner", "b".repeat(64)),
        ("schema", "b".repeat(64)),
        ("query-sock", root.join("ignored").display().to_string()),
        ("admin-sock", root.join("admin").display().to_string()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(search_sidecar::server::run_with_kb_control(
            "serve",
            opts,
            Some(hook),
            disable,
        ))
        .unwrap();
}
fn uds_request(
    path: &std::path::Path,
    method: &str,
    route: &str,
    body: serde_json::Value,
) -> (u16, serde_json::Value) {
    use std::io::{Read, Write};
    let mut stream = std::os::unix::net::UnixStream::connect(path).unwrap();
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(3)))
        .unwrap();
    let raw = if method == "GET" {
        String::new()
    } else {
        body.to_string()
    };
    write!(stream,"{method} {route} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{raw}",raw.len()).unwrap();
    stream.shutdown(std::net::Shutdown::Write).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let code = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (code, serde_json::from_str(body).unwrap())
}
struct ChildGuard(std::process::Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[test]
fn dual_local_listeners_pin_entries_and_hot_close_within_three_seconds() {
    use sha2::{Digest, Sha256};
    use std::time::{Duration, Instant};
    let t = Temp::new();
    fs::create_dir(t.0.join("data")).unwrap();
    fs::create_dir(t.0.join("snapshot")).unwrap();
    let dbpath = t.0.join("public.db");
    let db = rusqlite::Connection::open(&dbpath).unwrap();
    db.execute_batch("CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT)")
        .unwrap();
    for (key, value) in [
        ("kb_version", "a".repeat(64)),
        ("norm_version", "c".repeat(64)),
    ] {
        db.execute(
            "INSERT INTO meta VALUES(?1,?2)",
            rusqlite::params![key, value],
        )
        .unwrap();
    }
    drop(db);
    let hash = format!("{:x}", Sha256::digest(fs::read(&dbpath).unwrap()));
    fs::create_dir(t.0.join("snapshot").join(&hash)).unwrap();
    fs::rename(dbpath, t.0.join("snapshot").join(&hash).join("work_kb.db")).unwrap();
    fs::write(
        t.0.join("snapshot/CURRENT"),
        json!({"sha256":hash,"kb_version":"a".repeat(64)}).to_string(),
    )
    .unwrap();
    drop(rusqlite::Connection::open(t.0.join("bindings.db")).unwrap());
    let mut child = ChildGuard(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "t23_uds_child", "--nocapture"])
            .env("T23_SERVER_CHILD", &t.0)
            .env("WORK_KB_ENABLED", "true")
            .env("WORK_KB_SNAPSHOT_DIR", t.0.join("snapshot"))
            .env("WORK_KB_BINDINGS", t.0.join("bindings.db"))
            .env("WORK_KB_SOURCE_INSTANCE", "src")
            .env("WORK_KB_VERSION", "a".repeat(64))
            .env("WORK_KB_BASE_SOCKET", t.0.join("base"))
            .env("WORK_KB_ENHANCED_SOCKET", t.0.join("enhanced"))
            .spawn()
            .unwrap(),
    );
    let start = Instant::now();
    while !t.0.join("enhanced").exists() || !t.0.join("admin").exists() {
        assert!(child.0.try_wait().unwrap().is_none());
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(10));
    }
    let ready = |entry: &str| uds_request(&t.0.join(entry), "GET", "/readyz", json!({}));
    let base = ready("base");
    let enhanced = ready("enhanced");
    assert_eq!(base.0, 200);
    assert_eq!(enhanced.0, 200);
    assert!(base.1.get("kb_version").is_none());
    assert_eq!(enhanced.1["kb_version"], "a".repeat(64));
    assert_eq!(
        (base.1["gen"].clone(), base.1["seq"].clone()),
        (enhanced.1["gen"].clone(), enhanced.1["seq"].clone())
    );
    let request = json!({"v":1,"rid":"0".repeat(32),"budget_ms":100,"gen":"g"});
    let lease = uds_request(
        &t.0.join("enhanced"),
        "POST",
        "/v1/acquire",
        request.clone(),
    );
    assert_eq!(lease.0, 200);
    let check = json!({"v":1,"rid":"0".repeat(32),"budget_ms":100,"lease":lease.1["lease"],"rev":lease.1["rev"],"refs":[doc().key]});
    assert_eq!(
        uds_request(&t.0.join("base"), "POST", "/v1/check", check.clone()).0,
        409
    );
    assert_eq!(
        uds_request(&t.0.join("enhanced"), "POST", "/v1/check", check).0,
        200
    );
    let command = Instant::now();
    fs::write(t.0.join("disable"), "").unwrap();
    while ready("enhanced").1["ready"] == true {
        assert!(command.elapsed() < Duration::from_secs(3));
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        uds_request(&t.0.join("base"), "POST", "/v1/acquire", request.clone()).0,
        200
    );
    assert_eq!(
        uds_request(&t.0.join("enhanced"), "POST", "/v1/acquire", request).0,
        503
    );
    assert!(command.elapsed() < Duration::from_secs(3));
    assert!(std::process::Command::new("kill")
        .args(["-TERM", &child.0.id().to_string()])
        .status()
        .unwrap()
        .success());
    assert!(child.0.wait().unwrap().success());
}
fn observed(
    version: &str,
    work: &str,
    person: &str,
    mounted: Arc<std::sync::Mutex<Vec<Doc>>>,
) -> Arc<Observed> {
    let mut identity = search_sidecar::store::KbSnapshot::identity(&Hook);
    identity.version = version.repeat(64);
    Arc::new(Observed {
        identity,
        work: work.into(),
        person: person.into(),
        mounted,
    })
}
fn send_delta(c: &search_sidecar::store::Catalog, seq: u64, row: Option<Doc>) {
    let rev = acquire(c, false).unwrap().rev;
    c.delta(Delta {
        v: 1,
        rid: "0".repeat(32),
        budget_ms: 5000,
        gen: "g".into(),
        rev,
        from: seq,
        events: vec![Event {
            seq,
            key: doc().key,
            op: if row.is_some() { Op::Put } else { Op::Delete },
            doc: row.map(|d| vec![d]),
        }],
    })
    .unwrap();
}
#[test]
fn real_mount_put_and_delete_remove_previous_side_rows() {
    let t = Temp::new();
    let mounted = Arc::new(std::sync::Mutex::new(Vec::new()));
    let c = search_sidecar::store::Catalog::open_with_kb(
        &t.0,
        &"b".repeat(64),
        &"b".repeat(64),
        Some(observed("a", "w", "person:p", mounted.clone())),
    )
    .unwrap();
    install(&c);
    assert_eq!(mounted.lock().unwrap()[0].works[0].work_id, "w");
    let mut row = base_doc(&doc());
    row.name = "unconfirmed".into();
    send_delta(&c, 1, Some(row));
    assert!(mounted.lock().unwrap()[0].works.is_empty());
    send_delta(&c, 2, None);
    assert!(mounted.lock().unwrap().is_empty());
    drop(c);
    let c = search_sidecar::store::Catalog::open_with_kb(
        &t.0,
        &"b".repeat(64),
        &"b".repeat(64),
        Some(observed("a", "w", "person:p", mounted.clone())),
    )
    .unwrap();
    assert_eq!(c.current().unwrap().1, 2);
    assert!(mounted.lock().unwrap().is_empty());
}
#[test]
fn same_identity_changed_binding_slot_is_detected_on_restart() {
    let t = Temp::new();
    let mounted = Arc::new(std::sync::Mutex::new(Vec::new()));
    let c = search_sidecar::store::Catalog::open_with_kb(
        &t.0,
        &"b".repeat(64),
        &"b".repeat(64),
        Some(observed("a", "w", "person:p", mounted.clone())),
    )
    .unwrap();
    install(&c);
    send_delta(&c, 1, Some(doc()));
    drop(c);
    assert!(search_sidecar::store::Catalog::open_with_kb(
        &t.0,
        &"b".repeat(64),
        &"b".repeat(64),
        Some(observed("a", "w", "person:changed", mounted))
    )
    .is_err());
}
#[test]
fn cross_version_rebuild_recalculates_intervening_events_for_target() {
    use search_sidecar::store::{Catalog, KbSnapshot};
    let t = Temp::new();
    let old_rows = Arc::new(std::sync::Mutex::new(Vec::new()));
    let new_rows = Arc::new(std::sync::Mutex::new(Vec::new()));
    let c = Catalog::open_with_kb(
        &t.0,
        &"b".repeat(64),
        &"b".repeat(64),
        Some(observed("a", "w", "person:p", old_rows.clone())),
    )
    .unwrap();
    install(&c);
    let target = observed("d", "target", "person:new", new_rows.clone());
    c.stage_kb(target.clone()).unwrap();
    c.begin(Begin {
        v: 1,
        rid: "0".repeat(32),
        budget_ms: 5000,
        gen: "next".into(),
        parent: Some("g".into()),
        base_seq: 0,
        schema: "b".repeat(64),
        owner: "b".repeat(64),
    })
    .unwrap();
    let mut row = base_doc(&doc());
    target.lookup(&row).unwrap().apply(&mut row);
    let h = batch_hash(&[row.clone()]).unwrap();
    c.batch(Batch {
        v: 1,
        rid: "0".repeat(32),
        budget_ms: 5000,
        tx: "next".into(),
        part: 0,
        sha256: hex(&h),
        rows: vec![row],
    })
    .unwrap();
    send_delta(&c, 1, Some(doc()));
    assert_eq!(old_rows.lock().unwrap()[0].works[0].work_id, "w");
    c.publish(Publish {
        v: 1,
        rid: "0".repeat(32),
        budget_ms: 5000,
        tx: "next".into(),
        parent: Some("g".into()),
        through: 1,
        counts: vec![1, 0, 0],
        digest: digest(&[h]),
    })
    .unwrap();
    assert_eq!(new_rows.lock().unwrap()[0].works[0].work_id, "target");
    drop(c);
    let c = Catalog::open_with_kb(&t.0, &"b".repeat(64), &"b".repeat(64), Some(target)).unwrap();
    assert_eq!(c.kb_version().unwrap(), Some("d".repeat(64)));
}

#[test]
fn r1_store_keeps_entity_instance_under_source_snapshot() {
    use search_sidecar::store::Catalog;
    let t = Temp::new();
    let c = Catalog::open_with_kb(&t.0, &"b".repeat(64), &"b".repeat(64), Some(Arc::new(Hook)))
        .unwrap();
    let mut b = start(&c);
    b.rows[0].instance = "s".into();
    b.sha256 = hex(&batch_hash(&b.rows).unwrap());
    c.batch(b).unwrap();
}

fn r1_source(t: &Temp) -> rusqlite::Connection {
    let db = rusqlite::Connection::open(t.0.join("source.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE library(id,name);
         INSERT INTO library VALUES('lib','L');
         CREATE TABLE media_file(id TEXT PRIMARY KEY,title,artist,album,updated_at,genre);
         CREATE TABLE album(id,name,artist);
         CREATE TABLE artist(id,name);",
    )
    .unwrap();
    db
}

#[test]
fn r1_exact_envelope_keeps_all_rows() {
    use search_sidecar::ingest::Importer;
    let t = Temp::new();
    let db = r1_source(&t);
    let mut row = base_doc(&doc());
    row.key.id = "000".into();
    row.genres = vec!["x".repeat(4096); 63];
    let batch = Batch {
        v: 1,
        rid: "0".repeat(32),
        budget_ms: 5000,
        tx: "tx".into(),
        part: 0,
        sha256: "0".repeat(64),
        rows: vec![row; 32],
    };
    let limit = 8 * 1024 * 1024;
    let room = limit - serde_json::to_vec(&batch).unwrap().len();
    for (i, mut r) in batch.rows.into_iter().enumerate() {
        let width = room / 32 + usize::from(i < room % 32) - 3;
        r.genres.push("y".repeat(width));
        db.execute(
            "INSERT INTO media_file VALUES(?1,'曲','','','',?2)",
            [format!("{i:03}"), r.genres.join(";")],
        )
        .unwrap();
    }
    let mut sizes = vec![];
    Importer::open(&t.0.join("source.db"))
        .unwrap()
        .scan("tx", "src", 2048, |b| {
            sizes.push((b.rows.len(), Message::Batch(b).encode()?.len()));
            Ok(())
        })
        .unwrap();
    assert_eq!(sizes, [(32, limit)]);
}

#[test]
fn r1_unverified_credit_cannot_pass_on_slot_alone() {
    use rusqlite::Connection;
    use sha2::{Digest, Sha256};
    let t = Temp::new();
    r1_source(&t)
        .execute("INSERT INTO media_file VALUES('src','曲','','','','')", [])
        .unwrap();
    let public = t.0.join("work_kb.db");
    let kb = Connection::open(&public).unwrap();
    kb.execute_batch(
        "CREATE TABLE meta(key,value);
         CREATE TABLE person(pid,name);
         INSERT INTO person VALUES('person:p','作者');
         CREATE TABLE alias(entity_id,form,raw,priority,locale);",
    )
    .unwrap();
    let version = "a".repeat(64);
    kb.execute(
        "INSERT INTO meta VALUES('kb_version',?1),('norm_version',?2)",
        [&version, &"c".repeat(64)],
    )
    .unwrap();
    drop(kb);
    let hash = hex(&Sha256::digest(fs::read(&public).unwrap()).into());
    fs::create_dir(t.0.join(&hash)).unwrap();
    fs::rename(&public, t.0.join(&hash).join("work_kb.db")).unwrap();
    fs::write(
        t.0.join("CURRENT"),
        json!({"kb_version":version,"sha256":hash}).to_string(),
    )
    .unwrap();
    let path = t.0.join("bindings.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE binding(instance,library,song,projection,kb_version,refs,slots)",
    )
    .unwrap();
    let mut row = base_doc(&doc());
    row.key.id = "src".into();
    db.execute(
        "INSERT INTO binding VALUES('src','lib','src',?1,?2,?3,?4)",
        rusqlite::params![
            projection_digest(&row).unwrap(),
            version,
            json!({"credits":doc().credits}).to_string(),
            json!([["person:p", "composer", 950]]).to_string()
        ],
    )
    .unwrap();
    let mut import = std::process::Command::new(env!("CARGO_BIN_EXE_importer"));
    import
        .arg(t.0.join("source.db"))
        .args(["tx", "src"])
        .env("WORK_KB_ENABLED", "true")
        .env("WORK_KB_SNAPSHOT_DIR", &t.0)
        .env("WORK_KB_BINDINGS", path)
        .env("WORK_KB_SOURCE_INSTANCE", "src")
        .env("WORK_KB_VERSION", version)
        .env("WORK_KB_BASE_SOCKET", t.0.join("base"))
        .env("WORK_KB_ENHANCED_SOCKET", t.0.join("enhanced"));
    let valid = import.output().unwrap();
    assert!(valid.status.success());
    assert!(String::from_utf8(valid.stdout).unwrap().contains("作者"));
    db.execute("UPDATE binding SET refs=replace(refs,'作者','冒名')", [])
        .unwrap();
    let invalid = import.output().unwrap();
    assert!(!invalid.status.success() && invalid.stdout.is_empty());
}
