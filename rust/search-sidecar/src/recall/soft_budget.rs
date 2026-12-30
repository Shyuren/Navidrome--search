use super::*;
use crate::work_kb::{build, Alias, BindingEdge, BindingRow, Identity, WorkKbHandle};
use serde_json::json;
use std::cell::Cell;

fn doc(id: usize, name: &str) -> Doc {
    serde_json::from_value(json!({
        "key":{"kind":"song","id":format!("s{id:05}")},"library":"one","instance":"i",
        "name":name,"aliases":[],"genres":[],"year":null,"duration_ms":null,
        "version":"unknown","mbid":null,"isrc":null,"edges":[]
    }))
    .unwrap()
}

fn request(q: &str) -> Search {
    serde_json::from_value(json!({"v":1,"rid":"0".repeat(32),"gen":"g","lease":"l",
        "budget_ms":99,"libraries":["one"],"kinds":["song"],"q":q,"min_seq":0,
        "filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":300}))
    .unwrap()
}

fn run(engine: &Engine, r: &Search, ticks: usize, ms: u64) -> SearchReply {
    let origin = Instant::now();
    let calls = Cell::new(0);
    engine.release(&r.lease);
    engine
        .search_at(r.clone(), &AtomicBool::new(false), &|| {
            calls.set(calls.get() + 1);
            if calls.get() > ticks {
                origin + Duration::from_millis(ms)
            } else {
                origin
            }
        })
        .unwrap()
}

#[test]
fn bound_songs_fit_the_integration_slice() {
    let temp = std::env::temp_dir().join(format!("soft-kb-{}", std::process::id()));
    let id = Identity {
        generation: "g".into(),
        revision: 0,
        sequence: 0,
        instance: "i".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    };
    let docs: Vec<_> = (0..32).map(|i| doc(i, "melody")).collect();
    let rows: Vec<_> = docs
        .iter()
        .map(|d| BindingRow {
            recording_rid: None,
            key: d.key.clone(),
            library: d.library.clone(),
            instance: d.instance.clone(),
            edges: vec![BindingEdge {
                entity_id: "w".into(),
                role: None,
                relation: Some(WorkRelation::Op),
                confidence: 950,
            }],
        })
        .collect();
    let alias = Alias {
        form: "norm".into(),
        norm: "nimbus".into(),
        raw: "nimbus".into(),
        kind: "work".into(),
        entity_id: "w".into(),
        priority: 0,
        locale: "en".into(),
        ambiguous: 0,
    };
    build(&temp, &id, &rows, &[alias]).unwrap();
    let mut e = Engine::memory(docs)
        .unwrap()
        .attach_work_kb(WorkKbHandle::open_readonly(&temp, &id).unwrap())
        .unwrap();
    std::fs::remove_dir_all(temp).unwrap();
    let r = request("nimbus");
    // Allow lookup plus both integration guards per song. A segment walk
    // and a store read for every song exhaust this synthetic work budget.
    let full = run(&e, &r, 100, 3);
    assert_eq!(full.hits.len(), 32);
    assert!(full.cut.is_empty());
    let bounded = run(&e, &r, 100, 4);
    assert_eq!((bounded.hits.len(), &bounded.cut), (32, &full.cut));
    assert_eq!(bounded, full);
    assert_eq!(e.projections.get().unwrap().len(), rows.len());
    let mut filtered = r.clone();
    filtered.filters.genres.push("unavailable".into());
    assert!(run(&e, &filtered, usize::MAX, 0).hits.is_empty());
    // Every cache miss (including a generation too large to project)
    // must retain the old integration path and truthful prefix cut.
    e.projections.take();
    assert_eq!(run(&e, &r, usize::MAX, 0), full);
    let prefix = run(&e, &r, 100, 4);
    assert_eq!(prefix.cut, [Cut::Soft]);
    assert!(!prefix.hits.is_empty() && prefix.hits.len() < full.hits.len());
    assert_eq!(prefix.hits, full.hits[..prefix.hits.len()]);
    assert!(run(&e, &filtered, usize::MAX, 0).hits.is_empty());
}

#[test]
fn dense_all_reaches_the_longtail_alias() {
    let mut docs: Vec<_> = (0..12000)
        .map(|i| {
            let mut d = doc(i, "zzzzzzzx");
            d.key.kind = [Kind::Artist, Kind::Album, Kind::Song][i % 3];
            d
        })
        .collect();
    let mut tail = doc(12000, "harbor");
    tail.aliases.push("examine".into());
    docs.push(tail);
    let e = Engine::memory(docs).unwrap();
    let mut r = request("examine");
    r.kinds = vec![Kind::Artist, Kind::Album, Kind::Song];
    // One posting shared by all kinds. Allow the disjoint kind postings plus the capped
    // round robin and lane setup. Check every proof, mask and score.
    let full = run(&e, &r, 2000, 59);
    assert!(full.cut.is_empty());
    assert!(full
        .hits
        .iter()
        .any(|h| h.key.id == "s12000" && h.mask == 16));
    let bounded = run(&e, &r, 2000, 60);
    assert_eq!(bounded, full);
    assert!(run(&e, &r, 100, 60).cut.contains(&Cut::Soft));
    assert!(run(&e, &r, 100, 99).cut.contains(&Cut::Hard));
}

#[test]
fn dense_kind_first_matches_reference_across_union_refills() {
    let index = Index::create_in_ram(index::schema());
    let schema = index.schema();
    let field = |n| schema.get_field(n).unwrap();
    let mut writer = index
        .writer_with_num_threads::<TantivyDocument>(1, 20_000_000)
        .unwrap();
    // Different end positions and term frequencies exercise buffered union
    // scorer removal, including ties on either side of its 4096-doc horizon.
    for i in 0..13000 {
        let mut d = TantivyDocument::new();
        d.add_text(field("kind"), if i % 9 == 0 { "artist" } else { "song" });
        d.add_text(field("library"), "one");
        for (word, period, end) in [
            ("a", 2, 13000),
            ("b", 3, 8210),
            ("c", 4, 4100),
            ("d", 5, 13000),
            ("e", 7, 13000),
        ] {
            if i < end && i % period == 0 {
                d.add_text(field("short"), word);
                if i % 11 == 0 {
                    d.add_text(field("short"), word);
                }
            }
        }
        d.add_text(field("short"), "x");
        writer.add_document(d).unwrap();
    }
    writer.commit().unwrap();
    let engine = Engine::open(&index, "g".into(), 0, 0).unwrap();
    let scoring = EnableScoring::enabled_from_searcher(&engine.searcher);
    let start = Instant::now();
    let clock = Clock {
        now: &|| start,
        cancel: &AtomicBool::new(false),
        end: start + Duration::from_millis(99),
        soft: start + Duration::from_millis(60),
    };
    let kind = Term::from_field_text(field("kind"), "artist");
    let lib = Term::from_field_text(field("library"), "one");
    let term = |t| Box::new(TermQuery::new(t, IndexRecordOption::WithFreqs)) as BoxQuery;
    let bm25 = tantivy::query::Bm25Weight::for_terms(&engine.searcher, std::slice::from_ref(&kind))
        .unwrap();
    for terms in ["abcde", "abcdex"] {
        let union = || {
            BooleanQuery::union(
                terms
                    .chars()
                    .map(|c| term(Term::from_field_text(field("short"), &c.to_string())))
                    .collect(),
            )
        };
        let reference = BooleanQuery::intersection(vec![
            term(kind.clone()),
            Box::new(ConstScoreQuery::new(term(lib.clone()), 1.)),
            Box::new(union()),
        ])
        .weight(scoring)
        .unwrap();
        for segment in engine.searcher.segment_readers() {
            let mut scorer = reference.scorer(segment, 1.).unwrap();
            let mut expected = vec![];
            while scorer.doc() != TERMINATED {
                expected.push((scorer.doc(), scorer.score().to_bits()));
                scorer.advance();
            }
            let mut actual = vec![];
            let mut probes = union()
                .weight(scoring)
                .unwrap()
                .scorer(segment, 1.)
                .unwrap();
            assert!(scan_dense(
                segment,
                probes.as_mut(),
                &kind,
                &lib,
                &bm25,
                &clock,
                |id, score| {
                    actual.push((id, score.to_bits()));
                    Ok(())
                }
            )
            .unwrap());
            assert_eq!(actual, expected);
        }
    }
}

#[test]
fn stored_frames_survive_unlink_for_a_pinned_reader() {
    let root = std::env::temp_dir().join(format!("soft-reader-{}", std::process::id()));
    let mut song = doc(0, "晴天");
    song.aliases.push("bright".into());
    let cases = [
        "晴天",
        "qt",
        "qing tian",
        "bright",
        "aaa",
        "aaba",
        "aabbcc",
        "aabcc",
        "x",
        "ab",
    ];
    let docs = vec![song, doc(1, "aaab"), doc(2, "aabbcd"), doc(3, "xxab")];
    let reference = Engine::memory(docs.clone()).unwrap();
    let index = index::build_on_disk(&root, docs).unwrap();
    drop(index);
    let reopened = index::open_mmap(&root).unwrap();
    let disk = Engine::open(&reopened, "g".into(), 0, 0).unwrap();
    for path in std::fs::read_dir(&root).unwrap() {
        let file = path.unwrap().path();
        if file.extension().is_some_and(|ext| ext == "store") {
            std::fs::remove_file(file).unwrap();
        }
    }
    for term in cases {
        let r = request(term);
        let expected = run(&reference, &r, usize::MAX, 0);
        assert_eq!(run(&disk, &r, usize::MAX, 0), expected, "{term}");
    }
    drop(disk);
    drop(reopened);
    std::fs::remove_dir_all(root).unwrap();
}

// Run the real server in a private test process. Its signal handlers, environment
// and synchronization points must never affect other tests in the harness.
use crate::{
    ingest::{projection_digest, WorkKbConfig},
    store::{Catalog, WorkKbSnapshot},
    Store,
};
use rusqlite::{params, Connection};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{Read, Write},
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    sync::{mpsc, OnceLock},
    thread,
};

struct ProbeDir(PathBuf);
impl ProbeDir {
    fn new() -> Self {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!("t28-{}-{stamp}", std::process::id()));
        fs::create_dir(&root).unwrap();
        Self(root)
    }
}
impl Drop for ProbeDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Probe {
    ready: mpsc::Sender<(u64, Option<usize>)>,
    resume: Mutex<mpsc::Receiver<()>>,
    pause: AtomicBool,
    delta: mpsc::Sender<()>,
    waits: Mutex<Vec<Duration>>,
}
static PROBE: OnceLock<Probe> = OnceLock::new();

pub(crate) fn lock_wait(wait: Duration) {
    if let Some(probe) = PROBE.get() {
        probe.waits.lock().unwrap().push(wait);
    }
}

pub(crate) fn before_build(id: &Identity) {
    if let Some(probe) = PROBE.get() {
        if probe.pause.load(Ordering::Acquire) {
            probe.ready.send((id.revision, None)).unwrap();
            probe
                .resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
    }
}

pub(crate) fn after_install(engine: &Engine, id: &Identity) {
    if let Some(probe) = PROBE.get() {
        probe
            .ready
            .send((id.revision, engine.projections.get().map(HashMap::len)))
            .unwrap();
    }
}

pub(crate) fn delta_locked() {
    if let Some(probe) = PROBE.get() {
        probe.delta.send(()).unwrap();
    }
}

fn prepare_db(root: &Path, count: usize) -> Vec<Doc> {
    let public = root.join("work_kb.db");
    let db = Connection::open(&public).unwrap();
    db.execute_batch(
        "CREATE TABLE meta(key PRIMARY KEY,value);
        CREATE TABLE alias(form,norm,kind,entity_id,priority,locale,raw,ambiguous);
        INSERT INTO alias VALUES('norm','nimbus','work','w',0,'en','nimbus',0);
        CREATE TABLE work(wid PRIMARY KEY,title,parent_wid);
        INSERT INTO work VALUES('w','nimbus',NULL);",
    )
    .unwrap();
    db.execute(
        "INSERT INTO meta VALUES('kb_version',?1),('norm_version',?2)",
        params!["a".repeat(64), "b".repeat(64)],
    )
    .unwrap();
    drop(db);
    let sha = format!("{:x}", Sha256::digest(fs::read(&public).unwrap()));
    fs::create_dir(root.join(&sha)).unwrap();
    fs::rename(public, root.join(&sha).join("work_kb.db")).unwrap();
    fs::write(
        root.join("CURRENT"),
        json!({"sha256":sha,"kb_version":"a".repeat(64)}).to_string(),
    )
    .unwrap();
    let db = Connection::open(root.join("bindings.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE binding(instance,library,song,projection,kb_version,refs,slots,
        PRIMARY KEY(instance,library,song,projection,kb_version)); BEGIN",
    )
    .unwrap();
    let mut rows = vec![doc(count, "sunrise")];
    for n in 0..count {
        let mut row = doc(n, "melody");
        row.works.push(WorkRef {
            work_id: "w".into(),
            title: "nimbus".into(),
            aliases: vec![],
            media_type: MediaType::Anime,
            relation: WorkRelation::Op,
            source: WorkSource::Kb,
            confidence: 950,
        });
        db.execute(
            "INSERT INTO binding VALUES('i','one',?1,?2,?3,?4,'[]')",
            params![
                row.key.id,
                projection_digest(&row).unwrap(),
                "a".repeat(64),
                json!({"works":row.works}).to_string()
            ],
        )
        .unwrap();
        rows.push(row);
    }
    db.execute_batch("COMMIT").unwrap();
    rows
}

fn seed(root: &Path, rows: &[Doc], config: &WorkKbConfig) -> Catalog {
    let dir = root.join("data");
    let snapshot = WorkKbSnapshot::open(&dir, config).unwrap();
    let catalog = Catalog::open_with_kb(
        &dir,
        &"c".repeat(64),
        &"d".repeat(64),
        Some(Arc::new(snapshot)),
    )
    .unwrap();
    catalog
        .begin(Begin {
            v: 1,
            rid: "0".repeat(32),
            budget_ms: 5000,
            gen: "g".into(),
            parent: None,
            base_seq: 0,
            owner: "c".repeat(64),
            schema: "d".repeat(64),
        })
        .unwrap();
    let mut hashes = Vec::new();
    for (part, batch) in rows.chunks(1024).enumerate() {
        let hash = batch_hash(batch).unwrap();
        hashes.push(hash);
        catalog
            .batch(Batch {
                v: 1,
                rid: "0".repeat(32),
                budget_ms: 5000,
                tx: "g".into(),
                part: part as u64,
                sha256: hex(&hash),
                rows: batch.to_vec(),
            })
            .unwrap();
    }
    catalog
        .publish(Publish {
            v: 1,
            rid: "0".repeat(32),
            budget_ms: 5000,
            tx: "g".into(),
            parent: None,
            through: 0,
            counts: vec![rows.len() as u64, 0, 0],
            digest: digest(&hashes),
        })
        .unwrap();
    catalog
}

fn post(root: &Path, socket: &str, route: &str, body: Value) -> Value {
    exchange(root, socket, route, body, "200")
}
fn exchange(root: &Path, socket: &str, route: &str, mut body: Value, expected: &str) -> Value {
    let admin = socket == "admin";
    body["v"] = json!(1);
    body["rid"] = json!("0".repeat(32));
    body["budget_ms"] = json!(if admin { 5000 } else { 100 });
    let raw = body.to_string();
    let start = Instant::now();
    let mut stream = UnixStream::connect(root.join(socket)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(6)))
        .unwrap();
    write!(stream,"POST /v1/{route} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{raw}",raw.len()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let elapsed = start.elapsed();
    let (head, payload) = response.split_once("\r\n\r\n").unwrap();
    let code = head.split_whitespace().nth(1).unwrap();
    assert_eq!(code, expected, "{socket} {route} {payload}");
    if !admin {
        assert!(
            elapsed < Duration::from_millis(100),
            "{socket} {route} {elapsed:?}"
        );
        let mut times = TIMES.lock().unwrap();
        times.push((socket == "enhanced", route.to_owned(), elapsed));
    }
    serde_json::from_str(payload).unwrap()
}
static TIMES: Mutex<Vec<(bool, String, Duration)>> = Mutex::new(Vec::new());

fn acquire(root: &Path, socket: &str, gen: &str) -> Value {
    post(root, socket, "acquire", json!({"gen":gen}))
}
fn search_body(socket: &str, lease: &Value) -> Value {
    let mut req = request(if socket == "enhanced" {
        "nimbus"
    } else {
        "sunrise"
    });
    req.lease = lease["lease"].as_str().unwrap().into();
    req.gen = lease["gen"].as_str().unwrap().into();
    req.limit = 1;
    json!(req)
}
fn search(root: &Path, socket: &str, lease: &Value) -> Value {
    let reply: SearchReply =
        serde_json::from_value(post(root, socket, "search", search_body(socket, lease))).unwrap();
    assert_eq!(json!(reply.rev), lease["rev"]);
    assert_eq!(reply.hits.len(), 1);
    let hit = &reply.hits[0];
    assert_eq!(hit.mask & 32 != 0, socket == "enhanced");
    let proof: Vec<_> = (0..hit.evidence.len()).collect();
    json!({"lease":lease["lease"],"accepted":[
        {"hit":0,"proof":proof,"primary_complete":false}]})
}
fn query(root: &Path, socket: &str, lease: &Value) {
    let rank = post(root, socket, "rank", search(root, socket, lease));
    assert_eq!(rank["order"], json!([0]));
    post(root, socket, "release", json!({"lease":lease["lease"]}));
}

fn put(root: &Path, row: &Doc, seq: u64) {
    let mut row = row.clone();
    row.genres = vec![format!("genre{seq}")];
    let event = Event {
        seq,
        op: Op::Put,
        key: row.key.clone(),
        doc: Some(vec![row]),
    };
    let reply = post(
        root,
        "admin",
        "delta",
        json!({"gen":"g","rev":seq,"from":seq,"events":[event]}),
    );
    assert_eq!(reply["visible"], seq);
}

fn switch(root: &Path, rows: &[Doc]) {
    post(
        root,
        "admin",
        "begin",
        json!({"gen":"new","parent":"g","base_seq":1,"owner":"c".repeat(64),"schema":"d".repeat(64)}),
    );
    let sha = batch_hash(rows).unwrap();
    post(
        root,
        "admin",
        "batch",
        json!({"tx":"new","part":0,"sha256":hex(&sha),"rows":rows}),
    );
    post(
        root,
        "admin",
        "publish",
        json!({"tx":"new","parent":"g","through":1,"counts":[rows.len(),0,0],"digest":digest(&[sha])}),
    );
}

fn controlled(
    root: &Path,
    rows: &[Doc],
    rx: &mpsc::Receiver<(u64, Option<usize>)>,
    tx: mpsc::Sender<()>,
) {
    let next = || rx.recv_timeout(Duration::from_secs(6)).unwrap();
    assert_eq!(next(), (1, None));
    let stale = acquire(root, "enhanced", "g");
    put(root, &rows[0], 1);
    let mut old = request("nimbus");
    old.lease = stale["lease"].as_str().unwrap().into();
    assert_eq!(
        exchange(root, "enhanced", "search", json!(old), "409")["error"],
        "stale"
    );
    tx.send(()).unwrap();
    assert_eq!(next(), (1, None)); // stale revision discarded
    assert_eq!(next(), (2, None));
    let sockets = ["base", "enhanced"];
    let leases = sockets.map(|socket| acquire(root, socket, "g"));
    thread::scope(|scope| {
        for (socket, lease) in sockets.into_iter().zip(&leases) {
            scope.spawn(move || query(root, socket, lease));
            scope.spawn(move || assert_eq!(acquire(root, socket, "g")["rev"], 2));
        }
    });
    let pinned = acquire(root, "enhanced", "g");
    switch(root, rows);
    tx.send(()).unwrap();
    assert_eq!(next(), (2, None)); // stale generation discarded
    assert_eq!(next(), (3, None));
    query(root, "enhanced", &pinned);
    tx.send(()).unwrap();
    assert_eq!(next(), (3, Some(rows.len() - 1)));
    query(root, "enhanced", &acquire(root, "enhanced", "new"));
}

fn measure(
    root: &Path,
    row: &Doc,
    rx: &mpsc::Receiver<(u64, Option<usize>)>,
    delta_rx: &mpsc::Receiver<()>,
) {
    let probe = PROBE.get().unwrap();
    let next = || rx.recv_timeout(Duration::from_secs(30)).unwrap();
    assert_eq!(next(), (1, Some(40000)));
    probe.waits.lock().unwrap().clear();
    let active = AtomicBool::new(true);
    let mut peak_fd = 0;
    let mut peak_rss = 0;
    thread::scope(|scope| {
        let monitor = scope.spawn(|| {
            while active.load(Ordering::Acquire) {
                peak_fd = peak_fd.max(fs::read_dir("/proc/self/fd").unwrap().count());
                let status = fs::read_to_string("/proc/self/status").unwrap();
                let rss = status
                    .lines()
                    .find(|l| l.starts_with("VmRSS:"))
                    .unwrap()
                    .split_whitespace()
                    .nth(1)
                    .unwrap()
                    .parse::<usize>()
                    .unwrap();
                peak_rss = peak_rss.max(rss);
                thread::sleep(Duration::from_millis(1));
            }
        });
        struct Stop<'a>(&'a AtomicBool);
        impl Drop for Stop<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let stop = Stop(&active);
        for seq in 1..=3 {
            // Leave one of the four server slots for the writer. Alongside
            // both acquire calls, exercise a lease from before the fence.
            let socket = if seq == 2 { "base" } else { "enhanced" };
            let old = acquire(root, socket, "g");
            let (route, body) = if seq == 1 {
                ("rank", search(root, socket, &old))
            } else {
                ("search", search_body(socket, &old))
            };
            let start = Instant::now();
            let writer = scope.spawn(move || put(root, row, seq));
            delta_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let mut clients = Vec::new();
            clients.push(scope.spawn(move || {
                assert_eq!(exchange(root, socket, route, body, "409")["error"], "stale");
                post(root, socket, "release", json!({"lease":old["lease"]}));
            }));
            for socket in ["base", "enhanced"] {
                clients.push(scope.spawn(move || {
                    let lease = acquire(root, socket, "g");
                    assert_eq!(lease["rev"], seq + 1);
                    query(root, socket, &lease);
                }));
            }
            writer.join().unwrap();
            let delta = start.elapsed();
            for client in clients {
                client.join().unwrap();
            }
            thread::scope(|readers| {
                for socket in ["base", "enhanced"] {
                    readers.spawn(move || {
                        for _ in 0..20 {
                            query(root, socket, &acquire(root, socket, "g"));
                            thread::sleep(Duration::from_millis(3));
                        }
                    });
                }
            });
            assert_eq!(next(), (seq + 1, Some(40000)));
            println!(
                "delta {seq} admin_us={} observed_us={}",
                delta.as_micros(),
                start.elapsed().as_micros()
            );
        }
        drop(stop);
        monitor.join().unwrap();
    });
    println!("peak_fds={peak_fd} peak_rss_kib={peak_rss}");
    let waits = probe.waits.lock().unwrap();
    println!(
        "locks={} max_wait_us={}",
        waits.len(),
        waits.iter().max().unwrap().as_micros()
    );
    let times = TIMES.lock().unwrap();
    for enhanced in [false, true] {
        for route in ["acquire", "search", "rank", "release"] {
            let samples: Vec<_> = times
                .iter()
                .filter(|(e, r, _)| *e == enhanced && r == route)
                .map(|(_, _, t)| t.as_micros())
                .collect();
            println!(
                "enhanced={enhanced} {route} n={} max_us={}",
                samples.len(),
                samples.iter().max().unwrap()
            );
        }
    }
}

fn exercise(count: usize) {
    let scale = count == 40000;
    if std::env::var_os("T28_PROBE_CHILD").is_none() {
        let temp = ProbeDir::new();
        let root = temp.0.join("index");
        fs::create_dir_all(root.join("data")).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                thread::current().name().unwrap(),
                "--include-ignored",
                "--nocapture",
            ])
            .env_clear()
            .env("T28_PROBE_CHILD", &root)
            .env("WORK_KB_ENABLED", "true")
            .env("WORK_KB_VERSION", "a".repeat(64))
            .env("WORK_KB_SOURCE_INSTANCE", "i")
            .env("WORK_KB_SNAPSHOT_DIR", &root)
            .env("WORK_KB_BINDINGS", root.join("bindings.db"))
            .env("WORK_KB_BASE_SOCKET", root.join("base"))
            .env("WORK_KB_ENHANCED_SOCKET", root.join("enhanced"))
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let root = std::path::PathBuf::from(std::env::var_os("T28_PROBE_CHILD").unwrap());
    let rows = prepare_db(&root, count);
    let config = WorkKbConfig::from_env().unwrap().unwrap();
    let (delta, delta_rx) = mpsc::channel();
    let (ready, rx) = mpsc::channel();
    let (tx, resume) = mpsc::channel();
    assert!(PROBE
        .set(Probe {
            ready,
            resume: Mutex::new(resume),
            pause: AtomicBool::new(false),
            delta,
            waits: Mutex::default()
        })
        .is_ok());

    let seed_catalog = seed(&root, &rows, &config);
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(30)).unwrap(),
        (1, Some(count))
    );
    drop(seed_catalog);
    PROBE.get().unwrap().pause.store(!scale, Ordering::Release);
    let data = root.join("data");
    let snapshot = WorkKbSnapshot::open(&data, &config).unwrap();
    let options = [
        ("data-dir", data.display().to_string()),
        ("owner", "c".repeat(64)),
        ("schema", "d".repeat(64)),
        ("query-sock", root.join("base").display().to_string()),
        ("admin-sock", root.join("admin").display().to_string()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect();
    thread::spawn(move || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(crate::server::run_configured(
                "serve",
                options,
                Some(config),
                Some(Arc::new(snapshot)),
                Arc::default(),
            ))
            .unwrap()
    });
    let start = Instant::now();
    while !root.join("admin").exists() {
        assert!(start.elapsed() < Duration::from_secs(10));
        thread::sleep(Duration::from_millis(5));
    }
    if scale {
        measure(&root, &rows[0], &rx, &delta_rx);
    } else {
        controlled(&root, &rows, &rx, tx);
    }
}

#[test]
fn slow_projection_does_not_block_sockets_or_cross_readers() {
    exercise(1);
}

#[test]
#[ignore = "isolated release measurement with 40000 bindings"]
fn projection_scale() {
    exercise(40000);
}

#[test]
fn unchanged_identity_does_not_bypass_leaf_integrity() {
    let temp = ProbeDir::new();
    let root = temp.0.join("index");
    let id = Identity {
        generation: "g".into(),
        revision: 1,
        sequence: 0,
        instance: "i".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    };
    build(&root, &id, &[], &[]).unwrap();
    let prior = WorkKbHandle::open_readonly(&root, &id).unwrap();
    let reopen = || WorkKbHandle::reopen(&root, &id, Some(&prior));
    assert!(reopen().is_ok());
    let malformed = [1u8];
    fs::write(root.join("keys.bin"), malformed).unwrap();
    assert!(matches!(reopen(), Err(Error::Corrupt)));
    // Even a self-consistent new digest needs a fresh structural scan.
    let manifest = root.join("work-kb.json");
    let mut value: Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    value["files"]["keys.bin"] = json!(format!("{:x}", Sha256::digest(malformed)));
    fs::write(manifest, value.to_string()).unwrap();
    assert!(matches!(reopen(), Err(Error::Corrupt)));
}

#[test]
fn submission_checks_exact_live_entity_and_revision() {
    let index = Index::create_in_ram(index::schema());
    let mut song = doc(1, "one");
    song.key.id = "a:b".into();
    let mut artist = song.clone();
    artist.key.kind = Kind::Artist;
    index::build(&index, vec![song.clone(), artist.clone(), doc(2, "keep")]).unwrap();
    let original = Engine::open(&index, "g".into(), 1, 0).unwrap();
    let keys = [song.key.clone(), artist.key.clone()];
    assert!(original.contains(1, &keys).unwrap());
    assert_eq!(original.contains(2, &keys), Err(Error::Stale));
    index::update(
        &index,
        vec![],
        &[],
        &[index::pk(&song.key, &song.library)],
        None,
    )
    .unwrap();
    let current = Engine::open(&index, "g".into(), 2, 1).unwrap();
    assert!(!current.contains(2, &keys).unwrap());
    assert!(current.contains(2, &keys[1..]).unwrap());
    assert!(original.contains(1, &keys).unwrap());
}

#[test]
fn first_submission_checks_large_batch_across_segments_with_deletes() {
    use tantivy::{merge_policy::NoMergePolicy, TantivyDocument};

    let schema = index::schema();
    let index = Index::create_in_ram(schema.clone());
    let mut writer = index.writer_with_num_threads(1, 32_000_000).unwrap();
    writer.set_merge_policy(Box::new(NoMergePolicy));
    let field = |name| schema.get_field(name).unwrap();
    let keys: Vec<_> = (0..158).map(|i| doc(i, "entity").key).collect();
    let add = |writer: &tantivy::IndexWriter, key: &Key, library: &str| {
        let mut doc = TantivyDocument::new();
        doc.add_text(field("pk"), index::pk(key, library));
        doc.add_text(field("entity"), index::pk(key, ""));
        doc.add_text(field("kind"), index::kind(key.kind));
        writer.add_document(doc).unwrap();
    };
    for chunk in keys.chunks(53) {
        for key in chunk {
            add(&writer, key, "one");
        }
        let mut other_kind = chunk[0].clone();
        other_kind.kind = Kind::Artist;
        add(&writer, &other_kind, "one");
        // The last segment also keeps a second live posting for the first key.
        if chunk.len() < 53 {
            add(&writer, &keys[0], "two");
        }
        writer.commit().unwrap();
    }
    let absent = &keys[106];
    for key in [&keys[0], absent] {
        writer.delete_term(Term::from_field_text(field("pk"), &index::pk(key, "one")));
    }
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();

    let engine = Engine::open_recovered(&index, "recovered".into(), 7, 1).unwrap();
    assert_eq!(engine.searcher.segment_readers().len(), 3);
    assert_eq!(engine.contains(6, &keys), Err(Error::Stale));
    let mut live = keys.clone();
    live.remove(106);
    assert!(engine.contains(7, &live).unwrap());
    assert!(!engine.contains(7, &keys).unwrap());
    let artist = Key {
        kind: Kind::Artist,
        id: absent.id.clone(),
    };
    assert!(engine.contains(7, &[artist]).unwrap());
}
