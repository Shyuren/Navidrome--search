#[path = "../src/work_kb/test_dir.rs"]
mod test_dir;
use rusqlite::{params, Connection};
use search_sidecar::{
    ingest::{projection_digest, WorkKbConfig},
    store::{Catalog, WorkKbSnapshot},
    wire::*,
    work_kb::normalize,
    Store,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{Read, Write},
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    process::{Child, Command},
    sync::{Arc, Mutex},
    thread::sleep,
    time::{Duration, Instant},
};

static UDS_LOCK: Mutex<()> = Mutex::new(());
const LITERAL: &str = "你的名字";
const WORK: &str = "原神";

fn song(id: &str, name: &str, library: &str) -> Doc {
    serde_json::from_value(
        json!({"key":{"kind":"song","id":id},"instance":id,"library":library,
        "name":name,"aliases":[],"genres":[],"version":"unknown","edges":[]}),
    )
    .unwrap()
}

struct Fixture {
    _temp: test_dir::TestDir,
    root: PathBuf,
    rows: Vec<Doc>,
}

struct Process(Child);
impl Process {
    fn signal(&self, signal: &str) {
        assert!(Command::new("kill")
            .arg(signal)
            .arg(self.0.id().to_string())
            .status()
            .unwrap()
            .success());
    }
    fn wait(&mut self) -> bool {
        let start = Instant::now();
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status.success();
            }
            assert!(
                start.elapsed() < Duration::from_secs(7),
                "sidecar did not exit"
            );
            sleep(Duration::from_millis(10));
        }
    }
    fn stop(mut self) {
        self.signal("-TERM");
        assert!(self.wait());
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Fixture {
    fn new() -> Self {
        let temp = test_dir::TestDir::new();
        let root = temp.index();
        fs::create_dir_all(root.join("data")).unwrap();
        let public = root.join("work_kb.db");
        let db = Connection::open(&public).unwrap();
        db.execute_batch(
            "CREATE TABLE meta(key PRIMARY KEY,value);
            CREATE TABLE alias(form,norm,kind,entity_id,priority,locale,raw,ambiguous);
            CREATE TABLE work(wid PRIMARY KEY,title,parent_wid);
            CREATE TABLE person(pid PRIMARY KEY,name);",
        )
        .unwrap();
        let version = "a".repeat(64);
        db.execute(
            "INSERT INTO meta VALUES('kb_version',?1),('norm_version',?2)",
            params![version, "b".repeat(64)],
        )
        .unwrap();
        let bindings = Connection::open(root.join("bindings.db")).unwrap();
        bindings.execute_batch("CREATE TABLE binding(instance,library,song,projection,kb_version,refs,slots,PRIMARY KEY(instance,library,song,projection,kb_version))").unwrap();
        let mut rows = vec![song("literal", LITERAL, "one")];
        for (entity, name) in [("work:0", LITERAL), ("work:2", WORK)] {
            db.execute(
                "INSERT INTO alias VALUES('norm',?1,'work',?2,0,'zh',?3,0)",
                params![normalize(name), entity, name],
            )
            .unwrap();
            db.execute("INSERT INTO work VALUES(?1,?2,NULL)", params![entity, name])
                .unwrap();
            let mut row = song(entity, "track", "one");
            row.works.push(WorkRef {
                work_id: entity.into(),
                title: name.into(),
                aliases: vec![],
                media_type: MediaType::Anime,
                relation: WorkRelation::Op,
                source: WorkSource::Kb,
                confidence: 860,
            });
            let refs = json!({"works":row.works,"credits":[]});
            bindings
                .execute(
                    "INSERT INTO binding VALUES('source',?1,?2,?3,?4,?5,'[]')",
                    params![
                        row.library,
                        row.key.id,
                        projection_digest(&row).unwrap(),
                        version,
                        refs.to_string()
                    ],
                )
                .unwrap();
            rows.push(row);
        }
        drop(db);
        let sha = format!("{:x}", Sha256::digest(fs::read(&public).unwrap()));
        fs::create_dir(root.join(&sha)).unwrap();
        fs::rename(public, root.join(&sha).join("work_kb.db")).unwrap();
        fs::write(
            root.join("CURRENT"),
            json!({"sha256":sha,"kb_version":version}).to_string(),
        )
        .unwrap();
        Self {
            _temp: temp,
            root,
            rows,
        }
    }
    fn start(&self, enabled: bool) -> Process {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_search-sidecar"));
        cmd.env_clear()
            .arg("serve")
            .env("SEARCH_SIDECAR_DATA_DIR", self.root.join("data"))
            .env("SEARCH_SIDECAR_QUERY_SOCK", self.root.join("base"))
            .env("SEARCH_SIDECAR_ADMIN_SOCK", self.root.join("admin"))
            .env("SEARCH_SIDECAR_OWNER", "c".repeat(64))
            .env("SEARCH_SIDECAR_SCHEMA", "d".repeat(64))
            .env("WORK_KB_ENABLED", enabled.to_string());
        if enabled {
            cmd.env("WORK_KB_BASE_SOCKET", self.root.join("base"))
                .env("WORK_KB_ENHANCED_SOCKET", self.root.join("enhanced"))
                .env("WORK_KB_VERSION", "a".repeat(64))
                .env("WORK_KB_SOURCE_INSTANCE", "source")
                .env("WORK_KB_SNAPSHOT_DIR", &self.root)
                .env("WORK_KB_BINDINGS_PATH", self.root.join("bindings.db"));
        }
        let mut child = Process(cmd.spawn().unwrap());
        let start = Instant::now();
        while !self.root.join("admin").exists() {
            assert_eq!(child.0.try_wait().unwrap(), None, "startup failed");
            assert!(start.elapsed() < Duration::from_secs(8));
            sleep(Duration::from_millis(10));
        }
        child
    }
    fn ok(&self, socket: &str, route: &str, mut body: Value) -> Value {
        let mut stream = UnixStream::connect(self.root.join(socket)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(6)))
            .unwrap();
        body["v"] = json!(1);
        body["rid"] = json!("0".repeat(32));
        body["budget_ms"] = json!(if socket == "admin" { 5000 } else { 100 });
        let raw = body.to_string();
        write!(
            stream,
            "POST {route} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{raw}",
            raw.len()
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let (header, payload) = response.split_once("\r\n\r\n").unwrap();
        assert_eq!(header.split_whitespace().nth(1), Some("200"), "{response}");
        serde_json::from_str(payload).unwrap()
    }
    fn publish(&self) {
        self.ok("admin","/v1/begin",json!({"gen":"g","parent":null,"base_seq":0,"owner":"c".repeat(64),"schema":"d".repeat(64)}));
        let sha = batch_hash(&self.rows).unwrap();
        self.ok(
            "admin",
            "/v1/batch",
            json!({"tx":"g","part":0,"sha256":hex(&sha),"rows":self.rows}),
        );
        self.ok("admin","/v1/publish",json!({"tx":"g","parent":null,"through":0,"counts":[self.rows.len(),0,0],"digest":digest(&[sha])}));
    }
    fn search_body(lease: &Value, query: &str, library: &str) -> Value {
        json!({"lease":lease["lease"],"gen":"g","libraries":[library],"kinds":["song"],"q":query,
            "min_seq":lease["seq"],"filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":30})
    }
}

#[test]
fn verified_side_rename_recovers_only_with_matching_snapshot() {
    if std::env::var_os("T25B_FAULT_CHILD").is_none() {
        let _guard = UDS_LOCK.lock().unwrap();
        let fixture = Fixture::new();
        let root = &fixture.root;
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "verified_side_rename_recovers_only_with_matching_snapshot",
            ])
            .env("T25B_FAULT_CHILD", "1")
            .env("WORK_KB_ENABLED", "true")
            .env("WORK_KB_VERSION", "a".repeat(64))
            .env("WORK_KB_SNAPSHOT_DIR", root)
            .env("WORK_KB_SOURCE_INSTANCE", "source")
            .env("WORK_KB_BINDINGS", root.join("bindings.db"))
            .env("WORK_KB_BASE_SOCKET", root.join("base"))
            .env("WORK_KB_ENHANCED_SOCKET", root.join("enhanced"))
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let root = PathBuf::from(std::env::var_os("WORK_KB_SNAPSHOT_DIR").unwrap());
    let data = root.join("data");
    let config = WorkKbConfig::from_env().unwrap().unwrap();
    let open = || {
        Catalog::open_with_kb(
            &data,
            &"c".repeat(64),
            &"d".repeat(64),
            Some(Arc::new(WorkKbSnapshot::open(&data, &config).unwrap())),
        )
        .unwrap()
    };
    let catalog = open();
    start_generation(&catalog, "old", None, 0);
    let hash = send_rows(&catalog, "old", 0, vec![song("old", "old", "one")]);
    catalog
        .publish(intent("old", None, 0, [1, 0, 0], &[hash]))
        .unwrap();
    start_generation(&catalog, "next", Some("old"), 0);
    let hash = send_rows(&catalog, "next", 0, vec![song("new", "new", "one")]);
    let request = intent("next", Some("old"), 0, [1, 0, 0], &[hash]);
    catalog.fail_after_sync(4);
    assert!(catalog.publish(request.clone()).is_err());
    drop(catalog);
    let dir = data.join("generations/next");
    assert!(dir.join("tantivy").is_dir());
    assert!(!dir.join("work_kb").exists());
    let catalog = open_base(&root);
    assert!(catalog.publish(request.clone()).is_err());
    assert_eq!(catalog.current().unwrap().0, "old");
    drop(catalog);
    let mut wrong = WorkKbConfig::from_env().unwrap().unwrap();
    wrong.identity.source_instance = "another".into();
    let wrong_hook = WorkKbSnapshot::open(&data, &wrong).unwrap();
    let catalog = Catalog::open_with_kb(
        &data,
        &"c".repeat(64),
        &"d".repeat(64),
        Some(Arc::new(wrong_hook)),
    )
    .unwrap();
    assert!(catalog.publish(request.clone()).is_err());
    assert_eq!(catalog.current().unwrap().0, "old");
    drop(catalog);
    let catalog = open();
    assert_eq!(
        catalog
            .status(Status {
                v: 1,
                rid: "a".repeat(32),
                budget_ms: 5000,
                tx: "next".into()
            })
            .unwrap()
            .state,
        State::Verified
    );
    catalog.publish(request).unwrap();
    drop(catalog);
    let catalog = open();
    assert_eq!(catalog.current().unwrap().0, "next");
    assert_eq!(catalog.kb_version().unwrap(), Some("a".repeat(64)));
    catalog.rollback("old", "rolled", 2).unwrap();
    start_generation(&catalog, "last", Some("rolled"), 0);
    let hash = send_rows(&catalog, "last", 0, vec![song("last", "last", "one")]);
    catalog
        .publish(intent("last", Some("rolled"), 0, [1, 0, 0], &[hash]))
        .unwrap();
    catalog.gc().unwrap();
    assert!(!dir.exists());
    assert!(data.join("generations/rolled/work_kb").is_dir());
    drop(catalog);
    assert_eq!(open().current().unwrap().0, "last");
}
fn open_base(root: &Path) -> Catalog {
    Catalog::open(&root.join("data"), &"c".repeat(64), &"d".repeat(64)).unwrap()
}
fn records(index: tantivy::Index) -> Vec<Vec<u8>> {
    use tantivy::schema::Value;
    let field = index.schema().get_field("record").unwrap();
    let searcher = index.reader().unwrap().searcher();
    let mut records = Vec::new();
    for segment in searcher.segment_readers() {
        let store = segment.get_store_reader(1).unwrap();
        for id in segment.doc_ids_alive() {
            let row = store.get::<tantivy::TantivyDocument>(id).unwrap();
            records.push(row.get_first(field).unwrap().as_bytes().unwrap().to_vec());
        }
    }
    records
}
#[test]
fn disk_records_match_vec_build_with_ambiguous_aliases_and_joins() {
    let fixture = Fixture::new();
    let catalog = open_base(&fixture.root);
    let mut track = song("z", "Song", "one");
    let mut artist = song("a", "Artist", "one");
    artist.key.kind = Kind::Artist;
    artist.instance = track.instance.clone();
    artist.aliases = vec!["unique".into(), "ambiguous".into()];
    let mut other = song("b", "ambiguous", "one");
    other.key.kind = Kind::Artist;
    let mut album = song("a", "Album", "one");
    album.key.kind = Kind::Album;
    album.instance = track.instance.clone();
    for (target, role) in [
        (&artist, EdgeRole::Primary),
        (&album, EdgeRole::Album),
        (&other, EdgeRole::Featured),
    ] {
        track.edges.push(Edge {
            to: target.key.clone(),
            role,
            relation: "ref".into(),
        });
    }
    let mut second = artist.clone();
    second.library = "two".into();
    let rows = vec![track, other, second, artist, album];
    let reference =
        search_sidecar::index::build_on_disk(&fixture.root.join("reference"), rows.clone())
            .unwrap();
    start_generation(&catalog, "g", None, 0);
    let (late, _) = batch_request("g", 1, rows[2..].to_vec());
    assert_eq!(catalog.batch(late), Err(Error::Conflict));
    let hashes = [
        send_rows(&catalog, "g", 0, rows[..2].to_vec()),
        send_rows(&catalog, "g", 1, rows[2..].to_vec()),
    ];
    catalog
        .publish(intent("g", None, 0, [1, 1, 3], &hashes))
        .unwrap();
    let actual = records(
        search_sidecar::index::open_mmap(&fixture.root.join("data/generations/g/tantivy")).unwrap(),
    );
    assert_eq!(actual, records(reference));
    let order: Vec<_> = actual
        .iter()
        .map(|bytes| {
            let record: Value = serde_json::from_slice(bytes).unwrap();
            let row = &record["doc"];
            json!([row["key"]["id"], row["key"]["kind"], row["library"]])
        })
        .collect();
    assert_eq!(
        json!(order),
        json!([
            ["a", "album", "one"],
            ["a", "artist", "one"],
            ["a", "artist", "two"],
            ["b", "artist", "one"],
            ["z", "song", "one"]
        ])
    );
    let last: Value = serde_json::from_slice(actual.last().unwrap()).unwrap();
    assert_eq!(last["related"].as_array().unwrap().len(), 2);
    assert_eq!(last["related"][0][2], json!(["unique"]));
}
#[test]
fn duplicate_keys_cross_library_and_corrupt_parts_keep_prior_generation() {
    let fixture = Fixture::new();
    let catalog = open_base(&fixture.root);
    let track = song("song", "song", "one");
    start_generation(&catalog, "g", None, 0);
    let hash = send_rows(&catalog, "g", 0, vec![track.clone()]);
    catalog
        .publish(intent("g", None, 0, [1, 0, 0], &[hash]))
        .unwrap();
    for name in ["duplicate", "cross", "damaged", "counts"] {
        start_generation(&catalog, name, Some("g"), 0);
        let mut row = track.clone();
        let mut target = song("artist", "artist", "two");
        target.key.kind = Kind::Artist;
        if name == "cross" {
            row.edges.push(Edge {
                to: target.key.clone(),
                role: EdgeRole::Primary,
                relation: "ref".into(),
            });
        }
        let mut hashes = vec![send_rows(&catalog, name, 0, vec![row.clone()])];
        let counts = match name {
            "duplicate" => {
                hashes.push(send_rows(&catalog, name, 1, vec![row]));
                [1, 0, 0]
            }
            "cross" => {
                hashes.push(send_rows(&catalog, name, 1, vec![target]));
                [1, 0, 1]
            }
            "damaged" => {
                fs::write(fixture.root.join("data/generations/damaged/0.json"), b"[]").unwrap();
                [1, 0, 0]
            }
            _ => [2, 0, 0],
        };
        assert!(catalog
            .publish(intent(name, Some("g"), 0, counts, &hashes))
            .is_err());
        assert_eq!(catalog.documents().unwrap(), std::slice::from_ref(&track));
        assert_eq!(catalog.current().unwrap().0, "g");
    }
}
#[test]
fn replay_replaces_all_libraries_and_rollback_keeps_deletes() {
    let fixture = Fixture::new();
    let catalog = open_base(&fixture.root);
    let rows = vec![
        song("song", "song", "two"),
        song("song", "song", "one"),
        song("gone", "gone", "one"),
    ];
    start_generation(&catalog, "g", None, 0);
    let hash = send_rows(&catalog, "g", 0, rows.clone());
    catalog
        .publish(intent("g", None, 0, [3, 0, 0], &[hash]))
        .unwrap();
    start_generation(&catalog, "next", Some("g"), 0);
    send_rows(&catalog, "next", 0, rows.clone());
    let replacement = song("song", "changed", "one");
    catalog
        .delta(Delta {
            v: 1,
            rid: "a".repeat(32),
            budget_ms: 5000,
            gen: "g".into(),
            rev: 1,
            from: 1,
            events: vec![
                Event {
                    seq: 1,
                    op: Op::Put,
                    key: replacement.key.clone(),
                    doc: Some(vec![replacement.clone()]),
                },
                Event {
                    seq: 2,
                    op: Op::Delete,
                    key: rows[2].key.clone(),
                    doc: None,
                },
            ],
        })
        .unwrap();
    catalog
        .publish(intent("next", Some("g"), 2, [1, 0, 0], &[hash]))
        .unwrap();
    assert_eq!(
        catalog.documents().unwrap(),
        std::slice::from_ref(&replacement)
    );
    catalog.rollback("g", "rolled", 3).unwrap();
    assert_eq!(catalog.documents().unwrap(), [replacement]);
}
#[test]
fn retry_same_intent_across_write_and_checkpoint_faults() {
    let _guard = UDS_LOCK.lock().unwrap();
    for fault in 1..=6 {
        let fixture = Fixture::new();
        let catalog = open_base(&fixture.root);
        start_generation(&catalog, "old", None, 0);
        let old = song("old", "old", "one");
        let new = song("new", "new", "one");
        let hash = send_rows(&catalog, "old", 0, vec![old.clone()]);
        catalog
            .publish(intent("old", None, 0, [1, 0, 0], &[hash]))
            .unwrap();
        start_generation(&catalog, "new", Some("old"), 0);
        let hash = send_rows(&catalog, "new", 0, vec![new.clone()]);
        let request = intent("new", Some("old"), 0, [1, 0, 0], &[hash]);
        catalog.fail_after_sync(fault);
        assert!(catalog.publish(request.clone()).is_err());
        drop(catalog);
        let catalog = open_base(&fixture.root);
        let status = catalog
            .status(Status {
                v: 1,
                rid: "a".repeat(32),
                budget_ms: 5000,
                tx: "new".into(),
            })
            .unwrap();
        assert_eq!(status.digest, request.digest);
        if status.state == State::Published {
            assert_eq!(catalog.documents().unwrap(), std::slice::from_ref(&new));
        } else {
            assert_eq!(catalog.documents().unwrap(), [old]);
        }
        if status.state == State::Building {
            assert_eq!(
                fs::read_dir(fixture.root.join("data/generations/new"))
                    .unwrap()
                    .count(),
                1
            );
        }
        let reply = catalog.publish(request.clone()).unwrap();
        assert_eq!(catalog.publish(request).unwrap(), reply);
        assert_eq!(catalog.documents().unwrap(), [new]);
    }
}
#[test]
fn file_limit_and_process_death_preserve_atomic_publication() {
    use std::os::unix::process::ExitStatusExt;
    let _guard = UDS_LOCK.lock().unwrap();
    let old = song("old", "old", "one");
    let new = song("new", "new", "one");
    let hash = batch_hash(std::slice::from_ref(&new)).unwrap();
    let request = intent("next", Some("old"), 0, [1, 0, 0], &[hash]);
    if let Some(root) = std::env::var_os("T25B_CRASH_ROOT") {
        let catalog = open_base(Path::new(&root));
        let fault: usize = std::env::var("T25B_SYNC").unwrap().parse().unwrap();
        if fault == 0 {
            assert!(catalog
                .batch(batch_request("next", 0, vec![new]).0)
                .is_err());
            return;
        }
        catalog.fail_after_sync(fault);
        assert!(catalog.publish(request).is_err());
        Command::new("kill")
            .args(["-KILL", &std::process::id().to_string()])
            .status()
            .unwrap();
        panic!("child survived SIGKILL");
    }
    let fixture = Fixture::new();
    let root = &fixture.root;
    let catalog = open_base(root);
    start_generation(&catalog, "old", None, 0);
    let first = send_rows(&catalog, "old", 0, vec![old.clone()]);
    catalog
        .publish(intent("old", None, 0, [1, 0, 0], &[first]))
        .unwrap();
    start_generation(&catalog, "next", Some("old"), 0);
    drop(catalog);
    for fault in [0, 3, 6] {
        let output = Command::new("bash")
            .args([
                "-ec",
                r#"if [ "$T25B_SYNC" = 0 ]; then trap '' XFSZ; ulimit -f 0; fi; exec "$@""#,
                "t25b",
            ])
            .arg(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "file_limit_and_process_death_preserve_atomic_publication",
            ])
            .env("T25B_CRASH_ROOT", root)
            .env("T25B_SYNC", fault.to_string())
            .output()
            .unwrap();
        if fault == 0 {
            assert!(output.status.success(), "{output:?}");
            assert_eq!(
                fs::read_dir(root.join("data/generations/next"))
                    .unwrap()
                    .count(),
                0
            );
        } else {
            assert_eq!(output.status.signal(), Some(9), "{output:?}");
        }
        let catalog = open_base(root);
        let expected = if fault == 6 { &new } else { &old };
        assert_eq!(catalog.documents().unwrap(), std::slice::from_ref(expected));
        if fault == 0 {
            assert_eq!(send_rows(&catalog, "next", 0, vec![new.clone()]), hash);
        }
    }
    let catalog = open_base(root);
    catalog.publish(request).unwrap();
    assert_eq!(catalog.current().unwrap(), ("next".into(), 0));
    assert_eq!(catalog.documents().unwrap(), [new]);
}
#[test]
fn uds_cutover_preserves_old_reader_and_new_tuple() {
    let _guard = UDS_LOCK.lock().unwrap();
    let fixture = Fixture::new();
    let child = fixture.start(true);
    fixture.publish();
    fixture.ok("admin","/v1/begin",json!({"gen":"second","parent":"g","base_seq":0,"owner":"c".repeat(64),"schema":"d".repeat(64)}));
    let rows = &fixture.rows[..1];
    let hash = batch_hash(rows).unwrap();
    fixture.ok(
        "admin",
        "/v1/batch",
        json!({"tx":"second","part":0,"sha256":hex(&hash),"rows":rows}),
    );
    let lease = fixture.ok("enhanced", "/v1/acquire", json!({"gen":"g"}));
    let base = fixture.ok("base", "/v1/acquire", json!({"gen":"g"}));
    let request =
        json!({"tx":"second","parent":"g","through":0,"counts":[1,0,0],"digest":digest(&[hash])});
    fixture.ok("admin", "/v1/publish", request.clone());
    let old = fixture.ok(
        "enhanced",
        "/v1/search",
        Fixture::search_body(&lease, WORK, "one"),
    );
    assert_eq!(old["rev"], lease["rev"]);
    let literal = fixture.ok(
        "base",
        "/v1/search",
        Fixture::search_body(&base, LITERAL, "one"),
    );
    for field in ["gen", "rev", "seq"] {
        assert_eq!(literal[field], lease[field]);
        assert_eq!(old[field], lease[field]);
    }
    assert_eq!(literal["hits"][0]["key"]["id"], "literal");
    assert!(!old["hits"].as_array().unwrap().is_empty());
    fixture.ok("admin", "/v1/publish", request);
    let verify = |socket| {
        let current = fixture.ok(socket, "/v1/acquire", json!({"gen":"second"}));
        assert_eq!(current["rev"], 2);
        assert_eq!(current["seq"], 0);
        let mut body = Fixture::search_body(&current, WORK, "one");
        body["gen"] = json!("second");
        let reply = fixture.ok(socket, "/v1/search", body);
        for field in ["gen", "rev", "seq"] {
            assert_eq!(reply[field], current[field]);
        }
        assert!(reply["hits"].as_array().unwrap().is_empty());
    };
    verify("base");
    verify("enhanced");
    child.stop();
    let child = fixture.start(true);
    verify("enhanced");
    child.stop();
    let child = fixture.start(false);
    verify("base");
    child.stop();
}
fn start_generation(catalog: &Catalog, name: &str, parent: Option<&str>, base_seq: u64) {
    catalog
        .begin(Begin {
            v: 1,
            rid: "a".repeat(32),
            budget_ms: 5000,
            gen: name.into(),
            parent: parent.map(Into::into),
            base_seq,
            owner: "c".repeat(64),
            schema: "d".repeat(64),
        })
        .unwrap();
}
fn batch_request(name: &str, part: u64, rows: Vec<Doc>) -> (Batch, [u8; 32]) {
    let sha = batch_hash(&rows).unwrap();
    (
        Batch {
            v: 1,
            rid: "a".repeat(32),
            budget_ms: 5000,
            tx: name.into(),
            part,
            rows,
            sha256: hex(&sha),
        },
        sha,
    )
}
fn send_rows(catalog: &Catalog, name: &str, part: u64, rows: Vec<Doc>) -> [u8; 32] {
    let (request, sha) = batch_request(name, part, rows);
    catalog.batch(request).unwrap();
    sha
}
fn intent(
    name: &str,
    parent: Option<&str>,
    through: u64,
    counts: [u64; 3],
    hashes: &[[u8; 32]],
) -> Publish {
    Publish {
        v: 1,
        rid: "a".repeat(32),
        budget_ms: 5000,
        tx: name.into(),
        parent: parent.map(Into::into),
        through,
        counts: counts.into(),
        digest: digest(hashes),
    }
}
fn memory(field: &str) -> u64 {
    fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find(|line| line.starts_with(field))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap()
}
fn disk(path: &Path) -> u64 {
    fs::read_dir(path)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| {
            let path = entry.path();
            if path.is_dir() {
                disk(&path)
            } else {
                fs::metadata(path)
                    .map(|meta| meta.len())
                    .unwrap_or_default()
            }
        })
        .sum()
}
fn temp_disk(pid: u32) -> u64 {
    fs::read_dir(format!("/proc/{pid}/fd"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            fs::read_link(&path)
                .ok()?
                .to_string_lossy()
                .contains("etilqs")
                .then(|| {
                    fs::metadata(path)
                        .map(|meta| meta.len())
                        .unwrap_or_default()
                })
        })
        .sum()
}
const TOTAL: usize = 620_000;
fn generated(number: usize, works: &[WorkRef]) -> Doc {
    let id = format!(
        "{:032x}",
        (number as u128 + 1).wrapping_mul(0x9e3779b97f4a7c15d1b54a32d192ed03)
    );
    let mut row = song(
        &id,
        &format!(
            "{} {}",
            ["原声", "Blue", "星空", "Winter"][number % 4],
            number % 8192
        ),
        if number.is_multiple_of(3) {
            "two"
        } else {
            "one"
        },
    );
    if number.is_multiple_of(5) {
        row.works = works.to_vec();
    }
    row
}
fn warm_indexes(generation: &Path, pages: &mut Vec<tantivy::directory::OwnedBytes>) {
    use tantivy::directory::{Directory, MmapDirectory};
    for name in ["tantivy", "work_kb"] {
        let path = generation.join(name);
        if !path.exists() {
            continue;
        }
        let directory = MmapDirectory::open(&path).unwrap();
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.metadata().unwrap().len() > 0 {
                pages.push(
                    directory
                        .open_read(Path::new(&entry.file_name()))
                        .unwrap()
                        .read_bytes()
                        .unwrap(),
                );
            }
        }
    }
    for mapping in pages {
        for page in mapping.chunks(4096) {
            std::hint::black_box(page[0]);
        }
    }
}
fn run_child(root: &Path, kb: bool) {
    let data = root.join("data");
    let hook = WorkKbConfig::from_env().unwrap().map(|config| {
        Arc::new(WorkKbSnapshot::open(&data, &config).unwrap())
            as Arc<dyn search_sidecar::store::KbSnapshot>
    });
    assert_eq!(hook.is_some(), kb);
    let catalog = Catalog::open_with_kb(&data, &"c".repeat(64), &"d".repeat(64), hook).unwrap();
    let works: Vec<WorkRef> = serde_json::from_str(&std::env::var("T25B_WORKS").unwrap()).unwrap();
    let mut pages = Vec::new();
    for (name, parent, total) in [("warm", None, 164_000), ("full", Some("warm"), TOTAL)] {
        let start = Instant::now();
        start_generation(&catalog, name, parent, 0);
        let mut hashes = vec![];
        for offset in (0..total).step_by(2048) {
            let rows = (offset..(offset + 2048).min(total))
                .rev()
                .map(|number| generated(number, &works))
                .collect();
            hashes.push(send_rows(&catalog, name, hashes.len() as u64, rows));
        }
        let request = intent(name, parent, 0, [total as u64, 0, 0], &hashes);
        let publish = Instant::now();
        eprintln!("kb={kb} rows={total} batches={:?}", start.elapsed());
        let reply = catalog.publish(request.clone()).unwrap();
        let elapsed = publish.elapsed();
        assert_eq!(catalog.publish(request).unwrap(), reply);
        let path = data.join("generations").join(name);
        if kb {
            assert_eq!(
                fs::metadata(path.join("work_kb/keys.bin")).unwrap().len(),
                12 * (total as u64 / 5)
            );
        }
        assert_eq!(catalog.kb_version().unwrap().is_some(), kb);
        let published = memory("VmRSS:");
        warm_indexes(&path, &mut pages);
        let peak = memory("VmHWM:");
        eprintln!("kb={kb} rows={total} VmHWM={peak}KiB published_RSS={published}KiB VmRSS={}KiB publish={elapsed:?} total={:?} generation={}KiB",memory("VmRSS:"),start.elapsed(),disk(&path)>>10);
        assert!(peak <= 1_572_864);
    }
}
#[test]
#[ignore]
fn t25b_publish_620k() {
    if let Ok(root) = std::env::var("T25B_ROOT") {
        return run_child(
            Path::new(&root),
            std::env::var("WORK_KB_ENABLED").unwrap() == "true",
        );
    }
    for kb in [false, true] {
        let fixture = Fixture::new();
        let root = &fixture.root;
        let works = if kb {
            fixture.rows[1].works.clone()
        } else {
            vec![]
        };
        if kb {
            let mut db = Connection::open(root.join("bindings.db")).unwrap();
            let txn = db.transaction().unwrap();
            let refs = json!({"works":works,"credits":[]}).to_string();
            let version = "a".repeat(64);
            let mut insert = txn
                .prepare("INSERT INTO binding VALUES('source',?1,?2,?3,?4,?5,'[]')")
                .unwrap();
            for number in (0..TOTAL).step_by(5) {
                let row = generated(number, &works);
                insert
                    .execute(params![
                        row.library,
                        row.key.id,
                        projection_digest(&row).unwrap(),
                        version,
                        refs
                    ])
                    .unwrap();
            }
            drop(insert);
            txn.commit().unwrap();
        }
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "t25b_publish_620k", "--nocapture"])
            .env("T25B_ROOT", root)
            .env("T25B_WORKS", serde_json::to_string(&works).unwrap())
            .env("WORK_KB_ENABLED", kb.to_string())
            .env("WORK_KB_VERSION", "a".repeat(64))
            .env("WORK_KB_SNAPSHOT_DIR", root)
            .env("WORK_KB_SOURCE_INSTANCE", "source")
            .env("WORK_KB_BINDINGS", root.join("bindings.db"))
            .env("WORK_KB_BASE_SOCKET", root.join("base"))
            .env("WORK_KB_ENHANCED_SOCKET", root.join("enhanced"))
            .spawn()
            .unwrap();
        let mut peaks = [(0, 0); 2];
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success());
                break;
            }
            let temp = temp_disk(child.id());
            let phase = usize::from(root.join("data/generations/full").exists());
            let (peak, scratch) = &mut peaks[phase];
            *scratch = (*scratch).max(temp);
            *peak = (*peak).max(disk(root) + temp);
            sleep(Duration::from_millis(100));
        }
        for (total, (peak, scratch)) in [164_000, TOTAL].into_iter().zip(peaks) {
            eprintln!(
                "kb={kb} rows={total} disk_peak={}KiB sqlite_peak={}KiB",
                peak >> 10,
                scratch >> 10
            );
            assert!(scratch > 0);
        }
    }
}
