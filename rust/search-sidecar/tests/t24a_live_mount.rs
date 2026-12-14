#[path = "../src/work_kb/test_dir.rs"]
mod test_dir;
use rusqlite::{params, Connection};
use search_sidecar::{ingest::projection_digest, store::base_doc, wire::*, work_kb::normalize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{Read, Write},
    os::unix::{fs::MetadataExt, net::UnixStream},
    path::PathBuf,
    process::{Child, Command},
    thread::sleep,
    time::{Duration, Instant},
};

const QUERIES: [&str; 9] = [
    "你的名字",
    "进击的巨人",
    "原神",
    "千与千寻",
    "鬼灭之刃",
    "泽野弘之",
    "久石让",
    "方文山 作词",
    "周杰伦 作曲",
];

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
        let mut rows = vec![song("literal", QUERIES[0], "one")];
        for (number, query) in QUERIES.iter().enumerate() {
            let name = query.split_whitespace().next().unwrap();
            let kind = if number < 5 { "work" } else { "person" };
            let entity = format!("{kind}:{number}");
            db.execute(
                "INSERT INTO alias VALUES('norm',?1,?2,?3,0,'zh',?4,0)",
                params![normalize(name), kind, entity, name],
            )
            .unwrap();
            if kind == "work" {
                db.execute("INSERT INTO work VALUES(?1,?2,NULL)", params![entity, name])
                    .unwrap();
            } else {
                db.execute("INSERT INTO person VALUES(?1,?2)", params![entity, name])
                    .unwrap();
            }
            for (prefix, confidence, library) in [
                ("early", 860, "one"),
                ("top", 990, "one"),
                ("private", 1000, "two"),
            ] {
                let id = format!("{prefix}-{number}");
                let mut row = song(&id, &format!("track {id}"), library);
                let mut slots = json!([]);
                if kind == "work" {
                    row.works.push(WorkRef {
                        work_id: entity.clone(),
                        title: name.into(),
                        aliases: vec![],
                        media_type: MediaType::Anime,
                        relation: WorkRelation::Op,
                        source: WorkSource::Kb,
                        confidence,
                    });
                } else {
                    let role = if number == 7 {
                        CreditRole::Lyricist
                    } else {
                        CreditRole::Composer
                    };
                    row.credits.push(CreditRef {
                        role,
                        name: name.into(),
                        aliases: vec![],
                    });
                    slots = json!([[entity, role, confidence]]);
                }
                let refs = json!({"works":row.works,"credits":row.credits});
                bindings
                    .execute(
                        "INSERT INTO binding VALUES('source',?1,?2,?3,?4,?5,?6)",
                        params![
                            library,
                            id,
                            projection_digest(&row).unwrap(),
                            version,
                            refs.to_string(),
                            slots.to_string()
                        ],
                    )
                    .unwrap();
                rows.push(row);
            }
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
    fn command(&self, enabled: bool) -> Command {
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
        cmd
    }
    fn start(&self, enabled: bool) -> Process {
        let mut child = Process(self.command(enabled).spawn().unwrap());
        let start = Instant::now();
        while !self.root.join("admin").exists() {
            assert_eq!(child.0.try_wait().unwrap(), None, "startup failed");
            assert!(start.elapsed() < Duration::from_secs(8));
            sleep(Duration::from_millis(10));
        }
        child
    }
    fn request(&self, socket: &str, route: &str, mut body: Value) -> (u16, Value) {
        let mut stream = UnixStream::connect(self.root.join(socket)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(6)))
            .unwrap();
        let (verb, raw) = if body.is_null() {
            ("GET", String::new())
        } else {
            body["v"] = json!(1);
            body["rid"] = json!("0".repeat(32));
            body["budget_ms"] = json!(if socket == "admin" { 5000 } else { 100 });
            ("POST", body.to_string())
        };
        write!(stream,"{verb} {route} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{raw}",raw.len()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let (header, payload) = response.split_once("\r\n\r\n").unwrap();
        (
            header.split_whitespace().nth(1).unwrap().parse().unwrap(),
            serde_json::from_str(payload).unwrap(),
        )
    }
    fn ok(&self, socket: &str, route: &str, body: Value) -> Value {
        let (code, response) = self.request(socket, route, body);
        assert_eq!(code, 200, "{socket} {route} {response}");
        response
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
    fn ranked(&self, socket: &str, query: &str, library: &str) -> Vec<String> {
        let lease = self.ok(socket, "/v1/acquire", json!({"gen":"g"}));
        let reply = self.ok(
            socket,
            "/v1/search",
            Self::search_body(&lease, query, library),
        );
        if socket == "base" {
            assert!(!reply.to_string().contains("work_kb"));
        }
        let search: SearchReply = serde_json::from_value(reply).unwrap();
        assert_eq!(search.rev, lease["rev"].as_u64().unwrap());
        let accepted: Vec<_> = search
            .hits
            .iter()
            .enumerate()
            .map(|(index, hit)| {
                assert_eq!(hit.library, library);
                let bound = socket == "enhanced" && hit.key.id != "literal";
                assert_eq!(hit.mask & 32 != 0, bound);
                assert_eq!(
                    hit.evidence
                        .iter()
                        .any(|evidence| evidence.lane == Lane::WorkKb),
                    bound
                );
                Accepted {
                    hit: index as u64,
                    proof: (0..hit.evidence.len() as u64).collect(),
                    primary_complete: false,
                }
            })
            .collect();
        let rank: RankReply = serde_json::from_value(self.ok(
            socket,
            "/v1/rank",
            json!({"lease":lease["lease"],"accepted":accepted}),
        ))
        .unwrap();
        assert_eq!(
            self.ok(socket, "/v1/release", json!({"lease":lease["lease"]}))["released"],
            true
        );
        rank.order
            .iter()
            .map(|&index| search.hits[index as usize].key.id.clone())
            .collect()
    }
    fn delta(&self, seq: u64, row: &Doc, op: Op) -> Value {
        let event = Event {
            seq,
            op,
            key: row.key.clone(),
            doc: (op == Op::Put).then(|| vec![row.clone()]),
        };
        json!({"gen":"g","rev":seq,"from":seq,"events":[event]})
    }
    fn side(&self) -> PathBuf {
        self.root.join("data/generations/g/work_kb")
    }
}

#[test]
fn nine_ranked_queries_protect_literals_and_isolate_libraries() {
    let fixture = Fixture::new();
    let child = fixture.start(true);
    fixture.publish();
    assert_eq!(
        fixture.ok("enhanced", "/readyz", Value::Null)["kb_version"],
        "a".repeat(64)
    );
    assert!(fixture
        .ok("base", "/readyz", Value::Null)
        .get("kb_version")
        .is_none());
    for (number, query) in QUERIES.iter().enumerate() {
        let literal: Vec<_> = (number == 0)
            .then(|| "literal".to_owned())
            .into_iter()
            .collect();
        assert_eq!(fixture.ranked("base", query, "one"), literal, "{query}");
        let mut expected = literal;
        expected.extend([format!("top-{number}"), format!("early-{number}")]);
        assert_eq!(
            fixture.ranked("enhanced", query, "one"),
            expected,
            "{query}"
        );
        assert_eq!(
            fixture.ranked("enhanced", query, "two"),
            [format!("private-{number}")],
            "{query}"
        );
    }
    assert!(fixture.ranked("enhanced", "周杰伦 作词", "one").is_empty());
    child.stop();
}

#[test]
fn delta_compaction_and_cold_restart_preserve_deletions() {
    let fixture = Fixture::new();
    let child = fixture.start(true);
    fixture.publish();
    let row = fixture
        .rows
        .iter()
        .find(|row| row.key.id == "top-2")
        .unwrap();
    let survivor = fixture
        .rows
        .iter()
        .find(|row| row.key.id == "early-2")
        .unwrap();
    let query = || fixture.ranked("enhanced", "原神", "one");
    assert_eq!(query(), ["top-2", "early-2"]);
    fixture.ok("admin", "/v1/delta", fixture.delta(1, row, Op::Delete));
    assert_eq!(query(), ["early-2"]);
    assert_ne!(
        fixture
            .request("admin", "/v1/delta", fixture.delta(2, row, Op::Put))
            .0,
        200
    );
    let mut changed = base_doc(survivor);
    changed.name = "changed".into();
    fixture.ok("admin", "/v1/delta", fixture.delta(2, &changed, Op::Put));
    assert!(query().is_empty());
    for seq in 3..=33 {
        assert_eq!(
            fixture.ok("admin", "/v1/delta", fixture.delta(seq, survivor, Op::Put))["visible"],
            seq
        );
    }
    assert_eq!(query(), ["early-2"]);
    child.stop();
    let head = fixture.side().join("head.json");
    let inode = fs::metadata(&head).unwrap().ino();
    let data: Value = serde_json::from_slice(&fs::read(&head).unwrap()).unwrap();
    assert_eq!(data["base"]["sequence"], 32);
    assert_eq!(data["segments"].as_array().unwrap().len(), 1);
    let child = fixture.start(true);
    assert_eq!(fixture.ok("enhanced", "/readyz", Value::Null)["seq"], 33);
    assert_eq!(query(), ["early-2"]);
    assert_eq!(fs::metadata(head).unwrap().ino(), inode);
    child.stop();
}

#[test]
fn bad_snapshot_or_corrupt_side_index_fails_closed_but_base_can_restart() {
    let fixture = Fixture::new();
    let child = fixture.start(true);
    fixture.publish();
    child.stop();
    let mut wrong = Process(
        fixture
            .command(true)
            .env("WORK_KB_VERSION", "e".repeat(64))
            .spawn()
            .unwrap(),
    );
    assert!(!wrong.wait());
    fs::write(fixture.side().join("edges.bin"), b"broken").unwrap();
    let mut corrupt = Process(fixture.command(true).spawn().unwrap());
    assert!(!corrupt.wait());
    assert!(!fixture.root.join("enhanced").exists());
    fs::remove_file(fixture.root.join("CURRENT")).unwrap();
    let child = fixture.start(false);
    assert!(fixture
        .ok("base", "/readyz", Value::Null)
        .get("kb_version")
        .is_none());
    assert_eq!(fixture.ranked("base", QUERIES[0], "one"), ["literal"]);
    assert!(fixture.ranked("base", QUERIES[5], "one").is_empty());
    assert!(!fixture.root.join("enhanced").exists());
    child.stop();
}

#[test]
fn sigusr1_revokes_enhanced_leases_and_allows_base_updates() {
    let fixture = Fixture::new();
    let child = fixture.start(true);
    fixture.publish();
    assert_eq!(
        fixture.ranked("enhanced", QUERIES[0], "one"),
        ["literal", "top-0", "early-0"]
    );
    let lease = fixture.ok("enhanced", "/v1/acquire", json!({"gen":"g"}));
    let start = Instant::now();
    child.signal("-USR1");
    loop {
        let (code, ready) = fixture.request("enhanced", "/readyz", Value::Null);
        if code == 503 && ready["ready"] == false {
            assert!(ready.get("kb_version").is_none());
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(3));
        sleep(Duration::from_millis(10));
    }
    assert_eq!(
        fixture
            .request(
                "enhanced",
                "/v1/search",
                Fixture::search_body(&lease, QUERIES[0], "one")
            )
            .0,
        503
    );
    assert_eq!(
        fixture
            .request("enhanced", "/v1/acquire", json!({"gen":"g"}))
            .0,
        503
    );
    assert_eq!(fixture.ranked("base", QUERIES[0], "one"), ["literal"]);
    assert!(start.elapsed() <= Duration::from_secs(3));
    fixture.ok(
        "admin",
        "/v1/delta",
        fixture.delta(1, &fixture.rows[0], Op::Delete),
    );
    child.stop();
    let child = fixture.start(true);
    assert_eq!(fixture.ok("base", "/readyz", Value::Null)["seq"], 1);
    assert!(fixture.ranked("base", QUERIES[0], "one").is_empty());
    assert_eq!(fixture.request("enhanced", "/readyz", Value::Null).0, 503);
    child.stop();
}
