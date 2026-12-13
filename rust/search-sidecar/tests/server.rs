use search_sidecar::wire::*;
use serde_json::{json, Value};
use std::{
    fs,
    io::{Read, Write},
    os::unix::{fs::MetadataExt, net::UnixStream},
    path::PathBuf,
    process::{Child, Command},
    thread::sleep,
    time::Duration,
};
const BIN: &str = env!("CARGO_BIN_EXE_search-sidecar");
struct Service(PathBuf, Child);
impl Service {
    fn start(name: &str, deny: bool) -> Self {
        let p = std::env::temp_dir().join(format!("uds-{}-{name}", std::process::id()));
        fs::create_dir_all(p.join("data")).unwrap();
        let uid = fs::metadata(&p).unwrap().uid();
        let mut c = Command::new(BIN)
            .args([
                "serve",
                "--owner",
                &"b".repeat(64),
                "--schema",
                &"b".repeat(64),
                "--query-uids",
                &(uid + u32::from(deny)).to_string(),
                "--admin-uids",
                &uid.to_string(),
            ])
            .arg("--data-dir")
            .arg(p.join("data"))
            .arg("--query-sock")
            .arg(p.join("q"))
            .arg("--admin-sock")
            .arg(p.join("a"))
            .spawn()
            .unwrap();
        for _ in 0..500 {
            assert!(c.try_wait().unwrap().is_none(), "serve exited");
            if p.join("q").exists() && p.join("a").exists() {
                return Self(p, c);
            }
            sleep(Duration::from_millis(10))
        }
        panic!("startup timeout")
    }
    fn connect(&self, s: &str) -> UnixStream {
        let u = UnixStream::connect(self.0.join(s)).unwrap();
        u.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        u
    }
    fn probe(&self) -> bool {
        Command::new(BIN)
            .args(["probe", "--sock"])
            .arg(self.0.join("q"))
            .status()
            .unwrap()
            .success()
    }
    fn stop(&mut self) {
        assert!(Command::new("kill")
            .args(["-TERM", &self.1.id().to_string()])
            .status()
            .unwrap()
            .success());
        assert!(self.1.wait().unwrap().success());
        assert!(!self.0.join("q").exists() && !self.0.join("a").exists())
    }
}
impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.1.kill();
        let _ = self.1.wait();
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn read(u: &mut UnixStream, code: u16) -> String {
    let mut h = vec![];
    while !h.ends_with(b"\r\n\r\n") {
        let mut b = [0];
        u.read_exact(&mut b).unwrap();
        h.push(b[0]);
    }
    let h = String::from_utf8(h).unwrap().to_lowercase();
    assert!(h.starts_with(&format!("http/1.1 {code} ")), "{h}");
    let n = h
        .lines()
        .find_map(|s| s.strip_prefix("content-length: "))
        .unwrap()
        .parse()
        .unwrap();
    let mut body = vec![0; n];
    u.read_exact(&mut body).unwrap();
    String::from_utf8(body).unwrap()
}
fn request(path: &str, mut b: Value) -> String {
    b["rid"] = json!("a".repeat(32));
    b["v"] = json!(1);
    b["budget_ms"] = json!(5000);
    format!(
        "POST /v1/{path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{b}",
        b.to_string().len()
    )
}
fn rpc(u: &mut UnixStream, path: &str, b: Value, status: u16) -> Value {
    u.write_all(request(path, b).as_bytes()).unwrap();
    serde_json::from_str(&read(u, status)).unwrap()
}
#[test]
fn lifecycle() {
    let mut s = Service::start("life", false);
    assert!(!s.probe());
    let mut a = s.connect("a");
    let mut q = s.connect("q");
    for p in ["q", "a"] {
        assert_eq!(fs::metadata(s.0.join(p)).unwrap().mode() & 0o777, 0o660)
    }
    for gen in ["tmp", "g"] {
        rpc(
            &mut a,
            "begin",
            json!({"gen":gen,"parent":null,"base_seq":0,"schema":"b".repeat(64),"owner":"b".repeat(64)}),
            200,
        );
    }
    rpc(&mut a, "abort", json!({"tx":"tmp"}), 200);
    let rows:Vec<Doc>=serde_json::from_value(json!([{"key":{"kind":"song","id":"xyz"},"library":"1","name":"secretname","instance":"old","aliases":[],"genres":[],"version":"unknown","edges":[]}])).unwrap();
    let h = batch_hash(&rows).unwrap();
    rpc(
        &mut a,
        "batch",
        json!({"tx":"g","part":0,"sha256":hex(&h),"rows":rows}),
        200,
    );
    rpc(&mut a, "status", json!({"tx":"g"}), 200);
    rpc(
        &mut a,
        "publish",
        json!({"tx":"g","parent":null,"through":0,"counts":[1,0,0],"digest":digest(&[h])}),
        200,
    );
    assert!(s.probe());
    let l = rpc(&mut q, "acquire", json!({"gen":"g"}), 200);
    let lease = &l["lease"];
    let search = json!({"lease":lease,"gen":"g","min_seq":0,"libraries":["1"],"kinds":["song"],"q":"secretname","filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":10});
    assert_eq!(
        rpc(&mut q, "search", search.clone(), 200)["hits"][0]["key"]["id"],
        "xyz"
    );
    for code in [200, 409] {
        rpc(&mut q, "rank", json!({"lease":lease,"accepted":[]}), code);
    }
    rpc(&mut q, "search", search.clone(), 409);
    let check = json!({"lease":lease,"rev":l["rev"],"refs":[rows[0].key]});
    assert_eq!(rpc(&mut q, "check", check.clone(), 200)["valid"], true);
    sleep(Duration::from_millis(2050));
    rpc(&mut q, "check", check.clone(), 409);
    for _ in 0..2 {
        rpc(&mut q, "release", json!({"lease":lease}), 200);
    }
    let mut lost = s.connect("q");
    let l2 = rpc(&mut lost, "acquire", json!({"gen":"g"}), 200);
    let mut b = search;
    b["lease"] = l2["lease"].clone();
    lost.write_all(request("search", b).as_bytes()).unwrap();
    drop(lost);
    sleep(Duration::from_millis(100));
    let mut b = check;
    b["lease"] = l2["lease"].clone();
    rpc(&mut q, "check", b, 409);
    rpc(
        &mut a,
        "delta",
        json!({"gen":"g","rev":l["rev"],"from":1,"events":[{"seq":1,"key":rows[0].key,"op":"delete","doc":null}]}),
        200,
    );
    q.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let m = read(&mut q, 200);
    decode("Metrics", m.as_bytes()).unwrap();
    assert!(m.contains("search") && !m.contains("secretname") && !m.contains("xyz"));
    s.stop();
    let mut next = Service::start("life", false);
    assert!(next.probe());
    assert_eq!(
        rpc(&mut next.connect("q"), "acquire", json!({"gen":"g"}), 200)["seq"],
        1
    );
    next.stop()
}
#[test]
fn credentials() {
    let s = Service::start("deny", true);
    assert!(read(&mut s.connect("q"), 403).contains("denied"))
}
#[test]
fn framing_and_capacity() {
    let s = Service::start("frame", false);
    for (raw, code) in [
        ("Transfer-Encoding: chunked\r\n\r\n", 400),
        ("Content-Length: 0\r\ncontent-length: 0\r\n\r\n", 400),
        ("Content-Length: 32769\r\n\r\n", 413),
        ("Content-Length: 13\r\n\r\n{\"v\":1,\"v\":1}", 422),
    ] {
        let mut u = s.connect("q");
        write!(u, "POST /v1/acquire HTTP/1.1\r\nHost: localhost\r\n{raw}").unwrap();
        read(&mut u, code);
    }
    let _idle: Vec<_> = (0..64).map(|_| s.connect("q")).collect();
    sleep(Duration::from_millis(50));
    read(&mut s.connect("q"), 429);
}

#[test]
fn queued_request_expires() {
    let s = Service::start("queue", false);
    let _blocked: Vec<_> = (0..4)
        .map(|_| {
            let mut u = s.connect("q");
            u.write_all(
                b"POST /v1/acquire HTTP/1.1\r\nHost: localhost\r\nContent-Length: 99\r\n\r\n{",
            )
            .unwrap();
            u
        })
        .collect();
    sleep(Duration::from_millis(10));
    let mut u = s.connect("q");
    u.write_all(b"GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    assert!(read(&mut u, 429).contains("busy"));
}

#[test]
fn rejects_unknown_method_compression_and_wrong_socket() {
    let s = Service::start("headers", false);
    for (socket, frame, code) in [
        (
            "q",
            "DELETE /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n",
            400,
        ),
        (
            "q",
            "GET /metrics HTTP/1.1\r\nContent-Encoding: gzip\r\n\r\n",
            400,
        ),
        ("a", "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n", 400),
        (
            "a",
            "POST /v1/batch HTTP/1.1\r\nContent-Length: 8388609\r\n\r\n",
            413,
        ),
    ] {
        let mut u = s.connect(socket);
        u.write_all(frame.as_bytes()).unwrap();
        read(&mut u, code);
    }
    let mut u = s.connect("q");
    let expired =
        request("acquire", json!({"gen":"g"})).replace("\"budget_ms\":5000", "\"budget_ms\":0   ");
    u.write_all(expired.as_bytes()).unwrap();
    assert!(read(&mut u, 504).contains("deadline"));
}

fn published_service(name: &str) -> Service {
    let s = Service::start(name, false);
    let mut a = s.connect("a");
    rpc(
        &mut a,
        "begin",
        json!({"gen":"g","parent":null,"base_seq":0,"schema":"b".repeat(64),"owner":"b".repeat(64)}),
        200,
    );
    let rows: Vec<Doc> = serde_json::from_value(json!([{
        "key":{"kind":"song","id":"xyz"},"library":"1","name":"song","instance":"old",
        "aliases":[],"genres":[],"version":"unknown","edges":[]
    }]))
    .unwrap();
    let hash = batch_hash(&rows).unwrap();
    rpc(
        &mut a,
        "batch",
        json!({"tx":"g","part":0,"sha256":hex(&hash),"rows":rows}),
        200,
    );
    rpc(
        &mut a,
        "publish",
        json!({"tx":"g","parent":null,"through":0,"counts":[1,0,0],"digest":digest(&[hash])}),
        200,
    );
    s
}

#[test]
fn shutdown_write_preserves_complete_reply() {
    let s = published_service("half");
    let mut u = s.connect("q");
    u.write_all(request("acquire", json!({"gen":"g"})).as_bytes())
        .unwrap();
    u.shutdown(std::net::Shutdown::Write).unwrap();
    let body = read(&mut u, 200);
    let Message::AcquireReply(reply) = decode("AcquireReply", body.as_bytes()).unwrap() else {
        panic!("unexpected reply")
    };
    assert_eq!(reply.rid, "a".repeat(32));
    assert_eq!(u.read(&mut [0]).unwrap(), 0);
    assert_eq!(
        rpc(
            &mut s.connect("q"),
            "release",
            json!({"lease":reply.lease}),
            200
        )["released"],
        true
    );
}

#[test]
fn full_close_cancels_and_releases_before_expiry() {
    let s = published_service("full");
    let mut q = s.connect("q");
    let mut lost = s.connect("q");
    let l = rpc(&mut lost, "acquire", json!({"gen":"g"}), 200);
    let check = json!({"lease":l["lease"],"rev":l["rev"],"refs":[{"kind":"song","id":"xyz"}]});
    assert_eq!(rpc(&mut q, "check", check.clone(), 200)["valid"], true);
    // Queue both the frame and HUP before the server can race us with a successful write.
    let signal = |sig: &str| {
        assert!(Command::new("kill")
            .args([sig, &s.1.id().to_string()])
            .status()
            .unwrap()
            .success())
    };
    let start = std::time::Instant::now();
    signal("-STOP");
    lost.write_all(request("search", json!({
        "lease":l["lease"],"gen":"g","min_seq":0,"libraries":["1"],"kinds":["song"],
        "q":"song","filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":10
    })).as_bytes()).unwrap();
    drop(lost);
    signal("-CONT");
    loop {
        assert!(start.elapsed() < Duration::from_secs(1), "lease still live");
        let mut probe = s.connect("q");
        let frame = request("check", check.clone()).replace("Host:", "Connection: close\r\nHost:");
        probe.write_all(frame.as_bytes()).unwrap();
        let mut response = String::new();
        probe.read_to_string(&mut response).unwrap();
        if response.starts_with("HTTP/1.1 409 ") {
            break;
        }
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        sleep(Duration::from_millis(5));
    }
    assert!(start.elapsed() < Duration::from_secs(1));
    q.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    assert!(read(&mut q, 200).contains(r#"method="search",outcome="deadline"} 1"#));
}
