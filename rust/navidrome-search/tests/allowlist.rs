use axum::{
    body::{to_bytes, Body},
    extract::Request,
    http::{Method, StatusCode},
    response::IntoResponse,
    Router,
};
use http_body_util::BodyExt;
use hyper_util::{client::legacy::Client, rt::TokioExecutor};
use navidrome_search::{
    config::{Config, Mode, RuntimeConfig},
    runtime::serve,
};
use serde_json::{json, Value};
use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinHandle, time};

const REGISTER: &str = "https://example.test/beta?a=1&b=2";
const UPSTREAM: &str = "x-test-upstream";

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "sonara-allowlist-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> PathBuf {
        self.0.join("allowlist.json")
    }

    fn replace(&self, raw: &[u8]) {
        let tmp = self.0.join("replacement");
        fs::write(&tmp, raw).unwrap();
        fs::rename(tmp, self.path()).unwrap();
    }

    fn publish(&self, revision: u64, mode: &str, users: &[&str]) {
        self.replace_json(&document(revision, mode, users));
    }

    fn replace_json(&self, doc: &Value) {
        self.replace(&serde_json::to_vec(doc).unwrap());
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn document(revision: u64, mode: &str, users: &[&str]) -> Value {
    json!({
        "schema_version": 1, "mode": mode, "max_seats": 50, "users": users,
        "updated_at": "2026-12-30T09:45:12Z", "revision": revision
    })
}

struct Edge {
    addr: SocketAddr,
    edge: JoinHandle<()>,
    origin: JoinHandle<()>,
}
impl Edge {
    async fn start(path: Option<&Path>) -> Self {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = format!("http://{}", origin.local_addr().unwrap())
            .parse()
            .unwrap();
        let origin = tokio::spawn(async move {
            axum::serve(
                origin,
                Router::new().fallback(|request: Request| async move {
                    let body = to_bytes(request.into_body(), 10 << 20).await.unwrap();
                    ([(UPSTREAM, "true")], body).into_response()
                }),
            )
            .await
            .unwrap();
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let config = RuntimeConfig {
            http: Config {
                upstream,
                subsonic: Mode::Passthrough,
                native: Mode::Passthrough,
                allowlist_path: path.map(Path::to_path_buf),
                beta_register_url: REGISTER.into(),
                ..Config::default()
            },
            ..RuntimeConfig::default()
        };
        let edge = tokio::spawn(async move {
            serve(listener, config, None, std::future::pending())
                .await
                .unwrap();
        });
        Self { addr, edge, origin }
    }

    async fn send(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Reply {
        let mut request = Request::builder()
            .method(method)
            .uri(format!("http://{}{path}", self.addr));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let client = Client::builder(TokioExecutor::new()).build_http();
        let reply = time::timeout(
            Duration::from_secs(3),
            client.request(request.body(Body::from(body.to_owned())).unwrap()),
        )
        .await
        .unwrap()
        .unwrap();
        let (head, body) = reply.into_parts();
        Reply {
            status: head.status,
            upstream: head.headers.contains_key(UPSTREAM),
            content_type: head
                .headers
                .get("content-type")
                .map(|v| v.to_str().unwrap().to_owned()),
            body: String::from_utf8(body.collect().await.unwrap().to_bytes().to_vec()).unwrap(),
        }
    }

    async fn get(&self, path: &str) -> Reply {
        self.send(Method::GET, path, &[], "").await
    }

    async fn status(&self) -> Reply {
        let reply = self.get("/statusz").await;
        assert_eq!(reply.status, StatusCode::OK);
        assert!(!reply.upstream);
        reply
    }

    async fn wait_for(&self, field: &str, expected: Value) -> Value {
        time::timeout(Duration::from_secs(2), async {
            loop {
                let status = self.status().await.json();
                if status[field] == expected {
                    return status;
                }
                time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no reload observed for {field}={expected}"))
    }
}
impl Drop for Edge {
    fn drop(&mut self) {
        self.edge.abort();
        self.origin.abort();
    }
}

struct Reply {
    status: StatusCode,
    upstream: bool,
    content_type: Option<String>,
    body: String,
}
impl Reply {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap()
    }

    fn admitted(&self) {
        assert_eq!(self.status, StatusCode::OK);
        assert!(self.upstream);
    }

    fn denied_rest(&self) {
        assert_eq!(self.status, StatusCode::OK);
        assert!(!self.upstream);
        assert_eq!(self.content_type.as_deref(), Some("application/json"));
        assert_eq!(
            self.json(),
            json!({ "subsonic-response": {
                "status": "failed", "version": "1.16.1", "error": {
                    "code": 50, "message": format!("Sonara beta access required: please register at {REGISTER}")
                }
            }})
        );
    }

    fn denied_native(&self) {
        assert_eq!(self.status, StatusCode::FORBIDDEN);
        assert!(!self.upstream);
        assert_eq!(self.content_type.as_deref(), Some("application/json"));
        assert_eq!(
            self.json(),
            json!({
                "code": "BETA_ACCESS_DENIED", "register_url": REGISTER,
                "error": format!("Sonara beta access required: please register at {REGISTER}")
            })
        );
    }
}

#[tokio::test]
async fn unset_or_empty_path_leaves_all_requests_alone() {
    for path in [None, Some(Path::new(""))] {
        let edge = Edge::start(path).await;
        edge.get("/rest/search3?f=json").await.admitted();
        edge.get("/api/song").await.admitted();
        let original = "invalid JSON still proxied";
        let login = edge.send(Method::POST, "/auth/login", &[], original).await;
        login.admitted();
        assert_eq!(login.body, original);
        let status = edge.status().await.json();
        assert_eq!(status["allowlist_enabled"], false);
        assert!(status["allowlist_mode"].is_null());
        assert_eq!(status["allowlist_reload_errors"], 0);
    }
}

#[tokio::test]
async fn cold_start_fails_closed_and_retries_missing_file() {
    let fixture = Fixture::new();
    let edge = Edge::start(Some(&fixture.path())).await;
    edge.get("/rest/ping?u=alice&f=json").await.denied_rest();
    edge.get("/api/keepalive").await.denied_native();
    let status = edge.status().await.json();
    assert_eq!(status["allowlist_enabled"], true);
    assert_eq!(status["allowlist_mode"], "allowlist");
    assert_eq!(status["allowlist_user_count"], 0);
    assert!(status["allowlist_revision"].is_null());
    assert_eq!(status["allowlist_reload_errors"], 1);
    fixture.publish(1, "allowlist", &["alice"]);
    edge.wait_for("allowlist_revision", json!(1)).await;
    edge.get("/rest/ping?u=alice").await.admitted();
}

#[tokio::test]
async fn invalid_startup_files_never_enable_open() {
    for raw in [
        br#"{"mode":"open""#.as_slice(),
        br#"[1,"open",50,[],"2026-12-30T09:45:12Z",1]"#,
        br#"{"mode":"open","users":[]}"#,
    ] {
        let fixture = Fixture::new();
        fixture.replace(raw);
        let edge = Edge::start(Some(&fixture.path())).await;
        edge.get("/rest/ping?u=alice&f=json").await.denied_rest();
        assert_eq!(edge.status().await.json()["allowlist_reload_errors"], 1);
    }
}

#[tokio::test]
async fn startup_rejects_open_documents_violating_the_contract() {
    let open = document(1, "open", &[]);
    let mut invalid = Vec::new();
    for field in open.as_object().unwrap().keys() {
        let mut doc = open.clone();
        doc.as_object_mut().unwrap().remove(field);
        invalid.push(doc);
    }
    for (field, value) in [
        ("extra", json!(true)),
        ("schema_version", json!(2)),
        ("schema_version", json!("1")),
        ("mode", json!("paused")),
        ("mode", json!({"open": null})),
        ("max_seats", json!(-1)),
        ("max_seats", json!(100_001)),
        ("revision", json!(-1)),
        ("revision", json!(null)),
        ("users", json!({})),
        ("users", json!([1])),
        ("users", json!([""])),
        ("users", json!(["a".repeat(65)])),
        ("users", json!([" alice "])),
        ("users", json!(["alice/bob"])),
        ("users", json!(["alicé"])),
        ("users", json!(["alice", "alice"])),
        ("users", json!(["alice", "Alice"])),
        ("updated_at", json!("2026-12-30T09:45:12+00:00")),
        ("updated_at", json!("2026-12-30T09:45:12.000Z")),
        ("updated_at", json!("2026-13-30T09:45:12Z")),
        ("updated_at", json!("2026-04-31T09:45:12Z")),
        ("updated_at", json!("1900-02-29T09:45:12Z")),
        ("updated_at", json!("2026-12-30T24:45:12Z")),
        ("updated_at", json!("2026-12-30T09:60:12Z")),
        ("updated_at", json!("2026-12-30T09:45:60Z")),
    ] {
        let mut doc = open.clone();
        doc[field] = value;
        invalid.push(doc);
    }
    let fixture = Fixture::new();
    for doc in invalid {
        fixture.replace_json(&doc);
        let edge = Edge::start(Some(&fixture.path())).await;
        let status = edge.status().await.json();
        assert_eq!(status["allowlist_mode"], "allowlist", "{doc}");
        assert_eq!(status["allowlist_user_count"], 0, "{doc}");
        assert!(status["allowlist_revision"].is_null(), "{doc}");
        assert_eq!(status["allowlist_reload_errors"], 1, "{doc}");
        edge.get("/rest/ping?u=alice&f=json").await.denied_rest();
    }
}

#[tokio::test]
async fn reload_rejects_invalid_open_and_keeps_the_last_good_allowlist() {
    let fixture = Fixture::new();
    let mut initial = document(1, "allowlist", &["Alice.0_@-", &"a".repeat(64)]);
    initial["max_seats"] = json!(100_000);
    initial["updated_at"] = json!("2000-02-29T23:59:59Z");
    fixture.replace_json(&initial);
    let edge = Edge::start(Some(&fixture.path())).await;
    assert_eq!(edge.status().await.json()["allowlist_reload_errors"], 0);

    let mut missing = document(2, "open", &[]);
    missing.as_object_mut().unwrap().remove("revision");
    let mut unknown = document(3, "open", &[]);
    unknown["extra"] = json!(true);
    for (doc, errors) in [(missing, 1), (unknown, 2)] {
        fixture.replace_json(&doc);
        let status = edge
            .wait_for("allowlist_reload_errors", json!(errors))
            .await;
        assert_eq!(status["allowlist_mode"], "allowlist");
        assert_eq!(status["allowlist_revision"], 1);
        assert_eq!(status["allowlist_user_count"], 2);
        edge.get("/rest/ping?u=alice.0_%40-").await.admitted();
        edge.get("/rest/ping?u=outsider&f=json").await.denied_rest();
        edge.get("/api/keepalive").await.denied_native();
    }
}

#[tokio::test]
async fn atomic_replacements_update_members_and_keep_last_good_on_failure() {
    let fixture = Fixture::new();
    fixture.publish(11, "allowlist", &["alice"]);
    let edge = Edge::start(Some(&fixture.path())).await;
    edge.get("/rest/ping?u=alice").await.admitted();
    edge.get("/rest/ping?u=bob&f=json").await.denied_rest();
    fixture.publish(12, "allowlist", &["bobby_member"]);
    edge.wait_for("allowlist_revision", json!(12)).await;
    edge.get("/rest/ping?u=alice&f=json").await.denied_rest();
    edge.get("/rest/ping?u=bobby_member").await.admitted();
    fixture.publish(13, "open", &[]);
    edge.wait_for("allowlist_revision", json!(13)).await;
    edge.get("/rest/ping").await.admitted();
    edge.get("/api/keepalive").await.admitted();
    fixture.publish(14, "allowlist", &["bobby_member"]);
    edge.wait_for("allowlist_revision", json!(14)).await;
    edge.get("/api/keepalive").await.denied_native();
    fixture.publish(15, "unknown", &[]);
    edge.wait_for("allowlist_reload_errors", json!(1)).await;
    fixture.replace(b"{");
    edge.wait_for("allowlist_reload_errors", json!(2)).await;
    time::sleep(Duration::from_millis(1100)).await;
    let status = edge.status().await;
    assert!(!status.body.contains("bobby_member"));
    assert!(!status.body.contains("alice"));
    let status = status.json();
    assert_eq!(status["allowlist_enabled"], true);
    assert_eq!(status["allowlist_mode"], "allowlist");
    assert_eq!(status["allowlist_user_count"], 1);
    assert_eq!(status["allowlist_revision"], 14);
    assert_eq!(status["allowlist_reload_errors"], 2);
    edge.get("/rest/ping?u=bobby_member").await.admitted();
    edge.get("/rest/ping?u=alice&f=json").await.denied_rest();
}

#[tokio::test]
async fn subsonic_denies_with_correct_formats_and_keeps_form_bytes() {
    let fixture = Fixture::new();
    fixture.publish(1, "allowlist", &["Alice"]);
    let edge = Edge::start(Some(&fixture.path())).await;
    edge.get("/rest/search3.view?u=%20aLiCe%20&f=json")
        .await
        .admitted();
    edge.get("/rest/ping.view?f=json&p=secret&t=secret&s=secret")
        .await
        .denied_rest();
    edge.get("/rest/download.view?u=outsider&f=json")
        .await
        .denied_rest();
    let xml = edge.get("/rest/ping?u=outsider").await;
    assert_eq!(xml.status, StatusCode::OK);
    assert!(!xml.upstream);
    assert_eq!(xml.content_type.as_deref(), Some("application/xml"));
    assert!(xml
        .body
        .starts_with(r#"<?xml version="1.0" encoding="UTF-8"?>"#));
    assert!(xml.body.contains(r#"<error code="50""#));
    assert!(xml.body.contains("?a=1&amp;b=2"));
    let jsonp = edge
        .get("/rest/ping?f=jsonp&callback=client.onError&t=secret")
        .await;
    assert_eq!(jsonp.status, StatusCode::OK);
    assert!(!jsonp.upstream);
    assert_eq!(
        jsonp.content_type.as_deref(),
        Some("application/javascript")
    );
    assert!(!jsonp.body.contains("secret"));
    let envelope = jsonp
        .body
        .strip_prefix("client.onError(")
        .unwrap()
        .strip_suffix(')')
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(envelope).unwrap()["subsonic-response"]["error"]["code"],
        50
    );
    edge.get("/rest/ping?f=jsonp&callback=bad%29%3Balert%281%29")
        .await
        .denied_rest();
    let form = [(
        "content-type",
        "application/x-www-form-urlencoded; charset=UTF-8",
    )];
    let original = "f=json&u=ALIce&p=%2Bsecret";
    let allowed = edge
        .send(Method::POST, "/rest/search3", &form, original)
        .await;
    allowed.admitted();
    assert_eq!(allowed.body, original);
    edge.send(
        Method::POST,
        "/rest/ping",
        &form,
        "u=outsider&f=json&p=secret",
    )
    .await
    .denied_rest();
    edge.send(
        Method::POST,
        "/rest/ping?u=alice&f=json",
        &form,
        "u=outsider",
    )
    .await
    .denied_rest();
    edge.get("/rest/ping?u=alice&u=outsider&f=json")
        .await
        .denied_rest();
    edge.get("/rest/ping?u=alice&apiKey=secret&f=json")
        .await
        .denied_rest();
}

#[tokio::test]
async fn native_login_uses_only_username_and_keeps_original_json() {
    let fixture = Fixture::new();
    fixture.publish(1, "allowlist", &["alice"]);
    let edge = Edge::start(Some(&fixture.path())).await;
    let headers = [("content-type", "application/json")];
    let original = r#" { "username" : " aLiCe ", "password" : "do not echo" } "#;
    let login = edge
        .send(Method::POST, "/auth/login", &headers, original)
        .await;
    login.admitted();
    assert_eq!(login.body, original);
    edge.send(
        Method::POST,
        "/auth/login",
        &headers,
        r#"{"user\u006eame":"alice","password":"secret"}"#,
    )
    .await
    .admitted();
    for body in [
        r#"{"username":"outsider","password":"secret"}"#,
        r#"{"password":"secret"}"#,
        r#"{"username":"alice","username":"outsider"}"#,
        r#"{"username":"alice","password":"secret""#,
    ] {
        edge.send(Method::POST, "/auth/login", &headers, body)
            .await
            .denied_native();
    }
}

#[tokio::test]
async fn native_api_checks_jwt_claims_padding_and_conflicting_credentials() {
    const SUB: &str = "Bearer e30.eyJzdWIiOiJBTGlDRSJ9.c2ln";
    const U_PADDED: &str = "Bearer e30.eyJ1IjoiQWxpY2UifQ==.c2ln";
    const UNKNOWN: &str = "Bearer e30.eyJzdWIiOiJib2IifQ.c2ln";
    let fixture = Fixture::new();
    fixture.publish(1, "allowlist", &["alice"]);
    let edge = Edge::start(Some(&fixture.path())).await;
    edge.send(Method::GET, "/api/song", &[("X-ND-Authorization", SUB)], "")
        .await
        .admitted();
    edge.send(
        Method::GET,
        "/api/keepalive",
        &[("Authorization", U_PADDED)],
        "",
    )
    .await
    .admitted();
    edge.get("/api/keepalive").await.denied_native();
    edge.get("/api/any-other-endpoint").await.denied_native();
    edge.send(Method::GET, "/api/song", &[("authorization", UNKNOWN)], "")
        .await
        .denied_native();
    edge.send(
        Method::GET,
        "/api/song",
        &[("x-nd-authorization", UNKNOWN), ("authorization", SUB)],
        "",
    )
    .await
    .denied_native();
    edge.send(
        Method::GET,
        "/api/song",
        &[("authorization", "Bearer e30.!!!!.c2ln")],
        "",
    )
    .await
    .denied_native();
    edge.send(
        Method::GET,
        "/api/song",
        &[
            ("authorization", SUB),
            ("cookie", "jwt=e30.eyJzdWIiOiJib2IifQ.c2ln"),
        ],
        "",
    )
    .await
    .denied_native();
    edge.send(
        Method::GET,
        "/api/song",
        &[
            ("authorization", SUB),
            ("cookie", "jwt =e30.eyJzdWIiOiJib2IifQ.c2ln"),
        ],
        "",
    )
    .await
    .denied_native();
    edge.send(
        Method::GET,
        "/api/song",
        &[
            ("x-nd-authorization", SUB),
            ("connection", "x-nd-authorization"),
        ],
        "",
    )
    .await
    .denied_native();
}

#[tokio::test]
async fn public_shell_and_probes_survive_without_opening_protected_routes() {
    let fixture = Fixture::new();
    let edge = Edge::start(Some(&fixture.path())).await;
    for path in [
        "/",
        "/app/",
        "/app/assets/index.js",
        "/favicon.ico",
        "/manifest.webmanifest",
    ] {
        edge.get(path).await.admitted();
    }
    assert_eq!(edge.get("/healthz").await.status, StatusCode::OK);
    assert_eq!(
        edge.get("/readyz").await.status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(edge.get("/metrics").await.status, StatusCode::OK);
    assert_eq!(edge.status().await.json()["allowlist_enabled"], true);
    for path in [
        "/%61pi/song",
        "/app/../api/song",
        "/%61pi/%ff",
        "/api%2fkeepalive",
    ] {
        edge.get(path).await.denied_native();
    }
    edge.get("/%72est%2fping?f=json").await.denied_rest();
}
