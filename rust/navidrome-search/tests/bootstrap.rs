use axum::{
    body::{Body, Bytes},
    extract::Request,
    response::{IntoResponse, Response},
};
use hyper::{body::Frame, service::service_fn};
use hyper_util::rt::TokioIo;
use rusqlite::Connection;
use serde_json::{json, Value};
use std::{
    convert::Infallible,
    fs,
    net::SocketAddr,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

struct Temp(PathBuf);
impl Temp {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!("sonara-{label}-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Edge(Child, SocketAddr);
impl Drop for Edge {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
impl Edge {
    async fn launch(root: &Temp, url: &str, db: bool, trust: bool) -> Self {
        let addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_navidrome-search"));
        cmd.env_clear()
            .env("LISTEN_ADDR", addr.to_string())
            .env("SONARA_URL", url)
            .env("SONARA_SYNC_USER", "reader")
            .env("NAVIDROME_PASSWORD", "secret-value")
            .env("SEARCH_POLL_SECONDS", "1")
            .env("SHUTDOWN_TIMEOUT_MS", "400")
            .env(
                "SEARCH_STATE_DIR",
                root.0.join(if trust || db { "state" } else { "bad" }),
            )
            .stderr(Stdio::piped());
        if db {
            cmd.env("NAVIDROME_DB_PATH", root.0.join("music.db"));
        }
        if trust {
            cmd.env("NAVIDROME_CA_CERT_PATH", root.0.join("ca.pem"));
        }
        let mut edge = Self(cmd.spawn().unwrap(), addr);
        timeout(Duration::from_secs(5), async {
            while TcpStream::connect(addr).await.is_err() {
                assert!(edge.0.try_wait().unwrap().is_none());
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        edge
    }
    async fn request(&self, path: &str) -> TcpStream {
        let mut stream = TcpStream::connect(self.1).await.unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        stream
    }
    async fn get(&self, path: &str) -> String {
        let mut result = String::new();
        timeout(
            Duration::from_secs(3),
            self.request(path).await.read_to_string(&mut result),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!result.contains("secret-value"));
        result
    }
    async fn status(&self) -> Value {
        let text = self.get("/statusz").await;
        serde_json::from_str(text.split_once("\r\n\r\n").unwrap().1).unwrap()
    }
    async fn wait(&self, field: &str, expected: Value) {
        for _attempt in 0..240 {
            let state = self.status().await;
            if state[field] == expected {
                return;
            }
            sleep(Duration::from_millis(75)).await;
        }
        panic!("unexpected status {}", self.status().await)
    }
    async fn shutdown(mut self) {
        use std::io::Read;
        assert!(Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status()
            .unwrap()
            .success());
        timeout(Duration::from_secs(3), async {
            loop {
                if let Some(status) = self.0.try_wait().unwrap() {
                    assert!(status.success());
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(TcpStream::connect(self.1).await.is_err());
        let mut log = String::new();
        self.0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut log)
            .unwrap();
        assert!(log.contains("source=") && !log.contains("secret-value"));
    }
}
#[derive(Default)]
struct Origin {
    added: AtomicBool,
    full_requests: AtomicUsize,
    malformed: AtomicBool,
}
impl Origin {
    async fn respond(self: Arc<Self>, request: Request) -> Response {
        let query = request.uri().query().unwrap_or_default();
        let first =
            json!({"id":"first","title":"Aurora","libraryId":1,"updatedAt":"2026-12-27T10:00:00Z"});
        let added = json!({"id":"second","title":"Nimbus","libraryId":1,"updatedAt":"2026-12-27T10:00:01Z"});
        let value = match request.uri().path() {
            "/auth/login" => json!({"token":"secret-value","instanceUuid":"fixture"}),
            "/rest/getMusicFolders.view" => {
                json!({"subsonic-response":{"status":"ok","musicFolders":{"musicFolder":[{"id":1}]}}})
            }
            "/api/song" if query.contains("id=second") => {
                json!([{"id":"second","title":"Nimbus","musicFolderId":1}])
            }
            "/api/song" if query.contains("id=first") => {
                json!([{"id":"first","title":"Aurora","musicFolderId":1}])
            }
            "/api/song" | "/api/album" | "/api/artist"
                if query.contains("_sort=updated_at&_order=DESC")
                    || query.contains("_sort=created_at&_order=ASC") =>
            {
                assert_eq!(
                    request.headers()["x-nd-authorization"],
                    "Bearer secret-value"
                );
                if request.uri().path() == "/api/song" && query.contains("_sort=created_at") {
                    if self.malformed.load(Ordering::Acquire) {
                        return ([("x-total-count", "1")], r#"[{"id":"secret-value"}]"#)
                            .into_response();
                    }
                    match self.full_requests.fetch_add(1, Ordering::AcqRel) {
                        0 => {
                            return (
                                axum::http::StatusCode::TOO_MANY_REQUESTS,
                                [("retry-after", "1")],
                            )
                                .into_response()
                        }
                        1 => return axum::http::StatusCode::UNAUTHORIZED.into_response(),
                        _ => (),
                    }
                }
                let rows = if request.uri().path() != "/api/song" {
                    vec![]
                } else if self.added.load(Ordering::Acquire) {
                    vec![added, first]
                } else {
                    vec![first]
                };
                return (
                    [("x-total-count", rows.len().to_string())],
                    json!(rows).to_string(),
                )
                    .into_response();
            }
            "/stream" => {
                let mut first = true;
                let stream = http_body_util::StreamBody::new(futures_util::stream::poll_fn(
                    move |_context| {
                        if first {
                            first = false;
                            return std::task::Poll::Ready(Some(Ok::<_, Infallible>(Frame::data(
                                Bytes::from_static(b"first"),
                            ))));
                        }
                        std::task::Poll::Pending
                    },
                ));
                return Response::new(Body::new(stream));
            }
            _ => return "passthrough".into_response(),
        };
        value.to_string().into_response()
    }
}
async fn origin(root: &Temp, tls: bool) -> (String, Arc<Origin>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(Origin::default());
    let server = state.clone();
    let acceptor = if tls {
        use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let signer = KeyPair::generate().unwrap();
        let ca = params.self_signed(&signer).unwrap();
        fs::write(root.0.join("ca.pem"), ca.pem()).unwrap();
        let key = KeyPair::generate().unwrap();
        let leaf = CertificateParams::new(vec!["127.0.0.1".into()])
            .unwrap()
            .signed_by(&key, &ca, &signer)
            .unwrap();
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let config = rustls::ServerConfig::builder_with_provider(provider.into())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![leaf.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )
            .unwrap();
        Some(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
    } else {
        None
    };
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            let server = server.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let server = server.clone();
                    async move { Ok::<_, Infallible>(server.respond(request.map(Body::new)).await) }
                });
                let builder = hyper::server::conn::http1::Builder::new();
                if let Some(acceptor) = acceptor {
                    if let Ok(stream) = acceptor.accept(stream).await {
                        let _ = builder
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    }
                } else {
                    let _ = builder
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                }
            });
        }
    });
    (
        format!("{}://{addr}", if tls { "https" } else { "http" }),
        state,
        task,
    )
}
#[tokio::test]
async fn sanitized_scan_error() {
    let root = Temp::new("diagnostic");
    let (url, state, server) = origin(&root, false).await;
    state.malformed.store(true, Ordering::Release);
    let edge = Edge::launch(&root, &url, false, false).await;
    edge.wait("last_error_stage", json!("page")).await;
    let status = edge.status().await;
    assert_eq!(status["last_error_kind"], "invalid");
    assert_eq!(status["last_error_pass"], 1);
    assert_eq!(status["last_error_entity"], "song");
    assert_eq!(status["last_error_offset"], 0);
    assert_eq!(status["last_error_status"], 200);
    assert_eq!(status["last_error_total"], 1);
    assert_eq!(status["ready"], false);
    edge.shutdown().await;
    server.abort();
}
#[tokio::test]
async fn tls_api_bootstrap_and_stream() {
    let root = Temp::new("tls");
    let (url, state, server) = origin(&root, true).await;
    let bad = Edge::launch(&root, &url, false, false).await;
    assert!(bad.get("/proxy").await.starts_with("HTTP/1.1 502"));
    bad.shutdown().await;
    let started = std::time::Instant::now();
    let edge = Edge::launch(&root, &url, false, true).await;
    assert!(edge.get("/readyz").await.contains("503"));
    assert_eq!(edge.status().await["source_mode"], "api");
    assert!(edge.get("/proxy").await.contains("passthrough"));
    assert!(edge
        .get("/statusz HTTP/1.1\r\nX-Forwarded-For: remote\r\nX-Probe:")
        .await
        .contains("404"));
    let mut write = TcpStream::connect(edge.1).await.unwrap();
    write.write_all(b"POST /statusz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 0\r\n\r\n").await.unwrap();
    let mut response = String::new();
    write.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 404"));
    edge.wait("ready", json!(true)).await;
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert_eq!(state.full_requests.load(Ordering::Acquire), 4);
    assert!(edge.get("/readyz").await.contains("200"));
    assert!(edge.get("/api/song?q=Aurora").await.contains("Aurora"));
    state.added.store(true, Ordering::Release);
    edge.wait("seq", json!(1)).await;
    let response = edge.get("/api/song?q=Nimbus").await;
    assert!(response.contains("Nimbus"), "{response}");
    let mut stream = edge.request("/stream").await;
    let mut received = vec![];
    timeout(Duration::from_secs(2), async {
        while !received.ends_with(b"first") {
            received.push(stream.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
    edge.shutdown().await;
    stream.read_to_end(&mut received).await.unwrap();
    server.abort();
}
#[tokio::test]
async fn wal_precedes_api_and_publishes_delta() {
    let root = Temp::new("wal");
    let (url, _, server) = origin(&root, false).await;
    let db = Connection::open(root.0.join("music.db")).unwrap();
    db.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE property(key,value); INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1'); CREATE TABLE library(id INTEGER PRIMARY KEY);INSERT INTO library VALUES(1);CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at);CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at);CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at);CREATE INDEX songs ON media_file(updated_at,id);CREATE INDEX artists ON artist(updated_at,id);CREATE INDEX albums ON album(updated_at,id);INSERT INTO media_file VALUES('first','Aurora',1,'2026-12-27T10:00:00Z');").unwrap();
    let edge = Edge::launch(&root, &url, true, false).await;
    edge.wait("ready", json!(true)).await;
    let status = edge.status().await;
    assert_eq!(status["source_mode"], "db");
    assert!(edge.get("/api/song?q=Aurora").await.contains("Aurora"));
    db.execute_batch("INSERT INTO media_file VALUES('second','Nimbus',1,'2026-12-27T10:00:01Z');")
        .unwrap();
    edge.wait("seq", json!(1)).await;
    assert_eq!(edge.status().await["generation"], status["generation"]);
    let response = edge.get("/api/song?q=Nimbus").await;
    assert!(response.contains("Nimbus"), "{response}");
    edge.shutdown().await;
    let edge = Edge::launch(&root, &url, true, false).await;
    edge.wait("ready", json!(true)).await;
    assert_eq!(edge.status().await["seq"], 1);
    db.execute_batch("INSERT INTO media_file VALUES('third','Title token:secret-value',1,'2026-12-27T10:00:03Z');").unwrap();
    timeout(Duration::from_secs(8), async {
        loop {
            let current = edge.status().await;
            if current["ready"] == true && current["generation"] != status["generation"] {
                assert_eq!(current["seq"], 1);
                assert_eq!(current["logical_revision"], 0);
                break;
            }
            sleep(Duration::from_millis(80)).await;
        }
    })
    .await
    .unwrap();
    assert!(edge.get("/api/song?q=Nimbus").await.contains("Nimbus"));
    edge.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn wal_shutdown_during_large_bootstrap_recovers_on_restart() {
    let root = Temp::new("wal-shutdown");
    let db = Connection::open(root.0.join("music.db")).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE property(key,value);
         INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1');
         CREATE TABLE library(id INTEGER PRIMARY KEY);
         INSERT INTO library VALUES(1);
         CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at);
         CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at);
         CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at);
         WITH RECURSIVE songs(number) AS (
             VALUES(1) UNION ALL SELECT number+1 FROM songs WHERE number<10001
         ) INSERT INTO media_file
           SELECT 'song'||number,'Aurora '||number,1,'2026-12-27T10:00:00Z' FROM songs;",
    )
    .unwrap();
    let url = "http://127.0.0.1:4533";
    let mut edge = Edge::launch(&root, url, true, false).await;
    let writing = root.0.join("state/.writing");
    let start = std::time::Instant::now();
    while !writing.metadata().is_ok_and(|file| file.len() > 1 << 20) {
        assert!(edge.0.try_wait().unwrap().is_none());
        assert!(start.elapsed() < Duration::from_secs(90));
        std::thread::sleep(Duration::from_micros(100));
    }
    let stop = std::time::Instant::now();
    timeout(Duration::from_secs(2), edge.shutdown())
        .await
        .unwrap();
    let elapsed = stop.elapsed();
    eprintln!("WAL 10001 shutdown elapsed {elapsed:?}");
    assert!(elapsed < Duration::from_secs(2));

    let edge = Edge::launch(&root, url, true, false).await;
    timeout(Duration::from_secs(120), async {
        while !edge.get("/readyz").await.starts_with("HTTP/1.1 200 ") {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    edge.wait("last_publish", json!("ok")).await;
    edge.shutdown().await;
}

#[tokio::test]
async fn wal_sigterm_during_published_generation_recovery() {
    let root = Temp::new("wal-recovery-stop");
    let (url, _, server) = origin(&root, false).await;
    let db = Connection::open(root.0.join("music.db")).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE property(key,value);
         INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1');
         CREATE TABLE library(id INTEGER PRIMARY KEY);
         INSERT INTO library VALUES(1);
         CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at);
         CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at);
         CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at);
         WITH RECURSIVE songs(number) AS (
             VALUES(1) UNION ALL SELECT number+1 FROM songs WHERE number<10000
         ) INSERT INTO media_file
           SELECT 'song'||number,'Background '||number,1,'2026-12-27T10:00:00Z' FROM songs;
         INSERT INTO media_file VALUES('first','Aurora',1,'2026-12-27T10:00:00Z');",
    )
    .unwrap();
    let source = || ["music.db", "music.db-wal"].map(|name| fs::read(root.0.join(name)).unwrap());
    let before = source();
    let edge = Edge::launch(&root, &url, true, false).await;
    timeout(Duration::from_secs(120), async {
        while !edge.get("/readyz").await.starts_with("HTTP/1.1 200 ") {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    let generation = edge.status().await["generation"].clone();
    assert!(generation.is_string());
    edge.shutdown().await;

    let edge = Edge::launch(&root, &url, true, false).await;
    sleep(Duration::from_millis(180)).await;
    let stop = std::time::Instant::now();
    timeout(Duration::from_secs(2), edge.shutdown())
        .await
        .unwrap();
    let elapsed = stop.elapsed();
    eprintln!("Published WAL recovery SIGTERM at 180ms elapsed {elapsed:?}");
    assert!(elapsed < Duration::from_secs(2));

    let edge = Edge::launch(&root, &url, true, false).await;
    let mut response = String::new();
    timeout(
        Duration::from_secs(120),
        edge.request("/readyz").await.read_to_string(&mut response),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    let status = edge.status().await;
    assert_eq!(status["generation"], generation);
    assert_eq!(status["last_publish"], "recovered");
    let search = edge.get("/api/song?q=Aurora").await;
    assert!(
        search.starts_with("HTTP/1.1 200 ") && search.contains("Aurora"),
        "{search}"
    );
    edge.shutdown().await;
    assert!(source() == before);
    server.abort();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn sigterm_during_large_work_kb_load() {
    let root = Temp::new("work-kb-stop");
    let (url, _, server) = origin(&root, false).await;
    let first = Edge::launch(&root, &url, false, false).await;
    first.wait("ready", json!(true)).await;
    first.shutdown().await;

    let version = "a".repeat(64);
    let versions: [String; 3] = serde_json::from_str(include_str!(
        "../../search-runtime/src/knowledge/aliases/versions.json"
    ))
    .unwrap();
    let path = root.0.join("work_kb.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE meta(key PRIMARY KEY,value);
         CREATE TABLE alias(form,norm,kind,entity_id,priority,locale,raw,ambiguous);
         CREATE TABLE work(wid TEXT PRIMARY KEY,title,parent_wid);
         WITH RECURSIVE works(number) AS (
             VALUES(1) UNION ALL SELECT number+1 FROM works WHERE number<200000
         ) INSERT INTO work SELECT 'work'||number,'Aurora Symphony '||number,NULL FROM works;",
    )
    .unwrap();
    db.execute(
        "INSERT INTO meta VALUES('kb_version',?1),('schema',?2),('rules_version',?3),('norm_version',?4)",
        [&version, &versions[0], &versions[1], &versions[2]],
    )
    .unwrap();
    drop(db);
    let sha = search_runtime::journal::hash(&fs::read(&path).unwrap());
    let snapshot = root.0.join(&sha);
    fs::create_dir(&snapshot).unwrap();
    let database = snapshot.join("work_kb.db");
    fs::rename(path, &database).unwrap();
    fs::write(
        root.0.join("CURRENT"),
        json!({"sha256":sha,"kb_version":version}).to_string(),
    )
    .unwrap();

    let addr = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_navidrome-search"))
        .env_clear()
        .env("LISTEN_ADDR", addr.to_string())
        .env("SONARA_URL", url)
        .env("SONARA_SYNC_USER", "reader")
        .env("NAVIDROME_PASSWORD", "secret-value")
        .env("SEARCH_STATE_DIR", root.0.join("bad"))
        .env("WORK_KB_SNAPSHOT_DIR", &root.0)
        .env("SHUTDOWN_TIMEOUT_MS", "400")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut edge = Edge(child, addr);
    let descriptors = format!("/proc/{}/fd", edge.0.id());
    timeout(Duration::from_secs(15), async {
        loop {
            assert!(edge.0.try_wait().unwrap().is_none());
            let handles = fs::read_dir(&descriptors)
                .unwrap()
                .flatten()
                .filter_map(|entry| fs::read_link(entry.path()).ok())
                .filter(|target| target == &database)
                .count();
            if handles >= 2 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    TcpStream::connect(addr).await.unwrap();
    let start = std::time::Instant::now();
    timeout(Duration::from_secs(2), edge.shutdown())
        .await
        .unwrap();
    let elapsed = start.elapsed();
    eprintln!("Work-KB 200000 SIGTERM and port closure elapsed {elapsed:?}");
    assert!(elapsed < Duration::from_secs(2));
    server.abort();
}

#[derive(Default)]
struct M6Origin {
    missing_case: AtomicUsize,
    calls: AtomicUsize,
    delay: AtomicBool,
    poll: tokio::sync::Notify,
    revoke: tokio::sync::Notify,
    anomaly: AtomicBool,
}

impl M6Origin {
    async fn serve(&self, request: Request) -> Response {
        let path = request.uri().path();
        let query = request.uri().query().unwrap_or_default();
        let song = json!({"id":"live","title":"Aurora","libraryId":1});
        let album = json!({"id":"record","name":"Solstice","libraryId":1});
        let artist = json!({"id":"singer","name":"Sapphire","libraryId":1});
        let result = match path {
            "/auth/login" => json!({"token":"fixture"}),
            "/rest/getMusicFolders.view" => {
                json!({"subsonic-response":{"status":"ok","serverVersion":"fixture","musicFolders":{"musicFolder":[{"id":1}]}}})
            }
            "/rest/getSong.view" => {
                json!({"subsonic-response":{"status":"ok","serverVersion":"fixture","song":song}})
            }
            "/api/song" | "/api/album" | "/api/artist"
                if query.contains("_sort=created_at") || query.contains("_sort=updated_at") =>
            {
                if query.contains("_sort=updated_at") && path == "/api/song" {
                    self.poll.notify_one();
                    self.revoke.notified().await;
                    return axum::http::StatusCode::FORBIDDEN.into_response();
                }
                let mut rows = match path {
                    "/api/song" => {
                        let mut rows = vec![
                            song,
                            json!({"id":"a","title":"Example secret:abcdef"}),
                            json!({"id":"b","title":"Example secret:ghijkl"}),
                        ];
                        rows[0]["artistId"] = json!("hidden");
                        for i in 0..5 {
                            rows.push(json!({"id":format!("native{i}"),"title":"\u{92}Hidden"}))
                        }
                        rows
                    }
                    "/api/album" => vec![album],
                    _ => vec![artist, json!({"id":"hidden","name":" "})],
                };
                match (path, self.missing_case.load(Ordering::Acquire)) {
                    ("/api/artist", 1) => {
                        rows[0] = json!({"id":"unbound","name":" ","missing":true})
                    }
                    ("/api/artist", 2) => rows[1]["missing"] = json!(true),
                    ("/api/song", 3) => {
                        rows.push(json!({"id":"gone","title":"Aurora Retired","missing":true}))
                    }
                    _ => {}
                }
                if path == "/api/artist" && self.anomaly.load(Ordering::Acquire) {
                    rows[0]["name"] = json!(" ")
                }
                for v in &mut rows {
                    v["libraryId"] = json!(1);
                    v["updatedAt"] = json!("2026-12-27T10:00:00Z");
                }
                return (
                    [("x-total-count", rows.len().to_string())],
                    json!(rows).to_string(),
                )
                    .into_response();
            }
            "/api/song" | "/api/album" | "/api/artist" if query.contains("id=") => {
                if self.calls.fetch_add(1, Ordering::SeqCst) % 2 == 1
                    && self.delay.load(Ordering::Acquire)
                {
                    if self.calls.load(Ordering::SeqCst) == 4 {
                        self.revoke.notify_one()
                    }
                    sleep(Duration::from_millis(120)).await;
                }
                match path {
                    "/api/song" => json!([song]),
                    "/api/album" => json!([album]),
                    _ => json!([artist]),
                }
            }
            _ => return axum::http::StatusCode::BAD_GATEWAY.into_response(),
        };
        result.to_string().into_response()
    }
}
enum Scenario {
    Missing(usize),
    Blank,
    Revocation,
    Latency,
}
async fn m6_edge(
    root: &Temp,
    scenario: Scenario,
) -> (Edge, Arc<M6Origin>, tokio::task::JoinHandle<()>) {
    use search_runtime::journal::hash;
    let sock = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", sock.local_addr().unwrap());
    let source = hash(format!("{url}\nreader").as_bytes());
    let entry = |k: &str, id: &str, name: &str| {
        let key = format!("{source}|1|{k}|{id}");
        json!({"id_digest":hash(key.as_bytes()),"full_digest":hash(format!("{key}|{name}").as_bytes())})
    };
    let binding = json!({"decision":"A_modified_offline_only","source_key":source,"library_id":1,
 "songs":[entry("song","a","Example secret:abcdef"),entry("song","b","Example secret:ghijkl")],
 "artists":[entry("artist","hidden"," ")],"expected_physical":{"song":8,"album":1,"artist":2},
 "expected_visible":{"song":1,"album":1,"artist":1}})
    .to_string();
    let binding = if matches!(scenario, Scenario::Missing(3)) {
        let mut data: Value = serde_json::from_str(&binding).unwrap();
        data["expected_physical"]["song"] = json!(9);
        data.to_string()
    } else {
        binding
    };
    let file = root.0.join("binding.json");
    fs::write(&file, &binding).unwrap();
    let origin = Arc::new(M6Origin::default());
    if let Scenario::Missing(case) = scenario {
        origin.missing_case.store(case, Ordering::Release);
    }
    let interval = if matches!(scenario, Scenario::Revocation) {
        "1"
    } else {
        "300"
    };
    origin
        .anomaly
        .store(matches!(scenario, Scenario::Blank), Ordering::Release);
    let service = origin.clone();
    let router = axum::Router::new().fallback(move |req: Request| {
        let service = service.clone();
        async move { service.serve(req).await }
    });
    let task = tokio::spawn(async move { axum::serve(sock, router).await.unwrap() });
    // Exercise every reader fence with the shipping optimization profile.
    let binary = if matches!(scenario, Scenario::Latency) {
        let build = Command::new(env!("CARGO"))
            .args([
                "build",
                "--locked",
                "--release",
                "--bin",
                "navidrome-search",
                "--message-format=json-render-diagnostics",
            ])
            .stderr(Stdio::inherit())
            .output()
            .unwrap();
        assert!(build.status.success());
        build
            .stdout
            .split(|b| *b == b'\n')
            .filter_map(|line| serde_json::from_slice::<Value>(line).ok())
            .find_map(|v| v["executable"].as_str().map(str::to_owned))
            .unwrap()
    } else {
        env!("CARGO_BIN_EXE_navidrome-search").into()
    };
    let addr = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let child = Command::new(binary)
        .env_clear()
        .env("LISTEN_ADDR", addr.to_string())
        .env("SONARA_URL", url)
        .env("SONARA_SYNC_USER", "reader")
        .env("NAVIDROME_PASSWORD", "secret-value")
        .env("M3_DEPLOYMENT_PROFILE", "wan")
        .env("M3_LIBRARY_IDS", "1")
        .env("M3_STOCK_VERIFIED_VERSION", "fixture")
        .env("SEARCH_FULL_PAGE_INTERVAL_MS", "2")
        .env("M6_QUARANTINE_BINDING", file)
        .env("M6_QUARANTINE_SHA256", hash(binding.as_bytes()))
        .env("SEARCH_POLL_SECONDS", interval)
        .env("SEARCH_STATE_DIR", root.0.join("state"))
        .env("SHUTDOWN_TIMEOUT_MS", "400")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut edge = Edge(child, addr);
    timeout(Duration::from_secs(5), async {
        while TcpStream::connect(addr).await.is_err() {
            assert!(edge.0.try_wait().unwrap().is_none());
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    (edge, origin, task)
}
#[tokio::test]
async fn m6_unknown_blank_rejected_and_sanitized() {
    let root = Temp::new("m6blank");
    let (edge, _, task) = m6_edge(&root, Scenario::Blank).await;
    edge.wait("last_poll", json!("failed")).await;
    let status = edge.status().await;
    assert_eq!(status["ready"], false);
    assert_eq!(status["last_error_subcode"], "member.blank", "{status}");
    assert_eq!(status["last_error_conversion_pass"], 1);
    assert_eq!(status["last_error_entity"], "artist");
    for s in ["singer", "hidden", "Example", "secret", "abcdef"] {
        assert!(!status.to_string().contains(s))
    }
    edge.shutdown().await;
    task.abort();
}
#[tokio::test]
async fn m6_delayed_second_get_and_concurrent_revocation() {
    let root = Temp::new("m6delay");
    let (edge, origin, task) = m6_edge(&root, Scenario::Revocation).await;
    edge.wait("ready", json!(true)).await;
    origin.delay.store(true, Ordering::Release);
    let start = std::time::Instant::now();
    let path = "/api/song?q=Aurora";
    let ok = edge.get(path).await;
    assert!(
        ok.starts_with("HTTP/1.1 200") && ok.contains("Aurora"),
        "{ok}"
    );
    assert!(start.elapsed() >= Duration::from_millis(120));
    timeout(Duration::from_secs(8), origin.poll.notified())
        .await
        .unwrap();
    let denied = edge.get(path).await;
    assert!(
        denied.starts_with("HTTP/1.1 503") && !denied.contains("Aurora"),
        "{denied}"
    );
    assert_eq!(origin.calls.load(Ordering::SeqCst), 4);
    edge.shutdown().await;
    task.abort();
}
#[tokio::test]
async fn m6_loopback_native_and_stock_with_readiness() {
    let root = Temp::new("m6latency");
    let (edge, origin, task) = m6_edge(&root, Scenario::Latency).await;
    edge.wait("ready", json!(true)).await;
    for (path, expected) in [
        ("/api/song?q=Aurora", "Aurora"),
        ("/api/album?q=Solstice", "Solstice"),
        ("/api/artist?q=Sapphire", "Sapphire"),
        (
            "/rest/search3.view?query=Aurora&songCount=1&f=json",
            "Aurora",
        ),
        (
            "/rest/search3.view?query=Aurora&songCount=1&f=xml",
            "Aurora",
        ),
    ] {
        let mut samples = vec![];
        for _ in 0..40 {
            let (elapsed, ready) = tokio::join!(
                async {
                    let start = std::time::Instant::now();
                    let reply = edge.get(path).await;
                    assert!(
                        reply.starts_with("HTTP/1.1 200") && reply.contains(expected),
                        "{path} {reply}"
                    );
                    start.elapsed()
                },
                edge.get("/readyz")
            );
            assert!(ready.starts_with("HTTP/1.1 200"));
            samples.push(elapsed);
        }
        samples.sort();
        eprintln!("min {:?} median {:?}", samples[0], samples[20]);
        eprintln!("{path} p95 {:?}", samples[37]);
        assert!(samples[37] < Duration::from_millis(45));
    }
    assert_eq!(origin.calls.load(Ordering::SeqCst), 240);
    edge.shutdown().await;
    task.abort();
}

#[tokio::test]
async fn m6_missing_unbound_blank_and_manual_artist_fail_closed() {
    for (case, code) in [(1, "member.blank"), (2, "binding.missing")] {
        let root = Temp::new("missing-artist");
        let (edge, _, task) = m6_edge(&root, Scenario::Missing(case)).await;
        edge.wait("last_poll", json!("failed")).await;
        let status = edge.status().await;
        assert_eq!(status["ready"], false);
        assert_eq!(status["last_error_subcode"], code, "{status}");
        assert!(!status.to_string().contains("unbound"));
        edge.shutdown().await;
        task.abort();
    }
}

#[tokio::test]
async fn m6_missing_valid_song_is_filtered_on_publish() {
    let root = Temp::new("missing-song");
    let (edge, _, task) = m6_edge(&root, Scenario::Missing(3)).await;
    edge.wait("ready", json!(true)).await;
    let response = edge.get("/api/song?q=Aurora").await;
    assert!(
        response.starts_with("HTTP/1.1 200")
            && response.contains("Aurora")
            && !response.contains("Retired"),
        "{response}"
    );
    edge.shutdown().await;
    task.abort();
}

fn restart_kb(root: &Temp) {
    let docs=["pin-zero","pin-absent","album-null-rid","album-empty-rid","s00"].map(|id|json!({"key":{"kind":"song","id":id},"name":id,"instance":id,"library":"1","version":"unknown","aliases":[],"genres":[],"edges":[],"year":null,"duration_ms":null,"isrc":null,"mbid":null}));
    let docs = docs
        .map(|v| serde_json::from_value::<search_runtime::search_sidecar::wire::Doc>(v).unwrap());
    let mut oracle = Command::new("python3")
        .args(["-B", "tests/disk/sealed.py"])
        .arg(&root.0)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    serde_json::to_writer(oracle.stdin.take().unwrap(), &docs).unwrap();
    assert!(oracle.wait().unwrap().success());
    let key=search_runtime::projection_key("fixture",&serde_json::from_value(json!({"key":{"kind":"song","id":"live"},"name":"Aurora","instance":"live","library":"1","version":"unknown","aliases":[],"genres":[],"edges":[]})).unwrap(),&"a".repeat(64)).unwrap();
    let file = root.0.join("bindings.db");
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    let db = Connection::open(&file).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE binding SET song='live',projection=? WHERE song='s00'",
            [key.projection]
        )
        .unwrap(),
        1
    );
    drop(db);
    fs::set_permissions(&file, fs::Permissions::from_mode(0o444)).unwrap();
}
fn restart_files(root: &std::path::Path) -> Vec<PathBuf> {
    let mut files = vec![];
    for entry in root.read_dir().unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(restart_files(&path))
        } else {
            files.push(path)
        }
    }
    files.sort();
    files
}
#[tokio::test]
async fn m6_sealed_restart_serves_before_increment_and_rejects_tampering() {
    let root = Temp::new("m6-restart");
    restart_kb(&root);
    use search_runtime::journal::hash;
    let sock = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", sock.local_addr().unwrap());
    let source = hash(format!("{url}\nreader").as_bytes());
    let entry = |k: &str, id: &str, name: &str| {
        let key = format!("{source}|1|{k}|{id}");
        json!({"id_digest":hash(key.as_bytes()),"full_digest":hash(format!("{key}|{name}").as_bytes())})
    };
    let binding = json!({"decision":"A_modified_offline_only","source_key":source,"library_id":1,
 "songs":[entry("song","a","Example secret:abcdef"),entry("song","b","Example secret:ghijkl")],
 "artists":[entry("artist","hidden"," ")],"expected_physical":{"song":8,"album":1,"artist":2},
 "expected_visible":{"song":1,"album":1,"artist":1}})
    .to_string();

    let file = root.0.join("binding.json");
    fs::write(&file, &binding).unwrap();
    let origin = Arc::new(M6Origin::default());
    let full = Arc::new(AtomicUsize::default());
    let counter = full.clone();
    let service = origin.clone();
    let router = axum::Router::new().fallback(move |mut req: Request| {
        if req.uri().query().unwrap_or("").contains("_sort=created_at") {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        let service = service.clone();
        async move {
            if req.uri().query().unwrap_or("").contains("_sort=updated_at") {
                if req.uri().path() == "/api/song" {
                    service.poll.notify_one();
                    if service.anomaly.load(Ordering::Acquire) {
                        service.revoke.notified().await;
                    }
                }
                *req.uri_mut() = req
                    .uri()
                    .to_string()
                    .replace("updated_at", "created_at")
                    .parse()
                    .unwrap();
            }
            service.serve(req).await
        }
    });
    let task = tokio::spawn(async move { axum::serve(sock, router).await.unwrap() });
    let addr = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let launch = || {
        let child = Command::new(env!("CARGO_BIN_EXE_navidrome-search"))
            .env_clear()
            .env("LISTEN_ADDR", addr.to_string())
            .env("SONARA_URL", &url)
            .env("SONARA_SYNC_USER", "reader")
            .env("NAVIDROME_PASSWORD", "secret-value")
            .env("M3_DEPLOYMENT_PROFILE", "wan")
            .env("M3_LIBRARY_IDS", "1")
            .env("M3_STOCK_VERIFIED_VERSION", "fixture")
            .env("SEARCH_FULL_PAGE_INTERVAL_MS", "2")
            .env("M6_QUARANTINE_BINDING", &file)
            .env("M6_QUARANTINE_SHA256", hash(binding.as_bytes()))
            .env("SEARCH_POLL_SECONDS", "1")
            .env("WORK_KB_SNAPSHOT_DIR", &root.0)
            .env("WORK_KB_SOURCE_INSTANCE", "fixture")
            .env("WORK_KB_VERSION", "a".repeat(64))
            .env("WORK_KB_BINDINGS_PATH", root.0.join("bindings.db"))
            .env("SEARCH_STATE_DIR", root.0.join("state"))
            .env("SHUTDOWN_TIMEOUT_MS", "400")
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        Edge(child, addr)
    };
    let mut edge = launch();
    timeout(Duration::from_secs(5), async {
        while TcpStream::connect(addr).await.is_err() {
            assert!(edge.0.try_wait().unwrap().is_none());
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    edge.wait("ready", json!(true)).await;
    timeout(Duration::from_secs(10), origin.poll.notified())
        .await
        .unwrap();
    edge.wait("last_poll", json!("ok")).await;
    let first = edge.status().await;
    assert_eq!(first["scan_mode"], "incremental");
    assert_eq!(first["kb_version"], "a".repeat(64));
    edge.shutdown().await;

    let state = root.0.join("state");
    let files = restart_files(&state);
    let control = || {
        Connection::open_with_flags(state.join("control/journal.db"),rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap().query_row(
            "SELECT count(*) FROM journal WHERE json_type(CAST(body AS TEXT),'$.Prepare') IS NOT NULL",[],|r|r.get::<_,i64>(0)).unwrap()
    };
    let before = control();
    assert_eq!(before, 1);
    let outbox = files
        .iter()
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("outbox-")
        })
        .unwrap();
    let db = Connection::open(outbox).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM scan_progress", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM outbox", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    drop(db);
    let reads = full.load(Ordering::Relaxed);
    origin.anomaly.store(true, Ordering::Release);
    let edge = launch();
    timeout(Duration::from_secs(10), origin.poll.notified())
        .await
        .unwrap();
    let status = edge.status().await;
    assert_eq!(status["last_publish"], "recovered");
    assert_eq!(status["poll_stage"], "scan");
    assert_eq!(status["ready"], true);
    for key in ["generation", "kb_version", "logical_revision", "seq"] {
        assert_eq!(status[key], first[key]);
    }
    assert!(edge.get("/readyz").await.starts_with("HTTP/1.1 200"));
    assert!(edge.get("/api/song?q=Aurora").await.contains("Aurora"));
    assert_eq!(origin.calls.load(Ordering::Acquire), 2);
    assert_eq!(before, control());
    assert_eq!(files, restart_files(&state));
    // Replace the Outbox while the scan is blocked. A storage failure must
    // withdraw the view without starting even one created_at page.
    let saved = root.0.join("saved");
    fs::rename(outbox, &saved).unwrap();
    origin.anomaly.store(false, Ordering::Release);
    origin.revoke.notify_one();
    edge.wait("last_poll", json!("failed")).await;
    let failed = edge.status().await;
    assert_eq!(failed["last_error_kind"], "storage");
    assert_eq!(failed["ready"], false);
    assert_eq!(failed["view_installed"], false);
    assert_eq!(full.load(Ordering::Relaxed), reads);
    edge.shutdown().await;
    fs::rename(saved, outbox).unwrap();

    let active = state.join("index/active.json");
    let manifest: Value = serde_json::from_slice(&fs::read(&active).unwrap()).unwrap();
    let m = &manifest[1];
    let companion = m["gens"][first["generation"].as_str().unwrap()]["parts"][0]["companion"]
        ["name"]
        .as_str()
        .unwrap();
    let find = |name: &str| {
        files
            .iter()
            .find(|p| p.file_name().unwrap() == name)
            .unwrap()
            .clone()
    };
    let shadow = files
        .iter()
        .find(|p| {
            p.parent() == Some(state.as_path())
                && serde_json::from_slice::<search_runtime::sync::Checkpoint>(&fs::read(p).unwrap())
                    .is_ok()
        })
        .unwrap()
        .clone();
    for path in [
        find("0.json"),
        find(companion),
        shadow,
        find("rids.bin"),
        active,
        root.0.join("bindings.db"),
    ] {
        let original = fs::read(&path).unwrap();
        let modified = fs::metadata(&path).unwrap().modified().unwrap();
        let mut bad = original.clone();
        assert!(!bad.is_empty(), "{path:?}");
        bad[0] ^= 1;
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(&path, bad).unwrap();
        fs::File::open(&path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        let mut rejected = launch();
        timeout(Duration::from_secs(5), async {
            loop {
                if let Some(exit) = rejected.0.try_wait().unwrap() {
                    assert!(!exit.success(), "{path:?}");
                    break;
                }
                sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("accepted {path:?}"));
        fs::write(&path, &original).unwrap();
        fs::File::open(&path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
    }
    task.abort();
}

#[tokio::test]
async fn recovered_view_serves_through_inventory_due_song_drift_and_retry() {
    #[derive(Default)]
    struct Library {
        origin: Arc<Origin>,
        passes: AtomicUsize,
        second_page: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }
    let root = Temp::new("inventory-drift");
    let library = Arc::new(Library::default());
    let state = library.clone();
    let sock = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", sock.local_addr().unwrap());
    let router = axum::Router::new().fallback(move |req: Request| {
        let state = state.clone();
        async move {
            let query = req.uri().query().unwrap_or_default();
            if req.uri().path() != "/api/song" || !query.contains("_sort=") {
                return state.origin.clone().respond(req).await;
            }
            let start = if query.contains("_start=500") { 500 } else { 0 };
            let full = query.contains("_sort=created_at&_order=ASC");
            if full && start == 0 {
                state.passes.fetch_add(1, Ordering::SeqCst);
            }
            let pass = state.passes.load(Ordering::SeqCst);
            // Cold restore sees a new missing key in the incremental window.
            // That forces inventory_due without editing the committed files.
            let changed = state.origin.added.load(Ordering::SeqCst);
            let total = if !changed {
                1
            } else if full && pass == 4 && start == 500 {
                state.second_page.notify_one();
                state.release.notified().await;
                502
            } else if pass >= 5 {
                502
            } else {
                501
            };
            let rows: Vec<_> = (start..total.min(start + 500))
                .map(|i| {
                    let (id, title) = if i == 0 {
                        ("first".to_owned(), "Aurora".to_owned())
                    } else {
                        (format!("track{i}"), format!("Track {i}"))
                    };
                    let stamp = if i < 2 {
                        "2026-12-27T10:00:00Z"
                    } else {
                        "2026-12-27T09:54:57Z"
                    };
                    json!({"id":id,"title":title,"libraryId":1,"updatedAt":stamp,"missing":i==1})
                })
                .collect();
            (
                [("x-total-count", total.to_string())],
                Value::Array(rows).to_string(),
            )
                .into_response()
        }
    });
    let server = tokio::spawn(async move { axum::serve(sock, router).await.unwrap() });
    let edge = Edge::launch(&root, &url, false, false).await;
    edge.wait("ready", json!(true)).await;
    let initial = edge.status().await;
    assert!(initial["generation"].is_string());
    edge.shutdown().await;
    library.origin.added.store(true, Ordering::SeqCst);
    let edge = Edge::launch(&root, &url, false, false).await;
    timeout(Duration::from_secs(20), library.second_page.notified())
        .await
        .unwrap();
    for attempt in 0..3 {
        if attempt == 1 {
            library.release.notify_one();
            edge.wait("last_poll", json!("failed")).await;
        }
        let ready = edge.get("/readyz").await;
        assert!(ready.starts_with("HTTP/1.1 200"), "{ready}");
        let reply = edge.get("/api/song?q=Aurora").await;
        assert!(reply.starts_with("HTTP/1.1 200") && reply.contains("Aurora"));
        let status = edge.status().await;
        for key in ["ready", "active_present", "view_installed"] {
            assert_eq!(status[key], true, "{status}");
        }
        for key in ["generation", "logical_revision", "seq"] {
            assert_eq!(status[key], initial[key]);
        }
        assert_eq!(status["last_publish"], "recovered");
        assert_eq!(status["scan_mode"], "full");
        assert_eq!(status["rebuild_reason"], "inventory_due");
        assert_eq!(status["search_counts"]["outer_503_acquire"], 0);
        assert_eq!(status["search_counts"]["native_enhanced"], attempt + 1);
        if attempt > 0 {
            assert_eq!(status["errors"], 1);
            assert_eq!(status["last_error_kind"], "drift");
            assert_eq!(status["last_error_entity"], "song");
            assert_eq!(status["last_error_pass"], 2);
            assert_eq!(status["last_error_offset"], 500);
            assert_eq!(status["last_error_total"], 502);
        }
    }
    edge.wait("last_poll", json!("ok")).await;
    let retried = edge.status().await;
    assert_eq!(retried["ready"], true);
    assert_ne!(retried["generation"], initial["generation"]);
    assert_eq!(retried["publish_expected_docs"], 501);
    assert_eq!(library.passes.load(Ordering::SeqCst), 6);
    edge.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn physical_totals_with_missing_beyond_lookback_preserve_ready_and_detect_changes() {
    #[derive(Default)]
    struct Library {
        full: AtomicUsize,
        polls: AtomicUsize,
        added: AtomicBool,
    }
    let root = Temp::new("missing-tail");
    let library = Arc::new(Library::default());
    let state = library.clone();
    let sock = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", sock.local_addr().unwrap());
    let router = axum::Router::new().fallback(move |req: Request| {
        let state = state.clone();
        async move {
            let query = req.uri().query().unwrap_or_default();
            match req.uri().path() {
                "/auth/login" => json!({"token":"secret-value","instanceUuid":"fixture"})
                    .to_string()
                    .into_response(),
                "/rest/getMusicFolders.view" => {
                    let folders = json!({"musicFolder":[{"id":1}]});
                    json!({"subsonic-response":{"status":"ok","musicFolders":folders}})
                        .to_string()
                        .into_response()
                }
                "/api/album" | "/api/artist" => ([("x-total-count", "0")], "[]").into_response(),
                "/api/song" => {
                    let full = query.contains("_sort=created_at");
                    let start = if query.contains("_start=500") { 500 } else { 0 };
                    if full {
                        state.full.fetch_add(1, Ordering::SeqCst);
                    } else {
                        assert_eq!(start, 0);
                        state.polls.fetch_add(1, Ordering::SeqCst);
                    }
                    let added = state.added.load(Ordering::SeqCst);
                    let total = 501 + usize::from(added);
                    let rows: Vec<_> = (start..total.min(start + 500))
                        .map(|i| {
                            let id = if added && i == 0 {
                                501
                            } else {
                                i - usize::from(added)
                            };
                            let stamp = match id {
                                501 => "2026-12-27T10:00:01Z",
                                0 => "2026-12-27T10:00:00Z",
                                _ => "2026-12-27T09:54:57Z",
                            };
                            json!({
                                "id":format!("track{id:04}"), "title":format!("Aurora {id}"),
                                "libraryId":1, "updatedAt":stamp, "missing":id==500
                            })
                        })
                        .collect();
                    (
                        [("x-total-count", total.to_string())],
                        Value::Array(rows).to_string(),
                    )
                        .into_response()
                }
                _ => axum::http::StatusCode::NOT_FOUND.into_response(),
            }
        }
    });
    let server = tokio::spawn(async move { axum::serve(sock, router).await.unwrap() });
    let edge = Edge::launch(&root, &url, false, false).await;
    edge.wait("ready", json!(true)).await;
    edge.wait("last_poll", json!("ok")).await;
    let initial = edge.status().await;
    assert_eq!(initial["publish_expected_docs"], 500);
    timeout(Duration::from_secs(30), async {
        loop {
            let polls = library.polls.load(Ordering::SeqCst);
            let status = edge.status().await;
            assert_eq!(status["ready"], true, "{status}");
            assert_eq!(status["errors"], 0);
            assert_eq!(status["generation"], initial["generation"]);
            assert_eq!(status["seq"], initial["seq"]);
            assert_eq!(library.full.load(Ordering::SeqCst), 4);
            if polls >= 2 && status["last_poll"] == "ok" {
                assert_eq!(status["scan_mode"], "incremental");
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    library.added.store(true, Ordering::SeqCst);
    edge.wait("seq", json!(1)).await;
    assert_eq!(edge.status().await["generation"], initial["generation"]);
    assert_eq!(library.full.load(Ordering::SeqCst), 4);
    library.added.store(false, Ordering::SeqCst);
    timeout(Duration::from_secs(40), async {
        loop {
            let status = edge.status().await;
            // Once deletion is confirmed, publication fences the obsolete
            // view until the new generation and its view have matching stamps.
            if status["ready"] != true {
                assert_eq!(status["poll_stage"], "publish", "{status}");
                assert_eq!(status["view_installed"], true);
                assert_eq!(status["last_poll"], "running");
            }
            assert_eq!(status["errors"], 0);
            if status["generation"] != initial["generation"] && status["last_poll"] == "ok" {
                assert_eq!(status["ready"], true);
                assert_eq!(status["publish_expected_docs"], 500);
                assert_eq!(library.full.load(Ordering::SeqCst), 8);
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    edge.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn known_missing_on_first_page_stays_ready_and_revalidates_names() {
    first_page_missing(true).await;
}

#[tokio::test]
async fn visible_to_missing_on_first_page_republishes_without_song() {
    first_page_missing(false).await;
}

async fn first_page_missing(known: bool) {
    #[derive(Default)]
    struct Library {
        full: AtomicUsize,
        polls: AtomicUsize,
        changed: AtomicBool,
    }
    let root = Temp::new(if known {
        "missing-page"
    } else {
        "missing-switch"
    });
    let library = Arc::new(Library::default());
    let state = library.clone();
    let sock = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", sock.local_addr().unwrap());
    let router = axum::Router::new().fallback(move |req: Request| {
        let state = state.clone();
        async move {
            let query = req.uri().query().unwrap_or_default();
            match req.uri().path() {
                "/auth/login" => json!({"token":"secret-value","instanceUuid":"fixture"})
                    .to_string()
                    .into_response(),
                "/rest/getMusicFolders.view" => {
                    let folders = json!({"musicFolder":[{"id":1}]});
                    json!({"subsonic-response":{"status":"ok","musicFolders":folders}})
                        .to_string()
                        .into_response()
                }
                "/api/album" | "/api/artist" => ([("x-total-count", "0")], "[]").into_response(),
                "/api/song" => {
                    let full = query.contains("_sort=created_at");

                    if full {
                        state.full.fetch_add(1, Ordering::SeqCst);
                    } else {

                        state.polls.fetch_add(1, Ordering::SeqCst);
                    }
                    let changed = state.changed.load(Ordering::SeqCst);
                    let title = if known && changed { " " } else { "Retired" };
                    let rows = json!([
                        {"id":"first","title":"Aurora","libraryId":1,"updatedAt":"2026-12-27T10:00:00Z"},
                        {"id":"second","title":title,"libraryId":1,"updatedAt":"2026-12-27T09:54:57Z","missing":known || changed}
                    ]);
                    ([("x-total-count","2")],rows.to_string()).into_response()
                }
                _ => axum::http::StatusCode::NOT_FOUND.into_response(),
            }
        }
    });
    let server = tokio::spawn(async move { axum::serve(sock, router).await.unwrap() });
    let edge = Edge::launch(&root, &url, false, false).await;
    edge.wait("ready", json!(true)).await;
    let initial = edge.status().await;
    assert_eq!(initial["publish_expected_docs"], if known { 1 } else { 2 });
    if known {
        timeout(Duration::from_secs(30), async {
            loop {
                let polls = library.polls.load(Ordering::SeqCst);
                let status = edge.status().await;
                assert_eq!(status["ready"], true, "{status}");
                assert_eq!(status["errors"], 0);
                assert_eq!(status["generation"], initial["generation"]);
                assert_eq!(status["seq"], initial["seq"]);
                assert_eq!(library.full.load(Ordering::SeqCst), 2);
                if polls >= 3 && status["last_poll"] == "ok" {
                    assert_eq!(status["scan_mode"], "incremental");
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        library.changed.store(true, Ordering::SeqCst);
        edge.wait("last_poll", json!("failed")).await;
        let failed = edge.status().await;
        assert_eq!(failed["ready"], false);
        assert!(failed["generation"].is_null());
        assert_eq!(library.full.load(Ordering::SeqCst), 2);
    } else {
        library.changed.store(true, Ordering::SeqCst);
        edge.wait("publish_expected_docs", json!(1)).await;
        edge.wait("last_poll", json!("ok")).await;
        let status = edge.status().await;
        assert_ne!(status["generation"], initial["generation"]);
        assert_eq!(status["ready"], true);
        assert_eq!(library.full.load(Ordering::SeqCst), 4);
        assert!(library.polls.load(Ordering::SeqCst) > 0);
    }
    edge.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn equal_total_song_replacement_confirms_deletion_and_searches_new_generation() {
    let root = Temp::new("equal-total-replacement");
    let library = Arc::new(Origin::default());
    let state = library.clone();
    let sock = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", sock.local_addr().unwrap());
    let router = axum::Router::new().fallback(move |req: Request| {
        let state = state.clone();
        async move {
            let query = req.uri().query().unwrap_or_default();
            if req.uri().path() != "/api/song" || !query.contains("_sort=") {
                return state.respond(req).await;
            }
            if query.contains("_sort=created_at") {
                state.full_requests.fetch_add(1, Ordering::SeqCst);
            }
            let rows = if state.added.load(Ordering::SeqCst) {
                json!([{"id":"second","title":"Nimbus","libraryId":1,"updatedAt":"2026-12-27T10:00:01Z"}])
            } else {
                json!([{"id":"first","title":"Aurora","libraryId":1,"updatedAt":"2026-12-27T10:00:00Z"}])
            };
            ([("x-total-count","1")],rows.to_string()).into_response()
        }
    });
    let server = tokio::spawn(async move { axum::serve(sock, router).await.unwrap() });
    let edge = Edge::launch(&root, &url, false, false).await;
    edge.wait("ready", json!(true)).await;
    let initial = edge.status().await;
    assert_eq!(library.full_requests.load(Ordering::SeqCst), 2);
    assert!(edge.get("/api/song?q=Aurora").await.contains("Aurora"));
    library.added.store(true, Ordering::SeqCst);
    timeout(Duration::from_secs(30), async {
        loop {
            let status = edge.status().await;
            assert_eq!(status["errors"], 0, "{status}");
            if status["ready"] != true {
                assert_eq!(status["poll_stage"], "publish", "{status}");
                assert_eq!(status["view_installed"], true);
            }
            if status["generation"] != initial["generation"] && status["last_poll"] == "ok" {
                assert_eq!(status["ready"], true);
                assert_eq!(status["publish_expected_docs"], 1);
                assert_eq!(library.full_requests.load(Ordering::SeqCst), 4);
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let hit = edge.get("/api/song?q=Nimbus").await;
    assert!(
        hit.starts_with("HTTP/1.1 200") && hit.contains("Nimbus"),
        "{hit}"
    );
    let miss = edge.get("/api/song?q=Aurora").await;
    assert!(
        miss.starts_with("HTTP/1.1 200") && !miss.contains("Aurora"),
        "{miss}"
    );
    edge.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn unseen_missing_growth_reconciles_once_then_resumes_idle_polls() {
    reconcile_tail("missing-growth", 499, true).await;
}

#[tokio::test]
async fn unseen_missing_cannot_mask_window_deletion() {
    reconcile_tail("masked-window-delete", 500, false).await;
}

#[tokio::test]
async fn deleting_only_song_publishes_empty_library() {
    reconcile_tail("empty-replacement", 0, false).await;
}

async fn reconcile_tail(label: &str, old: usize, keep_recent: bool) {
    let root = Temp::new(label);
    let library = Arc::new(Origin::default());
    let state = library.clone();
    let polls = Arc::new(AtomicUsize::new(0));
    let counter = polls.clone();
    let sock = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", sock.local_addr().unwrap());
    let router=axum::Router::new().fallback(move |req:Request| {
        let state=state.clone();
        let counter=counter.clone();
        async move {
            let query=req.uri().query().unwrap_or_default();
            if req.uri().path()!="/api/song" || !query.contains("_sort=") {
                return state.respond(req).await;
            }
            let start=if query.contains("_start=500"){500}else{0};
            if start==0 {
                if query.contains("_sort=created_at") {
                    state.full_requests.fetch_add(1,Ordering::SeqCst);
                } else {
                    counter.fetch_add(1,Ordering::SeqCst);
                }
            }
            let changed=state.added.load(Ordering::SeqCst);
            let recent=usize::from(!changed || keep_recent);
            let total=recent+old+usize::from(changed && old>0);
            let rows: Vec<_>=(start..total.min(start+500)).map(|i|{
                if i<recent {
                    json!({"id":"first","title":"Aurora","libraryId":1,"updatedAt":"2026-12-27T10:00:00Z"})
                } else {
                    let n=i-recent;
                    json!({"id":format!("old{n:04}"),"title":format!("Old {n}"),"libraryId":1,"updatedAt":"2026-12-27T09:54:57Z","missing":n==old})
                }
            }).collect();
            ([("x-total-count",total.to_string())],Value::Array(rows).to_string()).into_response()
        }
    });
    let server = tokio::spawn(async move { axum::serve(sock, router).await.unwrap() });
    let edge = Edge::launch(&root, &url, false, false).await;
    edge.wait("ready", json!(true)).await;
    let initial = edge.status().await;
    assert!(edge.get("/api/song?q=Aurora").await.contains("Aurora"));
    assert_eq!(library.full_requests.load(Ordering::SeqCst), 2);
    library.added.store(true, Ordering::SeqCst);
    timeout(Duration::from_secs(40), async {
        let mut settled = None;
        loop {
            let status = edge.status().await;
            assert_eq!(status["errors"], 0, "{status}");
            if status["ready"] != true {
                assert_eq!(status["poll_stage"], "publish", "{status}");
                assert_eq!(status["view_installed"], true);
            }
            if status["generation"] != initial["generation"] && status["last_poll"] == "ok" {
                assert_eq!(status["ready"], true);
                assert_eq!(
                    status["publish_expected_docs"],
                    old + usize::from(keep_recent)
                );
                assert_eq!(library.full_requests.load(Ordering::SeqCst), 4);
                let count = polls.load(Ordering::SeqCst);
                let (generation, first) =
                    settled.get_or_insert((status["generation"].clone(), count));
                assert_eq!(*generation, status["generation"]);
                if count >= *first + 2 {
                    assert_eq!(status["scan_mode"], "incremental");
                    break;
                }
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let response = edge.get("/api/song?q=Aurora").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(response.contains("Aurora"), keep_recent);
    edge.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn last_visible_song_leaves_only_missing_rows() {
    for delete in [false, true] {
        let root = Temp::new(if delete {
            "last-delete-missing"
        } else {
            "last-switch-missing"
        });
        let library = Arc::new(Origin::default());
        let state = library.clone();
        let polls = Arc::new(AtomicUsize::new(0));
        let counter = polls.clone();
        let sock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", sock.local_addr().unwrap());
        let router = axum::Router::new().fallback(move |req: Request| {
        let state = state.clone();
        let counter = counter.clone();
        async move {
            let query = req.uri().query().unwrap_or_default();
            if req.uri().path() != "/api/song" || !query.contains("_sort=") {
                return state.respond(req).await;
            }
            if query.contains("_sort=created_at") {
                state.full_requests.fetch_add(1, Ordering::SeqCst);
            } else {
                counter.fetch_add(1, Ordering::SeqCst);
            }
            let changed = state.added.load(Ordering::SeqCst);
            let mut rows = Vec::new();
            if !delete || !changed {
                rows.push(json!({"id":"first","title":"Aurora","libraryId":1,"updatedAt":"2026-12-27T10:00:00Z","missing":changed}));
            }
            if delete {
                rows.push(json!({"id":"second","title":"Retired","libraryId":1,"updatedAt":"2026-12-27T09:54:57Z","missing":true}));
            }
            ([("x-total-count", rows.len().to_string())], Value::Array(rows).to_string()).into_response()
        }
    });
        let server = tokio::spawn(async move { axum::serve(sock, router).await.unwrap() });
        let edge = Edge::launch(&root, &url, false, false).await;
        edge.wait("ready", json!(true)).await;
        let initial = edge.status().await;
        assert!(edge.get("/api/song?q=Aurora").await.contains("Aurora"));
        assert_eq!(library.full_requests.load(Ordering::SeqCst), 2);
        library.added.store(true, Ordering::SeqCst);
        timeout(Duration::from_secs(40), async {
            let mut settled = None;
            loop {
                let status = edge.status().await;
                assert_eq!(status["errors"], 0, "{status}");
                if status["ready"] != true {
                    assert_eq!(status["poll_stage"], "publish", "{status}");
                    assert_eq!(status["view_installed"], true);
                }
                if status["generation"] != initial["generation"] && status["last_poll"] == "ok" {
                    assert_eq!(status["ready"], true);
                    assert_eq!(status["publish_expected_docs"], 0);
                    assert_eq!(library.full_requests.load(Ordering::SeqCst), 4);
                    let count = polls.load(Ordering::SeqCst);
                    let (generation, first) =
                        settled.get_or_insert((status["generation"].clone(), count));
                    assert_eq!(*generation, status["generation"]);
                    if count >= *first + 2 {
                        assert_eq!(status["scan_mode"], "incremental");
                        break;
                    }
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        let response = edge.get("/api/song?q=Aurora").await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(!response.contains("Aurora"));
        edge.shutdown().await;
        server.abort();
    }
}

#[tokio::test]
async fn repeated_native_aliases_reach_field_only_upstream() {
    let root = Temp::new("duplicate-native-aliases");
    let origin = Arc::new(Origin::default());
    origin.full_requests.store(2, Ordering::SeqCst);
    let sock = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", sock.local_addr().unwrap());
    let router = axum::Router::new().fallback(move |req: Request| {
        let state = origin.clone();
        async move {
            let query = req.uri().query().unwrap_or_default();
            if !query.contains("_start=128") {
                return state.respond(req).await;
            }
            let field = if req.uri().path() == "/api/song" {
                "title"
            } else {
                "name"
            };
            let filtered = query == format!("{field}=demo&_start=128&_end=129");
            json!([{"id":"one",field:if filtered {"demo"} else {"unfiltered"}}])
                .to_string()
                .into_response()
        }
    });
    let server = tokio::spawn(async move { axum::serve(sock, router).await.unwrap() });
    let edge = Edge::launch(&root, &url, false, false).await;
    edge.wait("ready", json!(true)).await;
    for path in [
        "/api/song?q=demo&q=demo&_start=128&_end=129",
        "/api/album?query=demo&query=demo&_start=128&_end=129",
        "/api/artist?q=demo&query=demo&_start=128&_end=129",
    ] {
        let response = edge.get(path).await;
        assert!(
            response.starts_with("HTTP/1.1 200")
                && response.contains("demo")
                && !response.contains("unfiltered"),
            "{response}"
        );
    }
    for keys in ["q=demo&q=other", "query=demo&q=other"] {
        let response = edge
            .get(&format!("/api/song?{keys}&_start=128&_end=129"))
            .await;
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
    }
    server.abort();
}

#[tokio::test]
async fn parity_adr09_authorized_http_pages() {
    use std::collections::{HashMap, HashSet};
    let root = Temp::new("parity-adr09");
    let db = Connection::open(root.0.join("music.db")).unwrap();
    db.execute_batch("PRAGMA journal_mode=WAL;
    CREATE TABLE property(key,value);INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1');
    CREATE TABLE library(id INTEGER PRIMARY KEY);INSERT INTO library VALUES(1);
    CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at,genre,year,duration_ms,recording_mbid,isrc,missing);
    CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at);
    CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at);").unwrap();
    let inserts = ["焰之扉", "Meteor", "水の証", "望郷"];
    let mut songs = HashMap::new();
    for i in 0..20 {
        let title = if i >= 16 {
            inserts[i - 16].to_string()
        } else {
            format!("Theme {i}")
        };
        for copy in 0..if i < 15 { 2 } else { 1 } {
            songs.insert(format!("s{i:02}-{copy}"), title.clone());
        }
    }
    assert_eq!(songs.len(), 35);
    let mut docs = vec![];
    for (id, name) in &songs {
        db.execute("INSERT INTO media_file VALUES(?,?,1,'2026-12-27T10:00:00Z','Anime',2002,123456,'mb','isrc',0)",[id,name]).unwrap();
    }
    for (id, name) in songs.iter().map(|(k, v)| (k.as_str(), v.as_str())).chain(
        [
            "pin-zero",
            "pin-absent",
            "album-null-rid",
            "album-empty-rid",
        ]
        .map(|k| (k, k)),
    ) {
        docs.push(serde_json::from_value::<search_runtime::search_sidecar::wire::Doc>(json!({"key":{"kind":"song","id":id},"name":name,"instance":id,"library":"1","version":"unknown","aliases":[],"genres":[],"edges":[],"year":null,"duration_ms":null,"isrc":null,"mbid":null})).unwrap());
    }
    let mut oracle = Command::new("python3")
        .args(["-B", "tests/disk/sealed.py"])
        .arg(&root.0)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    serde_json::to_writer(oracle.stdin.take().unwrap(), &docs).unwrap();
    assert!(oracle.wait().unwrap().success());
    let private = Connection::open_with_flags(
        root.0.join("bindings.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let rid = |id: &str| {
        private
            .query_row("SELECT rid FROM binding WHERE song=?", [id], |row| {
                row.get::<_, String>(0)
            })
            .unwrap()
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let omit_library = Arc::new(AtomicBool::new(false));
    let omit = omit_library.clone();
    let counter = calls.clone();
    let songs = Arc::new(songs);
    let router = axum::Router::new().fallback(move |req: Request| {
        let songs = songs.clone();
        let counter = counter.clone();
        let missing = omit.load(Ordering::Acquire);
        async move {
            let ids: Vec<_> = req
                .uri()
                .query()
                .unwrap_or_default()
                .split('&')
                .filter_map(|p| p.strip_prefix("id="))
                .collect();
            counter.fetch_add(ids.len(), Ordering::Relaxed);
            let mut envelope = json!({"status":"ok","serverVersion":"0.64.2 (10114574)"});
            match req.uri().path() {
                "/rest/getMusicFolders.view" => {
                    envelope["musicFolders"] = json!({"musicFolder":[{"id":1}]})
                }
                "/rest/getSong.view" => {
                    envelope["song"] = json!({"id":ids[0],"musicFolderId":1,"title":songs[ids[0]]})
                }
                "/api/song" if !ids.is_empty() => {
                    return json!(ids
                        .iter()
                        .rev()
                        .map(|id| if missing {
                            json!({"id":id,"title":songs[*id]})
                        } else {
                            json!({"id":id,"title":songs[*id],"libraryId":1})
                        })
                        .collect::<Vec<_>>())
                    .to_string()
                }
                _ => return "unexpected fallback".into(),
            }
            json!({"subsonic-response":envelope}).to_string()
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let addr = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_navidrome-search"))
        .env_clear()
        .env("LISTEN_ADDR", addr.to_string())
        .env("SONARA_URL", url)
        .env("SONARA_SYNC_USER", "reader")
        .env("NAVIDROME_PASSWORD", "secret-value")
        .env("NAVIDROME_DB_PATH", root.0.join("music.db"))
        .env("M3_STOCK_VERIFIED_VERSION", "0.64.2")
        .env("M3_LIBRARY_IDS", "1")
        .env("WORK_KB_SNAPSHOT_DIR", &root.0)
        .env("WORK_KB_VERSION", "a".repeat(64))
        .env("WORK_KB_SOURCE_INSTANCE", "fixture")
        .env("WORK_KB_BINDINGS_PATH", root.0.join("bindings.db"))
        .env("SEARCH_STATE_DIR", root.0.join("state"))
        .spawn()
        .unwrap();
    let mut edge = Edge(child, addr);
    timeout(Duration::from_secs(5), async {
        while TcpStream::connect(addr).await.is_err() {
            assert!(edge.0.try_wait().unwrap().is_none());
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    edge.wait("ready", json!(true)).await;
    for fmt in ["json", "xml", "native"] {
        let term = "%E9%AB%98%E8%BE%BEseed";
        let path = if fmt == "native" {
            format!("/api/song?q={term}&_start=0&_end=20")
        } else {
            format!(
                "/rest/search3.view?query={term}&songCount=20&albumCount=0&artistCount=0&f={fmt}"
            )
        };
        let raw = edge.get(&path).await;
        assert!(
            raw.starts_with("HTTP/1.1 200"),
            "{raw} {}",
            edge.status().await
        );
        let body = raw.split_once("\r\n\r\n").unwrap().1;
        for field in ["recording:", "rid", "is_insert"] {
            assert!(!body.contains(field))
        }
        for title in inserts {
            assert!(body.contains(title), "{fmt} {body}")
        }
        let ids: Vec<String> = if fmt == "xml" {
            let mut reader = quick_xml::Reader::from_str(body);
            let mut ids = vec![];
            loop {
                use quick_xml::events::Event;
                match reader.read_event().unwrap() {
                    Event::Start(e) | Event::Empty(e) if e.name().as_ref() == b"song" => ids.push(
                        e.try_get_attribute("id")
                            .unwrap()
                            .unwrap()
                            .unescape_value()
                            .unwrap()
                            .into_owned(),
                    ),
                    Event::Eof => break,
                    _ => (),
                }
            }
            ids
        } else {
            let data: Value = serde_json::from_str(body).unwrap();
            let rows = if fmt == "native" {
                &data
            } else {
                &data["subsonic-response"]["searchResult3"]["song"]
            };
            rows.as_array()
                .unwrap()
                .iter()
                .map(|r| r["id"].as_str().unwrap().to_string())
                .collect()
        };
        assert_eq!(ids.len(), 20);
        assert_eq!(
            ids.iter().map(|id| rid(id)).collect::<HashSet<_>>().len(),
            20
        );
        assert_eq!(
            calls.swap(0, Ordering::Relaxed),
            if fmt == "native" { 70 } else { 35 }
        );
    }
    omit_library.store(true, Ordering::Release);
    let response = edge.get("/api/song?q=Meteor&_end=1").await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert_eq!(
        edge.status().await["search_counts"]["native_503_library_missing"],
        1
    );
    server.abort();
}
