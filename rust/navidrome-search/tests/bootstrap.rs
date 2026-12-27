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
