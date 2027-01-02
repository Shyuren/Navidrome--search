use super::*;
use axum::body::to_bytes;
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use serde_json::Value;
use std::{sync::atomic::AtomicUsize, time::Duration};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};

static NEXT: AtomicUsize = AtomicUsize::new(0);
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "sonara-search-log-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn config(&self, max_bytes: u64) -> Config {
        Config {
            path: self.0.join("nested/search.jsonl"),
            max_bytes,
        }
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn lines(path: &std::path::Path) -> Vec<Value> {
    let text = fs::read_to_string(path).unwrap();
    assert!(text.is_empty() || text.ends_with('\n'));
    for secret in [
        "password-sentinel",
        "token-sentinel",
        "salt-sentinel",
        "bearer-sentinel",
        "cookie-sentinel",
        "key-sentinel",
        "192.0.2.42",
    ] {
        assert!(!text.contains(secret), "leaked {secret}");
    }
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
async fn server(app: Router) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    (
        address,
        tokio::spawn(async { axum::serve(listener, app).await.unwrap() }),
    )
}
async fn request(address: &str, endpoint: &str, post: bool, params: &str) -> (u16, Vec<u8>) {
    let uri = if post {
        format!("{address}/rest/{endpoint}")
    } else {
        format!("{address}/rest/{endpoint}?{params}")
    };
    let mut builder = Request::builder()
        .method(if post { "POST" } else { "GET" })
        .uri(uri)
        .header("authorization", "Bearer bearer-sentinel")
        .header("cookie", "cookie-sentinel")
        .header("x-forwarded-for", "192.0.2.42");
    if post {
        builder = builder.header(
            "content-type",
            "application/x-www-form-urlencoded; charset=utf-8",
        );
    }
    let client: Client<HttpConnector, Body> = Client::builder(TokioExecutor::new()).build_http();
    timeout(Duration::from_secs(5), async {
        let response = client
            .request(
                builder
                    .body(Body::from(if post {
                        params.to_owned()
                    } else {
                        String::new()
                    }))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status().as_u16();
        (
            status,
            to_bytes(Body::new(response.into_body()), 8 * RESPONSE_LIMIT)
                .await
                .unwrap()
                .to_vec(),
        )
    })
    .await
    .unwrap()
}
fn record() -> Record {
    Record {
        ts: String::new(),
        source: "sonara_proxy",
        endpoint: "search3",
        user: "alice".into(),
        client: "Amperfy".into(),
        query: "汐れいら".into(),
        status: 200,
        enhanced: false,
        artists: 0,
        albums: 0,
        songs: 0,
        duration_ms: 0,
    }
}
fn entry(memory: Arc<Semaphore>, body: Option<Vec<u8>>) -> Entry {
    Entry {
        record: record(),
        timestamp: UNIX_EPOCH,
        body,
        _memory: memory.try_acquire_owned().unwrap(),
    }
}

#[test]
fn configuration_and_calendar() {
    assert!(Config::from_values(None, Some("bad".into())).is_none());
    for raw in ["", " ", "\t\n"] {
        assert!(Config::from_values(Some(raw.into()), None).is_none());
    }
    for (raw, expected) in [
        (None, DEFAULT_MAX_BYTES),
        (Some("bad"), DEFAULT_MAX_BYTES),
        (Some("0"), 65536),
        (Some("70000"), 70000),
    ] {
        assert_eq!(
            Config::from_values(Some("search.jsonl".into()), raw.map(Into::into))
                .unwrap()
                .max_bytes,
            expected
        );
    }
    for (seconds, expected) in [
        (0, "1970-01-01T00:00:00.123Z"),
        (951782400, "2000-02-29T00:00:00.123Z"),
        (1798847412, "2027-01-01T23:50:12.123Z"),
        (4107542400, "2100-03-01T00:00:00.123Z"),
    ] {
        assert_eq!(
            timestamp(UNIX_EPOCH + Duration::from_secs(seconds) + Duration::from_millis(123)),
            expected
        );
    }
}
#[test]
fn unicode_controls_and_one_quote_pair() {
    let value = "\r日\n한\0中\u{7f}\u{85}".repeat(400);
    let mut fields = Fields::default();
    let params: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("u", &value)
        .append_pair("c", &value)
        .append_pair("query", &format!("\"{value}\""))
        .finish();
    fields.apply(params.as_bytes());
    assert_eq!(fields.user.chars().count(), 64);
    assert_eq!(fields.client.chars().count(), 64);
    assert_eq!(fields.query(false).unwrap().chars().count(), 256);
    assert!(!fields.query.chars().any(char::is_control));
    assert_eq!(query_text("\"\"hello\"\""), "\"\"hello\"\"");
    assert_eq!(query_text(" \"hello world\" "), "\"hello world\"");
    for raw in ["", " ", "\"\"", " \" \" ", "\"\0\r\n\"", "\r\n\0"] {
        assert!(query_text(raw).is_empty());
    }
}

#[tokio::test]
async fn uneven_frames_keep_allocations_within_the_copy_budget() {
    let mut observer = Tap {
        inner: Body::from(vec![b'x'; RESPONSE_LIMIT / 4]),
        copy: Some(vec![b'y'; RESPONSE_LIMIT * 3 / 4]),
        limit: RESPONSE_LIMIT,
        finish: None,
    };
    let frame = std::future::poll_fn(|cx| Pin::new(&mut observer).poll_frame(cx))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame.data_ref().unwrap().len(), RESPONSE_LIMIT / 4);
    let copy = observer.copy.as_ref().unwrap();
    assert_eq!(copy.len(), RESPONSE_LIMIT);
    assert!(copy.capacity() <= RESPONSE_LIMIT);
}

#[tokio::test]
async fn disabled_is_identity_and_creates_nothing() {
    let directory = Directory::new();
    let logger = SearchLog::start(Config::from_values(None, None));
    assert!(logger.sender.is_none());
    let app = logger.layer(Router::new().fallback(|| async { "unchanged" }));
    let (address, task) = server(app).await;
    assert_eq!(
        request(&address, "search3", false, "query=test").await,
        (200, b"unchanged".to_vec())
    );
    logger.shutdown().await;
    assert_eq!(fs::read_dir(&directory.0).unwrap().count(), 0);
    task.abort();
}

#[tokio::test]
async fn http_json_xml_get_post_endpoints_and_empty_queries() {
    let directory = Directory::new();
    let config = directory.config(DEFAULT_MAX_BYTES);
    let path = config.path.clone();
    let logger = SearchLog::start(Some(config));
    let app = Router::new().fallback(|mut req: Request| async move {
        let uri = req.uri().clone();
        let body = to_bytes(std::mem::take(req.body_mut()), FORM_LIMIT).await.unwrap();
        let params = if req.method() == Method::POST { String::from_utf8(body.to_vec()).unwrap() } else { uri.query().unwrap_or_default().to_owned() };
        let legacy = uri.path().strip_suffix(".view").unwrap_or(uri.path()).ends_with("/search");
        let key = if legacy { "searchResult" } else if uri.path().contains("search2") { "searchResult2" } else { "searchResult3" };
        let payload = if legacy && params.contains("f=json") {
            r#"{"subsonic-response":{"status":"ok","searchResult":{"match":[{},{},{}]}}}"#.to_owned()
        } else if legacy {
            r#"<subsonic-response status="ok"><searchResult><match/><match/><match/></searchResult></subsonic-response>"#.to_owned()
        } else if params.contains("f=json") {
            format!(r#"{{"subsonic-response":{{"status":"ok","{key}":{{"artist":[{{}}],"album":[{{}},{{}}],"{}":[{{}},{{}},{{}}]}}}}}}"#, if legacy { "match" } else { "song" })
        } else {
            format!(r#"<subsonic-response status="ok"><{key}><artist/><album/><album/><{song}/><{song}/><{song}/></{key}></subsonic-response>"#, song = if legacy { "match" } else { "song" })
        };
        let mut response = Response::new(Body::from(payload));
        if params.contains("enhance=true") { response.extensions_mut().insert(Enhanced); }
        response
    });
    let (address, task) = server(logger.layer(app)).await;
    let mut expected = Vec::new();
    for endpoint in ["search", "search2", "search3"] {
        for suffix in ["", ".view"] {
            for post in [false, true] {
                for format in ["json", "xml"] {
                    for enhanced in [false, true] {
                        let params = format!("query=%E6%B1%90%E3%82%8C%E3%81%84%E3%82%89&u=alice&c=Amperfy&f={format}&enhance={enhanced}&p=password-sentinel&t=token-sentinel&s=salt-sentinel&apiKey=key-sentinel");
                        assert_eq!(
                            request(&address, &format!("{endpoint}{suffix}"), post, &params)
                                .await
                                .0,
                            200
                        );
                        expected.push((endpoint, enhanced));
                    }
                }
                for query in ["", "%20", "%22%22", "%22%20%22"] {
                    assert_eq!(
                        request(
                            &address,
                            &format!("{endpoint}{suffix}"),
                            post,
                            &format!("query={query}")
                        )
                        .await
                        .0,
                        200
                    );
                }
            }
        }
    }
    assert_eq!(logger.dropped(), 0);
    assert_eq!(logger.errors(), 0);
    logger.shutdown().await;
    let rows = lines(&path);
    assert_eq!(rows.len(), expected.len());
    for (row, (endpoint, enhanced)) in rows.iter().zip(expected) {
        let ts = row["ts"].as_str().unwrap();
        assert_eq!(ts.len(), 24);
        assert_eq!(
            (&ts[4..5], &ts[10..11], &ts[19..20], &ts[23..]),
            ("-", "T", ".", "Z")
        );
        assert_eq!(row.as_object().unwrap().len(), 12);
        for (key, value) in [
            ("source", "sonara_proxy"),
            ("endpoint", endpoint),
            ("user", "alice"),
            ("client", "Amperfy"),
            ("query", "汐れいら"),
        ] {
            assert_eq!(row[key], value);
        }
        assert_eq!(row["enhanced"], enhanced);
        assert_eq!(row["status"], 200);
        assert_eq!(
            (
                row["artists"].as_u64(),
                row["albums"].as_u64(),
                row["songs"].as_u64()
            ),
            (
                Some(if endpoint == "search" { 0 } else { 1 }),
                Some(if endpoint == "search" { 0 } else { 2 }),
                Some(3)
            )
        );
        assert!(row["duration_ms"].as_u64().is_some());
        for secret in [
            "p",
            "t",
            "s",
            "apiKey",
            "Authorization",
            "Cookie",
            "url",
            "ip",
        ] {
            assert!(row.get(secret).is_none());
        }
    }
    task.abort();
}

#[tokio::test]
async fn rotation_drain_and_append_keep_complete_json_lines() {
    let directory = Directory::new();
    let config = directory.config(900);
    let path = config.path.clone();
    let backup = PathBuf::from(format!("{}.1", path.display()));
    let logger = SearchLog::start(Some(config.clone()));
    let (address, task) =
        server(logger.layer(Router::new().fallback(|| async { "unparseable" }))).await;
    for i in 0..11 {
        assert_eq!(
            request(&address, "search3", false, &format!("query=rotation{i}"))
                .await
                .0,
            200
        );
    }
    logger.shutdown().await;
    let first = lines(&path);
    let saved = lines(&backup);
    assert!(!saved.is_empty());
    assert!(!first.is_empty());
    assert!(
        fs::metadata(&path).unwrap().len() + fs::metadata(&backup).unwrap().len() <= 2 * 900 + 1024
    );
    assert!(saved.iter().chain(&first).all(|r| r["songs"] == 0));
    // Restart appends to the current file without truncating an existing row.
    let logger = SearchLog::start(Some(config));
    let tx = &logger.sender.as_ref().unwrap().tx;
    tx.send(Message::Entry(Box::new(entry(
        Arc::new(Semaphore::new(1)),
        None,
    ))))
    .await
    .unwrap();
    logger.shutdown().await;
    assert!(
        lines(&path)
            .last()
            .is_some_and(|r| r["query"] == "汐れいら")
            || lines(&backup)
                .last()
                .is_some_and(|r| r["query"] == "汐れいら")
    );
    assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 2);
    task.abort();
}

#[tokio::test]
async fn fallback_album_fusion_marks_only_changed_http_results() {
    use crate::album_merge::{Builder, Hints};
    use search_runtime::{
        isolation::{Identity, Member, State},
        search_sidecar::wire::{Doc, Key, Version},
        Kind,
    };
    let mut hints = Hints::default();
    let rows: Vec<_> = (0..2)
        .map(|i| {
            let id = format!("disc{i}");
            hints.observe(
                &id,
                "1",
                1,
                &serde_json::json!({
                    "albumArtist":"Artist", "songCount":1, "duration":60
                }),
            );
            let doc = Doc {
                key: Key {
                    kind: Kind::Album,
                    id: id.clone(),
                },
                library: "1".into(),
                instance: id,
                name: format!("Collection [CD {}]", i + 1),
                aliases: vec![],
                genres: vec![],
                year: Some(2000),
                duration_ms: None,
                version: Version::Unknown,
                mbid: None,
                isrc: None,
                edges: vec![],
                works: vec![],
                credits: vec![],
                embedding_ref: None,
            };
            Member {
                identity: Identity::of(&doc),
                state: State::V,
                manual: false,
                source_edges: vec![],
                public: Some(doc),
                updated_at: 1,
            }
        })
        .collect();
    let index = Arc::new(Builder::new(&rows, &hints).finish());
    assert_eq!(index.get("disc0").unwrap().member_ids.len(), 2);
    let (upstream, origin) = server(Router::new().fallback(|req: Request| async move {
        let key = if req.uri().path().contains("search2") {
            "searchResult2"
        } else {
            "searchResult3"
        };
        let params = req.uri().query().unwrap_or_default();
        let changed = params.contains("query=fusion");
        if params.contains("f=xml") {
            let albums = if changed {
                "<album id=\"disc0\"/><album id=\"disc1\"/>"
            } else {
                "<album id=\"other\"/>"
            };
            format!("<subsonic-response status=\"ok\"><{key}>{albums}</{key}></subsonic-response>")
        } else {
            let albums = if changed {
                serde_json::json!([{"id":"disc0"},{"id":"disc1"}])
            } else {
                serde_json::json!([{"id":"other"}])
            };
            serde_json::json!({"subsonic-response":{"status":"ok", (key):{"album":albums}}})
                .to_string()
        }
    }))
    .await;
    let app = crate::http::router(
        crate::config::Config {
            upstream: upstream.parse().unwrap(),
            ..Default::default()
        },
        crate::http::Forward,
    )
    .unwrap()
    .layer(axum::Extension(index));
    let directory = Directory::new();
    let config = directory.config(DEFAULT_MAX_BYTES);
    let path = config.path.clone();
    let logger = SearchLog::start(Some(config));
    let (address, task) = server(logger.layer(app)).await;
    let mut expected = Vec::new();
    for endpoint in ["search2", "search3.view"] {
        for format in ["json", "xml"] {
            for changed in [false, true] {
                let query = if changed { "fusion" } else { "unchanged" };
                assert_eq!(
                    request(
                        &address,
                        endpoint,
                        false,
                        &format!("query={query}&f={format}&u=alice")
                    )
                    .await
                    .0,
                    200
                );
                expected.push(changed);
            }
        }
    }
    logger.shutdown().await;
    let rows = lines(&path);
    assert_eq!(rows.len(), expected.len());
    for (row, enhanced) in rows.iter().zip(expected) {
        assert_eq!(row["enhanced"], enhanced);
        assert_eq!(row["albums"], 1);
    }
    task.abort();
    origin.abort();
}

#[tokio::test]
async fn unavailable_writer_and_full_channel_never_block_http() {
    let directory = Directory::new();
    fs::write(directory.0.join("file"), "parent is a file").unwrap();
    let logger = SearchLog::start(Some(Config {
        path: directory.0.join("file/search.jsonl"),
        max_bytes: 1,
    }));
    let (address, task) = server(logger.layer(Router::new().fallback(|| async { "ok" }))).await;
    for _ in 0..8 {
        assert_eq!(
            request(&address, "search3", false, "query=test").await,
            (200, b"ok".to_vec())
        );
    }
    timeout(Duration::from_secs(2), async {
        while logger.errors() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    logger.shutdown().await;
    task.abort();
    let (tx, mut rx) = mpsc::channel(1);
    tx.try_send(Message::Entry(Box::new(entry(
        Arc::new(Semaphore::new(1)),
        None,
    ))))
    .unwrap();
    let logger = SearchLog {
        sender: Some(Sender {
            tx,
            dropped: Arc::new(AtomicU64::new(0)),
            memory: Arc::new(Semaphore::new(RESPONSE_LIMIT)),
        }),
        errors: Arc::default(),
    };
    let (address, task) = server(logger.layer(Router::new().fallback(|| async { "ok" }))).await;
    assert_eq!(
        request(&address, "search3", false, "query=test").await,
        (200, b"ok".to_vec())
    );
    assert_eq!(logger.dropped(), 1);
    assert!(rx.try_recv().is_ok());
    task.abort();
}

#[tokio::test]
async fn invalid_oversized_compressed_and_failed_responses_do_not_change() {
    let directory = Directory::new();
    let config = directory.config(DEFAULT_MAX_BYTES);
    let path = config.path.clone();
    let logger = SearchLog::start(Some(config));
    let app = Router::new().fallback(|req: Request| async move {
        let (status, bytes, encoded) = match req.uri().query().unwrap() {
            "query=malformed" => (200, b"<bad>".to_vec(), None),
            "query=large" => (200, vec![b'x'; RESPONSE_LIMIT + 1], None),
            "query=compressed" => (200, b"encoded".to_vec(), Some("gzip")),
            "query=identity" => (
                200,
                br#"{"subsonic-response":{"status":"ok","searchResult3":{"song":[{}]}}}"#.to_vec(),
                Some("identity"),
            ),
            "query=failed" => (
                200,
                br#"{"subsonic-response":{"status":"failed","error":{"code":70}}}"#.to_vec(),
                None,
            ),
            _ => (503, b"upstream unavailable".to_vec(), None),
        };
        let mut response = Response::new(Body::from(bytes));
        *response.status_mut() = axum::http::StatusCode::from_u16(status).unwrap();
        if let Some(encoding) = encoded {
            response
                .headers_mut()
                .insert(header::CONTENT_ENCODING, encoding.parse().unwrap());
        }
        response
    });
    let (address, task) = server(logger.layer(app)).await;
    for query in [
        "malformed",
        "large",
        "compressed",
        "identity",
        "failed",
        "error",
    ] {
        let (status, bytes) = request(&address, "search3", false, &format!("query={query}")).await;
        assert_eq!(status, if query == "error" { 503 } else { 200 });
        if query == "large" {
            assert_eq!(bytes, vec![b'x'; RESPONSE_LIMIT + 1]);
        }
    }
    logger.shutdown().await;
    let rows = lines(&path);
    assert_eq!(rows.len(), 6);
    for row in &rows {
        assert_eq!(row["songs"], u64::from(row["query"] == "identity"));
        assert_eq!(row["albums"], 0);
        assert_eq!(row["artists"], 0);
    }
    assert_eq!(rows.last().unwrap()["status"], 503);
    task.abort();
}

#[tokio::test]
async fn unicode_http_jsonl_round_trip() {
    let directory = Directory::new();
    let config = directory.config(DEFAULT_MAX_BYTES);
    let path = config.path.clone();
    let logger = SearchLog::start(Some(config));
    let app = Router::new().fallback(|req: Request| async move {
        to_bytes(req.into_body(), FORM_LIMIT).await.unwrap();
        "ok"
    });
    let (address, task) = server(logger.layer(app)).await;
    let value = "中\r\n日\0한\u{7f}".repeat(100);
    let params = form_urlencoded::Serializer::new(String::new())
        .append_pair("u", &value)
        .append_pair("c", &value)
        .append_pair("query", &value)
        .finish();
    for post in [false, true] {
        assert_eq!(request(&address, "search3", post, &params).await.0, 200);
    }
    logger.shutdown().await;
    let rows = lines(&path);
    assert_eq!(rows.len(), 2);
    for row in rows {
        for (field, limit) in [("user", 64), ("client", 64), ("query", 256)] {
            let text = row[field].as_str().unwrap();
            assert_eq!(text.chars().count(), limit);
            assert!(!text.chars().any(char::is_control));
            assert_eq!(text, sanitize(&value, limit));
        }
    }
    task.abort();
}

#[tokio::test]
async fn queue_fills_while_response_is_running() {
    let (tx, mut rx) = mpsc::channel(1);
    let logger = SearchLog {
        sender: Some(Sender {
            tx: tx.clone(),
            dropped: Arc::default(),
            memory: Arc::new(Semaphore::new(RESPONSE_LIMIT)),
        }),
        errors: Arc::default(),
    };
    let app = Router::new().fallback(move || {
        let tx = tx.clone();
        async move {
            tx.try_send(Message::Entry(Box::new(entry(
                Arc::new(Semaphore::new(1)),
                None,
            ))))
            .unwrap();
            "ok"
        }
    });
    let (address, task) = server(logger.layer(app)).await;
    assert_eq!(
        request(&address, "search3", false, "query=test").await,
        (200, b"ok".to_vec())
    );
    assert_eq!(logger.dropped(), 1);
    assert!(rx.try_recv().is_ok());
    assert!(rx.try_recv().is_err());
    task.abort();
}

#[test]
fn write_error_is_contained_and_rotation_failure_preserves_json() {
    let directory = Directory::new();
    let config = directory.config(1);
    let path = config.path.clone();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::create_dir(PathBuf::from(format!("{}.1", path.display()))).unwrap();
    let mut writer = Writer::open(config).unwrap();
    assert!(writer
        .write(entry(Arc::new(Semaphore::new(1)), None))
        .is_err());
    assert_eq!(lines(&path).len(), 1);
    #[cfg(unix)]
    {
        // A real write error after open; it cannot unwind into an HTTP handler.
        let mut writer = Writer::open(Config {
            path: "/dev/full".into(),
            max_bytes: 65536,
        })
        .unwrap();
        assert!(writer
            .write(entry(Arc::new(Semaphore::new(1)), None))
            .is_err());
    }
}
