mod fixture;
mod overflow;
mod production;
mod sealed;
use axum::{
    extract::Request,
    http::StatusCode,
    response::{IntoResponse, Response},
    Router,
};
use navidrome_search::{
    config::RuntimeConfig,
    runtime::{serve, SessionFactory},
};
use search_runtime::{
    control::CoordinatorControl,
    fence::InstanceRef,
    session::{InProcessSession, SessionFence},
    sync::SnapshotSession,
    Budget, EntityRef, ReadStamp, SearchError,
};
use search_sidecar::{store::Catalog, wire::Doc};
use serde_json::{json, Value};
use std::{
    collections::HashSet,
    fs,
    net::SocketAddr,
    os::unix::fs::FileTypeExt,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

struct Authority {
    control: CoordinatorControl,
    catalog: Arc<Catalog>,
    rows: Vec<Doc>,
    evidence: search_runtime::journal::Evidence,
}
impl SessionFactory for Authority {
    fn probe(&self, route: &search_runtime::control::RouteSnapshot) -> bool {
        route.backend == "sqlite"
            && self.catalog.current().is_ok_and(|(generation, seq)| {
                route.stamp.as_ref().is_some_and(|stamp| {
                    stamp.generation == generation && stamp.visible_seq.0 == seq
                })
            })
    }
    fn control(&self) -> &CoordinatorControl {
        &self.control
    }
    fn open(&self, fence: SessionFence, budget: &Budget) -> Result<SnapshotSession, SearchError> {
        InProcessSession::acquire(self.catalog.clone(), fence, true, budget).map(Into::into)
    }
    fn resolve(&self, stamp: &ReadStamp, key: &EntityRef) -> Option<InstanceRef> {
        let row = self.rows.iter().find(|row| row.key == *key)?;
        (stamp.generation == self.evidence.reader.generation).then(|| InstanceRef {
            library: row.library.parse().unwrap(),
            kind: key.kind,
            entity_id: key.id.clone(),
            entity_instance: row.instance.clone(),
        })
    }
}
#[derive(Default)]
struct Mock {
    calls: AtomicUsize,
    scans: AtomicUsize,
    reading: tokio::sync::Notify,
    mode: AtomicUsize,
    authority: std::sync::OnceLock<Arc<Authority>>,
}
impl Mock {
    async fn respond(&self, request: Request) -> Response {
        let path = request.uri().path();
        let query = request.uri().query().unwrap_or_default();
        let authority = self.authority.get().unwrap();
        let ids: Vec<_> = query
            .split('&')
            .filter_map(|item| item.strip_prefix("id="))
            .collect();
        if path.starts_with("/api/") && ids.is_empty()
            || path.starts_with("/rest/search")
                && query.split('&').any(|part| part == "query=")
        {
            self.scans.fetch_add(1, SeqCst);
        }
        if path.starts_with("/rest/search") && query.contains("newerThan=") {
            return r#"<subsonic-response status="ok"><searchResult3><song><title>secret-value</title></song></searchResult3></subsonic-response>"#.into_response();
        }
        if path.starts_with("/rest/search") || path.starts_with("/api/") && ids.is_empty() {
            return request
                .headers()
                .get("accept-encoding")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("bypass")
                .to_owned()
                .into_response();
        }
        self.calls.fetch_add(1, SeqCst);
        match self.mode.load(SeqCst) {
            code @ (401 | 403) => {
                let status = StatusCode::from_u16(code as u16).unwrap();
                return (
                    status,
                    [
                        ("www-authenticate", "Bearer secret-value"),
                        ("x-leak", "secret-value"),
                    ],
                    "secret-value",
                )
                    .into_response();
            }
            70 => {
                let denial =
                    json!({"status":"failed","error":{"code":70,"message":"secret-value"}});
                return json!({"subsonic-response":denial})
                    .to_string()
                    .into_response();
            }
            1 if !ids.is_empty() => {
                authority.control.revoke().unwrap();
                self.mode.store(0, SeqCst);
            }
            2 if !ids.is_empty() => {
                authority
                    .control
                    .switch("other", || Some(authority.evidence.clone()))
                    .unwrap();
                self.mode.store(0, SeqCst);
            }
            3 if !ids.is_empty() => {
                self.reading.notify_one();
                tokio::time::sleep(Duration::from_millis(180)).await;
            }
            _ => (),
        }
        let rows: Vec<_> = ids
            .iter()
            .rev()
            .map(|id| {
                let row = authority.rows.iter().find(|row| row.key.id == *id).unwrap();
                let field = if row.key.kind == search_runtime::Kind::Song {
                    "title"
                } else {
                    "name"
                };
                match self.mode.load(SeqCst) {
                    4 => json!({"id":id,field:row.name}),
                    5 => json!({"id":id,field:row.name,"instance":"wrong"}),
                    6 => json!({"id":id,field:row.name,"musicFolderId":2}),
                    _ => json!({"id":id,field:row.name,"musicFolderId":1,"instance":row.instance}),
                }
            })
            .collect();
        if path.starts_with("/api/") {
            return json!(rows).to_string().into_response();
        }
        let mut root = json!({"status":"ok","serverVersion":"test"});
        match path {
            "/rest/getMusicFolders.view" => {
                root["musicFolders"] = json!({"musicFolder":[{"id":1}]})
            }
            "/rest/getSong.view" => root["song"] = rows[0].clone(),
            _ => panic!("unexpected path {path}"),
        }
        json!({"subsonic-response":root})
            .to_string()
            .into_response()
    }
}
struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn inspect(path: &std::path::Path) -> bool {
    let mut found = false;
    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        let kind = entry.file_type().unwrap();
        assert!(!kind.is_socket());
        if kind.is_dir() {
            found |= inspect(&entry.path())
        } else if entry.file_name() == "rids.bin" {
            found |= entry.metadata().unwrap().len() > 0;
        }
    }
    found
}
async fn send(addr: SocketAddr, path: &str, form: Option<&str>) -> (String, String) {
    let mut socket = TcpStream::connect(addr).await.unwrap();
    let method = if form.is_some() { "POST" } else { "GET" };
    let body = form.unwrap_or_default();
    socket.write_all(format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAccept-Encoding: gzip\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut data = String::new();
    tokio::time::timeout(Duration::from_secs(5), socket.read_to_string(&mut data))
        .await
        .unwrap()
        .unwrap();
    assert!(!data.contains("secret-value") && !data.contains("private:recording"));
    let (head, body) = data.split_once("\r\n\r\n").unwrap();
    (head.to_lowercase(), body.to_owned())
}
fn verify(rows: &Value, root: &std::path::Path) {
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 20);
    let ids: HashSet<_> = rows
        .iter()
        .map(|row| {
            let id = row["id"].as_str().unwrap();
            search_runtime::journal::hash(
                &fs::read(root.join("tracks").join(format!("{id}.wav"))).unwrap(),
            )
        })
        .collect();
    assert_eq!(ids.len(), 20);
    for title in ["焰之扉", "Meteor", "水の証", "望郷"] {
        assert!(rows.iter().any(|row| row["title"] == title));
    }
    for (position, row) in rows.iter().take(8).enumerate() {
        assert_eq!(
            row["id"].as_str().unwrap()[1..3].parse::<usize>().unwrap() >= 16,
            position % 2 == 1
        );
    }
}
#[tokio::main(worker_threads = 4)]
async fn main() {
    let temp = Temp(std::env::temp_dir().join(format!("nd-disk-{}", std::process::id())));
    fs::create_dir(&temp.0).unwrap();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", upstream.local_addr().unwrap());
    let authority = Arc::new(fixture::build(&temp.0, &url));
    assert!(inspect(&temp.0));
    let mock = Arc::new(Mock::default());
    assert!(mock.authority.set(authority.clone()).is_ok());
    let origin = mock.clone();
    let app = Router::new().fallback(move |request: Request| {
        let origin = origin.clone();
        async move { origin.respond(request).await }
    });
    let server = tokio::spawn(async move { axum::serve(upstream, app).await.unwrap() });
    let mut config = RuntimeConfig {
        libraries: [1].into(),
        stock_version: Some("test".into()),
        ..Default::default()
    };
    config.http.upstream = url.parse().unwrap();
    config.aliases.work_root = Some(temp.0.clone());
    let aliases = temp.0.join("custom.json");
    config.aliases.custom = Some(aliases.clone());
    let edge = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = edge.local_addr().unwrap();
    let (stop, drain) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(serve(edge, config, Some(authority.clone()), async move {
        let _ = drain.await;
    }));
    let get = |path: &'static str| send(addr, path, None);
    authority
        .control
        .refresh(|route| authority.probe(route))
        .unwrap();
    assert!(get("/readyz").await.0.contains("200"));
    let sub = "/rest/search3.view?query=%E9%AB%98%E8%BE%BEseed&songCount=20&f=json";
    let native =
        "/api/song?filter=%7B%22title%22%3A%22%E9%AB%98%E8%BE%BEseed%22%7D&_start=0&_end=20";
    overflow::check(&temp.0, &authority.rows).await;
    sealed::check(&temp.0, &url, &authority.rows, sub, &mock).await;
    sealed::transitions(&temp.0.join("transitions"), &url, &authority.rows, &mock).await;
    sealed::api_reprojection::check(&temp.0.join("api-reprojection"), &authority.rows).await;
    production::check(&temp.0, &url, &authority.rows, sub, native).await;
    production::wan::check(&temp.0, &authority.rows).await;
    let (head, body) = get(sub).await;
    assert!(
        head.contains("200") && body.contains("searchResult3"),
        "{head} {body}"
    );
    verify(
        &serde_json::from_str::<Value>(&body).unwrap()["subsonic-response"]["searchResult3"]
            ["song"],
        &temp.0,
    );
    mock.calls.store(0, SeqCst);
    let (head, body) = get(native).await;
    assert!(
        head.starts_with("http/1.1 200 ") && head.contains("x-total-count: 35"),
        "{head} {body} calls={} search_counts={}",
        mock.calls.load(SeqCst),
        serde_json::from_str::<Value>(&get("/statusz").await.1).unwrap()["search_counts"]
    );
    verify(&serde_json::from_str(&body).unwrap(), &temp.0);
    assert_eq!(mock.calls.load(SeqCst), 2);
    for kind in ["album", "artist"] {
        mock.calls.store(0, SeqCst);
        let (head, body) = send(addr, &format!("/api/{kind}?q=nimbus"), None).await;
        assert!(head.contains("x-total-count: 2"), "{head} {body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()[0]["id"],
            format!("{kind}-a")
        );
        assert_eq!(mock.calls.load(SeqCst), 2);
    }
    for version in [2, 3] {
        let path = format!("/rest/search{version}.view");
        let (_, body) = send(addr, &path, Some("query=Meteor&songCount=1")).await;
        assert!(
            body.contains(&format!("<searchResult{version}")) && body.contains("Meteor"),
            "{body}"
        );
    }
    assert!(
        get("/rest/search3.view?query=Meteor&musicFolderId=2&f=json")
            .await
            .1
            .contains("70")
    );
    for path in [
        "/rest/search3.view?query=test&f=jsonp",
        "/api/song?_start=0&_end=10",
    ] {
        assert_eq!(get(path).await.1, "gzip");
    }
    assert!(
        get("/rest/search3.view?query=Meteor&newerThan=1&p=secret-value")
            .await
            .0
            .contains("502")
    );
    for code in [401, 403, 70] {
        mock.mode.store(code, SeqCst);
        for path in [sub, native] {
            if code == 70 && path == native {
                continue;
            }
            mock.calls.store(0, SeqCst);
            let (head, body) = get(path).await;
            assert_eq!(mock.calls.load(SeqCst), 1);
            if code == 70 {
                assert!(body.contains("70"))
            } else {
                assert!(head.contains(&code.to_string()));
                if path == native {
                    assert_eq!(body, "denied")
                }
            }
        }
    }
    mock.mode.store(0, SeqCst);
    fs::write(aliases, r#"{"song_queries":{"LiveTrigger":["Meteor"]}}"#).unwrap();
    tokio::time::sleep(Duration::from_millis(2200)).await;
    for path in [
        "/api/song?q=LiveTrigger",
        "/rest/search3.view?query=LiveTrigger&songCount=1&f=json",
    ] {
        let (head, body) = get(path).await;
        assert!(body.contains("Meteor"), "{path} {head} {body}");
    }
    mock.mode.store(3, SeqCst);
    let mut cancelled = TcpStream::connect(addr).await.unwrap();
    cancelled
        .write_all(b"GET /api/song?q=Meteor HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), mock.reading.notified())
        .await
        .unwrap();
    assert!(authority.catalog.reader_counts().unwrap().0 > 0);
    drop(cancelled);
    tokio::time::sleep(Duration::from_millis(220)).await;
    assert_eq!(authority.catalog.reader_counts().unwrap(), (0, 0, 0));
    let (head, body) = get("/api/song?q=Meteor").await;
    assert!(!head.contains("200 ok") && !body.contains("Meteor"));
    assert_eq!(authority.catalog.reader_counts().unwrap(), (0, 0, 0));
    mock.mode.store(2, SeqCst);
    assert!(get(native).await.0.contains("503"));
    assert!(get("/readyz").await.0.contains("503"));
    authority
        .control
        .switch("sqlite", || Some(authority.evidence.clone()))
        .unwrap();
    authority
        .control
        .refresh(|route| authority.probe(route))
        .unwrap();
    mock.mode.store(1, SeqCst);
    assert!(get("/rest/search3.view?query=Meteor&songCount=1&f=json")
        .await
        .0
        .contains("503"));
    authority.control.refresh(|_| false).unwrap();
    assert!(get("/readyz").await.0.contains("503"));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    server.abort();
    assert_eq!(authority.catalog.reader_counts().unwrap(), (0, 0, 0));
    assert!(inspect(&temp.0));
    production::wan::cold_song_page(&temp.0, &authority.rows).await;
}
