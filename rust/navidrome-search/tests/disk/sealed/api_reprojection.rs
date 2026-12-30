use super::*;
use search_runtime::{journal, publish::PublishAuthority, SearchPlan, SearchSession};
use search_sidecar::wire::{Filter, Kind, SemanticMode};
use std::io::ErrorKind;

fn verify_reader(state: &Path, url: &str, generation: &Value, version: &str) {
    let index = state.join("index");
    let writer = PublishAuthority::open(
        state,
        journal::Source {
            key: "navidrome",
            url,
            user: "reader",
            index: index.to_str().unwrap(),
        },
        &journal::hash(b"navidrome-v3"),
        false,
        |scope| scope.libraries == ["1".to_owned()].into(),
    )
    .unwrap();
    let budget = Budget::default();
    let reader = writer.acquire(true, &budget).unwrap();
    let hits = reader
        .session()
        .search(
            SearchPlan {
                libraries: vec!["1".into()],
                kinds: vec![Kind::Song],
                q: "高达SEED".into(),
                filters: Filter {
                    ids: vec!["s18-0".into(), "s19-0".into()],
                    genres: vec![],
                    year_min: None,
                    year_max: None,
                },
                limit: 10,
                offset: 0,
                semantic_mode: SemanticMode::Off,
                diversity: Default::default(),
            },
            &budget,
        )
        .unwrap();
    assert_eq!(Some(hits.stamp.generation.as_str()), generation.as_str());
    assert_eq!(hits.stamp.kb_version, version);
    assert_eq!(
        hits.hits
            .iter()
            .map(|hit| hit.key.id.as_str())
            .collect::<HashSet<_>>(),
        ["s18-0", "s19-0"].into(),
    );
}

pub async fn check(root: &Path, source: &[Doc]) {
    fs::create_dir(root).unwrap();
    let mut docs = source.to_vec();
    let template = source
        .iter()
        .find(|doc| doc.key.kind == Kind::Song)
        .unwrap();
    for id in [
        "pin-zero",
        "pin-absent",
        "album-null-rid",
        "album-empty-rid",
    ] {
        let mut doc = template.clone();
        doc.key.id = id.into();
        doc.instance = id.into();
        doc.name = id.into();
        docs.push(doc);
    }
    let old = root.join("old");
    let new = root.join("new");
    let old_version = "a".repeat(64);
    let new_version = "b".repeat(64);
    let old_bindings = snapshot(&old, &docs, None);
    let new_bindings = snapshot(&new, &docs, Some(&new_version));
    let songs = Arc::new(docs.iter().filter(|doc| doc.key.kind == Kind::Song).map(|doc| {
        json!({"id":doc.key.id,"title":doc.name,"libraryId":1,"updatedAt":"2026-12-27T10:00:00Z",
            "genre":"Anime","year":2002,"durationMs":123456,"mbid":"mb","isrc":"isrc"})
    }).collect::<Vec<_>>());
    let calls = Arc::new(AtomicUsize::new(0));
    let requests = calls.clone();
    let router = Router::new().fallback(move |request: Request| {
        let songs = songs.clone();
        let requests = requests.clone();
        async move {
            requests.fetch_add(1, SeqCst);
            match request.uri().path() {
                "/auth/login" => {
                    json!({"token":"secret-value","instanceUuid":"fixture","idGeneration":1})
                        .to_string()
                        .into_response()
                }
                "/rest/getMusicFolders.view" => json!({"subsonic-response":{
                    "status":"ok","musicFolders":{"musicFolder":[{"id":1}]}
                }})
                .to_string()
                .into_response(),
                "/api/song" => (
                    [("x-total-count", songs.len().to_string())],
                    serde_json::to_string(&*songs).unwrap(),
                )
                    .into_response(),
                "/api/album" | "/api/artist" => ([("x-total-count", "0")], "[]").into_response(),
                path => panic!("unexpected API fixture request: {path}"),
            }
        }
    });
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream.local_addr().unwrap();
    let url = format!("http://{upstream_addr}");
    let server = tokio::spawn(async move { axum::serve(upstream, router).await.unwrap() });
    let state = root.join("state");
    let config = |snapshot: &Path, bindings: &Path, version: &str| {
        let mut config = RuntimeConfig {
            state: Some(state.clone()),
            libraries: [1].into(),
            stock_version: Some("test".into()),
            bindings: Some(bindings.to_owned()),
            ..Default::default()
        };
        config.aliases.work_root = Some(snapshot.to_owned());
        config.aliases.kb_version = Some(version.into());
        config.sync.mode = "api";
        config.sync.user = Some("reader".into());
        config.sync.password = Some("secret-value".into());
        config.sync.interval = Some(Duration::from_secs(120));
        config.http.upstream = url.parse().unwrap();
        config
    };
    let (addr, stop, task) = start_delta(config(&old, &old_bindings, &old_version)).await;
    let initial = wait_status(addr, |status| status["last_poll"] == "ok").await;
    assert_eq!(initial["kb_version"], old_version);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    assert_eq!(
        TcpStream::connect(upstream_addr).await.unwrap_err().kind(),
        ErrorKind::ConnectionRefused
    );
    assert!(calls.swap(0, SeqCst) > 0);
    let lease = state.join("api-authorization.json");
    let valid = fs::read(&lease).unwrap();
    assert!(!String::from_utf8_lossy(&valid).contains("secret-value"));
    let mut expired: Value = serde_json::from_slice(&valid).unwrap();
    expired["observed_at"] = 0.into();
    let mut mismatched: Value = serde_json::from_slice(&valid).unwrap();
    mismatched["scope"]["id_generation"] = "different".into();
    fs::remove_file(&lease).unwrap();
    fs::remove_dir_all(&old).unwrap();
    for (entry, reason) in [
        (None, "missing"),
        (Some(expired), "expired"),
        (Some(mismatched), "scope mismatch"),
    ] {
        if let Some(entry) = entry {
            fs::write(&lease, serde_json::to_vec(&entry).unwrap()).unwrap();
        }
        let (_, _stop, task) = start_delta(config(&new, &new_bindings, &new_version)).await;
        let error = tokio::time::timeout(Duration::from_secs(12), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert!(error.to_string().contains(reason), "{error}");
        assert_eq!(calls.load(SeqCst), 0);
    }

    fs::write(&lease, &valid).unwrap();
    let (addr, stop, task) = start_delta(config(&new, &new_bindings, &new_version)).await;
    let projected = wait_status(addr, |_| true).await;
    assert_ne!(projected["generation"], initial["generation"]);
    assert_eq!(projected["kb_version"], new_version);
    assert_eq!(projected["last_publish"], "local_reprojection");
    assert_eq!(projected["last_poll"], "idle");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(
        fs::read(lease).unwrap(),
        valid,
        "offline startup renewed its lease"
    );
    verify_reader(&state, &url, &projected["generation"], &new_version);
    assert_eq!(calls.load(SeqCst), 0);
}
