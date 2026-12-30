use super::*;

fn xml_rows(body: &str) -> Value {
    assert!(
        body.contains("status=\"ok\"") && body.contains("<searchResult3>"),
        "{body}"
    );
    let rows: Vec<_> = body
        .split("<song ")
        .skip(1)
        .map(|song| {
            let tag = song.split_once('>').unwrap().0;
            let attr = |field: &str| {
                tag.split_once(&format!("{field}=\""))
                    .unwrap()
                    .1
                    .split_once('"')
                    .unwrap()
                    .0
            };
            json!({"title":attr("title"),"id":attr("id")})
        })
        .collect();
    Value::Array(rows)
}
fn tamper(state: &Path, url: &str) {
    let open = || {
        PublishAuthority::open(
            state,
            Source {
                key: "navidrome",
                url,
                user: "local",
                index: state.join("index").to_str().unwrap(),
            },
            &hash(b"navidrome-v3"),
            false,
            |_| true,
        )
    };
    let active = open().unwrap().active().unwrap().unwrap();
    let gen = state
        .join("index/generations")
        .join(active.stamp.generation);
    for path in [
        gen.join("work_kb/rids.bin"),
        state.join(active.shadow_digest),
        gen.join("0.json"),
    ] {
        let time = fs::metadata(&path).unwrap().modified().unwrap();
        let mut data = fs::read(&path).unwrap();
        data[0] ^= 1;
        fs::write(&path, &data).unwrap();
        assert!(open().is_err(), "accepted {path:?}");
        data[0] ^= 1;
        fs::write(&path, &data).unwrap();
        fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(time)
            .unwrap();
        assert!(open().is_ok(), "restore {path:?}");
    }
}
pub async fn check(parent: &Path, rows: &[Doc]) {
    let root = parent.join("wan");
    fs::create_dir_all(root.join("tracks")).unwrap();
    let rows = rows.to_vec();
    for row in rows.iter().filter(|d| d.key.kind == Kind::Song) {
        let track = format!("tracks/{}.wav", row.key.id);
        fs::copy(parent.join(&track), root.join(track)).unwrap();
    }
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", upstream.local_addr().unwrap());
    let folder = publish(&root, &url, &rows);
    let rows = Arc::new(rows);
    let delay = Arc::new(AtomicUsize::new(0));
    let clock = delay.clone();
    let router=Router::new().fallback(move |r:Request|{
        let rows=rows.clone();
        let ms=clock.load(SeqCst);
        async move{
            tokio::time::sleep(Duration::from_millis(ms as u64)).await;
            let path=r.uri().path();
            let q=r.uri().query().unwrap_or_default();
            let ids:Vec<_>=q.split('&').filter_map(|pair|pair.strip_prefix("id=")).collect();
            if path.starts_with("/api/") && ids.is_empty(){
                let field=if path=="/api/song"{"title"}else{"name"};
                let filtered=q.contains(&format!("{field}=Wanted")) && q.contains("genre_id=x&genre_id=y") && q.contains("_start=128&_end=129");
                return json!([{"id":"result",field:if filtered{"Wanted"}else{"A-Lin"}}]).to_string();
            }
            let result:Vec<_>=ids.iter().map(|id|{
                let doc=rows.iter().find(|d|d.key.id==*id).unwrap();
                json!({"id":id,"instance":doc.instance,"title":doc.name,"artistId":"","albumId":"","artists":null,"details":{"gain":-0.25,"explicit":false,"tags":[]}})
            }).collect();
            if path.starts_with("/api/"){return json!(result).to_string()}
            let folders=path=="/rest/getMusicFolders.view";
            assert!(folders || path=="/rest/getSong.view","unexpected fallback {path}");
            if q.contains("f=xml"){
                let node=if folders{"<musicFolders><musicFolder id=\"1\"/></musicFolders>".into()}else{
                    format!(r#"<song id={} instance={} title={} isDir="false" artistId="" albumId=""/>"#,result[0]["id"],result[0]["instance"],result[0]["title"])
                };
                return format!(r#"<subsonic-response xmlns="http://subsonic.org/restapi" status="ok" serverVersion="test">{node}</subsonic-response>"#);
            }
            let mut frame=json!({"status":"ok","serverVersion":"test"});
            if folders{frame["musicFolders"]=json!({"musicFolder":[{"id":1}]})}else{frame["song"]=result[0].clone()}
            json!({"subsonic-response":frame}).to_string()
        }
    });
    let server = tokio::spawn(async move { axum::serve(upstream, router).await.unwrap() });
    let state = root.join("production");
    let mut config = RuntimeConfig {
        state: Some(state.clone()),
        wan: true,
        libraries: [1].into(),
        stock_version: Some("test".into()),
        ..Default::default()
    };
    config.http.upstream = url.parse().unwrap();
    config.aliases.work_root = Some(folder);
    let custom = root.join("wan-aliases.json");
    fs::write(&custom, r#"{"song_queries":{"LiveTrigger":["高达SEED"]}}"#).unwrap();
    config.aliases.custom = Some(custom);
    let edge = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = edge.local_addr().unwrap();
    let (stop, signal) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(serve(
        edge,
        config,
        None,
        async move { signal.await.unwrap() },
    ));
    assert!(send(addr, "/readyz", None).await.0.contains("200"));
    let status =
        || async { serde_json::from_str::<Value>(&send(addr, "/statusz", None).await.1).unwrap() };
    let baseline = status().await;
    assert_eq!(baseline["work_index_status"], "loaded", "{baseline}");
    assert_eq!(baseline["work_index_works"], 1);
    assert_eq!(baseline["work_index_aliases"], 0);
    assert!(baseline["rss_anon_kib"].is_u64() && baseline["rss_file_kib"].is_u64());
    for kind in ["song", "album", "artist"] {
        for key in ["q", "query", if kind == "song" { "title" } else { "name" }] {
            let path = format!("/api/{kind}?{key}=Wanted&genre_id=x&genre_id=y&_start=128&_end=129");
            let (head, body) = send(addr, &path, None).await;
            assert!(
                head.contains("200") && body.contains("Wanted") && !body.contains("A-Lin"),
                "{path} {head} {body}"
            );
        }
    }
    let before = status().await;
    let mut expected = None;
    for ms in [130, 250, 400] {
        delay.store(ms, SeqCst);
        for path in [
            "/rest/search3.view?query=%E9%AB%98%E8%BE%BEseed&songCount=20&f=json",
            "/rest/search3.view?query=%E9%AB%98%E8%BE%BEseed&songCount=20&f=xml",
            "/api/song?q=%E9%AB%98%E8%BE%BEseed&_end=20",
            "/rest/search3.view?query=LiveTrigger&songCount=20&f=json",
            "/rest/search3.view?query=LiveTrigger&songCount=20&f=xml",
            "/api/song?q=LiveTrigger&_end=20",
        ] {
            let (head, body) = send(addr, path, None).await;
            assert!(
                head.contains("200"),
                "{ms} {path} {head} {body} {}",
                status().await
            );
            let data = if path.ends_with("xml") {
                xml_rows(&body)
            } else if path.starts_with("/api") {
                serde_json::from_str(&body).unwrap()
            } else {
                let frame: Value = serde_json::from_str(&body).unwrap();
                assert_eq!(frame["subsonic-response"]["status"], "ok", "{frame}");
                frame["subsonic-response"]["searchResult3"]["song"].clone()
            };
            verify(&data, &root);
            let ids: Vec<_> = data
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v["id"].clone())
                .collect();
            assert_eq!(expected.get_or_insert(ids.clone()), &ids);
        }
    }
    let after = status().await;
    assert!(
        after["search_counts"]["extensions_merged"]
            .as_u64()
            .unwrap()
            > before["search_counts"]["extensions_merged"]
                .as_u64()
                .unwrap()
    );
    for (metric, n) in [
        ("native_enhanced", 6),
        ("subsonic_enhanced", 12),
        ("native_fallback", 0),
        ("subsonic_fallback", 0),
    ] {
        assert_eq!(
            after["search_counts"][metric].as_u64().unwrap()
                - before["search_counts"][metric].as_u64().unwrap(),
            n,
            "{metric}"
        );
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    server.abort();
    tamper(&state, &url);
}

// Reopen a published disk generation and make a song-only POST the first
// query. The cold authorization RTT alone would predict zero read slots.
pub async fn cold_song_page(parent: &Path, rows: &[Doc]) {
    let root = parent.join("wan-cold");
    fs::create_dir_all(root.join("tracks")).unwrap();
    for row in rows.iter().filter(|d| d.key.kind == Kind::Song) {
        let track = format!("tracks/{}.wav", row.key.id);
        fs::copy(parent.join(&track), root.join(track)).unwrap();
    }
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", upstream.local_addr().unwrap());
    let folder = publish(&root, &url, rows);
    let rows = Arc::new(rows.to_vec());
    let songs = Arc::new(AtomicUsize::new(0));
    let folders = Arc::new(AtomicUsize::new(0));
    let (reads, checks) = (songs.clone(), folders.clone());
    let router = Router::new().fallback(move |r: Request| {
        let rows = rows.clone();
        let reads = reads.clone();
        let checks = checks.clone();
        async move {
            let query = r.uri().query().unwrap();
            let mut frame = json!({"status":"ok","serverVersion":"test"});
            let xml = query.contains("f=xml");
            let node = match r.uri().path() {
                "/rest/getMusicFolders.view" => {
                    if checks.fetch_add(1, SeqCst) == 0 {
                        tokio::time::sleep(Duration::from_millis(850)).await;
                    }
                    frame["musicFolders"] = json!({"musicFolder":[{"id":1}]});
                    r#"<musicFolders><musicFolder id="1"/></musicFolders>"#.to_owned()
                }
                "/rest/getSong.view" => {
                    let n = reads.fetch_add(1, SeqCst);
                    let id = query.split('&').find_map(|p| p.strip_prefix("id=")).unwrap();
                    let doc = rows.iter().find(|row| row.key.id == id).unwrap();
                    tokio::time::sleep(Duration::from_millis(if n == 0 {1200} else {800})).await;
                    frame["song"] = json!({"id":id,"instance":doc.instance,"title":doc.name,"comment":"one\ntwo"});
                    format!(r#"<song id="{id}" instance="{}" title="{}" comment="one&#10;two"/>"#,doc.instance,doc.name)
                }
                path => panic!("unexpected fallback {path}"),
            };
            if xml {
                format!(r#"<subsonic-response status="ok" serverVersion="test">{node}</subsonic-response>"#)
            } else {
                json!({"subsonic-response":frame}).to_string()
            }
        }
    });
    let server = tokio::spawn(async move { axum::serve(upstream, router).await.unwrap() });
    for format in ["json", "xml"] {
        songs.store(0, SeqCst);
        folders.store(0, SeqCst);
        let mut config = RuntimeConfig {
            state: Some(root.join("production")),
            wan: true,
            libraries: [1].into(),
            stock_version: Some("test".into()),
            ..Default::default()
        };
        config.http.upstream = url.parse().unwrap();
        config.aliases.work_root = Some(folder.clone());
        let edge = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = edge.local_addr().unwrap();
        let (stop, signal) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(serve(
            edge,
            config,
            None,
            async move { signal.await.unwrap() },
        ));
        assert!(send(addr, "/readyz", None).await.0.contains("200"));
        let status = || async {
            serde_json::from_str::<Value>(&send(addr, "/statusz", None).await.1).unwrap()
                ["search_counts"]
                .clone()
        };
        let before = status().await;
        let form = format!(
            "query=%E9%AB%98%E8%BE%BEseed&songCount=20&artistCount=0&albumCount=0&f={format}"
        );
        let (head, body) = send(addr, "/rest/search3.view", Some(&form)).await;
        let after = status().await;
        assert!(head.starts_with("http/1.1 200 "), "{head} {body} {after}");
        let list = if format == "xml" {
            xml_rows(&body)
        } else {
            serde_json::from_str::<Value>(&body).unwrap()["subsonic-response"]["searchResult3"]
                ["song"]
                .clone()
        };
        verify(&list, &root);
        assert_eq!(songs.load(SeqCst), 35);
        assert_eq!(folders.load(SeqCst), 39);
        assert_eq!(
            after["subsonic_enhanced"].as_u64().unwrap(),
            before["subsonic_enhanced"].as_u64().unwrap() + 1
        );
        assert_eq!(after["subsonic_fallback"], before["subsonic_fallback"]);
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }
    server.abort();
}
