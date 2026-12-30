use super::*;
#[tokio::test]
async fn same_generation_approval_and_revocation() {
    for stage in 0..4 {
        let mut record = Approval {
            stamp: stamp(),
            key: EntityRef {
                kind: Kind::Song,
                id: "a".into(),
            },
            library: "1".into(),
            instance: "a".into(),
            shape: "private".into(),
            display: "Public".into(),
            aliases: vec!["Test".into()],
        };
        if stage == 1 {
            record.aliases.clear()
        }
        if stage == 2 {
            record.stamp.authorization_epoch = AuthEpoch(2)
        }
        let harness = Harness::new(
            Fake {
                count: 1,
                approvals: Arc::from([record]),
                revoke: stage == 3,
                ..Default::default()
            },
            vec![1],
        )
        .await;
        for _ in 0..2 {
            harness.push(reply(
                200,
                r#"[{"id":"a","title":"hidden token:fixture","libraryId":1}]"#,
            ))
        }
        let result = harness.run(SONG, "q=test").await;
        assert_eq!(result.status(), if stage == 0 { 200 } else { 503 });
        let text = body(result).await;
        assert_eq!(text.contains("Public"), stage == 0);
        assert!(!text.contains("fixture"))
    }
}
#[tokio::test]
async fn router_and_cookie_isolation() {
    use hyper_util::{client::legacy::Client, rt::TokioExecutor};
    let harness = fixture(1).await;
    let hook = NativeHook::new(
        harness.hook.source.clone(),
        &harness.config,
        vec![1],
        vec![Kind::Song],
        false,
    );
    let app = crate::http::router(harness.config.clone(), hook).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = Client::builder(TokioExecutor::new()).build_http::<Body>();
    for (path, cookie) in [("song/", "first"), ("song", "second"), ("artist", "third")] {
        for _ in 0..if path == "artist" { 1 } else { 2 } {
            harness.push(reply(200, rows("title", 1)))
        }
        let request = Request::get(format!(
            "http://{address}/api/{path}?filter=%7B%22q%22%3A%22test%22%2C%22year%22%3A2000%7D"
        ))
        .header("cookie", cookie)
        .body(Body::empty())
        .unwrap();
        let result = client.request(request).await.unwrap();
        assert_eq!(result.status(), 200);
        let _data = to_bytes(Body::new(result.into_body()), 4096).await.unwrap();
        let mut log = harness.seen.lock().unwrap();
        assert_eq!(log.len(), if path == "artist" { 1 } else { 2 });
        for (uri, headers) in log.drain(..) {
            assert_eq!(headers["cookie"], cookie);
            assert_eq!(uri.contains("_filters="), path != "artist");
        }
    }
    assert_eq!(harness.fake.calls.load(SeqCst), 2);
    server.abort()
}
struct Pending;
impl axum::body::HttpBody for Pending {
    type Data = axum::body::Bytes;
    type Error = std::io::Error;
    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        std::task::Poll::Pending
    }
}
#[tokio::test]
async fn auth_body_deadline() {
    let mut harness = fixture(0).await;
    Arc::get_mut(&mut harness.hook).unwrap().timeout = Duration::from_millis(120);
    harness.push(reply(403, Body::new(Pending)));
    let result = harness.run(SONG, "q=test").await;
    assert_eq!(result.status(), 403);
    assert!(body(result).await.is_empty());
    assert_eq!(harness.seen.lock().unwrap().len(), 1);
}

async fn fixture(count: usize) -> Harness {
    Harness::new(
        Fake {
            count,
            ..Default::default()
        },
        vec![1],
    )
    .await
}
#[tokio::test]
async fn bounds_and_windows() {
    for (count, visible, start, end, enhanced) in [
        (64, 64, 63, 64, true),
        (128, 128, 127, 128, true),
        (129, 128, 127, 128, true),
        (129, 127, 127, 128, false),
        (129, 19, 0, 20, false),
        (129, 20, 0, 20, true),
        (12, 9, 10, 20, true),
        (37, 37, 0, 10, true),
    ] {
        let harness = fixture(count).await;
        let batches = count.min(128).div_ceil(64);
        for _ in 0..2 {
            for i in 0..batches {
                harness.push(reply(
                    200,
                    rows_for("title", i * 64..visible.min((i + 1) * 64)),
                ))
            }
        }
        if !enhanced {
            harness.push(reply(200, "[]"))
        }
        let result = harness
            .run(SONG, &format!("q=test&_start={start}&_end={end}"))
            .await;
        assert_eq!(result.status(), 200);
        if enhanced {
            assert_eq!(result.headers()["x-total-count"], visible.to_string());
            let Value::Array(items) = Value::parse(&body(result).await).unwrap() else {
                panic!()
            };
            assert_eq!(items.len(), visible.min(end).saturating_sub(start))
        }
        let log = harness.seen.lock().unwrap();
        assert_eq!(log.len(), batches * 2 + usize::from(!enhanced));
        assert_eq!(log[0].0.matches("id=").count(), count.min(64));
        for i in 0..batches {
            assert_eq!(log[i].0, log[i + batches].0)
        }
    }
    for raw in [
        "q=test&_start=128&_end=129",
        "q=test&library_id=2",
        "q=test&id=absent",
    ] {
        let harness = fixture(1).await;
        harness.push(reply(200, "[]"));
        let result = harness.run(SONG, raw).await;
        assert_eq!(result.status(), 200);
        assert_eq!(
            harness.fake.calls.load(SeqCst),
            usize::from(raw.ends_with("absent"))
        );
        assert_eq!(harness.seen.lock().unwrap()[0].0, format!("{SONG}?{raw}"));
    }
}

#[tokio::test]
async fn empty_and_auth_terminal() {
    for (cut, raw, keep) in [
        (false, "q=test", true),
        (false, "q=test&library_id=1", false),
        (true, "q=test", false),
    ] {
        let harness = Harness::new(
            Fake {
                cut,
                ..Default::default()
            },
            vec![1],
        )
        .await;
        harness.push(reply(200, "[]"));
        let result = harness.run(SONG, raw).await;
        if keep {
            assert_eq!(result.headers()["x-total-count"], "0")
        }
        assert_eq!(body(result).await, "[]");
        let seen = harness.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0 == "/api/keepalive/", keep)
    }
    for code in [401, 403] {
        for stage in 0..3 {
            for huge in [false, true] {
                let harness = fixture(usize::from(stage > 0)).await;
                if stage == 2 {
                    harness.push(reply(200, rows("title", 1)))
                }
                harness.push(reply(
                    code,
                    if huge {
                        "x".repeat(2097153)
                    } else {
                        "denied".into()
                    },
                ));
                let result = harness.run(SONG, "q=test").await;
                assert_eq!(result.status(), code);
                assert_eq!(body(result).await, if huge { "" } else { "denied" });
                assert_eq!(harness.seen.lock().unwrap().len(), stage.max(1));
                assert_eq!(harness.fake.live.load(SeqCst), 0)
            }
        }
    }
}
#[tokio::test]
async fn inconsistent_second_read() {
    let initial = r#"[{"id":"a","title":"same","libraryId":1,"artists":[{"id":"p","role":"main"}]},{"id":"z","title":"same","libraryId":1}]"#;
    for changed in [
        initial.replace("same", "changed"),
        initial.replace("main", "featured"),
        initial.replace("libraryId\":1", "libraryId\":2"),
        "[]".into(),
        format!(
            "[{},{}]",
            &initial[initial.find("},{").unwrap() + 2..initial.len() - 1],
            &initial[1..=initial.find("},{").unwrap()]
        ),
    ] {
        let harness = fixture(2).await;
        harness.push(reply(200, initial));
        harness.push(reply(200, changed));
        harness.push(reply(200, "[]"));
        assert_eq!(
            body(harness.run(SONG, "q=test&_sort=relevance&_order=ASC").await).await,
            "[]"
        );
        let log = harness.seen.lock().unwrap();
        assert_eq!(log.len(), 3);
        assert_eq!(log[2].0, "/api/song?q=test")
    }
    let harness = fixture(1).await;
    let row = r#"{"title":"same","id":"a","libraryId":1}"#;
    harness.push(reply(200, format!("[{row},{row}]")));
    harness.push(reply(200, rows("title", 1)));
    let result = harness.run(SONG, "q=test").await;
    assert_eq!(result.headers()["x-total-count"], "1");
    assert_eq!(harness.seen.lock().unwrap().len(), 2);
}
#[tokio::test]
async fn safety_rejection() {
    for row in [
        r#"{"id":"x","title":"x","libraryId":1}"#,
        r#"{"id":"a","title":"x","libraryId":2}"#,
        r#"{"id":"a","title":"x","libraryId":1,"library_id":2}"#,
        r#"{"id":"a","title":"x"}"#,
        r#"{"id":"a","title":"x","libraryId":1,"libraries":[]}"#,
        r#"{"id":"a","title":"x","libraryId":1,"libraryIds":[1]}"#,
        r#"{"id":"a","title":"x","libraryId":1,"artists":[{"id":"p","role":"\u0010"}]}"#,
        r#"{"id":"a","title":"x token:fixture","libraryId":1}"#,
        r#"{"id":"a","title":"x","libraryId":1},{"id":"a","title":"y","libraryId":1}"#,
    ] {
        let harness = fixture(1).await;
        harness.push(reply(200, format!("[{row}]")));
        let result = harness.run(SONG, "q=test").await;
        assert_eq!(result.status(), 503);
        assert!(body(result).await.is_empty());
        assert_eq!(harness.seen.lock().unwrap().len(), 1);
    }
    for (path, libraries, row, allowed) in [
        ("/api/artist", vec![1], r#"[{"id":"a","name":"x"}]"#, true),
        (
            "/api/artist",
            vec![1, 2],
            r#"[{"id":"a","name":"x"}]"#,
            false,
        ),
        ("/api/album", vec![1], r#"[{"id":"a","name":"x"}]"#, false),
        (
            "/api/album",
            vec![1],
            r#"[{"id":"a","name":"x","libraryId":1,"other":{"nested":"\u0010"}}]"#,
            true,
        ),
        (
            "/api/album",
            vec![1],
            r#"[{"id":"a","name":"x","libraryId":1,"artistId":"\u0010"}]"#,
            false,
        ),
    ] {
        let harness = Harness::new(
            Fake {
                count: 1,
                ..Default::default()
            },
            libraries,
        )
        .await;
        harness.push(reply(200, row));
        harness.push(reply(200, row));
        let result = harness.run(path, "q=test").await;
        assert_eq!(result.status(), if allowed { 200 } else { 503 });
        assert!(!body(result).await.contains("nested"))
    }
}
#[tokio::test]
async fn rank_and_commit() {
    for stage in 0..3 {
        let harness = Harness::new(
            Fake {
                count: 1,
                invalid: stage == 0,
                fold: stage == 1,
                stale: stage == 2,
                ..Default::default()
            },
            vec![1],
        )
        .await;
        for _ in 0..2 {
            harness.push(reply(200, rows("title", 1)))
        }
        assert_eq!(harness.run(SONG, "q=test").await.status(), 503);
        assert_eq!(harness.fake.live.load(SeqCst), 0);
        assert_eq!(
            harness.seen.lock().unwrap().len(),
            if stage == 2 { 2 } else { 1 }
        );
    }
}
#[tokio::test]
async fn cancellation_releases_both_reads() {
    for stage in 1..=2 {
        let harness = fixture(1).await;
        if stage == 2 {
            harness.push(reply(200, rows("title", 1)))
        }
        {
            let request = harness.run(SONG, "q=test");
            tokio::pin!(request);
            tokio::select! {_=&mut request=>panic!(),_=async{while harness.seen.lock().unwrap().len()!=stage{tokio::task::yield_now().await}}=>()}
        }
        assert_eq!(harness.fake.live.load(SeqCst), 0);
        assert_eq!(harness.hook.slots.available_permits(), 4);
        assert_eq!(harness.fake.checks.load(SeqCst), 0)
    }
}
#[tokio::test]
async fn t30() {
    let budget = Budget::default();
    let start = budget.hard_deadline() - Budget::HARD;
    assert_eq!(
        budget.expand_deadline(start),
        start + Duration::from_millis(35)
    );
    assert_eq!(
        budget.expand_deadline(start + Budget::SOFT),
        start + Budget::SOFT
    );
    let aliases = AliasSnapshot::default();
    assert!(!aliases.plan("gundamAB", &[Kind::Song]).is_empty());
    let harness = Harness::new(
        Fake {
            count: 1,
            delay: true,
            ..Default::default()
        },
        vec![1],
    )
    .await;
    for _ in 0..2 {
        harness.push(reply(200, rows("title", 1)))
    }
    let result = harness.run(SONG, "q=gundamAB").await;
    assert_eq!(result.headers()["x-total-count"], "1");
    assert_eq!(harness.fake.extensions.load(SeqCst), 1);
    tokio::time::sleep(Duration::from_millis(140)).await;
    assert_eq!(harness.fake.live.load(SeqCst), 0);
    assert_eq!(harness.hook.optional.available_permits(), 1)
}

#[tokio::test]
async fn nested_credentials_never_reach_native_output() {
    for meta in [
        r#"{"password":"fixture"}"#,
        r#"[{"nested":{"SeCrEt":"fixture"}}]"#,
        r#"[{"access_token":"fixture"}]"#,
        r#"{"cookie":"fixture"}"#,
        r#"{"authorization":"fixture"}"#,
        r#"{"salt":1}"#,
        r#"{"bad\u0001key":"fixture"}"#,
        r#"{"label":"token:fixture"}"#,
    ] {
        let row = format!(r#"[{{"id":"a","title":"x","libraryId":1,"meta":{meta}}}]"#);
        let harness = fixture(1).await;
        for _ in 0..2 {
            harness.push(reply(200, row.clone()));
        }
        let result = harness.run(SONG, "q=test").await;
        assert_eq!(result.status(), 503);
        assert!(body(result).await.is_empty());
        assert_eq!(harness.seen.lock().unwrap().len(), 1);
    }
}

struct GenerationGuard(Arc<AtomicUsize>);
impl Drop for GenerationGuard {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}
struct GenerationSource {
    fixture: Fixture,
    releases: Arc<AtomicUsize>,
    rotate: bool,
}
impl Backend for GenerationSource {
    type Session = Session;
    type CommitGuard<'guard> = GenerationGuard;
    fn ready(&self) -> bool {
        true
    }
    fn acquire(&self, budget: &Budget) -> Result<Session, SearchError> {
        self.fixture.acquire(budget)
    }
    fn aliases(&self) -> Arc<AliasSnapshot> {
        self.fixture.aliases()
    }
    fn approvals(&self, stamp: &ReadStamp) -> Result<Arc<[Approval]>, SearchError> {
        self.fixture.approvals(stamp)
    }
    fn commit_guard(
        &self,
        _: &ReadStamp,
        _: &[EntityRef],
        _: &[Approval],
    ) -> Result<GenerationGuard, SearchError> {
        if self.rotate && self.releases.load(SeqCst) != 0 {
            return Err(SearchError::Stale);
        }
        Ok(GenerationGuard(self.releases.clone()))
    }
}
#[tokio::test]
async fn generation_change_after_worker_prevents_header_commit() {
    for rotate in [true, false] {
        let harness = fixture(1).await;
        let releases = Arc::new(AtomicUsize::new(0));
        let hook = NativeHook::new(
            Arc::new(GenerationSource {
                fixture: Fixture(harness.fake.clone()),
                releases: releases.clone(),
                rotate,
            }),
            &harness.config,
            vec![1],
            vec![Kind::Song],
            false,
        );
        for _ in 0..2 {
            harness.push(reply(200, rows("title", 1)));
        }
        let search = Search {
            endpoint: Endpoint::Song,
            mode: Mode::Ids,
            term: "test".into(),
            params: params("q=test"),
            form: vec![],
            libraries: vec![],
            deadline: tokio::time::Instant::now() + Duration::from_secs(2),
        };
        let request = Request::get("/api/song?q=test")
            .body(Body::empty())
            .unwrap();
        let result = hook.handle(search, request, harness.pool.clone()).await;
        assert_eq!(result.status(), if rotate { 503 } else { 200 });
        assert_eq!(result.headers().contains_key("x-total-count"), !rotate);
        assert_eq!(releases.load(SeqCst), 1);
        assert_eq!(body(result).await.is_empty(), rotate);
        assert_eq!(releases.load(SeqCst), if rotate { 1 } else { 2 });
        assert_eq!(harness.seen.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn fallback_errors_discard_upstream_credentials() {
    for (status, data) in [
        (500, "token:fixture"),
        (502, "caller=1"),
        (400, r#"{"password":"fixture"}"#),
    ] {
        let harness = fixture(1).await;
        harness.push(reply(status, data));
        let result = harness.run(SONG, "q=test&_start=128&_end=129").await;
        assert_eq!(result.status(), status);
        assert!(body(result).await.is_empty());
        assert_eq!(harness.seen.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn auth_denials_discard_upstream_credentials_without_fallback() {
    for (count, status, data) in [
        (1, 403, "token:fixture"),
        (0, 401, "caller=1"),
        (1, 401, "fixture"),
        (0, 403, r#"{"password":"fixture"}"#),
    ] {
        let harness = fixture(count).await;
        harness.push(reply(status, data));
        let result = harness.run(SONG, "q=test").await;
        assert_eq!(result.status(), status);
        assert_eq!(result.headers()["content-length"], "0");
        assert!(body(result).await.is_empty());
        let seen = harness.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0 == "/api/keepalive/", count == 0);
    }
}

#[tokio::test]
async fn parity_artist_scope_without_subsonic_probe() {
    for (libs, nested, status) in [
        (vec![1], 1, 200),
        (vec![1, 2], 1, 503),
        (vec![], 1, 503),
        (vec![1], 2, 503),
    ] {
        let h = Harness::new(Fake::default(), vec![1]).await;
        let hook = NativeHook::new(
            Arc::new(SingleIndex),
            &h.config,
            libs,
            vec![Kind::Artist],
            false,
        );
        for _ in 0..2 {
            h.push(reply(
                200,
                serde_json::json!([{"id":"a","name":"test","meta":{"libraryId":nested}}])
                    .to_string(),
            ));
        }
        let mut req = Request::get("/api/artist?q=test")
            .header("x-nd-authorization", "Bearer verified-caller")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut()
            .insert(crate::http::NativeScope::Upstream);
        let r = hook
            .handle(
                Search {
                    endpoint: Endpoint::Artist,
                    mode: Mode::Ids,
                    term: "test".into(),
                    params: params("q=test"),
                    form: vec![],
                    libraries: vec![],
                    deadline: tokio::time::Instant::now() + Duration::from_secs(2),
                },
                req,
                h.pool.clone(),
            )
            .await;
        assert_eq!(r.status(), status);
        let log = h.seen.lock().unwrap();
        assert_eq!(log.len(), if status == 200 { 2 } else { 1 });
        assert!(log
            .iter()
            .all(|(uri, _)| uri.starts_with("/api/artist") && uri.contains("id=a")));
    }
}

#[tokio::test]
async fn parity_optional_song_and_relation_safety() {
    for (comment, status) in [
        ("ordinary", 200),
        ("fixture", 503),
        ("control\u{7}", 503),
        ("token:private", 503),
    ] {
        let h = fixture(1).await;
        let row=serde_json::json!([{"id":"a","title":"test","libraryId":1,"lyrics":"歌".repeat(2500),"comment":comment,"path":"普通/歌曲","albumId":23,"artistId":"45","artists":[{"id":45,"role":null},{"id":"46"}],"extension":{"colorToken":"blue"}}]).to_string();
        for _ in 0..2 {
            h.push(reply(200, row.clone()));
        }
        let response = h.run(SONG, "q=test").await;
        assert_eq!(response.status(), status, "{comment}");
        if status == 200 {
            assert!(body(response).await.contains("colorToken"))
        }
    }
}

#[tokio::test]
async fn song_credential_suffixes_and_music_keys() {
    for (key, status) in [
        ("db_password", 503),
        ("myToken", 503),
        ("api_key", 503),
        ("client_secret", 503),
        ("colorToken", 503),
        ("userPasswd", 503),
        ("userSalt", 503),
        ("myCookie", 503),
        ("httpAuthorization", 503),
        ("clientAuth", 503),
        ("userCredential", 503),
        ("myAccessKey", 503),
        ("mySecretKey", 503),
        ("myPrivateKey", 503),
        ("mySessionId", 503),
        ("mySessionToken", 503),
        ("key", 200),
        ("initialKey", 200),
        ("sortKey", 200),
        ("lyrics", 200),
    ] {
        let h = fixture(1).await;
        let row=serde_json::json!([{"id":"a","title":"test","libraryId":1,"extension":{(key):"ordinary"}}]).to_string();
        for _ in 0..2 {
            h.push(reply(200, row.clone()));
        }
        let response = h.run(SONG, "q=test").await;
        assert_eq!(response.status(), status, "{key}");
        if status == 200 {
            assert!(body(response).await.contains(key));
        }
    }
}

#[tokio::test]
async fn song_fallback_allows_only_public_extension_fields() {
    for (key, status) in [
        ("colorToken", 200),
        ("db_password", 503),
        ("myToken", 503),
        ("api_key", 503),
        ("client_secret", 503),
    ] {
        let h = fixture(1).await;
        let row = serde_json::json!([{"extension":{(key):"blue"}}]).to_string();
        h.push(reply(200, row.clone()));
        let response = h.run(SONG, "q=test&_start=128&_end=129").await;
        assert_eq!(response.status(), status, "{key}");
        if status == 200 {
            assert_eq!(body(response).await, row);
        }
    }
}

#[tokio::test]
async fn song_credentials_and_shape_fail_closed_at_each_read() {
    use serde_json::json;
    for (secret, extension, nested) in [
        ("other", json!({"colorToken":"blue"}), true),
        ("123456", json!({"label":123456}), false),
        ("123456", json!({"label":123456.0}), false),
        ("blue", json!({"label":"shade blue"}), false),
        ("blue", json!({"colorToken":"blue"}), false),
        ("blue", json!({"myToken":"other"}), false),
    ] {
        for (raw, reads) in [
            ("q=test&_start=128&_end=129", 1),
            ("q=test", 1),
            ("q=test", 2),
        ] {
            let h = fixture(1).await;
            if reads == 2 {
                h.push(reply(200, r#"[{"id":"a","title":"test","libraryId":1,"extension":{"colorToken":"green"}}]"#));
            }
            let row = json!([{"id":"a","title":"test","libraryId":1,"extension":extension}]);
            let data = if nested { json!([row]) } else { row };
            h.push(reply(200, data.to_string()));
            h.push(reply(200, "[]"));
            let search = Search {
                endpoint: Endpoint::Song,
                mode: Mode::Ids,
                term: "test".into(),
                params: params(raw),
                form: vec![],
                libraries: vec![],
                deadline: tokio::time::Instant::now() + Duration::from_secs(2),
            };
            let request = Request::get(format!("{SONG}?{raw}"))
                .header("authorization", format!("Bearer {secret}"))
                .body(Body::empty())
                .unwrap();
            let response = h.hook.handle(search, request, h.pool.clone()).await;
            assert_eq!(response.status(), 503, "{raw} {reads} {data}");
            assert_eq!(h.seen.lock().unwrap().len(), reads, "{raw} {data}");
        }
    }
}

async fn bearer_song(h: &Harness, query: &str, secret: &str) -> Response {
    let hook = NativeHook::new(
        h.hook.source.clone(),
        &h.config,
        vec![1],
        vec![Kind::Song],
        false,
    );
    let app = crate::http::router(h.config.clone(), hook).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        upstream: format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap(),
        ..h.config.clone()
    };
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let request = Request::get(format!("{SONG}?{query}"))
        .header("authorization", format!("Bearer {secret}"))
        .body(Body::empty())
        .unwrap();
    let response = Pool::new(config).unwrap().forward(request).await;
    server.abort();
    response
}

const DEEP: &str = "q=test&_start=128&_end=129";
const PERCENT: &str = "_filters=%7B%22title%22%3A%22100%25real%22%7D&_start=128&_end=129";

#[tokio::test]
async fn unparsed_filters_still_validate_the_fallback() {
    let h = fixture(1).await;
    h.push(reply(200, r#"[[{"extension":{"colorToken":"blue"}}]]"#));
    let response = bearer_song(&h, PERCENT, "other").await;
    assert_eq!(response.status(), 503);
    assert!(body(response).await.is_empty());
    assert_eq!(h.seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn forwarded_headers_drop_every_echoing_value() {
    for (query, count, status, reads) in [
        (DEEP, 1, 200, 1),
        (PERCENT, 1, 200, 1),
        ("q=test", 0, 200, 1),
        ("q=test", 1, 200, 2),
        ("q=test", 1, 403, 1),
    ] {
        let h = fixture(count).await;
        let data = if reads == 2 {
            h.push(reply(200, rows("title", 1)));
            rows("title", 1)
        } else {
            "[]".into()
        };
        let mut upstream = reply(status, data);
        for value in ["ordinary", "shade blue"] {
            upstream
                .headers_mut()
                .append("x-fixture", value.parse().unwrap());
        }
        h.push(upstream);
        let response = bearer_song(&h, query, "blue").await;
        assert_eq!(response.status(), status);
        assert!(!response.headers().contains_key("x-fixture"));
        assert_eq!(h.seen.lock().unwrap().len(), reads);
    }
}

#[tokio::test]
async fn exact_credential_tokens_stop_at_the_offending_read() {
    let label = |value: &str| {
        format!(r#"[{{"id":"a","title":"test","libraryId":1,"extension":{{"label":{value}}}}}]"#)
    };
    for (secret, raw) in [
        ("123", "123"),
        ("7", "7"),
        ("a-b", r#""shade a-b""#),
        ("9007199254740993", "9.007199254740993e15"),
        ("-0.00123", "-1.23E-3"),
    ] {
        for (query, reads) in [(DEEP, 1), ("q=test", 1), ("q=test", 2)] {
            let h = fixture(1).await;
            if reads == 2 {
                h.push(reply(200, label("456")));
            }
            h.push(reply(200, label(raw)));
            h.push(reply(200, "[]"));
            let response = bearer_song(&h, query, secret).await;
            assert_eq!(response.status(), 503, "{query} {reads} {raw}");
            assert_eq!(h.seen.lock().unwrap().len(), reads, "{query} {raw}");
        }
    }
}

#[test]
fn decimal_echo_compares_original_and_exact_expansion() {
    for (number, secret, expected) in [
        ("9.007199254740993e15", "9007199254740992", false),
        ("1.2300E+2", "1.2300E+2", true),
        ("1.2300E+2", "123.00", true),
        ("0.001234e+6", "1234", true),
        ("1.234500e-2", "0.012345", true),
        ("1e-999999999999999999999999", "123", true),
    ] {
        assert_eq!(number_echo(number, &[secret.into()]), expected, "{number}");
    }
}

#[tokio::test]
async fn oversized_second_read_cannot_trigger_text_fallback() {
    let h = fixture(1).await;
    let first = r#"[{"id":"a","title":"test","libraryId":1,"extension":{"colorToken":"green"}}]"#;
    h.push(reply(200, first));
    h.push(reply(
        200,
        format!("{}{}", " ".repeat(2 << 20), first.replace("green", "blue")),
    ));
    h.push(reply(200, "[]"));
    let response = bearer_song(&h, "q=test", "blue").await;
    assert_eq!(response.status(), 503);
    let log = h.seen.lock().unwrap();
    assert_eq!(log.len(), 2);
    assert_eq!(log[0].0, log[1].0);
}

#[tokio::test]
async fn native_response_headers_filter_names_and_values_with_or_without_hook() {
    let mut leaked = vec![];
    for query in ["q=test&unused=1", DEEP] {
        let h = fixture(1).await;
        let mut upstream = reply(200, "[]");
        for (name, value) in [
            ("x-fixture", "shade blue"),
            ("x-fixture-blue", "ordinary"),
            ("x-ordinary", "ordinary"),
        ] {
            upstream.headers_mut().insert(name, value.parse().unwrap());
        }
        h.push(upstream);
        let response = bearer_song(&h, query, "blue").await;
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["x-ordinary"], "ordinary");
        for name in ["x-fixture", "x-fixture-blue"] {
            if response.headers().contains_key(name) {
                leaked.push((query, name));
            }
        }
        assert_eq!(body(response).await, "[]");
        assert_eq!(h.seen.lock().unwrap().len(), 1);
    }
    assert!(leaked.is_empty(), "{leaked:?}");
}

#[tokio::test]
async fn native_boolean_echo_stops_fallback_and_both_hydration_reads() {
    for secret in ["true", "false"] {
        for (query, reads) in [(DEEP, 1), ("q=test", 1), ("q=test", 2)] {
            let h = fixture(1).await;
            if reads == 2 {
                h.push(reply(200, rows("title", 1)));
            }
            let data = format!(
                r#"[{{"id":"a","title":"test","libraryId":1,"extension":{{"label":{secret}}}}}]"#
            );
            h.push(reply(200, data));
            h.push(reply(200, "[]"));
            let response = bearer_song(&h, query, secret).await;
            assert_eq!(response.status(), 503, "{query} {reads} {secret}");
            assert_eq!(h.seen.lock().unwrap().len(), reads);
        }
    }
}

#[tokio::test]
async fn short_cookie_flag_allows_deep_page_library_id() {
    let h = fixture(1).await;
    let data = r#"[{"id":"a","title":"test","libraryId":1}]"#;
    h.push(reply(200, data));
    let response = h.run(SONG, DEEP).await;
    assert_eq!(response.status(), 200);
    assert_eq!(body(response).await, data);
    assert_eq!(h.seen.lock().unwrap()[0].1["cookie"], "caller=1");

    let mut headers = axum::http::HeaderMap::new();
    headers.insert("cookie", "caller=12; session=123".parse().unwrap());
    assert_eq!(transport::secrets(&headers), ["123"]);
}

#[tokio::test]
async fn native_passthrough_keeps_unrelated_set_cookie_after_echo() {
    let h = fixture(1).await;
    let session = "session=newvalue; Path=/";
    let upstream = Response::builder()
        .header("set-cookie", "theme=dark; Path=/")
        .header("set-cookie", session)
        .body(Body::from("[]"))
        .unwrap();
    h.push(upstream);
    let hook = NativeHook::new(
        h.hook.source.clone(),
        &h.config,
        vec![1],
        vec![Kind::Song],
        false,
    );
    let app = crate::http::router(h.config.clone(), hook).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        upstream: format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap(),
        ..h.config.clone()
    };
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let request = Request::get(format!("{SONG}?q=test&unused=1"))
        .header("cookie", "theme=dark")
        .body(Body::empty())
        .unwrap();
    let response = Pool::new(config).unwrap().forward(request).await;
    server.abort();
    assert_eq!(response.status(), 200);
    assert_eq!(h.seen.lock().unwrap()[0].1["cookie"], "theme=dark");
    let mut cookies = response.headers().get_all("set-cookie").iter();
    assert_eq!(cookies.next().unwrap(), session);
    assert!(cookies.next().is_none());
}

#[tokio::test]
async fn window_pages_verify_each_shard_before_global_pagination() {
    for (path, field) in [
        (SONG, "title"),
        ("/api/artist", "name"),
        ("/api/album", "name"),
    ] {
        for (count, visible, start, end, truncated) in [
            (100, 100, 0, 100, false),
            (128, 128, 0, 128, false),
            (129, 128, 0, 100, true),
            (129, 128, 0, 500, true),
            (129, 103, 90, 500, true),
        ] {
            let h = fixture(count).await;
            for _ in 0..2 {
                h.push(reply(200, rows(field, 64)));
                h.push(reply(200, rows_for(field, 64..visible)));
            }
            let r = h
                .run(path, &format!("q=test&_start={start}&_end={end}"))
                .await;
            assert_eq!(r.status(), 200);
            assert_eq!(r.headers()["x-total-count"], visible.to_string());
            assert_eq!(
                r.headers()
                    .get("x-search-truncated")
                    .map(|v| v.to_str().unwrap()),
                truncated.then_some("true")
            );
            let page: Vec<serde_json::Value> = serde_json::from_str(&body(r).await).unwrap();
            assert_eq!(page.len(), visible.min(end) - start);
            for (i, row) in page.iter().enumerate() {
                assert_eq!(row["id"], id(start + i));
            }
            let log = h.seen.lock().unwrap();
            assert_eq!(log.len(), 4);
            for (i, (uri, headers)) in log.iter().enumerate() {
                assert_eq!(headers["authorization"], "fixture");
                assert_eq!(headers["cookie"], "caller=1");
                assert_eq!(uri, &log[i % 2].0);
                assert_eq!(
                    uri.matches("id=").count(),
                    if i % 2 == 0 { 64 } else { count.min(128) - 64 }
                );
            }
        }
    }
}

#[test]
fn encoded_urls_split_before_id_limit() {
    let spec = parse(SONG, "q=test&year=2000").unwrap();
    let ids = (0..80)
        .map(|i| format!("{i}{}", "曲&".repeat(20)))
        .collect::<Vec<_>>();
    let batches = spec.batches(32, ids.iter().map(String::as_str)).unwrap();
    assert!(batches.len() > 2);
    let mut actual = vec![];
    for b in batches {
        assert!(32 + b.uri.len() <= 4096 && b.selected.len() <= 64);
        assert!(b.uri.starts_with("/api/song?year=2000&"));
        assert!(b
            .uri
            .ends_with(&format!("&_start=0&_end={}", b.selected.len())));
        actual.extend(
            form_urlencoded::parse(b.uri.split_once('?').unwrap().1.as_bytes())
                .filter(|(k, _)| k == "id")
                .map(|(_, v)| v.into_owned()),
        );
    }
    assert_eq!(actual, ids);
}

#[tokio::test]
async fn later_shard_cannot_swap_ids_or_echo_on_reread() {
    for echo in [false, true] {
        let h = fixture(65).await;
        h.push(reply(200, rows("title", 64)));
        if echo {
            h.push(reply(200, rows_for("title", 64..65)));
            h.push(reply(200, rows("title", 64)));
            h.push(reply(
                200,
                rows_for("title", 64..65).replace("same", "fixture"),
            ));
        } else {
            h.push(reply(200, rows("title", 1)));
        }
        let r = h.run(SONG, "q=test&_end=500").await;
        assert_eq!(r.status(), 503);
        assert!(!body(r).await.contains("fixture"));
        assert_eq!(h.seen.lock().unwrap().len(), if echo { 4 } else { 2 });
    }
}

#[tokio::test]
async fn truncated_native_prefix_covers_every_page_end_without_gaps() {
    for (candidate_count, visible) in [(110usize, 110usize), (129, 128)] {
        for end in [63, 64, 65, 100, 127, 128, 129, 200] {
            let harness = Harness::new(
                Fake {
                    count: candidate_count,
                    cut: true,
                    ..Default::default()
                },
                vec![1],
            )
            .await;
            let batches = visible.div_ceil(64);
            for _ in 0..2 {
                for shard in 0..batches {
                    harness.push(reply(
                        200,
                        rows_for("title", shard * 64..visible.min((shard + 1) * 64)),
                    ));
                }
            }
            let response = harness
                .run(SONG, &format!("q=test&_start=0&_end={end}"))
                .await;
            assert_eq!(
                response.status(),
                200,
                "candidates={candidate_count} end={end}"
            );
            assert_eq!(response.headers()["x-total-count"], visible.to_string());
            assert_eq!(response.headers()["x-search-truncated"], "true");
            let Value::Array(items) = Value::parse(&body(response).await).unwrap() else {
                panic!()
            };
            assert_eq!(items.len(), visible.min(end));
            assert_eq!(harness.seen.lock().unwrap().len(), batches * 2);
        }
    }
}
