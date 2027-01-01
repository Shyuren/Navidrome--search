use super::*;
use axum::Router;
use std::sync::atomic::AtomicBool;
fn stamp() -> ReadStamp {
    ReadStamp {
        source_key: "owner".into(),
        source_instance: "instance".into(),
        owner_fingerprint: "digest".into(),
        generation: "gen".into(),
        logical_revision: LogicalRevision(1),
        physical_revision: PhysicalRevision(1),
        visible_seq: VisibleSeq(1),
        authorization_epoch: AuthEpoch(1),
        deletion_epoch: DeletionEpoch(1),
        policy_version: "policy".into(),
        kb_version: "kb".into(),
        bindings_digest: "digest".into(),
        alias_version: String::new(),
    }
}
#[derive(Default)]
struct Fixture {
    version: String,
    live: Arc<AtomicUsize>,
    fail: AtomicBool,
    n: usize,
    cut: Vec<Cut>,
    bad_rank: bool,
    timeout: bool,
    split: Option<u8>,
    order: Vec<u64>,
    folded: Vec<Pair>,
}
struct Lease {
    stamp: ReadStamp,
    live: Arc<AtomicUsize>,
    n: usize,
    cut: Vec<Cut>,
    bad_rank: bool,
    timeout: bool,
    split: Option<u8>,
    order: Vec<u64>,
    folded: Vec<Pair>,
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}
fn candidate(kind: Kind, i: usize) -> Candidate {
    Candidate {
        index: Some((0, i as u64)),
        hit: Hit {
            key: EntityRef {
                kind,
                id: i.to_string(),
            },
            library: "1".into(),
            score: 1,
            mask: 0,
            evidence: vec![],
        },
    }
}
impl SearchSession for Lease {
    fn stamp(&self) -> ReadStamp {
        self.stamp.clone()
    }
    fn search(&self, p: SearchPlan, _: &Budget) -> Result<CandidateSet, SearchError> {
        if self.timeout {
            return Err(SearchError::Deadline);
        }
        assert_eq!(p.libraries, ["1"]);
        let part = self.split.is_some() && p.kinds.len() == 1;
        let mut stamp = self.stamp();
        if part && self.split == Some(1) {
            stamp.logical_revision = LogicalRevision(2)
        }
        if part && self.split == Some(2) {
            stamp.authorization_epoch = AuthEpoch(2)
        }
        let hits = if p.kinds.contains(&Song) && !(part && self.split == Some(3)) {
            (0..self.n.min(p.limit))
                .map(|i| candidate(Song, i).hit)
                .collect()
        } else {
            vec![]
        };
        Ok(CandidateSet {
            hits,
            cut: if part { vec![] } else { self.cut.clone() },
            stamp,
        })
    }
    fn rank(&self, v: VerifiedHits, _: &Budget) -> Result<RankedSet, SearchError> {
        assert!(v.accepted.iter().all(|a| !a.primary_complete));
        Ok(RankedSet {
            order: if self.bad_rank {
                vec![90]
            } else {
                self.order.clone()
            },
            folded: self.folded.clone(),
        })
    }
    fn check(&self, _: &[EntityRef]) -> Result<(), SearchError> {
        Ok(())
    }
}
impl Runtime for Fixture {
    type Session = Lease;
    type Guard = ();
    fn current(&self) -> (ReadStamp, RoutingEpoch) {
        let mut st = stamp();
        st.alias_version = self.version.clone();
        (st, RoutingEpoch(1))
    }
    fn acquire(&self, _: &Budget) -> Result<Lease, SearchError> {
        self.live.fetch_add(1, Ordering::SeqCst);
        Ok(Lease {
            stamp: self.current().0,
            live: self.live.clone(),
            n: self.n,
            cut: self.cut.clone(),
            bad_rank: self.bad_rank,
            timeout: self.timeout,
            split: self.split,
            order: self.order.clone(),
            folded: self.folded.clone(),
        })
    }
    fn instance(&self, _: &ReadStamp, _: &str, key: &EntityRef, id: Option<&str>) -> bool {
        id.is_none_or(|id| key.id == id)
    }
    fn guard(&self, _: &ReadStamp, _: RoutingEpoch, _: &[EntityRef]) -> Option<()> {
        (!self.fail.load(Ordering::SeqCst)).then_some(())
    }
    fn approval(&self, _: &ReadStamp, _: &str, _: &EntityRef) -> Option<Approval> {
        None
    }
}
fn hook(mut runtime: Fixture) -> Hook<Fixture> {
    let expander = QueryExpander::new(Default::default());
    runtime.version = expander.snapshot().alias_version.clone();
    Hook::new(
        runtime,
        expander,
        Config {
            libraries: Some([1].into()),
            stock_version: Some("test".into()),
            require_atomic_acl: false,
            wan: false,
            batch: None,
        },
    )
}
fn row(kind: Kind, i: usize) -> Obj {
    Obj::from([
        ("id".into(), V::Str(i.to_string())),
        ("musicFolderId".into(), V::Atom("1".into())),
        (
            if kind == Song { "title" } else { "name" }.into(),
            V::Str("中文 & < > \" '".into()),
        ),
        ("path".into(), V::Str("hidden".into())),
    ])
}
async fn serve(app: Router) -> (crate::config::Config, tokio::task::JoinHandle<()>) {
    let sock = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = crate::config::Config {
        upstream: format!("http://{}", sock.local_addr().unwrap())
            .parse()
            .unwrap(),
        ..Default::default()
    };
    (
        config,
        tokio::spawn(async move { axum::serve(sock, app).await.unwrap() }),
    )
}
async fn body(r: Response) -> String {
    String::from_utf8(to_bytes(r.into_body(), LIMIT).await.unwrap().to_vec()).unwrap()
}
async fn send(client: &Pool, method: Method, path: &str, form: &str) -> Response {
    let mut r = Request::builder().method(method).uri(path);
    if !form.is_empty() {
        r = r.header(
            "content-type",
            "application/x-www-form-urlencoded; charset=utf-8",
        )
    }
    client
        .forward(r.body(Body::from(form.to_owned())).unwrap())
        .await
}
// Python 2c1b7078 visible_groups and standard_xml, synthetic pre-ranked rows.
// Preserve URL and form field order and literal escapes over TCP.
struct Matrix;
impl SearchHook for Matrix {
    async fn handle(&self, s: Search, _: Request, _: Pool) -> Response {
        if s.libraries != [1] || s.term != "中文" {
            return StatusCode::BAD_REQUEST.into_response();
        }
        let spec = Spec::parse(&s).unwrap();
        let mut rows = vec![];
        for k in GROUPS {
            for i in [0, 1, 1, 2] {
                rows.push(
                    verify(
                        &Fixture::default(),
                        &stamp(),
                        &spec,
                        &candidate(k, i),
                        row(k, i),
                        false,
                        &mut vec![],
                    )
                    .ok()
                    .unwrap(),
                )
            }
        }
        let mut m = meta_default();
        m.insert("openSubsonic".into(), V::Atom("false".into()));
        render(&spec, &m, rows).ok().unwrap()
    }
}
#[tokio::test]
async fn protocol_vectors_1200() {
    let (config, srv) = serve(crate::http::router(Default::default(), Matrix).unwrap()).await;
    let client = Pool::new(config).unwrap();
    let mut cases = 0;
    for (op, key) in [
        ("search", "searchResult"),
        ("search2", "searchResult2"),
        ("search3", "searchResult3"),
    ] {
        for suffix in ["", ".view"] {
            for post in [false, true] {
                for json in [false, true] {
                    for offset in 0usize..5 {
                        for count in 0usize..10 {
                            let mut params = format!(
                                "query=%22%E4%B8%AD%E6%96%87%22&musicFolderId=1&f={}",
                                if json { "JSON" } else { "xml" }
                            );
                            if op == "search" {
                                params.push_str(&format!("&offset={offset}&count={count}"))
                            } else {
                                for k in GROUPS {
                                    params.push_str(&format!(
                                        "&{}Offset={offset}&{}Count={count}",
                                        name(k),
                                        name(k)
                                    ))
                                }
                            }
                            let path = format!(
                                "/rest/{op}{suffix}?musicFolderId=01&{}",
                                if post { "query=overridden" } else { &params }
                            );
                            let r = send(
                                &client,
                                if post { Method::POST } else { Method::GET },
                                &path,
                                if post { &params } else { "" },
                            )
                            .await;
                            assert_eq!(r.status(), 200);
                            assert_eq!(r.headers()["cache-control"], "private, no-store");
                            let data = body(r).await;
                            assert!(!data.contains("hidden"));
                            assert_eq!(data.starts_with('{'), json);
                            let m = decode(data.as_bytes()).unwrap();
                            assert_eq!(m["openSubsonic"].text(), Some("false"));
                            assert_eq!(m["openSubsonic"].string().is_none(), json);
                            let groups = m[key].object().unwrap();
                            if op == "search" {
                                assert_eq!(groups["totalHits"].text(), Some("3"));
                                assert_eq!(
                                    groups["offset"].text().unwrap().parse::<usize>().unwrap(),
                                    offset
                                )
                            }
                            for k in GROUPS {
                                if op == "search" && k != Song {
                                    continue;
                                }
                                let a =
                                    array(groups, if op == "search" { "match" } else { name(k) })
                                        .unwrap();
                                assert_eq!(a.len(), count.min(3usize.saturating_sub(offset)));
                                for (i, v) in a.iter().enumerate() {
                                    let obj = v.object().unwrap();
                                    assert_eq!(
                                        obj["id"].string().unwrap().parse::<usize>().unwrap(),
                                        offset + i
                                    );
                                    assert_eq!(
                                        obj[if k == Song || op == "search2" && k == Album {
                                            "title"
                                        } else {
                                            "name"
                                        }]
                                        .string(),
                                        Some("中文 & < > \" '")
                                    );
                                    if k == Song {
                                        assert_eq!(obj["isDir"].text(), Some("false"))
                                    }
                                    if k == Album {
                                        assert_eq!(obj.contains_key("isDir"), op == "search2")
                                    }
                                }
                            }
                            cases += 1
                        }
                    }
                }
            }
        }
    }
    assert_eq!(cases, 1200);
    srv.abort()
}
fn spec() -> Spec {
    Spec {
        op: Endpoint::Search3,
        json: true,
        query: "中文".into(),
        pages: vec![Page {
            kind: Song,
            offset: 0,
            count: 20,
        }],
        requested: vec![],
        supported: true,
    }
}
fn search() -> Search {
    Search {
        endpoint: Endpoint::Search3,
        term: "中文".into(),
        params: vec![
            ("f".into(), "json".into()),
            ("u".into(), "caller".into()),
            ("p".into(), "sentinel".into()),
        ],
        mode: Mode::Ids,
        form: vec![],
        libraries: vec![],
        deadline: tokio::time::Instant::now() + Duration::from_secs(3),
    }
}
const FOLDERS: &str = r#"{"subsonic-response":{"status":"ok","serverVersion":"test","musicFolders":{"musicFolder":[{"id":1}]}}}"#;
const SONG: &str = r#"{"subsonic-response":{"status":"ok","serverVersion":"test","song":{"musicFolderId":1,"id":"0","title":"ok"}}}"#;
const DENY: &str = r#"{"subsonic-response":{"status":"failed","error":{"code":70,"message":"Library not accessible"}}}"#;
#[tokio::test]
async fn terminal_matrix() {
    for (case, status, code) in [
        ("401", 401, 0),
        ("403", 403, 0),
        ("failed", 200, 40),
        ("forbidden", 200, 70),
        ("malformed", 502, 0),
        ("empty", 200, 0),
        ("wide", 200, 0),
        ("middle", 200, 70),
        ("401song", 401, 0),
        ("403song", 403, 0),
        ("changed", 200, 70),
        ("wrong", 502, 0),
        ("incomplete", 200, 0),
        ("guard", 503, 0),
        ("missing", 200, 0),
        ("rank", 502, 0),
        ("ok", 200, 0),
    ] {
        let count = Arc::new(AtomicUsize::new(0));
        let calls = count.clone();
        let origin = Router::new().fallback(move |r: Request| {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                let q = r.uri().query().unwrap();
                assert!(
                    q.contains("u=caller") && q.contains("p=sentinel") && !q.contains("query=")
                );
                if r.uri().path() == "/rest/getSong.view" {
                    return match case {
                        "401song" => StatusCode::UNAUTHORIZED.into_response(),
                        "403song" => StatusCode::FORBIDDEN.into_response(),
                        "middle" => DENY.into_response(),
                        "wrong" => SONG.replace("Id\":1", "Id\":2").into_response(),
                        "incomplete" => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
                        "missing" => StatusCode::NOT_FOUND.into_response(),
                        _ => SONG.into_response(),
                    };
                }
                if r.uri().path() != "/rest/getMusicFolders.view" {
                    return "token:sentinel".into_response();
                }
                match case {
                    "401" | "403" => Response::builder()
                        .status(status)
                        .header("www-authenticate", "Basic")
                        .header("www-authenticate", "Bearer")
                        .body(Body::from("sentinel"))
                        .unwrap(),
                    "failed" => DENY.replace("70", "40").into_response(),
                    "malformed" => FOLDERS.replace(":1}", ":true}").into_response(),
                    "empty" => FOLDERS.replace("{\"id\":1}", "").into_response(),
                    "changed" if n >= 5 => FOLDERS.replace("test", "other").into_response(),
                    _ => FOLDERS.into_response(),
                }
            }
        });
        let (config, srv) = serve(origin).await;
        let h = hook(Fixture {
            n: 1,
            bad_rank: case == "rank",
            fail: AtomicBool::new(case == "guard"),
            ..Default::default()
        });
        let mut s = search();
        if case == "forbidden" {
            s.libraries = vec![1, 2]
        }
        if case == "wide" {
            s.params.push(("songCount".into(), "5001".into()))
        }
        let r = h
            .handle(
                s,
                Request::get("/rest/search3?u=caller&p=sentinel")
                    .body(Body::empty())
                    .unwrap(),
                Pool::new(config).unwrap(),
            )
            .await;
        assert_eq!(r.status(), status, "{case}");
        if matches!(case, "401" | "403") {
            assert_eq!(r.headers().get_all("www-authenticate").iter().count(), 2)
        }
        let data = body(r).await;
        assert!(!data.contains("sentinel"));
        if code > 0 {
            assert!(data.contains(&format!("\"code\":{code}")), "{case}")
        }
        if matches!(
            case,
            "401" | "403" | "failed" | "forbidden" | "malformed" | "empty" | "wide"
        ) {
            assert_eq!(count.load(Ordering::SeqCst), 1)
        }
        if matches!(case, "ok" | "missing" | "empty") {
            assert!(data.contains("searchResult3"))
        }
        assert_eq!(h.runtime.live.load(Ordering::SeqCst), 0);
        assert_eq!(h.reads.available_permits(), 12);
        srv.abort()
    }
}
#[tokio::test]
async fn disconnect_six_reads() {
    let n = Arc::new(AtomicUsize::new(0));
    let started = n.clone();
    let (config, srv) = serve(Router::new().fallback(move |r: Request| {
        let n = started.clone();
        async move {
            if r.uri().path().contains("getSong") {
                n.fetch_add(1, Ordering::SeqCst);
                std::future::pending::<()>().await
            }
            FOLDERS
        }
    }))
    .await;
    let h = Arc::new(hook(Fixture {
        n: 6,
        ..Default::default()
    }));
    let edge = h.clone();
    let job = tokio::spawn(async move {
        edge.handle(
            search(),
            Request::new(Body::empty()),
            Pool::new(config).unwrap(),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while n.load(Ordering::SeqCst) != 6 {
            tokio::task::yield_now().await
        }
    })
    .await
    .unwrap();
    job.abort();
    let _ = job.await;
    tokio::task::yield_now().await;
    assert_eq!(h.searches.available_permits(), 4);
    assert_eq!(h.reads.available_permits(), 12);
    assert_eq!(h.runtime.live.load(Ordering::SeqCst), 0);
    srv.abort()
}
#[test]
fn codec_and_approvals() {
    for raw in [
        r#"{"subsonic-response":{"x":1,"x":2}}"#,
        r#"{"subsonic-response":{"x":NaN}}"#,
        r#"{"subsonic-response":{"x":1e500}}"#,
        "<!DOCTYPE x><subsonic-response/>",
        "<subsonic-response><song/><song/></subsonic-response>",
        "<subsonic-response a=\"&external;\"/>",
    ] {
        assert!(decode(raw.as_bytes()).is_none())
    }
    assert!(decode(
        format!(
            "{{\"subsonic-response\":{{\"x\":{}0{}}}}}",
            "[".repeat(33),
            "]".repeat(33)
        )
        .as_bytes()
    )
    .is_none());
    for (shape, raw, out) in [
        ("inner10x3", "a\x10\x10\x10b", "a b"),
        ("lead92", "\u{92}a", "a"),
        ("inner8d-space", "a\u{8d} b", "a b"),
        ("inner92", "a\u{92}b", "a b"),
        ("space-90", "a \u{90}b", "a b"),
        ("private", "a password:hidden", "display"),
    ] {
        let a = Approval {
            shape: shape.into(),
            display: "display".into(),
            aliases: vec!["alias".into()],
        };
        let kind = if shape == "space-90" { Album } else { Song };
        assert_eq!(
            project(raw, kind, "alias", Some(&a)).ok().as_deref(),
            Some(out)
        );
        assert!(project(raw, kind, "alias", None).is_err());
        if shape == "private" {
            assert!(project(raw, kind, "other", Some(&a)).is_err())
        }
    }
    let xml="<subsonic-response><song title=\"a\x10\x10\x10b\" musicFolderId=\"1\"/></subsonic-response>";
    assert!(decode(xml.as_bytes()).is_some());
    assert!(decode(xml.replace("title", "name").as_bytes()).is_none());
    assert!(decode(xml.replace('b', "\x10b").as_bytes()).is_none());
}
#[test]
fn stock_instance_fields() {
    for (json, xml, accepted) in [
        ("", "", true),
        (
            r#","instance":"0","instanceId":"0""#,
            r#"instance="0" instanceId="0""#,
            true,
        ),
        (
            r#","instance":"0","instanceId":"1""#,
            r#"instance="0" instanceId="1""#,
            false,
        ),
        (r#","instance":null"#, r#"instance="""#, false),
        (r#","instanceId":"wrong""#, r#"instanceId="wrong""#, false),
        (r#","nested":{"libraryId":2}"#, r#"libraryId="2""#, false),
    ] {
        for raw in [
            format!(r#"{{"subsonic-response":{{"song":{{"id":"0","title":"ok"{json}}}}}}}"#),
            format!(r#"<subsonic-response><song id="0" title="ok" {xml}/></subsonic-response>"#),
        ] {
            let root = decode(raw.as_bytes()).unwrap_or_else(|| panic!("{raw}"));
            let obj = root["song"].object().unwrap();
            for infer in [true, false] {
                let result = verify(
                    &Fixture::default(),
                    &stamp(),
                    &spec(),
                    &candidate(Song, 0),
                    obj.clone(),
                    infer,
                    &mut vec![],
                );
                assert_eq!(result.is_ok(), accepted && infer, "{raw}");
            }
        }
    }
}
#[test]
fn identity_and_scope() {
    let c = candidate(Song, 0);
    for (k, v) in [
        ("id", "1"),
        ("instanceId", "wrong"),
        ("musicFolderId", "2"),
        ("isDir", "true"),
        ("title", ""),
        ("sortTitle", "token:abc"),
    ] {
        let mut o = row(Song, 0);
        o.insert(k.into(), V::Str(v.into()));
        assert!(verify(
            &Fixture::default(),
            &stamp(),
            &spec(),
            &c,
            o,
            false,
            &mut vec![]
        )
        .is_err())
    }
    let mut o = row(Song, 0);
    o.insert(
        "artists".into(),
        V::Array(vec![V::Obj(Obj::from([(
            "sort".into(),
            V::Str("token:abc".into()),
        )]))]),
    );
    assert!(verify(
        &Fixture::default(),
        &stamp(),
        &spec(),
        &c,
        o,
        false,
        &mut vec![]
    )
    .is_err());
    let scope = directories(&decode(FOLDERS.as_bytes()).unwrap(), &[], true)
        .ok()
        .unwrap();
    let p = Plan {
        items: vec![&c],
        required: vec![(Song, 1)],
    };
    assert!(p.complete(&[]).is_err());
    let m = r#"{"subsonic-response":{"version":"1.16.1","resolve":{"musicFolderId":[1],"song":[{"id":"0"}]}}}"#;
    assert!(batch_rows(&decode(m.as_bytes()).unwrap(), &scope, &p.items).is_ok());
    for bad in [
        m.replace("[1]", "[2]"),
        m.replace("\"0\"", "\"9\""),
        m.replace("[{", "[{\"id\":\"0\"},{"),
    ] {
        assert!(batch_rows(&decode(bad.as_bytes()).unwrap(), &scope, &p.items).is_err())
    }
}
#[test]
fn budget_and_cut() {
    let ms = Duration::from_millis;
    assert!(matches!(keep_extras(ms(105), ms(10)), Ok(false)));
    assert!(keep_extras(ms(110), ms(10)).is_err());
    let scope = directories(&decode(FOLDERS.as_bytes()).unwrap(), &[], true)
        .ok()
        .unwrap();
    for cut in [Cut::Soft, Cut::Forms, Cut::Hard, Cut::Quota] {
        let h = hook(Fixture {
            cut: vec![cut],
            n: 1,
            ..Default::default()
        });
        let run = |wide| {
            h.recall(
                &spec(),
                &scope,
                wide,
                Instant::now() + Duration::from_secs(1),
            )
        };
        assert!(run(false).is_err());
        let catalog = run(true).ok().unwrap();
        assert_eq!(
            catalog.plan(&spec(), 128).is_ok(),
            matches!(cut, Cut::Soft | Cut::Forms)
        );
    }
    let h = hook(Fixture {
        timeout: true,
        ..Default::default()
    });
    assert!(h
        .recall(
            &spec(),
            &scope,
            false,
            Instant::now() + Duration::from_secs(1)
        )
        .is_err());
    assert_eq!(h.runtime.live.load(Ordering::SeqCst), 0)
}

struct Parsed;
impl SearchHook for Parsed {
    async fn handle(&self, s: Search, _: Request, _: Pool) -> Response {
        let Some(spec) = Spec::parse(&s) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        spec.query.into_response()
    }
}
#[tokio::test]
async fn ingress_limits_and_bypasses() {
    let (origin, source) = serve(Router::new().fallback(|| async { "pass" })).await;
    let router = crate::http::router(origin, Parsed)
        .unwrap()
        .layer(axum::middleware::from_fn(legacy_query));
    let (edge, server) = serve(router).await;
    let client = Pool::new(edge).unwrap();
    for (query, expected) in [
        ("query=x&callback=", "pass"),
        ("query=x&jsonp=1", "pass"),
        ("query=x&f=jsonp", "pass"),
        ("query=%22%27%22", "pass"),
        ("query=x&query=x", "x"),
        ("query=%ZZ", "%ZZ"),
        ("query=%", "%"),
        ("query=a+b", "a b"),
        ("query=x&any=x", "x"),
        ("query=x&count=0", "x"),
    ] {
        let r = send(&client, Method::GET, &format!("/rest/search?{query}"), "").await;
        assert_eq!(body(r).await, expected)
    }
    for bad in [
        "query=x&query=y",
        "query=x&musicFolderId=0",
        "query=x&musicFolderId=-1",
        "query=x&musicFolderId=2147483648",
        "query=x&musicFolderId=1&musicFolderId=",
        "query=x&count=-1",
        "query=%FF",
    ] {
        assert_eq!(
            send(&client, Method::GET, &format!("/rest/search?{bad}"), "")
                .await
                .status(),
            400
        )
    }
    for key in ["u", "s", "p", "t", "f", "format", "player", "v", "c"] {
        assert_eq!(
            send(
                &client,
                Method::POST,
                &format!("/rest/search?query=x&{key}=a"),
                &format!("{key}=b")
            )
            .await
            .status(),
            400
        )
    }
    assert_eq!(
        send(&client, Method::POST, "/rest/search?query=x", "any=x")
            .await
            .status(),
        400
    );
    for extra in [0, 1] {
        let status = if extra == 0 { 200 } else { 400 };
        let path = "/rest/search?query=x&z=";
        assert_eq!(
            send(
                &client,
                Method::GET,
                &format!("{path}{}", "x".repeat(8193 - path.len() + extra)),
                ""
            )
            .await
            .status(),
            status
        );
        assert_eq!(
            send(
                &client,
                Method::GET,
                &format!("/rest/search?query=x{}", "&a=".repeat(127 + extra)),
                ""
            )
            .await
            .status(),
            status
        );
        assert_eq!(
            send(
                &client,
                Method::POST,
                "/rest/search?query=x",
                &format!("z={}", "x".repeat(65534 + extra))
            )
            .await
            .status(),
            status
        );
    }
    source.abort();
    server.abort()
}
#[test]
fn batch_is_separate() {
    let mut peer = BatchPeer {
        ip: "127.0.0.1".parse().unwrap(),
        https: true,
        client_certificate: true,
        ca_verified: true,
        source: stamp(),
    };
    assert!(peer.valid(&stamp()));
    peer.ip = "8.8.8.8".parse().unwrap();
    assert!(!peer.valid(&stamp()));
    peer.ip = "::1".parse().unwrap();
    peer.ca_verified = false;
    assert!(!peer.valid(&stamp()));
    peer.ca_verified = true;
    peer.source.source_instance = "wrong".into();
    assert!(!peer.valid(&stamp()));
    let pool = Pool::new(Default::default()).unwrap();
    let mut h = axum::http::HeaderMap::new();
    let mut s = search();
    assert!(Caller::new(&s, &h, pool.clone()).batch_auth);
    for k in ["authorization", "cookie", "remote-user", "x-forwarded-user"] {
        h.insert(k, "identity".parse().unwrap());
        assert!(!Caller::new(&s, &h, pool.clone()).batch_auth);
        h.clear()
    }
    s.form.push(("u".into(), "caller".into()));
    assert!(!Caller::new(&s, &h, pool).batch_auth)
}
#[tokio::test]
async fn stock_disabled_and_fallback_isolation() {
    for (payload, expected) in [
        (
            r#"{"subsonic-response":{"status":"ok","searchResult3":{}}}"#,
            200,
        ),
        (
            r#"{"subsonic-response":{"status":"ok","searchResult3":{"song":[{"title":"token:abc"}]}}}"#,
            502,
        ),
        (
            r#"{"subsonic-response":{"status":"ok","searchResult3":{"token":"abc"}}}"#,
            502,
        ),
        (
            r#"{"subsonic-response":{"status":"ok","searchResult3":{"song":[{"title":"sentinel"}]}}}"#,
            502,
        ),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let (config, server) = serve(Router::new().fallback(move |r: Request| {
            let i = count.fetch_add(1, Ordering::SeqCst);
            async move {
                match (i, r.uri().path()) {
                    (0, "/rest/getMusicFolders.view") => FOLDERS,
                    (1, "/rest/search3") => payload,
                    _ => panic!("unexpected read"),
                }
            }
        }))
        .await;
        let mut h = hook(Fixture::default());
        h.config.stock_version = None;
        let r = h
            .handle(
                search(),
                Request::get("/rest/search3").body(Body::empty()).unwrap(),
                Pool::new(config).unwrap(),
            )
            .await;
        assert_eq!(r.status(), expected);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        server.abort()
    }
}

#[test]
fn split_quota_requires_coverage_and_stamp() {
    let mut s = spec();
    s.pages.push(Page {
        kind: Artist,
        offset: 0,
        count: 1,
    });
    let scope = directories(&decode(FOLDERS.as_bytes()).unwrap(), &[], true)
        .ok()
        .unwrap();
    let mut h = hook(Fixture {
        n: 1,
        cut: vec![Cut::Quota],
        ..Default::default()
    });
    for mode in 0..4 {
        h.runtime.split = Some(mode);
        let result = h.recall(&s, &scope, true, Instant::now() + Duration::from_secs(2));
        assert_eq!(result.is_ok(), mode == 0);
        drop(result);
        assert_eq!(h.runtime.live.load(Ordering::SeqCst), 0)
    }
}
#[test]
fn rank_contract_and_caps() {
    let scope = directories(&decode(FOLDERS.as_bytes()).unwrap(), &[], true)
        .ok()
        .unwrap();
    let mut h = hook(Fixture {
        n: 160,
        ..Default::default()
    });
    let mut s = spec();
    for cap in [64, 128] {
        for count in [cap - 1, cap, cap + 1] {
            s.pages[0].count = count;
            let catalog = h
                .recall(&s, &scope, true, Instant::now() + Duration::from_secs(1))
                .ok()
                .unwrap();
            assert_eq!(catalog.plan(&s, cap).ok().map(|p| p.items.len()), Some(cap));
        }
    }
    h.runtime.n = 2;
    for (order, folded, ok) in [
        (vec![1, 0], vec![], true),
        (vec![0, 0], vec![], false),
        (vec![2], vec![], false),
        (
            vec![0],
            vec![Pair {
                kept: 0,
                dropped: 1,
            }],
            false,
        ),
    ] {
        h.runtime.order = order;
        h.runtime.folded = folded;
        let catalog = h
            .recall(&s, &scope, false, Instant::now() + Duration::from_secs(1))
            .ok()
            .unwrap();
        let mut rows = vec![];
        for i in 0..2 {
            let mut v = verify(
                &h.runtime,
                &stamp(),
                &s,
                &candidate(Song, i),
                row(Song, i),
                false,
                &mut vec![],
            )
            .ok()
            .unwrap();
            // Inject the authorized indices at the rank boundary. The wire Evidence
            // constructor is private to the sidecar crate.
            v.accepted.as_mut().unwrap().1.proof.push(0);
            rows.push(v)
        }
        let result = catalog.rank(rows);
        assert_eq!(result.is_ok(), ok);
        if let Ok(rows) = result {
            assert_eq!(rows[0].accepted.as_ref().unwrap().1.hit, 1)
        }
    }
}

#[tokio::test]
async fn failed_first_hop_never_echoes_username() {
    let (config, server) = serve(Router::new().fallback(|r: Request| async move {
        assert_eq!(r.uri().path(), "/rest/getMusicFolders.view");
        assert!(r.uri().query().unwrap().contains("u=alice"));
        r#"{"subsonic-response":{"status":"failed","error":{"code":40,"message":"alice"}}}"#
    }))
    .await;
    let mut s = search();
    s.params[1].1 = "alice".into();
    let response = hook(Fixture::default())
        .handle(
            s,
            Request::get("/rest/search3?u=alice")
                .body(Body::empty())
                .unwrap(),
            Pool::new(config).unwrap(),
        )
        .await;
    assert_eq!(response.status(), 200);
    let data = body(response).await;
    assert!(data.contains(r#""code":40"#) && data.contains("Request rejected"));
    assert!(!data.contains("alice"));
    server.abort();
}

#[tokio::test]
async fn fallback_checks_xml_attributes_and_nested_text() {
    for (song, status) in [
        ("<song><title>sentinel</title></song>", 502),
        ("<song><title lang='en'>sent&#105;nel</title></song>", 502),
        ("<song title='sentinel'/>", 502),
        ("<song><title>token:abc</title></song>", 502),
        ("<song><title>ordinary</title></song>", 200),
    ] {
        let (config, server) = serve(Router::new().fallback(move |r: Request| async move {
            match r.uri().path() {
                "/rest/getMusicFolders.view" => FOLDERS.to_owned(),
                "/rest/search3" => format!(r#"<subsonic-response status="ok"><searchResult3>{song}</searchResult3></subsonic-response>"#),
                _ => panic!("unexpected read"),
            }
        })).await;
        let mut h = hook(Fixture::default());
        h.config.stock_version = None;
        let mut s = search();
        s.params[0].1 = "xml".into();
        let response = h
            .handle(
                s,
                Request::get("/rest/search3?p=sentinel")
                    .body(Body::empty())
                    .unwrap(),
                Pool::new(config).unwrap(),
            )
            .await;
        assert_eq!(response.status(), status, "{song}");
        let data = body(response).await;
        if status == 502 {
            assert!(data.is_empty());
        } else {
            assert!(data.contains(song));
        }
        server.abort();
    }
}

#[test]
fn nested_library_must_match_before_collecting_proof() {
    for (field, library, allowed) in [
        ("artists", "2", false),
        ("album", "2", false),
        ("artists", "1", true),
    ] {
        let mut song = row(Song, 0);
        let edge = V::Obj(Obj::from([
            ("id".into(), V::Str("a".into())),
            ("role".into(), V::Str("main".into())),
            ("musicFolderId".into(), V::Atom(library.into())),
        ]));
        song.insert(
            field.into(),
            if field == "artists" {
                V::Array(vec![edge])
            } else {
                edge
            },
        );
        let mut refs = vec![];
        let result = verify(
            &Fixture::default(),
            &stamp(),
            &spec(),
            &candidate(Song, 0),
            song,
            false,
            &mut refs,
        );
        assert_eq!(result.is_ok(), allowed);
        assert_eq!(refs.is_empty(), !allowed);
    }
}

#[tokio::test]
async fn expired_primary_budget_at_commit_never_falls_back() {
    let reads = Arc::new(AtomicUsize::new(0));
    let fallbacks = Arc::new(AtomicUsize::new(0));
    let (folders, searches) = (reads.clone(), fallbacks.clone());
    let (config, server) = serve(Router::new().fallback(move |r: Request| {
        let (folders, searches) = (folders.clone(), searches.clone());
        async move {
            if r.uri().path() == "/rest/search3" {
                searches.fetch_add(1, Ordering::SeqCst);
                return DENY;
            }
            assert_eq!(r.uri().path(), "/rest/getMusicFolders.view");
            // Empty plan: the fourth authorization immediately precedes the guard.
            if folders.fetch_add(1, Ordering::SeqCst) == 3 {
                tokio::time::sleep(Budget::HARD + Duration::from_millis(10)).await;
            }
            FOLDERS
        }
    }))
    .await;
    let response = hook(Fixture::default())
        .handle(
            search(),
            Request::get("/rest/search3").body(Body::empty()).unwrap(),
            Pool::new(config).unwrap(),
        )
        .await;
    assert_eq!(reads.load(Ordering::SeqCst), 4);
    assert_eq!(fallbacks.load(Ordering::SeqCst), 0);
    assert_eq!(response.status(), 503);
    server.abort();
}

#[derive(Clone)]
struct ExtensionRuntime {
    stamp: ReadStamp,
    quota: bool,
    splits: Arc<AtomicUsize>,
}
impl Runtime for ExtensionRuntime {
    type Session = Self;
    type Guard = ();
    fn current(&self) -> (ReadStamp, RoutingEpoch) {
        (self.stamp.clone(), RoutingEpoch(1))
    }
    fn acquire(&self, _: &Budget) -> Result<Self, SearchError> {
        Ok(self.clone())
    }
    fn instance(&self, _: &ReadStamp, _: &str, _: &EntityRef, _: Option<&str>) -> bool {
        true
    }
    fn guard(&self, _: &ReadStamp, _: RoutingEpoch, _: &[EntityRef]) -> Option<()> {
        Some(())
    }
    fn approval(&self, _: &ReadStamp, _: &str, _: &EntityRef) -> Option<Approval> {
        None
    }
}
impl SearchSession for ExtensionRuntime {
    fn stamp(&self) -> ReadStamp {
        self.stamp.clone()
    }
    fn search(&self, p: SearchPlan, _: &Budget) -> Result<CandidateSet, SearchError> {
        let mut set = CandidateSet {
            stamp: self.stamp(),
            hits: vec![],
            cut: vec![],
        };
        if p.q != "gundamAB" {
            if p.kinds == [Song] {
                let mut song = candidate(Song, 7).hit;
                song.evidence = serde_json::from_str(
                    r#"[{"lane":"work_kb","role":"title","start":0,"end":1,"confidence":1}]"#,
                )
                .unwrap();
                set.hits.push(song);
                if !self.quota {
                    set.cut.push(Cut::Soft)
                }
            }
        } else if self.quota {
            if p.kinds.contains(&Album) {
                set.hits
                    .extend((0..p.limit).map(|i| candidate(Album, i).hit));
            }
            if p.kinds.len() > 1 {
                set.cut.push(Cut::Quota)
            } else {
                self.splits.fetch_add(1, Ordering::SeqCst);
            }
        }
        Ok(set)
    }
    fn rank(&self, _: VerifiedHits, _: &Budget) -> Result<RankedSet, SearchError> {
        unreachable!()
    }
    fn check(&self, _: &[EntityRef]) -> Result<(), SearchError> {
        Ok(())
    }
}
fn extension_page(quota: bool) {
    let base = hook(Fixture::default());
    let runtime = ExtensionRuntime {
        stamp: base.runtime.current().0,
        quota,
        splits: Arc::default(),
    };
    let h = Hook::new(runtime, base.expander, base.config);
    let mut s = spec();
    s.query = "gundamAB".into();
    s.pages[0].offset = usize::from(!quota);
    s.pages[0].count = 1;
    if quota {
        s.pages.push(Page {
            kind: Album,
            offset: 0,
            count: 1,
        })
    }
    let scope = directories(&decode(FOLDERS.as_bytes()).unwrap(), &[], true)
        .ok()
        .unwrap();
    let catalog = h
        .recall(&s, &scope, true, Instant::now() + Duration::from_secs(2))
        .ok()
        .unwrap();
    let plan = catalog.plan(&s, 64);
    if quota {
        assert_eq!(h.runtime.splits.load(Ordering::SeqCst), 2);
        let items = plan.ok().unwrap().items;
        assert_eq!(items.len(), 4);
        assert!(items
            .iter()
            .any(|c| c.hit.key.kind == Song && c.hit.key.id == "7" && c.index.is_none()));
        assert!(items
            .iter()
            .any(|c| c.hit.key.kind == Album && c.index == Some((2, 0))));
    } else {
        assert!(matches!(plan, Err(Unavailable)));
        s.pages[0].offset = 0;
        assert_eq!(catalog.plan(&s, 64).ok().unwrap().items[0].hit.key.id, "7");
    }
}
#[test]
fn soft_extension_short_page_cannot_render_empty() {
    extension_page(false)
}
#[test]
fn quota_split_preserves_extension_only_song() {
    extension_page(true)
}

#[tokio::test]
async fn narrow_wan_empty_commit_follows_slow_final_authorization() {
    let reads = Arc::new(AtomicUsize::new(0));
    let calls = reads.clone();
    let (config, server) = serve(Router::new().fallback(move |r: Request| {
        let calls = calls.clone();
        async move {
            assert_eq!(r.uri().path(), "/rest/getMusicFolders.view");
            if calls.fetch_add(1, Ordering::SeqCst) == 3 {
                tokio::time::sleep(Duration::from_millis(130)).await;
            }
            FOLDERS
        }
    }))
    .await;
    let mut h = hook(Fixture::default());
    h.config.wan = true;
    let mut s = search();
    s.deadline = tokio::time::Instant::now() + Duration::from_millis(750);
    let response = h
        .handle(
            s,
            Request::get("/rest/search3").body(Body::empty()).unwrap(),
            Pool::new(config).unwrap(),
        )
        .await;
    assert_eq!(reads.load(Ordering::SeqCst), 4);
    assert_eq!(response.status(), 200);
    assert!(body(response).await.contains("searchResult3"));
    server.abort();
}

#[derive(Clone)]
struct MergeRuntime {
    stamp: ReadStamp,
    main: Option<Cut>,
    extra: Option<Cut>,
}
impl Runtime for MergeRuntime {
    type Session = Self;
    type Guard = ();
    fn current(&self) -> (ReadStamp, RoutingEpoch) {
        (self.stamp(), RoutingEpoch(1))
    }
    fn acquire(&self, _: &Budget) -> Result<Self, SearchError> {
        Ok(self.clone())
    }
    fn instance(&self, _: &ReadStamp, _: &str, _: &EntityRef, _: Option<&str>) -> bool {
        true
    }
    fn guard(&self, _: &ReadStamp, _: RoutingEpoch, _: &[EntityRef]) -> Option<()> {
        Some(())
    }
    fn approval(&self, _: &ReadStamp, _: &str, _: &EntityRef) -> Option<Approval> {
        None
    }
}
impl SearchSession for MergeRuntime {
    fn stamp(&self) -> ReadStamp {
        self.stamp.clone()
    }
    fn search(&self, p: SearchPlan, _: &Budget) -> Result<CandidateSet, SearchError> {
        let mut set = CandidateSet {
            stamp: self.stamp(),
            hits: vec![],
            cut: vec![],
        };
        if p.q != "gundamAB" {
            set.cut.extend(self.extra);
            if self.extra.is_none() && p.kinds == [Song] {
                let mut hit = candidate(Song, 99999).hit;
                hit.evidence = serde_json::from_str(
                    r#"[{"lane":"work_kb","role":"title","start":0,"end":1,"confidence":1}]"#,
                )
                .unwrap();
                set.hits.push(hit);
            }
        } else if self.main == Some(Cut::Quota) && p.kinds.len() == 1 {
            if p.kinds == [Song] {
                let evidence: Vec<_> = serde_json::from_str(
                    r#"[{"lane":"typo","role":"title","start":0,"end":1,"confidence":1}]"#,
                )
                .unwrap();
                for i in 0..p.limit {
                    let mut hit = candidate(Song, i).hit;
                    hit.evidence = evidence.clone();
                    set.hits.push(hit);
                }
            }
        } else {
            set.cut.extend(self.main);
            set.hits.push(candidate(Song, 0).hit);
        }
        Ok(set)
    }
    fn rank(&self, _: VerifiedHits, _: &Budget) -> Result<RankedSet, SearchError> {
        unreachable!()
    }
    fn check(&self, _: &[EntityRef]) -> Result<(), SearchError> {
        Ok(())
    }
}
fn merged_page(main: Option<Cut>, extra: Option<Cut>, offset: usize) -> Flow<Vec<String>> {
    let base = hook(Fixture::default());
    let h = Hook::new(
        MergeRuntime {
            stamp: base.runtime.current().0,
            main,
            extra,
        },
        base.expander,
        base.config,
    );
    let mut s = spec();
    s.query = "gundamAB".into();
    s.pages[0].count = 1;
    s.pages[0].offset = offset;
    if main == Some(Cut::Quota) {
        s.pages.push(Page {
            kind: Album,
            count: 1,
            offset: 0,
        });
    }
    let scope = directories(&decode(FOLDERS.as_bytes()).unwrap(), &[], true)?;
    let catalog = h.recall(&s, &scope, true, Instant::now() + Duration::from_secs(2))?;
    Ok(catalog
        .plan(&s, 64)?
        .items
        .into_iter()
        .map(|c| c.hit.key.id.clone())
        .collect())
}
#[test]
fn empty_extension_cut_blocks_short_page() {
    for cut in [Cut::Hard, Cut::Soft] {
        assert!(matches!(merged_page(None, Some(cut), 1), Err(Unavailable)));
        assert!(merged_page(None, Some(cut), 0).is_ok());
    }
}
#[test]
fn primary_cut_survives_extension_hits() {
    for cut in [Cut::Forms, Cut::Soft] {
        assert!(matches!(merged_page(Some(cut), None, 2), Err(Unavailable)));
        assert!(merged_page(Some(cut), None, 1).is_ok());
    }
}
#[test]
fn quota_song_window_ranks_extension_before_typo() {
    assert_eq!(
        merged_page(Some(Cut::Quota), None, 0).ok().unwrap()[0],
        "99999"
    );
}

struct SlowCommit;
impl crate::http::Control for SlowCommit {
    type Lease = CommitProof;
    fn acquire(&self) -> Option<CommitProof> {
        Some(CommitProof::default())
    }
    fn bind(&self, lease: &CommitProof, request: &mut Request) {
        request.extensions_mut().insert(lease.clone());
    }
    async fn commit(&self, lease: CommitProof) -> bool {
        assert!(lease.0.get().unwrap().deadline.unwrap() > Instant::now());
        tokio::time::sleep(Duration::from_millis(120)).await;
        true
    }
}
async fn delayed_commit(empty: bool) {
    let (config, upstream) = serve(Router::new().fallback(move |_: Request| async move {
        if empty {
            r#"{"subsonic-response":{"status":"ok","musicFolders":{"musicFolder":[]}}}"#
        } else {
            FOLDERS
        }
    }))
    .await;
    let mut h = hook(Fixture::default());
    h.config.wan = true;
    let app = crate::http::managed_router(config, h, SlowCommit).unwrap();
    let (edge, server) = serve(app).await;
    let response = send(
        &Pool::new(edge).unwrap(),
        Method::GET,
        "/rest/search3?query=test&songCount=1&f=json",
        "",
    )
    .await;
    assert_eq!(response.status(), 503);
    server.abort();
    upstream.abort();
}
#[tokio::test]
async fn wan_outer_commit_shares_local_window() {
    delayed_commit(false).await
}
#[tokio::test]
async fn empty_scope_has_same_commit_window() {
    delayed_commit(true).await
}

#[derive(Clone)]
struct NarrowRuntime {
    stamp: ReadStamp,
    timeout: bool,
}
impl Runtime for NarrowRuntime {
    type Session = Self;
    type Guard = ();
    fn current(&self) -> (ReadStamp, RoutingEpoch) {
        (self.stamp(), RoutingEpoch(1))
    }
    fn acquire(&self, _: &Budget) -> Result<Self, SearchError> {
        Ok(self.clone())
    }
    fn instance(&self, _: &ReadStamp, _: &str, _: &EntityRef, _: Option<&str>) -> bool {
        true
    }
    fn guard(&self, _: &ReadStamp, _: RoutingEpoch, _: &[EntityRef]) -> Option<()> {
        Some(())
    }
    fn approval(&self, _: &ReadStamp, _: &str, _: &EntityRef) -> Option<Approval> {
        None
    }
}
impl SearchSession for NarrowRuntime {
    fn stamp(&self) -> ReadStamp {
        self.stamp.clone()
    }
    fn search(&self, p: SearchPlan, _: &Budget) -> Result<CandidateSet, SearchError> {
        let mut hits = vec![];
        let hit = |kind, id, lane: &str| {
            let mut h = candidate(kind, id).hit;
            h.evidence = serde_json::from_str(&format!(
                r#"[{{"lane":"{lane}","role":"title","start":0,"end":1,"confidence":1}}]"#
            ))
            .unwrap();
            h
        };
        if p.q == "gundamAB" {
            assert_eq!(p.limit, 6);
            if !self.timeout {
                hits.extend((0..5).map(|i| hit(Song, i, "literal")));
                hits.push(hit(Album, 7, "typo"));
            }
        } else if self.timeout {
            return Err(SearchError::Deadline);
        } else if p.kinds == [Song] {
            hits.push(hit(Song, 6, "work_kb"));
        }
        Ok(CandidateSet {
            stamp: self.stamp(),
            hits,
            cut: vec![],
        })
    }
    fn check(&self, _: &[EntityRef]) -> Result<(), SearchError> {
        Ok(())
    }
    fn rank(&self, _: VerifiedHits, _: &Budget) -> Result<RankedSet, SearchError> {
        unreachable!()
    }
}
fn narrow_catalog(timeout: bool) -> (Catalog<NarrowRuntime>, Spec) {
    let base = hook(Fixture::default());
    let h = Hook::new(
        NarrowRuntime {
            stamp: base.runtime.current().0,
            timeout,
        },
        base.expander,
        base.config,
    );
    let mut s = spec();
    s.query = "gundamAB".into();
    s.pages[0].count = 1;
    s.pages.push(Page {
        kind: Album,
        count: 1,
        offset: 0,
    });
    let scope = directories(&decode(FOLDERS.as_bytes()).unwrap(), &[], true)
        .ok()
        .unwrap();
    let catalog = h
        .recall(&s, &scope, false, Instant::now() + Duration::from_secs(2))
        .ok()
        .unwrap();
    (catalog, s)
}
#[test]
fn narrow_mixed_window_keeps_album_and_requires_clipped_song() {
    let (catalog, s) = narrow_catalog(false);
    let plan = catalog.plan(&s, 64).ok().unwrap();
    assert!(plan
        .items
        .iter()
        .any(|c| c.hit.key.kind == Album && c.hit.key.id == "7"));
    assert_eq!(
        plan.items.iter().filter(|c| c.hit.key.kind == Song).count(),
        3
    );
    assert_eq!(plan.required, vec![(Song, 1)]);
}
#[test]
fn narrow_extension_deadline_blocks_empty_enumeration() {
    let (catalog, s) = narrow_catalog(true);
    assert!(matches!(catalog.plan(&s, 64), Err(Unavailable)));
}

#[test]
fn parity_stock_build_pin() {
    assert!(stock_matches("0.64.2", "0.64.2 (10114574)"));
    for other in [
        "0.64.3",
        "0.64.20",
        "0.64.2 (invalid)",
        "0.64.2 (10114574) extra",
    ] {
        assert!(!stock_matches("0.64.2", other));
    }
    assert!(!stock_matches("0.64.2 (10114574)", "0.64.2 (10114575)"));
}

#[test]
fn parity_song_quota_requires_complete_prefix() {
    let scope = directories(&decode(FOLDERS.as_bytes()).unwrap(), &[], true)
        .ok()
        .unwrap();
    for (n, cut, ok) in [
        (35, vec![Cut::Quota], true),
        (19, vec![Cut::Quota], false),
        (35, vec![Cut::Quota, Cut::Hard], false),
    ] {
        let h = hook(Fixture {
            n,
            cut,
            ..Default::default()
        });
        let s = spec();
        let result = h.recall(&s, &scope, false, Instant::now() + Duration::from_secs(1));
        assert_eq!(result.is_ok(), ok);
        if let Ok(catalog) = result {
            let plan = catalog.plan(&s, 64).ok().unwrap();
            assert_eq!(plan.items.len(), 22);
            assert!(plan.complete(&[]).is_err());
        }
    }
}

#[tokio::test]
async fn parity_rich_fallback_json_xml() {
    let comment = "歌曲".repeat(1200);
    for (fmt,payload) in [
 ("json",serde_json::json!({"subsonic-response":{"status":"ok","searchResult3":{"song":[{"title":"周杰伦","comment":comment,"artists":[{"name":"YOASOBI","role":null}]}]}}}).to_string()),
 ("xml",format!(r#"<subsonic-response status="ok"><searchResult3><song title="望郷" comment="{comment}"><artists name="YOASOBI"/></song></searchResult3></subsonic-response>"#))]{
 let expected=payload.clone();
 let (config,server)=serve(Router::new().fallback(move |r:Request|{
 let data=payload.clone();
 async move{if r.uri().path().contains("getMusicFolders"){FOLDERS.into()}else{data}}
 })).await;
 let mut h=hook(Fixture::default());
 h.config.stock_version=None;
 let mut s=search();
 s.params[0].1=fmt.into();
 let r=h.handle(s,Request::get("/rest/search3").body(Body::empty()).unwrap(),Pool::new(config).unwrap()).await;
 assert_eq!(r.status(),200);
 assert_eq!(body(r).await,expected);
 server.abort();
 }
}

#[tokio::test]
async fn fallback_credential_suffixes_and_music_keys() {
    for (key, status) in [
        ("db_password", 502),
        ("myToken", 502),
        ("api_key", 502),
        ("client_secret", 502),
        ("key", 200),
        ("initialKey", 200),
        ("sortKey", 200),
        ("lyrics", 200),
    ] {
        let song = format!("<song {key}='ordinary'/>");
        let expected = song.clone();
        let (config, server) = serve(Router::new().fallback(move |r: Request| { let song=song.clone(); async move {
            match r.uri().path() {
                "/rest/getMusicFolders.view" => FOLDERS.to_owned(),
                "/rest/search3" => format!(r#"<subsonic-response status="ok"><searchResult3>{song}</searchResult3></subsonic-response>"#),
                _ => panic!("unexpected read"),
            }
        }})).await;
        let mut h = hook(Fixture::default());
        h.config.stock_version = None;
        let mut s = search();
        s.params[0].1 = "xml".into();
        let response = h
            .handle(
                s,
                Request::get("/rest/search3?p=sentinel")
                    .body(Body::empty())
                    .unwrap(),
                Pool::new(config).unwrap(),
            )
            .await;
        assert_eq!(response.status(), status, "{key}");
        let data = body(response).await;
        if status == 502 {
            assert!(data.is_empty());
        } else {
            assert!(data.contains(&expected));
        }
        server.abort();
    }
}

#[tokio::test]
async fn song_credentials_and_shape_checked_before_projection_and_fallback() {
    use serde_json::json;
    for (header, secret, extension, nested, status) in [
        (
            "authorization",
            "other",
            json!({"colorToken":"blue"}),
            true,
            502,
        ),
        (
            "authorization",
            "123456",
            json!({"label":123456}),
            false,
            502,
        ),
        (
            "authorization",
            "123456",
            json!({"label":123456.0}),
            false,
            502,
        ),
        (
            "authorization",
            "blue",
            json!({"label":"shade blue"}),
            false,
            502,
        ),
        (
            "x-nd-authorization",
            "blue",
            json!({"colorToken":"blue"}),
            false,
            502,
        ),
        (
            "authorization",
            "other",
            json!({"colorToken":"blue"}),
            false,
            200,
        ),
        (
            "authorization",
            "blue",
            json!({"label":"bluebird"}),
            false,
            200,
        ),
    ] {
        for enhanced in [false, true] {
            let row = json!({"musicFolderId":1,"id":"0","title":"ok","extension":extension});
            let songs = if nested { json!([[row]]) } else { json!([row]) };
            let result =
                json!({"subsonic-response":{"status":"ok","searchResult3":{"song":songs}}})
                    .to_string();
            let single = json!({"subsonic-response":{"status":"ok","serverVersion":"test","song":if nested {songs} else {row}}}).to_string();
            let (config, server) = serve(Router::new().fallback(move |r: Request| {
                let data = match r.uri().path() {
                    "/rest/getMusicFolders.view" => FOLDERS.to_owned(),
                    "/rest/getSong.view" if enhanced => single.clone(),
                    "/rest/search3" if !enhanced => result.clone(),
                    _ => panic!("unexpected request"),
                };
                async move { data }
            }))
            .await;
            let mut h = hook(Fixture {
                n: 1,
                ..Default::default()
            });
            if !enhanced {
                h.config.stock_version = None;
            }
            let mut s = search();
            s.params.truncate(1);
            let request = Request::get("/rest/search3?f=json")
                .header(header, format!("Bearer {secret}"))
                .body(Body::empty())
                .unwrap();
            let response = h.handle(s, request, Pool::new(config).unwrap()).await;
            assert_eq!(
                response.status(),
                status,
                "{enhanced} {header} {extension} {nested}"
            );
            server.abort();
        }
    }
}

#[tokio::test]
async fn caller_collects_query_form_and_header_secrets_together() {
    let mut s = search();
    s.params.push(("t".into(), "123456".into()));
    s.form.push(("s".into(), "salt value".into()));
    s.form.push(("p".into(), "second".into()));
    let request = Request::get("/rest/search3")
        .header("authorization", "Bearer green")
        .header("x-nd-authorization", "Bearer blue")
        .body(Body::empty())
        .unwrap();
    let (config, server) = serve(Router::new()).await;
    let caller = Caller::new(&s, request.headers(), Pool::new(config).unwrap());
    for text in [
        "sentinel",
        "second",
        "salt value",
        "salt%20value",
        "shade green",
        "shade blue",
    ] {
        assert!(!caller.safe_fallback(&V::Str(text.into())), "{text}");
    }
    assert!(!caller.safe_fallback(&V::Atom("1.23456e5".into())));
    server.abort();
}

// The base fixture emits no evidence. A real title proof is required for
// a ranked song to reach the final response.
struct AlbumLease(Lease);
impl SearchSession for AlbumLease {
    fn stamp(&self) -> ReadStamp {
        self.0.stamp()
    }
    fn search(&self, plan: SearchPlan, budget: &Budget) -> Result<CandidateSet, SearchError> {
        let mut result = self.0.search(plan, budget)?;
        for hit in &mut result.hits {
            hit.evidence = serde_json::from_str(
                r#"[{"lane":"literal","role":"title","start":0,"end":1,"confidence":1}]"#,
            )
            .unwrap();
        }
        Ok(result)
    }
    fn rank(&self, hits: VerifiedHits, budget: &Budget) -> Result<RankedSet, SearchError> {
        self.0.rank(hits, budget)
    }
    fn check(&self, refs: &[EntityRef]) -> Result<(), SearchError> {
        self.0.check(refs)
    }
}

struct AlbumRuntime(Fixture);
impl Runtime for AlbumRuntime {
    type Session = AlbumLease;
    type Guard = ();
    fn current(&self) -> (ReadStamp, RoutingEpoch) {
        self.0.current()
    }
    fn acquire(&self, budget: &Budget) -> Result<AlbumLease, SearchError> {
        self.0.acquire(budget).map(AlbumLease)
    }
    fn instance(&self, st: &ReadStamp, lib: &str, key: &EntityRef, id: Option<&str>) -> bool {
        self.0.instance(st, lib, key, id)
    }
    fn guard(&self, st: &ReadStamp, route: RoutingEpoch, refs: &[EntityRef]) -> Option<()> {
        self.0.guard(st, route, refs)
    }
    fn approval(&self, st: &ReadStamp, lib: &str, key: &EntityRef) -> Option<Approval> {
        (st == &self.current().0 && lib == "1" && key.kind == Album && key.id == "approved").then(
            || Approval {
                shape: "space-90".into(),
                display: "A B".into(),
                aliases: vec![],
            },
        )
    }
}

async fn bearer_search(
    secret: &str,
    enhanced: bool,
    folders: &'static str,
    payload: String,
) -> Response {
    let xml = payload.starts_with('<');
    let (config, server) = serve(Router::new().fallback(move |r: Request| {
        let data = match r.uri().path() {
            "/rest/getMusicFolders.view" => folders.to_owned(),
            "/rest/getSong.view" if enhanced => payload.clone(),
            "/rest/search3" if !enhanced => payload.clone(),
            _ => panic!("unexpected request"),
        };
        async move { ([("x-fixture", "shade blue")], data) }
    }))
    .await;
    let mut h = hook(Fixture {
        n: 1,
        order: vec![0],
        ..Default::default()
    });
    if !enhanced {
        h.config.stock_version = None;
    }
    let h = Hook::new(AlbumRuntime(h.runtime), h.expander, h.config);
    let mut s = search();
    s.params.truncate(1);
    let format = if xml { "xml" } else { "json" };
    s.params[0].1 = format.into();
    let request = Request::get(format!("/rest/search3?f={format}"))
        .header("authorization", format!("Bearer {secret}"))
        .body(Body::empty())
        .unwrap();
    let response = h.handle(s, request, Pool::new(config).unwrap()).await;
    server.abort();
    response
}

#[tokio::test]
async fn internal_error_codes_cannot_echo_credentials() {
    for failed in [
        r#"{"subsonic-response":{"status":"failed","error":{"code":123456}}}"#,
        r#"<subsonic-response status="failed"><error code="00123456"/></subsonic-response>"#,
    ] {
        for (folders, song) in [(failed, SONG), (FOLDERS, failed)] {
            let response = bearer_search("123456", true, folders, song.into()).await;
            assert_eq!(response.status(), 502);
            assert!(!body(response).await.contains("123456"));
        }
    }
}

#[tokio::test]
async fn xml_entity_separators_survive_inspection_and_headers_are_rebuilt() {
    let xml = r#"<subsonic-response status="ok">
        <searchResult3><song><label>&#120; &#98;lue</label></song></searchResult3>
    </subsonic-response>"#;
    let root = decode(xml.as_bytes()).unwrap();
    let result = root["searchResult3"].object().unwrap();
    let song = array(result, "song").unwrap()[0].object().unwrap();
    assert_eq!(
        song["label"].object().unwrap()["#text"].string(),
        Some("x blue")
    );
    let response = bearer_search("blue", false, FOLDERS, xml.into()).await;
    assert_eq!(response.status(), 502);
    assert!(body(response).await.is_empty());

    let clean = xml.replace("lue", "luebird");
    let response = bearer_search("blue", false, FOLDERS, clean.clone()).await;
    assert_eq!(response.status(), 200);
    assert!(!response.headers().contains_key("x-fixture"));
    assert_eq!(body(response).await, clean);
}

fn search_payload(enhanced: bool, fields: &str) -> String {
    let song = format!(r#"{{"id":"0","musicFolderId":1,"title":"ok",{fields}}}"#);
    let result = if enhanced {
        format!(r#""serverVersion":"test","song":{song}"#)
    } else {
        format!(r#""searchResult3":{{"song":[{song}]}}"#)
    };
    format!(r#"{{"subsonic-response":{{"status":"ok",{result}}}}}"#)
}

#[tokio::test]
async fn both_song_paths_reject_exact_credential_tokens() {
    for (secret, raw) in [
        ("123", "123"),
        ("a-b", r#""shade a-b""#),
        ("9007199254740993", "9.007199254740993e15"),
    ] {
        for enhanced in [false, true] {
            let data = search_payload(enhanced, &format!(r#""extension":{{"label":{raw}}}"#));
            let response = bearer_search(secret, enhanced, FOLDERS, data).await;
            assert_eq!(response.status(), 502, "{raw} {enhanced}");
        }
    }
}

#[tokio::test]
async fn album_array_repair_requires_projection_and_matching_approval() {
    for (enhanced, id, secret, status) in [
        (true, "approved", "other", 200),
        (true, "unapproved", "other", 502),
        (false, "approved", "other", 502),
        (true, "approved", "A B", 502),
    ] {
        let fields = format!(r#""albumId":"{id}","album":"A \u0090B","albums":["A \u0090B"]"#);
        let data = search_payload(enhanced, &fields);
        let response = bearer_search(secret, enhanced, FOLDERS, data).await;
        assert_eq!(response.status(), status, "{id} {enhanced} {secret}");
        if status == 200 {
            let data = body(response).await;
            assert!(data.contains(r#""album":"A B""#), "{data}");
            assert!(!data.contains("albums") && !data.contains('\u{90}'));
        }
    }
}

#[tokio::test]
async fn subsonic_boolean_echo_stops_fallback_and_hydration() {
    for secret in ["true", "false"] {
        for enhanced in [false, true] {
            let data = search_payload(enhanced, &format!(r#""extension":{{"label":{secret}}}"#));
            let response = bearer_search(secret, enhanced, FOLDERS, data).await;
            assert_eq!(response.status(), 502, "{secret} {enhanced}");
        }
    }
}

#[tokio::test]
async fn xml_fallback_preserves_legal_whitespace_between_entities() {
    let xml = |text: &str| {
        format!(
            r#"<subsonic-response status="ok"><searchResult3><song><label>{text}</label></song></searchResult3></subsonic-response>"#
        )
    };
    for (separator, expected) in [
        ("\n", "x\ny"),
        ("\t", "x\ty"),
        ("\r", "x\ry"),
        ("\r\n", "x\r\ny"),
        ("&#10;", "x\ny"),
        ("&#9;", "x\ty"),
        ("&#13;", "x\ry"),
    ] {
        let data = xml(&format!("&#120;{separator}&#121;"));
        let root = decode(data.as_bytes()).unwrap();
        let result = root["searchResult3"].object().unwrap();
        let song = array(result, "song").unwrap()[0].object().unwrap();
        assert_eq!(
            song["label"].object().unwrap()["#text"].string(),
            Some(expected)
        );
        let response = bearer_search("blue", false, FOLDERS, data.clone()).await;
        assert_eq!(response.status(), 200, "{separator:?}");
        assert_eq!(body(response).await, data);
    }
    for text in ["&#120; &#98;lue", "&#120;&#11;y", "&#120;&#144;y"] {
        let response = bearer_search("blue", false, FOLDERS, xml(text)).await;
        assert_eq!(response.status(), 502, "{text}");
    }
}

#[tokio::test]
async fn xml_fallback_normalizes_literal_attribute_whitespace_before_echo_check() {
    for (separator, status) in [
        ("\t", 502),
        ("\r", 502),
        ("\n", 502),
        ("\r\n", 502),
        ("&#9;", 200),
    ] {
        let (config, server) = serve(Router::new().fallback(move |r: Request| async move {
            match r.uri().path() {
                "/rest/getMusicFolders.view" => FOLDERS.to_owned(),
                "/rest/search3" => format!(r#"<subsonic-response status="ok"><searchResult3><song title="orchid{separator}river 84"/></searchResult3></subsonic-response>"#),
                _ => panic!("unexpected read"),
            }
        })).await;
        let mut h = hook(Fixture::default());
        h.config.stock_version = None;
        let mut s = search();
        s.params[0].1 = "xml".into();
        s.params[2].1 = "orchid river 84".into();
        let request = Request::get("/rest/search3?p=orchid%20river%2084")
            .body(Body::empty())
            .unwrap();
        let response = h.handle(s, request, Pool::new(config).unwrap()).await;
        server.abort();
        assert_eq!(response.status(), status, "{separator:?}");
    }
}

#[tokio::test]
async fn rich_get_song_keeps_legal_metadata_and_checks_hidden_fields() {
    let long = "歌".repeat(2400);
    let json = search_payload(
        true,
        &format!(
            r#""albumId":42,"artistId":7,"artist":"A\tB","artists":[{{"id":7,"name":"Singer","role":null}}],"displayArtist":"  ","genres":[{{"name":"Pop"}}],"bpm":90,"moods":["calm","soft"],"replayGain":{{"trackGain":-1.2}},"lyrics":[{{"line":[{{"value":"a\r\nb\t{long}"}}]}}],"comment":"one\ntwo""#
        ),
    );
    let xml = format!(
        r#"<subsonic-response status="ok" serverVersion="test"><song id="0" title="ok" musicFolderId="1" albumId="42" artistId="7" artist="A&#9;B" displayArtist="  " bpm="90" comment="one&#10;two"><artists id="7" name="Singer"/><genres name="Pop"/><moods>calm</moods><moods>soft</moods><replayGain trackGain="-1.2"/><lyrics><line>a&#13;&#10;b&#9;{long}</line><line>next</line></lyrics></song></subsonic-response>"#
    );
    for payload in [json, xml] {
        let response = bearer_search("other", true, FOLDERS, payload).await;
        assert_eq!(response.status(), 200);
        assert!(!response.headers().contains_key("x-fixture"));
        let data = body(response).await;
        assert!(!data.contains("lyrics") && !data.contains("comment") && !data.contains(&long));
        let root = decode(data.as_bytes()).unwrap();
        let songs = array(root["searchResult3"].object().unwrap(), "song").unwrap();
        assert_eq!(songs.len(), 1);
        let song = songs[0].object().unwrap();
        assert_eq!(song["title"].string(), Some("ok"));
        assert_eq!(song["artist"].string(), Some("A\tB"));
        assert_eq!(song["albumId"].text(), Some("42"));
    }
    for (fields, xml, detail) in [
        (
            r#""lyrics":{"private_token":"x"}"#,
            "<lyrics private_token=\"x\"/>",
            "key",
        ),
        (
            r#""lyrics":{"label":"shade blue"}"#,
            "<lyrics label=\"shade\tblue\"/>",
            "echo",
        ),
        (
            r#""lyrics":{"label":"a\u007fb"}"#,
            "<lyrics label=\"a&#127;b\"/>",
            "text",
        ),
        (
            r#""artists":[{"libraryId":2}]"#,
            "<artists libraryId=\"2\"/>",
            "library",
        ),
    ] {
        for payload in [
            search_payload(true, fields),
            format!(
                r#"<subsonic-response status="ok" serverVersion="test"><song id="0" title="ok" musicFolderId="1">{xml}</song></subsonic-response>"#
            ),
        ] {
            let metric = format!("subsonic_502_verify_{detail}");
            let count = || {
                crate::http::diagnostics::snapshot()[&metric]
                    .as_u64()
                    .unwrap()
            };
            let before = count();
            let response = bearer_search("shade blue", true, FOLDERS, payload).await;
            assert_eq!(response.status(), 502);
            assert!(body(response).await.is_empty());
            assert!(count() > before, "{metric}");
        }
    }
    for title in [" ", "a\tb", "a\nb", &long] {
        let payload = SONG.replace(
            r#""title":"ok""#,
            &format!(r#""title":{}"#, serde_json::json!(title)),
        );
        assert_eq!(
            bearer_search("other", true, FOLDERS, payload)
                .await
                .status(),
            502
        );
    }
}

#[derive(Clone)]
struct ColdRecall {
    stamp: ReadStamp,
    calls: Arc<AtomicUsize>,
    stale: bool,
}
impl Runtime for ColdRecall {
    type Session = Self;
    type Guard = ();
    fn current(&self) -> (ReadStamp, RoutingEpoch) {
        (self.stamp(), RoutingEpoch(1))
    }
    fn acquire(&self, _: &Budget) -> Result<Self, SearchError> {
        Ok(self.clone())
    }
    fn instance(&self, _: &ReadStamp, _: &str, _: &EntityRef, _: Option<&str>) -> bool {
        true
    }
    fn approval(&self, _: &ReadStamp, _: &str, _: &EntityRef) -> Option<Approval> {
        None
    }
    fn guard(&self, _: &ReadStamp, _: RoutingEpoch, refs: &[EntityRef]) -> Option<()> {
        assert_eq!(refs.iter().filter(|r| r.kind == Album).count(), 1);
        Some(())
    }
}
impl SearchSession for ColdRecall {
    fn stamp(&self) -> ReadStamp {
        self.stamp.clone()
    }
    fn search(&self, plan: SearchPlan, b: &Budget) -> Result<CandidateSet, SearchError> {
        assert_eq!(plan.limit, 129);
        let mut set = CandidateSet {
            hits: vec![],
            stamp: self.stamp(),
            cut: vec![],
        };
        if plan.q != "gundamAB" {
            let mut hit = candidate(Song, 99).hit;
            hit.evidence = serde_json::from_value(serde_json::json!([{
                "lane":"literal", "role":"main", "start":0, "end":1,
                "relation":"7", "related":{"kind":"artist","id":"7"}, "confidence":1
            }]))
            .unwrap();
            set.hits.push(hit);
        } else if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            if self.stale {
                return Err(SearchError::Stale);
            }
            std::thread::sleep(Duration::from_millis(110));
            b.check(Instant::now())?;
            panic!("local 100ms limit did not fire");
        } else {
            set.hits = (0..20)
                .map(|i| {
                    let mut hit = candidate(Song, i).hit;
                    hit.evidence = serde_json::from_str(
                        r#"[{"lane":"literal","role":"title","start":0,"end":1,"confidence":1}]"#,
                    )
                    .unwrap();
                    hit
                })
                .collect();
            set.cut.push(Cut::Soft);
        }
        Ok(set)
    }
    fn rank(&self, v: VerifiedHits, _: &Budget) -> Result<RankedSet, SearchError> {
        assert_eq!(v.accepted.len(), 20);
        Ok(RankedSet {
            order: (0..20).collect(),
            folded: vec![],
        })
    }
    fn check(&self, _: &[EntityRef]) -> Result<(), SearchError> {
        Ok(())
    }
}

#[tokio::test]
async fn cold_recall_retries_only_deadline_and_filters_unproven_alias() {
    let (config, server) = serve(Router::new().fallback(|r: Request| async move {
        match r.uri().path() {
            "/rest/getMusicFolders.view" => FOLDERS.to_owned(),
            "/rest/getSong.view" => {
                let id = r.uri().query().unwrap().split("&id=").nth(1).unwrap();
                serde_json::json!({"subsonic-response":{
                    "status":"ok", "serverVersion":"test",
                    "song":{"id":id,"title":"ok","albumId":"shared","artists":[{"id":7,"name":"A"}]}
                }})
                .to_string()
            }
            _ => panic!("unexpected fallback"),
        }
    }))
    .await;
    let pool = Pool::new(config).unwrap();
    for stale in [false, true] {
        let mut base = hook(Fixture::default());
        base.config.wan = true;
        let source = ColdRecall {
            stamp: base.runtime.current().0,
            calls: Arc::default(),
            stale,
        };
        let hook = Hook::new(source, base.expander, base.config);
        let mut s = search();
        s.term = "gundamAB".into();
        s.params.extend([
            ("albumCount".into(), "0".into()),
            ("artistCount".into(), "0".into()),
        ]);
        let proof = CommitProof::default();
        let request = Request::get("/rest/search3")
            .extension(proof.clone())
            .body(Body::empty())
            .unwrap();
        let counts = crate::http::diagnostics::snapshot();
        let response = hook.handle(s, request, pool.clone()).await;
        let after = crate::http::diagnostics::snapshot();
        if stale {
            assert_eq!(response.status(), 503);
            assert_eq!(hook.runtime.calls.load(Ordering::SeqCst), 1);
            assert!(after["subsonic_503_recall"].as_u64() > counts["subsonic_503_recall"].as_u64());
            assert!(proof.0.get().is_none());
        } else {
            assert_eq!(response.status(), 200);
            assert_eq!(hook.runtime.calls.load(Ordering::SeqCst), 2);
            assert!(
                after["subsonic_extension_unproven"].as_u64()
                    > counts["subsonic_extension_unproven"].as_u64()
            );
            assert!(proof.0.get().unwrap().deadline.unwrap() <= Instant::now() + Budget::HARD);
            let data = decode(body(response).await.as_bytes()).unwrap();
            let songs = array(data["searchResult3"].object().unwrap(), "song").unwrap();
            assert_eq!(songs.len(), 20);
            for (i, song) in songs.iter().enumerate() {
                assert_eq!(
                    song.object().unwrap()["id"].string().unwrap(),
                    i.to_string()
                );
            }
        }
    }
    server.abort();
}

#[derive(Clone)]
struct WindowRuntime {
    stamp: ReadStamp,
    work: bool,
    count: usize,
    cut: bool,
}
impl Runtime for WindowRuntime {
    type Session = Self;
    type Guard = ();
    fn current(&self) -> (ReadStamp, RoutingEpoch) {
        (self.stamp(), RoutingEpoch(1))
    }
    fn acquire(&self, _: &Budget) -> Result<Self, SearchError> {
        Ok(self.clone())
    }
    fn instance(&self, _: &ReadStamp, _: &str, _: &EntityRef, _: Option<&str>) -> bool {
        true
    }
    fn guard(&self, _: &ReadStamp, _: RoutingEpoch, _: &[EntityRef]) -> Option<()> {
        Some(())
    }
    fn approval(&self, _: &ReadStamp, _: &str, _: &EntityRef) -> Option<Approval> {
        None
    }
}
impl SearchSession for WindowRuntime {
    fn stamp(&self) -> ReadStamp {
        self.stamp.clone()
    }
    fn search(&self, p: SearchPlan, _: &Budget) -> Result<CandidateSet, SearchError> {
        let lane = if self.work { "work_kb" } else { "literal" };
        let evidence: Vec<_> = serde_json::from_value(serde_json::json!([{
            "lane":lane,"role":"title","start":0,"end":1,"confidence":1
        }]))
        .unwrap();
        let hits = if p.kinds.contains(&Song) {
            (0..self.count.min(p.limit))
                .map(|i| {
                    let mut hit = candidate(Song, i).hit;
                    hit.mask = if self.work { 32 } else { 1 };
                    hit.evidence = evidence.clone();
                    hit
                })
                .collect()
        } else {
            vec![]
        };
        let cut = if hits.is_empty() || !self.cut {
            vec![]
        } else {
            vec![Cut::Quota]
        };
        Ok(CandidateSet {
            stamp: self.stamp(),
            hits,
            cut,
        })
    }
    fn rank(&self, hits: VerifiedHits, _: &Budget) -> Result<RankedSet, SearchError> {
        assert!(hits.accepted.iter().all(|a| !a.proof.is_empty()));
        Ok(RankedSet {
            order: hits.accepted.into_iter().map(|a| a.hit).collect(),
            folded: vec![],
        })
    }
    fn check(&self, _: &[EntityRef]) -> Result<(), SearchError> {
        Ok(())
    }
}

#[tokio::test]
async fn stock_pages_clamp_before_quota_and_only_fallback_for_deep_offsets() {
    let fallbacks = Arc::new(AtomicUsize::new(0));
    let calls = fallbacks.clone();
    let (config,server) = serve(Router::new().fallback(move |r: Request| {
        let calls = calls.clone();
        async move {
            let query = r.uri().query().unwrap();
            match r.uri().path() {
                "/rest/getMusicFolders.view" => FOLDERS.to_string(),
                "/rest/getSong.view" => {
                    assert!(query.contains("u=caller") && query.contains("p=sentinel"));
                    let id = query.split_once("&id=").unwrap().1;
                    serde_json::json!({"subsonic-response":{"status":"ok","serverVersion":"test","song":{"musicFolderId":1,"id":id,"title":"中文"}}}).to_string()
                }
                "/rest/search3" => {
                    calls.fetch_add(1, Ordering::SeqCst);
                    assert!(query.contains("songOffset=128&songCount=20"));
                    r#"{"subsonic-response":{"status":"ok","searchResult3":{"song":[]}}}"#.into()
                }
                _ => panic!("unexpected upstream request"),
            }
        }
    })).await;
    let pool = Pool::new(config).unwrap();
    for (op, work, wan, offset, count, expected) in [
        (Endpoint::Search2, true, false, 0, 100, 100),
        (Endpoint::Search3, true, false, 0, 128, 128),
        (Endpoint::Search3, true, false, 0, 500, 128),
        (Endpoint::Search3, true, false, 100, 200, 28),
        (Endpoint::Search3, false, false, 0, 50, 50),
        (Endpoint::Search3, false, false, 0, 500, 64),
        (Endpoint::Search3, false, true, 0, 500, 128),
        (Endpoint::Search3, true, false, 128, 20, 0),
    ] {
        let mut base = hook(Fixture::default());
        base.config.wan = wan;
        let source = WindowRuntime {
            stamp: base.runtime.current().0,
            work,
            count: 129,
            cut: true,
        };
        let h = Hook::new(source, base.expander, base.config);
        let mut s = search();
        s.endpoint = op;
        let mut params = format!("songOffset={offset}&songCount={count}");
        if count != 100 {
            params.push_str("&artistCount=0&albumCount=0");
        }
        s.params
            .extend(form_urlencoded::parse(params.as_bytes()).into_owned());
        let version = if op == Endpoint::Search2 { 2 } else { 3 };
        let request = Request::get(format!("/rest/search{version}?{params}"))
            .body(Body::empty())
            .unwrap();
        let r = h.handle(s, request, pool.clone()).await;
        assert_eq!(r.status(), 200);
        let data: serde_json::Value = serde_json::from_str(&body(r).await).unwrap();
        let songs = data["subsonic-response"][format!("searchResult{version}")]["song"]
            .as_array()
            .unwrap();
        assert_eq!(songs.len(), expected);
        for (i, song) in songs.iter().enumerate() {
            assert_eq!(song["id"], (offset + i).to_string());
        }
        assert_eq!(fallbacks.load(Ordering::SeqCst), usize::from(offset == 128));
    }

    for (candidate_count, cut, visible) in [(110, false, 110), (140, true, 128)] {
        for requested in [63, 64, 65, 100, 127, 128, 129, 200] {
            let base = hook(Fixture::default());
            let source = WindowRuntime {
                stamp: base.runtime.current().0,
                work: true,
                count: candidate_count,
                cut,
            };
            let h = Hook::new(source, base.expander, base.config);
            let mut s = search();
            let query = format!("songOffset=0&songCount={requested}&artistCount=0&albumCount=0");
            s.params
                .extend(form_urlencoded::parse(query.as_bytes()).into_owned());
            let request = Request::get(format!("/rest/search3?{query}"))
                .body(Body::empty())
                .unwrap();
            let response = h.handle(s, request, pool.clone()).await;
            assert_eq!(
                response.status(),
                200,
                "candidates={candidate_count} songCount={requested}"
            );
            let data: serde_json::Value = serde_json::from_str(&body(response).await).unwrap();
            let songs = data["subsonic-response"]["searchResult3"]["song"]
                .as_array()
                .unwrap();
            assert_eq!(songs.len(), visible.min(requested));
            for (index, song) in songs.iter().enumerate() {
                assert_eq!(song["id"], index.to_string());
            }
        }
    }
    server.abort();
}

struct WindowBatch(std::sync::Mutex<Vec<usize>>);
impl PrivateBatch for WindowBatch {
    fn peer(&self) -> BatchPeer {
        BatchPeer {
            ip: "127.0.0.1".parse().unwrap(),
            https: true,
            ca_verified: true,
            client_certificate: true,
            source: stamp(),
        }
    }
    fn resolve(
        &self,
        peer: BatchPeer,
        form: String,
    ) -> std::pin::Pin<Box<dyn Future<Output = Response> + Send + '_>> {
        assert!(peer.valid(&stamp()));
        assert!(form.len() <= 65536 && form.split('&').count() <= 128);
        assert!(
            form.contains("shape=search3&musicFolderId=1")
                && form.contains("u=caller")
                && form.contains("p=sentinel")
        );
        let mut songs: Vec<_> = form_urlencoded::parse(form.as_bytes())
            .filter(|(k, _)| k == "songId")
            .map(|(_, id)| serde_json::json!({"id":id}))
            .collect();
        assert!((1..=64).contains(&songs.len()));
        self.0.lock().unwrap().push(songs.len());
        songs.reverse();
        Box::pin(async move {
            serde_json::json!({"subsonic-response":{"status":"ok","version":"1.16.1","resolve":{"musicFolderId":[1],"song":songs}}}).to_string().into_response()
        })
    }
}

#[tokio::test]
async fn batch_splits_on_count_and_encoded_length_and_restores_plan_order() {
    let scope = directories(&decode(FOLDERS.as_bytes()).unwrap(), &[], true)
        .ok()
        .unwrap();
    for long in [false, true] {
        let caller = Caller::new(
            &search(),
            &Default::default(),
            Pool::new(Default::default()).unwrap(),
        );
        let batch = WindowBatch(Default::default());
        let candidates: Vec<_> = (0..128)
            .map(|i| {
                let mut c = candidate(Song, i);
                if long {
                    c.hit.key.id.push_str(&"曲".repeat(240));
                }
                c
            })
            .collect();
        let plan = Plan {
            items: candidates.iter().collect(),
            required: vec![(Song, 128)],
        };
        let rows = caller
            .batch(&batch, &stamp(), &spec(), &scope, &plan)
            .await
            .ok()
            .unwrap();
        assert_eq!(rows.len(), 128);
        for (row, candidate) in rows.into_iter().zip(candidates) {
            assert_eq!(
                row.unwrap()["id"].string(),
                Some(candidate.hit.key.id.as_str())
            );
        }
        let sizes = batch.0.into_inner().unwrap();
        if long {
            assert!(sizes.len() > 2)
        } else {
            assert_eq!(sizes, [64, 64])
        }
    }
}

// Synthetic segments only. Never embed the upstream image capability in a fixture.
fn artist_image() -> String {
    format!(
        "https://images.example.org/share/img/eyJ{}.eyJ{}.{}?size=600",
        "a".repeat(33),
        "b".repeat(80),
        "c".repeat(43)
    )
}

fn checked_row(caller: &Caller, spec: &Spec, kind: Kind, row: Obj) -> Flow<Verified> {
    caller.check_row(kind, &row)?;
    let verified = verify(
        &Fixture::default(),
        &stamp(),
        spec,
        &candidate(kind, 0),
        row,
        true,
        &mut vec![],
    )?;
    verified.check_caller(caller)?;
    Ok(verified)
}

#[tokio::test]
async fn justice_artist_image_is_discarded_before_search3_rendering() {
    let url = artist_image();
    assert!(!metadata_text(&url));
    for json in [true, false] {
        let mut s = search();
        s.term = "Justice".into();
        if !json {
            s.params[0].1 = "xml".into();
            s.form = std::mem::take(&mut s.params);
        }
        let caller = Caller::new(
            &s,
            &Default::default(),
            Pool::new(Default::default()).unwrap(),
        );
        let spec = Spec::parse(&s).unwrap();
        let payload = if json {
            serde_json::json!({"subsonic-response":{"status":"ok","artist":{
                "id":"0","name":"Justice","artistImageUrl":url,
                "album":[{"name":"†"},{"name":" ＪＵＳＴＩＣＥ / Justice (Disc 1) "}]
            }}})
            .to_string()
        } else {
            format!(
                r#"<subsonic-response status="ok"><artist id="0" name="Justice" artistImageUrl="{url}"><album name="†"/></artist></subsonic-response>"#
            )
        };
        let root = decode(payload.as_bytes()).unwrap();
        let artist = root["artist"].object().unwrap();
        assert!(!caller.safe_fallback(&root["artist"]));
        let mut without_image = artist.clone();
        without_image.remove("artistImageUrl");
        let baseline = checked_row(&caller, &spec, Artist, without_image)
            .ok()
            .unwrap();
        let verified = checked_row(&caller, &spec, Artist, artist.clone())
            .ok()
            .unwrap();
        assert!(verified.row == baseline.row);
        let response = render(&spec, &meta_default(), vec![verified]).ok().unwrap();
        assert_eq!(response.status(), 200);
        let data = body(response).await;
        assert!(data.contains("Justice"));
        assert!(!data.contains("artistImageUrl") && !data.contains("/share/img/"));
    }
}

#[test]
fn artist_image_exception_preserves_raw_checks_and_scope() {
    let caller = Caller::new(
        &search(),
        &Default::default(),
        Pool::new(Default::default()).unwrap(),
    );
    let url = artist_image();
    let check = |kind, key: &str, value: V| {
        let mut obj = row(kind, 0);
        obj.insert(key.into(), value);
        checked_row(&caller, &spec(), kind, obj)
    };
    for (kind, key, value) in [
        (Song, "artistImageUrl", url.clone()),
        (Album, "artistImageUrl", url.clone()),
        (Artist, "sortName", url.clone()),
        (Artist, "artistImageUrl", url.replace("/img/", "/other/")),
        (
            Artist,
            "artistImageUrl",
            url.replace("images", "user@images"),
        ),
        (Artist, "artistImageUrl", url.replace("eyJ", "eyX")),
        (Artist, "artistImageUrl", url.replace("?size", "x?size")),
        (Artist, "artistImageUrl", format!("{url}&extra=1")),
        (Artist, "artistImageUrl", format!("{url}\u{7f}")),
        (Artist, "artistImageUrl", "password:fixture".into()),
    ] {
        assert!(matches!(
            check(kind, key, V::Str(value)),
            Err(Verify(Metric::subsonic_502_verify_text))
        ));
    }
    assert!(matches!(
        check(
            Artist,
            "artistImageUrl",
            V::Array(vec![V::Str(url.clone())])
        ),
        Err(Verify(Metric::subsonic_502_verify_text))
    ));
    assert!(matches!(
        check(
            Artist,
            "artistImageUrl",
            V::Str(url.replace("images", "sentinel"))
        ),
        Err(Verify(Metric::subsonic_502_verify_echo))
    ));
}

mod search_log;
