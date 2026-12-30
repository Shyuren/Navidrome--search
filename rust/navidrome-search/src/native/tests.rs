use super::*;
#[path = "gates.rs"]
mod gates;
use super::json::Value;
use axum::{
    body::{to_bytes, Body},
    http::HeaderMap,
    Router,
};
use search_runtime::{
    AuthEpoch, CandidateSet, Cut, DeletionEpoch, Hit, LogicalRevision, Pair, PhysicalRevision,
    RankedSet, SearchPlan, VisibleSeq,
};
use std::collections::VecDeque;
use std::sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    Mutex,
};
use tokio::{net::TcpListener, task::JoinHandle};

fn parse(path: &str, raw: &str) -> Option<NativeSpec> {
    NativeSpec::parse(path, "GET", &params(raw))
}
fn params(raw: &str) -> Vec<(String, String)> {
    raw.split('&')
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap();
            (name.into(), value.into())
        })
        .collect()
}
#[test]
fn filters() {
    let path = "/api/song";
    for method in ["POST", "HEAD"] {
        assert!(NativeSpec::parse(path, method, &params("q=test")).is_none())
    }
    for raw in [
        "q=test&debug=x",
        "q=test&title=test",
        "q=test&_start=-1",
        "q=test&_start=63",
        "q=test&_start=2&_end=1",
        "q=test&_end=1&_end=2",
        "q=test&_order=ASC",
        "q=test&_sort=name",
        "q=test&_sort=id&_order=asc",
        "q=test&library_id=1&library_id=1",
        "q=test&library_id=-2",
        "q=test&library_id=0",
        "q=test&library_id=2147483648",
        r#"q=test&filter={"library_id":true}"#,
        r#"q=test&_filters={"id":1}"#,
        r#"q=test&filter={"id":"x"}"#,
        r#"q=test&_filter={"id":"x"}"#,
        r#"filter={"q":"x"}&_filter={"q":"x"}"#,
        r#"_filters={"title":"%ZZ"}"#,
        r#"_filters={"title":"x","title":"y"}"#,
        "filter=%7B%zz%7D",
    ] {
        assert!(parse(path, raw).is_none(), "{raw}")
    }
    assert_eq!(
        parse(path, r#"title=A&title=B&filter={"title":"C"}"#)
            .unwrap()
            .term,
        "A"
    );
    let raw = r#"filter={"title":"A+B%20","year":2020,"genre_id":"A+B%","starred":true}&_sort=relevance&_order=DESC"#;
    let spec = parse(path, raw).unwrap();
    assert_eq!(spec.term, "A+B%20");
    assert_eq!(spec.params.len(), 2);
    assert_eq!(spec.params[1].0, "_filters");
    assert_eq!(spec.params[0].1, spec.params[1].1);
    assert!(spec.params[1].1.contains(r"A\u002bB\u0025"));
    let fallback = spec.fallback(&params(raw)).unwrap();
    assert!(
        !fallback.contains("_sort")
            && fallback.contains("_filters=")
            && fallback.contains("A%5Cu002bB%5Cu002520")
    );
    assert_eq!(
        parse(path, "_filters=%7B%22title%22%3A%22A%2BB%2520%22%7D")
            .unwrap()
            .term,
        spec.term
    );
    assert!(parse(path, r#"year=1&_filter={"q":"A","year":2}"#)
        .unwrap()
        .fallback_filters
        .is_none());
    for (raw, count) in [
        (r#"q=x&_filters={"id":"z"}"#, 1),
        (r#"q=x&_filters={"id":[]}"#, 0),
        (r#"q=x&_filters={"id":["z","a"]}"#, 2),
    ] {
        assert_eq!(parse(path, raw).unwrap().restrict_ids.len(), count)
    }
    let spec = parse(path, r#"q=x&id=b&id=c&_filters={"id":["z"]}"#).unwrap();
    assert!(spec.batches(0, ["z"].into_iter()).is_none());
    assert_eq!(
        spec.batches(0, ["c", "c", "b", "z"].into_iter()).unwrap()[0].uri,
        "/api/song?_filters=%7B%7D&id=c&id=b&_start=0&_end=2"
    );
    let spec = parse(path, "q=x").unwrap();
    let len = spec.batches(0, ["a"].into_iter()).unwrap()[0].uri.len();
    assert!(spec.batches(4096 - len, ["a"].into_iter()).is_some());
    assert!(spec.batches(4097 - len, ["a"].into_iter()).is_none());
    assert!(spec.batches(4096 - len, ["ab", "a"].into_iter()).is_none());
}
#[test]
fn bounded_json() {
    for raw in [
        "1e999",
        "NaN",
        "-01",
        "[1,]",
        r#""\uD800""#,
        r#"{"a":1,"\u0061":2}"#,
        &"[".repeat(70),
    ] {
        assert!(Value::parse(raw).is_none())
    }
    let value = Value::parse(r#"["\uD83D\uDE00",true,null,false,-2.25e-1,"\t\b\r\n\f"]"#).unwrap();
    let mut out = String::new();
    value.encode(&mut out);
    assert!(out.contains('😀') && Value::parse(&out) == Some(value))
}
fn stamp() -> ReadStamp {
    ReadStamp {
        source_key: "source".into(),
        source_instance: "instance".into(),
        owner_fingerprint: "owner".into(),
        generation: "current".into(),
        logical_revision: LogicalRevision(1),
        physical_revision: PhysicalRevision(1),
        visible_seq: VisibleSeq(1),
        authorization_epoch: AuthEpoch(1),
        deletion_epoch: DeletionEpoch(1),
        policy_version: "v".into(),
        kb_version: "k".into(),
        bindings_digest: "b".into(),
        alias_version: String::new(),
    }
}
#[derive(Default)]
struct Fake {
    recall_hits: Option<fn(&str) -> Vec<Hit>>,
    count: usize,
    cut: bool,
    invalid: bool,
    fold: bool,
    stale: bool,
    delay: bool,
    revoke: bool,
    approvals: Arc<[Approval]>,
    calls: AtomicUsize,
    ranks: AtomicUsize,
    live: Arc<AtomicUsize>,
    extensions: AtomicUsize,
    checks: AtomicUsize,
}
struct Session(Arc<Fake>);
impl Drop for Session {
    fn drop(&mut self) {
        self.0.live.fetch_sub(1, SeqCst);
    }
}
struct Fixture(Arc<Fake>);
impl Backend for Fixture {
    type Session = Session;
    type CommitGuard<'guard> = ();
    fn ready(&self) -> bool {
        true
    }
    fn acquire(&self, _: &Budget) -> Result<Session, SearchError> {
        self.0.live.fetch_add(1, SeqCst);
        Ok(Session(self.0.clone()))
    }
    fn aliases(&self) -> Arc<AliasSnapshot> {
        Arc::default()
    }
    fn approvals(&self, _: &ReadStamp) -> Result<Arc<[Approval]>, SearchError> {
        Ok(if self.0.revoke && self.0.ranks.load(SeqCst) > 0 {
            Arc::default()
        } else {
            self.0.approvals.clone()
        })
    }
    fn commit_guard(
        &self,
        _: &ReadStamp,
        _: &[EntityRef],
        _: &[Approval],
    ) -> Result<(), SearchError> {
        if self.0.stale {
            Err(SearchError::Stale)
        } else {
            Ok(())
        }
    }
}
fn id(index: usize) -> String {
    match index {
        0 => "a".into(),
        1 => "z".into(),
        _ => index.to_string(),
    }
}
impl SearchSession for Session {
    fn stamp(&self) -> ReadStamp {
        stamp()
    }
    fn search(&self, plan: SearchPlan, budget: &Budget) -> Result<CandidateSet, SearchError> {
        assert_eq!(plan.limit, 129);
        assert_eq!(plan.offset, 0);
        assert_eq!(plan.filters.year_min, None);
        assert_eq!(plan.filters.year_max, None);
        assert!(plan.filters.genres.is_empty());
        assert!(plan.libraries.contains(&"1".into()));
        self.0.calls.fetch_add(1, SeqCst);
        if let Some(hits) = self.0.recall_hits {
            return Ok(CandidateSet {
                stamp: stamp(),
                hits: hits(&plan.q),
                cut: vec![],
            });
        }
        if self.0.delay && plan.q != "gundamAB" {
            self.0.extensions.fetch_add(1, SeqCst);
            std::thread::sleep(Duration::from_millis(110));
            budget.check(Instant::now())?
        }
        Ok(CandidateSet {
            stamp: stamp(),
            hits: (0..self.0.count)
                .map(|index| Hit {
                    key: EntityRef {
                        kind: plan.kinds[0],
                        id: id(index),
                    },
                    library: "1".into(),
                    score: 1,
                    mask: 0,
                    evidence: vec![],
                })
                .collect(),
            cut: if self.0.cut { vec![Cut::Quota] } else { vec![] },
        })
    }
    fn rank(&self, verified: VerifiedHits, _: &Budget) -> Result<RankedSet, SearchError> {
        self.0.ranks.fetch_add(1, SeqCst);
        assert!(verified.accepted.iter().all(|item| !item.primary_complete));
        let mut order = verified
            .accepted
            .iter()
            .map(|item| item.hit)
            .collect::<Vec<_>>();
        order.sort();
        if self.0.invalid {
            order.push(99)
        }
        Ok(RankedSet {
            order,
            folded: if self.0.fold {
                vec![Pair {
                    kept: 0,
                    dropped: 1,
                }]
            } else {
                vec![]
            },
        })
    }
    fn check(&self, _: &[EntityRef]) -> Result<(), SearchError> {
        self.0.checks.fetch_add(1, SeqCst);
        Ok(())
    }
}

type Seen = Arc<Mutex<Vec<(String, HeaderMap)>>>;
struct Harness {
    hook: Arc<NativeHook<Fixture>>,
    config: Config,
    pool: Pool,
    fake: Arc<Fake>,
    replies: Arc<Mutex<VecDeque<Response>>>,
    seen: Seen,
    server: JoinHandle<()>,
}
impl Drop for Harness {
    fn drop(&mut self) {
        self.server.abort()
    }
}
fn reply(code: u16, body: impl Into<Body>) -> Response {
    Response::builder()
        .status(code)
        .header("x-total-count", "999")
        .header("etag", "old")
        .header("access-control-expose-headers", "Other")
        .header("set-cookie", "ignored=1")
        .body(body.into())
        .unwrap()
}
impl Harness {
    async fn new(fake: Fake, libraries: Vec<i32>) -> Self {
        let replies = Arc::new(Mutex::new(VecDeque::new()));
        let queue = replies.clone();
        let seen: Seen = Arc::default();
        let log = seen.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Config {
            upstream: format!("http://{}", listener.local_addr().unwrap())
                .parse()
                .unwrap(),
            ..Config::default()
        };
        let router = Router::new().fallback(move |request: Request| {
            let queue = queue.clone();
            let log = log.clone();
            async move {
                log.lock()
                    .unwrap()
                    .push((request.uri().to_string(), request.headers().clone()));
                let next = queue.lock().unwrap().pop_front();
                match next {
                    Some(response) => response,
                    None => std::future::pending().await,
                }
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let fake = Arc::new(fake);
        let hook = Arc::new(NativeHook::new(
            Arc::new(Fixture(fake.clone())),
            &config,
            libraries,
            vec![Kind::Song, Kind::Album, Kind::Artist],
            false,
        ));
        Self {
            config: config.clone(),
            pool: Pool::new(config).unwrap(),
            hook,
            fake,
            replies,
            seen,
            server,
        }
    }
    fn push(&self, response: Response) {
        self.replies.lock().unwrap().push_back(response)
    }
    async fn run(&self, path: &str, raw: &str) -> Response {
        let input = params(raw);
        let term = NativeSpec::parse(path, "GET", &input).unwrap().term;
        let endpoint = match path.trim_end_matches('/') {
            "/api/song" => Endpoint::Song,
            "/api/artist" => Endpoint::Artist,
            _ => Endpoint::Album,
        };
        let search = Search {
            endpoint,
            mode: Mode::Ids,
            term,
            params: input,
            form: vec![],
            libraries: vec![],
            deadline: tokio::time::Instant::now() + Duration::from_secs(2),
        };
        let request = Request::get(format!("{path}?{raw}"))
            .header("authorization", "fixture")
            .header("cookie", "caller=1")
            .header("connection", "x-remove")
            .header("x-remove", "removed")
            .header("remote-user", "removed")
            .body(Body::empty())
            .unwrap();
        self.hook.handle(search, request, self.pool.clone()).await
    }
}
async fn body(response: Response) -> String {
    String::from_utf8(
        to_bytes(response.into_body(), 3 * 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
}
fn rows(field: &str, count: usize) -> String {
    rows_for(field, 0..count)
}
fn rows_for(field: &str, indices: std::ops::Range<usize>) -> String {
    format!(
        "[{}]",
        indices
            .rev()
            .map(|index| format!(r#"{{"id":"{}","{field}":"same","libraryId":1}}"#, id(index)))
            .collect::<Vec<_>>()
            .join(",")
    )
}
const SONG: &str = "/api/song";
#[tokio::test]
async fn deterministic_648_native_requests() {
    let harness = Harness::new(
        Fake {
            count: 2,
            ..Default::default()
        },
        vec![1],
    )
    .await;
    let mut count = 0;
    for (kind, field) in [("song", "title"), ("artist", "name"), ("album", "name")] {
        for suffix in ["", "/"] {
            let path = format!("/api/{kind}{suffix}");
            for key in [field, "q", "query"] {
                for sort in ["", "relevance", field, "id"] {
                    for start in 0..3 {
                        for year in [1999, 2000, 2020] {
                            let mut raw=format!("{key}=test&year={year}&library_id=1&artist_id=aa&album_id=bb&genre_id=cc&starred=true&_start={start}&_end=2");
                            if !sort.is_empty() {
                                raw.push_str(&format!("&_sort={sort}&_order=DESC"))
                            }
                            let data = rows(field, 2);
                            harness.push(reply(200, data.clone()));
                            let mut second = reply(200, data);
                            second
                                .headers_mut()
                                .insert("x-final", "yes".parse().unwrap());
                            harness.push(second);
                            let result = harness.run(&path, &raw).await;
                            assert_eq!(result.status(), 200);
                            let headers = result.headers();
                            assert_eq!(headers["x-total-count"], "2");
                            assert_eq!(headers["x-final"], "yes");
                            assert!(!headers.contains_key("etag"));
                            assert_eq!(
                                headers
                                    .get_all("access-control-expose-headers")
                                    .iter()
                                    .count(),
                                2
                            );
                            let text = body(result).await;
                            let Value::Array(items) = Value::parse(&text).unwrap() else {
                                panic!()
                            };
                            let ids: Vec<_> = items
                                .iter()
                                .map(|item| item.object().unwrap()["id"].text().unwrap())
                                .collect();
                            let expected = if sort.is_empty() || sort == "relevance" {
                                ["a", "z"]
                            } else {
                                ["z", "a"]
                            };
                            assert_eq!(ids, &expected[start..]);
                            let mut log = harness.seen.lock().unwrap();
                            assert_eq!(log.len(), 2);
                            assert_eq!(log[0].0, log[1].0);
                            assert!(log[0].0.contains(&format!("year={year}&library_id=1&artist_id=aa&album_id=bb&genre_id=cc&starred=true")));
                            for (_, headers) in log.drain(..) {
                                assert_eq!(headers["authorization"], "fixture");
                                assert_eq!(headers["cookie"], "caller=1");
                                assert!(
                                    !headers.contains_key("x-remove")
                                        && !headers.contains_key("remote-user")
                                )
                            }
                            count += 1;
                        }
                    }
                }
            }
        }
    }
    assert_eq!(count, 648);
    assert_eq!(harness.fake.ranks.load(SeqCst), 648);
    assert_eq!(harness.fake.live.load(SeqCst), 0);
    assert_eq!(harness.fake.checks.load(SeqCst), 1296)
}

struct SingleIndex;
impl Backend for SingleIndex {
    type Session = Self;
    type CommitGuard<'a> = ();
    fn libraries(&self) -> Option<Vec<i32>> {
        Some(vec![1])
    }
    fn instance(&self, _: &ReadStamp, library: &str, key: &EntityRef, _: Option<&str>) -> bool {
        library == "1" && key.id == "a"
    }
    fn ready(&self) -> bool {
        true
    }
    fn acquire(&self, _: &Budget) -> Result<Self, SearchError> {
        Ok(Self)
    }
    fn aliases(&self) -> Arc<AliasSnapshot> {
        Arc::default()
    }
    fn approvals(&self, _: &ReadStamp) -> Result<Arc<[Approval]>, SearchError> {
        Ok(Arc::default())
    }
    fn commit_guard(
        &self,
        _: &ReadStamp,
        _: &[EntityRef],
        _: &[Approval],
    ) -> Result<(), SearchError> {
        Ok(())
    }
}
impl SearchSession for SingleIndex {
    fn stamp(&self) -> ReadStamp {
        stamp()
    }
    fn search(&self, p: SearchPlan, _: &Budget) -> Result<CandidateSet, SearchError> {
        assert_eq!(p.libraries, ["1"]);
        let mut set = CandidateSet {
            stamp: stamp(),
            hits: vec![],
            cut: vec![],
        };
        if p.q != "gundamAB" {
            set.hits.push(Hit {
                key: EntityRef {
                    kind: p.kinds[0],
                    id: "a".into(),
                },
                library: "1".into(),
                score: 1,
                mask: 0,
                evidence: serde_json::from_str(
                    r#"[{"lane":"literal","role":"title","start":0,"end":1,"confidence":1}]"#,
                )
                .unwrap(),
            });
            if p.q != "test" {
                set.cut.push(Cut::Soft)
            }
        }
        Ok(set)
    }
    fn rank(&self, v: VerifiedHits, _: &Budget) -> Result<RankedSet, SearchError> {
        Ok(RankedSet {
            order: v.accepted.iter().map(|a| a.hit).collect(),
            folded: vec![],
        })
    }
    fn check(&self, _: &[EntityRef]) -> Result<(), SearchError> {
        Ok(())
    }
}
async fn single_index_request(
    h: &Harness,
    libraries: Vec<i32>,
    caller: Vec<i32>,
    kind: Kind,
    raw: &str,
) -> Response {
    let hook = NativeHook::new(
        Arc::new(SingleIndex),
        &h.config,
        libraries,
        vec![kind],
        false,
    );
    let (path, endpoint) = if kind == Kind::Song {
        ("/api/song", Endpoint::Song)
    } else {
        ("/api/album", Endpoint::Album)
    };
    let search = Search {
        endpoint,
        mode: Mode::Ids,
        term: parse(path, raw).unwrap().term,
        params: params(raw),
        form: vec![],
        libraries: caller,
        deadline: tokio::time::Instant::now() + Duration::from_secs(2),
    };
    hook.handle(
        search,
        Request::get(format!("{path}?{raw}"))
            .body(Body::empty())
            .unwrap(),
        h.pool.clone(),
    )
    .await
}
#[tokio::test]
async fn missing_library_requires_matching_single_authorization() {
    for (kind, row) in [
        (Kind::Song, r#"[{"id":"a","title":"test"}]"#),
        (Kind::Album, r#"[{"id":"a","name":"test"}]"#),
    ] {
        for (libraries, caller, status) in [
            (vec![1, 2], vec![], 503),
            (vec![1], vec![1, 2], 503),
            (vec![1], vec![2], 503),
            (vec![1], vec![1], 200),
            (vec![1], vec![], 200),
        ] {
            let h = Harness::new(Fake::default(), vec![1]).await;
            for _ in 0..2 {
                h.push(reply(200, row))
            }
            let response = single_index_request(&h, libraries, caller, kind, "q=test").await;
            assert_eq!(response.status(), status);
            assert_eq!(body(response).await.contains("test"), status == 200);
        }
    }
}
#[tokio::test]
async fn soft_extension_short_page_uses_native_fallback() {
    let h = Harness::new(Fake::default(), vec![1]).await;
    for _ in 0..2 {
        h.push(reply(
            200,
            r#"[{"id":"a","title":"gundamAB","libraryId":1}]"#,
        ))
    }
    h.push(reply(200, r#"[{"id":"fallback","title":"gundamAB"}]"#));
    let response = single_index_request(
        &h,
        vec![1],
        vec![],
        Kind::Song,
        "q=gundamAB&_start=1&_end=2",
    )
    .await;
    assert_eq!(response.status(), 200);
    assert!(body(response).await.contains("fallback"));
    assert_eq!(h.seen.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn unscoped_hook_discards_hydration_before_text_fallback() {
    let h = Harness::new(Fake::default(), vec![1]).await;
    h.push(reply(200, r#"[{"id":"a","title":"private"}]"#));
    h.push(reply(200, "[]"));
    let response = single_index_request(&h, vec![1], vec![], Kind::Song, "q=test").await;
    assert_eq!(body(response).await, "[]");
    let log = h.seen.lock().unwrap();
    assert!(log[0].0.contains("id=a"));
    assert_eq!(log[1].0, "/api/song?q=test");
}

#[tokio::test]
async fn http_hydration_requires_complete_caller_scope() {
    use hyper_util::{client::legacy::Client, rt::TokioExecutor};
    let h = Harness::new(Fake::default(), vec![1]).await;
    let hook = NativeHook::new(
        Arc::new(SingleIndex),
        &h.config,
        vec![1],
        vec![Kind::Song],
        false,
    );
    let app = crate::http::router(h.config.clone(), hook).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = Client::builder(TokioExecutor::new()).build_http::<Body>();
    let row = r#"[{"id":"a","title":"test"}]"#;
    for (ids, status) in [
        (vec![1, 2], 503),
        (vec![], 503),
        (vec![2], 503),
        (vec![1], 200),
    ] {
        h.push(reply(200, row));
        let folders: Vec<_> = ids
            .into_iter()
            .map(|id| serde_json::json!({"id":id}))
            .collect();
        h.push(reply(200,serde_json::json!({"subsonic-response":{"status":"ok","musicFolders":{"musicFolder":folders}}}).to_string()));
        if status == 200 {
            h.push(reply(200, row))
        }
        let r = Request::get(format!("http://{address}/api/song?q=test&library_id=1"))
            .header("x-nd-authorization", "Bearer caller")
            .body(Body::empty())
            .unwrap();
        let response = client.request(r).await.unwrap();
        assert_eq!(response.status(), status);
        let log = std::mem::take(&mut *h.seen.lock().unwrap());
        assert!(log[1].0.starts_with("/rest/getMusicFolders.view?"));
        assert_eq!(log[1].1["x-nd-authorization"], "Bearer caller");
    }
    server.abort();
}

#[test]
fn native_truncation_includes_empty_extensions() {
    let set = |cut| CandidateSet {
        stamp: stamp(),
        hits: vec![],
        cut,
    };
    for cut in [Cut::Hard, Cut::Soft, Cut::Forms] {
        assert!(recall::truncated(
            &set(vec![]),
            &mut vec![set(vec![cut]), set(vec![])]
        ));
        assert!(recall::truncated(&set(vec![cut]), &mut vec![set(vec![])]));
    }
}

#[tokio::test]
async fn late_extension_cannot_certify_empty_primary() {
    let h = Harness::new(
        Fake {
            delay: true,
            ..Default::default()
        },
        vec![1],
    )
    .await;
    let spec = parse("/api/song", "q=gundamAB").unwrap();
    let result = h
        .hook
        .recall(
            &spec,
            vec!["1".into()],
            &Budget::default(),
            Instant::now() + Duration::from_secs(2),
        )
        .await
        .ok()
        .unwrap();
    assert_eq!(h.fake.extensions.load(SeqCst), 1);
    assert!(result.hits.is_empty());
    assert!(result.truncated);
}

#[tokio::test]
async fn late_extension_marks_verified_primary_prefix() {
    let h = Harness::new(
        Fake {
            count: 1,
            delay: true,
            ..Default::default()
        },
        vec![1],
    )
    .await;
    for _ in 0..2 {
        h.push(reply(200, rows("title", 1)));
    }
    let response = h.run("/api/song", "q=gundamAB").await;
    assert_eq!(response.headers()["x-search-truncated"], "true");
    assert_eq!(response.headers()["x-total-count"], "1");
}

#[test]
fn work_kb_precedes_full_typo_window() {
    use super::verify::Candidate;
    let hit = |id: usize, lane: &str| Hit {
        key: EntityRef {
            kind: Kind::Song,
            id: id.to_string(),
        },
        library: "1".into(),
        score: 1,
        mask: 0,
        evidence: serde_json::from_str(&format!(
            r#"[{{"lane":"{lane}","role":"title","start":0,"end":1,"confidence":1}}]"#
        ))
        .unwrap(),
    };
    let main = (0..129)
        .map(|i| Candidate {
            hit: hit(i, "typo"),
            index: Some(i as u64),
        })
        .collect();
    let mut cut = false;
    let rows = recall::merge(
        main,
        vec![CandidateSet {
            stamp: stamp(),
            hits: vec![hit(129, "work_kb")],
            cut: vec![],
        }],
        &mut cut,
    );
    assert!(cut);
    assert_eq!(rows.len(), 129);
    assert_eq!(rows[0].hit.key.id, "129");
    assert!(rows[1..].iter().all(Candidate::weak));
    assert_eq!(rows[128].index, Some(127));
}

#[tokio::test]
async fn validation_batch_cut_reports_truncation_and_keeps_work_kb() {
    fn hits(term: &str) -> Vec<Hit> {
        let (indices, lane) = if term == "gundamAB" {
            (0..128, "typo")
        } else {
            (128..129, "work_kb")
        };
        indices
            .map(|index| Hit {
                key: EntityRef {
                    kind: Kind::Song,
                    id: id(index),
                },
                library: "1".into(),
                score: 1,
                mask: 0,
                evidence: serde_json::from_str(&format!(
                    r#"[{{"lane":"{lane}","role":"title","start":0,"end":1,"confidence":1}}]"#
                ))
                .unwrap(),
            })
            .collect()
    }
    let h = Harness::new(
        Fake {
            recall_hits: Some(hits),
            ..Default::default()
        },
        vec![1],
    )
    .await;
    let selected = rows("title", 64).replace(r#""id":"63""#, r#""id":"128""#);
    for _ in 0..2 {
        h.push(reply(200, selected.clone()));
        h.push(reply(200, rows_for("title", 63..127)));
    }
    let response = h.run(SONG, "q=gundamAB&_start=0&_end=20").await;
    assert_eq!(response.headers()["x-total-count"], "128");
    assert_eq!(response.headers()["x-search-truncated"], "true");
    let page: serde_json::Value = serde_json::from_str(&body(response).await).unwrap();
    assert_eq!(page[0]["id"], "128");
}
#[tokio::test]
async fn album_merge_precedes_verified_pagination() {
    let harness = Harness::new(
        Fake {
            count: 3,
            ..Default::default()
        },
        vec![1],
    )
    .await;
    for _ in 0..2 {
        harness.push(reply(200, rows("name", 3)))
    }
    let raw = "name=test&_start=1&_end=2";
    let search = Search {
        endpoint: Endpoint::Album,
        mode: Mode::Ids,
        term: "test".into(),
        params: params(raw),
        form: vec![],
        libraries: vec![],
        deadline: tokio::time::Instant::now() + Duration::from_secs(2),
    };
    let request = Request::get(format!("/api/album?{raw}"))
        .extension(crate::album_merge::tests::page_index())
        .body(Body::empty())
        .unwrap();
    let response = harness
        .hook
        .handle(search, request, harness.pool.clone())
        .await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["x-total-count"], "2");
    let page: serde_json::Value = serde_json::from_str(&body(response).await).unwrap();
    assert_eq!(page[0]["id"], "2");
}
