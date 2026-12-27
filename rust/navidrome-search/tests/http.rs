use axum::{
    body::{Body, Bytes, HttpBody},
    extract::{ConnectInfo, Request},
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
use http_body_util::BodyExt;
use hyper::body::{Frame, Incoming};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use navidrome_search::{
    config::{Config, Mode},
    http::{healthy, managed_router, router, Control, Forward, Pool, Search, SearchHook},
};
use std::{
    net::SocketAddr,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    task::JoinHandle,
    time::{sleep, timeout, Instant},
};

struct Generated(usize);
impl HttpBody for Generated {
    type Data = Bytes;
    type Error = std::io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        static DATA: [u8; 65536] = [73; 65536];
        if self.0 == 0 {
            return Poll::Ready(None);
        }
        self.0 -= 1;
        Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(&DATA)))))
    }
}
struct Process(std::process::Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn rss(pid: u32) -> Option<usize> {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .ok()?
        .lines()
        .find(|line| line.starts_with("VmRSS:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}
#[tokio::test]
async fn gib_download() {
    let origin = Server::start(
        Router::new().fallback(|| async { Response::new(Body::new(Generated(16384))) }),
    )
    .await;
    let addr = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let mut edge = Process(
        std::process::Command::new(env!("CARGO_BIN_EXE_navidrome-search"))
            .env_clear()
            .env("LISTEN_ADDR", addr.to_string())
            .env("NAVIDROME_URL", origin.config().upstream.to_string())
            .spawn()
            .unwrap(),
    );
    timeout(Duration::from_secs(5), async {
        while !healthy(addr).await {
            assert!(edge.0.try_wait().unwrap().is_none());
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let pid = edge.0.id();
    let start = rss(pid);
    let mut peak = start;
    let request = axum::http::Request::get(format!("http://{addr}/rest/download.view"))
        .body(Body::empty())
        .unwrap();
    let mut response = origin.send(request).await;
    assert_eq!(response.status(), 200);
    let mut total = 0;
    let mut sample = 0;
    while let Some(frame) = response.body_mut().frame().await {
        let chunk = frame.unwrap().into_data().unwrap();
        static EXPECTED: [u8; 65536] = [73; 65536];
        for block in chunk.chunks(EXPECTED.len()) {
            assert!(block == &EXPECTED[..block.len()]);
        }
        total += chunk.len();
        if total >= sample {
            peak = peak.max(rss(pid));
            sample += 1024 * 1024;
        }
    }
    assert_eq!(total, 1 << 30);
    if let (Some(start), Some(peak)) = (start, peak) {
        eprintln!("sampled proxy RSS growth {} KiB", peak - start);
        assert!(peak - start <= 4096);
    }
}

#[tokio::test]
async fn slow_duplex() {
    let origin = Server::start(Router::new().fallback(echo)).await;
    let edge = Server::start(
        router(
            Config {
                enhancement_timeout: Duration::from_millis(50),
                ..origin.config()
            },
            Forward,
        )
        .unwrap(),
    )
    .await;
    let (sender, body) = pipe();
    sender.send(Bytes::from_static(b"first")).await.unwrap();
    let mut response = edge
        .send(edge.req("PUT", "/upload").body(body).unwrap())
        .await;
    let first = timeout(Duration::from_secs(2), response.body_mut().frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(first, "first");
    sleep(Duration::from_millis(100)).await;
    let producer = tokio::spawn(async move {
        for _index in 0..512 {
            sender.send(Bytes::from_static(&[8; 65536])).await.unwrap()
        }
    });
    let mut total = 0;
    while let Some(frame) = response.body_mut().frame().await {
        total += frame.unwrap().into_data().unwrap().len()
    }
    producer.await.unwrap();
    assert_eq!(total, 32 << 20);
}

#[tokio::test]
async fn disconnect_releases_origin() {
    let (events, mut observed) = mpsc::unbounded_channel();
    let origin = Server::start(Router::new().fallback(move |request: Request| {
        let events = events.clone();
        async move {
            let (sender, body) = pipe();
            sender.send(Bytes::from_static(b"first")).await.unwrap();
            events.send(sender).unwrap();
            if request.uri().path().ends_with("before") {
                std::future::pending::<()>().await
            }
            if request.method() == Method::PUT {
                let mut upload = request.into_body();
                while let Some(frame) = upload.frame().await {
                    if frame.is_err() {
                        return StatusCode::BAD_REQUEST.into_response();
                    }
                }
                panic!("truncated upload completed");
            }
            Response::new(body)
        }
    }))
    .await;
    let edge = Server::start(router(origin.config(), Forward).unwrap()).await;
    for path in ["before", "during", "upload"] {
        let socket = tokio::net::TcpStream::connect(edge.addr).await.unwrap();
        let wire = if path == "upload" {
            "PUT /upload HTTP/1.1\r\nHost: test\r\nContent-Length: 65536\r\n\r\nfirst".to_owned()
        } else {
            format!("GET /{path} HTTP/1.1\r\nHost: test\r\n\r\n")
        };
        socket.writable().await.unwrap();
        assert_eq!(socket.try_write(wire.as_bytes()).unwrap(), wire.len());
        let sender = timeout(Duration::from_secs(2), observed.recv())
            .await
            .unwrap()
            .unwrap();
        if path == "during" {
            socket.readable().await.unwrap();
            let mut buffer = [0; 1024];
            assert!(socket.try_read(&mut buffer).unwrap() > 0)
        }
        drop(socket);
        timeout(Duration::from_secs(2), sender.closed())
            .await
            .unwrap_or_else(|_| panic!("origin retained {path}"));
    }
}

struct Server {
    addr: SocketAddr,
    task: JoinHandle<()>,
    client: Client<HttpConnector, Body>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort()
    }
}
impl Server {
    async fn start(app: Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .unwrap()
        });
        Self {
            addr,
            task,
            client: Client::builder(TokioExecutor::new()).build_http(),
        }
    }
    fn config(&self) -> Config {
        Config {
            upstream: format!("http://{}/base%2f/", self.addr).parse().unwrap(),
            ..Config::default()
        }
    }
    fn req(&self, method: &str, path: &str) -> axum::http::request::Builder {
        axum::http::Request::builder()
            .method(method)
            .uri(format!("http://{}{path}", self.addr))
    }
    async fn send(&self, request: Request) -> hyper::Response<Incoming> {
        timeout(Duration::from_secs(5), self.client.request(request))
            .await
            .unwrap()
            .unwrap()
    }
    async fn get(&self, path: &str) -> hyper::Response<Incoming> {
        self.send(self.req("GET", path).body(Body::empty()).unwrap())
            .await
    }
}
async fn bytes(response: hyper::Response<Incoming>) -> Bytes {
    response.into_body().collect().await.unwrap().to_bytes()
}
struct Counter(Arc<AtomicUsize>);
impl SearchHook for Counter {
    fn ready(&self) -> bool {
        true
    }

    async fn handle(&self, search: Search, _request: Request, _pool: Pool) -> Response {
        self.0.fetch_add(1, SeqCst);
        (
            StatusCode::ACCEPTED,
            format!("{:?} {:?}", search.endpoint, search.libraries),
        )
            .into_response()
    }
}
const METHODS: [&str; 8] = [
    "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE",
];
const FORM: &str = "Application/X-Www-Form-Urlencoded; charset=utf-8";
#[tokio::test]
async fn transparent_matrix() {
    let (sender, mut seen) = mpsc::unbounded_channel();
    let origin = Server::start(Router::new().fallback(
        move |ConnectInfo(peer): ConnectInfo<SocketAddr>, request: Request| {
            let sender = sender.clone();
            async move {
                let (parts, body) = request.into_parts();
                let data = body.collect().await.unwrap().to_bytes();
                sender.send((peer, parts, data.clone())).unwrap();
                Response::builder()
                    .header("connection", " x-internal , , X-X")
                    .header("connection", "X-trace")
                    .header("x-internal", "bad")
                    .header("x-trace", "bad")
                    .header("x-x", "bad")
                    .header("keep-alive", "bad")
                    .header("proxy-authenticate", "bad")
                    .header("set-cookie", "a=one")
                    .header("set-cookie", "b=two")
                    .header("x-multi", "1")
                    .header("x-multi", "2")
                    .body(Body::from(data))
                    .unwrap()
            }
        },
    ))
    .await;
    let count = Arc::new(AtomicUsize::new(0));
    let edge = Server::start(router(origin.config(), Counter(count.clone())).unwrap()).await;
    let mut last = None;
    for method in METHODS {
        for (index, path) in [
            "/rest/stream.view",
            "/rest/download.view",
            "/rest/getCoverArt.view",
            "/auth/login",
            "/metrics",
            "/docs",
            "/redoc",
            "/openapi.json",
            "/api/song/123",
            "/api/songExtra",
            "/rest/searchXYZ",
            "/rest/Search3",
            "/rest/search3/",
            "/rest/search3.view/",
            "/api/song//",
            "//other.invalid/%2Fmusic%2fa",
            "/a%2fb//c",
            "/a%20b",
            "/%E9%AB%98",
            "/foo/../bar",
            "/rest/ping",
            "/api/keepalive/",
            "/web/",
            "/api/artistExtra",
            "/api/album/123",
            "/rest/search2.viewx",
            "/rest/search.view/",
            "/rest/search4",
            "/rest//search",
            "/rest/getSong.view",
            "/api/playlist",
            "/",
        ]
        .iter()
        .enumerate()
        {
            let query = [
                "x=1&x=2&empty=&flag",
                "q=a+b&q=a%20b",
                "path=%2Fmusic%2Fa%252Fb",
                "query=%E9%AB%98%E8%BE%BE",
                "x=%2b&x=%2B",
            ][index % 5];
            let uri = format!("{path}?{query}");
            let mut builder = edge
                .req(method, &uri)
                .header("connection", "keep-alive, X-Internal, , x-X")
                .header("connection", "X-trace")
                .header("x-internal", "bad")
                .header("x-x", "bad")
                .header("x-trace", "bad")
                .header("keep-alive", "bad")
                .header("proxy-authorization", "bad")
                .header("te", "trailers")
                .header("remote-user", "bad")
                .header("x-auth-request-user", "bad")
                .header("x-forwarded-user", "bad")
                .header("x-multi", "1")
                .header("x-multi", "2");
            match index % 4 {
                0 | 3 => {
                    builder = builder
                        .header("cookie", "a=own")
                        .header("authorization", "Bearer A")
                        .header("x-nd-authorization", "A")
                }
                2 => builder = builder.header("cookie", "c=1").header("cookie", "d=2"),
                _ => {}
            }
            let response = edge
                .send(builder.body(Body::from("payload")).unwrap())
                .await;
            assert_eq!(response.status(), 200);
            let headers = response.headers();
            for name in [
                "x-internal",
                "x-x",
                "x-trace",
                "keep-alive",
                "proxy-authenticate",
            ] {
                assert!(!headers.contains_key(name))
            }
            assert_eq!(values(headers, "set-cookie"), ["a=one", "b=two"]);
            assert_eq!(values(headers, "x-multi"), ["1", "2"]);
            let expected = if matches!(method, "GET" | "HEAD") {
                ""
            } else {
                "payload"
            };
            assert_eq!(bytes(response).await, expected);
            let (peer, parts, data) = seen.try_recv().unwrap();
            assert_eq!(data, expected);
            assert_eq!(parts.method, method);
            assert_eq!(parts.uri.to_string(), format!("/base%2f{uri}"));
            let headers = parts.headers;
            assert_eq!(headers["host"], origin.addr.to_string());
            for name in [
                "x-internal",
                "x-x",
                "x-trace",
                "keep-alive",
                "proxy-authorization",
                "te",
                "remote-user",
                "x-auth-request-user",
                "x-forwarded-user",
            ] {
                assert!(!headers.contains_key(name))
            }
            assert_eq!(values(&headers, "x-multi"), ["1", "2"]);
            match index % 4 {
                0 | 3 => {
                    assert_eq!(headers["cookie"], "a=own");
                    assert_eq!(headers["authorization"], "Bearer A");
                    assert_eq!(headers["x-nd-authorization"], "A")
                }
                2 => assert_eq!(values(&headers, "cookie"), ["c=1; d=2"]),
                _ => {
                    assert!(!headers.contains_key("cookie"));
                    assert!(!headers.contains_key("authorization"));
                    assert!(!headers.contains_key("x-nd-authorization"));
                }
            }
            if let Some(previous) = last.replace(peer) {
                assert_eq!(peer, previous)
            }
        }
    }
    assert_eq!(count.load(SeqCst), 0);
    assert!(seen.is_empty());
    let pool = Pool::new(origin.config()).unwrap();
    let request = axum::http::Request::get("/rest/getSong.view")
        .header("forwarded", "bad")
        .header("x-forwarded-for", "bad")
        .header("accept-encoding", "gzip")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        pool.subsonic(request, Instant::now() + Duration::from_secs(2))
            .await
            .status(),
        200
    );
    let (_, parts, _) = seen.try_recv().unwrap();
    assert_eq!(parts.headers["accept-encoding"], "identity");
    assert!(!parts.headers.contains_key("forwarded"));
    assert!(!parts.headers.contains_key("x-forwarded-for"));
}
fn values<'a>(headers: &'a HeaderMap, name: &str) -> Vec<&'a str> {
    headers
        .get_all(name)
        .iter()
        .map(|value| value.to_str().unwrap())
        .collect()
}

async fn media(request: Request) -> Response {
    let headers = request.headers();
    let status = if headers
        .get("if-none-match")
        .is_some_and(|tag| tag == "current")
    {
        304
    } else if headers.get("if-range").is_some_and(|tag| tag == "stale") {
        200
    } else {
        request.uri().query().unwrap().parse::<u16>().unwrap()
    };
    let mut response = Response::builder().status(status);
    if (301..=308).contains(&status) && status != 304 {
        response = response.header("location", "/never-follow")
    }
    if status == 416 {
        response = response.header("content-range", "bytes */1000")
    }
    let mut data = vec![255u8; 1000];
    if status == 206 {
        assert_eq!(headers["if-range"], "match");
        let (range, size) = match headers["range"].to_str().unwrap() {
            "bytes=0-99" => ("bytes 0-99/1000", 100),
            "bytes=100-" => ("bytes 100-999/1000", 900),
            "bytes=-500" => ("bytes 500-999/1000", 500),
            "bytes=0-1,4-5" => {
                response = response.header("content-type", "multipart/byteranges; boundary=part");
                ("", 0)
            }
            _ => panic!(),
        };
        if size != 0 {
            response = response.header("content-range", range);
            data.truncate(size)
        } else {
            data=b"--part\r\nContent-Range: bytes 0-1/1000\r\n\r\nab\r\n--part\r\nContent-Range: bytes 4-5/1000\r\n\r\nef\r\n--part--\r\n".to_vec()
        }
    }
    if status == 304 {
        data.clear()
    }
    if let Some(encoding) = headers.get("accept-encoding") {
        response = response
            .header("content-encoding", encoding)
            .header("content-type", "image/webp")
    }
    response.body(Body::from(data)).unwrap()
}
#[tokio::test]
async fn media_matrix() {
    let origin = Server::start(Router::new().fallback(media)).await;
    let edge = Server::start(router(origin.config(), Forward).unwrap()).await;
    for method in ["GET", "HEAD"] {
        for status in [
            200, 301, 302, 303, 304, 307, 308, 401, 403, 404, 416, 429, 500,
        ] {
            let mut builder = edge.req(method, &format!("/file?{status}"));
            if status == 416 {
                builder = builder.header("range", "bytes=1001-")
            }
            let response = edge.send(builder.body(Body::empty()).unwrap()).await;
            assert_eq!(response.status(), status);
            if status == 416 {
                assert_eq!(response.headers()["content-range"], "bytes */1000")
            }
            if response.status().is_redirection() && status != 304 {
                assert_eq!(response.headers()["location"], "/never-follow")
            }
            assert_eq!(
                bytes(response).await.len(),
                if method == "HEAD" || status == 304 {
                    0
                } else {
                    1000
                }
            );
        }
        for (header, value, status) in [
            ("if-range", "stale", 200),
            ("if-none-match", "current", 304),
        ] {
            let response = edge
                .send(
                    edge.req(method, "/file?206")
                        .header("range", "bytes=0-99")
                        .header(header, value)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await;
            assert_eq!(response.status(), status);
            assert_eq!(
                bytes(response).await.len(),
                if method == "GET" && status == 200 {
                    1000
                } else {
                    0
                }
            );
        }
        for (range, size) in [
            ("bytes=0-99", 100),
            ("bytes=100-", 900),
            ("bytes=-500", 500),
            ("bytes=0-1,4-5", 0),
        ] {
            let response = edge
                .send(
                    edge.req(method, "/file?206")
                        .header("range", range)
                        .header("if-range", "match")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await;
            assert_eq!(response.status(), 206);
            if size == 0 {
                assert_eq!(
                    response.headers()["content-type"],
                    "multipart/byteranges; boundary=part"
                )
            } else {
                assert_eq!(response.headers()["content-length"], size.to_string());
                assert!(response.headers().contains_key("content-range"))
            }
            let data = bytes(response).await;
            if method == "HEAD" {
                assert!(data.is_empty())
            } else if size == 0 {
                assert!(data.ends_with(b"--part--\r\n"))
            } else {
                assert_eq!(data, vec![255; size])
            }
        }
        for encoding in ["gzip", "br", "identity"] {
            let response = edge
                .send(
                    edge.req(method, "/cover?200")
                        .header("accept-encoding", encoding)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await;
            assert_eq!(response.headers()["content-encoding"], encoding);
            assert_eq!(response.headers()["content-type"], "image/webp");
            assert_eq!(
                bytes(response).await.len(),
                if method == "HEAD" { 0 } else { 1000 }
            )
        }
    }
}

async fn echo(request: Request) -> Response {
    Response::new(request.into_body())
}
#[tokio::test]
async fn search_matrix() {
    let origin = Server::start(Router::new().fallback(echo)).await;
    for mode in [Mode::Ids, Mode::Legacy] {
        let strict = mode == Mode::Ids;
        let count = Arc::new(AtomicUsize::new(0));
        let edge = Server::start(
            router(
                Config {
                    subsonic: mode,
                    ..origin.config()
                },
                Counter(count.clone()),
            )
            .unwrap(),
        )
        .await;
        assert!(healthy(edge.addr).await);
        for path in [
            "/rest/search",
            "/rest/search.view",
            "/rest/search2",
            "/rest/search2.view",
            "/rest/search3",
            "/rest/search3.view",
        ] {
            for suffix in ["", "/", "//"] {
                for method in METHODS {
                    let response = edge
                        .send(
                            edge.req(method, &format!("{path}{suffix}?query=test"))
                                .header("content-type", FORM)
                                .body(Body::empty())
                                .unwrap(),
                        )
                        .await;
                    assert_eq!(
                        response.status(),
                        if matches!(method, "GET" | "POST") && (!strict || suffix.is_empty()) {
                            202
                        } else {
                            200
                        }
                    );
                }
            }
        }
        for path in ["/api/song", "/api/album", "/api/artist"] {
            for suffix in ["", "/", "//"] {
                for method in METHODS {
                    let response = edge
                        .send(
                            edge.req(method, &format!("{path}{suffix}?q=test"))
                                .body(Body::empty())
                                .unwrap(),
                        )
                        .await;
                    assert_eq!(
                        response.status(),
                        if method == "GET" && suffix != "//" {
                            202
                        } else {
                            200
                        }
                    );
                }
            }
        }
        for size in [65535, 65536, 65537, 200000] {
            let body = format!("query=test&pad={}", "x".repeat(size - 15));
            assert_eq!(body.len(), size);
            let response = edge
                .send(
                    edge.req("POST", "/rest/search3")
                        .header("content-type", FORM)
                        .body(Body::from(body.clone()))
                        .unwrap(),
                )
                .await;
            assert_eq!(
                response.status(),
                if size <= 65536 {
                    202
                } else if strict {
                    400
                } else {
                    200
                }
            );
            if size > 65536 && !strict {
                assert_eq!(bytes(response).await, body)
            }
        }
        for (query, ids, legacy) in [
            ("f=json", 202, 202),
            ("f=JSON", 202, 202),
            ("f=jsonp", 200, 200),
            ("f=JSONP", 200, 200),
            ("f=other", 200, 202),
            ("format=jsonp", 202, 202),
            ("Callback=fn", 202, 202),
            ("callback=", 200, 200),
            ("callback=fn", 200, 200),
            ("jsonp=0", 200, 200),
            ("f=json&callback=fn", 200, 200),
            ("u=a&u=b&callback=fn", 400, 200),
            ("p=a&p=a", 202, 202),
            ("x=%FF", 400, 200),
            ("musicFolderId=1&musicFolderId=", 400, 202),
            ("musicFolderId=0", 400, 202),
            ("musicFolderId=2147483648", 400, 202),
            ("musicFolderId=", 202, 202),
            ("songOffset=-1", 400, 202),
            ("albumCount=-2", 400, 202),
            ("artistCount=no", 400, 202),
            ("newerThan=-1", 400, 202),
        ] {
            let response = edge.get(&format!("/rest/search3?query=test&{query}")).await;
            assert_eq!(
                response.status(),
                if strict { ids } else { legacy },
                "{query}"
            );
        }
        for (body, ids, legacy) in [
            ("query=", 200, 200),
            ("query=%22%22", 200, 200),
            ("query=a", 202, 200),
            ("query=two", 202, 202),
            ("callback=", 200, 200),
            ("f=jsonp", 200, 200),
            ("jsonp=0", 200, 200),
            ("t=other&callback=", 400, 200),
        ] {
            let response = edge
                .send(
                    edge.req("POST", "/rest/search3?query=test&t=initial")
                        .header("content-type", FORM)
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await;
            assert_eq!(response.status(), if strict { ids } else { legacy });
            if response.status() == 200 {
                assert_eq!(bytes(response).await, body)
            }
        }
        for size in [256, 257] {
            assert_eq!(
                edge.get(&format!("/rest/search3?query={}", "x".repeat(size)))
                    .await
                    .status(),
                if size == 256 {
                    202
                } else if strict {
                    400
                } else {
                    200
                }
            )
        }
        if strict {
            for (size, status) in [(128, 202), (129, 400)] {
                let response = edge
                    .send(
                        edge.req("POST", "/rest/search3?query=test")
                            .header("content-type", FORM)
                            .body(Body::from("x=1&".repeat(size - 1)))
                            .unwrap(),
                    )
                    .await;
                assert_eq!(response.status(), status)
            }
            for size in [8192, 8193] {
                let prefix = "/rest/search3?query=test&pad=";
                let response = edge
                    .get(&format!("{prefix}{}", "x".repeat(size + 1 - prefix.len())))
                    .await;
                assert_eq!(response.status(), if size == 8192 { 202 } else { 400 })
            }
            assert_eq!(
                bytes(
                    edge.get(
                        "/rest/search?any=test&musicFolderId=2&musicFolderId=1&musicFolderId=02"
                    )
                    .await
                )
                .await,
                "Search [2, 1]"
            );
            for (path, expected) in [
                ("/rest/search?query=test", 200),
                ("/rest/search2?query=test", 202),
                ("/rest/search3?query=test", 202),
            ] {
                assert_eq!(
                    edge.send(edge.req("POST", path).body(Body::empty()).unwrap())
                        .await
                        .status(),
                    expected
                )
            }
            for builder in [
                edge.req("POST", "/rest/search3?query=test")
                    .header("content-type", FORM)
                    .header("content-type", FORM),
                edge.req("POST", "/rest/search3?query=test")
                    .header("content-type", FORM)
                    .header("content-encoding", "identity"),
                edge.req("POST", "/rest/search3?query=test")
                    .header("content-type", "application/json"),
            ] {
                let response = edge
                    .send(builder.body(Body::from("query=two")).unwrap())
                    .await;
                assert_eq!(response.status(), 200);
                assert_eq!(bytes(response).await, "query=two")
            }
        }
    }
}
#[tokio::test]
async fn probes_and_bypasses() {
    let origin = Server::start(Router::new().fallback(|| async { StatusCode::IM_A_TEAPOT })).await;
    let count = Arc::new(AtomicUsize::new(0));
    let edge = Server::start(router(origin.config(), Counter(count.clone())).unwrap()).await;
    for (method, path, expected) in [
        ("GET", "/healthz", 200),
        ("HEAD", "/healthz/", 200),
        ("POST", "/healthz", 418),
        ("HEAD", "/readyz", 418),
        ("GET", "/readyz/", 200),
        ("GET", "/api/song?q=test&callback=", 418),
        ("GET", "/api/artist?jsonp=0", 418),
        ("GET", "/api/album?f=JSONP", 418),
        ("GET", "/rest/search3?query=test&callback=", 418),
        ("GET", "/rest/search3?query=test&jsonp=0", 418),
        ("GET", "/rest/search3?query=test&f=jsonp", 418),
    ] {
        let response = edge
            .send(edge.req(method, path).body(Body::empty()).unwrap())
            .await;
        assert_eq!(response.status(), expected);
    }
    assert_eq!(count.load(SeqCst), 0);
}

#[tokio::test]
async fn search_stream_deadline() {
    let (events, mut observed) = mpsc::unbounded_channel();
    let origin = Server::start(Router::new().fallback(move || {
        let events = events.clone();
        async move {
            let (sender, body) = pipe();
            sender.send(Bytes::from_static(b"first")).await.unwrap();
            events.send(sender).unwrap();
            Response::new(body)
        }
    }))
    .await;
    let edge = Server::start(
        router(
            Config {
                enhancement_timeout: Duration::from_millis(250),
                ..origin.config()
            },
            Forward,
        )
        .unwrap(),
    )
    .await;
    let mut response = edge.get("/rest/search3?query=test").await;
    assert_eq!(response.status(), 200);
    let sender = observed.try_recv().unwrap();
    assert_eq!(
        response
            .body_mut()
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap(),
        "first"
    );
    assert!(timeout(Duration::from_secs(2), response.body_mut().frame())
        .await
        .unwrap()
        .unwrap()
        .is_err());
    timeout(Duration::from_secs(2), sender.closed())
        .await
        .unwrap();
}

#[tokio::test]
async fn active_upload_renews_header_timeout() {
    let origin = Server::start(Router::new().fallback(|request: Request| async move {
        let mut body = request.into_body();
        let mut size = 0;
        while let Some(frame) = body.frame().await {
            size += frame.unwrap().into_data().unwrap().len()
        }
        size.to_string()
    }))
    .await;
    let edge = Server::start(
        router(
            Config {
                request_timeout: Duration::from_millis(400),
                ..origin.config()
            },
            Forward,
        )
        .unwrap(),
    )
    .await;
    let (sender, body) = pipe();
    let producer = tokio::spawn(async move {
        for _index in 0..7 {
            sender.send(Bytes::from_static(b"chunk")).await.unwrap();
            sleep(Duration::from_millis(100)).await;
        }
    });
    let response = edge
        .send(edge.req("PUT", "/upload").body(body).unwrap())
        .await;
    assert_eq!(bytes(response).await, "35");
    producer.await.unwrap();
}

struct Gate(bool, bool);
impl Control for Gate {
    type Lease = ();
    fn acquire(&self) -> Option<()> {
        self.0.then_some(())
    }
    async fn commit(&self, _lease: ()) -> bool {
        self.1
    }
}
#[tokio::test]
async fn managed_fence() {
    let origin = Server::start(Router::new().fallback(echo)).await;
    for ready in [true, false] {
        for commit in [true, false] {
            let edge = Server::start(
                managed_router(
                    origin.config(),
                    Counter(Arc::default()),
                    Gate(ready, commit),
                )
                .unwrap(),
            )
            .await;
            for path in [
                "/rest/searchXYZ",
                "/rest/search3/",
                "/rest/search3?callback=fn",
                "/api/song//",
                "/api/album?q=test",
                "/api/artist?q=test",
                "/metrics",
                "/readyz/",
            ] {
                let expected = match path {
                    "/metrics" => 200,
                    "/readyz/" if ready => 200,
                    "/readyz/" => 503,
                    _ if !ready || !commit => 503,
                    "/api/artist?q=test" | "/api/album?q=test" => 202,
                    _ => 200,
                };
                assert_eq!(edge.get(path).await.status(), expected)
            }
        }
    }
}

struct Chunks(mpsc::Receiver<Bytes>);
impl HttpBody for Chunks {
    type Data = Bytes;
    type Error = std::io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        self.0
            .poll_recv(cx)
            .map(|chunk| chunk.map(|data| Ok(Frame::data(data))))
    }
}
fn pipe() -> (mpsc::Sender<Bytes>, Body) {
    let (sender, receiver) = mpsc::channel(1);
    (sender, Body::new(Chunks(receiver)))
}
#[tokio::test]
async fn chunked_and_timeouts() {
    let origin = Server::start(Router::new().fallback(|request: Request| async move {
        if request.uri().path().ends_with("/slow") {
            sleep(Duration::from_secs(2)).await
        }
        echo(request).await
    }))
    .await;
    for mode in [Mode::Ids, Mode::Legacy] {
        let edge = Server::start(
            router(
                Config {
                    subsonic: mode,
                    enhancement_timeout: Duration::from_millis(150),
                    request_timeout: Duration::from_millis(400),
                    ..origin.config()
                },
                Forward,
            )
            .unwrap(),
        )
        .await;
        let (sender, body) = pipe();
        let producer = tokio::spawn(async move {
            for size in [32768, 32768, 1, 10000] {
                if sender.send(Bytes::from(vec![42; size])).await.is_err() {
                    break;
                }
            }
        });
        let response = edge
            .send(
                edge.req("POST", "/rest/search3?callback=")
                    .header("content-type", FORM)
                    .body(body)
                    .unwrap(),
            )
            .await;
        producer.await.unwrap();
        if mode == Mode::Ids {
            assert_eq!(response.status(), 400);
            assert_eq!(bytes(response).await, "Invalid request");
            let (_sender, body) = pipe();
            let response = edge
                .send(
                    edge.req("POST", "/rest/search3")
                        .header("content-type", FORM)
                        .body(body)
                        .unwrap(),
                )
                .await;
            assert_eq!(response.status(), 504);
        } else {
            assert_eq!(bytes(response).await, vec![42; 75537]);
        }
        let response = edge.get("/slow?p=secret&query=private").await;
        assert_eq!(response.status(), 502);
        assert_eq!(bytes(response).await, "Upstream unavailable");
    }
    let config = origin.config();
    drop(origin);
    let edge = Server::start(router(config, Forward).unwrap()).await;
    assert_eq!(edge.get("/unreachable").await.status(), 502);
}

#[tokio::test]
async fn standalone_readiness_requires_explicit_ready() {
    let cold = Server::start(router(Config::default(), Forward).unwrap()).await;
    let warm = Server::start(router(Config::default(), Counter(Arc::default())).unwrap()).await;
    for path in ["/readyz", "/readyz/"] {
        let response = cold.get(path).await;
        assert_eq!(response.status(), 503);
        assert_eq!(bytes(response).await, r#"{"ready":false}"#);
        let response = warm.get(path).await;
        assert_eq!(response.status(), 200);
        assert_eq!(bytes(response).await, r#"{"ready":true}"#);
    }
}

#[tokio::test]
async fn native_lists_keep_encoding_without_search() {
    let origin = Server::start(Router::new().fallback(|headers: HeaderMap| async move {
        headers["accept-encoding"].to_str().unwrap().to_owned()
    }))
    .await;
    for native in [Mode::Ids, Mode::Legacy] {
        let count = Arc::new(AtomicUsize::new(0));
        let edge = Server::start(
            router(
                Config {
                    native,
                    ..origin.config()
                },
                Counter(count.clone()),
            )
            .unwrap(),
        )
        .await;
        for path in [
            "/api/song?_start=0&_end=10",
            "/api/song?q=",
            "/api/album",
            "/api/artist?name=%22+%22",
            "/api/song?_filters=%7B%22title%22%3A%22%22%7D",
        ] {
            let response = edge
                .send(
                    edge.req("GET", path)
                        .header("accept-encoding", "gzip")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await;
            assert_eq!(response.status(), 200, "{path}");
            assert_eq!(bytes(response).await, "gzip");
            assert_eq!(count.load(SeqCst), 0);
        }
        assert_eq!(
            edge.get("/api/song?_filters=%7B%22title%22%3A%22test%22%7D")
                .await
                .status(),
            202
        );
        assert_eq!(count.load(SeqCst), 1);
    }
}

#[tokio::test]
async fn duplicate_jsonp_formats_bypass_in_both_orders() {
    let origin = Server::start(Router::new().fallback(echo)).await;
    for subsonic in [Mode::Ids, Mode::Legacy] {
        let count = Arc::new(AtomicUsize::new(0));
        let edge = Server::start(
            router(
                Config {
                    subsonic,
                    ..origin.config()
                },
                Counter(count.clone()),
            )
            .unwrap(),
        )
        .await;
        for query in [
            "f=jsonp&f=json",
            "f=json&f=jsonp",
            "f=JsOnP&f=json",
            "callback=fn&callback=",
            "jsonp=fn&jsonp=",
        ] {
            let response = edge.get(&format!("/rest/search3?query=test&{query}")).await;
            assert_eq!(response.status(), 200, "{query}");
        }
        assert_eq!(count.load(SeqCst), 0);
    }
}
