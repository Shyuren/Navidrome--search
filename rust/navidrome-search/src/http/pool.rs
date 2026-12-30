use super::failure;
use crate::config::{Config, InvalidConfig};
use axum::{
    body::{Body, Bytes, HttpBody},
    extract::Request,
    http::{header::*, HeaderMap, Method, Uri, Version},
    response::Response,
};
use http_body_util::BodyExt;
use hyper::body::{Frame, SizeHint};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::{TokioExecutor, TokioTimer},
};
use rustls::{ClientConfig, RootCertStore};
use std::{
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::time::{sleep_until, timeout, timeout_at, Instant, Sleep};

fn strip_hops(headers: &mut HeaderMap) {
    let dynamic: Vec<_> = headers
        .get_all(CONNECTION)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
        .filter_map(|token| HeaderName::from_bytes(token.trim_ascii()).ok())
        .collect();
    for name in dynamic {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        "proxy-connection",
    ] {
        headers.remove(name);
    }
}
pub fn strip_entity(headers: &mut HeaderMap) {
    for name in [
        "content-length",
        "content-encoding",
        "etag",
        "content-md5",
        "digest",
    ] {
        headers.remove(name);
    }
}
fn cookies(headers: &mut HeaderMap) {
    let mut values = headers.get_all(COOKIE).iter();
    let Some(first) = values.next() else { return };
    let mut values = values.peekable();
    if values.peek().is_none() {
        return;
    }
    let mut joined = first.as_bytes().to_vec();
    for value in values {
        joined.extend_from_slice(b"; ");
        joined.extend_from_slice(value.as_bytes());
    }
    if let Ok(mut cookie) = HeaderValue::from_bytes(&joined) {
        cookie.set_sensitive(true);
        headers.insert(COOKIE, cookie);
    }
}

pub(super) struct StreamBody {
    pub prefix: Option<Bytes>,
    pub inner: Body,
    pub deadline: Option<Pin<Box<Sleep>>>,
}
impl HttpBody for StreamBody {
    type Data = Bytes;
    type Error = std::io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if self
            .deadline
            .as_mut()
            .is_some_and(|timer| timer.as_mut().poll(cx).is_ready())
        {
            self.inner = Body::empty();
            return Poll::Ready(Some(Err(std::io::ErrorKind::TimedOut.into())));
        }
        if let Some(prefix) = self.prefix.take() {
            return Poll::Ready(Some(Ok(Frame::data(prefix))));
        }
        loop {
            match std::task::ready!(Pin::new(&mut self.inner).poll_frame(cx)) {
                Some(Ok(frame)) if !frame.is_data() => continue,
                other => {
                    return Poll::Ready(other.map(|result| {
                        result.map_err(|_| std::io::Error::other("stream interrupted"))
                    }))
                }
            }
        }
    }
    fn is_end_stream(&self) -> bool {
        self.prefix.is_none() && self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        if self.prefix.is_none() {
            self.inner.size_hint()
        } else {
            SizeHint::default()
        }
    }
}
#[derive(Clone)]
pub struct Pool {
    client: Client<hyper_rustls::HttpsConnector<HttpConnector>, Body>,
    pub(super) config: Arc<Config>,
    base: Arc<str>,
}
impl Pool {
    pub fn new(config: Config) -> Result<Self, InvalidConfig> {
        config.validate()?;
        let mut connector = HttpConnector::new();
        connector.enforce_http(false);
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(config.request_timeout));
        let mut roots = RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        if let Some(path) = crate::config::setting("CA_CERT_PATH", &["NAVIDROME_CA_CERT_PATH"])? {
            let file = std::fs::File::open(path).map_err(|_| InvalidConfig)?;
            let mut reader = std::io::BufReader::new(file);
            for cert in rustls_pemfile::certs(&mut reader) {
                let cert = cert.map_err(|_| InvalidConfig)?;
                roots.add(cert).map_err(|_| InvalidConfig)?;
            }
        }
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let tls = ClientConfig::builder_with_provider(provider.into())
            .with_safe_default_protocol_versions()
            .map_err(|_| InvalidConfig)?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .wrap_connector(connector);
        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(32)
            .build(connector);
        let base = config.upstream.to_string().trim_end_matches('/').into();
        Ok(Self {
            client,
            base,
            config: Arc::new(config),
        })
    }
    pub async fn forward(&self, request: Request) -> Response {
        self.send(request, None, false).await
    }
    pub async fn search(&self, request: Request, deadline: Instant) -> Response {
        self.send(request, Some(deadline), false).await
    }
    pub async fn subsonic(&self, request: Request, deadline: Instant) -> Response {
        let path = request
            .uri()
            .path()
            .strip_prefix("/rest/")
            .unwrap_or_default();
        let op = path.strip_suffix(".view").unwrap_or(path);
        if op.is_empty()
            || !op.bytes().all(|byte| byte.is_ascii_alphanumeric())
            || !matches!(*request.method(), Method::GET | Method::POST)
        {
            return failure(400);
        }
        self.send(request, Some(deadline), true).await
    }
    async fn send(&self, request: Request, deadline: Option<Instant>, internal: bool) -> Response {
        let (mut parts, body) = request.into_parts();
        let suffix = parts.uri.path_and_query().map_or("/", |path| path.as_str());
        if !suffix.starts_with('/') {
            return failure(400);
        }
        let Ok(uri) = format!("{}{suffix}", self.base).parse::<Uri>() else {
            return failure(400);
        };
        parts.uri = uri;
        parts.version = Version::HTTP_11;
        parts.extensions.clear();
        let headers = &mut parts.headers;
        headers.remove(super::INTERNAL);
        strip_hops(headers);
        headers.remove(HOST);
        for name in &self.config.strip_auth_headers {
            headers.remove(name);
        }
        if internal {
            for name in [
                "remote-user",
                "forwarded",
                "x-forwarded-for",
                "x-forwarded-host",
                "x-forwarded-proto",
            ] {
                headers.remove(name);
            }
        }
        if deadline.is_some() {
            headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
        }
        cookies(headers);
        let body = if matches!(parts.method, Method::GET | Method::HEAD) {
            headers.remove(CONTENT_LENGTH);
            Body::empty()
        } else {
            Body::new(StreamBody {
                prefix: None,
                inner: body,
                deadline: None,
            })
        };
        let mut limit = Instant::now() + self.config.request_timeout;
        let mut progress = None;
        let body = if deadline.is_none() && !body.is_end_stream() {
            let (sender, receiver) = tokio::sync::watch::channel(Instant::now());
            progress = Some(receiver);
            Body::new(body.map_frame(move |frame| {
                if !sender.is_closed() {
                    sender.send_replace(Instant::now());
                }
                frame
            }))
        } else {
            body
        };
        let exchange = self.client.request(Request::from_parts(parts, body));
        tokio::pin!(exchange);
        let response = loop {
            match timeout_at(deadline.map_or(limit, |end| end.min(limit)), &mut exchange).await {
                Ok(Ok(response)) => break response,
                Ok(Err(_)) => return failure(502),
                Err(_) => {
                    let Some(receiver) = &progress else {
                        return failure(502);
                    };
                    limit = *receiver.borrow() + self.config.request_timeout;
                    if limit <= Instant::now() {
                        return failure(502);
                    }
                }
            }
        };
        let (mut parts, body) = response.into_parts();
        strip_hops(&mut parts.headers);
        parts.extensions.clear();
        Response::from_parts(
            parts,
            Body::new(StreamBody {
                prefix: None,
                inner: Body::new(body),
                deadline: deadline.map(|end| Box::pin(sleep_until(end))),
            }),
        )
    }
}

pub async fn healthy(mut addr: SocketAddr) -> bool {
    if addr.ip().is_unspecified() {
        addr.set_ip(if addr.is_ipv4() {
            std::net::Ipv4Addr::LOCALHOST.into()
        } else {
            std::net::Ipv6Addr::LOCALHOST.into()
        });
    }
    let Ok(request) = Request::get(format!("http://{addr}/healthz")).body(Body::empty()) else {
        return false;
    };
    let client = Client::builder(TokioExecutor::new()).build_http();
    matches!(timeout(Duration::from_secs(3),client.request(request)).await,Ok(Ok(response)) if response.status()==200)
}
