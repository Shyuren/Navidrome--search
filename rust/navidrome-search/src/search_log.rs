//! Opt-in, best-effort search telemetry. No credentials, headers or URLs are
//! serialized. Response parsing and filesystem work run on a dedicated worker.
use axum::{
    body::{Body, Bytes, HttpBody},
    extract::Request,
    http::{header, Method},
    middleware::{self, Next},
    response::Response,
    Router,
};
use hyper::body::{Frame, SizeHint};
use serde::Serialize;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::PathBuf,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};

const DEFAULT_MAX_BYTES: u64 = 5 * 1024 * 1024;
const RESPONSE_LIMIT: usize = 4 * 1024 * 1024;
const FORM_LIMIT: usize = 65536;

#[derive(Clone, Debug)]
pub struct Config {
    pub path: PathBuf,
    pub max_bytes: u64,
}
impl Config {
    /// Invalid sizes fall back to the default; logging must never prevent startup.
    pub(crate) fn from_values(path: Option<String>, max: Option<String>) -> Option<Self> {
        let path = path.filter(|s| !s.trim().is_empty())?;
        Some(Self {
            path: path.into(),
            max_bytes: max
                .and_then(|s| s.trim().parse::<u64>().ok())
                .unwrap_or(DEFAULT_MAX_BYTES)
                .max(65536),
        })
    }
}

#[derive(Default)]
struct Fields {
    user: String,
    client: String,
    query: String,
    any: String,
}
fn sanitize(raw: &str, limit: usize) -> String {
    raw.chars()
        .filter(|c| !c.is_control())
        .take(limit)
        .collect()
}
fn query_text(raw: &str) -> String {
    let raw = raw.trim();
    let unquoted = raw
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(raw)
        .trim();
    if !unquoted
        .chars()
        .any(|c| !c.is_control() && !c.is_whitespace())
    {
        return String::new();
    }
    // Quotes can carry phrase-search meaning. Only unwrap them for the empty
    // query check, retaining meaningful quotes in the sanitized log value.
    sanitize(raw, 256).trim().to_owned()
}
impl Fields {
    fn apply(&mut self, raw: &[u8]) {
        // Deliberately whitelist names before retaining any values.
        for (key, value) in form_urlencoded::parse(raw) {
            match key.as_ref() {
                "u" => self.user = sanitize(&value, 64),
                "c" => self.client = sanitize(&value, 64),
                "query" => self.query = query_text(&value),
                "any" => self.any = query_text(&value),
                _ => (),
            }
        }
    }
    fn query(&self, legacy: bool) -> Option<String> {
        let raw = if legacy && self.query.is_empty() {
            &self.any
        } else {
            &self.query
        };
        let raw = raw.trim();
        (!raw.is_empty()).then(|| raw.to_string())
    }
}

#[derive(Debug, Serialize)]
struct Record {
    ts: String,
    source: &'static str,
    endpoint: &'static str,
    user: String,
    client: String,
    query: String,
    status: u16,
    enhanced: bool,
    artists: usize,
    albums: usize,
    songs: usize,
    duration_ms: u64,
}
#[derive(Debug)]
struct Entry {
    record: Record,
    timestamp: SystemTime,
    body: Option<Vec<u8>>,
    _memory: OwnedSemaphorePermit,
}
#[derive(Debug)]
enum Message {
    Entry(Box<Entry>),
    Stop(oneshot::Sender<()>),
}
#[derive(Clone)]
struct Sender {
    tx: mpsc::Sender<Message>,
    dropped: Arc<AtomicU64>,
    memory: Arc<Semaphore>,
}
/// Marks only a successfully encoded enhanced response. Extensions never go on
/// the wire and cannot be spoofed by an upstream response header.
#[derive(Clone, Copy)]
pub(crate) struct Enhanced;
#[derive(Clone, Copy)]
pub(crate) struct Observed;

fn encoded(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .any(|v| !v.as_bytes().trim_ascii().eq_ignore_ascii_case(b"identity"))
}

/// Owns the optional worker. Dropping all routers and this owner drains the
/// channel; `shutdown` also works while router clones remain alive.
pub struct SearchLog {
    sender: Option<Sender>,
    errors: Arc<AtomicU64>,
}
impl SearchLog {
    pub fn start(config: Option<Config>) -> Self {
        Self::with_capacity(config, 512)
    }
    fn with_capacity(config: Option<Config>, capacity: usize) -> Self {
        let errors = Arc::new(AtomicU64::new(0));
        let mut logger = Self {
            sender: None,
            errors: errors.clone(),
        };
        let Some(config) = config else { return logger };
        let (tx, mut rx) = mpsc::channel(capacity);
        let result = std::thread::Builder::new()
            .name("search-log".into())
            .spawn(move || {
                // Opening even the directory happens off the request executor.
                let result = (|| -> io::Result<()> {
                    let mut writer = Writer::open(config)?;
                    let mut stopped = None;
                    while let Some(message) = rx.blocking_recv() {
                        match message {
                            Message::Entry(entry) => writer.write(*entry)?,
                            Message::Stop(done) => {
                                rx.close();
                                stopped = Some(done);
                            }
                        }
                    }
                    writer.flush()?;
                    if let Some(done) = stopped {
                        let _ = done.send(());
                    }
                    Ok(())
                })();
                if result.is_err() {
                    errors.fetch_add(1, Ordering::Relaxed);
                }
            });
        if result.is_ok() {
            logger.sender = Some(Sender {
                tx,
                dropped: Arc::new(AtomicU64::new(0)),
                // Bound queued AND in-flight response copies to 32 MiB.
                memory: Arc::new(Semaphore::new(8 * RESPONSE_LIMIT)),
            });
        } else {
            logger.errors.fetch_add(1, Ordering::Relaxed);
        }
        logger
    }
    pub fn dropped(&self) -> u64 {
        self.sender
            .as_ref()
            .map_or(0, |s| s.dropped.load(Ordering::Relaxed))
    }
    pub fn errors(&self) -> u64 {
        self.errors.load(Ordering::Relaxed)
    }
    pub fn layer(&self, router: Router) -> Router {
        let Some(sender) = self.sender.clone() else {
            return router;
        };
        router.layer(middleware::from_fn(move |request, next| {
            observe(sender.clone(), request, next)
        }))
    }
    pub async fn shutdown(self) {
        if let Some(sender) = self.sender {
            let (done, waiting) = oneshot::channel();
            if sender.tx.send(Message::Stop(done)).await.is_ok() {
                let _ = waiting.await;
            }
        }
    }
}

async fn observe(sender: Sender, mut request: Request, next: Next) -> Response {
    let path = crate::http::classify::path(request.uri().path());
    let path = path.trim_end_matches('/');
    let endpoint = match path.strip_suffix(".view").unwrap_or(path) {
        "/rest/search" => "search",
        "/rest/search2" => "search2",
        "/rest/search3" => "search3",
        _ => return next.run(request).await,
    };
    if !matches!(*request.method(), Method::GET | Method::POST) {
        return next.run(request).await;
    }
    let Ok(memory) = sender
        .memory
        .clone()
        .try_acquire_many_owned(RESPONSE_LIMIT as u32)
    else {
        sender.dropped.fetch_add(1, Ordering::Relaxed);
        return next.run(request).await;
    };
    if sender.tx.is_closed() || sender.tx.capacity() == 0 {
        sender.dropped.fetch_add(1, Ordering::Relaxed);
        return next.run(request).await;
    }
    let start = Instant::now();
    let timestamp = SystemTime::now();
    let mut fields = Fields::default();
    let raw = request.uri().query().unwrap_or_default();
    if raw.len() > FORM_LIMIT {
        return next.run(request).await;
    }
    fields.apply(raw.as_bytes());
    let form = request.method() == Method::POST
        && request
            .headers()
            .get(header::CONTENT_TYPE)
            .is_some_and(|v| {
                v.as_bytes()
                    .split(|b| *b == b';')
                    .next()
                    .unwrap_or_default()
                    .trim_ascii()
                    .eq_ignore_ascii_case(b"application/x-www-form-urlencoded")
            });
    if !form && fields.query.is_empty() && (endpoint != "search" || fields.any.is_empty()) {
        return next.run(request).await;
    }
    let fields = Arc::new(Mutex::new(fields));
    if form && !encoded(request.headers()) {
        let fields = fields.clone();
        let body = std::mem::take(request.body_mut());
        *request.body_mut() = tap(body, FORM_LIMIT, move |body| {
            if let (Some(body), Ok(mut fields)) = (body, fields.try_lock()) {
                fields.apply(&body);
            }
        });
    }
    request.extensions_mut().insert(Observed);
    let mut response = next.run(request).await;
    let status = response.status().as_u16();
    let enhanced = response.extensions().get::<Enhanced>().is_some();
    let encoded = encoded(response.headers());
    let body = std::mem::take(response.body_mut());
    *response.body_mut() = tap(body, RESPONSE_LIMIT, move |body| {
        let Ok(fields) = fields.try_lock() else {
            sender.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        };
        let Some(query) = fields.query(endpoint == "search") else {
            return;
        };
        let record = Record {
            // Formatting is deferred along with response parsing.
            ts: String::new(),
            source: "sonara_proxy",
            endpoint,
            user: fields.user.clone(),
            client: fields.client.clone(),
            query,
            status,
            enhanced,
            artists: 0,
            albums: 0,
            songs: 0,
            duration_ms: start.elapsed().as_millis().min(u64::MAX as u128) as u64,
        };
        let entry = Entry {
            record,
            timestamp,
            body: if encoded { None } else { body },
            _memory: memory,
        };
        if sender.tx.try_send(Message::Entry(Box::new(entry))).is_err() {
            sender.dropped.fetch_add(1, Ordering::Relaxed);
        }
    });
    response
}
// Streaming observation: never reads ahead, awaits, changes frames, or alters
// errors/headers. Incomplete, compressed and oversized bodies get zero counts.
type Finish = Box<dyn FnOnce(Option<Vec<u8>>) + Send>;
struct Tap {
    inner: Body,
    copy: Option<Vec<u8>>,
    limit: usize,
    finish: Option<Finish>,
}
fn tap(inner: Body, limit: usize, finish: impl FnOnce(Option<Vec<u8>>) + Send + 'static) -> Body {
    let mut observer = Tap {
        inner,
        copy: Some(Vec::new()),
        limit,
        finish: Some(Box::new(finish)),
    };
    if observer.inner.is_end_stream() {
        observer.complete(true);
    }
    Body::new(observer)
}
impl Tap {
    fn complete(&mut self, complete: bool) {
        if let Some(finish) = self.finish.take() {
            finish(if complete { self.copy.take() } else { None });
        }
    }
}
impl Drop for Tap {
    fn drop(&mut self) {
        self.complete(false);
    }
}
impl HttpBody for Tap {
    type Data = Bytes;
    type Error = axum::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let result = std::task::ready!(Pin::new(&mut self.inner).poll_frame(cx));
        match &result {
            Some(Ok(frame)) => {
                if let Some(chunk) = frame.data_ref() {
                    let limit = self.limit;
                    if let Some(copy) = &mut self.copy {
                        if chunk.len() <= limit - copy.len() {
                            let needed = copy.len() + chunk.len();
                            if needed > copy.capacity() {
                                // Vec's automatic growth can exceed the budget
                                // for uneven frames. Clamp geometric growth.
                                let capacity =
                                    needed.max(copy.capacity().saturating_mul(2)).min(limit);
                                copy.reserve_exact(capacity - copy.len());
                            }
                            copy.extend_from_slice(chunk);
                        } else {
                            self.copy = None;
                        }
                    }
                }
                if self.inner.is_end_stream() {
                    self.complete(true);
                }
            }
            None => self.complete(true),
            Some(Err(_)) => self.complete(false),
        }
        Poll::Ready(result)
    }
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

struct Writer {
    config: Config,
    file: Option<File>,
    bytes: u64,
}
impl Writer {
    fn open(config: Config) -> io::Result<Self> {
        if let Some(parent) = config.path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&config.path)?;
        let bytes = file.metadata()?.len();
        Ok(Self {
            config,
            file: Some(file),
            bytes,
        })
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file
            .as_mut()
            .ok_or_else(|| io::Error::other("log closed"))?
            .flush()
    }
    fn write(&mut self, mut entry: Entry) -> io::Result<()> {
        entry.record.ts = timestamp(entry.timestamp);
        if let Some(root) = entry
            .body
            .as_deref()
            .and_then(crate::subsonic::codec::decode)
        {
            use crate::subsonic::codec::{array, V};
            let key = match entry.record.endpoint {
                "search" => "searchResult",
                "search2" => "searchResult2",
                _ => "searchResult3",
            };
            if let Some(result) = root.get(key).and_then(V::object) {
                entry.record.artists = array(result, "artist").map_or(0, |a| a.len());
                entry.record.albums = array(result, "album").map_or(0, |a| a.len());
                entry.record.songs = array(
                    result,
                    if entry.record.endpoint == "search" {
                        "match"
                    } else {
                        "song"
                    },
                )
                .map_or(0, |a| a.len());
            }
        }
        let mut line = serde_json::to_vec(&entry.record)?;
        line.push(b'\n');
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("log closed"))?;
        if let Err(error) = file.write_all(&line).and_then(|_| file.flush()) {
            // Roll back a partial line where the filesystem permits it.
            let _ = file.set_len(self.bytes);
            return Err(error);
        }
        self.bytes = self.bytes.saturating_add(line.len() as u64);
        if self.bytes > self.config.max_bytes {
            self.flush()?;
            self.rotate()?;
        }
        Ok(())
    }
    fn rotate(&mut self) -> io::Result<()> {
        let mut backup = self.config.path.as_os_str().to_os_string();
        backup.push(".1");
        drop(self.file.take());
        fs::rename(&self.config.path, PathBuf::from(backup))?;
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.config.path)?;
        self.bytes = file.metadata()?.len();
        self.file = Some(file);
        Ok(())
    }
}

// Proleptic Gregorian civil date from days since the Unix epoch (400-year
// eras). Formatting is UTC, independent of libc timezone and locale.
fn timestamp(time: SystemTime) -> String {
    let elapsed = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let seconds = elapsed.as_secs();
    let days = (seconds / 86400) as i64 + 719468;
    let era = days / 146097;
    let doe = days - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = year + i64::from(month <= 2);
    let clock = seconds % 86400;
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        clock / 3600,
        clock / 60 % 60,
        clock % 60,
        elapsed.subsec_millis()
    )
}

#[cfg(test)]
mod tests;
