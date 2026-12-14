//! Linux UDS only. Preserve raw header occurrences until wire validation.
use crate::{index, store::Catalog, wire::*, Store};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::{sleep, timeout},
};
type R<T> = Result<T, Error>;
type Client = BufReader<UnixStream>;
fn io<T>(_: T) -> Error {
    Error::Unready
}
fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}
static STOP: AtomicBool = AtomicBool::new(false);
static DISABLE_KB: AtomicBool = AtomicBool::new(false);
extern "C" fn disable_kb(_: i32) {
    DISABLE_KB.store(true, Ordering::Release);
}
extern "C" fn stop(_: i32) {
    STOP.store(true, Ordering::Relaxed);
}
struct Bound {
    path: PathBuf,
    id: (u64, u64),
    listener: UnixListener,
}
impl Bound {
    fn bind(path: PathBuf) -> R<Self> {
        if let Ok(meta) = fs::symlink_metadata(&path) {
            if !meta.file_type().is_socket()
                || !matches!(std::os::unix::net::UnixStream::connect(&path),Err(e) if e.kind()==std::io::ErrorKind::ConnectionRefused)
            {
                return Err(Error::Conflict);
            }
            fs::remove_file(&path).map_err(io)?;
        }
        let listener = UnixListener::bind(&path).map_err(io)?;
        let meta = fs::symlink_metadata(&path).map_err(io)?;
        let bound = Self {
            path,
            id: (meta.dev(), meta.ino()),
            listener,
        };
        fs::set_permissions(&bound.path, fs::Permissions::from_mode(0o660)).map_err(io)?;
        Ok(bound)
    }
}
impl Drop for Bound {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.path).is_ok_and(|m| (m.dev(), m.ino()) == self.id) {
            let _ = fs::remove_file(&self.path);
        }
    }
}
async fn probe(path: &str) -> R<()> {
    let mut u = UnixStream::connect(path).await.map_err(io)?;
    u.write_all(b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .map_err(io)?;
    let mut status = [0; 13];
    u.read_exact(&mut status).await.map_err(io)?;
    if &status == b"HTTP/1.1 200 " {
        Ok(())
    } else {
        Err(Error::Unready)
    }
}
pub async fn run(mode: &str, opts: HashMap<String, String>) -> R<()> {
    run_with_kb(mode, opts, None).await
}
/// Embedders supply a snapshot matching the configured identity.
pub async fn run_with_kb(
    mode: &str,
    opts: HashMap<String, String>,
    hook: Option<Arc<dyn crate::store::KbSnapshot>>,
) -> R<()> {
    run_with_kb_control(mode, opts, hook, Arc::new(AtomicBool::new(false))).await
}
/// The coordinator sets disable once after switching its route epoch to base.
pub async fn run_with_kb_control(
    mode: &str,
    opts: HashMap<String, String>,
    hook: Option<Arc<dyn crate::store::KbSnapshot>>,
    disable: Arc<AtomicBool>,
) -> R<()> {
    let kb = if mode == "probe" {
        None
    } else {
        crate::ingest::WorkKbConfig::from_env()?
    };
    run_configured(mode, opts, kb, hook, disable).await
}
pub async fn run_configured(
    mode: &str,
    opts: HashMap<String, String>,
    kb: Option<crate::ingest::WorkKbConfig>,
    hook: Option<Arc<dyn crate::store::KbSnapshot>>,
    disable: Arc<AtomicBool>,
) -> R<()> {
    let get = |k: &str| opts.get(k).filter(|v| !v.is_empty()).ok_or(Error::Invalid);
    if mode == "probe" {
        let limit = opts
            .get("timeout-ms")
            .map_or(Ok(1000), |v| v.parse().map_err(|_| Error::Invalid))?;
        return timeout(ms(limit), probe(get("sock")?))
            .await
            .map_err(|_| Error::Deadline)?;
    }
    let schema = opts
        .get("schema")
        .cloned()
        .unwrap_or_else(|| index::schema_hash(""));
    let owner = get("owner")?;
    if [owner, &schema]
        .iter()
        .any(|x| x.bytes().any(|b| b.is_ascii_uppercase()))
    {
        return Err(Error::Invalid);
    }
    let mut access = Access::default();
    let uid = fs::metadata("/proc/self").map_err(io)?.uid().to_string();
    for (key, sock) in [("query-uids", Socket::Query), ("admin-uids", Socket::Admin)] {
        for id in opts.get(key).unwrap_or(&uid).split(',') {
            access.allow(sock, id.parse().map_err(|_| Error::Invalid)?);
        }
    }
    // Tokio signal support is outside the frozen dependency features. The
    // handlers only store a lock-free flag. No allocation or I/O in signal context.
    unsafe extern "C" {
        fn prctl(option: i32, ...) -> i32;
        fn signal(sig: i32, f: extern "C" fn(i32)) -> usize;
    }
    // PR_SET_DUMPABLE=0 keeps short-lived queries out of core dumps.
    if unsafe { prctl(4, 0usize, 0usize, 0usize, 0usize) } != 0 {
        return Err(Error::Unready);
    }
    for sig in [2, 15] {
        if unsafe { signal(sig, stop) } == usize::MAX {
            return Err(Error::Unready);
        }
    }
    if kb.is_some() != hook.is_some() {
        return Err(Error::Unready);
    }
    if let (Some(config), Some(hook)) = (&kb, &hook) {
        if config.identity != hook.identity() {
            return Err(Error::Conflict);
        }
        if unsafe { signal(10, disable_kb) } == usize::MAX {
            return Err(Error::Unready);
        }
    }
    let catalog = Catalog::open_with_kb(get("data-dir")?.as_ref(), owner, &schema, hook)?;
    let state = Arc::new(StateData {
        catalog,
        schema,
        pool: Pool::new(),
        metrics: Mutex::default(),
        disable: disable.clone(),
    });
    let q = Bound::bind(
        kb.as_ref()
            .map(|k| k.base_socket.clone())
            .unwrap_or(get("query-sock")?.into()),
    )?;
    let enhanced = kb
        .as_ref()
        .map(|k| Bound::bind(k.enhanced_socket.clone()))
        .transpose()?;
    let a = Bound::bind(get("admin-sock")?.into())?;
    let connections = Arc::new(Semaphore::new(64));
    let mut tasks = JoinSet::new();
    let mut disabled = false;
    while !STOP.load(Ordering::Relaxed) {
        if !disabled
            && enhanced.is_some()
            && (disable.load(Ordering::Acquire) || DISABLE_KB.load(Ordering::Acquire))
        {
            disable.store(true, Ordering::Release);
            state.catalog.disable_kb()?;
            disabled = true;
        }
        if disabled {
            state.catalog.reap_kb_leases()?;
        }
        let (mut stream, sock, enhanced_endpoint) = tokio::select! {
        r=q.listener.accept()=>(r.map_err(io)?.0,Socket::Query,false),
        r=async { match &enhanced { Some(e) => e.listener.accept().await, None => std::future::pending().await } } => (r.map_err(io)?.0,Socket::Query,true),
        r=a.listener.accept()=>(r.map_err(io)?.0,Socket::Admin,false),
        _=sleep(ms(25))=>continue,
        _=tasks.join_next(),if !tasks.is_empty()=>continue,
        };
        let permit = access.authorize(sock, &stream).and_then(|_| {
            connections
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::Busy)
        });
        let Ok(permit) = permit else {
            let _ = send(&mut stream, permit.unwrap_err().response(None), false, true).await;
            continue;
        };
        let state = state.clone();
        tasks.spawn(async move {
            let _permit = permit;
            connection(BufReader::new(stream), sock, state, enhanced_endpoint).await;
        });
    }
    drop((q, a, enhanced));
    let _ = timeout(ms(5100), async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    Ok(())
}
struct Pool {
    slots: Arc<Semaphore>,
    admin: Arc<Semaphore>,
    queue: Semaphore,
}
impl Pool {
    fn new() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(4)),
            admin: Arc::new(Semaphore::new(2)),
            queue: Semaphore::new(32),
        }
    }
    async fn enter(&self, sock: Socket) -> R<(OwnedSemaphorePermit, Option<OwnedSemaphorePermit>)> {
        let _waiting = self.queue.try_acquire().map_err(|_| Error::Busy)?;
        timeout(ms(10), async {
            let admin = if sock == Socket::Admin {
                Some(self.admin.clone().acquire_owned().await.map_err(io)?)
            } else {
                None
            };
            let slot = self.slots.clone().acquire_owned().await.map_err(io)?;
            Ok((slot, admin))
        })
        .await
        .map_err(|_| Error::Busy)?
    }
}
struct StateData {
    disable: Arc<AtomicBool>,
    catalog: Catalog,
    schema: String,
    pool: Pool,
    metrics: Mutex<BTreeMap<(String, String), u64>>,
}
impl StateData {
    fn render_metrics(&self) -> R<String> {
        use std::fmt::Write;
        let mut output = String::from("sidecar_up 1\n");
        for ((method, outcome), count) in self.metrics.lock().map_err(io)?.iter() {
            writeln!(
                output,
                r#"sidecar_requests_total{{method="{method}",outcome="{outcome}"}} {count}"#
            )
            .map_err(io)?;
        }
        Ok(output)
    }
    fn execute(
        &self,
        request: Option<Message>,
        route: &Route,
        cancel: &AtomicBool,
        start: Instant,
        enhanced: bool,
    ) -> R<Message> {
        let c = &self.catalog;
        let remaining = |budget: u64| budget.saturating_sub(start.elapsed().as_millis() as u64);
        use Message::*;
        if cancel.load(Ordering::Relaxed) {
            return Err(Error::Deadline);
        }
        if enhanced
            && self.disable.load(Ordering::Acquire)
            && matches!(request, Some(Acquire(_) | Search(_) | Rank(_)))
        {
            return Err(Error::Unready);
        }
        Ok(match request {
            Some(Acquire(r)) => AcquireReply(c.acquire_endpoint(r, enhanced)?),
            Some(Search(mut r)) => {
                r.budget_ms = remaining(r.budget_ms.min(100));
                SearchReply(c.search_endpoint(r, enhanced, cancel)?)
            }
            Some(Rank(mut r)) => {
                r.budget_ms = remaining(r.budget_ms.min(100));
                RankReply(c.rank_endpoint(r, enhanced, cancel)?)
            }
            Some(Check(r)) => CheckReply(c.check_endpoint(r, enhanced)?),
            Some(Release(r)) => ReleaseReply(c.release_endpoint(r, enhanced)?),
            Some(Begin(r)) => BeginReply(c.begin(r)?),
            Some(Batch(r)) => BatchReply(c.batch(r)?),
            Some(Delta(r)) => DeltaReply(c.delta(r)?),
            Some(Publish(r)) => PublishReply(c.publish(r)?),
            Some(Status(r)) => StatusReply(c.status(r)?),
            Some(Abort(r)) => AbortReply(c.abort(r)?),
            None if route.reply == "Metrics" => Metrics(self.render_metrics()?),
            None => {
                let current = c.current();
                let kb_version = if enhanced { c.kb_version()? } else { None };
                let ready = current.is_ok() && (!enhanced || kb_version.is_some());
                let (gen, seq) = current.map(|(g, s)| (Some(g), s)).unwrap_or_default();
                Ready(crate::wire::Ready {
                    v: 1,
                    ready,
                    gen,
                    seq,
                    lag_ms: 0,
                    schema: self.schema.clone(),
                    reason: if ready { Reason::Ok } else { Reason::Unready },
                    kb_version,
                    embedding_model: None,
                })
            }
            _ => return Err(Error::Invalid),
        })
    }
}
struct Head {
    route: Route,
    typed_metrics: bool,
    method: String,
    close: bool,
    len: usize,
}
async fn head(u: &mut Client, sock: Socket) -> R<Head> {
    let mut raw = Vec::new();
    loop {
        let byte = u.read_u8().await.map_err(io)?;
        raw.push(byte);
        if raw.len() > 8192 {
            return Err(Error::Size);
        }
        if raw.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let mut lines = std::str::from_utf8(&raw[..raw.len() - 4])
        .map_err(|_| Error::Invalid)?
        .split("\r\n");
    let mut words = lines.next().ok_or(Error::Invalid)?.split(' ');
    let (Some(verb), Some(path), Some("HTTP/1.1"), None) =
        (words.next(), words.next(), words.next(), words.next())
    else {
        return Err(Error::Invalid);
    };
    let route = Route::resolve(sock, verb, path)?;
    let mut fields = vec![];
    let mut typed_metrics = false;
    for line in lines {
        let (key, val) = line.split_once(':').ok_or(Error::Invalid)?;
        let val = val.trim_matches([' ', '\t']);
        // Legacy v1 clients decode samples only. Negotiate static TYPE comments
        // solely on the metrics route, keeping the closed header set elsewhere.
        if route.reply == "Metrics" && key.eq_ignore_ascii_case("accept") {
            if typed_metrics || !val.eq_ignore_ascii_case("text/plain; version=0.0.4") {
                return Err(Error::Invalid);
            }
            typed_metrics = true;
        } else {
            fields.push((key, val));
        }
    }
    if route.request.is_none()
        && !fields
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("content-length"))
    {
        fields.push(("content-length", "0"))
    }
    let len = route
        .request
        .map(Size::for_kind)
        .unwrap_or(Size::Request)
        .length(&fields)?;
    if route.request.is_none() && len != 0 {
        return Err(Error::Invalid);
    }
    let close = fields
        .iter()
        .any(|(k, v)| k.eq_ignore_ascii_case("connection") && v.eq_ignore_ascii_case("close"));
    Ok(Head {
        route,
        typed_metrics,
        method: path.rsplit('/').next().unwrap().into(),
        close,
        len,
    })
}
async fn send(u: &mut UnixStream, (code, b): (u16, Vec<u8>), plain: bool, close: bool) -> R<()> {
    let mime = if plain && code == 200 {
        "text/plain; version=0.0.4"
    } else {
        "application/json"
    };
    let connection = if close { "close" } else { "keep-alive" };
    let reason = hyper::StatusCode::from_u16(code)
        .ok()
        .and_then(|c| c.canonical_reason())
        .unwrap_or("Error");
    let mut bytes=format!("HTTP/1.1 {code} {reason}\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: {connection}\r\n\r\n",b.len()).into_bytes();
    bytes.extend(b);
    timeout(ms(100), u.write_all(&bytes))
        .await
        .map_err(io)?
        .map_err(io)
}
fn metadata(m: &Option<Message>) -> R<(String, u64, Option<String>)> {
    use Message::*;
    let (rid, budget, lease) = match m {
        Some(Acquire(r)) => (&r.rid, r.budget_ms, None),
        Some(Search(r)) => (&r.rid, r.budget_ms, Some(&r.lease)),
        Some(Rank(r)) => (&r.rid, r.budget_ms, Some(&r.lease)),
        Some(Check(r)) => (&r.rid, r.budget_ms, Some(&r.lease)),
        Some(Release(r)) => (&r.rid, r.budget_ms, Some(&r.lease)),
        Some(Begin(r)) => (&r.rid, r.budget_ms, None),
        Some(Batch(r)) => (&r.rid, r.budget_ms, None),
        Some(Delta(r)) => (&r.rid, r.budget_ms, None),
        Some(Publish(r)) => (&r.rid, r.budget_ms, None),
        Some(Status(r)) => (&r.rid, r.budget_ms, None),
        Some(Abort(r)) => (&r.rid, r.budget_ms, None),
        None => return Ok((String::new(), 100, None)),
        _ => return Err(Error::Invalid),
    };
    Ok((rid.clone(), budget, lease.cloned()))
}
async fn disconnected(u: &Client) {
    use std::os::fd::AsRawFd;

    #[repr(C)]
    struct PollFd {
        fd: i32,
        events: i16,
        revents: i16,
    }
    unsafe extern "C" {
        fn poll(fds: *mut PollFd, nfds: usize, timeout: i32) -> i32;
    }
    // Linux always reports POLLERR/POLLHUP/POLLNVAL. Do not subscribe to
    // POLLIN or POLLRDHUP: a pipelined frame or SHUT_WR still allows replies.
    let mut fd = PollFd {
        fd: u.get_ref().as_raw_fd(),
        events: 0,
        revents: 0,
    };
    loop {
        // SAFETY: one writable Linux pollfd, with the socket borrowed throughout.
        let ready = unsafe { poll(&mut fd, 1, 0) };
        if ready > 0
            || (ready < 0
                && std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted)
        {
            return;
        }
        sleep(ms(2)).await;
    }
}
async fn connection(mut u: Client, sock: Socket, state: Arc<StateData>, enhanced: bool) {
    while !STOP.load(Ordering::Relaxed) {
        match timeout(ms(250), u.fill_buf()).await {
            Err(_) => continue,
            Ok(Ok(b)) if !b.is_empty() => {}
            _ => break,
        }
        let start = Instant::now();
        let limit = if sock == Socket::Query {
            ms(100)
        } else {
            ms(5000)
        };
        let input = async {
            let h = head(&mut u, sock).await?;
            let permit = state.pool.enter(sock).await?;
            let mut body = vec![0; h.len];
            u.read_exact(&mut body).await.map_err(io)?;
            Ok::<_, Error>((h, body, permit))
        };
        let frame = timeout(limit, input).await.unwrap_or(Err(Error::Deadline));
        let (h, body, permit) = match frame {
            Ok(f) => f,
            Err(e) => {
                let _ = send(u.get_mut(), e.response(None), false, true).await;
                break;
            }
        };
        let plain = h.route.reply == "Metrics";
        let method = h.method;
        let cancel = Arc::new(AtomicBool::new(false));
        let flag = cancel.clone();
        let worker = state.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut task = tokio::task::spawn_blocking(move || {
            let _slot = permit;
            let req = h.route.request.map(|k| decode(k, &body)).transpose()?;
            let (rid, budget, lease) = metadata(&req)?;
            let deadline = limit.min(ms(budget));
            if tx.send((rid, deadline, lease)).is_err() {
                return Err(Error::Deadline);
            }
            if start.elapsed() >= deadline {
                return Err(Error::Deadline);
            }
            let message = worker.execute(req, &h.route, &flag, start, enhanced)?;
            if enhanced
                && worker.disable.load(Ordering::Acquire)
                && matches!(message, Message::SearchReply(_) | Message::RankReply(_))
            {
                return Err(Error::Unready);
            }
            let acquired = if let Message::AcquireReply(r) = &message {
                Some(r.lease.clone())
            } else {
                None
            };
            let (code, mut body) = h.route.respond(&message)?;
            if h.typed_metrics {
                let types = b"# TYPE sidecar_up gauge\n# TYPE sidecar_requests_total counter\n";
                Size::Response.check(types.len() + body.len())?;
                body.splice(..0, types.iter().copied());
            }
            Ok(((code, body), acquired))
        });
        let meta = timeout(limit.saturating_sub(start.elapsed()), rx).await;
        let (rid, deadline, mut lease) =
            meta.ok()
                .and_then(Result::ok)
                .unwrap_or((String::new(), limit, None));
        let result = tokio::select! {
        biased;
        _=disconnected(&u)=>None,
        r=&mut task=>Some(r.unwrap_or(Err(Error::Corrupt))),
        _=sleep(deadline.saturating_sub(start.elapsed()))=>None
        };
        let cleanup = result.is_none() || start.elapsed() >= deadline;
        let reply = if cleanup {
            cancel.store(true, Ordering::Relaxed);
            Err(Error::Deadline)
        } else {
            match result.as_ref().unwrap() {
                Ok((response, new)) => {
                    if new.is_some() {
                        lease.clone_from(new)
                    }
                    Ok(response.clone())
                }
                Err(e) => Err(*e),
            }
        };
        let outcome = match &reply {
            Ok((503, _)) => "unready".into(),
            Ok(_) => "ok".into(),
            Err(e) => format!("{e:?}").to_ascii_lowercase(),
        };
        if let Ok(mut metrics) = state.metrics.lock() {
            *metrics.entry((method, outcome)).or_default() += 1;
        }
        let failed = send(
            u.get_mut(),
            reply.unwrap_or_else(|e| e.response(Some(&rid))),
            plain,
            h.close || cleanup,
        )
        .await
        .is_err();
        if failed || cleanup {
            cancel.store(true, Ordering::Relaxed);
            if let Some(Ok((_, Some(new)))) = result {
                lease = Some(new)
            } else if result.is_none() && lease.is_none() {
                // An interrupted acquire may still produce a new lease.
                if let Ok(Ok((_, Some(new)))) = task.await {
                    lease = Some(new)
                }
            }
            if let Some(lease) = lease {
                let _ = tokio::task::spawn_blocking(move || {
                    state.catalog.release(Release {
                        v: 1,
                        rid,
                        budget_ms: 100,
                        lease,
                    })
                })
                .await;
            }
            break;
        }
        if h.close {
            break;
        }
    }
}
