mod disk;
fn entity_instance(kind: search_runtime::Kind, library: &str, id: &str) -> String {
    search_runtime::journal::hash(format!("{kind:?}/{library}/{id}").as_bytes())
}
mod transport;
use crate::{
    allowlist::{self, Allowlist},
    config::{InvalidConfig, LogLevel, Mode, RuntimeConfig},
    http::{self, Endpoint, Pool, Search, SearchHook},
    native, subsonic,
};
use axum::{
    extract::{ConnectInfo, Request},
    http::{Method, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    Router,
};
use search_runtime::{
    control::{CoordinatorControl, ReadLease, RouteSnapshot, REFRESH},
    fence::InstanceRef,
    knowledge::aliases::{AliasSnapshot, QueryExpander},
    session::SessionFence,
    sync::SnapshotSession,
    AuthEpoch, Budget, DeletionEpoch, EntityRef, Kind, LogicalRevision, PhysicalRevision,
    ReadStamp, RoutingEpoch, SearchError, SearchSession, VisibleSeq,
};
use std::{
    future::Future,
    io,
    sync::{Arc, OnceLock},
};
use tokio::net::TcpListener;
use transport::Peer;

pub trait SessionFactory: Send + Sync + 'static {
    fn albums(&self) -> Option<Arc<crate::album_merge::AlbumIndex>> {
        None
    }
    fn diagnostic(&self) -> serde_json::Value {
        serde_json::Value::Null
    }
    fn activity(&self) -> (&'static str, &'static str, &'static str, u64) {
        ("external", "idle", "none", 0)
    }
    fn libraries(&self) -> Option<Vec<i32>> {
        None
    }
    fn control(&self) -> &CoordinatorControl;
    fn ready_gate(&self) -> Option<Arc<tokio::sync::RwLock<()>>> {
        None
    }
    fn probe(&self, route: &RouteSnapshot) -> bool;
    fn open(&self, fence: SessionFence, budget: &Budget) -> Result<SnapshotSession, SearchError>;
    fn resolve(&self, stamp: &ReadStamp, key: &EntityRef) -> Option<InstanceRef>;
    fn approvals(&self, _stamp: &ReadStamp) -> Result<Arc<[native::Approval]>, SearchError> {
        Ok(Arc::default())
    }
}

#[derive(Clone)]
struct Source {
    factory: Arc<dyn SessionFactory>,
    aliases: Arc<QueryExpander>,
}
impl Source {
    fn route(&self) -> Arc<RouteSnapshot> {
        self.factory.control().snapshot()
    }
    fn current(&self, live_aliases: bool) -> (ReadStamp, RoutingEpoch) {
        let route = self.route();
        let mut stamp = route.stamp.clone().unwrap_or_else(|| ReadStamp {
            source_key: String::new(),
            source_instance: String::new(),
            owner_fingerprint: String::new(),
            generation: String::new(),
            logical_revision: LogicalRevision(0),
            physical_revision: PhysicalRevision(0),
            visible_seq: VisibleSeq(0),
            authorization_epoch: AuthEpoch(0),
            deletion_epoch: DeletionEpoch(0),
            policy_version: String::new(),
            kb_version: String::new(),
            bindings_digest: String::new(),
            alias_version: String::new(),
        });
        if live_aliases {
            stamp.alias_version = self.aliases.snapshot().alias_version.clone();
        }
        (stamp, route.routing_epoch)
    }
    fn session(&self, budget: &Budget, live_aliases: bool) -> Result<SnapshotSession, SearchError> {
        let source = self.clone();
        self.factory.open(
            SessionFence {
                current: Arc::new(move || source.current(live_aliases)),
                disabled: Arc::default(),
            },
            budget,
        )
    }
    fn lease(&self) -> search_runtime::journal::Result<ReadLease<'_, SnapshotSession>> {
        self.factory.control().acquire(|_| {
            self.session(&Budget::default(), false)
                .map_err(|_| search_runtime::journal::Failure::Invalid)
        })
    }
    fn checked(
        &self,
        stamp: &ReadStamp,
        refs: &[EntityRef],
    ) -> Result<SnapshotSession, SearchError> {
        let start = std::time::Instant::now();
        let failed = |phase: &'static str, error: &SearchError| {
            eprintln!("runtime_commit_guard_failed phase={phase} error_kind={} refs_count={} elapsed_ms={:.3}",
                http::diagnostics::error_kind(error), refs.len(), start.elapsed().as_secs_f64() * 1000.0);
        };
        let session = self
            .session(&Budget::default(), true)
            .inspect_err(|e| failed("acquire", e))?;
        if session.stamp() != *stamp {
            failed("stamp", &SearchError::Stale);
            return Err(SearchError::Stale);
        }
        session.check(refs).inspect_err(|e| failed("entities", e))?;
        Ok(session)
    }
    fn resolve(&self, stamp: &ReadStamp, key: &EntityRef) -> Option<InstanceRef> {
        self.factory.resolve(stamp, key).filter(|entity| {
            entity.key() == *key && entity.library > 0 && !entity.entity_instance.is_empty()
        })
    }
}
impl native::Backend for Source {
    // Offline publishers can supply a sealed instance in place of a library
    // field. The full caller scope and each instance are still checked.
    fn allows_media_instance_proof(&self, explicit: bool) -> bool {
        explicit && self.factory.activity().0 == "off"
    }
    type Session = SnapshotSession;
    type CommitGuard<'guard> = SnapshotSession;
    fn libraries(&self) -> Option<Vec<i32>> {
        self.factory.libraries()
    }
    fn ready(&self) -> bool {
        self.lease().is_ok()
    }
    fn acquire(&self, budget: &Budget) -> Result<Self::Session, SearchError> {
        self.session(budget, true)
    }
    fn instance(
        &self,
        stamp: &ReadStamp,
        library: &str,
        key: &EntityRef,
        id: Option<&str>,
    ) -> bool {
        subsonic::Runtime::instance(self, stamp, library, key, id)
    }
    fn aliases(&self) -> Arc<AliasSnapshot> {
        self.aliases.snapshot()
    }
    fn approvals(&self, stamp: &ReadStamp) -> Result<Arc<[native::Approval]>, SearchError> {
        self.factory.approvals(stamp)
    }
    fn check_submission(
        &self,
        session: &SnapshotSession,
        refs: &[EntityRef],
        commit: &Budget,
    ) -> Result<(), SearchError> {
        session.check_submission(refs, commit)
    }
    fn commit_guard(
        &self,
        stamp: &ReadStamp,
        refs: &[EntityRef],
        records: &[native::Approval],
    ) -> Result<Self::CommitGuard<'_>, SearchError> {
        if self.factory.approvals(stamp)?.as_ref() != records {
            return Err(SearchError::Stale);
        }
        self.checked(stamp, refs)
    }
}
impl subsonic::Runtime for Source {
    type Session = SnapshotSession;
    type Guard = SnapshotSession;
    fn catalog_libraries(&self) -> Option<std::collections::BTreeSet<i32>> {
        self.factory
            .libraries()
            .map(|ids| ids.into_iter().collect())
    }
    fn current(&self) -> (ReadStamp, RoutingEpoch) {
        self.current(true)
    }
    fn acquire(&self, budget: &Budget) -> Result<Self::Session, SearchError> {
        self.session(budget, true)
    }
    fn instance(
        &self,
        stamp: &ReadStamp,
        library: &str,
        key: &EntityRef,
        id: Option<&str>,
    ) -> bool {
        self.resolve(stamp, key).is_some_and(|entity| {
            entity.library.to_string() == library
                && id.map_or_else(
                    || entity.entity_instance == entity_instance(key.kind, library, &key.id),
                    |id| entity.entity_instance == id,
                )
        })
    }
    fn guard(
        &self,
        stamp: &ReadStamp,
        route: RoutingEpoch,
        refs: &[EntityRef],
    ) -> Option<Self::Guard> {
        self.guard_checked(stamp, route, refs).ok()
    }
    fn guard_checked(
        &self,
        stamp: &ReadStamp,
        route: RoutingEpoch,
        refs: &[EntityRef],
    ) -> Result<Self::Guard, SearchError> {
        if route != self.route().routing_epoch {
            return Err(SearchError::Stale);
        }
        self.checked(stamp, refs)
    }
    fn approval(
        &self,
        stamp: &ReadStamp,
        library: &str,
        key: &EntityRef,
    ) -> Option<subsonic::Approval> {
        let records = self.factory.approvals(stamp).ok()?;
        let mut matches = records.iter().filter(|record| {
            &record.stamp == stamp
                && record.key == *key
                && record.library == library
                && self.instance(stamp, library, key, Some(&record.instance))
        });
        let record = matches.next()?;
        matches.next().is_none().then(|| subsonic::Approval {
            shape: record.shape.clone(),
            display: record.display.clone(),
            aliases: record.aliases.clone(),
        })
    }
}
struct Ticket {
    route: Arc<RouteSnapshot>,
    stamp: ReadStamp,
    proof: subsonic::CommitProof,
    peer: OnceLock<Peer>,
}
struct Submission {
    deadline: Option<std::time::Instant>,
    source: Source,
    route: Arc<RouteSnapshot>,
    stamp: ReadStamp,
    refs: Vec<InstanceRef>,
}
impl Submission {
    fn expired(&self) -> bool {
        self.deadline
            .is_some_and(|end| std::time::Instant::now() >= end)
    }
    fn commit(&self, send: impl FnOnce() -> io::Result<()>) -> bool {
        let Ok(lease) = self.source.lease() else {
            return false;
        };
        lease
            .commit(
                &self.refs,
                |_| {
                    Arc::ptr_eq(&self.route, &self.source.route())
                        && self.source.aliases.snapshot().alias_version == self.stamp.alias_version
                },
                || {
                    if self.expired() {
                        Err(io::ErrorKind::TimedOut.into())
                    } else {
                        send()
                    }
                },
            )
            .is_ok()
    }
}
impl http::Control for Source {
    type Lease = Ticket;
    fn albums(&self) -> Option<Arc<crate::album_merge::AlbumIndex>> {
        self.factory.albums()
    }
    fn acquire(&self) -> Option<Ticket> {
        let lease = self.lease().ok()?;
        let route = self.route();
        let (stamp, _) = self.current(true);
        if lease.cancelled() {
            return None;
        }
        Some(Ticket {
            route,
            stamp,
            proof: Default::default(),
            peer: OnceLock::new(),
        })
    }
    fn bind(&self, ticket: &Ticket, request: &mut Request) {
        if let Some(ConnectInfo(peer)) = request.extensions().get::<ConnectInfo<Peer>>() {
            let _ = ticket.peer.set(peer.clone());
        }
        request.extensions_mut().insert(ticket.proof.clone());
        request.extensions_mut().insert(ticket.route.routing_epoch);
    }
    async fn commit(&self, ticket: Ticket) -> bool {
        let mut refs = Vec::new();
        if let Some(proof) = ticket.proof.0.get() {
            if proof.stamp != ticket.stamp || proof.route != ticket.route.routing_epoch {
                return false;
            }
            for key in &proof.refs {
                let Some(entity) = self.resolve(&ticket.stamp, key) else {
                    return false;
                };
                refs.push(entity);
            }
        }
        let submission = Submission {
            deadline: ticket.proof.0.get().and_then(|proof| proof.deadline),
            source: self.clone(),
            route: ticket.route,
            stamp: ticket.stamp,
            refs,
        };
        submission.commit(|| Ok(()))
            && ticket
                .peer
                .into_inner()
                .is_some_and(|peer| peer.arm(submission))
    }
}
struct Hooks {
    native: native::NativeHook<Source>,
    subsonic: subsonic::Hook<Source>,
}
impl SearchHook for Hooks {
    async fn handle(&self, search: Search, request: Request, pool: Pool) -> Response {
        if !matches!(
            search.endpoint,
            Endpoint::Song | Endpoint::Album | Endpoint::Artist
        ) {
            return self.subsonic.handle(search, request, pool).await;
        }
        let mut request = request;
        let mut search = search;
        if search.mode == Mode::Ids {
            if let Some(spec) = native::NativeSpec::parse(
                request.uri().path(),
                request.method().as_str(),
                &search.params,
            ) {
                if let Some(query) =
                    native::NativeSpec::normalize_text(spec.kind, &mut search.params)
                {
                    let Ok(uri) = format!("{}?{query}", request.uri().path()).parse() else {
                        return StatusCode::BAD_REQUEST.into_response();
                    };
                    *request.uri_mut() = uri;
                }
            }
        }
        let proof = request.extensions().get::<subsonic::CommitProof>().cloned();
        let route = request.extensions().get::<RoutingEpoch>().copied();
        let mut response = self.native.handle(search, request, pool).await;
        if matches!(response.status().as_u16(), 401 | 403) {
            return (
                response.status(),
                [("cache-control", "private, no-store")],
                "denied",
            )
                .into_response();
        }
        if let Some(native::VerifiedRefs(stamp, refs)) = response.extensions_mut().remove() {
            let (Some(proof), Some(route)) = (proof, route) else {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            };
            if proof
                .0
                .set(subsonic::CommitGuard {
                    stamp,
                    route,
                    refs,
                    deadline: None,
                })
                .is_err()
            {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
        }
        response
    }
}
struct Cold;
impl SearchHook for Cold {
    async fn handle(&self, search: Search, request: Request, pool: Pool) -> Response {
        if search.mode == Mode::Ids {
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        } else {
            pool.search(request, search.deadline).await
        }
    }
}
fn application(
    aliases: Arc<QueryExpander>,
    pool: Pool,
    config: RuntimeConfig,
    factory: Option<Arc<dyn SessionFactory>>,
    allowlist: Option<Allowlist>,
) -> Result<Router, InvalidConfig> {
    let Some(factory) = factory else {
        return http::pooled(pool, Cold, None::<http::Standalone>, allowlist);
    };
    aliases.start_polling();
    let source = Source {
        factory,
        aliases: aliases.clone(),
    };
    let native = native::NativeHook::new(
        Arc::new(source.clone()),
        &config.http,
        config.libraries.iter().copied().collect(),
        vec![Kind::Song, Kind::Album, Kind::Artist],
        config.atomic_acl,
    );
    let subsonic = subsonic::Hook::new(
        source.clone(),
        aliases,
        subsonic::Config {
            libraries: (!config.libraries.is_empty()).then_some(config.libraries),
            stock_version: config.stock_version,
            require_atomic_acl: config.atomic_acl,
            wan: config.wan,
            batch: None,
        },
    );
    http::pooled(pool, Hooks { native, subsonic }, Some(source), allowlist)
}
fn trim_heap() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        unsafe extern "C" {
            fn malloc_trim(pad: usize) -> i32;
        }
        // SAFETY: glibc trims only unused pages in its own arenas. No
        // user memory or pointers cross this call.
        unsafe {
            malloc_trim(0);
        }
    }
}
fn memory(body: &mut serde_json::Value) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for (field, label) in [
        ("rss_anon_kib", "RssAnon:"),
        ("rss_file_kib", "RssFile:"),
        ("rss_shmem_kib", "RssShmem:"),
        ("rss_kib", "VmRSS:"),
    ] {
        let value = status.lines().find_map(|line| {
            line.strip_prefix(label)?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        });
        body[field] = value.into();
    }
}
fn status_response(
    status: Option<Arc<dyn SessionFactory>>,
    aliases: Arc<QueryExpander>,
    allowlist: Option<&Allowlist>,
) -> Response {
    let route = status.as_ref().map(|factory| factory.control().snapshot());
    let stamp = route.as_ref().and_then(|route| route.stamp.as_ref());
    let (mode, poll, publish, errors) = status
        .as_ref()
        .map_or(("off", "idle", "none", 0), |factory| factory.activity());
    let diagnostics = status
        .as_ref()
        .map(|factory| factory.diagnostic())
        .unwrap_or_default();
    let ready = status.is_some_and(|factory| {
        let source = Source {
            factory,
            aliases: aliases.clone(),
        };
        source.lease().is_ok()
            && route
                .as_ref()
                .is_some_and(|saved| Arc::ptr_eq(saved, &source.route()))
    });
    let stamp = stamp.filter(|_| ready);
    let snapshot = aliases.snapshot();
    let (index_status, works, alias_count) = snapshot.work_index_status();
    let mut body = serde_json::json!({
        "ready": ready,
        "work_index_status": index_status,
        "work_index_works": works,
        "work_index_aliases": alias_count,
        "source_mode": mode,
        "generation": stamp.map(|value|&value.generation),
        "logical_revision": stamp.map(|value|value.logical_revision.0),
        "seq": stamp.map(|value|value.visible_seq.0),
        "alias_version": snapshot.alias_version,
        "kb_version": stamp.map(|value|&value.kb_version),
        "last_poll": poll,
        "last_publish": publish,
        "search_counts": http::diagnostics::snapshot(),
        "last_subsonic_503_commit_reason": http::diagnostics::last_commit(false),
        "last_native_503_commit_reason": http::diagnostics::last_commit(true),
        "errors": errors
    });
    memory(&mut body);
    allowlist::status_fields(&mut body, allowlist);
    for key in [
        "recovery_stage",
        "recovery_elapsed_ms",
        "active_present",
        "view_installed",
        "poll_stage",
        "scan_mode",
        "rebuild_reason",
        "expected_visible",
        "actual_visible",
        "native_missing_by_kind",
        "visible_delta",
        "publish_phase_elapsed_ms",
        "publish_readback_docs",
        "publish_expected_docs",
        "publish_compare_checked",
        "publish_reader_acquire_ms",
        "publish_observation",
        "publish_catalog_applied",
        "publish_finish_written",
    ] {
        body[key] = diagnostics[key].clone();
    }
    for key in [
        "stage",
        "kind",
        "subcode",
        "conversion_pass",
        "pass",
        "entity",
        "offset",
        "status",
        "total",
    ] {
        let field = format!("last_error_{key}");
        body[&field] = diagnostics[&field].clone();
    }
    (
        [
            ("content-type", "application/json"),
            ("cache-control", "no-store"),
        ],
        body.to_string(),
    )
        .into_response()
}
fn local_status(request: &Request) -> bool {
    !(request.method() != Method::GET
        || request.headers().keys().any(|key| {
            matches!(key.as_str(), "forwarded" | "x-real-ip")
                || key.as_str().starts_with("x-forwarded-")
        })
        || !request
            .extensions()
            .get::<ConnectInfo<Peer>>()
            .is_some_and(|peer| peer.0.address.ip().is_loopback()))
}
type Startup = Arc<std::sync::RwLock<(&'static str, bool)>>;
// Keep ordinary requests queued until the real application (including all
// authorization layers) exists. Only the loopback status route can run early.
fn startup_router(
    progress: Startup,
    waiting: tokio::sync::watch::Receiver<Option<Router>>,
    allowlist: Option<Allowlist>,
) -> Router {
    use hyper::service::Service;
    use hyper_util::service::TowerToHyperService;
    let start = std::time::Instant::now();
    Router::new().fallback(move |request: Request| {
        let mut router = waiting.clone();
        let progress = progress.clone();
        let allowlist = allowlist.clone();
        async move {
            let path = http::classify::path(request.uri().path());
            if router.borrow().is_none() && path.trim_end_matches('/') == "/statusz" {
                if !local_status(&request) {
                    return StatusCode::NOT_FOUND.into_response();
                }
                let (stage, active) = *progress.read().unwrap();
                let mut body = serde_json::json!({
                    "work_index_status": "loading", "work_index_works": 0, "work_index_aliases": 0,
                    "ready": false, "generation": null, "kb_version": null,
                    "logical_revision": null, "seq": null, "last_publish": "none",
                    "last_poll": "idle", "errors": 0, "recovery_stage": stage,
                    "active_present": active, "view_installed": active && stage=="aliases",
                    "recovery_elapsed_ms": start.elapsed().as_millis() as u64,
                    "poll_stage": "idle", "scan_mode": "none", "rebuild_reason": "none"
                });
                memory(&mut body);
                allowlist::status_fields(&mut body, allowlist.as_ref());
                return (
                    [
                        ("content-type", "application/json"),
                        ("cache-control", "no-store"),
                    ],
                    body.to_string(),
                )
                    .into_response();
            }
            let app = match router.wait_for(Option::is_some).await {
                Ok(app) => app.clone().unwrap(),
                Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
            };
            TowerToHyperService::new(app).call(request).await.unwrap()
        }
    })
}
pub async fn serve(
    listener: TcpListener,
    config: RuntimeConfig,
    factory: Option<Arc<dyn SessionFactory>>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let mut config = config;
    let allowlist = Allowlist::new(&config.http, config.log_level != LogLevel::Off);
    let (stop, signal) = tokio::sync::watch::channel(search_runtime::sync::Cancellation::default());
    let shutdown_timeout = config.http.shutdown_timeout;
    let shutdown = async move {
        shutdown.await;
        stop.send_modify(|signal| signal.cancel());
    };
    let progress: Startup = Arc::new(std::sync::RwLock::new(("open", false)));
    let (activate, waiting) = tokio::sync::watch::channel(None);
    let server = transport::serve(
        listener,
        startup_router(progress.clone(), waiting, allowlist.clone()),
        shutdown,
        shutdown_timeout,
    );
    tokio::pin!(server);
    let mut startup = tokio::task::spawn_blocking(move || {
        let pool = Pool::new(config.http.clone()).map_err(|_| io::ErrorKind::InvalidInput)?;
        let (factory, background) = if factory.is_none() && config.state.is_some() {
            let (disk, worker) = disk::start(&mut config, pool.clone(), signal, progress)?;
            (Some(disk), Some(worker))
        } else {
            (factory, None)
        };
        Ok::<_, io::Error>((config, pool, factory, background))
    });
    let (mut config, pool, factory, background) = tokio::select! {
        biased;
        _ = &mut server => {
            let _ = tokio::time::timeout(shutdown_timeout, &mut startup).await;
            return Ok(());
        }
        result = &mut startup => result.map_err(io::Error::other)??,
    };
    let monitor = factory.as_ref().map(Arc::downgrade);
    let status = factory.clone();
    let settings = std::mem::take(&mut config.aliases);
    let loading = tokio::task::spawn_blocking(move || {
        let index = Arc::new(QueryExpander::new(settings));
        trim_heap();
        index
    });
    let aliases = tokio::select! {
        biased;
        _ = &mut server => {
            return drain(background, tokio::time::Instant::now() + shutdown_timeout).await;
        }
        result = loading => result.map_err(io::Error::other)?,
    };
    let search_log = crate::search_log::SearchLog::start(config.search_log.take());
    let app = application(aliases.clone(), pool, config, factory, allowlist.clone())
        .map_err(|_| io::ErrorKind::InvalidInput)?
        .layer(middleware::from_fn(subsonic::legacy_query))
        .layer(middleware::from_fn(
            move |request: Request, next: middleware::Next| {
                let status = status.clone();
                let aliases = aliases.clone();
                let allowlist = allowlist.clone();
                async move {
                    let path = http::classify::path(request.uri().path());
                    let endpoint = path.trim_end_matches('/');
                    if endpoint == "/readyz" {
                        let gate = status.as_ref().and_then(|factory| factory.ready_gate());
                        let _read = match gate {
                            Some(gate) => Some(gate.read_owned().await),
                            None => None,
                        };
                        return next.run(request).await;
                    }
                    if !matches!(endpoint, "/metrics" | "/statusz") {
                        return next.run(request).await;
                    }
                    if !local_status(&request) {
                        return StatusCode::NOT_FOUND.into_response();
                    }
                    if endpoint == "/statusz" {
                        return status_response(status, aliases, allowlist.as_ref());
                    }
                    let epoch = status.map_or(0, |authority| {
                        authority.control().snapshot().routing_epoch.0
                    });
                    format!("navidrome_search_routing_epoch {epoch}\n").into_response()
                }
            },
        ));
    let mut workers = tokio::task::JoinSet::new();
    if let Some(monitor) = monitor {
        workers.spawn(async move {
            while let Some(authority) = monitor.upgrade() {
                if tokio::task::spawn_blocking(move || {
                    authority.control().refresh(|route| authority.probe(route))
                })
                .await
                .is_err()
                {
                    break;
                }
                tokio::time::sleep(REFRESH).await;
            }
        });
    }
    activate.send_replace(Some(search_log.layer(app)));
    let deadline = server.await;
    workers.abort_all();
    let _ = tokio::time::timeout_at(deadline, search_log.shutdown()).await;
    drain(background, deadline).await
}

async fn drain(
    background: Option<tokio::task::JoinHandle<()>>,
    deadline: tokio::time::Instant,
) -> io::Result<()> {
    if let Some(mut task) = background {
        match tokio::time::timeout_at(deadline, &mut task).await {
            Ok(result) => result.map_err(|_| io::ErrorKind::Other)?,
            Err(_) => task.abort(),
        }
    }
    Ok(())
}
