//! Subsonic IDs hook. Install with http::managed_router and the same publication
//! control as Runtime. Apply legacy_query as an outer middleware for old clients.
use crate::http::diagnostics::Event as Metric;
use crate::http::diagnostics::{CommitReason, CommitTrace};
pub(crate) mod codec;
mod recall;
#[cfg(test)]
mod tests;
mod upstream;
mod verify;
use crate::{
    config::Mode,
    http::{Endpoint, Pool, Search, SearchHook},
};
use axum::{
    body::{to_bytes, Body},
    extract::Request,
    http::{Method, StatusCode},
    response::{IntoResponse, Response},
};
use codec::*;
use recall::*;
use search_runtime::{
    knowledge::aliases::{safe, QueryExpander},
    *,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
use upstream::*;
use verify::*;
use Kind::*;
const LIMIT: usize = 4 << 20;
const STOCK_WINDOW: usize = 64;
const WIDE_WINDOW: usize = 128;
const WAN_READS: usize = 12;
pub(crate) const AUTH: [&str; 9] = ["u", "t", "s", "p", "c", "v", "f", "format", "player"];
const GROUPS: [Kind; 3] = [Artist, Album, Song];
pub(crate) fn caller_libraries(body: &[u8]) -> Option<Vec<i32>> {
    let root = decode(body)?;
    if root.get("status")?.string()? != "ok" || root.contains_key("error") {
        return None;
    }
    Some(
        directories(&root, &[], true)
            .ok()?
            .allowed
            .into_iter()
            .collect(),
    )
}
pub(crate) fn album_library(row: &Obj, library: &str) -> Option<bool> {
    check_libraries(row, library).ok()?;
    Some(has_library_evidence(row))
}
pub(crate) fn caller_has_single_library(body: &[u8], library: &str) -> Option<()> {
    let root = decode(body)?;
    if root.get("status")?.string()? != "ok" || root.contains_key("error") {
        return None;
    }
    check_libraries(&root, library).ok()?;
    let scope = directories(&root, &[], true).ok()?;
    (scope.allowed.len() == 1 && scope.allowed.first()?.to_string() == library).then_some(())
}
fn name(k: Kind) -> &'static str {
    match k {
        Artist => "artist",
        Album => "album",
        Song => "song",
    }
}
fn clean(s: &str) -> bool {
    (s.is_empty() || safe(s)) && !s.contains(['\u{fffe}', '\u{ffff}'])
}
type Libraries = BTreeSet<i32>;
pub struct Config {
    pub libraries: Option<Libraries>,
    pub stock_version: Option<String>,
    pub require_atomic_acl: bool,
    pub wan: bool,
    pub batch: Option<Arc<dyn PrivateBatch>>,
}
/// Implement with a local InProcessSession factory and the publication controller.
/// current must bind the upstream, routing epoch and approval snapshot. guard
/// holds the publication fence until encoding ends. The managed HTTP Control
/// rechecks the same request lease immediately before sending headers.
pub trait Runtime: Send + Sync + 'static {
    type Session: SearchSession + Send + Sync;
    type Guard;
    fn current(&self) -> (ReadStamp, RoutingEpoch);
    fn catalog_libraries(&self) -> Option<BTreeSet<i32>> {
        None
    }
    fn acquire(&self, budget: &Budget) -> Result<Self::Session, SearchError>;
    /// Verify this exact upstream instance against the pinned reader's binding.
    fn instance(
        &self,
        stamp: &ReadStamp,
        library: &str,
        key: &EntityRef,
        upstream_id: Option<&str>,
    ) -> bool;
    fn guard(
        &self,
        stamp: &ReadStamp,
        route: RoutingEpoch,
        refs: &[EntityRef],
    ) -> Option<Self::Guard>;
    fn guard_checked(
        &self,
        stamp: &ReadStamp,
        route: RoutingEpoch,
        refs: &[EntityRef],
    ) -> Result<Self::Guard, SearchError> {
        self.guard(stamp, route, refs).ok_or(SearchError::Stale)
    }
    /// Return only unique, instance-bound approvals for this exact ReadStamp.
    fn approval(&self, stamp: &ReadStamp, library: &str, key: &EntityRef) -> Option<Approval>;
}
/// Insert a clone in Control::bind and consume the proof from the same lease
/// in Control::commit. A routing-only check cannot detect a deleted relation.
#[derive(Clone, Default)]
pub struct CommitProof(pub Arc<std::sync::OnceLock<CommitGuard>>);
pub struct CommitGuard {
    pub deadline: Option<Instant>,
    pub stamp: ReadStamp,
    pub route: RoutingEpoch,
    pub refs: Vec<EntityRef>,
}
pub struct Hook<R> {
    runtime: R,
    expander: Arc<QueryExpander>,
    config: Config,
    searches: Semaphore,
    reads: Arc<Semaphore>,
    batch_slot: Semaphore,
}
impl<R: Runtime> Hook<R> {
    pub fn new(runtime: R, expander: impl Into<Arc<QueryExpander>>, config: Config) -> Self {
        Self {
            runtime,
            expander: expander.into(),
            config,
            searches: Semaphore::new(4),
            reads: Arc::new(Semaphore::new(WAN_READS)),
            batch_slot: Semaphore::new(1),
        }
    }
}
pub use upstream::{BatchPeer, PrivateBatch};
pub use verify::Approval;
enum Stop {
    Rejected(Box<Response>),
    Unavailable,
    RecallDeadline,
    Incomplete,
    Unsafe,
    Verify(Metric),
    Decode,
    Stale,
    Cancelled,
}
use Stop::*;
type Flow<T> = Result<T, Stop>;
fn require(ok: bool) -> Flow<()> {
    ok.then_some(()).ok_or(Unsafe)
}
fn reject<T>(r: Response) -> Flow<T> {
    Err(Rejected(Box::new(r)))
}
struct Page {
    kind: Kind,
    offset: usize,
    count: usize,
}
impl Page {
    fn end(&self) -> usize {
        self.offset.saturating_add(self.count)
    }
}
struct Spec {
    op: Endpoint,
    json: bool,
    query: String,
    pages: Vec<Page>,
    requested: Vec<i32>,
    supported: bool,
}
impl Spec {
    fn legacy(&self) -> bool {
        self.op == Endpoint::Search
    }
    fn parse(s: &Search) -> Option<Self> {
        let legacy = s.endpoint == Endpoint::Search;
        let values: BTreeMap<_, _> = s
            .params
            .iter()
            .chain(&s.form)
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let get = |k: &str| values.get(k).copied().unwrap_or("");
        let mut pages = vec![];
        for kind in GROUPS {
            if legacy && kind != Song {
                continue;
            }
            let number = |suffix: &str, default| {
                let key = if legacy {
                    suffix.to_lowercase()
                } else {
                    format!("{}{suffix}", name(kind))
                };
                values
                    .get(key.as_str())
                    .map_or(Some(default), |v| v.trim().parse::<usize>().ok())
            };
            pages.push(Page {
                kind,
                offset: number("Offset", 0)?,
                count: number("Count", 20)?,
            })
        }
        let query = if legacy && s.term.is_empty() {
            get("any").to_string()
        } else {
            s.term.clone()
        };
        Some(Self {
            op: s.endpoint,
            json: get("f").eq_ignore_ascii_case("json"),
            query,
            pages,
            requested: s.libraries.clone(),
            supported: !values.contains_key("newerThan")
                && ["artist", "album", "title"]
                    .iter()
                    .all(|k| get(k).is_empty())
                && (legacy || get("any").is_empty()),
        })
    }
}
/// Normalize only the legacy GET exception before validating query/any.
/// Keep the byte and pair limits on the original URI.
pub async fn legacy_query(mut r: Request, next: axum::middleware::Next) -> Response {
    if r.method() == Method::GET && matches!(r.uri().path(), "/rest/search" | "/rest/search.view") {
        let raw = r.uri().query().unwrap_or("");
        let parts: Vec<_> = raw.split('&').filter(|x| !x.is_empty()).take(129).collect();
        if parts.len() <= 128 && r.uri().path().len() + raw.len() <= 8192 {
            let pairs: Vec<_> = parts
                .iter()
                .map(|p| p.split_once('=').unwrap_or((p, "")))
                .map(|(k, v)| (unquote(k), unquote(v)))
                .collect();
            let find = |key: &str| {
                pairs
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| p.0.as_deref() == Some(key))
                    .map(|(i, p)| (i, p.1.as_deref()))
                    .collect::<Vec<_>>()
            };
            if let ([(i, Some(q))], [(_, Some(a))]) =
                (find("query").as_slice(), find("any").as_slice())
            {
                if q == a
                    && !q.is_empty()
                    && !pairs.iter().any(|(k, v)| {
                        matches!(k.as_deref(), Some("callback" | "jsonp"))
                            || k.as_deref() == Some("f")
                                && v.as_deref().is_none_or(|x| {
                                    !matches!(x.to_ascii_lowercase().as_str(), "xml" | "json")
                                })
                    })
                {
                    let mut rest = parts;
                    rest.remove(*i);
                    if let Ok(uri) = format!("{}?{}", r.uri().path(), rest.join("&")).parse() {
                        *r.uri_mut() = uri
                    }
                }
            }
        }
    }
    next.run(r).await
}
fn unquote(s: &str) -> Option<String> {
    let mut bytes = s.as_bytes();
    let mut out = vec![];
    while let Some((&c, rest)) = bytes.split_first() {
        bytes = rest;
        if c == b'%' && rest.len() >= 2 {
            if let (Some(a), Some(b)) = (
                (rest[0] as char).to_digit(16),
                (rest[1] as char).to_digit(16),
            ) {
                out.push((16 * a + b) as u8);
                bytes = &rest[2..];
                continue;
            }
        }
        out.push(if c == b'+' { b' ' } else { c })
    }
    String::from_utf8(out).ok()
}
impl<R: Runtime> SearchHook for Hook<R> {
    fn ready(&self) -> bool {
        !self.runtime.current().0.generation.is_empty()
    }
    async fn handle(&self, s: Search, r: Request, pool: Pool) -> Response {
        if s.mode != Mode::Ids
            || !matches!(
                s.endpoint,
                Endpoint::Search | Endpoint::Search2 | Endpoint::Search3
            )
        {
            return pool.search(r, s.deadline).await;
        }
        let Some(spec) = Spec::parse(&s) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let observed = r
            .extensions()
            .get::<crate::search_log::Observed>()
            .is_some();
        let caller = Arc::new(Caller::new(&s, r.headers(), pool));
        let mut stage = Metric::subsonic_503_auth;
        let result = self
            .execute(
                &mut stage,
                &spec,
                &caller,
                r.extensions()
                    .get::<Arc<crate::album_merge::AlbumIndex>>()
                    .map(Arc::as_ref),
                r.extensions()
                    .get::<CommitProof>()
                    .cloned()
                    .unwrap_or_default(),
            )
            .await;
        match result {
            Ok(mut w) => {
                if observed {
                    w.extensions_mut().insert(crate::search_log::Enhanced);
                }
                Metric::subsonic_enhanced.record();
                w
            }
            Err(Rejected(w)) => {
                if w.status() == StatusCode::SERVICE_UNAVAILABLE {
                    stage.record();
                }
                *w
            }
            Err(Unavailable | RecallDeadline) if spec.legacy() => {
                failure(spec.json, &meta_default(), 200, 0, "Search unavailable")
            }
            Err(Unavailable | RecallDeadline) => {
                Metric::subsonic_fallback.record();
                match stage {
                    Metric::subsonic_503_recall => Metric::subsonic_fallback_recall.record(),
                    Metric::subsonic_503_rank => Metric::subsonic_fallback_rank.record(),
                    Metric::subsonic_503_hydrate => Metric::subsonic_fallback_hydrate.record(),
                    _ => (), // Admission failures already have a specific counter.
                }
                let response = caller.fallback(r).await;
                if response.status() == StatusCode::BAD_GATEWAY {
                    Metric::subsonic_502_fallback.record()
                }
                response
            }
            Err(Incomplete) => {
                Metric::subsonic_incomplete.record();
                failure(
                    spec.json,
                    &meta_default(),
                    200,
                    0,
                    "Verification window incomplete",
                )
            }
            Err(Cancelled) => StatusCode::from_u16(499).unwrap().into_response(),
            Err(Stale) => {
                stage.record();
                StatusCode::SERVICE_UNAVAILABLE.into_response()
            }
            Err(e @ (Unsafe | Verify(_))) => {
                match e {
                    Verify(reason) => reason,
                    _ => Metric::subsonic_502_verify_shape,
                }
                .record();
                Metric::subsonic_502_verify.record();
                StatusCode::BAD_GATEWAY.into_response()
            }
            Err(Decode) => {
                Metric::subsonic_502_decode.record();
                StatusCode::BAD_GATEWAY.into_response()
            }
        }
    }
}
fn stock_matches(pin: &str, reported: &str) -> bool {
    if pin == reported {
        return !pin.trim().is_empty();
    }
    let Some(hash) = reported
        .strip_prefix(pin)
        .and_then(|s| s.strip_prefix(" ("))
        .and_then(|s| s.strip_suffix(')'))
    else {
        return false;
    };
    pin.split('.').count() == 3
        && pin
            .split('.')
            .all(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        && (7..=64).contains(&hash.len())
        && hash.bytes().all(|b| b.is_ascii_hexdigit())
}
impl<R: Runtime> Hook<R> {
    async fn execute(
        &self,
        stage: &mut Metric,
        s: &Spec,
        c: &Arc<Caller>,
        albums: Option<&crate::album_merge::AlbumIndex>,
        proof: CommitProof,
    ) -> Flow<Response> {
        let _slot = self.searches.acquire().await.map_err(|_| Cancelled)?;
        let auth_start = Instant::now();
        let scope = Arc::new(c.authorize(&s.requested).await?);
        let rtt = auth_start.elapsed();
        let meta = &scope.meta;
        if scope.target.is_empty() {
            *stage = Metric::subsonic_503_commit;
            let trace = CommitTrace::subsonic();
            let deadline = (Instant::now() + Budget::HARD).min(c.deadline.into_std());
            let (stamp, route) = self.runtime.current();
            let _guard = trace
                .engine(
                    self.runtime.guard_checked(&stamp, route, &[]),
                    CommitReason::RuntimeGuard,
                )
                .map_err(|_| Stale)?;
            let response = render(s, meta, vec![])?;
            if Instant::now() >= deadline {
                trace.fail(CommitReason::EncodeDeadline);
                return Err(Stale);
            }
            proof
                .0
                .set(CommitGuard {
                    deadline: Some(deadline),
                    stamp,
                    route,
                    refs: vec![],
                })
                .map_err(|_| {
                    trace.fail(CommitReason::ProofInsert);
                    Stale
                })?;
            return Ok(response);
        }
        if s.pages.iter().any(|p| p.end() > 5000) {
            return reject(failure(
                s.json,
                meta,
                200,
                0,
                "Verification window incomplete",
            ));
        }
        let batch = self.config.batch.as_ref();
        let blocked = if !s.supported || s.pages.iter().all(|p| p.count == 0) {
            Some(Metric::subsonic_unsupported)
        } else if self
            .config
            .libraries
            .as_ref()
            .is_some_and(|set| !scope.target.is_subset(set))
            || batch.is_none() && scope.allowed != scope.target
        {
            Some(Metric::subsonic_scope)
        } else if batch.is_some() {
            None
        } else if self.config.require_atomic_acl {
            Some(Metric::subsonic_atomic_acl)
        } else if let Some(pin) = self
            .config
            .stock_version
            .as_deref()
            .filter(|v| !v.trim().is_empty())
        {
            (!meta
                .get("serverVersion")
                .and_then(V::string)
                .is_some_and(|v| stock_matches(pin, v)))
            .then_some(Metric::subsonic_stock_mismatch)
        } else {
            Some(Metric::subsonic_stock_unset)
        };
        if let Some(reason) = blocked {
            reason.record();
            return Err(Unavailable);
        }
        if !s.legacy()
            && s.pages
                .iter()
                .all(|p| p.count == 0 || p.offset >= WIDE_WINDOW)
        {
            Metric::subsonic_fallback_window.record();
            return Err(Unavailable);
        }
        let wide = batch.is_none()
            && self.config.wan
            && !s.legacy()
            && c.deadline
                .saturating_duration_since(tokio::time::Instant::now())
                > Duration::from_millis(800);
        *stage = Metric::subsonic_503_recall;
        let catalog =
            self.recall_window(s, &scope, wide, c.deadline.into_std(), albums.is_some())?;
        let cap = if s.legacy() {
            if batch.is_some() || catalog.work_songs() {
                64
            } else {
                24
            }
        } else if wide {
            // The first authorization includes a cold connection. Measure the
            // mandatory pre-read recheck too before sizing the spare window.
            *stage = Metric::subsonic_503_hydrate;
            let start = Instant::now();
            c.recheck(&scope).await?;
            let rtt = rtt.min(start.elapsed());
            *stage = Metric::subsonic_503_recall;
            // Two remaining scope checks and two round trips per twelve reads.
            let remaining = c
                .deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .saturating_sub(Budget::HARD);
            let rounds = remaining.as_millis() / rtt.as_millis().max(1);
            let estimate = ((rounds.saturating_sub(2) / 2) * WAN_READS as u128)
                .min(WIDE_WINDOW as u128) as usize;
            // RTT can trim spares but cannot rule out the requested page.
            let required = s
                .pages
                .iter()
                .filter(|page| page.count > 0 && page.offset < WIDE_WINDOW)
                .map(|page| page.end().min(WIDE_WINDOW))
                .sum::<usize>();
            estimate.max(required.min(WIDE_WINDOW))
        } else if batch.is_some() || catalog.work_songs() {
            WIDE_WINDOW
        } else {
            STOCK_WINDOW
        };
        let plan = catalog
            .plan_albums(s, cap, albums)
            .inspect_err(|_| Metric::subsonic_fallback_window.record())?;
        *stage = Metric::subsonic_503_hydrate;
        if !wide {
            c.recheck(&scope).await?;
        }
        let objects = if let Some(b) = batch {
            let _permit = self.batch_slot.acquire().await.map_err(|_| Cancelled)?;
            c.batch(&**b, &catalog.stamp, s, &scope, &plan).await?
        } else {
            c.stock(scope.clone(), self.reads.clone(), &plan, wide)
                .await?
        };
        c.recheck(&scope).await?;
        let mut refs = vec![];
        let discovered = self.runtime.catalog_libraries();
        let infer = scope.allowed.len() == 1
            && scope.allowed == scope.target
            && self.config.libraries.as_ref().or(discovered.as_ref()) == Some(&scope.allowed)
            && discovered.as_ref().is_none_or(|set| set == &scope.allowed);
        let mut verified = vec![];
        for (candidate, obj) in plan.items.iter().zip(objects) {
            if let Some(row) = obj {
                c.check_row(candidate.hit.key.kind, &row)?;
                let row = verify(
                    &self.runtime,
                    &catalog.stamp,
                    s,
                    candidate,
                    row,
                    infer,
                    &mut refs,
                )?;
                row.check_caller(c)?;
                // Native omits alias candidates whose relationship the caller
                // cannot prove. They must never count towards a required page.
                if row.unproven_extension {
                    Metric::subsonic_extension_unproven.record();
                } else {
                    verified.push(row);
                }
            }
        }
        let mut seen = HashSet::new();
        refs.retain(|key| seen.insert((key.kind, key.id.clone())));
        plan.complete(&verified)?;
        *stage = Metric::subsonic_503_rank;
        let mut ranked = catalog.rank(verified).map_err(|e| match e {
            Unsafe => Verify(Metric::subsonic_502_verify_rank),
            other => other,
        })?;
        plan.complete(&ranked)?;
        if let Some(index) = albums {
            let mut folded = HashSet::new();
            for row in ranked.iter_mut().filter(|row| row.kind == Album) {
                if let Some(group) = index.project(&mut row.row, s.json) {
                    row.check_caller(c)?;
                    if folded.insert(&group.representative_id) {
                        group.add_refs(&mut refs);
                    }
                }
            }
            let mut unique = HashSet::new();
            refs.retain(|r| unique.insert((r.kind, r.id.clone())));
        }
        *stage = Metric::subsonic_503_hydrate;
        // Local-only empty searches retain the primary deadline. WAN scope
        // checks run under the request deadline, outside the commit stage.
        c.recheck(&scope).await?;
        *stage = Metric::subsonic_503_commit;
        let trace = CommitTrace::subsonic();
        if !self.config.wan && plan.items.is_empty() {
            trace.observe(catalog.check_primary(), CommitReason::PrimaryDeadline)?;
        }
        let commit = catalog.commit_budget();
        trace
            .engine(commit.check(Instant::now()), CommitReason::CommitBudget)
            .map_err(|_| Stale)?;
        let _guard = trace
            .engine(
                self.runtime
                    .guard_checked(&catalog.stamp, catalog.route, &refs),
                CommitReason::RuntimeGuard,
            )
            .map_err(|_| Stale)?;
        catalog.check_commit(&refs, &commit, trace)?;
        let response = render(s, meta, ranked)?;
        let reason = if !self.expander.is_current(&catalog.aliases) {
            Some(CommitReason::AliasChanged)
        } else if self.runtime.current() != (catalog.stamp.clone(), catalog.route) {
            Some(CommitReason::RouteStampChanged)
        } else if tokio::time::Instant::now() >= c.deadline {
            Some(CommitReason::RequestDeadline)
        } else if commit.check(Instant::now()).is_err() {
            Some(CommitReason::EncodeDeadline)
        } else {
            None
        };
        if let Some(reason) = reason {
            trace.fail(reason);
            return Err(Stale);
        }
        catalog.check_commit(&refs, &commit, trace)?;
        proof
            .0
            .set(CommitGuard {
                deadline: Some(commit.hard_deadline()),
                stamp: catalog.stamp.clone(),
                route: catalog.route,
                refs,
            })
            .map_err(|_| {
                trace.fail(CommitReason::ProofInsert);
                Stale
            })?;
        Ok(response)
    }
}
