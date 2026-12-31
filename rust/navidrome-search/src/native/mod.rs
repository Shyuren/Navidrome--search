use crate::http::diagnostics::Event;
use crate::http::diagnostics::{CommitReason, CommitTrace};
mod json;
pub(crate) mod physical;
mod recall;
mod spec;
#[cfg(test)]
mod tests;
mod transport;
mod verify;
use crate::{
    config::{Config, Mode},
    http::{Endpoint, Pool, Search, SearchHook},
};
use axum::{
    extract::Request,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use search_runtime::{
    knowledge::aliases::AliasSnapshot, Budget, EntityRef, Kind, ReadStamp, SearchError,
    SearchSession, VerifiedHits,
};
pub(crate) use spec::query;
pub use spec::NativeSpec;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
pub(crate) use transport::{filter_headers, secrets};
use transport::{render, Caller};
pub use verify::Approval;
pub(crate) use verify::{echo, metadata, number_echo, PublicScope};
use verify::{entities, Verified};

const WINDOW: usize = 128;
const RECALL_LIMIT: usize = WINDOW + 1;

impl crate::http::NativeScope {
    async fn resolve(self, caller: &Caller<'_>) -> Result<Vec<i32>, Stop> {
        match self {
            Self::Verified(ids) => Ok(ids),
            Self::Upstream => {
                let (_, body) = caller
                    .get("/rest/getMusicFolders.view?f=json&v=1.16.1&c=navidrome-search")
                    .await
                    .map_err(|e| match e {
                        Stop::Denied(_) => e,
                        _ => Stop::Unavailable,
                    })?;
                crate::subsonic::caller_libraries(&body).ok_or(Stop::Unavailable)
            }
        }
    }
}
pub trait Backend: Send + Sync + 'static {
    type Session: SearchSession + Send + Sync + 'static;
    type CommitGuard<'guard>: Send + 'static
    where
        Self: 'guard;
    fn allows_media_instance_proof(&self, _explicit: bool) -> bool {
        true
    }
    fn libraries(&self) -> Option<Vec<i32>> {
        None
    }
    fn instance(
        &self,
        _stamp: &ReadStamp,
        _library: &str,
        _key: &EntityRef,
        _id: Option<&str>,
    ) -> bool {
        false
    }
    fn ready(&self) -> bool;
    fn acquire(&self, budget: &Budget) -> Result<Self::Session, SearchError>;
    fn aliases(&self) -> Arc<AliasSnapshot>;
    fn approvals(&self, stamp: &ReadStamp) -> Result<Arc<[Approval]>, SearchError>;
    fn check_submission(
        &self,
        session: &Self::Session,
        refs: &[EntityRef],
        commit: &Budget,
    ) -> Result<(), SearchError> {
        commit.check(Instant::now())?;
        session.check(refs)
    }
    fn commit_guard(
        &self,
        stamp: &ReadStamp,
        refs: &[EntityRef],
        records: &[Approval],
    ) -> Result<Self::CommitGuard<'_>, SearchError>;
}
pub struct NativeHook<Source> {
    source: Arc<Source>,
    libraries: Vec<i32>,
    enabled: Vec<Kind>,
    base: usize,
    timeout: Duration,
    workers: Arc<Semaphore>,
    optional: Arc<Semaphore>,
    slots: Semaphore,
}
enum Stop {
    Failed(Event),
    Fallback,
    Denied(Box<Response>),
    Unavailable,
    Cancelled,
}
impl From<SearchError> for Stop {
    fn from(error: SearchError) -> Self {
        match error {
            SearchError::Cancelled => Self::Cancelled,
            SearchError::Stale => Self::Unavailable,
            _ => Self::Fallback,
        }
    }
}
impl<Source: Backend> NativeHook<Source> {
    pub fn new(
        source: Arc<Source>,
        config: &Config,
        libraries: Vec<i32>,
        enabled: Vec<Kind>,
        atomic_acl: bool,
    ) -> Self {
        // Load shared normalization and series tables before the first timed
        // request. Cold initialization can exceed the entire optional window.
        static WARM: std::sync::Once = std::sync::Once::new();
        WARM.call_once(|| {
            AliasSnapshot::default().plan("gundam", &[Kind::Song]);
        });
        Self {
            source,
            libraries,
            enabled: if atomic_acl { vec![] } else { enabled },
            base: config.upstream.to_string().trim_end_matches('/').len(),
            timeout: config.enhancement_timeout.min(Duration::from_secs(2)),
            workers: Arc::new(Semaphore::new(4)),
            optional: Arc::new(Semaphore::new(1)),
            slots: Semaphore::new(4),
        }
    }
    async fn work<Output: Send + 'static>(
        &self,
        job: impl FnOnce() -> Result<Output, Stop> + Send + 'static,
    ) -> Result<Output, Stop> {
        let slot = self
            .workers
            .clone()
            .try_acquire_owned()
            .map_err(|_| Stop::Unavailable)?;
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            job()
        })
        .await
        .map_err(|_| Stop::Unavailable)?
    }
    async fn hydrate(
        &self,
        caller: &Caller<'_>,
        batches: &[spec::Batch],
        reread: bool,
    ) -> Result<(axum::http::HeaderMap, Vec<json::Object>), Stop> {
        let mut headers = axum::http::HeaderMap::new();
        let mut rows = Vec::new();
        let mut remaining = transport::LIMIT;
        for batch in batches {
            let unreadable = if reread {
                Stop::Unavailable
            } else {
                Stop::Fallback
            };
            let (response, data) = caller.read(&batch.uri, unreadable).await?;
            remaining = remaining.checked_sub(data.len()).ok_or(Stop::Unavailable)?;
            headers = response;
            let selected = batch.selected.clone();
            rows.extend(
                self.work(move || entities(&data, &selected).ok_or(Stop::Unavailable))
                    .await?,
            );
        }
        Ok((headers, rows))
    }
    async fn enhance(
        &self,
        spec: &NativeSpec,
        caller: Caller<'_>,
        scope: crate::http::NativeScope,
        albums: Option<&crate::album_merge::AlbumIndex>,
        committing: &mut bool,
        stage: &mut Event,
    ) -> Result<Response, Stop> {
        if spec.start >= WINDOW || !self.source.ready() {
            return Err(Stop::Fallback);
        }
        let _slot = self.slots.try_acquire().map_err(|_| Stop::Fallback)?;
        let discovered = self.source.libraries();
        let allowed = discovered.as_deref().unwrap_or(&self.libraries);
        let mut libraries = spec.libraries(allowed).ok_or(Stop::Fallback)?;
        libraries.sort();
        libraries.dedup();
        let infer = allowed.len() == 1
            && self.libraries == allowed
            && libraries == [allowed[0].to_string()];
        let control = recall::Cancel(Budget::default().stage(caller.end.into_std(), Budget::HARD));
        let budget = &control.0;
        let recall::Recall {
            session,
            stamp,
            hits,
            recordings,
            mut truncated,
            aliases,
        } = self
            .recall(spec, libraries, budget, caller.end.into_std())
            .await?;
        let records = self
            .source
            .approvals(&stamp)
            .map_err(|_| Stop::Unavailable)?;
        let (headers, mut rows, mut refs) = if hits.is_empty() {
            if truncated || spec.library.is_some() || self.base + "/api/keepalive/".len() > 4096 {
                return Err(Stop::Fallback);
            }
            let (headers, _) = caller.get("/api/keepalive/").await?;
            (headers, vec![], vec![])
        } else {
            let recalled = hits.len().min(WINDOW);
            truncated |= hits.len() > WINDOW;
            let batches = spec
                .batches(
                    self.base,
                    hits.iter()
                        .take(WINDOW)
                        .map(|candidate| candidate.hit.key.id.as_str()),
                )
                .ok_or(Stop::Fallback)?;
            *stage = Event::native_503_decode;
            let (_, initial) = self.hydrate(&caller, &batches, false).await?;
            let inferred = if infer && initial.iter().any(verify::missing_library) {
                // A successful same-pool Native ID read proves caller access. Only
                // an artist may omit its library in the managed catalog.
                if spec.kind == Kind::Artist && matches!(scope, crate::http::NativeScope::Upstream)
                {
                    if !["authorization", "x-nd-authorization", "cookie"]
                        .iter()
                        .any(|k| {
                            caller
                                .headers
                                .get(*k)
                                .is_some_and(|v| !v.as_bytes().trim_ascii().is_empty())
                        })
                    {
                        Event::native_503_library_scope.record();
                        return Err(Stop::Failed(Event::native_503_library));
                    }
                    Some(allowed[0].to_string())
                } else if spec.kind != Kind::Artist
                    && !self.source.allows_media_instance_proof(
                        initial
                            .iter()
                            .filter(|r| verify::missing_library(r))
                            .all(|r| r.contains_key("instance") || r.contains_key("instanceId")),
                    )
                {
                    Event::native_503_library_missing.record();
                    return Err(Stop::Failed(Event::native_503_library));
                } else {
                    // Standalone hooks without a scope provider cannot authorize
                    // hydration. Discard the batch and issue a fresh text search
                    // only if the local instance binding is otherwise sound.
                    if matches!(&scope, crate::http::NativeScope::Verified(ids) if ids.is_empty()) {
                        for row in initial.iter().filter(|row| verify::missing_library(row)) {
                            let id = row
                                .get("id")
                                .and_then(json::Value::text)
                                .ok_or(Stop::Unavailable)?;
                            let hit = &hits
                                .iter()
                                .find(|c| c.hit.key.id == id)
                                .ok_or(Stop::Unavailable)?
                                .hit;
                            if hit.key.kind != Kind::Artist
                                && !self.source.instance(&stamp, &hit.library, &hit.key, None)
                            {
                                return Err(Stop::Failed(Event::native_503_library));
                            }
                        }
                        return Err(Stop::Fallback);
                    }
                    *stage = Event::native_503_library;
                    let ids = scope.resolve(&caller).await?;
                    if ids != allowed {
                        return Err(Stop::Failed(Event::native_503_library));
                    }
                    Some(ids[0].to_string())
                }
            } else {
                None
            };
            let snapshot = stamp.clone();
            let approvals = records.clone();
            let ranker = session.clone();
            let source = self.source.clone();
            let rank_control = budget.clone();
            let outer = caller.end.into_std();
            let secrets = transport::secrets(caller.headers);
            let request = spec.clone();
            let (initial, verified, ranked, upstream, refs, secrets) = self
                .work(move || {
                    let mut stage = Event::native_503_library;
                    let mut verified = Verified::new(
                        &request,
                        &snapshot,
                        &approvals,
                        inferred.as_deref(),
                        &hits,
                        &initial,
                        &*source,
                        &mut stage,
                        &secrets,
                    )
                    .ok_or(Stop::Failed(stage))?;
                    let accepted = std::mem::take(&mut verified.accepted);
                    let refs = std::mem::take(&mut verified.refs);
                    let ranked = ranker.rank(
                        VerifiedHits {
                            stamp: snapshot,
                            accepted,
                        },
                        &rank_control.stage(outer, Budget::RANK),
                    )?;
                    let ranked = verified
                        .validate_rank(ranked)
                        .ok_or(Stop::Failed(Event::native_503_rank))?;
                    let upstream = request
                        .sort
                        .as_deref()
                        .is_some_and(|sort| sort != "relevance");
                    Ok((initial, verified, ranked, upstream, refs, secrets))
                })
                .await?;
            *stage = Event::native_503_second;
            let request_kind = spec.kind;
            let (headers, final_rows) = self.hydrate(&caller, &batches, true).await?;
            let sort = spec.sort.clone().filter(|_| upstream && batches.len() > 1);
            let desc = spec
                .params
                .iter()
                .any(|(k, v)| k == "_order" && v == "DESC");
            let rows = self
                .work(move || {
                    let changed = initial != final_rows;
                    if final_rows.iter().any(|row| {
                        !PublicScope::row(request_kind).safe_reread(row, !changed, &secrets)
                    }) {
                        return Err(Stop::Unavailable);
                    }
                    if changed {
                        return Err(Stop::Fallback);
                    }
                    let mut ranked = ranked;
                    if !upstream && request_kind == Kind::Song {
                        search_runtime::WorkKbDiversityPolicy::default()
                            .interleave(&mut ranked, &recordings, |id| Some(id.as_str()))
                            .ok_or(Stop::Unavailable)?;
                    }
                    let mut rows = verified
                        .ordered(ranked, upstream)
                        .ok_or(Stop::Unavailable)?;
                    // Explicit upstream ordering is local to each ID batch.
                    if let Some(field) = sort {
                        rows.sort_by(|a, b| {
                            let order = a
                                .get(&field)
                                .and_then(json::Value::text)
                                .cmp(&b.get(&field).and_then(json::Value::text));
                            if desc {
                                order.reverse()
                            } else {
                                order
                            }
                        });
                    }
                    Ok(rows)
                })
                .await?;
            // Page one can return the entire verified recall window even when
            // recall was cut. The truncation header signals possible further hits.
            let verified_prefix = spec.start == 0 && rows.len() == recalled;
            if truncated && !verified_prefix && spec.end <= WINDOW && rows.len() < spec.end {
                return Err(Stop::Fallback);
            }
            (headers, rows, refs)
        };
        if let Some(index) = albums.filter(|_| spec.kind == Kind::Album) {
            let secrets = transport::secrets(caller.headers);
            let mut seen = std::collections::HashSet::new();
            rows.retain_mut(|row| {
                let Some(group) = row
                    .get("id")
                    .and_then(json::Value::text)
                    .and_then(|id| index.get(id))
                else {
                    return true;
                };
                if !seen.insert(&group.representative_id) {
                    return false;
                }
                group.add_refs(&mut refs);
                let mut fields = crate::subsonic::codec::Obj::new();
                group.project(&mut fields, true);
                for (k, v) in fields {
                    use crate::subsonic::codec::V;
                    row.insert(
                        k,
                        match v {
                            V::Str(s) => json::Value::Text(s),
                            V::Atom(s) => json::Value::Number(s),
                            _ => unreachable!(),
                        },
                    );
                }
                true
            });
            if rows
                .iter()
                .any(|r| r.values().any(|v| verify::echoes(v, &secrets)))
            {
                return Err(Stop::Unavailable);
            }
            let mut unique = std::collections::HashSet::new();
            refs.retain(|r| unique.insert((r.kind, r.id.clone())));
        }
        *committing = true;
        *stage = Event::native_503_commit;
        let trace = CommitTrace::native();
        let source = self.source.clone();
        let (start, end) = (spec.start, spec.end);
        let check = budget.clone();
        let commit = budget.stage(caller.end.into_std(), Budget::HARD);
        let deadline = caller.end.into_std().min(commit.hard_deadline());
        let total = rows.len();
        let proof = VerifiedRefs(stamp.clone(), refs.clone());
        let fence = move || {
            let guard = trace
                .engine(
                    source.commit_guard(&stamp, &refs, &records),
                    CommitReason::RuntimeGuard,
                )
                .map_err(|_| Stop::Unavailable)?;
            if check.is_cancelled() {
                trace.fail(CommitReason::Cancelled);
                return Err(Stop::Cancelled);
            }
            let reason = if source.aliases().alias_version != aliases.alias_version {
                Some(CommitReason::AliasChanged)
            } else if source.approvals(&stamp).as_deref() != Ok(records.as_ref()) {
                Some(CommitReason::ApprovalChanged)
            } else if session.stamp() != stamp {
                Some(CommitReason::SessionStampChanged)
            } else if trace
                .engine(
                    source.check_submission(&session, &refs, &commit),
                    CommitReason::RetainedSession,
                )
                .is_err()
            {
                return Err(Stop::Unavailable);
            } else if check.is_cancelled() {
                Some(CommitReason::Cancelled)
            } else if Instant::now() >= deadline {
                Some(CommitReason::CommitBudget)
            } else {
                None
            };
            if let Some(reason) = reason {
                trace.fail(reason);
                return Err(Stop::Unavailable);
            }
            Ok(Box::new(guard) as Box<dyn Send>)
        };
        let slot = self.workers.clone().try_acquire_owned().map_err(|_| {
            trace.fail(CommitReason::WorkerCapacity);
            Stop::Unavailable
        })?;
        let (data, fence) = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            let _guard = fence()?;
            Ok::<_, Stop>((transport::encode(&rows, start, end), fence))
        })
        .await
        .map_err(|_| {
            trace.fail(CommitReason::WorkerJoin);
            Stop::Unavailable
        })??;
        let mut response = render(headers, data, total, fence()?);
        if truncated || spec.end > WINDOW {
            response.headers_mut().insert(
                "x-search-truncated",
                axum::http::HeaderValue::from_static("true"),
            );
        }
        response.extensions_mut().insert(proof);
        Ok(response)
    }
}
#[derive(Clone)]
pub(crate) struct VerifiedRefs(pub ReadStamp, pub Vec<EntityRef>);

impl<Source: Backend> SearchHook for NativeHook<Source> {
    fn ready(&self) -> bool {
        self.source.ready()
    }
    async fn handle(&self, search: Search, mut request: Request, pool: Pool) -> Response {
        let kind = match (search.mode, search.endpoint) {
            (Mode::Ids, Endpoint::Song) => Kind::Song,
            (Mode::Ids, Endpoint::Album) => Kind::Album,
            (Mode::Ids, Endpoint::Artist) => Kind::Artist,
            _ => return pool.search(request, search.deadline).await,
        };
        let Some(spec) = NativeSpec::parse(
            request.uri().path(),
            request.method().as_str(),
            &search.params,
        )
        .filter(|spec| {
            spec.kind == kind && self.enabled.contains(&kind) && spec.term == search.term
        }) else {
            return transport::fallback(&pool, request, search.deadline, kind).await;
        };
        let end = (tokio::time::Instant::now() + self.timeout)
            .min(search.deadline - Duration::from_millis(3));
        let caller = Caller {
            pool: &pool,
            headers: request.headers(),
            end,
        };
        let mut committing = false;
        let mut stage = Event::native_503_recall;
        let request_trace = CommitTrace::native();
        match tokio::time::timeout_at(
            end,
            self.enhance(
                &spec,
                caller,
                request
                    .extensions()
                    .get::<crate::http::NativeScope>()
                    .cloned()
                    .unwrap_or(crate::http::NativeScope::Verified(search.libraries)),
                request
                    .extensions()
                    .get::<Arc<crate::album_merge::AlbumIndex>>()
                    .map(Arc::as_ref),
                &mut committing,
                &mut stage,
            ),
        )
        .await
        {
            Err(_)
                if committing
                    || matches!(stage, Event::native_503_library | Event::native_503_second) =>
            {
                if committing {
                    request_trace.fail(CommitReason::RequestDeadline);
                }
                stage.record();
                StatusCode::SERVICE_UNAVAILABLE.into_response()
            }
            Ok(Ok(response)) => {
                Event::native_enhanced.record();
                response
            }
            Ok(Err(Stop::Denied(response))) => *response,
            Ok(Err(Stop::Unavailable)) => {
                stage.record();
                StatusCode::SERVICE_UNAVAILABLE.into_response()
            }
            Ok(Err(Stop::Failed(event))) => {
                event.record();
                StatusCode::SERVICE_UNAVAILABLE.into_response()
            }
            Ok(Err(Stop::Cancelled)) => StatusCode::from_u16(499).unwrap().into_response(),
            _ => {
                if let Some(query) = spec.fallback(&search.params) {
                    let Ok(uri) = format!("{}?{query}", request.uri().path()).parse() else {
                        return StatusCode::BAD_GATEWAY.into_response();
                    };
                    *request.uri_mut() = uri
                }
                transport::fallback(&pool, request, search.deadline, kind).await
            }
        }
    }
}
