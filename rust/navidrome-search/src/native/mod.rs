use crate::http::diagnostics::Event;
mod json;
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
pub use spec::NativeSpec;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
use transport::{render, Caller};
pub use verify::Approval;
use verify::{entities, Verified};

pub trait Backend: Send + Sync + 'static {
    type Session: SearchSession + Send + Sync + 'static;
    type CommitGuard<'guard>: Send + 'static
    where
        Self: 'guard;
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
    async fn enhance(
        &self,
        spec: &NativeSpec,
        caller: Caller<'_>,
        caller_libraries: &[i32],
        committing: &mut bool,
        stage: &mut Event,
    ) -> Result<Response, Stop> {
        if spec.start >= 64 || !self.source.ready() {
            return Err(Stop::Fallback);
        }
        let _slot = self.slots.try_acquire().map_err(|_| Stop::Fallback)?;
        let discovered = self.source.libraries();
        let allowed = discovered.as_deref().unwrap_or(&self.libraries);
        let mut libraries = spec.libraries(allowed).ok_or(Stop::Fallback)?;
        libraries.sort();
        libraries.dedup();
        let single = allowed.len() == 1
            && self.libraries == allowed
            && (caller_libraries.is_empty() || caller_libraries == allowed)
            && libraries == [allowed[0].to_string()];
        let control = recall::Cancel(Budget::default().stage(caller.end.into_std(), Budget::HARD));
        let budget = &control.0;
        let recall::Recall {
            session,
            stamp,
            hits,
            truncated,
            aliases,
        } = self
            .recall(spec, libraries, budget, caller.end.into_std())
            .await?;
        let records = self
            .source
            .approvals(&stamp)
            .map_err(|_| Stop::Unavailable)?;
        let (headers, rows, refs) = if hits.is_empty() {
            if truncated || spec.library.is_some() || self.base + "/api/keepalive/".len() > 4096 {
                return Err(Stop::Fallback);
            }
            let (headers, _) = caller.get("/api/keepalive/").await?;
            (headers, vec![], vec![])
        } else {
            let batch = spec
                .batch(
                    self.base,
                    hits.iter().map(|candidate| candidate.hit.key.id.as_str()),
                )
                .ok_or(Stop::Fallback)?;
            *stage = Event::native_503_decode;
            let (_, initial) = caller.get(&batch.uri).await?;
            let snapshot = stamp.clone();
            let approvals = records.clone();
            let ranker = session.clone();
            let source = self.source.clone();
            let rank_control = budget.clone();
            let outer = caller.end.into_std();
            let request = spec.clone();
            let selected = batch.selected.clone();
            let (initial, verified, ranked, upstream, refs) = self
                .work(move || {
                    let initial = entities(&initial, &selected).ok_or(Stop::Unavailable)?;
                    let mut stage = Event::native_503_library;
                    let mut verified = Verified::new(
                        &request, &snapshot, &approvals, single, &hits, &initial, &*source,
                        &mut stage,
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
                    Ok((initial, verified, ranked, upstream, refs))
                })
                .await?;
            *stage = Event::native_503_second;
            let (headers, data) = caller.get(&batch.uri).await?;
            let rows = self
                .work(move || {
                    let final_rows = entities(&data, &batch.selected).ok_or(Stop::Unavailable)?;
                    if initial != final_rows {
                        if final_rows.iter().any(|row| {
                            !row.iter().all(|(key, value)| {
                                verify::public_key(key) && verify::public(value)
                            })
                        }) {
                            return Err(Stop::Unavailable);
                        }
                        return Err(Stop::Fallback);
                    }
                    verified.ordered(ranked, upstream).ok_or(Stop::Unavailable)
                })
                .await?;
            if (truncated || batch.truncated) && rows.len() < spec.end {
                return Err(Stop::Fallback);
            }
            (headers, rows, refs)
        };
        *committing = true;
        *stage = Event::native_503_commit;
        let source = self.source.clone();
        let (start, end) = (spec.start, spec.end);
        let check = budget.clone();
        let commit = budget.stage(caller.end.into_std(), Budget::HARD);
        let deadline = caller.end.into_std().min(commit.hard_deadline());
        let total = rows.len();
        let proof = VerifiedRefs(stamp.clone(), refs.clone());
        let fence = move || {
            let guard = source
                .commit_guard(&stamp, &refs, &records)
                .map_err(|_| Stop::Unavailable)?;
            if check.is_cancelled() {
                return Err(Stop::Cancelled);
            }
            if source.aliases().alias_version != aliases.alias_version
                || source.approvals(&stamp).as_deref() != Ok(records.as_ref())
                || session.stamp() != stamp
                || source.check_submission(&session, &refs, &commit).is_err()
                || check.is_cancelled()
                || Instant::now() >= deadline
            {
                return Err(Stop::Unavailable);
            }
            Ok(Box::new(guard) as Box<dyn Send>)
        };
        let (data, fence) = self
            .work(move || {
                let _guard = fence()?;
                Ok((transport::encode(&rows, start, end), fence))
            })
            .await?;
        let mut response = render(headers, data, total, fence()?);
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
        if search.mode != Mode::Ids
            || !matches!(
                search.endpoint,
                Endpoint::Song | Endpoint::Album | Endpoint::Artist
            )
        {
            return pool.search(request, search.deadline).await;
        }
        let Some(spec) = NativeSpec::parse(
            request.uri().path(),
            request.method().as_str(),
            &search.params,
        )
        .filter(|spec| self.enabled.contains(&spec.kind) && spec.term == search.term) else {
            return pool.search(request, search.deadline).await;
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
        match tokio::time::timeout_at(
            end,
            self.enhance(
                &spec,
                caller,
                &search.libraries,
                &mut committing,
                &mut stage,
            ),
        )
        .await
        {
            Err(_) if committing => {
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
                Event::native_fallback.record();
                let response = transport::fallback(&pool, request, search.deadline).await;
                if response.status() == StatusCode::SERVICE_UNAVAILABLE {
                    Event::native_503_fallback.record();
                }
                response
            }
        }
    }
}
