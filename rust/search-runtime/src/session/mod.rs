//! Synchronous calls borrow the guard until the engine has stopped using its readers.
use crate::*;
use search_sidecar::{
    store::Catalog,
    wire::{Acquire, AcquireReply, Check, Error, Message, Rank, Release, Search},
    QueryControl,
};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Instant,
};

fn engine(e: Error) -> SearchError {
    match e {
        Error::Stale => SearchError::Stale,
        Error::Deadline => SearchError::Deadline,
        _ => SearchError::Engine(e),
    }
}

struct LeaseGuard {
    catalog: Arc<Catalog>,
    reader: AcquireReply,
    enhanced: bool,
    closed: bool,
}
impl LeaseGuard {
    fn close(&mut self) -> Result<(), SearchError> {
        if !self.closed {
            self.catalog
                .release_endpoint(
                    Release {
                        v: 1,
                        rid: self.reader.rid.clone(),
                        budget_ms: 100,
                        lease: self.reader.lease.clone(),
                    },
                    self.enhanced,
                )
                .map_err(engine)?;
            self.closed = true;
        }
        Ok(())
    }
}
impl Drop for LeaseGuard {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// The control plane supplies a live stamp and routing fence. Its disable
/// switch is the same one used by the enhanced socket listener.
pub struct SessionFence {
    pub current: Arc<dyn Fn() -> (ReadStamp, RoutingEpoch) + Send + Sync>,
    pub disabled: Arc<AtomicBool>,
}
pub struct InProcessSession {
    guard: LeaseGuard,
    stamp: ReadStamp,
    routing: RoutingEpoch,
    fence: SessionFence,
    budget: Budget,
    searched: AtomicBool,
}
struct Control<'a>(&'a Budget, &'a Budget, WorkKbDiversityPolicy);
impl QueryControl for Control<'_> {
    fn cancelled(&self) -> bool {
        self.0.is_cancelled() || self.1.is_cancelled()
    }
    fn page(&self, rows: &[(&str, bool)], limit: usize) -> Result<Vec<usize>, Error> {
        self.2.page(rows, 0, limit).ok_or(Error::Invalid)
    }
}
impl InProcessSession {
    pub fn acquire(
        catalog: Arc<Catalog>,
        fence: SessionFence,
        enhanced: bool,
        budget: &Budget,
    ) -> Result<Self, SearchError> {
        let (stamp, routing) = (fence.current)();
        budget.check(Instant::now())?;
        if enhanced && fence.disabled.load(Ordering::Acquire) {
            return Err(SearchError::Engine(Error::Unready));
        }
        let reader = catalog
            .acquire_endpoint(
                Acquire {
                    v: 1,
                    rid: "0".repeat(32),
                    budget_ms: 100,
                    gen: stamp.generation.clone(),
                },
                enhanced,
            )
            .map_err(engine)?;
        let guard = LeaseGuard {
            catalog,
            reader,
            enhanced,
            closed: false,
        };
        let session = Self {
            guard,
            stamp,
            routing,
            fence,
            budget: budget.clone(),
            searched: AtomicBool::new(false),
        };
        session.validate()?;
        Ok(session)
    }
    pub fn close(&mut self) -> Result<(), SearchError> {
        self.guard.close()
    }
    pub fn cancel(&self) {
        self.budget.cancel()
    }
    fn validate(&self) -> Result<(), SearchError> {
        let g = &self.guard;
        let (stamp, routing) = (self.fence.current)();
        self.budget.check(Instant::now())?;
        if g.closed
            || stamp != self.stamp
            || routing != self.routing
            || stamp.physical_revision.0 != g.reader.rev
            || stamp.visible_seq.0 != g.reader.seq
        {
            return Err(SearchError::Stale);
        }
        if g.enhanced && self.fence.disabled.load(Ordering::Acquire) {
            return Err(SearchError::Engine(Error::Unready));
        }
        g.catalog
            .validate_reader(
                &g.reader,
                &stamp.owner_fingerprint,
                g.enhanced.then_some((
                    &stamp.source_instance,
                    &stamp.kb_version,
                    &stamp.bindings_digest,
                )),
            )
            .map_err(engine)
    }
    fn remaining(&self, b: &Budget) -> Result<u64, SearchError> {
        self.validate()?;
        let now = Instant::now();
        b.check(now)?;
        let ms = b
            .hard_deadline()
            .min(self.budget.hard_deadline())
            .saturating_duration_since(now)
            .as_millis() as u64;
        if ms == 0 {
            return Err(SearchError::Deadline);
        }
        Ok(ms)
    }
}
impl SearchSession for InProcessSession {
    fn stamp(&self) -> ReadStamp {
        self.stamp.clone()
    }
    fn search(&self, q: SearchPlan, b: &Budget) -> Result<CandidateSet, SearchError> {
        if !q.diversity.validate() || q.limit == 0 {
            return Err(SearchError::Engine(Error::Invalid));
        }
        let g = &self.guard;
        let r = &g.reader;
        // Authorization and folding precede user pagination. Retrieve the full prefix.
        let req = Search {
            v: 1,
            rid: r.rid.clone(),
            budget_ms: self.remaining(b)?,
            lease: r.lease.clone(),
            gen: r.gen.clone(),
            min_seq: r.seq,
            libraries: q.libraries,
            kinds: q.kinds,
            q: q.q,
            filters: q.filters,
            limit: q.offset.saturating_add(q.limit).min(300) as u64,
            semantic_mode: q.semantic_mode,
        };
        Message::Search(req.clone()).encode().map_err(engine)?;
        let reply =
            g.catalog
                .search_endpoint(req, g.enhanced, &Control(&self.budget, b, q.diversity));
        b.check(Instant::now())?;
        self.validate()?;
        let reply = reply.map_err(engine)?;
        if reply.rev != r.rev || reply.seq != r.seq || reply.gen != r.gen {
            return Err(SearchError::Stale);
        }
        self.searched.store(true, Ordering::Release);
        Ok(CandidateSet {
            stamp: self.stamp(),
            hits: reply.hits,
            cut: reply.cut,
        })
    }
    fn rank(&self, h: VerifiedHits, b: &Budget) -> Result<RankedSet, SearchError> {
        if h.stamp != self.stamp || !self.searched.load(Ordering::Acquire) {
            return Err(SearchError::Stale);
        }
        let g = &self.guard;
        let req = Rank {
            v: 1,
            rid: g.reader.rid.clone(),
            budget_ms: self.remaining(b)?.min(20),
            lease: g.reader.lease.clone(),
            accepted: h.accepted,
        };
        Message::Rank(req.clone()).encode().map_err(engine)?;
        let reply = g.catalog.rank_endpoint(
            req,
            g.enhanced,
            &Control(&self.budget, b, Default::default()),
        );
        b.check(Instant::now())?;
        self.validate()?;
        let reply = reply.map_err(engine)?;
        Ok(RankedSet {
            order: reply.order,
            folded: reply.folded,
        })
    }
    fn check(&self, refs: &[EntityRef]) -> Result<(), SearchError> {
        let g = &self.guard;
        let req = Check {
            v: 1,
            rid: g.reader.rid.clone(),
            budget_ms: self.remaining(&self.budget)?,
            lease: g.reader.lease.clone(),
            rev: g.reader.rev,
            refs: refs.to_vec(),
        };
        Message::Check(req.clone()).encode().map_err(engine)?;
        if !g
            .catalog
            .check_endpoint(req, g.enhanced)
            .map_err(engine)?
            .valid
        {
            return Err(SearchError::Stale);
        }
        self.validate()
    }
}

#[cfg(test)]
mod tests;
