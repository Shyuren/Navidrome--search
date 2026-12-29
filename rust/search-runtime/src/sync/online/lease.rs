//! Online variant of InProcessSession. Recall, rank and submission share cancellation only.
//! Submission borrows the exact same catalog reader under a separate clock.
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

use crate::session::SessionFence;
pub struct OnlineLease {
    guard: LeaseGuard,
    stamp: ReadStamp,
    routing: RoutingEpoch,
    fence: SessionFence,
    budget: Budget,
    expires: Instant,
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
impl OnlineLease {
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
        let start = Instant::now();
        let ttl = budget
            .outer()
            .map_or(std::time::Duration::from_secs(2), |end| {
                end.saturating_duration_since(start)
            });
        let reader = catalog
            .acquire_online(
                Acquire {
                    v: 1,
                    rid: "0".repeat(32),
                    budget_ms: budget.acquire_ms(),
                    gen: stamp.generation.clone(),
                },
                enhanced,
                ttl,
            )
            .map_err(engine)?;
        let guard = LeaseGuard {
            catalog,
            reader,
            enhanced,
            closed: false,
        };
        let session = Self {
            expires: start + std::time::Duration::from_millis(guard.reader.ttl_ms),
            guard,
            stamp,
            routing,
            fence,
            budget: budget.clone(),
            searched: AtomicBool::new(false),
        };
        #[cfg(test)]
        if budget.acquire_ms() > 100 {
            std::thread::sleep(std::time::Duration::from_millis(
                crate::publish::READER_DELAY.replace(0),
            ));
        }
        session.validate()?;
        budget.check(Instant::now())?;
        Ok(session)
    }
    fn validate(&self) -> Result<(), SearchError> {
        self.validate_with(&self.budget)
    }
    fn validate_with(&self, budget: &Budget) -> Result<(), SearchError> {
        if self.budget.is_cancelled() {
            return Err(SearchError::Cancelled);
        }
        let g = &self.guard;
        let (stamp, routing) = (self.fence.current)();
        budget.check(Instant::now())?;
        if Instant::now() >= self.expires
            || g.closed
            || stamp != self.stamp
            || routing != self.routing
            || stamp.generation != g.reader.gen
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
        self.validate_with(b)?;
        let now = Instant::now();
        b.check(now)?;
        let ms = b
            .hard_deadline()
            .min(self.expires)
            .saturating_duration_since(now)
            .as_millis() as u64;
        if ms == 0 {
            return Err(SearchError::Deadline);
        }
        Ok(ms)
    }
}
impl SearchSession for OnlineLease {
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
        self.budget.check(Instant::now())?;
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
        self.validate_with(b)?;
        let reply = reply.map_err(engine)?;
        Ok(RankedSet {
            order: reply.order,
            folded: reply.folded,
        })
    }
    fn check(&self, refs: &[EntityRef]) -> Result<(), SearchError> {
        super::CheckedSession::submit(self, refs, &self.budget.stage(self.expires, Budget::HARD))
    }
}
impl super::CheckedSession for OnlineLease {
    fn submit(&self, refs: &[EntityRef], budget: &Budget) -> Result<(), SearchError> {
        let g = &self.guard;
        let ms = self.remaining(budget)?;
        let req = Check {
            v: 1,
            rid: g.reader.rid.clone(),
            budget_ms: ms,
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
        self.validate_with(budget)
    }
}
