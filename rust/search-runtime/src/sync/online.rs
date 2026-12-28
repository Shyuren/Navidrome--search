use crate::{
    control::CoordinatorControl,
    publish::PublishAuthority,
    session::{InProcessSession, SessionFence},
    Budget, CandidateSet, EntityRef, RankedSet, ReadStamp, SearchError, SearchPlan, SearchSession,
    VerifiedHits,
};
use search_sidecar::store::Catalog;
use std::sync::Arc;

pub struct OnlineReader {
    control: Arc<CoordinatorControl>,
    catalog: Arc<Catalog>,
}
impl PublishAuthority {
    pub fn online_reader(&self) -> OnlineReader {
        OnlineReader {
            control: self.control.clone(),
            catalog: self.catalog.clone(),
        }
    }
}
impl OnlineReader {
    pub fn control(&self) -> &CoordinatorControl {
        &self.control
    }
    pub fn open(
        &self,
        fence: SessionFence,
        stamp: &ReadStamp,
        kb_source: Option<&str>,
        budget: &Budget,
    ) -> Result<SnapshotSession, SearchError> {
        SnapshotSession::acquire(
            self.catalog.clone(),
            fence,
            stamp,
            kb_source,
            stamp.kb_version != "none",
            budget,
        )
    }
}

mod lease;
trait CheckedSession: SearchSession + Send + Sync {
    fn submit(&self, refs: &[EntityRef], budget: &Budget) -> Result<(), SearchError>;
}
impl CheckedSession for InProcessSession {
    fn submit(&self, refs: &[EntityRef], budget: &Budget) -> Result<(), SearchError> {
        budget.check(std::time::Instant::now())?;
        self.check(refs)
    }
}
pub struct SnapshotSession {
    inner: Box<dyn CheckedSession>,
    stamp: ReadStamp,
}
impl From<InProcessSession> for SnapshotSession {
    fn from(inner: InProcessSession) -> Self {
        Self {
            stamp: inner.stamp(),
            inner: Box::new(inner),
        }
    }
}
impl SnapshotSession {
    pub fn check_submission(&self, refs: &[EntityRef], budget: &Budget) -> Result<(), SearchError> {
        self.inner.submit(refs, budget)
    }

    pub(crate) fn acquire(
        catalog: Arc<Catalog>,
        fence: SessionFence,
        stamp: &ReadStamp,
        kb_source: Option<&str>,
        enhanced: bool,
        budget: &Budget,
    ) -> Result<Self, SearchError> {
        let original = (fence.current)();
        if original.0 != *stamp {
            return Err(SearchError::Stale);
        }
        let mut mounted = stamp.clone();
        if let Some(source) = kb_source.filter(|_| enhanced) {
            mounted.source_instance = source.into();
        }
        let expected = mounted.clone();
        let disabled = fence.disabled;
        let current = Arc::new(move || {
            let live = (fence.current)();
            if live == original {
                (mounted.clone(), live.1)
            } else {
                let mut invalid = live.0;
                invalid.generation.clear();
                (invalid, live.1)
            }
        });
        let inner = lease::OnlineLease::acquire(
            catalog,
            SessionFence { current, disabled },
            enhanced,
            budget,
        )?;
        if inner.stamp() != expected {
            return Err(SearchError::Stale);
        }

        Ok(Self {
            inner: Box::new(inner),
            stamp: stamp.clone(),
        })
    }
}
impl SearchSession for SnapshotSession {
    fn stamp(&self) -> ReadStamp {
        self.stamp.clone()
    }
    fn search(&self, query: SearchPlan, budget: &Budget) -> Result<CandidateSet, SearchError> {
        let mut found = self.inner.search(query, budget)?;
        found.stamp = self.stamp();
        Ok(found)
    }
    fn rank(&self, mut hits: VerifiedHits, budget: &Budget) -> Result<RankedSet, SearchError> {
        if hits.stamp != self.stamp {
            return Err(SearchError::Stale);
        }
        hits.stamp = self.inner.stamp();
        self.inner.rank(hits, budget)
    }
    fn check(&self, refs: &[EntityRef]) -> Result<(), SearchError> {
        self.inner.check(refs)
    }
}
