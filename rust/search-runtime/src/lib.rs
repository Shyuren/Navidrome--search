//! In-process contracts. Session implementations own the lease until drop.
mod budget;
mod diversity;
mod projection;

pub use budget::*;
pub use diversity::*;
pub use projection::*;
pub use search_sidecar::wire::{
    Accepted, Cut, Filter, Hit, Key as EntityRef, Kind, Pair, SemanticMode,
};
/// Lets the edge derive serde traits without adding a direct Cargo dependency.
#[doc(hidden)]
pub use serde;
use serde::{Deserialize, Serialize};
use thiserror::Error;

macro_rules! counters {
    ($($name:ident),*) => {$(
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub u64);
    )*};
}
counters!(
    RoutingEpoch,
    AuthEpoch,
    DeletionEpoch,
    LogicalRevision,
    PhysicalRevision,
    VisibleSeq,
    WireSeq
);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LocalSeq(pub i64);

#[derive(Debug, Error, PartialEq, Eq)]
#[error("sequence outside the v1 range")]
pub struct SequenceGap;

impl TryFrom<LocalSeq> for WireSeq {
    type Error = SequenceGap;
    fn try_from(LocalSeq(seq): LocalSeq) -> Result<Self, SequenceGap> {
        let next = seq.checked_add(1).ok_or(SequenceGap)?;
        u64::try_from(next).map(Self).map_err(|_| SequenceGap)
    }
}

impl TryFrom<WireSeq> for LocalSeq {
    type Error = SequenceGap;
    fn try_from(WireSeq(seq): WireSeq) -> Result<Self, SequenceGap> {
        Ok(Self(i64::try_from(seq).map_err(|_| SequenceGap)? - 1))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadStamp {
    pub source_key: String,
    pub source_instance: String,
    pub owner_fingerprint: String,
    pub generation: String,
    pub logical_revision: LogicalRevision,
    pub physical_revision: PhysicalRevision,
    pub visible_seq: VisibleSeq,
    pub authorization_epoch: AuthEpoch,
    pub deletion_epoch: DeletionEpoch,
    pub policy_version: String,
    pub kb_version: String,
    pub bindings_digest: String,
    pub alias_version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BundleSchema {
    #[serde(rename = "nd-search-bundle/v1")]
    V1,
}

/// Offline candidate only. File digests and publication fences must be
/// independently checked by the loader before activation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotBundle {
    pub schema: BundleSchema,
    pub source_instance: String,
    pub owner_fingerprint: String,
    pub kb_version: String,
    pub kb_sha256: String,
    pub bindings_sha256: String,
    pub rules_version: String,
    pub norm_version: String,
    pub alias_version: String,
    pub base_generation: String,
    pub base_visible_seq: VisibleSeq,
    pub policy_version: String,
    pub task_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaReceipt {
    pub generation: String,
    pub logical_revision: LogicalRevision,
    pub physical_revision: PhysicalRevision,
    pub applied: u64,
    pub visible: VisibleSeq,
    pub batch_digest: String,
}

pub struct SearchPlan {
    pub libraries: Vec<String>,
    pub kinds: Vec<Kind>,
    pub q: String,
    pub filters: Filter,
    pub limit: usize,
    pub offset: usize,
    pub semantic_mode: SemanticMode,
    pub diversity: WorkKbDiversityPolicy,
}

pub struct CandidateSet {
    pub stamp: ReadStamp,
    pub hits: Vec<Hit>,
    pub cut: Vec<Cut>,
}

/// Proof indices refer to the candidate set retained by this session.
/// Rank must reject a different stamp and out-of-range indices.
pub struct VerifiedHits {
    pub stamp: ReadStamp,
    pub accepted: Vec<Accepted>,
}

pub struct RankedSet {
    pub order: Vec<u64>,
    pub folded: Vec<Pair>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SearchError {
    #[error("query cancelled")]
    Cancelled,
    #[error("query deadline exceeded")]
    Deadline,
    #[error("read stamp changed")]
    Stale,
    #[error("engine rejected request: {0:?}")]
    Engine(search_sidecar::wire::Error),
}

/// One search per lease. Never reuse rank proofs across sessions.
pub trait SearchSession {
    fn stamp(&self) -> ReadStamp;
    fn search(&self, query: SearchPlan, budget: &Budget) -> Result<CandidateSet, SearchError>;
    fn rank(&self, accepted: VerifiedHits, budget: &Budget) -> Result<RankedSet, SearchError>;
    fn check(&self, refs: &[EntityRef]) -> Result<(), SearchError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequence_matches_m4_sync_admin() {
        let mut previous = None;
        for seq in (-1..=1024).chain([i64::MAX - 1]) {
            let wire = WireSeq::try_from(LocalSeq(seq)).unwrap();
            assert_eq!(wire, WireSeq((seq + 1) as u64));
            assert!(previous < Some(wire));
            assert_eq!(LocalSeq::try_from(wire), Ok(LocalSeq(seq)));
            previous = Some(wire);
        }
        assert_eq!(WireSeq::try_from(LocalSeq(-2)), Err(SequenceGap));
        assert_eq!(WireSeq::try_from(LocalSeq(i64::MAX)), Err(SequenceGap));
        assert_eq!(LocalSeq::try_from(WireSeq(1 << 63)), Err(SequenceGap));
    }

    #[test]
    fn bundle_schema_is_closed() {
        assert_eq!(
            serde_json::to_string(&BundleSchema::V1).unwrap(),
            r#""nd-search-bundle/v1""#
        );
        assert!(serde_json::from_str::<BundleSchema>(r#""nd-search-bundle/v2""#).is_err());
    }
}

pub mod knowledge;
pub mod session;

pub mod control;
pub mod fence;
pub mod isolation;
pub mod journal;
pub mod sync;

pub mod publish;
pub mod recovery;
pub use search_sidecar;
