//! One store per source. Only Outbox stages work. Publication belongs to the coordinator.
mod delta;
mod online;
pub use online::{OnlineReader, SnapshotSession};
mod outbox;
mod scan;
mod sqlite;
use crate::isolation::{self, Identity, Member, Policy, Record};
use crate::{AuthEpoch, DeletionEpoch, LocalSeq, LogicalRevision, PhysicalRevision, WireSeq};
pub use delta::*;
pub use outbox::*;
pub use scan::*;
use search_sidecar::wire::{self, Doc, Kind};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
pub(crate) use sqlite::Db as SealedDb;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

pub const POLL_SECONDS: i64 = 300;
pub const LOOKBACK_SECONDS: i64 = 302;
pub const INVENTORY_SECONDS: i64 = 72 * 3600;
pub const MAX_EVENTS: usize = 512;
pub const MAX_DOCS: usize = 2048;
pub const MAX_FRAME: usize = 8 << 20;
pub const MAX_CLOSURE: usize = 10_000;
const SECOND: i64 = 1_000_000_000;
pub type Result<T> = std::result::Result<T, Error>;
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Invalid,
    Drift,
    InventoryDue,
    Inventory,
    Closure,
    Name,
    Unauthorized,
    Scope,
    Forbidden,
    Deadline,
    Storage,
    Conflict,
    Pending,
    Receipt,
    Binding,
    Limit(&'static str),
    CandidateRequired(Box<CandidateRequired>),
}
#[derive(Debug, Eq, PartialEq)]
pub struct CandidateRequired {
    pub reason: &'static str,
    pub scan: String,
    pub affected_albums: BTreeSet<String>,
    pub disabled: bool,
}
pub(crate) fn hash(bytes: &[u8]) -> String {
    wire::hex(&Sha256::digest(bytes).into())
}
fn encode(t: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(t).map_err(|_| Error::Invalid)
}
fn digest(t: &impl Serialize) -> Result<String> {
    Ok(hash(&encode(t)?))
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceKind {
    Api,
    Db,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Scope {
    pub source_kind: SourceKind,
    pub source_key: String,
    pub source_instance: String,
    pub owner_fingerprint: String,
    pub instance_uuid: String,
    pub canonical_url: Option<String>,
    pub db_file: Option<String>,
    pub db_identity: Option<(u64, u64)>,
    pub libraries: BTreeSet<String>,
    pub observed_libraries: BTreeSet<String>,
    pub schema: String,
    pub id_generation: String,
    pub normalizer: String,
    pub capabilities: BTreeSet<String>,
    pub authorization_epoch: AuthEpoch,
}
impl Scope {
    fn validate(&self) -> Result<()> {
        let path = match self.source_kind {
            SourceKind::Api if self.db_file.is_none() && self.db_identity.is_none() => {
                &self.canonical_url
            }
            SourceKind::Db if self.canonical_url.is_none() => &self.db_file,
            _ => return Err(Error::Drift),
        };
        if path.as_ref().is_none_or(String::is_empty)
            || self.capabilities.is_empty()
            || self.libraries.is_empty()
            || self.libraries != self.observed_libraries
            || [
                &self.source_key,
                &self.source_instance,
                &self.owner_fingerprint,
                &self.instance_uuid,
                &self.schema,
                &self.id_generation,
                &self.normalizer,
            ]
            .iter()
            .any(|v| v.is_empty())
        {
            return Err(Error::Drift);
        }
        Ok(())
    }
}
#[derive(Default, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Counts {
    pub song: usize,
    pub album: usize,
    pub artist: usize,
}
fn counts(rows: &[Member]) -> Counts {
    let mut c = Counts::default();
    let mut seen = BTreeSet::new();
    for r in rows {
        if seen.insert(r.identity.key()) {
            match r.identity.kind.as_str() {
                "song" => c.song += 1,
                "album" => c.album += 1,
                _ => c.artist += 1,
            }
        }
    }
    c
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SourceProof {
    #[serde(flatten)]
    pub scope: Scope,
    pub counts: Counts,
    pub authoritative_counts: Counts,
    /// Opaque physical source scan evidence, independent of the public projection.
    pub scan: String,
    pub inventory_digest: String,
}
pub struct Scan {
    pub before: Scope,
    pub after: Scope,
    pub complete: bool,
    pub stable: bool,
    pub authoritative_counts: Counts,
    pub scan: String,
    pub rows: Vec<Record>,
}
#[derive(PartialEq)]
pub struct MissingRow {
    pub libraries: Vec<String>,
    pub raw: serde_json::Value,
}
pub type MissingRows = BTreeMap<(String, String), MissingRow>;

#[derive(Clone, Debug, Default)]
pub struct Cancellation(Arc<AtomicBool>);
impl Cancellation {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }
    pub fn check(&self) -> Result<()> {
        if self.0.load(Ordering::Acquire) {
            return Err(Error::Deadline);
        }
        Ok(())
    }
}

/// Each None starts a fresh physical inventory from zero. Incremental calls
/// return the complete changed records with verified library memberships.
pub trait Source {
    fn cancellation(&self) -> Cancellation {
        Cancellation::default()
    }
    fn scan(&mut self, lower_ns: Option<i64>) -> Result<Scan>;
    fn take_missing_rows(&mut self) -> MissingRows {
        MissingRows::new()
    }
}
impl Scan {
    fn verify(&self) -> Result<()> {
        self.before.validate()?;
        if self.before != self.after {
            return Err(Error::Scope);
        }
        if !self.complete || !self.stable || self.scan.is_empty() {
            return Err(Error::Drift);
        }
        Ok(())
    }
}
fn proof(
    scope: Scope,
    authoritative_counts: Counts,
    scan: String,
    rows: &[Member],
) -> Result<SourceProof> {
    let counts = counts(rows);
    if counts != authoritative_counts
        || rows
            .iter()
            .any(|r| !scope.libraries.contains(&r.identity.library))
    {
        return Err(Error::Inventory);
    }
    let inventory_digest = digest(&(
        &scope.source_key,
        &scope.libraries,
        rows.iter()
            .map(|r| (&r.identity.kind, &r.identity.id, &r.identity.library))
            .collect::<Vec<_>>(),
    ))?;
    Ok(SourceProof {
        scope,
        counts,
        authoritative_counts,
        scan,
        inventory_digest,
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Inventory {
    pub proof: SourceProof,
    pub rows: Vec<Member>,
    policy_digest: String,
}
impl Inventory {
    fn from_scan(s: Scan, policy: &Policy, cancel: &Cancellation) -> Result<Self> {
        s.verify()?;
        policy.validate(&s.before.source_key, &s.before.libraries)?;
        let mut rows = s
            .rows
            .into_iter()
            .map(|record| {
                cancel.check()?;
                policy.member(&s.before.source_key, record)
            })
            .collect::<Result<Vec<_>>>()?;
        rows.sort_by(|a, b| a.identity.cmp(&b.identity));
        cancel.check()?;
        isolation::project(&mut rows, policy, false)?;
        cancel.check()?;
        Ok(Self {
            proof: proof(s.before, s.authoritative_counts, s.scan, &rows)?,
            rows,
            policy_digest: digest(policy)?,
        })
    }
    pub fn public(&self) -> Vec<Doc> {
        self.rows.iter().filter_map(|r| r.public.clone()).collect()
    }
    pub fn public_chain(&self) -> Result<String> {
        let parts = self
            .public()
            .chunks(MAX_DOCS)
            .map(|rows| crate::part_sha256(rows).map_err(|_| Error::Invalid))
            .collect::<Result<Vec<_>>>()?;
        Ok(crate::chain_digest(&parts))
    }
}
#[derive(Debug)]
pub struct InventoryPair {
    cancel: Cancellation,
    first: Inventory,
    second: Inventory,
}
impl InventoryPair {
    pub fn read(source: &mut impl Source, policy: &Policy) -> Result<Self> {
        let cancel = source.cancellation();
        cancel.check()?;
        let mut a = source.scan(None)?;
        a.verify()?;
        let missing = source.take_missing_rows();
        cancel.check()?;
        let mut b = source.scan(None)?;
        b.verify()?;
        cancel.check()?;
        // Compare private evidence in memory only. Never serialize or hash a
        // sensitive original title, even to compare two scans.
        if missing != source.take_missing_rows() {
            return Err(Error::Drift);
        }
        a.rows.sort_by_cached_key(|r| Identity::of(&r.doc));
        cancel.check()?;
        b.rows.sort_by_cached_key(|r| Identity::of(&r.doc));
        if a.rows != b.rows {
            return Err(Error::Inventory);
        }
        let first = Inventory::from_scan(a, policy, &cancel)?;
        let second = Inventory::from_scan(b, policy, &cancel)?;
        if first != second {
            return Err(Error::Inventory);
        }
        Ok(Self {
            first,
            second,
            cancel,
        })
    }
    pub fn passes(&self) -> (&Inventory, &Inventory) {
        (&self.first, &self.second)
    }
    pub fn removed(&self, old: &Checkpoint) -> Result<BTreeSet<Identity>> {
        if self.first.proof.scope != old.proof.scope {
            return Err(Error::Scope);
        }
        let ids: BTreeSet<_> = self.first.rows.iter().map(|r| &r.identity).collect();
        Ok(old
            .rows
            .iter()
            .filter(|r| !ids.contains(&r.identity))
            .map(|r| r.identity.clone())
            .collect())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Position {
    pub generation: String,
    pub logical_rev: LogicalRevision,
    pub physical_rev: PhysicalRevision,
    pub seq: i64,
}
impl Position {
    pub fn wire(&self) -> Result<WireSeq> {
        WireSeq::try_from(LocalSeq(self.seq)).map_err(|_| Error::Invalid)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Binding {
    pub kb_version: String,
    pub bindings_digest: String,
    pub alias_version: String,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub proof: SourceProof,
    pub position: Position,
    pub binding: Binding,
    pub deletion_epoch: DeletionEpoch,
    pub updated_at: i64,
    pub last_full_inventory_at: i64,
    pub policy_version: String,
    pub policy_digest: String,
    /// Private per-library identities, isolation states and original edges.
    pub rows: Vec<Member>,
    pub signatures: BTreeMap<String, String>,
    pub dependencies: BTreeMap<String, BTreeSet<String>>,
    pub frozen: bool,
    pub disabled: bool,
    pub reason: String,
}
impl Checkpoint {
    pub fn baseline(
        pair: &InventoryPair,
        policy: &Policy,
        position: Position,
        binding: Binding,
        deletion_epoch: DeletionEpoch,
        now: i64,
    ) -> Result<Self> {
        position.wire()?;
        pair.cancel.check()?;
        let inv = &pair.first;
        if position.generation.is_empty()
            || inv.policy_digest != digest(policy)?
            || binding.kb_version.is_empty()
            || binding.bindings_digest.is_empty()
        {
            return Err(Error::Invalid);
        }
        let mut cp = Self {
            proof: inv.proof.clone(),
            position,
            binding,
            deletion_epoch,
            updated_at: inv
                .rows
                .iter()
                .map(|r| r.updated_at)
                .max()
                .ok_or(Error::Inventory)?,
            last_full_inventory_at: now,
            policy_version: policy.version.clone(),
            policy_digest: inv.policy_digest.clone(),
            rows: inv.rows.clone(),
            signatures: BTreeMap::new(),
            dependencies: BTreeMap::new(),
            frozen: false,
            disabled: false,
            reason: String::new(),
        };
        cp.index(&pair.cancel)?;
        Ok(cp)
    }
}
#[cfg(test)]
mod tests;
