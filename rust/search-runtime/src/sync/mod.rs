//! One store per source. Only Outbox stages work. Publication belongs to the coordinator.
mod delta;
pub(crate) use delta::frame as delta_frame;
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
    MissingSongArtist,
    MissingAlbumArtist,
    CrossLibrary,
    Name,
    Isolation(&'static str, &'static str),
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
pub(crate) fn fingerprint(t: &impl Serialize) -> Result<[u8; 32]> {
    use std::io::Write;
    let mut state = Sha256::new();
    let mut out = std::io::BufWriter::new(&mut state);
    serde_json::to_writer(&mut out, t).map_err(|_| Error::Invalid)?;
    out.flush().map_err(|_| Error::Invalid)?;
    drop(out);
    Ok(state.finalize().into())
}
pub(crate) fn digest(t: &impl Serialize) -> Result<String> {
    Ok(wire::hex(&fingerprint(t)?))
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
impl Counts {
    fn with_missing(&self, other: &Self) -> Result<Self> {
        Ok(Self {
            song: self.song.checked_add(other.song).ok_or(Error::Inventory)?,
            album: self
                .album
                .checked_add(other.album)
                .ok_or(Error::Inventory)?,
            artist: self
                .artist
                .checked_add(other.artist)
                .ok_or(Error::Inventory)?,
        })
    }
}
fn counts(rows: &[Member]) -> Counts {
    let mut c = Counts::default();
    let mut previous = None;
    for r in rows {
        let key = (&r.identity.kind, &r.identity.id);
        if previous != Some(key) {
            previous = Some(key);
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
    /// Unique physical keys excluded by both inventory passes. Legacy shadows omit this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing_counts: Option<Counts>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    missing_keys: MissingKeys,
    /// Opaque physical source scan evidence, independent of the public projection.
    pub scan: String,
    pub inventory_digest: String,
}
pub struct Scan {
    pub before: Scope,
    pub after: Scope,
    pub complete: bool,
    pub stable: bool,
    /// Full scans exclude missing keys. Partial scans report physical totals
    /// because missing keys outside the lookback are not enumerated.
    pub authoritative_counts: Counts,
    pub scan: String,
    pub rows: Vec<Record>,
}
#[derive(PartialEq)]
pub struct MissingRow {
    pub libraries: Vec<String>,
    pub raw: serde_json::Value,
}
/// Physical kind and id mapped to the complete, ordered library membership.
pub type MissingKeys = BTreeMap<String, BTreeMap<String, Vec<String>>>;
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
    fn scan_incremental(&mut self, lower: i64, _known: &Arc<MissingKeys>) -> Result<Scan> {
        self.scan(Some(lower))
    }
    fn compare(&mut self, matched: &mut Matches<'_>) -> Result<Scan> {
        let mut scan = self.scan(None)?;
        for row in scan.rows.drain(..) {
            matched.accept(row)?;
        }
        Ok(scan)
    }
    fn isolation_error(&mut self, _error: &Error) {}
    fn take_missing_rows(&mut self) -> MissingRows {
        MissingRows::new()
    }
}
// Only identities participate in ordering. Original names stay in memory.
fn identity_order(a: &Record, b: &Record) -> std::cmp::Ordering {
    fn key(r: &Record) -> (&str, &str, &str, &str) {
        (
            isolation::kind(r.doc.key.kind),
            &r.doc.key.id,
            &r.doc.library,
            &r.doc.instance,
        )
    }
    key(a).cmp(&key(b))
}
pub struct Matches<'a> {
    rows: &'a [Record],
    seen: Vec<bool>,
    cancel: &'a Cancellation,
}
impl Matches<'_> {
    pub fn reset(&mut self) {
        self.seen.fill(false)
    }
    pub fn accept(&mut self, row: Record) -> Result<()> {
        self.cancel.check()?;
        let i = self
            .rows
            .binary_search_by(|r| identity_order(r, &row))
            .map_err(|_| Error::Inventory)?;
        if self.seen[i] || self.rows[i] != row {
            return Err(Error::Inventory);
        }
        self.seen[i] = true;
        Ok(())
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
        missing_counts: Some(Counts::default()),
        missing_keys: MissingKeys::new(),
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
                policy.detailed(&s.before.source_key, record)
            })
            .collect::<Result<Vec<_>>>()?;
        // Conversion preserves the sorted identity prefix used by project.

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
#[derive(Clone, Debug)]
pub struct InventoryPair {
    cancel: Cancellation,
    first: Inventory,
}
impl InventoryPair {
    pub fn read(source: &mut impl Source, policy: &Policy) -> Result<Self> {
        let cancel = source.cancellation();
        cancel.check()?;
        let mut a = source.scan(None)?;
        a.verify()?;
        let missing = source.take_missing_rows();
        cancel.check()?;
        a.rows.sort_unstable_by(identity_order);
        let mut matched = Matches {
            seen: vec![false; a.rows.len()],
            rows: &a.rows,
            cancel: &cancel,
        };
        let b = source.compare(&mut matched)?;
        b.verify()?;
        cancel.check()?;
        // Compare private evidence in memory only. Never serialize or hash a
        // sensitive original title, even to compare two scans.
        if missing != source.take_missing_rows() {
            return Err(Error::Drift);
        }
        if !b.rows.is_empty()
            || a.before != b.before
            || a.scan != b.scan
            || a.authoritative_counts != b.authoritative_counts
            || !matched.seen.into_iter().all(|v| v)
        {
            return Err(Error::Inventory);
        }
        let mut first = Inventory::from_scan(a, policy, &cancel)?;
        let excluded = first.proof.missing_counts.get_or_insert_default();
        for ((kind, id), row) in missing {
            first
                .proof
                .missing_keys
                .entry(kind.clone())
                .or_default()
                .insert(id, row.libraries);
            match kind.as_str() {
                "song" => excluded.song += 1,
                "album" => excluded.album += 1,
                "artist" => excluded.artist += 1,
                _ => return Err(Error::Inventory),
            }
        }
        Ok(Self { first, cancel })
    }
    pub fn passes(&self) -> (&Inventory, &Inventory) {
        (&self.first, &self.first)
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
    pub(crate) fn validate_missing(&self) -> Result<()> {
        let mut actual = Counts::default();
        for (kind, keys) in &self.proof.missing_keys {
            match kind.as_str() {
                "song" => actual.song = keys.len(),
                "album" => actual.album = keys.len(),
                "artist" => actual.artist = keys.len(),
                _ => return Err(Error::Invalid),
            }
        }
        match &self.proof.missing_counts {
            Some(counts) if counts == &actual => Ok(()),
            None if self.proof.missing_keys.is_empty() => Ok(()),
            _ => Err(Error::Invalid),
        }
    }

    pub(crate) fn same_exclusions(&self, other: &Self) -> bool {
        self.proof.missing_counts == other.proof.missing_counts
            && self.proof.missing_keys == other.proof.missing_keys
    }

    pub fn matches_policy(&self, policy: &Policy) -> bool {
        self.policy_version == policy.version
            && digest(policy).is_ok_and(|d| d == self.policy_digest)
    }

    pub fn baseline(
        pair: &InventoryPair,
        policy: &Policy,
        position: Position,
        binding: Binding,
        deletion_epoch: DeletionEpoch,
        now: i64,
    ) -> Result<Self> {
        Self::consume(
            pair.clone(),
            policy,
            position,
            binding,
            deletion_epoch,
            now,
            false,
        )
    }
    pub(crate) fn consume(
        pair: InventoryPair,
        policy: &Policy,
        position: Position,
        binding: Binding,
        deletion_epoch: DeletionEpoch,
        now: i64,
        replacing: bool,
    ) -> Result<Self> {
        position.wire()?;
        pair.cancel.check()?;
        let inv = pair.first;
        if position.generation.is_empty()
            || inv.policy_digest != digest(policy)?
            || binding.kb_version.is_empty()
            || binding.bindings_digest.is_empty()
        {
            return Err(Error::Invalid);
        }
        let mut cp = Self {
            position,
            binding,
            deletion_epoch,
            updated_at: inv
                .rows
                .iter()
                .map(|r| r.updated_at)
                .max()
                .or_else(|| {
                    // A verified replacement with no visible rows has no source timestamp.
                    (replacing
                        && policy.m6.is_none()
                        && inv.proof.authoritative_counts == Counts::default()
                        && inv.proof.missing_counts.is_some())
                    .then_some(0)
                })
                .ok_or(Error::Inventory)?,
            proof: inv.proof,
            last_full_inventory_at: now,
            policy_version: policy.version.clone(),
            policy_digest: inv.policy_digest.clone(),
            rows: inv.rows,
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
