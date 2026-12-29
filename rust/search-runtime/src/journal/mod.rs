//! One durable command stream. A Finish record is the atomic unit for receipt,
//! wire watermarks, event bytes, manifest and source fences. Indexes are rebuilt
//! by replay, never by trusting a historical engine status.
mod sqlite;
mod stage;
use crate::{
    fence::{InstanceRef, SourceFence, Tombstones},
    *,
};
use search_sidecar::wire::{Delta, Event, Message, Op};
use sha2::{Digest, Sha256};
pub use sqlite::OwnerLease;
pub use stage::*;
use std::path::Path;

#[derive(Debug, Error)]
pub enum Failure {
    #[error("invalid or unavailable coordinator evidence")]
    Invalid,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}
pub(crate) use Failure::Invalid;
pub type Result<T> = std::result::Result<T, Failure>;
pub(crate) fn ensure(value: bool) -> Result<()> {
    value.then_some(()).ok_or(Invalid)
}
pub(crate) fn next(n: u64) -> Result<u64> {
    n.checked_add(1)
        .filter(|v| *v <= i64::MAX as u64)
        .ok_or(Invalid)
}
pub fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn is_digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|v| v.is_ascii_hexdigit() && !v.is_ascii_uppercase())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Binding {
    pub source_key: String,
    pub source_instance: String,
    pub owner_fingerprint: String,
    pub index_identity: String,
}
pub struct Source<'a> {
    pub key: &'a str,
    pub url: &'a str,
    pub user: &'a str,
    pub index: &'a str,
}
impl Source<'_> {
    fn bind(&self, instance: String) -> Result<Binding> {
        ensure(
            is_digest(&instance)
                && [self.key, self.url, self.user, self.index]
                    .iter()
                    .all(|s| !s.is_empty()),
        )?;
        Ok(Binding {
            source_key: self.key.into(),
            owner_fingerprint: hash(&serde_json::to_vec(&[
                self.key, self.url, self.user, &instance,
            ])?),
            source_instance: instance,
            index_identity: self.index.into(),
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "ReadStamp")]
struct Stamp {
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
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    #[serde(with = "Stamp")]
    pub stamp: ReadStamp,
    pub source_digest: String,
    pub chain_digest: String,
    pub shadow_digest: String,
}
impl Manifest {
    fn validate(&self, b: &Binding) -> Result<()> {
        let s = &self.stamp;
        ensure(
            s.source_instance == b.source_instance
                && s.owner_fingerprint == b.owner_fingerprint
                && s.source_key == b.source_key
                && [
                    &s.bindings_digest,
                    &self.source_digest,
                    &self.chain_digest,
                    &self.shadow_digest,
                ]
                .into_iter()
                .all(|s| is_digest(s))
                && [
                    &s.generation,
                    &s.kb_version,
                    &s.policy_version,
                    &s.alias_version,
                ]
                .into_iter()
                .all(|s| !s.is_empty())
                && LocalSeq::try_from(WireSeq(s.visible_seq.0)).is_ok(),
        )
    }
}
/// All fields must be independently read back by the engine adapter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Evidence<S = Vec<u8>> {
    pub active: Manifest,
    pub latest: Manifest,
    pub reader: ReadStamp,
    pub private_source: Vec<u8>,
    pub parts: Vec<[u8; 32]>,
    pub shadow: S,
}
pub(crate) trait ShadowProof {
    fn matches(&self, id: &str) -> bool;
}
impl ShadowProof for Vec<u8> {
    fn matches(&self, id: &str) -> bool {
        !self.is_empty() && hash(self) == id
    }
}
impl<S> Evidence<S> {
    pub(crate) fn mismatch(&self, m: &Manifest) -> Option<&'static str>
    where
        S: ShadowProof,
    {
        if self.active != *m {
            Some("active")
        } else if self.latest != *m {
            Some("intent")
        } else if self.reader != m.stamp {
            Some("reader_stamp")
        } else if self.private_source.is_empty() || hash(&self.private_source) != m.source_digest {
            Some("source_digest")
        } else if chain_digest(&self.parts) != m.chain_digest {
            Some("chain")
        } else if !self.shadow.matches(&m.shadow_digest) {
            Some("shadow_digest")
        } else {
            None
        }
    }
    pub(crate) fn verify(&self, m: &Manifest) -> Result<()>
    where
        S: ShadowProof,
    {
        ensure(self.mismatch(m).is_none())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Body {
    Publish {
        tx: String,
        parent: Option<String>,
        through: u64,
        counts: Vec<u64>,
        digest: String,
    },
    Delta {
        gen: String,
        rev: u64,
        from: u64,
        events: Vec<Event>,
    },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Forward {
    pub child: String,
    pub logical: LogicalRevision,
    pub parent_digest: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishIntent {
    /// Stored atomically with the parent intent. The parent batch number
    /// is target.stamp.logical_revision, independent of the child's.
    pub forward: Option<Forward>,
    pub target: Manifest,
    pub body: Body,
    pub fences: Vec<SourceFence>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Receipt {
    Publish { gen: String, visible: u64 },
    Delta { applied: u64, visible: u64 },
}
impl PublishIntent {
    pub fn canonical(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&self.body)?)
    }
    pub fn receipt(&self) -> Receipt {
        let s = &self.target.stamp;
        match &self.body {
            Body::Publish { .. } => Receipt::Publish {
                gen: s.generation.clone(),
                visible: s.visible_seq.0,
            },
            Body::Delta { events, .. } => Receipt::Delta {
                applied: events.len() as u64,
                visible: s.visible_seq.0,
            },
        }
    }
    fn key(&self) -> (&str, Option<LogicalRevision>) {
        let s = &self.target.stamp;
        (
            &s.generation,
            matches!(self.body, Body::Delta { .. }).then_some(s.logical_revision),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryState {
    Boot,
    Prepared,
    Publishing,
    Recovering,
    Active,
    Blocked,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Route {
    pub epoch: RoutingEpoch,
    pub backend: String,
    pub blocked: bool,
}
#[derive(Serialize, Deserialize)]
enum Record {
    Stage(Box<StageIntent>),
    Confirm(StageReply),
    Bind(Binding),
    Route(Route),
    Prepare(Box<PublishIntent>),
    Finish(Receipt),
    AbortStale,
    Revoke(AuthEpoch),
    Delete(Vec<SourceFence>),
}
pub struct EventLog {
    pub(crate) owner: OwnerLease,
    chain: String,
    length: usize,
    pub(crate) binding: Binding,
    pub(crate) route: Route,
    pub(crate) active: Option<Manifest>,
    pub(crate) pending: Option<PublishIntent>,
    pub(crate) tombstones: Tombstones,
    pub(crate) deletion: DeletionEpoch,
    pub(crate) auth: AuthEpoch,
    staging: Option<StageIntent>,
    staged: Vec<(StageIntent, StageReply)>,
    writes: Vec<(PublishIntent, Receipt)>,
    events: Vec<Vec<u8>>,
}
impl EventLog {
    pub(crate) fn open(path: &Path, source: Source<'_>, bootstrap: bool) -> Result<Self> {
        let owner = OwnerLease::acquire(path, bootstrap)?;
        let (records, chain) = owner.load(bootstrap)?;
        let length = records.len();
        let instance = match records.first() {
            Some(Record::Bind(b)) => b.source_instance.clone(),
            None if bootstrap => sqlite::random()?,
            _ => return Err(Invalid),
        };
        let binding = source.bind(instance)?;
        let mut log = Self {
            owner,
            chain,
            length,
            binding,
            route: Route {
                epoch: RoutingEpoch(0),
                backend: "sqlite".into(),
                blocked: false,
            },
            active: None,
            pending: None,
            tombstones: Tombstones::default(),
            deletion: DeletionEpoch(0),
            auth: AuthEpoch(0),
            staging: None,
            staged: Vec::new(),
            writes: Vec::new(),
            events: Vec::new(),
        };
        if bootstrap {
            log.save(Record::Bind(log.binding.clone()))?;
        }
        for (i, r) in records.into_iter().enumerate() {
            ensure((i == 0) == matches!(r, Record::Bind(_)))?;
            log.apply(r)?;
        }
        log.owner.verify_fences(&log.tombstones)?;
        log.route(log.route.backend.clone(), log.route.blocked, true)?;
        Ok(log)
    }
    fn save(&mut self, r: Record) -> Result<()> {
        let changes: &[SourceFence] = match &r {
            Record::Delete(batch) => batch,
            Record::Finish(_) => &self.pending.as_ref().ok_or(Invalid)?.fences,
            _ => &[],
        };
        let epoch = DeletionEpoch(self.deletion.0 + u64::from(!changes.is_empty()));
        self.chain = self
            .owner
            .append(self.length, &self.chain, &r, changes, epoch)?;
        self.length += 1;
        self.apply(r)
    }
    fn apply(&mut self, r: Record) -> Result<()> {
        match r {
            Record::Stage(p) => {
                ensure(self.staging.is_none() && self.pending.is_none())?;
                self.staging = Some(*p);
            }
            Record::Confirm(r) => self.staged.push((self.staging.take().ok_or(Invalid)?, r)),
            Record::Bind(b) => ensure(b == self.binding)?,
            Record::Route(v) => self.route = v,
            Record::Revoke(e) => {
                ensure(e.0 == next(self.auth.0)?)?;
                self.auth = e;
                if let Some(m) = &mut self.active {
                    m.stamp.authorization_epoch = e;
                }
            }
            Record::Delete(batch) => self.mark(batch)?,
            Record::Prepare(p) => {
                self.validate(&p)?;
                self.pending = Some(*p);
            }
            Record::AbortStale => {
                ensure(self.pending_stale()?)?;
                self.pending = None;
            }
            Record::Finish(receipt) => {
                self.pending_current()?;
                let p = self.pending.take().ok_or(Invalid)?;
                ensure(receipt == p.receipt())?;
                if let Body::Delta { events, .. } = &p.body {
                    for event in events {
                        self.events.push(serde_json::to_vec(event)?);
                    }
                }
                self.mark(p.fences.clone())?;
                self.active = Some(p.target.clone());
                self.writes.push((p, receipt));
            }
        }
        Ok(())
    }
    fn mark(&mut self, batch: Vec<SourceFence>) -> Result<()> {
        if !batch.is_empty() {
            self.deletion = DeletionEpoch(next(self.deletion.0)?);
            self.tombstones.apply(batch, self.deletion);
            if let Some(m) = &mut self.active {
                m.stamp.deletion_epoch = self.deletion;
            }
        }
        Ok(())
    }
    pub(crate) fn route(&mut self, backend: String, blocked: bool, advance: bool) -> Result<()> {
        ensure(!backend.is_empty() && !backend.contains('\0'))?;
        let epoch = if advance {
            RoutingEpoch(next(self.route.epoch.0)?)
        } else {
            self.route.epoch
        };
        self.save(Record::Route(Route {
            epoch,
            backend,
            blocked,
        }))
    }
    pub(crate) fn revoke(&mut self) -> Result<()> {
        self.save(Record::Revoke(AuthEpoch(next(self.auth.0)?)))
    }
    pub(crate) fn delete(&mut self, batch: &[SourceFence]) -> Result<()> {
        let changes = self
            .tombstones
            .changes(&self.binding.source_instance, batch)?;
        if !changes.is_empty() {
            next(self.deletion.0)?;
            self.save(Record::Delete(changes))?;
        }
        Ok(())
    }
    pub fn event(&self, seq: LocalSeq) -> Option<&[u8]> {
        self.events
            .get(usize::try_from(seq.0).ok()?)
            .map(Vec::as_slice)
    }
    pub fn source_fence(&self, key: &InstanceRef) -> Option<(&SourceFence, DeletionEpoch)> {
        self.tombstones.lookup(key)
    }
    pub(crate) fn published_since(&self, revision: u64) -> Result<Vec<Manifest>> {
        ensure(self.pending.is_none() && self.pending_stage().is_none())?;
        let mut history = Vec::new();
        for (intent, receipt) in self.writes.iter().rev() {
            if matches!(receipt, Receipt::Publish { .. }) {
                history.push(intent.target.clone());
                // A poll may have advanced the physical revision via deltas.
                // Include the full publication that was active at the watermark.
                if intent.target.stamp.physical_revision.0 <= revision {
                    break;
                }
            }
        }
        Ok(history)
    }
    pub fn receipt(&self, p: &PublishIntent) -> Result<Option<Receipt>> {
        if let Some((old, r)) = self.writes.iter().find(|(w, _)| w.key() == p.key()) {
            ensure(old == p)?;
            return Ok(Some(r.clone()));
        }
        Ok(None)
    }
    pub fn forwarded(
        &self,
        child: &str,
        logical: LogicalRevision,
    ) -> Option<(&Forward, LogicalRevision, &Receipt)> {
        self.writes.iter().find_map(|(p, r)| {
            p.forward
                .as_ref()
                .filter(|f| f.child == child && f.logical == logical)
                .map(|f| (f, p.target.stamp.logical_revision, r))
        })
    }
    fn last_forward(&self, child: &str) -> u64 {
        self.writes
            .iter()
            .rev()
            .filter_map(|(p, _)| p.forward.as_ref())
            .find(|f| f.child == child)
            .map_or(0, |f| f.logical.0)
    }
    fn validate(&self, p: &PublishIntent) -> Result<()> {
        p.target.validate(&self.binding)?;
        ensure(self.pending.is_none() && self.staging.is_none() && self.receipt(p)?.is_none())?;
        let t = &p.target.stamp;
        ensure(
            self.tombstones
                .changes(&self.binding.source_instance, &p.fences)?
                == p.fences,
        )?;
        let deletion = if p.fences.is_empty() {
            self.deletion
        } else {
            DeletionEpoch(next(self.deletion.0)?)
        };
        ensure(t.authorization_epoch == self.auth && t.deletion_epoch == deletion)?;
        let visible = self.events.len() as u64;
        match &p.body {
            Body::Publish {
                tx,
                parent,
                through,
                counts,
                digest,
            } => {
                ensure(
                    p.forward.is_none() && t.logical_revision.0 == self.last_forward(&t.generation),
                )?;
                self.check_chain(&t.generation, tx, digest)?;
                ensure(
                    Message::Publish(search_sidecar::wire::Publish {
                        v: 1,
                        rid: "0".repeat(32),
                        budget_ms: 100,
                        tx: tx.clone(),
                        parent: parent.clone(),
                        through: *through,
                        counts: counts.clone(),
                        digest: digest.clone(),
                    })
                    .encode()
                    .is_ok()
                        && !tx.is_empty()
                        && parent.as_ref() == self.active.as_ref().map(|m| &m.stamp.generation)
                        && *through == visible
                        && t.visible_seq.0 == visible
                        && *digest == p.target.chain_digest
                        && !counts.is_empty(),
                )?;
            }
            Body::Delta {
                gen,
                rev,
                from,
                events,
            } => {
                if let Some(f) = &p.forward {
                    ensure(
                        !f.child.is_empty()
                            && f.child != *gen
                            && f.logical.0 == next(self.last_forward(&f.child))?
                            && f.parent_digest == hash(&p.canonical()?)
                            && !self
                                .writes
                                .iter()
                                .any(|(old, _)| old.target.stamp.generation == f.child),
                    )?;
                }
                let s = &self.active.as_ref().ok_or(Invalid)?.stamp;
                ensure(
                    *gen == s.generation
                        && *gen == t.generation
                        && *rev == s.physical_revision.0
                        && *from == next(visible)?
                        && t.logical_revision.0 == next(s.logical_revision.0)?
                        && t.physical_revision.0 == next(*rev)?
                        && events.last().is_some_and(|e| e.seq == t.visible_seq.0),
                )?;
                Message::Delta(Delta {
                    v: 1,
                    rid: "0".repeat(32),
                    budget_ms: 100,
                    gen: gen.clone(),
                    rev: *rev,
                    from: *from,
                    events: events.clone(),
                })
                .encode()
                .map_err(|_| Invalid)?;
                for e in events {
                    if e.op == Op::Delete {
                        ensure(
                            p.fences
                                .iter()
                                .any(|f| f.ever_public && f.entity.key() == e.key),
                        )?;
                    }
                    for d in e.doc.iter().flatten() {
                        let key = InstanceRef {
                            library: d.library.parse().map_err(|_| Invalid)?,
                            kind: e.key.kind,
                            entity_id: e.key.id.clone(),
                            entity_instance: d.instance.clone(),
                        };
                        self.check_instance(&key, &p.fences)?;
                    }
                }
            }
        }
        Ok(())
    }
    fn check_instance(&self, key: &InstanceRef, fences: &[SourceFence]) -> Result<()> {
        self.tombstones.check(key)?;
        ensure(!fences.iter().any(|f| {
            f.entity.same_entity(key) && (f.entity.entity_instance.is_empty() || &f.entity == key)
        }))
    }
    pub(crate) fn prepare(&mut self, p: PublishIntent) -> Result<()> {
        self.validate(&p)?;
        self.check_staged(&p)?;
        self.save(Record::Prepare(Box::new(p)))
    }
    fn pending_stale(&self) -> Result<bool> {
        let p = self.pending.as_ref().ok_or(Invalid)?;
        let stamp = &p.target.stamp;
        Ok(stamp.authorization_epoch != self.auth
            || Some(stamp.deletion_epoch.0)
                != self.deletion.0.checked_add(u64::from(!p.fences.is_empty()))
            || self.check_staged(p).is_err())
    }
    // Only after read-back proves the predecessor is still current.
    pub(crate) fn settle_unwritten(&mut self) -> Result<()> {
        if self.pending_stale()? {
            self.save(Record::AbortStale)?;
        }
        Ok(())
    }
    pub(crate) fn pending_current(&self) -> Result<()> {
        ensure(!self.pending_stale()?)
    }
    pub(crate) fn finish(&mut self, r: Receipt, mut phase: impl FnMut(&'static str)) -> Result<()> {
        phase("pending_stale");
        self.pending_current()?;
        phase("receipt");
        ensure(self.pending.as_ref().ok_or(Invalid)?.receipt() == r)?;
        phase("journal_append");
        self.save(Record::Finish(r))
    }
}
