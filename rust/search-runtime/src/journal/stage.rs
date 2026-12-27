//! Staging RPCs share the one-pending rule with publish and delta. They never
//! change the active manifest. Lost replies must be reconciled by the adapter.
use super::*;
use search_sidecar::wire::{self, Doc};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum StageBody {
    Begin {
        gen: String,
        parent: Option<String>,
        base_seq: u64,
        schema: String,
        owner: String,
    },
    Batch {
        tx: String,
        part: u64,
        sha256: String,
        rows: Vec<Doc>,
    },
    Abort {
        tx: String,
    },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageIntent {
    pub generation: String,
    pub body: StageBody,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum StageReply {
    Begin { tx: String },
    Batch { next_part: u64 },
    Abort { aborted: bool },
}
impl StageIntent {
    fn key(&self) -> (&str, &str, u64) {
        let (op, n) = match self.body {
            StageBody::Begin { .. } => ("begin", 0),
            StageBody::Batch { part, .. } => ("batch", part),
            StageBody::Abort { .. } => ("abort", 0),
        };
        (&self.generation, op, n)
    }
    pub fn canonical(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&self.body)?)
    }
    fn accepts(&self, reply: &StageReply) -> bool {
        match (&self.body, reply) {
            (StageBody::Begin { .. }, StageReply::Begin { tx }) => {
                Message::BeginReply(wire::BeginReply {
                    v: 1,
                    rid: "0".repeat(32),
                    tx: tx.clone(),
                })
                .encode()
                .is_ok()
            }
            (StageBody::Batch { part, .. }, StageReply::Batch { next_part }) => {
                part.checked_add(1) == Some(*next_part)
            }
            (StageBody::Abort { .. }, StageReply::Abort { aborted }) => *aborted,
            _ => false,
        }
    }
}
impl EventLog {
    pub fn pending_stage(&self) -> Option<&StageIntent> {
        self.staging.as_ref()
    }
    pub fn stage_receipt(&self, p: &StageIntent) -> Result<Option<StageReply>> {
        if let Some((old, reply)) = self.staged.iter().find(|(w, _)| w.key() == p.key()) {
            ensure(old == p)?;
            return Ok(Some(reply.clone()));
        }
        Ok(None)
    }
    fn parts(&self, gen: &str, tx: &str) -> Result<Vec<[u8; 32]>> {
        let mut parts = Vec::new();
        let mut found = false;
        for (p, r) in self.staged.iter().filter(|(p, _)| p.generation == gen) {
            match (&p.body, r) {
                (_, StageReply::Begin { tx: actual }) => {
                    ensure(tx == actual)?;
                    found = true;
                }
                (StageBody::Batch { rows, .. }, StageReply::Batch { .. }) => {
                    parts.push(part_sha256(rows).map_err(|_| Invalid)?);
                }
                _ => return Err(Invalid),
            }
        }
        ensure(found)?;
        Ok(parts)
    }
    fn check_rows(&self, rows: &[Doc], fences: &[SourceFence]) -> Result<()> {
        for d in rows {
            let key = InstanceRef {
                library: d.library.parse().map_err(|_| Invalid)?,
                kind: d.key.kind,
                entity_id: d.key.id.clone(),
                entity_instance: d.instance.clone(),
            };
            self.check_instance(&key, fences)?;
        }
        Ok(())
    }
    pub(super) fn check_staged(&self, p: &PublishIntent) -> Result<()> {
        if matches!(p.body, Body::Publish { .. }) {
            for (stage, _) in &self.staged {
                if stage.generation == p.target.stamp.generation {
                    if let StageBody::Batch { rows, .. } = &stage.body {
                        self.check_rows(rows, &p.fences)?;
                    }
                }
            }
        }
        Ok(())
    }
    pub(super) fn check_chain(&self, gen: &str, tx: &str, digest: &str) -> Result<()> {
        // A prebuilt bundle may be staged outside this process. Its actual
        // parts still have to be read back and checked by Evidence::verify.
        if self.staged.iter().any(|(p, _)| p.generation == gen) {
            ensure(chain_digest(&self.parts(gen, tx)?) == digest)?;
        }
        Ok(())
    }
    pub(crate) fn stage(&mut self, p: StageIntent) -> Result<()> {
        ensure(
            self.pending.is_none()
                && self.staging.is_none()
                && self.stage_receipt(&p)?.is_none()
                && !self
                    .writes
                    .iter()
                    .any(|(w, _)| w.target.stamp.generation == p.generation),
        )?;
        let rid = "0".repeat(32);
        let msg = match &p.body {
            StageBody::Begin {
                gen,
                parent,
                base_seq,
                schema,
                owner,
            } => {
                ensure(
                    gen == &p.generation
                        && owner == &self.binding.owner_fingerprint
                        && *base_seq == self.events.len() as u64
                        && parent.as_ref() == self.active.as_ref().map(|m| &m.stamp.generation),
                )?;
                Message::Begin(wire::Begin {
                    v: 1,
                    rid,
                    budget_ms: 100,
                    gen: gen.clone(),
                    parent: parent.clone(),
                    base_seq: *base_seq,
                    schema: schema.clone(),
                    owner: owner.clone(),
                })
            }
            StageBody::Batch {
                tx,
                part,
                sha256,
                rows,
            } => {
                ensure(*part == self.parts(&p.generation, tx)?.len() as u64)?;
                self.check_rows(rows, &[])?;
                Message::Batch(wire::Batch {
                    v: 1,
                    rid,
                    budget_ms: 100,
                    tx: tx.clone(),
                    part: *part,
                    sha256: sha256.clone(),
                    rows: rows.clone(),
                })
            }
            StageBody::Abort { tx } => {
                self.parts(&p.generation, tx)?;
                Message::Abort(wire::Abort {
                    v: 1,
                    rid,
                    budget_ms: 100,
                    tx: tx.clone(),
                })
            }
        };
        msg.encode().map_err(|_| Invalid)?;
        self.save(Record::Stage(Box::new(p)))
    }
    pub(crate) fn confirm(&mut self, r: StageReply) -> Result<()> {
        ensure(self.staging.as_ref().is_some_and(|p| p.accepts(&r)))?;
        self.save(Record::Confirm(r))
    }
}
