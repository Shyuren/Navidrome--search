//! Source tombstones survive generation changes and are independent of wire events.
use crate::{
    journal::{ensure, Result},
    DeletionEpoch, EntityRef, Kind,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::RwLockReadGuard,
};

#[must_use]
pub struct CommitGuard<'a>(pub(crate) RwLockReadGuard<'a, crate::control::State>);
impl CommitGuard<'_> {
    /// The transport must synchronously submit headers before returning.
    pub(crate) fn send(self, send: impl FnOnce() -> std::io::Result<()>) -> std::io::Result<()> {
        let result = send();
        drop(self.0);
        result
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct InstanceRef {
    pub library: u64,
    pub kind: Kind,
    pub entity_id: String,
    pub entity_instance: String,
}
impl InstanceRef {
    pub fn key(&self) -> EntityRef {
        EntityRef {
            kind: self.kind,
            id: self.entity_id.clone(),
        }
    }
    pub(crate) fn same_entity(&self, b: &Self) -> bool {
        self.library == b.library && self.kind == b.kind && self.entity_id == b.entity_id
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceFence {
    pub source_instance: String,
    pub entity: InstanceRef,
    pub source_delete_seq: u64,
    pub ever_public: bool,
}
#[derive(Default)]
pub(crate) struct Tombstones(HashMap<InstanceRef, (SourceFence, DeletionEpoch)>);
impl SourceFence {
    pub(crate) fn row(&self, epoch: DeletionEpoch) -> [String; 8] {
        let kind = match self.entity.kind {
            Kind::Song => "song",
            Kind::Artist => "artist",
            Kind::Album => "album",
        };
        [
            self.source_instance.clone(),
            self.entity.library.to_string(),
            kind.into(),
            self.entity.entity_id.clone(),
            self.entity.entity_instance.clone(),
            self.source_delete_seq.to_string(),
            epoch.0.to_string(),
            u8::from(self.ever_public).to_string(),
        ]
    }
}
impl Tombstones {
    pub fn rows(&self) -> Vec<[String; 8]> {
        self.0.values().map(|(f, e)| f.row(*e)).collect()
    }
    pub fn lookup(&self, key: &InstanceRef) -> Option<(&SourceFence, DeletionEpoch)> {
        self.0
            .get(key)
            .or_else(|| {
                let mut wildcard = key.clone();
                wildcard.entity_instance.clear();
                self.0.get(&wildcard)
            })
            .map(|(f, e)| (f, *e))
    }
    pub fn check(&self, key: &InstanceRef) -> Result<()> {
        ensure(
            !key.entity_instance.is_empty()
                && !key.entity_id.is_empty()
                && self.lookup(key).is_none(),
        )
    }
    pub fn changes(&self, source: &str, batch: &[SourceFence]) -> Result<Vec<SourceFence>> {
        let mut changes = Vec::new();
        let mut seen = HashSet::new();
        for f in batch {
            ensure(
                f.entity.library <= i64::MAX as u64
                    && f.source_delete_seq <= i64::MAX as u64
                    && !f.entity.entity_id.contains('\0')
                    && !f.entity.entity_instance.contains('\0'),
            )?;
            ensure(
                f.source_instance == source
                    && !f.entity.entity_id.is_empty()
                    && seen.insert(&f.entity),
            )?;
            if let Some((old, _)) = self.0.get(&f.entity) {
                if old == f {
                    continue;
                }
                ensure(
                    old.source_delete_seq < f.source_delete_seq
                        && (!old.ever_public || f.ever_public),
                )?;
            }
            changes.push(f.clone());
        }
        Ok(changes)
    }
    pub fn apply(&mut self, changes: Vec<SourceFence>, epoch: DeletionEpoch) {
        self.0
            .extend(changes.into_iter().map(|f| (f.entity.clone(), (f, epoch))));
    }
}
