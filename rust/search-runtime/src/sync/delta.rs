use super::*;
use wire::{Delta, Event, Message, Op};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct RebindBatch {
    pub id: String,
    pub seal: String,
    pub hot: search_sidecar::store::HotBindings,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct StagedDelta {
    pub expected: Checkpoint,
    pub checkpoint: Checkpoint,
    /// Local sequence numbers. frame contains their checked v1 conversion.
    pub events: Vec<Event>,
    pub affected_albums: BTreeSet<String>,
    pub digest: String,
    pub frame: String,
    pub removed: BTreeSet<Identity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rebind: Option<RebindBatch>,
}
fn grouped<'a>(
    rows: &'a [Member],
    cancel: &Cancellation,
    changed: &BTreeSet<String>,
) -> Result<BTreeMap<String, Vec<&'a Doc>>> {
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for row in rows {
        cancel.check()?;
        if let Some(d) = &row.public {
            let key = row.identity.key();
            if changed.contains(&key) {
                groups.entry(key).or_default().push(d)
            }
        }
    }
    Ok(groups)
}
impl Checkpoint {
    pub(super) fn index(&mut self, cancel: &Cancellation) -> Result<()> {
        self.signatures.clear();
        self.dependencies.clear();
        for group in self
            .rows
            .chunk_by(|a, b| a.identity.kind == b.identity.kind && a.identity.id == b.identity.id)
        {
            let docs: Vec<_> = group.iter().filter_map(|m| m.public.as_ref()).collect();
            if docs.is_empty() {
                continue;
            }
            let k = group[0].identity.key();
            cancel.check()?;
            let links = docs
                .iter()
                .flat_map(|d| &d.edges)
                .map(|e| format!("{}:{}", isolation::kind(e.to.kind), e.to.id))
                .collect();
            self.dependencies.insert(k.clone(), links);
            self.signatures.insert(k, digest(&docs)?);
        }
        Ok(())
    }
    pub(super) fn incremental(
        &self,
        s: Scan,
        policy: &Policy,
        suspected: &mut BTreeSet<Identity>,
        cancel: &Cancellation,
    ) -> Result<Self> {
        self.validate_missing()?;
        s.verify()?;
        if s.before != self.proof.scope {
            return Err(Error::Scope);
        }
        if s.rows.len() > MAX_CLOSURE {
            return Err(Error::Limit("closure"));
        }
        let mut new = self.clone();
        let mut merged: BTreeMap<_, _> = std::mem::take(&mut new.rows)
            .into_iter()
            .map(|r| (r.identity.slot(), r))
            .collect();
        let mut seen = BTreeSet::new();
        for row in s.rows {
            cancel.check()?;
            if row.updated_at < self.lower()? {
                continue;
            }
            new.updated_at = new.updated_at.max(row.updated_at);
            let r = policy.detailed(&s.before.source_key, row)?;
            let slot = r.identity.slot();
            if !seen.insert(slot.clone()) {
                return Err(Error::Drift);
            }
            if let Some(old) = merged.get(&slot) {
                if old.identity != r.identity || old.state != r.state || old.manual != r.manual {
                    return Err(Error::Name);
                }
                if old.updated_at > r.updated_at {
                    return Err(Error::Drift);
                }
            } else if r.state != isolation::State::V
                && !(s.before.source_kind == SourceKind::Db
                    && policy.m6.is_none()
                    && r.state == isolation::State::P)
            {
                return Err(Error::Name);
            }
            merged.insert(slot, r);
        }
        // Legacy counts require inventory only after scope and row validation.
        cancel.check()?;
        let missing = self
            .proof
            .missing_counts
            .as_ref()
            .ok_or(Error::InventoryDue)?;
        // Each touched physical key supplies all its library memberships.
        // A missing slot requires independent proof before it can be fenced.
        let touched: BTreeSet<_> = seen.iter().map(|(_, key)| key).collect();
        let lower = self.lower()?;
        let mut absent = false;
        for (slot, old) in &merged {
            cancel.check()?;
            if seen.contains(slot) {
                continue;
            }
            if touched.contains(&slot.1) {
                suspected.insert(old.identity.clone());
            } else if old.updated_at >= lower {
                absent = true;
            }
        }
        if !suspected.is_empty() {
            return Err(Error::Inventory);
        }
        // A physical drop cannot identify the deleted key from a partial page.
        // Reconcile both passes before publishing a replacement.
        let prior = self.proof.authoritative_counts.with_missing(missing)?;
        let total = s.authoritative_counts;
        if total.song < prior.song || total.album < prior.album || total.artist < prior.artist {
            return Err(Error::InventoryDue);
        }
        new.rows = merged.into_values().collect();
        new.rows.sort_by(|a, b| a.identity.cmp(&b.identity));
        isolation::project(&mut new.rows, policy, true)?;
        let present = counts(&new.rows);
        let expected = present.with_missing(missing)?;
        // Unseen additions may offset window deletions even at equal totals.
        if absent || expected != total {
            return Err(Error::InventoryDue);
        }
        new.proof = proof(s.before, present, s.scan, &new.rows)?;
        new.proof
            .missing_counts
            .clone_from(&self.proof.missing_counts);
        new.proof.missing_keys.clone_from(&self.proof.missing_keys);
        Ok(new)
    }
    pub(super) fn lower(&self) -> Result<i64> {
        self.updated_at
            .checked_sub(LOOKBACK_SECONDS * SECOND)
            .ok_or(Error::Invalid)
    }
    pub(super) fn full(
        &self,
        pair: InventoryPair,
        approved: &BTreeSet<Identity>,
        now: i64,
    ) -> Result<Self> {
        let inv = pair.first;
        let old: BTreeMap<_, _> = self.rows.iter().map(|r| (r.identity.slot(), r)).collect();
        for r in &inv.rows {
            if let Some(prev) = old.get(&r.identity.slot()) {
                if r.state != prev.state || r.manual != prev.manual || r.identity != prev.identity {
                    return Err(Error::Name);
                }
            } else if r.state != isolation::State::V {
                return Err(Error::Name);
            }
        }
        let mut new = self.clone();
        new.rows = inv.rows;
        new.proof = inv.proof;
        new.last_full_inventory_at = now;
        new.updated_at = self.updated_at.max(
            new.rows
                .iter()
                .map(|r| r.updated_at)
                .max()
                .unwrap_or(self.updated_at),
        );
        if !approved.is_empty() {
            new.deletion_epoch =
                DeletionEpoch(self.deletion_epoch.0.checked_add(1).ok_or(Error::Invalid)?)
        }
        Ok(new)
    }
}

pub(super) fn affected(
    old: &Checkpoint,
    new: &Checkpoint,
    changed: &BTreeSet<String>,
) -> BTreeSet<String> {
    let mut albums = BTreeSet::new();
    for graph in [&old.dependencies, &new.dependencies] {
        for (k, links) in graph {
            if changed.contains(k) || !links.is_disjoint(changed) {
                for key in std::iter::once(k).chain(links) {
                    if let Some(id) = key.strip_prefix("album:") {
                        albums.insert(id.into());
                    }
                }
            }
        }
    }
    albums
}

#[derive(Serialize)]
struct Body<'a> {
    gen: &'a str,
    rev: u64,
    from: u64,
    events: &'a [Event],
}
fn limit(n: usize, max: usize, reason: &'static str) -> Result<()> {
    if n > max {
        return Err(Error::Limit(reason));
    }
    Ok(())
}
pub(crate) fn frame(old: &Position, events: &[Event], digest: &str) -> Result<String> {
    if events.is_empty() {
        return Ok(String::new());
    }
    limit(events.len(), MAX_EVENTS, "events")?;
    limit(encode(&events)?.len(), MAX_FRAME - 2048, "event_bytes")?;
    let mut events = events.to_vec();
    for e in &mut events {
        e.seq = e.seq.checked_add(1).ok_or(Error::Invalid)?
    }
    let from = events[0].seq;
    let rev = old.physical_rev.0;
    limit(
        encode(&Body {
            gen: &old.generation,
            rev,
            from,
            events: &events,
        })?
        .len(),
        MAX_FRAME - 256,
        "body_bytes",
    )?;
    let msg = Message::Delta(Delta {
        v: 1,
        rid: digest[..32].into(),
        budget_ms: 5000,
        gen: old.generation.clone(),
        rev,
        from,
        events,
    });
    let raw = msg.encode().map_err(|_| Error::Invalid)?;
    limit(raw.len(), MAX_FRAME, "frame_bytes")?;
    String::from_utf8(raw).map_err(|_| Error::Invalid)
}
impl StagedDelta {
    pub(crate) fn rebind(old: &Checkpoint, batch: RebindBatch) -> Result<Self> {
        let mut checkpoint = old.clone();
        let position = &mut checkpoint.position;
        let mut events = Vec::with_capacity(batch.hot.rows.len());
        for id in batch.hot.rows.keys() {
            let start = old.rows.partition_point(|row| {
                (row.identity.kind.as_str(), row.identity.id.as_str()) < ("song", id.as_str())
            });
            let docs = old.rows[start..]
                .iter()
                .take_while(|row| row.identity.kind == "song" && row.identity.id == *id)
                .filter_map(|row| row.public.clone())
                .collect::<Vec<_>>();
            if !docs.iter().any(|doc| doc.library == batch.hot.library) {
                return Err(Error::Conflict);
            }
            limit(docs.len(), MAX_DOCS, "key_docs")?;
            position.seq = position.seq.checked_add(1).ok_or(Error::Invalid)?;
            position.wire()?;
            events.push(Event {
                seq: position.seq as u64,
                key: docs[0].key.clone(),
                op: Op::Put,
                doc: Some(docs),
            });
        }
        if events.is_empty() {
            return Err(Error::Invalid);
        }
        position.logical_rev = LogicalRevision(
            position
                .logical_rev
                .0
                .checked_add(1)
                .ok_or(Error::Invalid)?,
        );
        position.physical_rev = PhysicalRevision(
            position
                .physical_rev
                .0
                .checked_add(1)
                .ok_or(Error::Invalid)?,
        );
        let digest = digest(&(&old.position, &checkpoint.position, &events, &batch))?;
        let frame = frame(&old.position, &events, &digest)?;
        Ok(Self {
            expected: old.clone(),
            checkpoint,
            events,
            affected_albums: BTreeSet::new(),
            digest,
            frame,
            removed: BTreeSet::new(),
            rebind: Some(batch),
        })
    }
    pub(super) fn build(
        old: &Checkpoint,
        mut new: Checkpoint,
        removed: BTreeSet<Identity>,
        cancel: &Cancellation,
    ) -> Result<Self> {
        let changed: BTreeSet<_> = old
            .signatures
            .keys()
            .chain(new.signatures.keys())
            .filter(|k| old.signatures.get(*k) != new.signatures.get(*k))
            .cloned()
            .collect();
        let affected_albums = affected(old, &new, &changed);
        let mut groups = grouped(&new.rows, cancel, &changed)?;
        let mut previous = grouped(&old.rows, cancel, &changed)?;
        let mut events = vec![];
        let pos = &mut new.position;
        for k in changed {
            cancel.check()?;
            let (key, op, doc) = if let Some(docs) = groups.remove(&k) {
                limit(docs.len(), MAX_DOCS, "key_docs")?;
                (
                    docs[0].key.clone(),
                    Op::Put,
                    Some(docs.into_iter().cloned().collect()),
                )
            } else {
                let docs = previous.remove(&k).ok_or(Error::Invalid)?;
                if docs.iter().any(|d| !removed.contains(&Identity::of(d))) {
                    return Err(Error::Inventory);
                }
                (docs[0].key.clone(), Op::Delete, None)
            };
            pos.seq = pos.seq.checked_add(1).ok_or(Error::Invalid)?;
            pos.wire()?;
            events.push(Event {
                seq: pos.seq as u64,
                key,
                op,
                doc,
            });
        }
        if !events.is_empty() {
            pos.logical_rev =
                LogicalRevision(pos.logical_rev.0.checked_add(1).ok_or(Error::Invalid)?);
            pos.physical_rev =
                PhysicalRevision(pos.physical_rev.0.checked_add(1).ok_or(Error::Invalid)?);
        }
        let digest = digest(&(old, &new, &events, &affected_albums))?;
        let frame = frame(&old.position, &events, &digest)?;
        Ok(Self {
            expected: old.clone(),
            checkpoint: new,
            events,
            affected_albums,
            digest,
            frame,
            removed,
            rebind: None,
        })
    }
}

#[test]
fn byte_reserves() {
    for cap in [MAX_FRAME - 2048, MAX_FRAME - 256, MAX_FRAME] {
        assert!(limit(cap, cap, "bytes").is_ok());
        assert_eq!(limit(cap + 1, cap, "bytes"), Err(Error::Limit("bytes")));
    }
}

// A touch must reproduce the complete physical group, including private
// members and original edges. The resolved public edges are derived from
// those inputs and the immutable policy, never supplied by the scan.
type Fingerprint = [u8; 32];
pub(crate) struct Window {
    groups: Vec<Fingerprint>,
    pub scope: Scope,
    pub lower: i64,
    physical_counts: Option<Counts>,
    pub missing_keys: Arc<MissingKeys>,
    policy: String,
    pub last_full: i64,
    pub scan: String,
    pub key: String,
}
fn group_hash(group: &[Member]) -> Result<Fingerprint> {
    fingerprint(&group)
}
impl Checkpoint {
    pub(crate) fn progress_key(&self) -> Result<String> {
        digest(&(
            &self.position,
            &self.binding,
            &self.deletion_epoch,
            &self.policy_digest,
            &self.proof.scope,
            &self.proof.inventory_digest,
            self.updated_at,
            self.last_full_inventory_at,
        ))
    }
    pub(crate) fn window(&self, policy: &Policy, cancel: &Cancellation) -> Result<Window> {
        self.validate_missing()?;
        if self.frozen || self.disabled || !self.matches_policy(policy) {
            return Err(Error::Binding);
        }
        let lower = self.lower()?;
        let mut groups = Vec::new();
        for group in self
            .rows
            .chunk_by(|a, b| a.identity.kind == b.identity.kind && a.identity.id == b.identity.id)
        {
            cancel.check()?;
            if group.iter().any(|r| r.updated_at >= lower) {
                let mut raw = group.to_vec();
                for r in &mut raw {
                    if let Some(d) = &mut r.public {
                        d.edges.clear()
                    }
                }
                groups.push(group_hash(&raw)?);
            }
        }
        groups.sort_unstable();
        groups.shrink_to_fit();
        Ok(Window {
            groups,
            lower,
            scope: self.proof.scope.clone(),
            // Keep legacy shadows bootable, but never infer a zero exclusion count.
            physical_counts: self
                .proof
                .missing_counts
                .as_ref()
                .map(|m| self.proof.authoritative_counts.with_missing(m))
                .transpose()?,
            missing_keys: Arc::new(self.proof.missing_keys.clone()),
            policy: self.policy_digest.clone(),
            last_full: self.last_full_inventory_at,
            scan: self.proof.scan.clone(),
            key: self.progress_key()?,
        })
    }
}
impl Window {
    pub fn matches(&self, policy: &Policy) -> Result<bool> {
        Ok(digest(policy)? == self.policy)
    }
    pub fn unchanged(&self, s: &Scan, policy: &Policy, cancel: &Cancellation) -> Result<bool> {
        s.verify()?;
        if s.before != self.scope
            || digest(policy)? != self.policy
            || s.rows.len() > MAX_CLOSURE
            || Some(&s.authoritative_counts) != self.physical_counts.as_ref()
        {
            return Ok(false);
        }
        let mut rows = Vec::new();
        for row in &s.rows {
            cancel.check()?;
            if row.updated_at >= self.lower {
                rows.push(policy.detailed(&self.scope.source_key, row.clone())?);
            }
        }
        rows.sort_unstable_by(|a, b| a.identity.cmp(&b.identity));
        let mut groups = Vec::new();
        for group in rows
            .chunk_by(|a, b| a.identity.kind == b.identity.kind && a.identity.id == b.identity.id)
        {
            groups.push(group_hash(group)?);
        }
        groups.sort_unstable();
        Ok(groups == self.groups)
    }
}
