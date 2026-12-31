use super::*;
use sqlite::Db;
use std::path::Path;

pub struct Outbox {
    db: Db,
}
#[derive(Serialize, Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub position: Position,
    pub applied: u64,
    pub visible: WireSeq,
    pub digest: String,
}
/// The coordinator holds the publishing lease. verify must re-probe source,
/// journal owner and binding, and on readback check reader lease, shadow and
/// deletion edges against the supplied checkpoint.
pub trait Coordinator {
    fn recover(&mut self, stage: &StagedDelta) -> Result<Position>;
    fn verify(&mut self, checkpoint: &Checkpoint, readback: bool) -> Result<()>;
    fn apply(&mut self, canonical_frame: &[u8], digest: &str) -> Result<Receipt>;
}
fn json(t: &impl Serialize) -> Result<String> {
    String::from_utf8(encode(t)?).map_err(|_| Error::Invalid)
}
fn parse<T: serde::de::DeserializeOwned>(s: &str) -> Result<T> {
    serde_json::from_str(s).map_err(|_| Error::Storage)
}
impl Outbox {
    /// The path is reserved for a single owner and source, never the media DB.
    pub fn open(path: &Path, baseline: &Checkpoint) -> Result<Self> {
        Self::open_traced(path, baseline, false, |_| {})
    }
    pub(crate) fn open_traced(
        path: &Path,
        baseline: &Checkpoint,
        exact: bool,
        mut phase: impl FnMut(&'static str),
    ) -> Result<Self> {
        baseline.validate_missing()?;
        phase("open");
        let store = Self::connect(path)?;
        store.db.transaction(|| {
            phase("baseline");
            let inserted = store
                .db
                .query("SELECT 1 FROM checkpoint WHERE singleton=1", &[])?
                .is_empty();
            if inserted {
                store
                    .db
                    .query("INSERT INTO checkpoint VALUES(1,?)", &[&json(baseline)?])?;
            } else if !exact
                || store.db.baseline_hash()? != digest(baseline)?
                || store.overlay()?.is_some()
            {
                let current = store.current()?;
                if current.proof.scope != baseline.proof.scope
                    || !store.attests(&current, || current.same_exclusions(baseline))?
                    || (exact && current != *baseline)
                {
                    return Err(Error::Conflict);
                }
            }
            if exact {
                phase("pending");
                store.idle()?;
            }
            Ok(())
        })?;
        Ok(store)
    }
    pub(crate) fn existing(path: &Path) -> Result<Self> {
        if !path.is_file() {
            return Err(Error::Storage);
        }
        Self::connect(path)
    }
    fn connect(path: &Path) -> Result<Self> {
        let db = Db::open(path, false)?;
        db.query("PRAGMA synchronous=FULL", &[])?;
        let store = Self { db };
        const SCHEMA: [&str; 5] = [
            "CREATE TABLE IF NOT EXISTS scan_progress(singleton INTEGER PRIMARY KEY CHECK(singleton=1), body TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS checkpoint(
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), body BLOB NOT NULL)",
            "CREATE TABLE IF NOT EXISTS outbox(
                digest TEXT PRIMARY KEY, expected BLOB, candidate BLOB,
                events BLOB, albums BLOB, state TEXT, receipt BLOB, frame BLOB, removed BLOB)",
            "CREATE UNIQUE INDEX IF NOT EXISTS one_pending ON outbox(state) WHERE state='pending'",
            "CREATE TABLE IF NOT EXISTS fences(identity TEXT PRIMARY KEY,reason TEXT NOT NULL)",
        ];
        store.db.transaction(|| {
            for sql in SCHEMA {
                store.db.query(sql, &[])?;
            }
            Ok(())
        })?;
        Ok(store)
    }
    fn idle(&self) -> Result<()> {
        if self
            .db
            .one("SELECT count(*) FROM outbox WHERE state='pending'")?
            != "0"
        {
            return Err(Error::Pending);
        }
        Ok(())
    }
    fn overlay(&self) -> Result<Option<String>> {
        Ok(self
            .db
            .query("SELECT body FROM scan_progress WHERE singleton=1", &[])?
            .pop()
            .map(|mut row| row.remove(0)))
    }
    fn apply_overlay(&self, mut cp: Checkpoint) -> Result<Checkpoint> {
        cp.validate_missing()?;
        if let Some(body) = self.overlay()? {
            let (key, scan, checksum): (String, String, String) = parse(&body)?;
            if scan.is_empty() || key != cp.progress_key()? || checksum != digest(&(&key, &scan))? {
                return Err(Error::Conflict);
            }
            cp.proof.scan = scan;
        }
        Ok(cp)
    }
    pub(crate) fn advance(
        &self,
        key: &str,
        scan: &str,
        verify: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        self.db.transaction(|| {
            self.idle()?;
            verify()?;
            self.db.query(
                "INSERT OR REPLACE INTO scan_progress VALUES(1,?)",
                &[&json(&(key, scan, digest(&(key, scan))?))?],
            )?;
            Ok(())
        })
    }
    fn replace(&self, cp: &Checkpoint) -> Result<()> {
        cp.validate_missing()?;
        self.db.query("DELETE FROM scan_progress", &[])?;
        self.db
            .query("UPDATE checkpoint SET body=?", &[&json(cp)?])?;
        Ok(())
    }
    // Zero-event batches can advance private rows and watermarks without a
    // new shadow. Only the last committed candidate can attest that change.
    pub(crate) fn attests(&self, cp: &Checkpoint, baseline: impl FnOnce() -> bool) -> Result<bool> {
        let mut rows = self.db.query(
            "SELECT candidate FROM outbox WHERE state='done' ORDER BY rowid DESC LIMIT 1",
            &[],
        )?;
        match rows.pop() {
            Some(row) => Ok(cp.matches_evidence(parse(&row[0])?)),
            None => Ok(baseline()),
        }
    }
    pub(crate) fn matches_shadow(&self, id: &str, inline: Option<&str>) -> Result<bool> {
        self.idle()?;
        // Compare the exact verified bytes when available, avoiding a second
        // digest. Large checkpoints still use the streaming blob reader.
        if let Some(body) = inline {
            let rows = self.db.query(
                "SELECT 1 FROM checkpoint WHERE singleton=1 AND CAST(body AS BLOB)=CAST(? AS BLOB)",
                &[body],
            )?;
            return Ok(!rows.is_empty());
        }
        Ok(self.db.baseline_hash()? == id)
    }
    pub(crate) fn reuse(&self, cp: Checkpoint) -> Result<Checkpoint> {
        // Even an exact shadow hash may be stale after a zero-event batch.
        if !self.attests(&cp, || true)? {
            return Err(Error::Conflict);
        }
        self.apply_overlay(cp)
    }
    pub(crate) fn activate_baseline(&self, held: &Checkpoint, baseline: &Checkpoint) -> Result<()> {
        self.db.transaction(|| {
            if self.current()? != *held || self.pending()?.is_some() {
                return Err(Error::Conflict);
            }
            self.replace(baseline)?;
            Ok(())
        })
    }
    pub fn current(&self) -> Result<Checkpoint> {
        self.apply_overlay(parse(
            &self
                .db
                .one("SELECT body FROM checkpoint WHERE singleton=1")?,
        )?)
    }
    pub fn fences(&self) -> Result<BTreeSet<Identity>> {
        self.db
            .query("SELECT identity FROM fences", &[])?
            .iter()
            .map(|r| parse(&r[0]))
            .collect()
    }
    pub(crate) fn copy_fences(&self, target: &Self) -> Result<()> {
        if self.db.one("PRAGMA quick_check")? != "ok" {
            return Err(Error::Storage);
        }
        let rows = self.db.query("SELECT identity,reason FROM fences", &[])?;
        target.db.transaction(|| {
            for row in rows {
                let id: Identity = parse(&row[0])?;
                if json(&id)? != row[0] || row[1].is_empty() {
                    return Err(Error::Storage);
                }
                target.fence(&id, &row[1])?;
            }
            Ok(())
        })
    }
    pub fn fenced(&self, identity: &Identity) -> Result<bool> {
        Ok(!self
            .db
            .query(
                "SELECT identity FROM fences WHERE identity=?",
                &[&json(identity)?],
            )?
            .is_empty())
    }
    pub fn fence_count(&self) -> Result<usize> {
        self.db
            .one("SELECT count(*) FROM fences")?
            .parse()
            .map_err(|_| Error::Storage)
    }
    fn guard(&self, old: &Checkpoint) -> Result<()> {
        if self.current()? != *old || old.frozen || old.disabled {
            return Err(Error::Conflict);
        }
        if self
            .db
            .one("SELECT count(*) FROM outbox WHERE state='pending'")?
            != "0"
        {
            return Err(Error::Pending);
        }
        Ok(())
    }
    fn fence(&self, id: &Identity, reason: &str) -> Result<()> {
        self.db.query(
            "INSERT OR IGNORE INTO fences VALUES(?,?)",
            &[&json(id)?, reason],
        )?;
        Ok(())
    }
    fn freeze(
        &self,
        old: &Checkpoint,
        reason: &str,
        disabled: bool,
        removed: &BTreeSet<Identity>,
    ) -> Result<()> {
        self.db.transaction(|| {
            self.guard(old)?;
            let mut cp = old.clone();
            cp.frozen = true;
            cp.disabled = disabled;
            cp.reason = reason.into();
            // Conservatively close the whole generation (including incoming and
            // outgoing neighbours) before exposing a rebuild request.
            if disabled && reason != "partial_library" {
                for r in &old.rows {
                    self.fence(&r.identity, reason)?
                }
            }
            for id in removed {
                self.fence(id, "removed")?
            }
            self.replace(&cp)?;
            Ok(())
        })
    }
    pub fn poll(
        &self,
        old: &Checkpoint,
        source: &mut impl Source,
        policy: &Policy,
        now: i64,
    ) -> Result<StagedDelta> {
        self.poll_scanned(old, source, policy, now, None)
    }
    pub(crate) fn poll_scanned(
        &self,
        old: &Checkpoint,
        source: &mut impl Source,
        policy: &Policy,
        now: i64,
        scan_result: Option<Result<Scan>>,
    ) -> Result<StagedDelta> {
        self.guard(old)?;
        if !now
            .checked_sub(old.last_full_inventory_at)
            .is_some_and(|age| (0..INVENTORY_SECONDS).contains(&age))
        {
            return Err(Error::InventoryDue);
        }
        let cancel = source.cancellation();
        self.stage(old, policy, &cancel, |scan, removed| {
            let s = scan_result.unwrap_or_else(|| {
                source.scan_incremental(old.lower()?, &Arc::new(old.proof.missing_keys.clone()))
            })?;
            *scan = s.scan.clone();
            let mut suspected = BTreeSet::new();
            let result = old
                .incremental(s, policy, &mut suspected, &cancel)
                .inspect_err(|e| {
                    if matches!(
                        e,
                        Error::Isolation(..)
                            | Error::Closure
                            | Error::MissingSongArtist
                            | Error::MissingAlbumArtist
                            | Error::CrossLibrary
                    ) {
                        source.isolation_error(e)
                    }
                });
            if suspected.is_empty() {
                return result;
            }
            let pair = InventoryPair::read(source, policy)?;
            if pair.removed(old)? != suspected {
                return Err(Error::Inventory);
            }
            *scan = pair.first.proof.scan.clone();
            *removed = suspected;
            // Fence confirmed missing slots and put the complete surviving group.
            old.full(pair, removed, now)
        })
    }
    /// This independent entry always performs two full enumerations. The full
    /// rows themselves cover every surviving upsert, including late arrivals.
    pub fn inventory(
        &self,
        old: &Checkpoint,
        source: &mut impl Source,
        policy: &Policy,
        now: i64,
        approved: BTreeSet<Identity>,
    ) -> Result<StagedDelta> {
        self.guard(old)?;
        self.stage(old, policy, &source.cancellation(), |scan, removed| {
            let pair = InventoryPair::read(source, policy)?;
            *scan = pair.first.proof.scan.clone();
            // Never fence caller-supplied IDs on a failed or oversized scan.
            *removed = pair.removed(old)?;
            if *removed != approved {
                return Err(Error::Inventory);
            }
            // Standalone inventory has no incremental evidence for a partial key.
            let keys: BTreeSet<_> = removed.iter().map(Identity::key).collect();
            if pair
                .first
                .rows
                .iter()
                .any(|r| keys.contains(&r.identity.key()))
            {
                return Err(Error::Limit("partial_library"));
            }
            old.full(pair, removed, now)
        })
    }
    fn stage(
        &self,
        old: &Checkpoint,
        policy: &Policy,
        cancel: &Cancellation,
        read: impl FnOnce(&mut String, &mut BTreeSet<Identity>) -> Result<Checkpoint>,
    ) -> Result<StagedDelta> {
        cancel.check()?;
        let mut removed = BTreeSet::new();
        let mut scan = old.proof.scan.clone();
        let mut albums = old
            .rows
            .iter()
            .filter(|r| r.identity.kind == "album")
            .map(|r| r.identity.id.clone())
            .collect();
        let result = (|| {
            if old.policy_digest != digest(policy)? {
                return Err(Error::Name);
            }
            let mut new = read(&mut scan, &mut removed)?;
            if policy.m6.is_some() {
                let hidden = |cp: &Checkpoint| {
                    cp.rows
                        .iter()
                        .filter(|r| !r.state.public())
                        .map(|r| (r.identity.clone(), r.manual))
                        .collect::<BTreeSet<_>>()
                };
                if hidden(old) != hidden(&new)
                    || new
                        .rows
                        .iter()
                        .filter(|r| !r.manual && !r.state.public())
                        .count()
                        != 5
                {
                    return Err(Error::Name);
                }
            }
            let existing: BTreeSet<_> = old.rows.iter().map(|r| &r.identity).collect();
            let mut private_addition = false;
            for r in &new.rows {
                cancel.check()?;
                if !existing.contains(&r.identity) {
                    if self.fenced(&r.identity)? {
                        return Err(Error::Conflict);
                    }
                    private_addition |= r.state == isolation::State::P;
                }
            }
            // A new WAL private song has no wire representation. Only after
            // classification, membership, counts and fences are proven does
            // it require a fresh inventory. Existing state transitions fail.
            if private_addition
                && old.proof.scope.source_kind == SourceKind::Db
                && policy.m6.is_none()
                && new.last_full_inventory_at == old.last_full_inventory_at
            {
                return Err(Error::InventoryDue);
            }
            new.index(cancel)?;
            let changed = old
                .signatures
                .keys()
                .chain(new.signatures.keys())
                .filter(|k| old.signatures.get(*k) != new.signatures.get(*k))
                .cloned()
                .collect();
            albums = delta::affected(old, &new, &changed);
            StagedDelta::build(old, new, removed.clone(), cancel)
        })();
        let stage = match result {
            Ok(s) => s,
            Err(e) => {
                let reason = match e {
                    Error::Name | Error::Isolation(..) => "isolation",
                    Error::Scope => "scope",
                    Error::Unauthorized => {
                        self.freeze(old, "authorization", false, &BTreeSet::new())?;
                        return Err(e);
                    }
                    Error::Forbidden => {
                        self.freeze(old, "forbidden", true, &BTreeSet::new())?;
                        return Err(e);
                    }
                    Error::Limit(reason) => reason,
                    _ => return Err(e),
                };
                // WAL can hit the closure cap before classification. Until a
                // rebuild, unexamined rows may include an isolation change.
                let disabled = matches!(
                    reason,
                    "isolation" | "scope" | "partial_library" | "closure"
                ) || !removed.is_empty();
                self.freeze(old, reason, disabled, &removed)?;
                return Err(Error::CandidateRequired(Box::new(CandidateRequired {
                    reason,
                    scan,
                    affected_albums: albums,
                    disabled,
                })));
            }
        };
        cancel.check()?;
        self.record_stage(&stage)?;
        Ok(stage)
    }
    pub(crate) fn processed_rebind(&self, id: &str) -> Result<Option<String>> {
        let prefix = format!(r#"{{"id":"{id}","#);
        self.db.query("SELECT albums FROM outbox WHERE state='done' AND substr(albums,1,length(?1))=?1 LIMIT 1", &[&prefix])?
            .first()
            .map(|row| parse::<RebindBatch>(&row[0]).map(|batch| batch.seal))
            .transpose()
    }
    pub(crate) fn record_stage(&self, stage: &StagedDelta) -> Result<()> {
        self.db.transaction(|| {
            self.guard(&stage.expected)?;
            for id in &stage.removed {
                self.fence(id, "removed")?
            }
            self.db.query(
                "INSERT OR REPLACE INTO outbox VALUES(?,?,?,?,?,'pending',NULL,?,?)",
                &[
                    &stage.digest,
                    &digest(&stage.expected)?,
                    &if stage.rebind.is_some() {
                        String::new()
                    } else {
                        json(&stage.checkpoint)?
                    },
                    &json(&stage.events)?,
                    &match &stage.rebind {
                        Some(rebind) => json(rebind)?,
                        None => json(&stage.affected_albums)?,
                    },
                    &stage.frame,
                    &json(&stage.removed)?,
                ],
            )?;
            Ok(())
        })
    }
    pub fn pending(&self) -> Result<Option<StagedDelta>> {
        let rows = self.db.query(
            "SELECT digest, expected, candidate, events, albums, frame, removed
             FROM outbox WHERE state='pending'",
            &[],
        )?;
        let Some(r) = rows.first() else {
            return Ok(None);
        };
        let old = self.current()?;
        if (r[1] != digest(&old)? && r[1] != json(&old)?) || old.disabled || old.frozen {
            return Err(Error::Conflict);
        }
        if r[4].starts_with('{') {
            let stage = StagedDelta::rebind(&old, parse(&r[4])?)?;
            if r[0] != stage.digest
                || !r[2].is_empty()
                || r[3] != json(&stage.events)?
                || r[5] != stage.frame
                || r[6] != json(&stage.removed)?
            {
                return Err(Error::Conflict);
            }
            return Ok(Some(stage));
        }
        let mut cp: Checkpoint = parse(&r[2])?;
        cp.validate_missing()?;
        cp.position = old.position.clone();
        let cancel = Cancellation::default();
        cp.index(&cancel)?;
        let mut s = StagedDelta::build(&old, cp, parse(&r[6])?, &cancel)?;
        let ids: BTreeSet<_> = s.checkpoint.rows.iter().map(|r| &r.identity).collect();
        let removed: BTreeSet<_> = old
            .rows
            .iter()
            .filter(|r| !ids.contains(&r.identity))
            .map(|r| r.identity.clone())
            .collect();
        for id in &removed {
            if !self.fenced(id)? {
                return Err(Error::Conflict);
            }
        }
        if removed != s.removed
            || r[0] != s.digest
            || r[2] != json(&s.checkpoint)?
            || r[3] != json(&s.events)?
            || r[4] != json(&s.affected_albums)?
            || r[5] != s.frame
        {
            return Err(Error::Conflict);
        }
        // Replay the actual durable bytes, after comparing them with the rebuilt frame.
        s.frame.clone_from(&r[5]);
        Ok(Some(s))
    }
    pub fn dispatch(&self, coordinator: &mut impl Coordinator) -> Result<Checkpoint> {
        self.db.transaction(|| {
            let s = self.pending()?.ok_or(Error::Conflict)?;
            match self.apply(coordinator, &s) {
                Err(
                    e @ (Error::Binding | Error::Scope | Error::Forbidden | Error::Unauthorized),
                ) => {
                    let mut cp = s.expected.clone();
                    cp.frozen = true;
                    cp.disabled = true;
                    let reason = if e == Error::Binding {
                        "binding"
                    } else {
                        "authorization"
                    };
                    cp.reason = reason.into();
                    self.replace(&cp)?;
                    Ok(Err(Error::CandidateRequired(Box::new(CandidateRequired {
                        reason,
                        scan: s.checkpoint.proof.scan,
                        affected_albums: s.affected_albums,
                        disabled: true,
                    }))))
                }
                Ok(cp) => Ok(Ok(cp)),
                Err(e) => Err(e),
            }
        })?
    }
    fn apply(&self, coordinator: &mut impl Coordinator, s: &StagedDelta) -> Result<Checkpoint> {
        let current = coordinator.recover(s)?;
        if current != s.expected.position && current != s.checkpoint.position {
            return Err(Error::Conflict);
        }
        coordinator.verify(&s.expected, false)?;
        let expected = Receipt {
            position: s.checkpoint.position.clone(),
            applied: s.events.len() as u64,
            visible: s.checkpoint.position.wire()?,
            digest: s.digest.clone(),
        };
        if !s.events.is_empty() && coordinator.apply(s.frame.as_bytes(), &s.digest)? != expected {
            return Err(Error::Receipt);
        }
        coordinator.verify(&s.checkpoint, true)?;
        self.db.query(
            "UPDATE outbox SET state='done',receipt=? WHERE digest=? AND state='pending'",
            &[&json(&expected)?, &s.digest],
        )?;
        if s.rebind.is_some() {
            self.db.query(
                "UPDATE outbox SET candidate=? WHERE digest=?",
                &[&json(&s.checkpoint)?, &s.digest],
            )?;
        }
        self.db.query(
            "UPDATE outbox SET candidate='' WHERE state='done' AND digest<>? AND substr(albums,1,1)='{' AND candidate<>''",
            &[&s.digest],
        )?;
        self.replace(&s.checkpoint)?;
        Ok(s.checkpoint.clone())
    }
}

impl Checkpoint {
    // Scan progress and freeze state are maintained by the Outbox.
    pub(crate) fn matches_evidence(&self, mut evidence: Self) -> bool {
        evidence.proof.scan.clone_from(&self.proof.scan);
        evidence.frozen = self.frozen;
        evidence.disabled = self.disabled;
        evidence.reason.clone_from(&self.reason);
        evidence == *self
    }
}
