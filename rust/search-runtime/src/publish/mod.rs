//! Single writer. Catalog.active.json selects an immutable private snapshot.
//! The journal gates visibility until both the index and that snapshot verify.
use crate::{
    control::{CoordinatorControl, Observation, ReadLease},
    fence::{InstanceRef, SourceFence},
    isolation::{Identity, Policy},
    journal::{
        self, ensure, hash, next, Body, Evidence, Invalid, Manifest, PublishIntent, Receipt, Result,
    },
    knowledge::bundle::{CandidateVerifier, Shard},
    session::SessionFence,
    sync::{self, Checkpoint, Outbox, Position, StagedDelta},
    *,
};
use search_sidecar::{
    ingest::WorkKbConfig,
    store::{base_doc, Catalog, KbIdentity, KbSnapshot, WorkKbSnapshot},
    wire::{self, Doc},
    Store,
};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};
mod compare;
mod diagnostic;
mod stream;
pub use diagnostic::{Diagnostic, Install};
#[cfg(test)]
thread_local! {pub(crate) static READER_DELAY:std::cell::Cell<u64>=const{std::cell::Cell::new(0)};}
mod delta;
pub use delta::{PollCursor, VerifiedCheckpoint};
mod hot;
pub use hot::DeltaRebind;
mod sealed;
pub use sealed::SealedBindings;
#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cut {
    Stage,
    Staged,
    Bundle,
    Checked,
    Catch,
    Caught,
    SourceSaved,
    IntentSynced,
    IntentSaved,
    Private,
    Written,
    Intent,
    Writing,
    Synced,
    Prepared,
    Receipt,
    Received,
    Ack,
    Acked,
    Rollback,
    Replayed,
    Switch,
    Switched,
    Recover,
    Reconcile,
    Recovered,
}
#[cfg(test)]
thread_local! {static CUT:std::cell::Cell<Option<Cut>>=const{std::cell::Cell::new(None)};}
pub(crate) fn hit(_point: Cut) {
    #[cfg(test)]
    if CUT.get() == Some(_point) {
        CUT.set(None);
        tests::capture();
        std::panic::resume_unwind(Box::new(_point));
    }
}
pub(crate) fn checked<T, E>(x: std::result::Result<T, E>) -> Result<T> {
    x.map_err(|_| Invalid)
}
fn bytes(x: &impl Serialize) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(x)?)
}
fn digest(x: &impl Serialize) -> Result<String> {
    checked(sync::digest(x))
}
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub(crate) struct Bundle {
    path: PathBuf,
    manifest: SnapshotBundle,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sealed: Option<sealed::Files>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    shared: bool,
}
impl Bundle {
    fn snapshot_root(&self) -> PathBuf {
        if self.shared {
            self.path
                .with_file_name(".public")
                .join(&self.manifest.kb_sha256)
        } else {
            self.path.clone()
        }
    }
    fn identity(&self) -> KbIdentity {
        let m = &self.manifest;
        KbIdentity {
            version: m.kb_version.clone(),
            source_instance: m.source_instance.clone(),
            bindings_digest: m.bindings_sha256.clone(),
            dictionary_digest: m.norm_version.clone(),
            format: 1,
        }
    }
    pub(crate) fn mount(&self, root: &Path) -> Result<Arc<dyn KbSnapshot>> {
        self.recheck()?;
        let path = &self.path;
        let current: serde_json::Value = serde_json::from_slice(&fs::read(path.join("CURRENT"))?)?;
        ensure(
            current["sha256"] == self.manifest.kb_sha256
                && current["kb_version"] == self.manifest.kb_version
                && (!self.shared
                    || fs::read(self.snapshot_root().join("CURRENT"))?
                        == fs::read(path.join("CURRENT"))?)
                && (self.sealed.is_some()
                    || serde_json::from_slice::<SnapshotBundle>(&fs::read(
                        path.join("bundle.json"),
                    )?)? == self.manifest),
        )?;
        let db = self.public();
        for file in [&db, &self.bindings()] {
            ensure(file.canonicalize()? == *file)?;
            for suffix in ["-wal", "-journal", "-shm"] {
                let mut name = file.as_os_str().to_owned();
                name.push(suffix);
                ensure(
                    matches!(fs::symlink_metadata(name),Err(e) if e.kind()==std::io::ErrorKind::NotFound),
                )?;
            }
        }
        checked(search_sidecar::work_kb::compatibility::check_versions(
            &db,
            &self.manifest.norm_version,
            &self.manifest.rules_version,
        ))?;
        let cfg = WorkKbConfig {
            identity: self.identity(),
            bindings: self.bindings(),
            base_socket: PathBuf::new(),
            enhanced_socket: PathBuf::new(),
        };
        Ok(Arc::new(checked(WorkKbSnapshot::open_at(
            &root.join("index"),
            &self.snapshot_root(),
            &cfg,
        ))?))
    }
}
#[derive(Serialize, Deserialize)]
pub(crate) struct Private {
    // Only rebind publications own a disposable full staging checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rebind_stage: Option<String>,
    pub(crate) bundle: Option<Bundle>,
    batch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rebind_delta: Option<sync::RebindBatch>,
    scope: sync::SourceProof,
}
pub(crate) fn load(root: &Path, id: &str) -> Result<Vec<u8>> {
    ensure(id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()))?;
    let data = fs::read(root.join(id))?;
    ensure(hash(&data) == id)?;
    Ok(data)
}
pub(crate) fn private(root: &Path, m: &Manifest) -> Result<Private> {
    Ok(serde_json::from_slice(&load(root, &m.source_digest)?)?)
}
fn stamp(cp: &Checkpoint) -> Result<ReadStamp> {
    let s = &cp.proof.scope;
    let p = &cp.position;
    Ok(ReadStamp {
        source_key: s.source_key.clone(),
        source_instance: s.source_instance.clone(),
        owner_fingerprint: s.owner_fingerprint.clone(),
        generation: p.generation.clone(),
        logical_revision: p.logical_rev,
        physical_revision: p.physical_rev,
        visible_seq: VisibleSeq(checked(p.wire())?.0),
        authorization_epoch: s.authorization_epoch,
        deletion_epoch: cp.deletion_epoch,
        policy_version: cp.policy_version.clone(),
        kb_version: cp.binding.kb_version.clone(),
        bindings_digest: cp.binding.bindings_digest.clone(),
        alias_version: cp.binding.alias_version.clone(),
    })
}
fn entity(id: &Identity) -> Result<InstanceRef> {
    Ok(InstanceRef {
        kind: match id.kind.as_str() {
            "song" => Kind::Song,
            "album" => Kind::Album,
            "artist" => Kind::Artist,
            _ => return Err(Invalid),
        },
        entity_id: id.id.clone(),
        library: checked(id.library.parse())?,
        entity_instance: id.instance.clone(),
    })
}
fn docs(cp: &Checkpoint) -> impl Iterator<Item = &Doc> {
    cp.rows.iter().filter_map(|m| m.public.as_ref())
}
fn verifier(bundle: &Option<Bundle>) -> Result<Option<sealed::Verifier>> {
    bundle
        .as_ref()
        .map(Bundle::verifier)
        .transpose()
        .map(Option::flatten)
}
fn project(
    verifier: &Option<sealed::Verifier>,
    kb: &Option<Arc<dyn KbSnapshot>>,
    d: &mut Doc,
    failed: impl Fn(&'static str),
) -> Result<()> {
    if let Some(h) = kb {
        if verifier.is_some() && d.key.kind == Kind::Song {
            d.instance.clone_from(&d.key.id);
        }
        let projection = checked(h.lookup(d)).inspect_err(|_| failed("lookup"))?;
        if let Some(check) = verifier.as_ref().filter(|_| d.key.kind == Kind::Song) {
            check
                .verify(d, &projection)
                .inspect_err(|_| failed("projection"))?;
        }
        projection.apply(d)
    }
    Ok(())
}
pub struct Candidate {
    rebind: bool,
    local: Option<search_sidecar::store::BaseDocuments>,
    staged_frozen: bool,
    sealed: String,
    cp: Checkpoint,
    base: Option<Manifest>,
}
pub struct PublishAuthority {
    pub(crate) trace: diagnostic::Trace,
    pub(crate) root: PathBuf,
    pub(crate) control: Arc<CoordinatorControl>,
    pub(crate) catalog: Arc<Catalog>,
    pub(crate) schema: String,
    pub(crate) probe: Arc<dyn Fn(&sync::Scope) -> bool + Send + Sync>,
}
impl PublishAuthority {
    /// Root is an existing empty directory for bootstrap. Probe must check
    /// live source identity, authorized libraries and epochs.
    pub fn open(
        root: &Path,
        source: journal::Source<'_>,
        schema: &str,
        bootstrap: bool,
        probe: impl Fn(&sync::Scope) -> bool + Send + Sync + 'static,
    ) -> Result<Self> {
        crate::recovery::RecoveryCoordinator::open(root, source, schema, bootstrap, probe)
    }
    pub fn binding(&self) -> Result<journal::Binding> {
        self.control.binding()
    }
    pub fn active(&self) -> Result<Option<Manifest>> {
        self.control.inspect(|l| l.active.clone())
    }
    fn validate(&self, cp: &Checkpoint) -> Result<()> {
        ensure(!cp.disabled && !cp.frozen)?;
        self.validate_scope_and_rows(cp)
    }
    fn validate_scope_and_rows(&self, cp: &Checkpoint) -> Result<()> {
        let s = &cp.proof.scope;
        let b = self.binding()?;
        ensure(
            (self.probe)(s)
                && s.source_key == b.source_key
                && s.owner_fingerprint == b.owner_fingerprint
                && s.source_instance == b.source_instance
                && s.libraries == s.observed_libraries,
        )?;
        self.control.inspect(|l| {
            ensure(s.authorization_epoch == l.auth)?;
            for m in &cp.rows {
                ensure(
                    s.libraries.contains(&m.identity.library)
                        && m.public
                            .as_ref()
                            .is_none_or(|d| Identity::of(d) == m.identity && base_doc(d) == *d),
                )?;
                l.tombstones.check(&entity(&m.identity)?)?;
            }
            Ok(())
        })?
    }
    fn session(
        &self,
        s: &ReadStamp,
        enhanced: bool,
        kb_source: Option<&str>,
        budget: &Budget,
    ) -> std::result::Result<sync::SnapshotSession, SearchError> {
        let control = self.control.clone();
        let stamp = s.clone();
        let route = control.snapshot();
        let fence = SessionFence {
            disabled: Arc::default(),
            current: Arc::new(move || {
                let now = control.snapshot();
                if *route == *now {
                    (stamp.clone(), now.routing_epoch)
                } else {
                    (
                        now.stamp.clone().unwrap_or_else(|| stamp.clone()),
                        now.routing_epoch,
                    )
                }
            }),
        };
        sync::SnapshotSession::acquire(self.catalog.clone(), fence, s, kb_source, enhanced, budget)
    }
    pub fn acquire(
        &self,
        enhanced: bool,
        budget: &Budget,
    ) -> Result<ReadLease<'_, sync::SnapshotSession>> {
        let m = self.active()?.ok_or(Invalid)?;
        let cp = self.checkpoint()?;
        self.control
            .refresh(|r| r.stamp.as_ref() == Some(&m.stamp) && (self.probe)(&cp.proof.scope))?;
        let source = self.binding_source(&m)?;
        self.control.acquire(|s| {
            ensure(s == &m.stamp)?;
            checked(self.session(s, enhanced, source.as_deref(), budget))
        })
    }
    pub fn binding_source(&self, manifest: &Manifest) -> Result<Option<String>> {
        Ok(private(&self.root, manifest)?
            .bundle
            .map(|bundle| bundle.manifest.source_instance))
    }
    pub(crate) fn evidence(&self, m: &Manifest) -> Result<Evidence<stream::VerifiedShadow>> {
        self.confirm(m, None)
    }
    fn confirm(
        &self,
        m: &Manifest,
        borrowed: Option<&Checkpoint>,
    ) -> Result<Evidence<stream::VerifiedShadow>> {
        let phase = |code| self.trace.phase("publish.readback", code);
        let disk = checked(self.catalog.readback_with(phase))?.ok_or(Invalid)?;
        self.confirm_disk(m, borrowed, disk, &mut None, false)
    }
    pub(crate) fn confirm_disk(
        &self,
        m: &Manifest,
        borrowed: Option<&Checkpoint>,
        disk: search_sidecar::store::Readback,
        recovered: &mut Option<Checkpoint>,
        base_only: bool,
    ) -> Result<Evidence<stream::VerifiedShadow>> {
        let active: Manifest = serde_json::from_str(&disk.publication)?;

        self.trace.phase("publish.shadow", "digest");
        let (cp, shadow) = if let Some(cp) = borrowed {
            (cp, stream::verify(&self.root, &m.shadow_digest, cp)?)
        } else {
            let (cp, proof) = stream::load(&self.root, &m.shadow_digest).inspect_err(|e| {
                if matches!(e, journal::Failure::Json(_)) {
                    self.trace.phase("publish.shadow", "decode")
                }
            })?;
            (&*recovered.insert(cp), proof)
        };
        self.trace.phase("publish.confirm", "source_digest");
        let private_source = load(&self.root, &m.source_digest)?;
        let src: Private = serde_json::from_slice(&private_source)?;
        self.trace.phase("publish.shadow", "scope");
        ensure(src.scope == cp.proof)?;
        let check = |ok, code| {
            self.trace.phase("publish.stamp", code);
            ensure(ok)
        };
        self.trace.phase("publish.stamp", "sequence");
        let s = stamp(cp)?;
        check(
            disk.generation == s.generation && s.generation == m.stamp.generation,
            "generation",
        )?;
        check(
            disk.revision == s.physical_revision.0
                && s.physical_revision == m.stamp.physical_revision
                && s.logical_revision == m.stamp.logical_revision,
            "revision",
        )?;
        check(
            disk.sequence == s.visible_seq.0 && s.visible_seq == m.stamp.visible_seq,
            "sequence",
        )?;
        check(
            disk.kb == src.bundle.as_ref().map(Bundle::identity)
                && s.kb_version == m.stamp.kb_version
                && s.bindings_digest == m.stamp.bindings_digest,
            "kb_identity",
        )?;
        check(
            s.alias_version == m.stamp.alias_version
                && src
                    .bundle
                    .as_ref()
                    .is_none_or(|b| b.manifest.alias_version == s.alias_version),
            "alias_version",
        )?;
        check(
            s.owner_fingerprint == m.stamp.owner_fingerprint
                && src
                    .bundle
                    .as_ref()
                    .is_none_or(|b| b.manifest.owner_fingerprint == s.owner_fingerprint),
            "owner",
        )?;
        check(s == m.stamp, "identity")?;
        self.compare_with(
            cp,
            src.bundle.as_ref().is_some_and(|b| b.sealed.is_some()),
            |visit| disk.visit_documents(visit),
        )?;
        let reader = if base_only {
            s
        } else {
            checked(self.catalog.admit_reader(&disk))?;
            self.trace.phase("publish.reader", "identity");
            let start = std::time::Instant::now();
            let session = self.session(
                &s,
                disk.kb.is_some(),
                disk.kb.as_ref().map(|kb| kb.source_instance.as_str()),
                &Budget::publication(),
            );
            self.trace
                .update(|d| d.publish_reader_acquire_ms = start.elapsed().as_millis() as u64);
            session
                .map_err(|error| {
                    self.trace.phase(
                        "publish.reader",
                        match error {
                            SearchError::Deadline => "deadline",
                            SearchError::Stale => "stale",
                            SearchError::Engine(wire::Error::Unready | wire::Error::Busy)
                            | SearchError::Cancelled => "unready",
                            _ => "identity",
                        },
                    );
                    Invalid
                })?
                .stamp()
        };
        self.trace.phase("publish.confirm", "intent");
        let intent = self.intent(m)?;
        let e = Evidence {
            active,
            latest: intent.target,
            reader,
            private_source,
            parts: disk.parts,
            shadow,
        };
        if let Some(code) = e.mismatch(m) {
            self.trace.phase("publish.confirm", code);
            return Err(Invalid);
        }
        Ok(e)
    }
    pub(crate) fn intent(&self, m: &Manifest) -> Result<PublishIntent> {
        let p: PublishIntent =
            serde_json::from_slice(&fs::read(self.root.join(format!("intent-{}", digest(m)?)))?)?;
        ensure(p.target == *m)?;
        Ok(p)
    }
    fn save(&self, name: &str, data: &[u8], intent: bool) -> Result<()> {
        let tmp = self.root.join(".writing");
        if tmp.try_exists()? {
            fs::remove_file(&tmp)?;
        }
        let mut file = File::create_new(&tmp)?;
        let (first, last) = data.split_at(data.len() / 2);
        file.write_all(first)?;
        if intent {
            hit(Cut::Writing)
        }
        file.write_all(last)?;
        file.sync_all()?;
        if intent {
            hit(Cut::IntentSynced);
        }
        fs::rename(tmp, self.root.join(name))?;
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
    fn publish(
        &self,
        cp: &Checkpoint,
        src: Private,
        body: Body,
        chain_digest: String,
        removed: BTreeSet<Identity>,
    ) -> Result<Receipt> {
        self.trace.phase("publish.prepare", "checkpoint");
        self.validate(cp)?;
        let stamp = stamp(cp)?;
        let mut fences = vec![];
        if let Some(old) = self.active()?.filter(|_| !removed.is_empty()) {
            let prior = self.shadow(&old)?;
            for id in removed {
                let member = prior
                    .rows
                    .iter()
                    .find(|m| m.identity == id)
                    .ok_or(Invalid)?;
                fences.push(SourceFence {
                    entity: entity(&id)?,
                    source_instance: stamp.source_instance.clone(),
                    source_delete_seq: stamp.physical_revision.0,
                    ever_public: member.public.is_some(),
                });
            }
        }
        hit(Cut::Private);
        self.trace.phase("publish.prepare", "source_write");
        let source_digest = digest(&src)?;
        self.save(&source_digest, &bytes(&src)?, false)?;
        hit(Cut::SourceSaved);
        self.trace.phase("publish.prepare", "shadow_write");
        let target = Manifest {
            stamp,
            source_digest,
            shadow_digest: self.save_json(cp)?,
            chain_digest,
        };
        hit(Cut::Written);
        let p = PublishIntent {
            target,
            body,
            fences,
            forward: None,
        };
        hit(Cut::Intent);
        self.trace.phase("publish.prepare", "intent");
        self.save(&format!("intent-{}", digest(&p.target)?), &bytes(&p)?, true)?;
        hit(Cut::IntentSaved);
        if let Some(batch) = src.batch {
            self.save(&format!("batch-{batch}"), &bytes(&p.target)?, false)?;
        }
        hit(Cut::Synced);
        self.trace.phase("publish.prepare", "journal");
        if let Some(r) = self.control.prepare(p)? {
            return Ok(r);
        }
        hit(Cut::Prepared);
        self.execute(Some(cp))
    }
    pub(crate) fn execute(&self, cp: Option<&Checkpoint>) -> Result<Receipt> {
        self.trace.phase("publish.apply", "pending");
        let receipt = self
            .control
            .publish_proof(
                |p| match self.apply(p, cp) {
                    Ok(e) => {
                        hit(Cut::Receipt);
                        self.trace.update(|d| d.publish_observation = "applied");
                        self.trace.phase("publish.confirm", "receipt");
                        Observation::Applied(Box::new(e), p.receipt())
                    }
                    Err(_) => {
                        self.trace.update(|d| d.publish_observation = "unknown");
                        Observation::Unknown
                    }
                },
                |code| self.trace.finish(code),
            )?
            .ok_or(Invalid)?;
        hit(Cut::Received);
        Ok(receipt)
    }
    fn apply(
        &self,
        p: &PublishIntent,
        cp: Option<&Checkpoint>,
    ) -> Result<Evidence<stream::VerifiedShadow>> {
        self.trace.phase("publish.apply", "intent");
        ensure(self.intent(&p.target)? == *p)?;
        let src = private(&self.root, &p.target)?;
        self.trace.phase("publish.apply", "scope");
        ensure((self.probe)(&src.scope.scope))?;
        self.trace.phase("publish.apply", "catalog_commit");
        checked(
            self.catalog
                .arm_publication(serde_json::to_string(&p.target)?),
        )?;
        let rid = "0".repeat(32);
        match &p.body {
            Body::Publish {
                tx,
                parent,
                through,
                counts,
                digest,
            } => {
                let reply = checked(self.catalog.publish(wire::Publish {
                    v: 1,
                    rid,
                    budget_ms: 5000,
                    tx: tx.clone(),
                    parent: parent.clone(),
                    through: *through,
                    counts: counts.clone(),
                    digest: digest.clone(),
                }))?;
                self.trace.update(|d| d.publish_catalog_applied = true);
                self.trace.phase("publish.apply", "reply_generation");
                ensure(reply.gen == *tx)?;
                self.trace.phase("publish.apply", "reply_seq");
                ensure(reply.visible == *through)?;
            }
            Body::Delta {
                gen,
                rev,
                from,
                events,
            } => {
                let count = events.len();
                let mut events = events.clone();
                if src
                    .bundle
                    .as_ref()
                    .is_some_and(|bundle| bundle.sealed.is_some())
                {
                    for doc in events
                        .iter_mut()
                        .flat_map(|event| event.doc.iter_mut().flatten())
                        .filter(|doc| doc.key.kind == Kind::Song)
                    {
                        doc.instance.clone_from(&doc.key.id);
                    }
                }
                let reply = checked(self.catalog.delta_with_bindings(
                    wire::Delta {
                        v: 1,
                        rid,
                        budget_ms: 5000,
                        gen: gen.clone(),
                        rev: *rev,
                        from: *from,
                        events,
                    },
                    src.rebind_delta.map(|batch| batch.hot),
                ))?;
                self.trace.update(|d| d.publish_catalog_applied = true);
                self.trace.phase("publish.apply", "reply_seq");
                ensure(
                    reply.applied == count as u64 && reply.visible == p.target.stamp.visible_seq.0,
                )?;
            }
        }
        self.confirm(&p.target, cp)
    }
    fn shadow(&self, m: &Manifest) -> Result<Checkpoint> {
        Ok(stream::load(&self.root, &m.shadow_digest)?.0)
    }
}
const REBUILD: &str = "awaiting_full_receipt";
mod full;
