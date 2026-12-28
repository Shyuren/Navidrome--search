//! The runtime owns the Catalog exclusively. The opaque publication travels
//! with the durable pending delta or the final generation switch, never Begin.
use super::*;

pub struct Readback {
    pub generation: String,
    pub revision: u64,
    pub sequence: u64,
    pub publication: String,
    pub parts: Vec<[u8; 32]>,
    pub kb: Option<KbIdentity>,
    files: Arc<index::VerifiedFiles>,
    path: PathBuf,
}
impl Readback {
    pub fn visit_documents(
        &self,
        visit: impl FnMut(Doc) -> Result<(), index::DocumentError>,
    ) -> Result<(), index::DocumentError> {
        let index = self
            .files
            .open(&self.path)
            .map_err(|_| index::DocumentError::Reader)?;
        let result = index::visit_documents(&index, visit);
        drop(index);
        self.files
            .check(&self.path)
            .map_err(|_| index::DocumentError::Reader)?;
        self.files.cool();
        result
    }
    pub(crate) fn check_files(&self) -> R<()> {
        self.files.check(&self.path)
    }
}

impl Catalog {
    /// Admit the recovered reader only after the independent Shadow pass.
    pub fn admit_reader(&self, proof: &Readback) -> R<()> {
        let mut s = self.lock()?;
        require(
            s.m.active.as_ref() == Some(&proof.generation)
                && s.m.rev == proof.revision
                && s.m.seq == proof.sequence,
        )?;
        let generation = s.m.gens.get(&proof.generation).ok_or(Error::Corrupt)?;
        require(self.disk(generation)? == proof.path)?;
        proof.check_files()?;
        if s.index.is_none() {
            let online = proof.files.open(&proof.path)?;
            let g = proof.generation.clone();
            let engine = Arc::new(Engine::open(&online, g.clone(), s.m.rev, s.m.seq)?);
            let kb = self.mount(&s.m, &g, &online, None)?;
            // Only the writer follows future commits at this path.
            s.index = Some(index::open_mmap(&proof.path)?);
            s.pins.push((g, Arc::downgrade(&engine)));
            s.engine = Some(engine);
            self.install_reader(&mut s, kb);
        }
        require(proof.kb.is_some() == s.kb.is_some())?;
        proof.check_files()
    }
    pub fn arm_publication(&self, manifest: String) -> R<()> {
        self.lock()?.next_publication = Some(manifest);
        Ok(())
    }
    pub fn select_snapshot(&self, hook: Option<Arc<dyn KbSnapshot>>) -> R<()> {
        let mut guard = self.lock()?;
        if let Some(h) = &hook {
            h.identity().validate()?;
            let mut all = self.snapshots.lock().map_err(bad)?;
            all.retain(|old| old.identity() != h.identity());
            all.push(h.clone());
        }
        if guard.index.is_some()
            && guard.kb.is_none()
            && guard.m.active.is_some()
            && guard.active_identity().is_some()
        {
            self.reload(&mut guard)?;
        }
        *self.hook.lock().map_err(bad)? = hook;
        Ok(())
    }
    /// Reject stale/reused stage data before a non-abortable publish intent.
    pub fn verify_candidate(
        &self,
        gen: &str,
        chain: &str,
        counts: &[u64],
        kb: Option<KbIdentity>,
    ) -> R<()> {
        let s = self.lock()?;
        let t = s.m.gens.get(gen).ok_or(Error::Conflict)?;
        require(t.state == State::Building && t.digest() == chain && t.kb == kb)?;
        let spool = self.spool(t, &s.m.log, &s.deleted)?;
        spool.validate(counts)?;
        self.replacement_fences(&s.m, &spool, &mut s.deleted.clone())
    }
    pub fn readback(&self) -> R<Option<Readback>> {
        self.readback_with(|_| {})
    }
    pub fn readback_with(&self, mut phase: impl FnMut(&'static str)) -> R<Option<Readback>> {
        phase("active");
        let s = self.lock()?;
        let Some(g) = &s.m.active else {
            return Ok(None);
        };
        let t = s.m.gens.get(g).ok_or(Error::Corrupt)?;
        phase("parts");
        self.visit_parts(t, |_| Ok(()))?;
        phase("checksum");
        let disk = t.disk.as_ref().ok_or(Error::Corrupt)?;
        let path = self.disk(t)?;
        let files = index::VerifiedFiles::pin(&path, disk.inode, &disk.files)?;
        let meta = files
            .file_path(Path::new("meta.json"))
            .ok_or(Error::Corrupt)?;
        require(hash(&fs::read(meta).map_err(bad)?) == disk.meta)?;
        let index = files.open(&path)?;
        let metadata = index.load_metas().map_err(bad)?;
        require(metadata.schema == index.schema())?;
        files.check_crc(&index, &metadata)?;
        if let Some(last) = s.m.log.last().filter(|d| d.gen == *g) {
            require(metadata.payload == Some(hash(&serde_json::to_vec(&**last).map_err(bad)?)))?;
        }
        drop(index);
        files.check(&path)?;
        phase("kb_reader");
        if s.index.is_some() {
            require(t.kb.is_some() == s.kb.is_some())?;
        } else if let Some(identity) = &t.kb {
            require(
                self.snapshots
                    .lock()
                    .map_err(bad)?
                    .iter()
                    .any(|hook| hook.identity() == *identity),
            )?;
        }
        phase("publication");
        Ok(Some(Readback {
            generation: g.clone(),
            revision: s.m.rev,
            sequence: s.m.seq,
            publication: s.m.publication.clone().ok_or(Error::Corrupt)?,
            parts: t.parts.iter().map(|p| p.sha).collect(),
            kb: t.kb.clone(),
            files,
            path,
        }))
    }
}

/// Deterministic synchronous cut points, scoped to the caller's writer thread.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Boundary {
    BeginSaved,
    FileSynced,
    PartSaved,
    PartRegistered,
    PartMoved,
    Temp,
    Flush,
    Sync,
    Rename,
    FenceStart,
    FenceEnd,
    Update,
    Updated,
    Build,
    Built,
    Pending,
    Durable,
    Verify,
    Verified,
}
thread_local! {static CUT:std::cell::Cell<Option<Boundary>>=const{std::cell::Cell::new(None)};}
#[doc(hidden)]
pub fn cut_at(point: Option<Boundary>) {
    cut_with_observer(point, || {});
}
thread_local! {static OBSERVE: std::cell::Cell<fn()> = const { std::cell::Cell::new(|| {}) };}
/// Snapshot disk before unwinding any writer or transaction guard.
#[doc(hidden)]
pub fn cut_with_observer(point: Option<Boundary>, observe: fn()) {
    OBSERVE.set(observe);
    CUT.set(point)
}
pub(super) fn boundary(point: Boundary) {
    if CUT.get() == Some(point) {
        CUT.set(None);
        OBSERVE.replace(|| {})();
        std::panic::resume_unwind(Box::new(point));
    }
}
