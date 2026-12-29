//! The runtime owns the Catalog exclusively. The opaque publication travels
//! with the durable pending delta or the final generation switch, never Begin.
use super::*;

impl Disk {
    pub(super) fn verified_files(
        &self,
        path: &Path,
        payload: Option<&str>,
    ) -> R<Arc<index::VerifiedFiles>> {
        let files = index::VerifiedFiles::pin(path, self.inode, &self.files)?;
        let meta = files
            .file_path(Path::new("meta.json"))
            .ok_or(Error::Corrupt)?;
        require(file_hash(&meta)? == self.meta)?;
        let index = files.open(path)?;
        let metadata = index.load_metas().map_err(bad)?;
        require(metadata.schema == index.schema())?;
        if let Some(tag) = payload {
            require(metadata.payload.as_deref() == Some(tag))?;
        }
        files.check_crc(&index, &metadata)?;
        drop(index);
        files.check(path)?;
        Ok(files)
    }
}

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
            // Shadow comparison can run long after visit_parts. Rehash the
            // immutable inputs at admission, even if size and mtime match.
            self.recheck_parts(generation)?;
            if let Some(observe) = AFTER_PART_RECHECK.take() {
                observe();
            }
            let online = proof.files.open(&proof.path)?;
            let g = proof.generation.clone();
            let engine = Arc::new(Engine::open(&online, g.clone(), s.m.rev, s.m.seq)?);
            let kb = self.mount(&s.m, &g, &online, None)?;
            require(proof.kb.is_some() == kb.is_some())?;
            // Only the writer follows future commits at this path.
            let writer = index::open_mmap(&proof.path)?;
            proof.check_files()?;
            // The first pass released its per-part descriptors before the
            // reader and KB were opened. Rehash companions before installing.
            self.recheck_companions(generation)?;
            s.index = Some(writer);
            s.pins.push((g, Arc::downgrade(&engine)));
            s.engine = Some(engine);
            self.install_reader(&mut s, kb);
        }
        require(proof.kb.is_some() == s.kb.is_some())
    }
    fn recheck_parts(&self, generation: &Generation) -> R<()> {
        let dir = self.dir(generation)?;
        // Bound the descriptor count independently of the number of parts.
        for (number, part) in generation.parts.iter().enumerate() {
            let name = format!("{number}.json");
            part.check(&dir.join(&name))?;
            let mut nodes = BTreeMap::from([(name.clone(), part.inode)]);
            if let Some(side) = &part.companion {
                side.path(&dir)?;
                nodes.insert(side.name.clone(), side.inode);
            }
            let files = index::VerifiedFiles::pin(&dir, generation.inode, &nodes)?;
            let digest =
                |name: &str| file_hash(&files.file_path(Path::new(name)).ok_or(Error::Corrupt)?);
            require(digest(&name)? == hex(&part.base_sha.unwrap_or(part.sha)))?;
            if let Some(side) = &part.companion {
                require(digest(&side.name)? == side.sha)?;
            }
            files.check(&dir)?;
        }
        Ok(())
    }
    fn recheck_companions(&self, generation: &Generation) -> R<()> {
        let mut companions = generation
            .parts
            .iter()
            .filter_map(|p| p.companion.as_ref())
            .peekable();
        if companions.peek().is_none() {
            return Ok(());
        }
        let dir = self.dir(generation)?;
        let files = index::VerifiedFiles::pin(&dir, generation.inode, &BTreeMap::new())?;
        let root = files.directory_path();
        let mut checked = Vec::new();
        for side in companions {
            side.path(&root)?;
            let stamp = files.verify_cold_member(&side.name, side.inode, |path| {
                require(file_hash(path)? == side.sha)
            })?;
            checked.push((&side.name, stamp));
        }
        // Catch changes during the final pass without keeping a descriptor for
        // every companion or using metadata in place of the byte checks.
        for (name, stamp) in checked {
            files.check_member(name, &stamp)?;
        }
        files.check(&dir)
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
        let payload =
            s.m.log
                .last()
                .filter(|d| d.gen == *g)
                .map(|last| json_hash(&**last))
                .transpose()?;
        let files = disk.verified_files(&path, payload.as_deref())?;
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

type PartRecheckObserver = Box<dyn FnOnce()>;
thread_local! {
    static AFTER_PART_RECHECK: std::cell::Cell<Option<PartRecheckObserver>> = const {
        std::cell::Cell::new(None)
    };
}
/// Observe the end of the first admission pass on this thread without cutting recovery.
#[doc(hidden)]
pub fn observe_after_part_recheck(observe: impl FnOnce() + 'static) {
    AFTER_PART_RECHECK.replace(Some(Box::new(observe)));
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
