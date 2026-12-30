//! The runtime owns the Catalog exclusively. The opaque publication travels
//! with the durable pending delta or the final generation switch, never Begin.
use super::*;

impl Disk {
    fn check_meta(&self, files: &index::VerifiedFiles) -> R<()> {
        let meta = files
            .file_path(Path::new("meta.json"))
            .ok_or(Error::Corrupt)?;
        require(file_hash(&meta)? == self.meta)
    }

    pub(super) fn verified_files(
        &self,
        path: &Path,
        payload: Option<&str>,
    ) -> R<Arc<index::VerifiedFiles>> {
        let files = index::VerifiedFiles::pin(path, self.inode, &self.files)?;
        self.check_meta(&files)?;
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
pub struct BaseDocuments(index::Spool);

impl BaseDocuments {
    pub fn visit(&self, visit: impl FnMut(Doc) -> R<()>) -> R<()> {
        self.0.visit(visit)
    }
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
    pub fn base_documents(
        &self,
        generation: &str,
        revision: u64,
        sequence: u64,
    ) -> R<BaseDocuments> {
        let s = self.lock()?;
        require(
            s.m.active.as_deref() == Some(generation) && s.m.rev == revision && s.m.seq == sequence,
        )?;
        let active = s.m.gens.get(generation).ok_or(Error::Corrupt)?;
        Ok(BaseDocuments(self.spool(active, &s.m.log, &s.deleted)?))
    }

    pub fn open_for_reprojection(root: &Path, owner: &str, schema: &str) -> R<(Self, Readback)> {
        let catalog = Self::open_inner(root, owner, schema, None, true)?;
        let proof = catalog.readback_mode(|_| {}, true)?.ok_or(Error::Corrupt)?;
        {
            let state = catalog.lock()?;
            let generation = state.m.gens.get(&proof.generation).ok_or(Error::Corrupt)?;
            if let Some(kb) = &proof.kb {
                let path = catalog.dir(generation)?.join("work_kb");
                require(generation.kb_disk.as_ref() == Some(&KbDisk::capture(&path)?))?;
                WorkKbHandle::open_readonly(
                    &path,
                    &kb.tuple(&proof.generation, proof.revision, proof.sequence),
                )?;
            }
            catalog.recheck_publication(&state, generation, &proof)?;
        }
        Ok((catalog, proof))
    }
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
            let engine = Arc::new(Engine::open_recovered(
                &online,
                g.clone(),
                s.m.rev,
                s.m.seq,
            )?);
            let kb = self.mount(&s.m, &g, &online, None)?;
            require(proof.kb.is_some() == kb.is_some())?;
            // Only the writer follows future commits at this path.
            let writer = index::open_mmap(&proof.path)?;
            self.recheck_publication(&s, generation, proof)?;
            s.index = Some(writer);
            s.pins.push((g, Arc::downgrade(&engine)));
            s.engine = Some(engine);
            self.install_reader(&mut s, kb);
        }
        require(proof.kb.is_some() == s.kb.is_some())
    }
    fn recheck_publication(&self, s: &Inner, generation: &Generation, proof: &Readback) -> R<()> {
        let catalog = index::VerifiedFiles::pin(&self.root, s.m.root, &BTreeMap::new())?;
        let dir = catalog.directory_path();
        let verify = |name: &str, digest: &str| {
            catalog.verify_cold_member(name, node(&dir.join(name), false)?, |path| {
                require(file_hash(path)? == digest)
            })
        };
        let manifest = verify("active.json", &s.stamp)?;
        let fence = verify(&s.m.fence, &s.m.checksum)?;
        generation
            .disk
            .as_ref()
            .ok_or(Error::Corrupt)?
            .check_meta(&proof.files)?;
        self.recheck_parts(generation)?;
        catalog.check_member("active.json", &manifest)?;
        catalog.check_member(&s.m.fence, &fence)?;
        catalog.check(&self.root)?;
        // The online reader already uses these descriptors. Recheck the named
        // Tantivy files after all hashing, immediately before installing it.
        proof.check_files()
    }
    fn recheck_parts(&self, generation: &Generation) -> R<()> {
        let dir = self.dir(generation)?;
        let files = index::VerifiedFiles::pin(&dir, generation.inode, &BTreeMap::new())?;
        let root = files.directory_path();
        let mut checked = Vec::new();
        for (number, part) in generation.parts.iter().enumerate() {
            let name = format!("{number}.json");
            let stamp = files.verify_cold_member(&name, part.inode, |path| {
                part.check(&root.join(&name))?;
                require(file_hash(path)? == hex(&part.base_sha.unwrap_or(part.sha)))
            })?;
            checked.push((name, stamp));
            if let Some(side) = &part.companion {
                let stamp = files.verify_cold_member(&side.name, side.inode, |path| {
                    side.path(&root)?;
                    require(file_hash(path)? == side.sha)
                })?;
                checked.push((side.name.clone(), stamp));
            }
        }
        // Catch changes during the final pass without keeping a descriptor for
        // every member or using metadata in place of the byte checks.
        for (name, stamp) in checked {
            files.check_member(&name, &stamp)?;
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
    pub fn readback_with(&self, phase: impl FnMut(&'static str)) -> R<Option<Readback>> {
        self.readback_mode(phase, false)
    }
    fn readback_mode(
        &self,
        mut phase: impl FnMut(&'static str),
        base_only: bool,
    ) -> R<Option<Readback>> {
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
        } else if let Some(identity) = t.kb.as_ref().filter(|_| !base_only) {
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

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use serde_json::json;

    struct Fixture(PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    impl Fixture {
        fn recover() -> (Self, Catalog, Readback) {
            let path = std::env::temp_dir()
                .canonicalize()
                .unwrap()
                .join(nonce().unwrap());
            fs::create_dir(&path).unwrap();
            let fixture = Self(path);
            let owner = "c".repeat(64);
            let schema = "d".repeat(64);
            let rid = "0".repeat(32);
            let writer = Catalog::open(&fixture.0, &owner, &schema).unwrap();
            writer
                .begin(Begin {
                    v: 1,
                    rid: rid.clone(),
                    budget_ms: 5000,
                    gen: "g".into(),
                    parent: None,
                    base_seq: 0,
                    owner: owner.clone(),
                    schema: schema.clone(),
                })
                .unwrap();
            let rows = vec![serde_json::from_value(json!({
                "key": {"kind": "song", "id": "song1"}, "library": "lib",
                "instance": "i", "name": "title", "version": "unknown",
                "aliases": [], "genres": [], "edges": []
            }))
            .unwrap()];
            let sha = batch_hash(&rows).unwrap();
            writer
                .batch(Batch {
                    v: 1,
                    rid: rid.clone(),
                    budget_ms: 5000,
                    tx: "g".into(),
                    part: 0,
                    sha256: hex(&sha),
                    rows,
                })
                .unwrap();
            writer.arm_publication(hash(b"publication")).unwrap();
            writer
                .publish(Publish {
                    v: 1,
                    rid,
                    budget_ms: 5000,
                    tx: "g".into(),
                    parent: None,
                    through: 0,
                    counts: vec![1, 0, 0],
                    digest: digest(&[sha]),
                })
                .unwrap();
            drop(writer);
            let (catalog, proof) =
                Catalog::open_for_recovery(&fixture.0, &owner, &schema, None, None).unwrap();
            (fixture, catalog, proof.unwrap())
        }
    }

    #[test]
    fn final_publication_check_rejects_base_digest_mismatch() {
        let (_fixture, catalog, proof) = Fixture::recover();
        let s = catalog.lock().unwrap();
        let mut generation = s.m.gens[&proof.generation].clone();
        catalog
            .recheck_publication(&s, &generation, &proof)
            .unwrap();
        generation.parts[0].base_sha = Some([0; 32]);
        assert_eq!(
            catalog.recheck_publication(&s, &generation, &proof),
            Err(Error::Conflict)
        );
    }

    #[test]
    fn final_publication_check_rejects_unbound_index_files() {
        let (fixture, catalog, mut proof) = Fixture::recover();
        let s = catalog.lock().unwrap();
        let generation = &s.m.gens[&proof.generation];
        catalog.recheck_publication(&s, generation, &proof).unwrap();

        // Identical bytes from a separate directory do not bind the Reader
        // to the installed generation.
        let other = fixture.0.join("other");
        fs::create_dir(&other).unwrap();
        for name in generation.disk.as_ref().unwrap().files.keys() {
            fs::copy(proof.path.join(name), other.join(name)).unwrap();
        }
        let disk = Disk::capture(&other, "other".into()).unwrap();
        proof.files = disk.verified_files(&other, None).unwrap();
        assert_eq!(
            catalog.recheck_publication(&s, generation, &proof),
            Err(Error::Corrupt)
        );
    }
}
