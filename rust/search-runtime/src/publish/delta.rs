use super::*;
impl PublishAuthority {
    pub(super) fn outbox(&self, cp: &Checkpoint, create: bool) -> Result<Outbox> {
        let path = self.root.join(format!(
            "outbox-{}",
            hash(cp.position.generation.as_bytes())
        ));
        ensure(create || path.is_file())?;
        let out = if create {
            checked(Outbox::open_traced(&path, cp, true, |code| {
                self.trace.phase("publish.outbox", code)
            }))?
        } else {
            checked(Outbox::existing(&path))?
        };
        if create {
            File::open(&self.root)?.sync_all()?;
        }
        Ok(out)
    }
    pub fn checkpoint(&self) -> Result<Checkpoint> {
        let live = self.rebuild_checkpoint()?;
        ensure(!live.disabled && !live.frozen)?;
        Ok(live)
    }
    // A frozen generation remains evidence for deletion catch-up only.
    pub(super) fn rebuild_checkpoint(&self) -> Result<Checkpoint> {
        let m = self.active()?.ok_or(Invalid)?;
        let (cp, shadow) = stream::load(&self.root, &m.shadow_digest)?;
        let out = self.outbox(&cp, false)?;
        ensure(checked(out.pending())?.is_none())?;
        self.live(&m, cp, &out, shadow.inline())
    }
    fn live(
        &self,
        m: &Manifest,
        cp: Checkpoint,
        out: &Outbox,
        inline: Option<&str>,
    ) -> Result<Checkpoint> {
        let live = if checked(out.matches_shadow(&m.shadow_digest, inline))? {
            checked(out.reuse(cp))?
        } else {
            checked(cp.validate_missing())?;
            let live = checked(out.current())?;
            ensure(
                live.proof.scope == cp.proof.scope
                    && live.position == cp.position
                    && live.binding == cp.binding
                    && live.deletion_epoch == cp.deletion_epoch
                    && live.policy_version == cp.policy_version
                    && docs(&live).eq(docs(&cp))
                    && live.policy_digest == cp.policy_digest,
            )?;
            if cp.policy_version.starts_with("m6-") {
                let hidden = |cp: &Checkpoint| {
                    cp.rows
                        .iter()
                        .filter(|r| !r.state.public())
                        .map(|r| (r.identity.clone(), r.manual, r.state))
                        .collect::<Vec<_>>()
                };
                ensure(hidden(&live) == hidden(&cp))?;
            }
            ensure(checked(out.attests(&live, || live.matches_evidence(cp)))?)?;
            live
        };
        ensure(!live.disabled || live.frozen)?;
        self.validate_scope_and_rows(&live)?;
        ensure(stamp(&live)? == m.stamp)?;
        Ok(live)
    }
    // Compatibility entry for callers that need an owned checkpoint back.
    // The online worker retains only PollCursor between cycles.
    pub fn poll(
        &mut self,
        source: &mut impl sync::Source,
        policy: &Policy,
        now: i64,
    ) -> sync::Result<Checkpoint> {
        let mut cp = self.checkpoint().map_err(|_| sync::Error::Conflict)?;
        if !cp.matches_policy(policy) {
            // Preserve durable freeze semantics for explicit policy transitions.
            let out = self.outbox(&cp, false).map_err(|_| sync::Error::Storage)?;
            out.poll(&cp, source, policy, now)?;
            return Err(sync::Error::Binding);
        }
        let mut cursor = self
            .poll_cursor(&cp, policy, &source.cancellation())
            .map_err(|_| sync::Error::Binding)?;
        match self.poll_inner(&mut cursor, source, policy, now, Some(&cp))? {
            Some(changed) => Ok(changed),
            None => {
                cp.proof.scan = cursor.window.scan;
                Ok(cp)
            }
        }
    }
    pub fn inventory(
        &mut self,
        source: &mut impl sync::Source,
        policy: &Policy,
        now: i64,
        removed: BTreeSet<Identity>,
    ) -> Result<Checkpoint> {
        let cp = self.checkpoint()?;
        // Wire v1 has no event for deleting a never-public member. Install
        // the verified inventory at the same wire sequence, with a new epoch.
        if policy.m6.is_none()
            && !removed.is_empty()
            && cp
                .rows
                .iter()
                .filter(|r| removed.contains(&r.identity))
                .all(|r| r.public.is_none())
        {
            let pair = checked(sync::InventoryPair::read(source, policy))?;
            ensure(checked(pair.removed(&cp))? == removed)?;
            let generation = digest(&(&cp.position, &removed, &pair.passes().0.proof))?;
            let c = self.stage_owned(generation, pair, policy, now)?;
            let b = private(&self.root, c.base.as_ref().ok_or(Invalid)?)?.bundle;
            self.full(c, b, || Ok(()))?;
            return self.checkpoint();
        }
        let out = self.outbox(&cp, false)?;
        checked(out.inventory(&cp, source, policy, now, removed))?;
        self.dispatch(&out)
    }
    pub(crate) fn resume_outbox(&self, shadow: Option<Checkpoint>) -> Result<Option<Checkpoint>> {
        let Some(m) = self.active()? else {
            return Ok(None);
        };
        let cp = match shadow {
            Some(cp) => cp,
            None => self.shadow(&m)?,
        };
        let out = self.outbox(&cp, false)?;
        if checked(out.pending())?.is_some() {
            self.dispatch(&out)?;
            return self.rebuild_checkpoint().map(Some);
        }
        let live = self.live(&m, cp, &out, None)?;
        if live.reason == REBUILD {
            let cp = self.shadow(&m)?;
            self.activate_baseline(&cp, &out)?;
            return Ok(Some(cp));
        }
        Ok(Some(live))
    }
    pub(crate) fn reprojection_checkpoint(&self, shadow: Checkpoint) -> Result<Checkpoint> {
        let manifest = self.active()?.ok_or(Invalid)?;
        let outbox = self.outbox(&shadow, false)?;
        ensure(checked(outbox.pending())?.is_none())?;
        let live = self.live(&manifest, shadow, &outbox, None)?;
        self.validate(&live)?;
        Ok(live)
    }
    pub(super) fn activate_baseline(&self, cp: &Checkpoint, out: &Outbox) -> Result<()> {
        let m = self.active()?.ok_or(Invalid)?;
        let p = self.intent(&m)?;
        ensure(
            matches!(p.body, Body::Publish { .. })
                && self.shadow(&m)? == *cp
                && self.control.inspect(|l| l.receipt(&p))?? == Some(p.receipt()),
        )?;
        self.validate(cp)?;
        checked(out.activate_baseline(&Self::held(cp), cp))
    }
    pub(super) fn dispatch(&self, out: &Outbox) -> Result<Checkpoint> {
        checked(self.dispatch_checked(out))
    }
    pub(super) fn dispatch_checked(&self, out: &Outbox) -> sync::Result<Checkpoint> {
        let cp = out.dispatch(&mut Adapter(self, None, out))?;
        hit(Cut::Acked);
        Ok(cp)
    }
    /// A retry must match the complete canonical Outbox record, including
    /// source, private shadow, prior position, and the exact v1 bytes.
    pub fn retry(&self, s: &StagedDelta) -> Result<sync::Receipt> {
        let m = self.active()?.ok_or(Invalid)?;
        let id = digest(s)?;
        let historical: Manifest =
            serde_json::from_slice(&fs::read(self.root.join(format!("batch-{id}")))?)?;
        let src = private(&self.root, &historical)?;
        ensure(
            src.batch == Some(id)
                && stamp(&s.checkpoint)? == historical.stamp
                && historical.stamp.source_instance == m.stamp.source_instance
                && historical.stamp.owner_fingerprint == m.stamp.owner_fingerprint,
        )?;
        let p = self.intent(&historical)?;
        ensure(self.control.inspect(|l| l.receipt(&p))?? == Some(p.receipt()))?;
        self.evidence(&m)?;
        receipt(s)
    }
    fn delta(&self, s: &StagedDelta) -> Result<sync::Receipt> {
        let m = self.active()?.ok_or(Invalid)?;
        if stamp(&s.checkpoint)? == m.stamp {
            return self.retry(s);
        }
        ensure(
            stamp(&s.expected)? == m.stamp && s.expected.proof.scope == s.checkpoint.proof.scope,
        )?;
        let mut src = private(&self.root, &m)?;
        let mut projector = None;
        let mut events = s.events.clone();
        for event in &mut events {
            event.seq = next(event.seq)?;
            for d in event.doc.iter_mut().flatten() {
                let instance = d.instance.clone();
                if d.key.kind == Kind::Song
                    && src
                        .bundle
                        .as_ref()
                        .is_some_and(|bundle| bundle.sealed.is_some())
                {
                    d.instance.clone_from(&d.key.id);
                }
                let current = s
                    .rebind
                    .as_ref()
                    .map(|batch| batch.hot.projection(d))
                    .transpose()
                    .map_err(|_| Invalid)?
                    .flatten();
                let projected = match current {
                    Some(projection) => Some(projection),
                    None => checked(self.catalog.hot_binding(&m.stamp.generation, d))?,
                };
                if let Some(projected) = projected {
                    projected.apply(d);
                } else {
                    if projector.is_none() {
                        projector = Some((
                            verifier(&src.bundle)?,
                            src.bundle
                                .as_ref()
                                .map(|b| b.mount(&self.root))
                                .transpose()?,
                        ));
                    }
                    let (verifier, kb) = projector.as_ref().ok_or(Invalid)?;
                    project(verifier, kb, d, |code| {
                        self.trace.phase("publish.project", code)
                    })?;
                }
                d.instance = instance;
            }
        }
        if let Some(bundle) = &src.bundle {
            bundle.recheck()?;
        }
        src.scope = s.checkpoint.proof.clone();
        src.batch = Some(digest(s)?);
        src.rebind_delta.clone_from(&s.rebind);
        let body = Body::Delta {
            gen: m.stamp.generation,
            rev: m.stamp.physical_revision.0,
            from: next(m.stamp.visible_seq.0)?,
            events,
        };
        self.publish(&s.checkpoint, src, body, m.chain_digest, s.removed.clone())?;
        receipt(s)
    }
}
fn receipt(s: &StagedDelta) -> Result<sync::Receipt> {
    Ok(sync::Receipt {
        position: s.checkpoint.position.clone(),
        visible: checked(s.checkpoint.position.wire())?,
        applied: s.events.len() as u64,
        digest: s.digest.clone(),
    })
}
struct Adapter<'a>(&'a PublishAuthority, Option<StagedDelta>, &'a Outbox);
impl sync::Coordinator for Adapter<'_> {
    fn recover(&mut self, s: &StagedDelta) -> sync::Result<Position> {
        self.1 = Some(s.clone());
        let m = self
            .0
            .active()
            .map_err(|_| sync::Error::Conflict)?
            .ok_or(sync::Error::Conflict)?;
        Ok(self
            .0
            .shadow(&m)
            .map_err(|_| sync::Error::Conflict)?
            .position)
    }
    fn verify(&mut self, cp: &Checkpoint, readback: bool) -> sync::Result<()> {
        let check = || -> Result<()> {
            let m = self.0.active()?.ok_or(Invalid)?;
            let stage = self.1.as_ref().ok_or(Invalid)?;
            if readback || stamp(cp)? == m.stamp {
                self.0.validate(cp)?;
                let shadow = self.0.shadow(&m)?;
                checked(cp.validate_missing())?;
                checked(shadow.validate_missing())?;
                // pending() rebuilt the candidate and checked its digest against
                // the durable stage. Only zero-event readback skips publication.
                let exclusions_ok = if readback {
                    cp.same_exclusions(&shadow)
                        || (stage.events.is_empty() && cp == &stage.checkpoint)
                } else {
                    checked(self.2.attests(cp, || cp.same_exclusions(&shadow)))?
                };
                ensure(
                    stamp(cp)? == m.stamp
                        && exclusions_ok
                        && cp.proof.scope == shadow.proof.scope
                        && docs(cp).eq(docs(&shadow)),
                )?;
                self.0.evidence(&m)?;
            } else {
                self.0.retry(stage)?;
            }
            Ok(())
        };
        check().map_err(|_| sync::Error::Conflict)?;
        if readback {
            hit(Cut::Ack);
        }
        Ok(())
    }
    fn apply(&mut self, frame: &[u8], digest: &str) -> sync::Result<sync::Receipt> {
        let s = self.1.as_ref().ok_or(sync::Error::Conflict)?;
        if frame != s.frame.as_bytes() || digest != s.digest {
            return Err(sync::Error::Conflict);
        }
        self.0.delta(s).map_err(|_| sync::Error::Receipt)
    }
}

// Only in-process, under this writer's owner lease. Cold starts always verify
// the contents first. ctime catches in-place writes even with restored mtime.
#[derive(PartialEq, Eq)]
pub(crate) struct Mark(u64, u64, u64, i64, i64, i64, i64);
fn mark(path: &Path) -> Result<Mark> {
    use std::os::unix::fs::MetadataExt;
    let m = fs::symlink_metadata(path)?;
    ensure(m.is_file() || m.is_dir())?;
    Ok(Mark(
        m.dev(),
        m.ino(),
        m.len(),
        m.mtime(),
        m.mtime_nsec(),
        m.ctime(),
        m.ctime_nsec(),
    ))
}
type Files = std::collections::BTreeMap<PathBuf, Mark>;
fn collect(path: &Path, files: &mut Files) -> Result<()> {
    files.insert(path.into(), mark(path)?);
    if path.is_dir() {
        for entry in fs::read_dir(path)? {
            collect(&entry?.path(), files)?
        }
    }
    Ok(())
}
// A caller cannot mint a cursor from an arbitrary same-stamp checkpoint.
pub struct VerifiedCheckpoint {
    cp: Checkpoint,
    owner: std::sync::Weak<CoordinatorControl>,
    files: Files,
    db: Mark,
    pub(super) base_only: bool,
}
impl VerifiedCheckpoint {
    pub fn needs_reprojection(&self) -> bool {
        self.base_only
    }
    pub(super) fn into_reprojection(
        self,
        writer: &PublishAuthority,
        manifest: &Manifest,
    ) -> Result<Checkpoint> {
        let path = writer.root.join(format!(
            "outbox-{}",
            hash(manifest.stamp.generation.as_bytes())
        ));
        ensure(
            self.base_only
                && self.owner.ptr_eq(&Arc::downgrade(&writer.control))
                && stamp(&self.cp)? == manifest.stamp
                && self.files == PublishAuthority::files_mode(&writer.root, manifest, true)?
                && self.db == mark(&path)?,
        )?;
        Ok(self.cp)
    }
    pub fn checkpoint(&self) -> &Checkpoint {
        &self.cp
    }
    pub fn into_cursor(
        self,
        writer: &PublishAuthority,
        policy: &Policy,
        cancel: &sync::Cancellation,
    ) -> Result<(Checkpoint, PollCursor)> {
        ensure(!self.base_only && self.owner.ptr_eq(&Arc::downgrade(&writer.control)))?;
        let cursor = writer.poll_cursor(&self.cp, policy, cancel)?;
        ensure(cursor.db == self.db && cursor.files == self.files)?;
        Ok((self.cp, cursor))
    }
}
pub struct PollCursor {
    owner: std::sync::Weak<CoordinatorControl>,
    manifest: Manifest,
    files: Files,
    path: PathBuf,
    db: Mark,
    window: sync::Window,
}
impl PublishAuthority {
    pub(crate) fn files(root: &Path, m: &Manifest) -> Result<Files> {
        Self::files_mode(root, m, false)
    }
    pub(crate) fn files_mode(root: &Path, m: &Manifest, base_only: bool) -> Result<Files> {
        let mut files = Files::new();
        for path in [
            "index".to_string(),
            "control".to_string(),
            m.source_digest.clone(),
            m.shadow_digest.clone(),
            format!("intent-{}", digest(m)?),
        ] {
            collect(&root.join(path), &mut files)?;
        }
        if let Some(b) = private(root, m)?.bundle.filter(|_| !base_only) {
            b.recheck()?;
            for path in [
                b.bindings(),
                b.path.join("CURRENT"),
                b.snapshot_root().join("CURRENT"),
                b.public(),
            ] {
                collect(&path, &mut files)?;
            }
        }
        Ok(files)
    }
    fn current_route(&self, m: &Manifest, scope: &sync::Scope) -> Result<()> {
        ensure((self.probe)(scope) && self.control.snapshot().stamp.as_ref() == Some(&m.stamp))?;
        self.control.inspect(|l| {
            ensure(
                l.active.as_ref() == Some(m)
                    && !l.route.blocked
                    && l.pending.is_none()
                    && l.pending_stage().is_none()
                    && l.auth == scope.authorization_epoch
                    && l.deletion == m.stamp.deletion_epoch,
            )
        })?
    }
    pub(super) fn poll_cursor(
        &self,
        cp: &Checkpoint,
        policy: &Policy,
        cancel: &sync::Cancellation,
    ) -> Result<PollCursor> {
        let manifest = self.active()?.ok_or(Invalid)?;
        ensure(stamp(cp)? == manifest.stamp)?;
        self.current_route(&manifest, &cp.proof.scope)?;
        let path = self.root.join(format!(
            "outbox-{}",
            hash(cp.position.generation.as_bytes())
        ));
        let db = mark(&path)?;
        let files = Self::files(&self.root, &manifest)?;
        let window = checked(cp.window(policy, cancel))?;
        Ok(PollCursor {
            owner: Arc::downgrade(&self.control),
            manifest,
            path,
            files,
            db,
            window,
        })
    }
    pub fn current_checkpoint(&self) -> Result<VerifiedCheckpoint> {
        self.verified(self.checkpoint()?)
    }
    pub(crate) fn verified(&self, cp: Checkpoint) -> Result<VerifiedCheckpoint> {
        self.verified_mode(cp, false)
    }
    pub(crate) fn verified_mode(
        &self,
        cp: Checkpoint,
        base_only: bool,
    ) -> Result<VerifiedCheckpoint> {
        let m = self.active()?.ok_or(Invalid)?;
        let files = Self::files_mode(&self.root, &m, base_only)?;
        let path = self.root.join(format!(
            "outbox-{}",
            hash(cp.position.generation.as_bytes())
        ));
        Ok(VerifiedCheckpoint {
            cp,
            base_only,
            files,
            db: mark(&path)?,
            owner: Arc::downgrade(&self.control),
        })
    }
    pub fn check_cursor(&self, c: &PollCursor) -> sync::Result<()> {
        if !c.owner.ptr_eq(&Arc::downgrade(&self.control)) {
            return Err(sync::Error::Conflict);
        }
        if mark(&c.path).map_err(|_| sync::Error::Storage)? != c.db {
            return Err(sync::Error::Storage);
        }
        self.current_route(&c.manifest, &c.window.scope)
            .map_err(|_| sync::Error::Conflict)?;
        if Self::files(&self.root, &c.manifest).map_err(|_| sync::Error::Binding)? != c.files {
            return Err(sync::Error::Binding);
        }
        Ok(())
    }
    pub fn poll_incremental(
        &mut self,
        c: &mut PollCursor,
        source: &mut impl sync::Source,
        policy: &Policy,
        now: i64,
    ) -> sync::Result<Option<VerifiedCheckpoint>> {
        self.poll_inner(c, source, policy, now, None)?
            .map(|cp| self.verified(cp).map_err(|_| sync::Error::Binding))
            .transpose()
    }
    fn poll_inner(
        &mut self,
        c: &mut PollCursor,
        source: &mut impl sync::Source,
        policy: &Policy,
        now: i64,
        held: Option<&Checkpoint>,
    ) -> sync::Result<Option<Checkpoint>> {
        use sync::Error;
        let cancel = source.cancellation();
        cancel.check()?;
        self.check_cursor(c)?;
        if !c.window.matches(policy)? {
            return Err(Error::Binding);
        }
        if !now
            .checked_sub(c.window.last_full)
            .is_some_and(|age| (0..sync::INVENTORY_SECONDS).contains(&age))
        {
            return Err(Error::InventoryDue);
        }

        let out = Outbox::existing(&c.path)?;
        let scan = source.scan_incremental(c.window.lower, &c.window.missing_keys);
        cancel.check()?;
        self.check_cursor(c)?;
        if let Ok(s) = &scan {
            // Classification errors fall through to normal staging so the
            // existing freeze and fence semantics remain authoritative.
            if c.window.unchanged(s, policy, &cancel) == Ok(true) {
                self.check_cursor(c)?;
                // Hold the control read gate through COMMIT, excluding epoch,
                // deletion, route and publication changes.
                self.control
                    .inspect(|l| {
                        if l.active.as_ref() != Some(&c.manifest)
                            || l.pending.is_some()
                            || l.pending_stage().is_some()
                            || l.route.blocked
                            || l.auth != c.window.scope.authorization_epoch
                            || l.deletion != c.manifest.stamp.deletion_epoch
                        {
                            return Err(Error::Conflict);
                        }
                        out.advance(&c.window.key, &s.scan, || {
                            cancel.check()?;
                            if mark(&c.path).map_err(|_| Error::Storage)? != c.db {
                                return Err(Error::Storage);
                            }
                            Ok(())
                        })
                    })
                    .map_err(|_| Error::Conflict)??;
                c.window.scan.clone_from(&s.scan);
                c.db = mark(&c.path).map_err(|_| Error::Storage)?;
                self.check_cursor(c)?;
                return Ok(None);
            }
        }
        {
            let loaded;
            let cp = match held {
                Some(cp) => cp,
                None => {
                    loaded = self.checkpoint().map_err(|_| Error::Conflict)?;
                    &loaded
                }
            };
            out.poll_scanned(cp, source, policy, now, Some(scan))?;
        }
        self.dispatch_checked(&out).map(Some)
    }
}
