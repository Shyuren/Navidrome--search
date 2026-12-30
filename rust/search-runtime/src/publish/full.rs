use super::*;
use crate::knowledge::bundle::{current_snapshot, Verified};

struct Mounted {
    bundle: Bundle,
    proof: Verified,
    snapshot: Arc<dyn KbSnapshot>,
}

impl PublishAuthority {
    pub fn stage(
        &self,
        generation: String,
        pair: &sync::InventoryPair,
        policy: &Policy,
        now: i64,
    ) -> Result<Candidate> {
        self.stage_owned(generation, pair.clone(), policy, now)
    }
    pub fn stage_owned(
        &self,
        generation: String,
        pair: sync::InventoryPair,
        policy: &Policy,
        now: i64,
    ) -> Result<Candidate> {
        hit(Cut::Stage);
        let base = self.active()?;
        let position = Position {
            generation,
            logical_rev: LogicalRevision(0),
            physical_rev: PhysicalRevision(0),
            seq: -1,
        };
        let binding = sync::Binding {
            kb_version: "none".into(),
            bindings_digest: hash(&[]),
            alias_version: "none".into(),
        };
        let cp = checked(Checkpoint::consume(
            pair,
            policy,
            position,
            binding,
            DeletionEpoch(0),
            now,
            base.is_some(),
        ))?;
        self.validate(&cp)?;
        if let Some(m) = &base {
            ensure(cp.proof.scope == self.shadow(m)?.proof.scope)?;
        }
        let c = self.seal(cp, base)?;
        hit(Cut::Staged);
        Ok(c)
    }
    fn seal(&self, cp: Checkpoint, base: Option<Manifest>) -> Result<Candidate> {
        let sealed = self.save_json(&(&cp, &base))?;
        let staged_frozen = base.is_some() && self.rebuild_checkpoint()?.frozen;
        Ok(Candidate {
            local: None,
            rebind: false,
            cp,
            base,
            sealed,
            staged_frozen,
        })
    }
    pub fn reproject_local(
        &mut self,
        verified: VerifiedCheckpoint,
        generation: String,
        bindings: &SealedBindings,
    ) -> Result<Receipt> {
        let base = self.active()?.ok_or(Invalid)?;
        let mut cp = verified.into_reprojection(self, &base)?;
        let local = checked(self.catalog.base_documents(
            &base.stamp.generation,
            base.stamp.physical_revision.0,
            base.stamp.visible_seq.0,
        ))?;
        let sealed = digest(&(&base, &generation))?;
        cp.position.generation = generation;
        self.publish_sealed(
            Candidate {
                local: Some(local),
                rebind: false,
                cp,
                base: Some(base),
                sealed,
                staged_frozen: false,
            },
            bindings,
        )
    }
    /// Stage a new binding generation from the current, authorized catalog.
    pub fn stage_rebind(&self, generation: String) -> Result<Candidate> {
        let base = self.active()?.ok_or(Invalid)?;
        let mut cp = self.checkpoint()?;
        cp.position.generation = generation;
        self.seal(cp, Some(base))
    }

    pub fn current_bindings(&self) -> Result<Option<(crate::SnapshotBundle, PathBuf)>> {
        let base = self.active()?.ok_or(Invalid)?;
        Ok(private(&self.root, &base)?.bundle.map(|bundle| {
            let path = bundle.bindings();
            (bundle.manifest, path)
        }))
    }

    /// Retire published copies only from journal evidence. Check the pending
    /// publication fences even before the first binding, so the caller can
    /// then sweep unclaimed worker output under its directory locks.
    pub fn collect_rebind(
        &mut self,
        revision: u64,
        retire: impl Fn(&SnapshotBundle, &Path) -> std::io::Result<()>,
    ) -> Result<()> {
        let active = self.active()?.ok_or(Invalid)?;
        let history = self
            .control
            .inspect(|log| log.published_since(revision))??;
        let Some((_, current)) = self.current_bindings()? else {
            return ensure(history.iter().all(|m| m.stamp.kb_version == "none"));
        };
        for generation in history {
            if generation.stamp.generation == active.stamp.generation {
                continue;
            }
            let source = private(&self.root, &generation)?;
            let Some(bundle) = source.bundle else {
                continue;
            };
            if bundle.sealed.is_some() || bundle.bindings() == current {
                continue;
            }
            // Preserve the journal, receipt and small private manifest. Only the
            // superseded rebind owns these full copies, never a generic inventory.
            let outbox = self.root.join(format!(
                "outbox-{}",
                hash(generation.stamp.generation.as_bytes())
            ));
            if source.rebind_stage.is_some() && outbox.try_exists()? {
                ensure(outbox.canonicalize()? == outbox)?;
                let previous = checked(Outbox::existing(&outbox))?;
                ensure(checked(previous.pending())?.is_none())?;
            }
            retire(&bundle.manifest, &bundle.path)?;
            if let Some(stage) = source.rebind_stage {
                for id in [stage, generation.shadow_digest] {
                    ensure(
                        id.len() == 64
                            && id.bytes().all(|b| b.is_ascii_hexdigit())
                            && id != active.shadow_digest,
                    )?;
                    let path = self.root.join(id);
                    if path.try_exists()? {
                        fs::remove_file(path)?;
                    }
                }
                if outbox.try_exists()? {
                    fs::remove_file(outbox)?;
                }
            }
        }
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }

    /// A catalog inventory does not invalidate exact projection keys.
    pub fn publish_retaining_bindings(&self, candidate: Candidate) -> Result<Receipt> {
        let bundle = match &candidate.base {
            Some(base) => private(&self.root, base)?.bundle,
            None => None,
        };
        self.full(candidate, bundle, || Ok(()))
    }

    pub fn publish_full(
        &mut self,
        candidate: Candidate,
        bundle: Option<(&CandidateVerifier<'_>, &Shard)>,
    ) -> Result<Receipt> {
        self.reset_diagnostic();
        self.trace.phase("publish.project", "candidate");
        hit(Cut::Bundle);
        let Some((v, live)) = bundle else {
            hit(Cut::Checked);
            return self.full(candidate, None, || Ok(()));
        };
        let mounted = self.check_bundle(
            candidate.base.as_ref().ok_or(Invalid)?,
            &candidate.cp,
            v,
            live,
        )?;
        self.commit_bundle(candidate, v, live, mounted, || Ok(()))
    }

    /// Only a preflight rejection is recoverable. Once catalog staging begins,
    /// publication errors must still go through the normal recovery fences.
    pub fn publish_rebind(
        &mut self,
        generation: String,
        v: &CandidateVerifier<'_>,
        live: &Shard,
        public: &Path,
    ) -> Result<Option<Receipt>> {
        let base = self.active()?.ok_or(Invalid)?;
        let mut cp = self.checkpoint()?;
        let Ok(mounted) = self.check_bundle(&base, &cp, v, live) else {
            return Ok(None);
        };
        let check = || {
            let (digest, version) = checked(current_snapshot(public))?;
            let id = &live.envelope.identity;
            ensure(digest == id.kb_sha256 && version == id.kb_version)
        };
        if check().is_err() {
            return Ok(None);
        }
        cp.position.generation = generation;
        let mut candidate = self.seal(cp, Some(base))?;
        candidate.rebind = true;
        let receipt = self.commit_bundle(candidate, v, live, mounted, check)?;
        // GC changes index metadata. Capture the next poll cursor only afterwards.
        checked(self.catalog.gc())?;
        Ok(Some(receipt))
    }

    fn check_bundle(
        &self,
        base: &Manifest,
        cp: &Checkpoint,
        v: &CandidateVerifier<'_>,
        live: &Shard,
    ) -> Result<Mounted> {
        let id = &live.envelope.identity;
        let s = &base.stamp;
        ensure(
            self.active()?.as_ref() == Some(base)
                && id.source_key == s.source_key
                && id.base_generation == s.generation
                && id.base_logical_revision == s.logical_revision
                && id.base_physical_revision == s.physical_revision
                && id.base_visible_seq == s.visible_seq
                && id.authorization_epoch == s.authorization_epoch
                && id.deletion_epoch == s.deletion_epoch
                && (s.kb_version == "none"
                    || (id.kb_version == s.kb_version
                        && id.base_bindings_sha256 == s.bindings_digest
                        && id.alias_version == s.alias_version
                        && self
                            .current_bindings()?
                            .is_some_and(|(manifest, _)| manifest.kb_sha256 == id.kb_sha256)))
                && id.policy_version == cp.policy_version
                && id.source_instance == s.source_instance
                && id.owner_fingerprint == s.owner_fingerprint,
        )?;

        for member in live.tasks.iter().flat_map(|task| task.members()) {
            let id = Identity::of(&member.doc);
            let i = checked(cp.rows.binary_search_by(|r| r.identity.cmp(&id)))?;
            ensure(cp.rows[i].public.as_ref() == Some(&member.doc))?;
        }
        let task = &live.envelope.task_digest;
        let verified = checked(v.verify(task, live))?;
        ensure(s.kb_version != "none" || !verified.base_has_rows)?;
        let bundle = Bundle {
            sealed: None,
            shared: verified.shared,
            manifest: verified.manifest.clone(),
            path: v.root.join(task).canonicalize()?,
        };
        let snapshot = bundle.mount(&self.root)?;
        checked(snapshot.work_snapshot().ok_or(Invalid)?.preflight())?;
        for member in live.tasks.iter().flat_map(|task| task.members()) {
            checked(snapshot.lookup(&member.doc))?;
        }
        checked(verified.recheck(v.queue, live))?;
        Ok(Mounted {
            bundle,
            proof: verified,
            snapshot,
        })
    }
    fn commit_bundle(
        &self,
        candidate: Candidate,
        v: &CandidateVerifier<'_>,
        live: &Shard,
        mounted: Mounted,
        check: impl FnOnce() -> Result<()>,
    ) -> Result<Receipt> {
        hit(Cut::Checked);
        self.full_mounted(
            candidate,
            Some(mounted.bundle),
            Some(mounted.snapshot),
            || {
                checked(mounted.proof.recheck(v.queue, live))?;
                check()
            },
        )
    }
    /// Rebuild from a journal-confirmed historical shadow. Never reactivate
    /// retired index files. Newer events and fences take precedence.
    pub fn rollback(&mut self, historical: &Manifest, generation: String) -> Result<Receipt> {
        hit(Cut::Rollback);
        let p = self.intent(historical)?;
        ensure(self.control.inspect(|l| l.receipt(&p))?? == Some(p.receipt()))?;
        let mut cp = self.shadow(historical)?;
        let current = self.checkpoint()?;
        ensure(
            cp.proof.scope == current.proof.scope
                && cp.policy_digest == current.policy_digest
                && cp.position.seq <= current.position.seq,
        )?;
        let kb = private(&self.root, historical)?.bundle;
        if cp.position.seq != current.position.seq || cp.deletion_epoch != current.deletion_epoch {
            cp = current;
        }
        cp.position.generation = generation;
        hit(Cut::Replayed);
        let c = self.seal(cp, self.active()?)?;
        hit(Cut::Switch);
        let r = self.full(c, kb, || Ok(()))?;
        hit(Cut::Switched);
        Ok(r)
    }
    pub(super) fn held(cp: &Checkpoint) -> Checkpoint {
        let mut held = cp.clone();
        held.frozen = true;
        held.disabled = true;
        held.reason = REBUILD.into();
        held
    }
    pub(super) fn full(
        &self,
        c: Candidate,
        bundle: Option<Bundle>,
        recheck: impl FnOnce() -> Result<()>,
    ) -> Result<Receipt> {
        self.full_mounted(c, bundle, None, recheck)
    }
    pub(super) fn full_mounted(
        &self,
        c: Candidate,
        bundle: Option<Bundle>,
        mounted: Option<Arc<dyn KbSnapshot>>,
        recheck: impl FnOnce() -> Result<()>,
    ) -> Result<Receipt> {
        self.trace.phase("publish.project", "seal");
        if c.local.is_none() {
            stream::verify(&self.root, &c.sealed, &(&c.cp, &c.base))?;
        }
        self.trace.phase("publish.project", "candidate");
        hit(Cut::Catch);
        let active = self.active()?;
        let mut cp = c.cp;
        let gen = cp.position.generation.clone();
        let mut rebuilding = false;
        let mut removed = BTreeSet::new();
        let parent = active.as_ref().map(|m| m.stamp.generation.clone());
        let local_reprojection = c.local.is_some();
        ensure(parent == c.base.as_ref().map(|m| m.stamp.generation.clone()))?;
        if c.local.is_some() {
            ensure(active.is_some() && c.base == active && parent.as_ref() != Some(&gen))?;
        } else if let Some(m) = &active {
            let old = self.rebuild_checkpoint()?;
            rebuilding = old.frozen;
            ensure(!rebuilding || (c.staged_frozen && c.base == active))?;
            ensure(old.proof.scope == cp.proof.scope && gen != m.stamp.generation)?;
            if c.base != active {
                // The live shadow already contains the full-key replay, including
                // private deletions. Do not merge stale edges across policies.
                ensure(cp.policy_digest == old.policy_digest)?;
                cp = old.clone();
            }
            let ids: BTreeSet<_> = cp.rows.iter().map(|r| &r.identity).collect();
            removed.extend(
                old.rows
                    .iter()
                    .filter(|r| !ids.contains(&r.identity))
                    .map(|r| r.identity.clone()),
            );
            cp.position.seq = old.position.seq;
            cp.deletion_epoch = DeletionEpoch(
                old.deletion_epoch
                    .0
                    .checked_add(u64::from(!removed.is_empty()))
                    .ok_or(Invalid)?,
            );
        }
        cp.position.generation = gen.clone();
        cp.position.logical_rev = LogicalRevision(0);
        cp.position.physical_rev = PhysicalRevision(next(
            active.as_ref().map_or(0, |m| m.stamp.physical_revision.0),
        )?);
        cp.binding = match &bundle {
            Some(b) => sync::Binding {
                kb_version: b.manifest.kb_version.clone(),
                bindings_digest: b.manifest.bindings_sha256.clone(),
                alias_version: b.manifest.alias_version.clone(),
            },
            None => sync::Binding {
                kb_version: "none".into(),
                bindings_digest: hash(&[]),
                alias_version: "none".into(),
            },
        };
        self.validate(&cp)?;
        hit(Cut::Caught);
        if bundle.is_some() {
            self.trace.phase("bindings.open", "identity");
        }
        let rebind_stage = c.rebind.then_some(c.sealed);
        let kb = match mounted {
            Some(kb) => Some(kb),
            None => bundle.as_ref().map(|b| b.mount(&self.root)).transpose()?,
        };
        checked(self.catalog.select_snapshot(kb.clone()))?;
        self.trace.phase("publish.project", "begin");
        let through = checked(cp.position.wire())?.0;
        let rid = "0".repeat(32);
        let begin = wire::Begin {
            v: 1,
            rid: rid.clone(),
            budget_ms: 5000,
            gen: gen.clone(),
            parent: parent.clone(),
            base_seq: through,
            schema: self.schema.clone(),
            owner: self.binding()?.owner_fingerprint,
        };
        ensure(checked(self.catalog.begin(begin))?.tx == gen)?;
        let mut parts = vec![];
        let mut counts = vec![0; 3];
        self.trace.phase("publish.project", "projection");
        let verifier = verifier(&bundle)?;
        let mut send = |mut chunk: Vec<Doc>| -> Result<()> {
            for d in &mut chunk {
                counts[d.key.kind as usize] += 1;
                project(&verifier, &kb, d, |code| {
                    self.trace.phase("publish.project", code)
                })?;
            }
            self.trace.phase("publish.project", "batch");
            let part = parts.len();
            let sha = checked(part_sha256(&chunk))?;
            let batch = wire::Batch {
                v: 1,
                rid: rid.clone(),
                budget_ms: 5000,
                tx: gen.clone(),
                part: part as u64,
                sha256: wire::hex(&sha),
                rows: chunk,
            };
            ensure(checked(self.catalog.batch(batch))?.next_part == part as u64 + 1)?;
            parts.push(sha);
            Ok(())
        };
        if let Some(local) = c.local {
            let mut chunk = Vec::with_capacity(sync::MAX_DOCS);
            let mut batch_result = Ok(());
            let result = local.visit(|doc| {
                chunk.push(doc);
                if chunk.len() == sync::MAX_DOCS {
                    batch_result = send(std::mem::replace(
                        &mut chunk,
                        Vec::with_capacity(sync::MAX_DOCS),
                    ));
                    if batch_result.is_err() {
                        return Err(wire::Error::Invalid);
                    }
                }
                Ok(())
            });
            batch_result?;
            checked(result)?;
            if !chunk.is_empty() {
                send(chunk)?;
            }
        } else {
            let mut docs = cp.rows.iter().filter_map(|m| m.public.as_ref()).cloned();
            loop {
                let chunk: Vec<_> = docs.by_ref().take(sync::MAX_DOCS).collect();
                if chunk.is_empty() {
                    break;
                }
                send(chunk)?;
            }
        }
        let chain = chain_digest(&parts);
        self.trace.phase("publish.project", "candidate");
        checked(self.catalog.verify_candidate(
            &gen,
            &chain,
            &counts,
            kb.as_ref().map(|h| h.identity()),
        ))?;
        if bundle.is_some() {
            self.trace.phase("bindings.open", "marks");
        }
        recheck()?;
        let body = Body::Publish {
            tx: gen,
            parent,
            through,
            counts,
            digest: chain.clone(),
        };
        // Never clear the parent. A crash leaves even the candidate fenced
        // until recovery can prove the active manifest and its receipt.
        self.trace.phase("publish.outbox", "open");
        let held = rebuilding.then(|| Self::held(&cp));
        let out = self.outbox(held.as_ref().unwrap_or(&cp), true)?;
        if local_reprojection {
            let parent = parent_for_fences(&active)?;
            let previous = checked(Outbox::existing(
                &self
                    .root
                    .join(format!("outbox-{}", hash(parent.as_bytes()))),
            ))?;
            checked(previous.copy_fences(&out))?;
        }
        let receipt = self.publish(
            &cp,
            Private {
                rebind_stage,
                scope: cp.proof.clone(),
                bundle,
                batch: None,
                rebind_delta: None,
            },
            body,
            chain,
            removed,
        )?;
        if rebuilding {
            self.trace.phase("publish.outbox", "activate");
            self.activate_baseline(&cp, &out)?;
        }
        Ok(receipt)
    }
}

fn parent_for_fences(active: &Option<Manifest>) -> Result<&str> {
    Ok(&active.as_ref().ok_or(Invalid)?.stamp.generation)
}
