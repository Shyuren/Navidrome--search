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
            checked(Outbox::open(&path, cp))?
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
        let cp = self.shadow(&m)?;
        let out = self.outbox(&cp, false)?;
        ensure(checked(out.pending())?.is_none())?;
        let live = checked(out.current())?;
        ensure(!live.disabled || live.frozen)?;
        self.validate_scope_and_rows(&live)?;
        ensure(
            stamp(&live)? == m.stamp
                && live
                    .rows
                    .iter()
                    .filter_map(|m| m.public.as_ref())
                    .eq(cp.rows.iter().filter_map(|m| m.public.as_ref()))
                && live.policy_digest == cp.policy_digest,
        )?;
        Ok(live)
    }
    pub fn poll(
        &mut self,
        source: &mut impl sync::Source,
        policy: &Policy,
        now: i64,
    ) -> Result<Checkpoint> {
        let cp = self.checkpoint()?;
        let out = self.outbox(&cp, false)?;
        checked(out.poll(&cp, source, policy, now))?;
        self.dispatch(&out)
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
    pub(crate) fn resume_outbox(&self) -> Result<()> {
        if let Some(m) = self.active()? {
            let cp = self.shadow(&m)?;
            let out = self.outbox(&cp, false)?;
            if checked(out.pending())?.is_some() {
                self.dispatch(&out)?;
            }
            if checked(out.current())?.reason == REBUILD {
                self.activate_baseline(&cp, &out)?;
            }
            self.rebuild_checkpoint()?;
        }
        Ok(())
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
        let cp = checked(out.dispatch(&mut Adapter(self, None)))?;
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
        let kb = src
            .bundle
            .as_ref()
            .map(|b| b.mount(&self.root))
            .transpose()?;
        let verifier = verifier(&src.bundle)?;
        let mut events = s.events.clone();
        for event in &mut events {
            event.seq = next(event.seq)?;
            for d in event.doc.iter_mut().flatten() {
                let instance = d.instance.clone();
                project(&verifier, &kb, d, |code| {
                    self.trace.phase("publish.project", code)
                })?;
                d.instance = instance;
            }
        }
        if let Some(bundle) = &src.bundle {
            bundle.recheck()?;
        }
        src.scope = s.checkpoint.proof.clone();
        src.batch = Some(digest(s)?);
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
struct Adapter<'a>(&'a PublishAuthority, Option<StagedDelta>);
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
                ensure(stamp(cp)? == m.stamp && docs(cp).eq(docs(&self.0.shadow(&m)?)))?;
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
