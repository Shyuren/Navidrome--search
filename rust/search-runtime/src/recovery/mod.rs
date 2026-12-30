//! Open the owner first. Catalog may complete an already durable delta during
//! open. Only actual disk evidence can justify acknowledging a lost receipt.
use crate::{
    control::{CoordinatorControl, Observation},
    journal::{ensure, Invalid, Result, Source},
    publish::{checked, hit, private, Cut, PublishAuthority},
    sync::Scope,
};
use search_sidecar::store::Catalog;
use std::{fs, path::Path, sync::Arc};
pub struct RecoveryCoordinator;
impl RecoveryCoordinator {
    pub fn open(
        root: &Path,
        source: Source<'_>,
        schema: &str,
        bootstrap: bool,
        probe: impl Fn(&Scope) -> bool + Send + Sync + 'static,
    ) -> Result<PublishAuthority> {
        Self::restore(root, source, schema, bootstrap, probe, |_, _| {}).map(|(writer, _)| writer)
    }
    pub fn restore(
        root: &Path,
        source: Source<'_>,
        schema: &str,
        bootstrap: bool,
        probe: impl Fn(&Scope) -> bool + Send + Sync + 'static,
        phase: impl FnMut(&'static str, bool),
    ) -> Result<(PublishAuthority, Option<crate::publish::VerifiedCheckpoint>)> {
        Self::restore_inner(root, source, schema, bootstrap, probe, phase, None)
    }

    pub fn restore_with_bindings(
        root: &Path,
        source: Source<'_>,
        schema: &str,
        bootstrap: bool,
        probe: impl Fn(&Scope) -> bool + Send + Sync + 'static,
        phase: impl FnMut(&'static str, bool),
        bindings: &crate::publish::SealedBindings,
    ) -> Result<(PublishAuthority, Option<crate::publish::VerifiedCheckpoint>)> {
        Self::restore_inner(
            root,
            source,
            schema,
            bootstrap,
            probe,
            phase,
            Some(bindings),
        )
    }

    fn restore_inner(
        root: &Path,
        source: Source<'_>,
        schema: &str,
        bootstrap: bool,
        probe: impl Fn(&Scope) -> bool + Send + Sync + 'static,
        mut phase: impl FnMut(&'static str, bool),
        bindings: Option<&crate::publish::SealedBindings>,
    ) -> Result<(PublishAuthority, Option<crate::publish::VerifiedCheckpoint>)> {
        let root = root.canonicalize()?;
        if bootstrap {
            ensure(root.read_dir()?.next().is_none())?;
            fs::create_dir(root.join("control"))?;
            fs::create_dir(root.join("index"))?;
            fs::File::open(&root)?.sync_all()?;
        }
        let control = Arc::new(CoordinatorControl::open(
            &root.join("control"),
            source,
            bootstrap,
        )?);
        let pending = control.pending()?;
        let active = control.inspect(|l| l.active.clone())?;
        let replacing = if let (Some(bindings), Some(active)) = (bindings, &active) {
            !bindings.matches(private(&root, active)?.bundle.as_ref())
        } else {
            false
        };
        ensure(!replacing || pending.is_none())?;
        phase("bindings", active.is_some());
        let hook = |m| -> Result<_> {
            private(&root, m)?
                .bundle
                .map(|b| b.mount(&root))
                .transpose()
        };
        let before = if pending.is_none() {
            active
                .as_ref()
                .map(|m| PublishAuthority::files_mode(&root, m, replacing))
                .transpose()?
        } else {
            None
        };
        let current = if replacing {
            None
        } else {
            active.as_ref().map(hook).transpose()?.flatten()
        };
        let next = pending
            .as_ref()
            .map(|p| hook(&p.target))
            .transpose()?
            .flatten();
        hit(Cut::Recover);
        let index = root.join("index");
        let owner = control.binding()?.owner_fingerprint;
        phase("catalog", active.is_some());
        let (catalog, actual) = if replacing {
            let (catalog, proof) = checked(Catalog::open_for_reprojection(&index, &owner, schema))?;
            (catalog, Some(proof))
        } else {
            checked(Catalog::open_for_recovery(
                &index,
                &owner,
                schema,
                current,
                pending.as_ref().map(|_| next),
            ))?
        };
        let catalog = Arc::new(catalog);
        let writer = PublishAuthority {
            trace: Default::default(),
            root,
            control,
            catalog,
            schema: schema.into(),
            probe: Arc::new(probe),
        };
        let mut shadow = None;
        phase("shadow", active.is_some());
        if let Some(p) = pending {
            let observation = if actual
                .as_ref()
                .is_some_and(|r| r.revision == p.target.stamp.physical_revision.0)
            {
                ensure(writer.intent(&p.target)? == p)?;
                Observation::Applied(
                    Box::new(writer.confirm_disk(
                        &p.target,
                        None,
                        actual.ok_or(Invalid)?,
                        &mut None,
                        false,
                    )?),
                    p.receipt(),
                )
            } else {
                ensure(active.is_some() == actual.is_some())?;
                Observation::Unwritten(
                    active
                        .as_ref()
                        .map(|m| {
                            writer
                                .confirm_disk(m, None, actual.ok_or(Invalid)?, &mut None, false)
                                .map(Box::new)
                        })
                        .transpose()?,
                )
            };
            hit(Cut::Reconcile);
            writer.control.recover_proof(|_| observation)?;
            if writer.control.pending()?.is_some() {
                writer.execute(None)?;
            }
            hit(Cut::Recovered);
        } else if let Some(m) = active {
            let p = writer.intent(&m)?;
            ensure(writer.control.inspect(|l| l.receipt(&p))?? == Some(p.receipt()))?;
            let evidence =
                writer.confirm_disk(&m, None, actual.ok_or(Invalid)?, &mut shadow, replacing)?;
            writer.control.verify_proof(&evidence)?;
            ensure(before == Some(PublishAuthority::files_mode(&writer.root, &m, replacing)?))?;
        } else if actual.is_some() {
            return Err(Invalid);
        }
        phase("outbox", writer.active()?.is_some());
        let live = if replacing {
            Some(writer.reprojection_checkpoint(shadow.ok_or(Invalid)?)?)
        } else {
            writer.resume_outbox(shadow)?
        }
        .map(|cp| writer.verified_mode(cp, replacing))
        .transpose()?;
        Ok((writer, live))
    }
}
