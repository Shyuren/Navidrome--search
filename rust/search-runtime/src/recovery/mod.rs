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
        let hook = |m| -> Result<_> {
            private(&root, m)?
                .bundle
                .map(|b| b.mount(&root))
                .transpose()
        };
        let current = active.as_ref().map(hook).transpose()?.flatten();
        let next = pending
            .as_ref()
            .map(|p| hook(&p.target))
            .transpose()?
            .flatten();
        hit(Cut::Recover);
        let catalog = Arc::new(checked(Catalog::open_with_kb(
            &root.join("index"),
            &control.binding()?.owner_fingerprint,
            schema,
            current,
        ))?);
        if pending.is_some() {
            checked(catalog.select_snapshot(next))?;
        }
        let writer = PublishAuthority {
            trace: Default::default(),
            root,
            control,
            catalog,
            schema: schema.into(),
            probe: Arc::new(probe),
        };
        let actual = checked(writer.catalog.readback())?;
        if let Some(p) = pending {
            let observation = if actual
                .as_ref()
                .is_some_and(|r| r.revision == p.target.stamp.physical_revision.0)
            {
                ensure(writer.intent(&p.target)? == p)?;
                Observation::Applied(Box::new(writer.evidence(&p.target)?), p.receipt())
            } else {
                ensure(active.is_some() == actual.is_some())?;
                Observation::Unwritten(
                    active
                        .as_ref()
                        .map(|m| writer.evidence(m).map(Box::new))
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
            writer.control.verify_proof(&writer.evidence(&m)?)?;
        } else if actual.is_some() {
            return Err(Invalid);
        }
        writer.resume_outbox()?;
        Ok(writer)
    }
}
