//! In-process only. No management listener. Lock order: directory, writer,
//! exclusive commit gate, SQLite. Callbacks must not re-enter control.
pub use crate::journal::OwnerLease;
use crate::{
    fence::{CommitGuard, InstanceRef, SourceFence},
    journal::*,
    *,
};
use arc_swap::ArcSwap;
use std::{
    path::Path,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        Arc, Mutex, RwLock, RwLockWriteGuard,
    },
    thread,
    time::{Duration, Instant},
};

pub const REFRESH: Duration = Duration::from_millis(500);
pub const STALE: Duration = Duration::from_secs(2);
pub const SWITCH: Duration = Duration::from_secs(3);
pub const COMMIT: Duration = Duration::from_millis(300);
const RETRY: Duration = Duration::from_millis(5);

#[derive(Debug, PartialEq, Eq)]
pub struct RouteSnapshot {
    pub routing_epoch: RoutingEpoch,
    pub backend: String,
    pub stamp: Option<ReadStamp>,
    pub recovery: RecoveryState,
}
pub(crate) struct State {
    log: EventLog,
    recovery: RecoveryState,
    healthy: Option<Instant>,
    failed: Option<Instant>,
    last_probe: usize,
    // Only extends an existing healthy interval. Gate precedes heartbeat.
    heartbeat: Mutex<Option<(Instant, usize)>>,
}
impl State {
    fn snapshot(&self) -> RouteSnapshot {
        RouteSnapshot {
            routing_epoch: self.log.route.epoch,
            backend: self.log.route.backend.clone(),
            stamp: self.log.active.as_ref().map(|m| m.stamp.clone()),
            recovery: self.recovery,
        }
    }
    fn ready(&self, clock: fn() -> Instant) -> Result<()> {
        // Sample time after reading the heartbeat so a concurrent refresh
        // cannot appear to be in the future.
        let pulse = *self.heartbeat.lock().map_err(|_| Invalid)?;
        let now = clock();
        ensure(
            self.recovery == RecoveryState::Active
                && !self.log.route.blocked
                && self.log.pending.is_none()
                && self.log.pending_stage().is_none()
                && self
                    .healthy
                    .map(|base| pulse.map_or(base, |p| p.0))
                    .and_then(|t| now.checked_duration_since(t))
                    .is_some_and(|age| age < STALE),
        )?;
        self.log.owner.check()
    }
    fn activate<S: ShadowProof>(&mut self, e: &Evidence<S>) -> Result<()> {
        ensure(
            !self.log.route.blocked
                && self.log.pending.is_none()
                && self.log.pending_stage().is_none(),
        )?;
        e.verify(self.log.active.as_ref().ok_or(Invalid)?)?;
        self.recovery = RecoveryState::Active;
        Ok(())
    }
}
pub struct CoordinatorControl {
    writer: Mutex<()>,
    gate: RwLock<State>,
    route: ArcSwap<RouteSnapshot>,
    probes: AtomicUsize,
    readers: AtomicUsize,
    stopped: AtomicBool,
    draining: AtomicBool,
    clock: fn() -> Instant,
}
/// An unwritten operation must be explicitly proved against its predecessor.
/// Historical Published alone never authorizes a response or a retry.
pub enum Observation<S = Vec<u8>> {
    Applied(Box<Evidence<S>>, Receipt),
    Unwritten(Option<Box<Evidence<S>>>),
    Unknown,
}
impl CoordinatorControl {
    pub fn open(path: &Path, source: Source<'_>, bootstrap: bool) -> Result<Self> {
        let log = EventLog::open(path, source, bootstrap)?;
        let recovery = if log.route.blocked {
            RecoveryState::Blocked
        } else if log.pending.is_some() || log.pending_stage().is_some() {
            RecoveryState::Recovering
        } else {
            RecoveryState::Boot
        };
        let state = State {
            log,
            recovery,
            healthy: None,
            failed: None,
            last_probe: 0,
            heartbeat: Mutex::new(None),
        };
        Ok(Self {
            writer: Mutex::new(()),
            route: ArcSwap::from_pointee(state.snapshot()),
            gate: RwLock::new(state),
            probes: AtomicUsize::new(0),
            readers: AtomicUsize::new(0),
            stopped: AtomicBool::new(false),
            draining: AtomicBool::new(false),
            clock: Instant::now,
        })
    }
    pub fn snapshot(&self) -> Arc<RouteSnapshot> {
        self.route.load_full()
    }
    pub fn binding(&self) -> Result<Binding> {
        self.inspect(|l| l.binding.clone())
    }
    pub fn inspect<T>(&self, read: impl FnOnce(&EventLog) -> T) -> Result<T> {
        let state = self.gate.read().map_err(|_| Invalid)?;
        state.log.owner.check()?;
        Ok(read(&state.log))
    }
    pub fn pending(&self) -> Result<Option<PublishIntent>> {
        self.inspect(|l| l.pending.clone())
    }
    fn exclusive(&self, start: Instant) -> Result<RwLockWriteGuard<'_, State>> {
        loop {
            if let Ok(g) = self.gate.try_write() {
                return Ok(g);
            }
            if self.gate.is_poisoned() || start.elapsed() >= Duration::from_millis(900) {
                self.stopped.store(true, SeqCst);
                return Err(Invalid);
            }
            thread::sleep(RETRY);
        }
    }
    fn write<T>(&self, f: impl FnOnce(&mut State, Instant) -> Result<T>) -> Result<T> {
        let start = Instant::now();
        let _writer = self.writer.lock().map_err(|_| Invalid)?;
        let mut s = self.exclusive(start)?;
        s.log.owner.check()?;
        let result = f(&mut s, start);
        self.draining.store(false, SeqCst);
        if result.is_err() {
            s.recovery = RecoveryState::Blocked;
            s.healthy = None;
        }
        if *self.route.load_full() != s.snapshot() {
            self.route.store(Arc::new(s.snapshot()));
        }
        result
    }
    /// Run a probe outside the gate. A late probe cannot refresh a newer route.
    pub fn refresh(&self, probe: impl FnOnce(&RouteSnapshot) -> bool) -> Result<()> {
        let route = self.snapshot();
        let sequence = self.probes.fetch_add(1, SeqCst);
        let start = (self.clock)();
        let healthy = probe(&route);
        if healthy {
            let s = self.gate.read().map_err(|_| Invalid)?;
            ensure(Arc::ptr_eq(&self.snapshot(), &route))?;
            if let Some(base) = s.healthy {
                let mut pulse = s.heartbeat.lock().map_err(|_| Invalid)?;
                if pulse.unwrap_or((base, s.last_probe)) < (start, sequence) {
                    *pulse = Some((start, sequence));
                }
                return Ok(());
            }
        }
        // Transitions remain exclusive through transport send. Revalidate
        // both route and probe order after obtaining the exclusive gate.
        let mut s = self.gate.write().map_err(|_| Invalid)?;
        ensure(Arc::ptr_eq(&self.snapshot(), &route))?;
        let pulse = *s.heartbeat.get_mut().map_err(|_| Invalid)?;
        let latest = s
            .healthy
            .map(|base| pulse.unwrap_or((base, s.last_probe)))
            .or_else(|| s.failed.map(|t| (t, s.last_probe)));
        if latest.is_none_or(|old| old < (start, sequence)) {
            *s.heartbeat.get_mut().map_err(|_| Invalid)? = None;
            s.last_probe = sequence;
            s.failed = (!healthy).then_some(start);
            s.healthy = healthy.then_some(start);
        }
        Ok(())
    }
    pub fn monitor(&self, stop: &AtomicBool, probe: impl Fn(&RouteSnapshot) -> bool) {
        while !stop.load(SeqCst) {
            let start = Instant::now();
            let _ = self.refresh(&probe);
            thread::sleep(REFRESH.saturating_sub(start.elapsed()));
        }
    }
    pub fn prepare_stage(&self, p: StageIntent) -> Result<Option<StageReply>> {
        self.write(|s, _| {
            if let Some(r) = s.log.stage_receipt(&p)? {
                return Ok(Some(r));
            }
            ensure(
                !s.log.route.blocked
                    && matches!(s.recovery, RecoveryState::Boot | RecoveryState::Active),
            )?;
            s.log.stage(p)?;
            s.recovery = RecoveryState::Prepared;
            Ok(None)
        })
    }
    /// On restart the caller must read back the actual staging status.
    /// A stage acknowledgement cannot authorize the public reader.
    pub fn confirm_stage(&self, reply: StageReply) -> Result<()> {
        self.write(|s, _| {
            s.log.confirm(reply)?;
            s.recovery = RecoveryState::Boot;
            s.healthy = None;
            Ok(())
        })
    }
    pub fn verify_active(&self, e: &Evidence) -> Result<()> {
        self.verify_proof(e)
    }
    pub(crate) fn verify_proof<S: ShadowProof>(&self, e: &Evidence<S>) -> Result<()> {
        self.write(|s, _| s.activate(e))
    }
    /// Persist before contacting the engine. Only a proved unwritten intent
    /// can re-enter Prepared after losing the acknowledgement.
    pub fn prepare(&self, p: PublishIntent) -> Result<Option<Receipt>> {
        self.write(|s, _| {
            if let Some(r) = s.log.receipt(&p)? {
                return Ok(Some(r));
            }
            ensure(
                matches!(s.recovery, RecoveryState::Boot | RecoveryState::Active)
                    && !s.log.route.blocked,
            )?;
            ensure(s.log.active.is_none() || s.recovery == RecoveryState::Active)?;
            s.log.prepare(p)?;
            s.recovery = RecoveryState::Prepared;
            Ok(None)
        })
    }
    pub fn publish(
        &self,
        execute: impl FnOnce(&PublishIntent) -> Observation,
    ) -> Result<Option<Receipt>> {
        self.publish_proof(execute, |_| {})
    }
    pub(crate) fn publish_proof<S: ShadowProof>(
        &self,
        execute: impl FnOnce(&PublishIntent) -> Observation<S>,
        finish: impl FnMut(&'static str),
    ) -> Result<Option<Receipt>> {
        self.write(|s, start| {
            ensure(s.recovery == RecoveryState::Prepared)?;
            s.log.pending_current()?;
            s.recovery = RecoveryState::Publishing;
            self.drain(start)?;
            let observed = execute(s.log.pending.as_ref().ok_or(Invalid)?);
            Self::resolve(s, observed, finish)
        })
    }
    pub fn recover(
        &self,
        read_back: impl FnOnce(&PublishIntent) -> Observation,
    ) -> Result<Option<Receipt>> {
        self.recover_proof(read_back)
    }
    pub(crate) fn recover_proof<S: ShadowProof>(
        &self,
        read_back: impl FnOnce(&PublishIntent) -> Observation<S>,
    ) -> Result<Option<Receipt>> {
        self.write(|s, start| {
            self.drain(start)?;
            Self::resolve(s, read_back(s.log.pending.as_ref().ok_or(Invalid)?), |_| {})
        })
    }
    fn resolve<S: ShadowProof>(
        s: &mut State,
        observed: Observation<S>,
        mut finish: impl FnMut(&'static str),
    ) -> Result<Option<Receipt>> {
        let p = s.log.pending.as_ref().ok_or(Invalid)?;
        match observed {
            Observation::Unknown => {
                ensure(!s.log.route.blocked)?;
                s.recovery = RecoveryState::Recovering;
                Ok(None)
            }
            Observation::Unwritten(old) => {
                match (old, &s.log.active) {
                    (Some(e), Some(m)) => e.verify(m)?,
                    (None, None) => (),
                    _ => return Err(Invalid),
                }
                s.log.settle_unwritten()?;
                if s.log.route.blocked {
                    // Isolation permits only a durable stale abort, never a retry.
                    ensure(s.log.pending.is_none())?;
                    s.recovery = RecoveryState::Blocked;
                    s.healthy = None;
                    return Ok(None);
                }
                s.recovery = if s.log.pending.is_some() {
                    RecoveryState::Prepared
                } else {
                    s.healthy = None;
                    if s.log.active.is_some() {
                        RecoveryState::Active
                    } else {
                        RecoveryState::Boot
                    }
                };
                Ok(None)
            }
            Observation::Applied(e, r) => {
                ensure(!s.log.route.blocked)?;
                e.verify(&p.target)?;
                s.log.finish(r.clone(), &mut finish)?;
                finish("activate");
                s.activate(&e)?;
                s.healthy = None;
                Ok(Some(r))
            }
        }
    }
    fn drain(&self, start: Instant) -> Result<()> {
        self.draining.store(true, SeqCst);
        while self.readers.load(SeqCst) > 0 {
            ensure(start.elapsed() < SWITCH)?;
            thread::sleep(RETRY);
        }
        ensure(start.elapsed() < SWITCH)
    }
    pub fn switch(&self, backend: &str, probe: impl FnOnce() -> Option<Evidence>) -> Result<()> {
        self.write(|s, start| {
            if s.log.route.backend == backend && !s.log.route.blocked {
                return Ok(());
            }
            ensure(s.log.pending.is_none() && s.log.pending_stage().is_none())?;
            self.drain(start)?;
            let evidence = probe();
            if start.elapsed() >= SWITCH
                || evidence
                    .as_ref()
                    .is_none_or(|e| s.log.active.as_ref().is_none_or(|m| e.verify(m).is_err()))
            {
                s.log.route(s.log.route.backend.clone(), true, false)?;
                return Err(Invalid);
            }
            s.log.route(backend.into(), false, true)?;
            s.recovery = RecoveryState::Active;
            s.healthy = None;
            Ok(())
        })
    }
    /// Lift isolation only for an empty bootstrap. Keep the backend fixed and
    /// readers closed until the first publication supplies verified evidence.
    pub fn resume_boot(&self) -> Result<()> {
        self.write(|s, _| {
            ensure(
                s.log.active.is_none()
                    && s.log.pending.is_none()
                    && s.log.pending_stage().is_none(),
            )?;
            if s.log.route.blocked {
                s.log.route(s.log.route.backend.clone(), false, true)?;
            }
            s.recovery = RecoveryState::Boot;
            s.healthy = None;
            Ok(())
        })
    }
    pub fn isolate(&self) -> Result<()> {
        self.write(|s, _| {
            s.log.route(s.log.route.backend.clone(), true, false)?;
            s.recovery = RecoveryState::Blocked;
            s.healthy = None;
            Ok(())
        })
    }
    pub fn revoke(&self) -> Result<()> {
        self.write(|s, _| s.log.revoke())
    }
    pub fn delete(&self, batch: &[SourceFence]) -> Result<()> {
        self.write(|s, _| s.log.delete(batch))
    }
    pub fn acquire<S: SearchSession>(
        &self,
        open: impl FnOnce(&ReadStamp) -> Result<S>,
    ) -> Result<ReadLease<'_, S>> {
        let s = self.gate.try_read().map_err(|_| Invalid)?;
        ensure(!self.stopped.load(SeqCst))?;
        s.ready(self.clock)?;
        let route = self.snapshot();
        let stamp = route.stamp.as_ref().ok_or(Invalid)?;
        let session = open(stamp)?;
        ensure(session.stamp() == *stamp)?;
        s.ready(self.clock)?;
        self.readers.fetch_add(1, SeqCst);
        Ok(ReadLease {
            control: self,
            route,
            session: Some(session),
        })
    }
}
pub struct ReadLease<'a, S> {
    control: &'a CoordinatorControl,
    route: Arc<RouteSnapshot>,
    session: Option<S>,
}
impl<S> Drop for ReadLease<'_, S> {
    fn drop(&mut self) {
        drop(self.session.take());
        self.control.readers.fetch_sub(1, SeqCst);
    }
}
impl<S: SearchSession> ReadLease<'_, S> {
    /// Poll between blocking calls so a generation switch can drain readers.
    pub fn cancelled(&self) -> bool {
        self.control.stopped.load(SeqCst)
            || self.control.draining.load(SeqCst)
            || !Arc::ptr_eq(&self.route, &self.control.snapshot())
    }
    pub fn session(&self) -> &S {
        self.session.as_ref().expect("live reader")
    }
    /// Consume the lease. No gap between the last check and transport commit.
    pub fn commit(
        self,
        refs: &[InstanceRef],
        recheck: impl FnOnce(&ReadStamp) -> bool,
        send: impl FnOnce() -> std::io::Result<()>,
    ) -> Result<()> {
        let c = self.control;
        let start = (c.clock)();
        let s = c.gate.try_read().map_err(|_| Invalid)?;
        ensure(Arc::ptr_eq(&self.route, &c.snapshot()) && refs.len() <= 2048)?;
        s.ready(c.clock)?;
        let stamp = self.route.stamp.as_ref().ok_or(Invalid)?;
        for key in refs {
            s.log.tombstones.check(key)?;
        }
        let keys: Vec<_> = refs.iter().map(InstanceRef::key).collect();
        ensure(
            self.session().check(&keys).is_ok()
                && recheck(stamp)
                && self.session().stamp() == *stamp,
        )?;
        s.ready(c.clock)?;
        ensure(
            !c.stopped.load(SeqCst)
                && (c.clock)()
                    .checked_duration_since(start)
                    .is_some_and(|elapsed| elapsed < COMMIT),
        )?;
        CommitGuard(s).send(send)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
