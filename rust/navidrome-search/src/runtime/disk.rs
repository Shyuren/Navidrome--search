use super::*;
use crate::config::{setting, LogLevel, SyncConfig};
use search_runtime::{
    isolation::Policy,
    journal::{self, hash},
    publish::{Install, PollCursor, PublishAuthority, SealedBindings},
    sync::{self, InventoryPair, OnlineReader, Scope},
};
use std::{
    collections::HashMap,
    fs,
    sync::RwLock,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;
mod hot;
mod quarantine;
mod rebind;
mod upstream;

// Entries follow the verified (kind,id,library) ordering. Store IDs in one
// arena, retaining opaque offline instances only when they cannot be derived.
#[derive(Default)]
struct LibrariesById {
    ids: String,
    slots: Vec<(u32, u32, u64)>,
}
impl LibrariesById {
    fn insert(&mut self, id: &str, library: u64) -> journal::Result<()> {
        let start = self.ids.len();
        self.ids.push_str(id);
        let end = u32::try_from(self.ids.len()).map_err(|_| journal::Failure::Invalid)?;
        if let Some(&(a, b, _)) = self.slots.last() {
            if &self.ids[a as usize..b as usize] > id {
                return Err(journal::Failure::Invalid);
            }
        }
        self.slots.push((start as u32, end, library));
        Ok(())
    }
    fn unique(&self, id: &str) -> Option<u64> {
        let name = |&(a, b, _): &(u32, u32, u64)| &self.ids[a as usize..b as usize];
        let i = self.slots.partition_point(|slot| name(slot) < id);
        let slot = self.slots.get(i)?;
        (name(slot) == id && self.slots.get(i + 1).is_none_or(|next| name(next) != id))
            .then_some(slot.2)
    }
}
struct View {
    albums: Arc<crate::album_merge::AlbumIndex>,
    stamp: ReadStamp,
    libraries: Vec<i32>,
    kb_source: Option<String>,
    rows: HashMap<Kind, LibrariesById>,
    explicit: HashMap<Kind, HashMap<Box<str>, Box<str>>>,
}
#[derive(Default)]
struct Activity {
    stage: &'static str,
    mode: &'static str,
    reason: &'static str,
    elapsed: u64,
    poll: &'static str,
    publish: &'static str,
    errors: u64,
    diagnostic: serde_json::Value,
}
struct Disk {
    cancel: sync::Cancellation,
    reader: OnlineReader,
    mode: &'static str,
    view: RwLock<Option<View>>,
    activity: RwLock<Activity>,
    ready_gate: Option<Arc<tokio::sync::RwLock<()>>>,
}
impl Disk {
    fn check_running(&self) -> journal::Result<()> {
        self.cancel.check().map_err(|_| journal::Failure::Invalid)
    }
    fn install_checkpoint(
        &self,
        writer: &PublishAuthority,
        checkpoint: sync::Checkpoint,
        upstream: &mut upstream::Upstream,
        cursor: &PollCursor,
    ) -> journal::Result<()> {
        writer.installing(Install::View);
        let Some(manifest) = writer.active()? else {
            return Err(journal::Failure::Invalid);
        };
        let mut rows: HashMap<Kind, LibrariesById> = HashMap::new();
        let mut explicit: HashMap<Kind, HashMap<Box<str>, Box<str>>> = HashMap::new();
        let hints = &upstream.album_hints;
        let leaves = upstream.directories.install(&manifest, &checkpoint.rows);
        let mut albums = crate::album_merge::Builder::with_leaves(
            &checkpoint.rows,
            hints,
            leaves,
            Some(&upstream.directories),
        );
        for doc in checkpoint.rows.into_iter().filter_map(|row| row.public) {
            self.check_running()?;
            albums.count(&doc);
            // API and WAL projections use the same deterministic instance.
            // Offline publishers can supply an opaque instance. Retain it verbatim.
            let library: u64 = doc.library.parse().map_err(|_| journal::Failure::Invalid)?;
            if library.to_string() != doc.library
                || doc.instance != entity_instance(doc.key.kind, &doc.library, &doc.key.id)
            {
                explicit.entry(doc.key.kind).or_default().insert(
                    doc.key.id.clone().into_boxed_str(),
                    doc.instance.into_boxed_str(),
                );
            }
            rows.entry(doc.key.kind)
                .or_default()
                .insert(&doc.key.id, library)?;
        }
        for index in rows.values_mut() {
            index.slots.shrink_to_fit();
            index.ids.shrink_to_fit();
        }
        let libraries = checkpoint
            .proof
            .scope
            .libraries
            .iter()
            .map(|id| id.parse())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| journal::Failure::Invalid)?;
        writer
            .check_cursor(cursor)
            .map_err(|_| journal::Failure::Invalid)?;
        let scope = &checkpoint.proof.scope;
        let single_library = (scope.libraries.len() == 1
            && scope.libraries == scope.observed_libraries)
            .then(|| scope.libraries.first().unwrap().clone());
        let albums = Arc::new(
            albums
                .finish_with(&upstream.directories)
                .with_single_library(single_library),
        );
        *self.view.write().unwrap() = Some(View {
            albums,
            kb_source: writer.binding_source(&manifest)?,
            stamp: manifest.stamp,
            rows,
            explicit,
            libraries,
        });
        writer.installing(Install::Refresh);
        self.control().refresh(|route| self.probe(route))
    }
    fn invalidate(&self) {
        *self.view.write().unwrap() = None;
        let _ = self.control().refresh(|_| false);
    }
}
impl SessionFactory for Disk {
    fn albums(&self) -> Option<Arc<crate::album_merge::AlbumIndex>> {
        let route = self.control().snapshot();
        let locked = self.view.read().ok()?;
        let view = locked.as_ref()?;
        (route.stamp.as_ref() == Some(&view.stamp) && !view.albums.is_empty())
            .then(|| view.albums.clone())
    }
    fn control(&self) -> &CoordinatorControl {
        self.reader.control()
    }
    fn ready_gate(&self) -> Option<Arc<tokio::sync::RwLock<()>>> {
        self.ready_gate.clone()
    }
    fn probe(&self, route: &RouteSnapshot) -> bool {
        self.view
            .read()
            .unwrap()
            .as_ref()
            .is_some_and(|view| route.stamp.as_ref() == Some(&view.stamp))
    }
    fn open(&self, fence: SessionFence, budget: &Budget) -> Result<SnapshotSession, SearchError> {
        let (stamp, _) = (fence.current)();
        let source = {
            let view = self.view.read().unwrap();
            let view = view.as_ref().ok_or(SearchError::Stale)?;
            let mut expected = view.stamp.clone();
            expected.alias_version.clone_from(&stamp.alias_version);
            if expected != stamp {
                return Err(SearchError::Stale);
            }
            view.kb_source.clone()
        };
        self.reader.open(fence, &stamp, source.as_deref(), budget)
    }
    fn resolve(&self, stamp: &ReadStamp, key: &EntityRef) -> Option<InstanceRef> {
        let locked = self.view.read().ok()?;
        let view = locked.as_ref()?;
        let mut expected = view.stamp.clone();
        expected.alias_version.clone_from(&stamp.alias_version);
        if expected != *stamp {
            return None;
        }
        let library = view.rows.get(&key.kind)?.unique(&key.id)?;
        Some(InstanceRef {
            kind: key.kind,
            entity_id: key.id.clone(),
            library,
            entity_instance: view
                .explicit
                .get(&key.kind)
                .and_then(|map| map.get(key.id.as_str()))
                .map_or_else(
                    || entity_instance(key.kind, &library.to_string(), &key.id),
                    ToString::to_string,
                ),
        })
    }
    fn libraries(&self) -> Option<Vec<i32>> {
        self.view
            .read()
            .ok()?
            .as_ref()
            .map(|view| view.libraries.clone())
    }
    fn diagnostic(&self) -> serde_json::Value {
        let state = self.activity.read().unwrap();
        let mut data = state.diagnostic.clone();
        data["recovery_stage"] = "complete".into();
        data["recovery_elapsed_ms"] = state.elapsed.into();
        data["active_present"] = self.control().snapshot().stamp.is_some().into();
        data["view_installed"] = self.view.read().unwrap().is_some().into();
        data["poll_stage"] = state.stage.into();
        data["scan_mode"] = state.mode.into();
        data["rebuild_reason"] = state.reason.into();
        data
    }
    fn activity(&self) -> (&'static str, &'static str, &'static str, u64) {
        let state = self.activity.read().unwrap();
        (self.mode, state.poll, state.publish, state.errors)
    }
}
fn hidden(
    rows: &[search_runtime::isolation::Member],
) -> std::collections::BTreeSet<search_runtime::isolation::Identity> {
    rows.iter()
        .filter(|r| !r.manual && !r.state.public())
        .map(|r| r.identity.clone())
        .collect()
}
enum PollFailure {
    Candidate,
    InvalidActive,
}
impl From<journal::Failure> for PollFailure {
    fn from(_: journal::Failure) -> Self {
        Self::InvalidActive
    }
}
impl PollFailure {
    fn scan(error: sync::Error) -> Self {
        use sync::Error::*;
        match error {
            Drift | Deadline | Inventory | Invalid | Closure | MissingSongArtist
            | MissingAlbumArtist | Limit(_) => Self::Candidate,
            // Revocation, changed scope, isolation failures and uncertain
            // durable state must still withdraw service.
            _ => Self::InvalidActive,
        }
    }
}
struct Worker {
    cursor: Option<PollCursor>,
    log_level: LogLevel,
    writer: PublishAuthority,
    bindings: Option<SealedBindings>,
    rebind: Option<rebind::Rebind>,
    hot: Option<hot::Queue>,
    disk: Arc<Disk>,
    upstream: upstream::Upstream,
}
impl Worker {
    // A rejected candidate has no authority over the installed view. Check
    // the original cursor again after the scan, including its Outbox, files,
    // epochs and pending publication fences. Never resurrect a withdrawn view.
    fn active_intact(&self) -> bool {
        let route = self.disk.control().snapshot();
        route.recovery == journal::RecoveryState::Active
            && self.disk.probe(&route)
            && self
                .cursor
                .as_ref()
                .is_some_and(|cursor| self.writer.check_cursor(cursor).is_ok())
    }
    fn apply_hot(&mut self) -> journal::Result<()> {
        use search_runtime::publish::DeltaRebind;
        let (Some(queue), Some(cursor)) = (&self.hot, &self.cursor) else {
            return Ok(());
        };
        let Ok(Some((path, raw))) = queue.next() else {
            return Ok(());
        };
        if queue.rejected(&raw, false).unwrap_or(false) {
            let _ = fs::remove_file(path);
            return Ok(());
        }
        let _fence = self
            .disk
            .ready_gate
            .as_ref()
            .map(|gate| gate.blocking_write());
        match self.writer.delta_rebind(cursor, &raw).map_err(|error| {
            if self.log_level != LogLevel::Off {
                let diag = self.writer.diagnostic();
                eprintln!(
                    "delta binding failed at {}/{}: {error:?}",
                    diag.stage, diag.subcode
                );
            }
            journal::Failure::Invalid
        })? {
            DeltaRebind::Applied(verified) => {
                let (_, cursor) = verified
                    .into_cursor(&self.writer, &self.upstream.policy, &self.disk.cancel)
                    .inspect_err(|error| {
                        if self.log_level != LogLevel::Off {
                            eprintln!("delta binding cursor rejected: {error}");
                        }
                    })?;
                let manifest = self.writer.active()?.ok_or(journal::Failure::Invalid)?;
                self.upstream.directories.rebind(&manifest);
                let mut view = self.disk.view.write().unwrap();
                let active = view.as_mut().ok_or(journal::Failure::Invalid)?;
                active.stamp = manifest.stamp;
                active.albums.invalidate_cursors();
                drop(view);
                self.disk
                    .control()
                    .refresh(|route| self.disk.probe(route))?;
                self.cursor = Some(cursor);
                self.disk.activity.write().unwrap().publish = "delta_rebind";
                super::trim_heap();
            }
            DeltaRebind::Handled => (),
            DeltaRebind::Rejected => {
                let _ = queue.rejected(&raw, true);
                if self.log_level != LogLevel::Off {
                    eprintln!("delta binding candidate rejected");
                }
            }
        }
        let _ = fs::remove_file(path);
        Ok(())
    }
    fn apply_rebind(&mut self, time: Duration) -> journal::Result<bool> {
        let Some(rebind) = &mut self.rebind else {
            return Ok(false);
        };
        let prepared = match rebind.prepare(&self.writer, &self.disk.cancel) {
            Ok(prepared) => prepared,
            Err(_) => {
                if self.log_level != LogLevel::Off {
                    eprintln!("offline binding workspace or candidate rejected");
                }
                return Ok(false);
            }
        };
        let Some(prepared) = prepared else {
            // Refresh JOB and retire stale tasks before sweeping their output.
            // Retry even on idle polls if a worker held the lock last time.
            let _ = rebind.collect(&mut self.writer);
            return Ok(false);
        };
        self.disk.check_running()?;
        if self
            .writer
            .publish_rebind(
                format!("g{}-rebind", time.as_nanos()),
                &prepared.verifier(),
                &prepared.shard,
                &rebind.snapshot,
            )?
            .is_none()
        {
            let id = &prepared.shard.envelope.task_digest;
            let marked = rebind.reject(id).is_ok();
            if marked {
                let _ = rebind.collect(&mut self.writer);
            }
            if self.log_level != LogLevel::Off {
                eprintln!("offline binding candidate {id} rejected (persisted={marked})");
            }
            return Ok(false);
        }
        self.install(self.writer.current_checkpoint()?, false)?;
        if prepared
            .acknowledge()
            .and_then(|_| self.rebind.as_mut().unwrap().collect(&mut self.writer))
            .is_err()
            && self.log_level != LogLevel::Off
        {
            eprintln!("offline binding cleanup deferred");
        }
        Ok(true)
    }
    fn install(
        &mut self,
        verified: search_runtime::publish::VerifiedCheckpoint,
        authorize: bool,
    ) -> journal::Result<()> {
        let (cp, cursor) =
            verified.into_cursor(&self.writer, &self.upstream.policy, &self.disk.cancel)?;
        self.upstream.expected = Some(cp.proof.scope.clone());
        if authorize {
            self.upstream
                .authorize(&cp.proof.scope)
                .map_err(|_| journal::Failure::Invalid)?;
        }
        self.writer
            .check_cursor(&cursor)
            .map_err(|_| journal::Failure::Invalid)?;
        self.disk
            .install_checkpoint(&self.writer, cp, &mut self.upstream, &cursor)?;
        self.cursor = Some(cursor);
        super::trim_heap();
        Ok(())
    }
    fn cycle(&mut self) -> Result<bool, PollFailure> {
        self.writer.reset_diagnostic();
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| journal::Failure::Invalid)?;
        let now = time.as_secs() as i64;
        let policy = self.upstream.policy.clone();
        self.upstream.failed = false;
        self.upstream.diag = Default::default();
        self.upstream.diag.stage("poll");
        let prior = self.writer.active()?;
        let mut baseline = None;
        self.upstream.bootstrap = prior.is_none();
        let reason = if prior.is_some() {
            if let Some(kb) = &self.bindings {
                if !self
                    .writer
                    .configured(kb)
                    .map_err(|_| self.upstream.refuse("binding.identity"))?
                {
                    return Err(self.upstream.refuse("binding.identity").into());
                }
            }
            let cursor = self.cursor.as_mut().ok_or(journal::Failure::Invalid)?;
            match self
                .writer
                .poll_incremental(cursor, &mut self.upstream, &policy, now)
            {
                Ok(cp) => {
                    self.disk.check_running()?;
                    let changed = self.writer.active()? != prior;
                    if let Some(cp) = cp {
                        self.install(cp, false)?
                    } else if self.upstream.directories.pending()
                        || self.disk.view.read().unwrap().is_none()
                    {
                        self.install(self.writer.current_checkpoint()?, false)?
                    }
                    self.upstream.directories.idle();
                    return Ok(self.apply_rebind(time)? || changed);
                }
                Err(sync::Error::InventoryDue) => {
                    if policy.m6.is_some() {
                        baseline = Some(hidden(&self.writer.checkpoint()?.rows));
                    }
                    "inventory_due"
                }
                Err(error) => {
                    if !self.upstream.failed {
                        self.upstream.diag.error(&error);
                    }
                    return Err(PollFailure::scan(error));
                }
            }
        } else {
            "bootstrap"
        };
        {
            let mut a = self.disk.activity.write().unwrap();
            a.mode = "full";
            a.reason = reason;
            a.stage = "scan";
        }
        self.disk.check_running()?;
        let pair = InventoryPair::read(&mut self.upstream, &policy).map_err(|error| {
            self.upstream.diag.error(&error);
            PollFailure::scan(error)
        })?;
        let rows = &pair.passes().0.rows;
        if baseline.is_some_and(|b| b != hidden(rows)) {
            return Err(self.upstream.refuse("project.native_set").into());
        }
        if self.upstream.bootstrap {
            if let Some(gate) = &self.upstream.gate {
                let mut totals = upstream::VisibleTotals::default();
                for row in rows {
                    let index = match row.identity.kind.as_str() {
                        "song" => 0,
                        "album" => 1,
                        "artist" => 2,
                        _ => return Err(self.upstream.refuse("binding.visible").into()),
                    };
                    if row.manual {
                        totals.manual[index] += 1;
                    } else if row.state == search_runtime::isolation::State::D {
                        totals.native_d[index] += 1;
                    }
                    if let Some(doc) = &row.public {
                        totals.actual[match doc.key.kind {
                            Kind::Song => 0,
                            Kind::Album => 1,
                            Kind::Artist => 2,
                        }] += 1;
                    }
                }
                let triple = |c: &sync::Counts| [c.song, c.album, c.artist];
                if !self.upstream.diag.validate_visible(
                    triple(&gate.physical),
                    triple(&pair.passes().0.proof.authoritative_counts),
                    gate.visible.as_ref().map(triple),
                    totals,
                ) {
                    return Err(PollFailure::InvalidActive);
                }
            }
        }
        self.disk.activity.write().unwrap().stage = "stage";
        self.upstream.diag.stage("stage");
        self.disk.check_running()?;
        let candidate = self
            .writer
            .stage_owned(format!("g{}", time.as_nanos()), pair, &policy, now)
            .map_err(|_| PollFailure::Candidate)?;
        self.disk.check_running()?;
        self.disk.activity.write().unwrap().stage = "publish";
        self.upstream.diag.stage("publish");
        if let Some(bindings) = &self.bindings {
            self.writer.publish_sealed(candidate, bindings)
        } else if self.rebind.is_some() {
            self.writer.publish_retaining_bindings(candidate)
        } else {
            self.writer.publish_full(candidate, None)
        }
        .map_err(|_| PollFailure::Candidate)?;
        self.disk.check_running()?;
        self.writer.installing(Install::Checkpoint);
        self.install(self.writer.current_checkpoint()?, false)?;
        self.apply_rebind(time)?;
        Ok(true)
    }
    fn wait_for_poll(
        &mut self,
        stop: &mut watch::Receiver<sync::Cancellation>,
        interval: Duration,
    ) -> bool {
        let deadline = Instant::now() + interval;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return true;
            }
            let wait = if self.hot.is_some() {
                remaining.min(Duration::from_millis(200))
            } else {
                remaining
            };
            if tokio::runtime::Handle::current()
                .block_on(async { tokio::time::timeout(wait, stop.changed()).await.is_ok() })
            {
                return false;
            }
            if self.apply_hot().is_err() {
                let intact = self.active_intact();
                if !intact {
                    self.disk.invalidate();
                }
                let mut state = self.disk.activity.write().unwrap();
                state.errors += 1;
                if !intact {
                    state.publish = "unavailable";
                }
                return true;
            }
        }
    }

    fn run(mut self, mut stop: watch::Receiver<sync::Cancellation>, defer_first_poll: bool) {
        let interval = self
            .upstream
            .config
            .interval
            .unwrap_or(Duration::from_secs(sync::POLL_SECONDS as u64));
        // An API reprojection is complete locally. Schedule the next online
        // maintenance poll independently of the reprojection startup.
        if defer_first_poll && !self.wait_for_poll(&mut stop, interval) {
            return;
        }
        while self.disk.cancel.check().is_ok() {
            {
                let mut a = self.disk.activity.write().unwrap();
                a.poll = "running";
                a.stage = "checkpoint";
                a.mode = "incremental";
                a.reason = "none";
            }
            let result = self.cycle();
            if result.is_err() {
                self.upstream
                    .directories
                    .rollback(&mut self.upstream.album_hints);
            }
            let diag = self.writer.diagnostic();
            if self.disk.cancel.check().is_err() {
                break;
            }
            let retain = matches!(result, Err(PollFailure::Candidate)) && self.active_intact();
            {
                let mut state = self.disk.activity.write().unwrap();
                state.stage = "idle";
                match result {
                    Ok(changed) => {
                        state.poll = "ok";
                        if changed {
                            state.publish = "ok";
                            if let Ok(serde_json::Value::Object(metrics)) =
                                serde_json::to_value(diag)
                            {
                                if let Some(fields) = state.diagnostic.as_object_mut() {
                                    fields.extend(metrics)
                                } else {
                                    state.diagnostic = metrics.into()
                                }
                            }
                        }
                    }
                    Err(_) => {
                        if !retain {
                            self.disk.invalidate();
                            state.publish = "unavailable";
                        }
                        state.poll = "failed";
                        state.errors += 1;
                        state.diagnostic = self.upstream.diag.fields();
                        if !diag.stage.is_empty()
                            && (self.upstream.diag.stage == "publish"
                                || matches!(diag.stage, "publish.install" | "publish.finish")
                                || diag.publish_observation == "unknown")
                        {
                            state.diagnostic["last_error_stage"] = diag.stage.into();
                            state.diagnostic["last_error_subcode"] = diag.subcode.into();
                            if let (Some(fields), Ok(serde_json::Value::Object(metrics))) =
                                (state.diagnostic.as_object_mut(), serde_json::to_value(diag))
                            {
                                fields.extend(metrics);
                            }
                        }
                        if self.log_level != LogLevel::Off {
                            eprintln!("{}", state.diagnostic);
                        }
                    }
                }
            }
            if !self.wait_for_poll(&mut stop, interval) {
                return;
            }
        }
    }
}
pub(super) fn start(
    config: &mut RuntimeConfig,
    pool: Pool,
    stop: watch::Receiver<sync::Cancellation>,
    progress: Startup,
) -> io::Result<(Arc<dyn SessionFactory>, tokio::task::JoinHandle<()>)> {
    let started = std::time::Instant::now();
    let cancel = stop.borrow().clone();
    let check = || cancel.check().map_err(|_| io::ErrorKind::Interrupted);
    check()?;
    let root = config.state.as_ref().ok_or(io::ErrorKind::InvalidInput)?;
    fs::create_dir_all(root)?;
    let root = root.canonicalize()?;
    let index = root.join("index");
    if let Some(path) = &config.index {
        if path != &config.state.as_ref().unwrap().join("index")
            && path != &index
            && path.canonicalize().ok().as_ref() != Some(&index)
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
    }
    let settings = std::mem::take(&mut config.sync);
    let mode = if settings.mode.is_empty() {
        "off"
    } else {
        settings.mode
    };
    let url = config
        .http
        .upstream
        .to_string()
        .trim_end_matches('/')
        .to_owned();
    let expected = config
        .libraries
        .iter()
        .map(ToString::to_string)
        .collect::<std::collections::BTreeSet<_>>();
    let db = if mode == "db" {
        Some(
            settings
                .db
                .as_ref()
                .ok_or(io::ErrorKind::InvalidInput)?
                .canonicalize()?,
        )
    } else {
        None
    };
    let upstream_url = url.clone();
    let gate = quarantine::Gate::load(mode)?;
    if gate.is_some() && !expected.is_empty() && expected != ["1".to_string()].into() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let source = journal::Source {
        key: gate.as_ref().map_or("navidrome", |g| g.source.as_str()),
        url: &url,
        user: settings.user.as_deref().unwrap_or("local"),
        index: index.to_str().ok_or(io::ErrorKind::InvalidInput)?,
    };
    check()?;
    let bindings = config
        .bindings
        .as_ref()
        .map(|path| {
            let snapshot = config
                .aliases
                .work_root
                .as_ref()
                .ok_or(io::ErrorKind::InvalidInput)?;
            let version = config
                .aliases
                .kb_version
                .clone()
                .ok_or(io::ErrorKind::InvalidInput)?;
            let instance = setting("WORK_KB_SOURCE_INSTANCE", &["WORK_KB_SOURCE_INSTANCE"])
                .map_err(|_| io::ErrorKind::InvalidInput)?
                .ok_or(io::ErrorKind::InvalidInput)?;
            SealedBindings::open(snapshot, path, instance, version)
                .map_err(|_| io::ErrorKind::InvalidData)
        })
        .transpose()?;
    let bootstrap = root.read_dir()?.next().is_none();
    let schema = hash(b"navidrome-v3");
    let probe = move |scope: &Scope| {
        (expected.is_empty() || scope.libraries == expected)
            && scope.observed_libraries == scope.libraries
            && match mode {
                "db" => {
                    scope.source_kind == sync::SourceKind::Db
                        && db.as_ref().is_some_and(|path| {
                            scope.db_file.as_deref() == path.to_str()
                                && std::fs::metadata(path).is_ok_and(|metadata| {
                                    use std::os::unix::fs::MetadataExt;
                                    scope.db_identity == Some((metadata.dev(), metadata.ino()))
                                })
                        })
                }
                "api" => {
                    scope.source_kind == sync::SourceKind::Api
                        && scope.canonical_url.as_ref() == Some(&upstream_url)
                }
                _ => true,
            }
    };
    let phase = |stage, active| *progress.write().unwrap() = (stage, active);
    use search_runtime::recovery::RecoveryCoordinator;
    let (writer, recovered) = if let Some(configured) = &bindings {
        RecoveryCoordinator::restore_with_bindings(
            &root, source, &schema, bootstrap, probe, phase, configured,
        )
    } else {
        RecoveryCoordinator::restore(&root, source, &schema, bootstrap, probe, phase)
    }
    .map_err(|error| {
        let stage = progress.read().unwrap().0;
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("recovery {stage}: {error}"),
        )
    })?;
    check()?;
    let disk = Arc::new(Disk {
        cancel: cancel.clone(),
        reader: writer.online_reader(),
        mode,
        view: Default::default(),
        ready_gate: config
            .rebind
            .as_ref()
            .map(|_| Arc::new(tokio::sync::RwLock::new(()))),
        activity: RwLock::new(Activity {
            stage: "idle",
            mode: "none",
            reason: "none",
            elapsed: 0,
            poll: "idle",
            publish: "none",
            errors: 0,
            diagnostic: Default::default(),
        }),
    });
    let mut upstream = upstream::Upstream::new(
        settings,
        writer.binding().map_err(|_| io::ErrorKind::InvalidData)?,
        pool,
        url,
        stop.clone(),
        &root,
    );
    if let Some(g) = gate {
        upstream.policy = g.policy.clone();
        upstream.gate = Some(g);
    }
    upstream.progress = Some(Arc::downgrade(&disk));
    let mut rebind = config
        .rebind
        .as_ref()
        .filter(|_| bindings.is_none())
        .zip(config.aliases.work_root.as_ref())
        .map(|(root, snapshot)| {
            rebind::Rebind::new(
                root.clone(),
                snapshot.clone(),
                config.aliases.kb_version.clone(),
            )
        });
    let validated = rebind
        .as_mut()
        .map(|workspace| workspace.validate(&writer))
        .transpose()
        .map_err(|_| io::ErrorKind::InvalidData)?
        .flatten();
    let mut worker = Worker {
        cursor: None,
        log_level: config.log_level,
        bindings,
        rebind,
        hot: config.rebind.as_deref().map(hot::Queue::new),
        writer,
        disk: disk.clone(),
        upstream,
    };
    let mut defer_first_poll = false;
    if let Some(verified) = recovered {
        if let Some(manifest) = worker
            .writer
            .active()
            .map_err(|_| io::ErrorKind::InvalidData)?
        {
            worker.upstream.directories.recover(&manifest);
        }
        let local = verified.needs_reprojection();
        let cp = verified.checkpoint();
        let invalid = io::ErrorKind::InvalidData;
        if cp.disabled
            || cp.frozen
            || !cp.matches_policy(&worker.upstream.policy)
            || (!local
                && !worker
                    .bindings
                    .as_ref()
                    .map(|kb| worker.writer.configured(kb))
                    .transpose()
                    .map_err(|_| invalid)?
                    .unwrap_or(
                        cp.binding.kb_version == "none"
                            || (mode == "off"
                                && config
                                    .aliases
                                    .kb_version
                                    .as_ref()
                                    .is_none_or(|pin| pin == &cp.binding.kb_version))
                            || validated.is_some_and(|(stamp, base)| {
                                base.is_some()
                                    && stamp.kb_version == cp.binding.kb_version
                                    && stamp.bindings_digest == cp.binding.bindings_digest
                                    && stamp.alias_version == cp.binding.alias_version
                            }),
                    ))
        {
            return Err(invalid.into());
        }
        if let Some(g) = &worker.upstream.gate {
            g.validate_checkpoint(cp)?;
        }
        check()?;
        *progress.write().unwrap() = ("authorize", true);
        if local {
            if mode == "off" {
                return Err(invalid.into());
            }
            worker.upstream.authorize_local(&cp.proof.scope)?;
            *progress.write().unwrap() = ("local_reprojection", true);
            let time = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| invalid)?;
            worker
                .writer
                .reproject_local(
                    verified,
                    format!("g{}-local", time.as_nanos()),
                    worker.bindings.as_ref().ok_or(invalid)?,
                )
                .map_err(|error| {
                    let diag = worker.writer.diagnostic();
                    io::Error::new(
                        invalid,
                        format!(
                            "local reprojection {}/{}: {error}",
                            diag.stage, diag.subcode
                        ),
                    )
                })?;
            worker
                .install(
                    worker.writer.current_checkpoint().map_err(|_| invalid)?,
                    false,
                )
                .map_err(|_| invalid)?;
            disk.activity.write().unwrap().publish = "local_reprojection";
            defer_first_poll = mode == "api";
        } else {
            worker.install(verified, true).map_err(|_| invalid)?;
            disk.activity.write().unwrap().publish = "recovered";
        }
    }
    *progress.write().unwrap() = ("aliases", worker.cursor.is_some());
    disk.activity.write().unwrap().elapsed = started.elapsed().as_millis() as u64;
    let task = tokio::task::spawn_blocking(move || {
        if mode != "off" {
            worker.run(stop, defer_first_poll)
        }
    });
    Ok((disk, task))
}
