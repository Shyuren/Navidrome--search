use super::*;
use crate::config::SyncConfig;
use search_runtime::{
    isolation::Policy,
    journal::{self, hash},
    publish::{Install, PublishAuthority, SealedBindings},
    sync::{self, InventoryPair, OnlineReader, Scope},
};
use std::{
    collections::HashMap,
    fs,
    sync::RwLock,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;
mod quarantine;
mod upstream;

type LibrariesById = HashMap<Box<str>, Option<u64>>;
struct View {
    stamp: ReadStamp,
    libraries: Vec<i32>,
    kb_source: Option<String>,
    rows: HashMap<Kind, LibrariesById>,
    explicit: HashMap<Kind, HashMap<Box<str>, Box<str>>>,
}
#[derive(Default)]
struct Activity {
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
}
impl Disk {
    fn check_running(&self) -> journal::Result<()> {
        self.cancel.check().map_err(|_| journal::Failure::Invalid)
    }
    fn install(&self, writer: &PublishAuthority) -> journal::Result<()> {
        writer.installing(Install::Checkpoint);
        self.install_checkpoint(writer, writer.checkpoint()?)
    }
    fn install_checkpoint(
        &self,
        writer: &PublishAuthority,
        checkpoint: sync::Checkpoint,
    ) -> journal::Result<()> {
        writer.installing(Install::View);
        let Some(manifest) = writer.active()? else {
            return Ok(());
        };
        let mut rows: HashMap<Kind, LibrariesById> = HashMap::new();
        let mut explicit: HashMap<Kind, HashMap<Box<str>, Box<str>>> = HashMap::new();
        for doc in checkpoint.rows.into_iter().filter_map(|row| row.public) {
            self.check_running()?;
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
                .entry(doc.key.id.into_boxed_str())
                .and_modify(|slot| *slot = None)
                .or_insert(Some(library));
        }
        let libraries = checkpoint
            .proof
            .scope
            .libraries
            .iter()
            .map(|id| id.parse())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| journal::Failure::Invalid)?;
        *self.view.write().unwrap() = Some(View {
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
    fn control(&self) -> &CoordinatorControl {
        self.reader.control()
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
        let library = view.rows.get(&key.kind)?.get(key.id.as_str())?.as_ref()?;
        Some(InstanceRef {
            kind: key.kind,
            entity_id: key.id.clone(),
            library: *library,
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
        self.activity.read().unwrap().diagnostic.clone()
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
struct Worker {
    writer: PublishAuthority,
    bindings: Option<SealedBindings>,
    disk: Arc<Disk>,
    upstream: upstream::Upstream,
}
impl Worker {
    fn cycle(&mut self) -> journal::Result<bool> {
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
        if prior.is_some() && policy.m6.is_some() {
            let cp = self
                .writer
                .checkpoint()
                .map_err(|_| self.upstream.refuse("binding.identity"))?;
            if !cp.matches_policy(&policy) {
                return Err(self.upstream.refuse("binding.digest"));
            }
            let keys = hidden(&cp.rows);
            if keys.len() != 5 {
                return Err(self.upstream.refuse("project.native_set"));
            }
            baseline = Some(keys);
        }
        if prior.is_some()
            && self
                .bindings
                .as_ref()
                .map(|kb| self.writer.configured(kb))
                .transpose()?
                .unwrap_or(true)
            && (baseline.is_some() || self.writer.checkpoint().is_ok())
        {
            self.disk.check_running()?;
            if let Ok(checkpoint) = self.writer.poll(&mut self.upstream, &policy, now) {
                self.disk.check_running()?;
                let changed = self.writer.active()? != prior;
                if changed || self.disk.view.read().unwrap().is_none() {
                    self.disk.install_checkpoint(&self.writer, checkpoint)?;
                }
                return Ok(changed);
            }
            self.disk.check_running()?;
            self.disk.invalidate();
            let publication = self.writer.diagnostic();
            if self.upstream.failed
                || publication.publish_observation == "unknown"
                || publication.stage == "publish.finish"
            {
                return Err(journal::Failure::Invalid);
            }
            // Do not turn a frozen M6 increment into an implicit full rebuild.
            if policy.m6.is_some() && self.writer.checkpoint().is_err() {
                return Err(self.upstream.refuse("project.native_set"));
            }
        }
        let pair = InventoryPair::read(&mut self.upstream, &policy).map_err(|error| {
            self.upstream.diag.error(&error);
            journal::Failure::Invalid
        })?;
        let rows = &pair.passes().0.rows;
        if baseline.is_some_and(|b| b != hidden(rows)) {
            return Err(self.upstream.refuse("project.native_set"));
        }
        if self.upstream.bootstrap {
            if let Some(gate) = &self.upstream.gate {
                let mut totals = upstream::VisibleTotals::default();
                for row in rows {
                    let index = match row.identity.kind.as_str() {
                        "song" => 0,
                        "album" => 1,
                        "artist" => 2,
                        _ => return Err(self.upstream.refuse("binding.visible")),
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
                    return Err(journal::Failure::Invalid);
                }
            }
        }
        self.upstream.diag.stage("stage");
        self.disk.check_running()?;
        let candidate =
            self.writer
                .stage_owned(format!("g{}", time.as_nanos()), pair, &policy, now)?;
        self.disk.check_running()?;
        self.upstream.diag.stage("publish");
        if let Some(bindings) = &self.bindings {
            self.writer.publish_sealed(candidate, bindings)?;
        } else {
            self.writer.publish_full(candidate, None)?;
        }
        self.disk.check_running()?;
        self.disk.install(&self.writer)?;
        Ok(true)
    }
    fn run(mut self, mut stop: watch::Receiver<sync::Cancellation>) {
        let interval = self
            .upstream
            .config
            .interval
            .unwrap_or(Duration::from_secs(sync::POLL_SECONDS as u64));
        while self.disk.cancel.check().is_ok() {
            self.disk.activity.write().unwrap().poll = "running";
            let result = self.cycle();
            let diag = self.writer.diagnostic();
            if self.disk.cancel.check().is_err() {
                break;
            }
            {
                let mut state = self.disk.activity.write().unwrap();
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
                        self.disk.invalidate();
                        state.poll = "failed";
                        state.errors += 1;
                        state.publish = "unavailable";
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
                        eprintln!("{}", state.diagnostic);
                    }
                }
            }
            if tokio::runtime::Handle::current()
                .block_on(async { tokio::time::timeout(interval, stop.changed()).await.is_ok() })
            {
                break;
            }
        }
    }
}
pub(super) fn start(
    config: &mut RuntimeConfig,
    pool: Pool,
    stop: watch::Receiver<sync::Cancellation>,
) -> io::Result<(Arc<dyn SessionFactory>, tokio::task::JoinHandle<()>)> {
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
    eprintln!("source={mode} db_access=read-only");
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
            let instance = std::env::var("WORK_KB_SOURCE_INSTANCE")
                .map_err(|_| io::ErrorKind::InvalidInput)?;
            SealedBindings::open(snapshot, path, instance, version)
                .map_err(|_| io::ErrorKind::InvalidData)
        })
        .transpose()?;
    let writer = PublishAuthority::open(
        &root,
        source,
        &hash(b"navidrome-v3"),
        root.read_dir()?.next().is_none(),
        move |scope: &Scope| {
            (expected.is_empty() || scope.libraries == expected)
                && scope.observed_libraries == scope.libraries
                && match mode {
                    "db" => db.as_ref().is_some_and(|path| {
                        scope.db_file.as_deref() == path.to_str()
                            && std::fs::metadata(path).is_ok_and(|metadata| {
                                use std::os::unix::fs::MetadataExt;
                                scope.db_identity == Some((metadata.dev(), metadata.ino()))
                            })
                    }),
                    "api" => scope.canonical_url.as_ref() == Some(&upstream_url),
                    _ => true,
                }
        },
    )
    .map_err(|_| io::ErrorKind::InvalidData)?;
    check()?;
    let disk = Arc::new(Disk {
        cancel: cancel.clone(),
        reader: writer.online_reader(),
        mode,
        view: Default::default(),
        activity: RwLock::new(Activity {
            poll: "idle",
            publish: "none",
            errors: 0,
            diagnostic: Default::default(),
        }),
    });
    if gate.is_none()
        && bindings
            .as_ref()
            .map(|kb| writer.configured(kb))
            .transpose()
            .map_err(|_| io::ErrorKind::InvalidData)?
            .unwrap_or(true)
        && writer
            .active()
            .map_err(|_| io::ErrorKind::InvalidData)?
            .is_some()
    {
        check()?;
        if let Ok(checkpoint) = writer.checkpoint() {
            if !checkpoint.matches_policy(&Policy {
                version: "v3".into(),
                ..Default::default()
            }) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            check()?;
            disk.install_checkpoint(&writer, checkpoint)
                .map_err(|_| io::ErrorKind::InvalidData)?;
            disk.activity.write().unwrap().publish = "recovered";
        }
    }
    check()?;
    let mut upstream = upstream::Upstream::new(
        settings,
        writer.binding().map_err(|_| io::ErrorKind::InvalidData)?,
        pool,
        url,
        stop.clone(),
    );
    if let Some(g) = gate {
        upstream.policy = g.policy.clone();
        upstream.gate = Some(g);
    }
    let worker = Worker {
        bindings,
        writer,
        disk: disk.clone(),
        upstream,
    };
    let task = tokio::task::spawn_blocking(move || {
        if mode != "off" {
            worker.run(stop)
        }
    });
    Ok((disk, task))
}
