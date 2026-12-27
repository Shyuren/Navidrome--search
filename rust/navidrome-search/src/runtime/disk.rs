use super::*;
use crate::config::SyncConfig;
use search_runtime::{
    isolation::Policy,
    journal::{self, hash},
    publish::{PublishAuthority, SealedBindings},
    sync::{self, InventoryPair, OnlineReader, Scope},
};
use std::{
    collections::HashMap,
    fs,
    sync::RwLock,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;
mod upstream;

struct View {
    stamp: ReadStamp,
    libraries: Vec<i32>,
    kb_source: Option<String>,
    rows: HashMap<(Kind, String), Option<InstanceRef>>,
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
        self.install_checkpoint(writer, writer.checkpoint()?)
    }
    fn install_checkpoint(
        &self,
        writer: &PublishAuthority,
        checkpoint: sync::Checkpoint,
    ) -> journal::Result<()> {
        let Some(manifest) = writer.active()? else {
            return Ok(());
        };
        let mut rows = HashMap::new();
        for doc in checkpoint.rows.into_iter().filter_map(|row| row.public) {
            self.check_running()?;
            let entity = InstanceRef {
                kind: doc.key.kind,
                entity_id: doc.key.id.clone(),
                entity_instance: doc.instance,
                library: doc.library.parse().map_err(|_| journal::Failure::Invalid)?,
            };
            rows.entry((entity.kind, doc.key.id))
                .and_modify(|slot| *slot = None)
                .or_insert(Some(entity));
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
            libraries,
        });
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
        view.rows.get(&(key.kind, key.id.clone()))?.clone()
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
struct Worker {
    writer: PublishAuthority,
    bindings: Option<SealedBindings>,
    disk: Arc<Disk>,
    upstream: upstream::Upstream,
}
impl Worker {
    fn cycle(&mut self) -> journal::Result<bool> {
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| journal::Failure::Invalid)?;
        let now = time.as_secs() as i64;
        let policy = Policy {
            version: "v3".into(),
            ..Default::default()
        };
        self.upstream.failed = false;
        self.upstream.diag = Default::default();
        self.upstream.diag.stage("poll");
        let prior = self.writer.active()?;
        if prior.is_some()
            && self
                .bindings
                .as_ref()
                .map(|kb| self.writer.configured(kb))
                .transpose()?
                .unwrap_or(true)
            && self.writer.checkpoint().is_ok()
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
            if self.upstream.failed {
                return Err(journal::Failure::Invalid);
            }
        }
        let pair = InventoryPair::read(&mut self.upstream, &policy).map_err(|error| {
            self.upstream.diag.error(&error);
            journal::Failure::Invalid
        })?;
        self.upstream.diag.stage("stage");
        self.disk.check_running()?;
        let candidate = self
            .writer
            .stage(format!("g{}", time.as_nanos()), &pair, &policy, now)?;
        self.disk.check_running()?;
        self.upstream.diag.stage("publish");
        if let Some(bindings) = &self.bindings {
            self.upstream.diag.stage("bindings");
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
            if self.disk.cancel.check().is_err() {
                break;
            }
            {
                let mut state = self.disk.activity.write().unwrap();
                match result {
                    Ok(changed) => {
                        state.poll = "ok";
                        if changed {
                            state.publish = "ok"
                        }
                    }
                    Err(_) => {
                        self.disk.invalidate();
                        state.poll = "failed";
                        state.errors += 1;
                        state.publish = "unavailable";
                        state.diagnostic = self.upstream.diag.fields();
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
    let source = journal::Source {
        key: "navidrome",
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
    if bindings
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
            check()?;
            disk.install_checkpoint(&writer, checkpoint)
                .map_err(|_| io::ErrorKind::InvalidData)?;
            disk.activity.write().unwrap().publish = "recovered";
        }
    }
    check()?;
    let upstream = upstream::Upstream::new(
        settings,
        writer.binding().map_err(|_| io::ErrorKind::InvalidData)?,
        pool,
        url,
        stop.clone(),
    );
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
