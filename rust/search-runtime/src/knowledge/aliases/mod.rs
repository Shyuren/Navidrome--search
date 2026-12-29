//! Query-only aliases. Pin a snapshot for the request, and check its version
//! again at the caller's final read fence. No catalog writes or engine leases.
mod dictionary;
mod series;
mod sqlite;
#[cfg(test)]
mod tests;
mod text;
mod work;
use crate::{
    Kind::{self, *},
    ReadStamp, SearchError,
};
use arc_swap::ArcSwap;
pub use dictionary::{ForeignAliases, QueryAliases};
pub use series::{distinctive, short_names, work_queries};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    env, fs,
    io::ErrorKind,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    thread,
    time::Duration,
};
pub use text::{foreign_key, key, normalize, safe, strip_query_quotes};
pub use work::WorkIndex;

pub type Candidate = (String, Kind);
#[derive(Default, Clone)]
pub struct AliasSnapshot {
    aliases: Arc<QueryAliases>,
    foreign: Arc<ForeignAliases>,
    index: Arc<WorkIndex>,
    work_stamp: Option<Result<Identity, ErrorKind>>,
    query_digest: String,
    foreign_digest: String,
    pub alias_version: String,
}
impl AliasSnapshot {
    pub fn work_index_status(&self) -> (&'static str, usize, usize) {
        let state = if !self.index.digest.is_empty() {
            "loaded"
        } else if self.work_stamp.is_some() {
            "failed"
        } else {
            "disabled"
        };
        (state, self.index.works, self.index.aliases)
    }
    pub fn expand(
        &self,
        query: &str,
        kinds: &[Kind],
        stamp: &ReadStamp,
    ) -> Result<Vec<Candidate>, SearchError> {
        if stamp.alias_version != self.alias_version {
            return Err(SearchError::Stale);
        }
        Ok(self.plan(query, kinds))
    }
    pub fn plan(&self, query: &str, kinds: &[Kind]) -> Vec<Candidate> {
        let term = strip_query_quotes(query);
        if !safe(term) {
            return vec![];
        }
        let groups = self.aliases.expand_by_kind(term, None, 5);
        let (normal, bare) = self.foreign.lookup(term);
        let song = kinds.contains(&Song);
        let title = if song { self.index.lookup(term) } else { None };
        let mut choices = Vec::new();
        if let Some(name) = title {
            choices.push((name.to_owned(), Song))
        }
        choices.extend(normal.iter().filter(|(_, k)| kinds.contains(k)).cloned());
        for kind in [Song, Album, Artist] {
            if kinds.contains(&kind) && !(kind == Song && title.is_some()) {
                choices.extend(groups[&kind].iter().map(|name| (name.clone(), kind)));
            }
        }
        if song {
            choices.extend(work_queries(term).into_iter().map(|name| (name, Song)));
            if title.is_none() && !bare.is_empty() {
                let mut deferred: HashSet<_> =
                    bare.iter().map(|(name, _)| foreign_key(name)).collect();
                deferred.insert(foreign_key(term));
                choices.retain(|(name, k)| *k != Song || !deferred.contains(&foreign_key(name)));
                choices.extend_from_slice(bare);
            }
        }
        let original = key(term);
        let mut seen = HashSet::new();
        choices
            .into_iter()
            .filter(|(name, k)| {
                let candidate = key(name);
                name.chars().count() <= 256
                    && candidate != original
                    && safe(name)
                    && seen.insert((candidate, *k))
            })
            .take(4)
            .collect()
    }
}

#[derive(Default, Clone)]
pub struct AliasConfig {
    /// Directory containing all three deployed JSON files. None uses embedded defaults.
    pub directory: Option<PathBuf>,
    pub custom: Option<PathBuf>,
    pub work_root: Option<PathBuf>,
    pub kb_version: Option<String>,
}
impl AliasConfig {
    pub fn with_env(mut self) -> Self {
        let get = |k: &str| env::var(k).ok().filter(|v| !v.is_empty());
        self.custom = self.custom.or_else(|| {
            get("CUSTOM_ALIASES_PATH")
                .or_else(|| get("QUERY_ALIASES_PATH"))
                .map(Into::into)
        });
        self.work_root = self
            .work_root
            .or_else(|| get("WORK_KB_SNAPSHOT_DIR").map(Into::into));
        self.kb_version = self.kb_version.or_else(|| get("WORK_KB_VERSION"));
        self
    }
    fn paths(&self) -> [Option<PathBuf>; 5] {
        let file = |name: &str| self.directory.as_ref().map(|dir| dir.join(name));
        [
            file("aliases.json"),
            file("work_aliases.json"),
            self.custom.clone(),
            file("foreign_aliases.json"),
            self.work_root.as_ref().map(|p| p.join("CURRENT")),
        ]
    }
}
type Identity = (u64, i64, i64, u64);
fn identity(m: &fs::Metadata) -> Identity {
    (m.ino(), m.mtime(), m.mtime_nsec(), m.len())
}
type Fingerprints = [Option<Result<Identity, ErrorKind>>; 5];
fn file_stamp(path: &Path) -> Result<Identity, ErrorKind> {
    fs::metadata(path)
        .map(|m| identity(&m))
        .map_err(|e| e.kind())
}
fn fingerprint(paths: &[Option<PathBuf>; 5]) -> Fingerprints {
    paths.each_ref().map(|p| p.as_deref().map(file_stamp))
}
fn read(path: Option<&Path>, builtin: &[u8]) -> Option<Vec<u8>> {
    match path {
        Some(p) => fs::read(p).ok(),
        None => Some(builtin.to_vec()),
    }
}
fn digest(parts: &[&[u8]]) -> String {
    let mut state = Sha256::new();
    for part in parts {
        state.update((part.len() as u64).to_be_bytes());
        state.update(part)
    }
    format!("{:x}", state.finalize())
}
pub struct QueryExpander {
    config: AliasConfig,
    current: Arc<ArcSwap<AliasSnapshot>>,
    previous: Arc<Mutex<Option<Fingerprints>>>,
    pending: Arc<AtomicBool>,
}
impl QueryExpander {
    pub fn new(config: AliasConfig) -> Self {
        let planner = Self {
            config,
            current: Arc::new(ArcSwap::from_pointee(AliasSnapshot::default())),
            previous: Arc::default(),
            pending: Arc::default(),
        };
        planner.refresh();
        planner
    }
    pub fn snapshot(&self) -> Arc<AliasSnapshot> {
        let pinned = self.current.load_full();
        let Some(root) = &self.config.work_root else {
            return pinned;
        };
        let stamp = file_stamp(&root.join("CURRENT"));
        if pinned.work_stamp == Some(stamp) {
            return pinned;
        }

        // Pin the miss before scheduling a reload, even if the worker finishes
        // immediately. Never wait for the writer or mutate an in-flight plan.
        let mut empty = (*pinned).clone();
        empty.index = Arc::default();
        empty.work_stamp = Some(stamp);
        let miss = Self::versioned(empty);
        if !self.pending.swap(true, Ordering::AcqRel) {
            let worker = Self {
                config: self.config.clone(),
                current: self.current.clone(),
                previous: self.previous.clone(),
                pending: self.pending.clone(),
            };
            if thread::Builder::new()
                .spawn(move || {
                    worker.refresh();
                    worker.pending.store(false, Ordering::Release);
                })
                .is_err()
            {
                self.pending.store(false, Ordering::Release);
            }
        }
        miss
    }
    pub fn is_current(&self, snapshot: &AliasSnapshot) -> bool {
        self.snapshot().alias_version == snapshot.alias_version
    }
    pub fn plan(&self, query: &str, kinds: &[Kind]) -> Vec<Candidate> {
        self.snapshot().plan(query, kinds)
    }
    fn versioned(mut snapshot: AliasSnapshot) -> Arc<AliasSnapshot> {
        snapshot.alias_version = digest(&[
            snapshot.query_digest.as_bytes(),
            snapshot.foreign_digest.as_bytes(),
            snapshot.index.digest.as_bytes(),
        ]);
        Arc::new(snapshot)
    }
    /// Also suitable for a SIGHUP handler's worker. Readers never wait for SQLite.
    pub fn refresh(&self) {
        self.refresh_with(|| {})
    }
    fn refresh_with(&self, after_load: impl FnOnce()) {
        let mut previous = self.previous.lock().unwrap();
        let paths = self.config.paths();
        let stamp = fingerprint(&paths);
        if previous.as_ref() == Some(&stamp) {
            return;
        }
        let mut next = (**self.current.load()).clone();
        let changed = |i: usize| previous.as_ref().is_none_or(|old| old[i] != stamp[i]);
        if changed(4) && !next.index.digest.is_empty() {
            next.index = Arc::default();
            // A discarded load must never leave a seemingly fresh empty index.
            next.work_stamp = None;
            self.current.store(Self::versioned(next.clone()));
        }
        if (0..3).any(changed) {
            if let (Some(a), Some(w)) = (
                read(
                    paths[0].as_deref(),
                    include_bytes!("../../../../../app/aliases.json"),
                ),
                read(
                    paths[1].as_deref(),
                    include_bytes!("../../../../../app/work_aliases.json"),
                ),
            ) {
                let load = |custom: Option<&[u8]>| {
                    let aliases = QueryAliases::load(&a, &w, custom)?;
                    Some((
                        Arc::new(aliases),
                        digest(&[&a, &w, custom.unwrap_or_default()]),
                    ))
                };
                let candidate = match &paths[2] {
                    Some(p) => fs::read(p).ok().and_then(|b| load(Some(&b))).or_else(|| {
                        if previous.is_none() {
                            load(None)
                        } else {
                            None
                        }
                    }),
                    None => load(None),
                };
                if let Some((aliases, hash)) = candidate {
                    next.aliases = aliases;
                    next.query_digest = hash
                }
            }
        }
        if changed(3) {
            if stamp[3] == Some(Err(ErrorKind::NotFound)) {
                next.foreign = Arc::default();
                next.foreign_digest.clear();
            } else if let Some(bytes) = read(
                paths[3].as_deref(),
                include_bytes!("../../../../../app/foreign_aliases.json"),
            ) {
                if let Some(table) = ForeignAliases::load(&bytes) {
                    next.foreign = Arc::new(table);
                    next.foreign_digest = digest(&[&bytes]);
                }
            }
        }
        if changed(4) {
            next.index = match &self.config.work_root {
                Some(root) if matches!(stamp[4], Some(Ok(_))) => {
                    match WorkIndex::load(root, self.config.kb_version.as_deref()) {
                        Some(index) => Arc::new(index),
                        None => Arc::default(), // work_stamp distinguishes failed from disabled
                    }
                }
                _ => Arc::default(),
            };
        }
        after_load();
        if fingerprint(&paths) == stamp {
            next.work_stamp = stamp[4];
            self.current.store(Self::versioned(next));
            *previous = Some(stamp);
        } else if let Some(old) = previous.as_mut() {
            // Retry even if CURRENT was restored after immediate invalidation.
            old[4] = None;
        }
    }
    /// One weakly held worker per registration, exits after the owner is dropped.
    pub fn start_polling(self: &Arc<Self>) -> thread::JoinHandle<()> {
        let weak = Arc::downgrade(self);
        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(2));
            let Some(planner) = weak.upgrade() else { break };
            planner.refresh();
        })
    }
}

// Python 3.12 / pinned offline image. Keep the previous snapshot producer accepted.
const SONARA_NORMALIZER: &str = "6760c72ca892ef1cfe5d9599b380e9b49c3a20187c8b4e85815b7273b520018b";

pub(crate) fn supported_normalizer(candidate: &str, legacy: &str) -> bool {
    candidate == legacy || candidate == SONARA_NORMALIZER
}
