//! Single writer. active.json is the commit record. Immutable parts and the
//! source fence are durable before a pointer to either becomes reachable.
use crate::{
    index,
    ingest::{BindingLookup, WorkKbConfig},
    recall::Engine,
    wire::*,
    work_kb::{self, Alias, BindingRow, Identity, SeriesEdge, WorkKbHandle},
    Store,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::{self, File},
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard, Weak,
    },
    time::{Duration, Instant},
};
use tantivy::Index;
type R<T> = Result<T, Error>;
fn bad<T>(_: T) -> Error {
    Error::Corrupt
}
fn require(ok: bool) -> R<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::Conflict)
    }
}
fn nonce() -> R<String> {
    let mut n = [0; 32];
    File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut n))
        .map_err(bad)?;
    Ok(hex(&n))
}
fn hash(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}
pub(crate) fn scratch() -> R<rusqlite::Connection> {
    let db = rusqlite::Connection::open("").map_err(bad)?;
    db.execute_batch("PRAGMA temp_store=FILE; PRAGMA cache_size=-8192; PRAGMA mmap_size=0; PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; BEGIN").map_err(bad)?;
    Ok(db)
}
fn file_hash(path: &Path) -> R<String> {
    let mut digest = Sha256::new();
    std::io::copy(&mut File::open(path).map_err(bad)?, &mut digest).map_err(bad)?;
    Ok(format!("{:x}", digest.finalize()))
}
fn json_hash(value: &impl Serialize) -> R<String> {
    let mut digest = Sha256::new();
    serde_json::to_writer(&mut digest, value).map_err(bad)?;
    Ok(format!("{:x}", digest.finalize()))
}
#[derive(Clone)]
struct Logged(Arc<Delta>);
impl std::ops::Deref for Logged {
    type Target = Delta;
    fn deref(&self) -> &Delta {
        &self.0
    }
}
impl Serialize for Logged {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.as_ref().serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for Logged {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Delta::deserialize(deserializer).map(|delta| Self(Arc::new(delta)))
    }
}
struct Stage {
    path: PathBuf,
    inode: Node,
    registered: bool,
}
impl Stage {
    fn new(parent: &Path) -> R<Self> {
        use std::os::unix::fs::DirBuilderExt;
        let path = parent.join(nonce()?);
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .map_err(bad)?;
        Ok(Self {
            inode: node(&path, true)?,
            path,
            registered: false,
        })
    }
    fn name(&self) -> R<String> {
        self.path
            .file_name()
            .and_then(|name| name.to_str())
            .map(String::from)
            .ok_or(Error::Corrupt)
    }
}
impl Drop for Stage {
    fn drop(&mut self) {
        // An injected process death must leave even unregistered stages on disk.
        if !std::thread::panicking() && !self.registered && node(&self.path, true) == Ok(self.inode)
        {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Companion {
    name: String,
    inode: Node,
    modified: (i64, i64),
    len: u64,
    sha: String,
}
impl Companion {
    fn path(&self, dir: &Path) -> R<PathBuf> {
        require(safe(&self.name))?;
        let path = dir.join(&self.name);
        require(
            node(&path, false)? == self.inode
                && modified(&path)? == self.modified
                && fs::metadata(&path).map_err(bad)?.len() == self.len,
        )?;
        Ok(path)
    }
}
impl Part {
    fn check(&self, path: &Path) -> R<()> {
        let size = fs::symlink_metadata(path).map_err(bad)?.len();
        if node(path, false)? != self.inode
            || modified(path)? != self.modified
            || self.size.is_some_and(|expected| expected != size)
            || size > 8 * 1024 * 1024
        {
            return Err(Error::Corrupt);
        }
        Ok(())
    }
}
fn modified(path: &Path) -> R<(i64, i64)> {
    let m = path.symlink_metadata().map_err(bad)?;
    Ok((m.mtime(), m.mtime_nsec()))
}
type Node = (u64, u64);
fn node(p: &Path, dir: bool) -> R<Node> {
    let m = p.symlink_metadata().map_err(bad)?;
    if !(if dir {
        m.is_dir()
    } else {
        m.is_file() && m.nlink() == 1
    }) {
        return Err(Error::Corrupt);
    }
    Ok((m.dev(), m.ino()))
}
// Never replace an unregistered destination, even if it appears mid-move.
fn move_new(src: &Path, dst: &Path) -> R<()> {
    rename_with_flags(src, dst, 1)
}
fn exchange(src: &Path, dst: &Path) -> R<()> {
    rename_with_flags(src, dst, 2)
}
fn rename_with_flags(src: &Path, dst: &Path, flags: u32) -> R<()> {
    use std::{
        ffi::{c_char, CString},
        os::unix::ffi::OsStrExt,
    };
    unsafe extern "C" {
        fn renameat2(a: i32, src: *const c_char, b: i32, dst: *const c_char, flags: u32) -> i32;
    }
    let a = CString::new(src.as_os_str().as_bytes()).map_err(bad)?;
    let b = CString::new(dst.as_os_str().as_bytes()).map_err(bad)?;
    // SAFETY: both absolute C paths live through renameat2.
    require(unsafe { renameat2(-100, a.as_ptr(), -100, b.as_ptr(), flags) } == 0)
}
fn safe(g: &str) -> bool {
    !matches!(g, "" | "." | "..")
        && g.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}
/// Immutable local binding identity; never sent over Wire v1.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KbIdentity {
    pub version: String,
    pub source_instance: String,
    pub bindings_digest: String,
    pub dictionary_digest: String,
    pub format: u32,
}
impl KbIdentity {
    pub fn validate(&self) -> R<()> {
        require(
            self.format == 1
                && !self.source_instance.is_empty()
                && [
                    &self.version,
                    &self.bindings_digest,
                    &self.dictionary_digest,
                ]
                .iter()
                .all(|h| {
                    h.len() == 64
                        && h.bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                }),
        )
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindingProjection {
    #[serde(skip)]
    pub recording_rid: Option<String>,
    pub works: Vec<WorkRef>,
    pub credits: Vec<CreditRef>,
    pub slots: Vec<(String, CreditRole, u64)>,
}
impl BindingProjection {
    pub(crate) fn into_binding(self, doc: &Doc) -> R<BindingRow> {
        let projection = self;
        let mut bound = base_doc(doc);
        projection.apply(&mut bound);
        let slots = projection
            .slots
            .into_iter()
            .map(|(pid, role, confidence)| (pid, role, confidence as u16))
            .collect::<Vec<_>>();
        let mut row = BindingRow::from_projection(&bound, &slots)?;
        row.recording_rid = projection.recording_rid;
        Ok(row)
    }

    pub fn validate(&self) -> R<()> {
        require(
            self.works.len() <= 32
                && self.credits.len() <= 32
                && self.slots.len() == self.credits.len()
                && self
                    .works
                    .iter()
                    .all(|w| (850..=1000).contains(&w.confidence) && w.aliases.len() <= 16)
                && self
                    .slots
                    .iter()
                    .zip(&self.credits)
                    .all(|((id, role, score), c)| {
                        !id.is_empty()
                            && *role == c.role
                            && (850..=1000).contains(score)
                            && c.aliases.len() <= 8
                    }),
        )
    }
    pub fn apply(&self, row: &mut Doc) {
        row.works.clone_from(&self.works);
        row.credits.clone_from(&self.credits);
    }
}
pub fn base_doc(row: &Doc) -> Doc {
    let mut base = row.clone();
    base.works.clear();
    base.credits.clear();
    base
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HotBindings {
    pub library: String,
    pub rows: BTreeMap<String, HotBinding>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HotBinding {
    pub base_sha256: String,
    pub projection: BindingProjection,
    pub rid: Option<String>,
}
impl HotBindings {
    pub fn get(&self, row: &Doc) -> Option<&HotBinding> {
        (row.key.kind == Kind::Song && row.library == self.library)
            .then(|| self.rows.get(&row.key.id))
            .flatten()
    }
    pub fn projection(&self, row: &Doc) -> R<Option<BindingProjection>> {
        let Some(binding) = self.get(row) else {
            return Ok(None);
        };
        if binding.base_sha256 != crate::ingest::projection_digest(row)? {
            return Ok(None);
        }
        let mut projection = binding.projection.clone();
        projection.recording_rid.clone_from(&binding.rid);
        Ok(Some(projection))
    }
}
fn hot_at(
    history: &BTreeMap<u64, HotBindings>,
    row: &Doc,
    through: u64,
) -> R<Option<BindingProjection>> {
    let Some(batch) = history
        .range(..=through)
        .rev()
        .find_map(|(_, batch)| batch.get(row).map(|_| batch))
    else {
        return Ok(None);
    };
    batch.projection(row)
}
/// T-22 adapter. Mount must return a reader fixed at the supplied revision.
pub trait KbSnapshot: Send + Sync {
    fn work_snapshot(&self) -> Option<&WorkKbSnapshot> {
        None
    }
    fn identity(&self) -> KbIdentity;
    fn lookup(&self, base: &Doc) -> R<BindingProjection>;
    fn mount(&self, gen: &str, rev: u64, seq: u64, rows: &[Doc]) -> R<Arc<dyn KbReader>>;
    fn open_committed(
        &self,
        _index: &Index,
        _identity: &Identity,
        _changes: Option<KbChanges<'_>>,
    ) -> R<Option<Arc<dyn KbReader>>> {
        Ok(None)
    }
}
pub trait KbReader: Send + Sync {
    fn projection_engine(&self) -> Option<&Engine> {
        None
    }
    fn release(&self, _lease: &str) {}
    fn search(
        &self,
        base: &Engine,
        request: Search,
        cancel: &dyn crate::QueryControl,
    ) -> R<SearchReply>;
    fn rank(&self, base: &Engine, request: Rank, cancel: &dyn crate::QueryControl) -> R<RankReply>;
}

pub struct KbChanges<'a> {
    prior: Option<&'a WorkKbHandle>,
    previous: Identity,
    added: &'a [Doc],
    removed: &'a [String],
    hot: &'a BTreeMap<u64, HotBindings>,
    through: u64,
}

mod dictionary;
pub struct WorkKbSnapshot {
    root: PathBuf,
    identity: KbIdentity,
    lookup: Mutex<BindingLookup>,
    public: PathBuf,
    checksum: String,
    series_hash: String,
    proofs: Box<[[u8; 32]]>,
    dictionary_hash: String,
}

pub struct WorkKbReader(Engine);

impl KbReader for WorkKbReader {
    fn projection_engine(&self) -> Option<&Engine> {
        Some(&self.0)
    }
    fn release(&self, lease: &str) {
        self.0.release(lease);
    }
    fn search(
        &self,
        _: &Engine,
        request: Search,
        cancel: &dyn crate::QueryControl,
    ) -> R<SearchReply> {
        self.0.search_cancel(request, cancel)
    }
    fn rank(&self, _: &Engine, request: Rank, cancel: &dyn crate::QueryControl) -> R<RankReply> {
        self.0.rank_cancel(request, cancel)
    }
}

impl KbIdentity {
    fn tuple(&self, gen: &str, revision: u64, sequence: u64) -> Identity {
        Identity {
            generation: gen.into(),
            revision,
            sequence,
            instance: self.source_instance.clone(),
            kb_version: self.version.clone(),
            dictionary_version: self.dictionary_digest.clone(),
        }
    }
}

impl WorkKbSnapshot {
    pub fn open(root: &Path, config: &WorkKbConfig) -> R<Self> {
        let snapshot =
            PathBuf::from(std::env::var_os("WORK_KB_SNAPSHOT_DIR").ok_or(Error::Invalid)?);
        Self::open_at(root, &snapshot, config)
    }
    /// In-process bundle mount. Never mutate process-wide environment variables.
    pub fn open_at(root: &Path, snapshot: &Path, config: &WorkKbConfig) -> R<Self> {
        let identity = config.identity.clone();
        identity.validate()?;
        use work_kb::compatibility::open_sealed;
        let pointer: serde_json::Value =
            serde_json::from_slice(&fs::read(snapshot.join("CURRENT")).map_err(bad)?)
                .map_err(bad)?;
        let checksum = pointer["sha256"].as_str().ok_or(Error::Invalid)?;
        require(
            checksum.len() == 64
                && checksum.bytes().all(|byte| byte.is_ascii_hexdigit())
                && pointer["kb_version"] == identity.version,
        )?;
        let directory = snapshot.join(checksum);
        node(&directory, true)?;
        let public = directory.join("work_kb.db");
        node(&public, false)?;
        node(&config.bindings, false)?;
        let db = open_sealed(&public).map_err(bad)?;
        db.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; BEGIN")
            .map_err(bad)?;
        for (key, expected) in [
            ("kb_version", &identity.version),
            ("norm_version", &identity.dictionary_digest),
        ] {
            let value: String = db
                .query_row("SELECT value FROM meta WHERE key=?", [key], |row| {
                    row.get(0)
                })
                .map_err(bad)?;
            require(&value == expected)?;
        }
        require(file_hash(&public)? == checksum)?;
        let private = open_sealed(&config.bindings).map_err(bad)?;
        private
            .execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; BEGIN")
            .map_err(bad)?;
        let (dictionary_hash, proofs) = dictionary::verify(&db, &private, &identity)?;
        let series_hash = json_hash(&dictionary::series(&db)?)?;
        let lookup = BindingLookup::from_connections(private, db, identity.clone())?;
        let probe:Doc = serde_json::from_value(serde_json::json!({"key":{"kind":"song","id":"probe"},"library":"probe","instance":"probe","name":"probe","aliases":[],"genres":[],"version":"unknown","edges":[]})).map_err(bad)?;
        lookup.lookup(&probe)?;
        require(file_hash(&config.bindings)? == identity.bindings_digest)?;
        Ok(Self {
            root: root.to_owned(),
            identity,
            lookup: Mutex::new(lookup),
            public,
            checksum: checksum.into(),
            series_hash,
            proofs,
            dictionary_hash,
        })
    }

    fn path(&self, gen: &str) -> R<PathBuf> {
        require(safe(gen))?;
        let dir = self.root.join("generations").join(gen);
        require(dir.canonicalize().map_err(bad)? == dir)?;
        Ok(dir.join("work_kb"))
    }

    fn binding(&self, doc: &Doc) -> R<BindingRow> {
        self.lookup(doc)?.into_binding(doc)
    }
    fn bindings(&self, rows: &[Doc]) -> R<Vec<BindingRow>> {
        rows.iter()
            .filter(|doc| doc.key.kind == Kind::Song)
            .map(|doc| self.binding(doc))
            .collect()
    }
    fn build_candidate(&self, spool: &index::Spool, path: &Path, tuple: &Identity) -> R<()> {
        let (aliases, series) = self.dictionary()?;
        work_kb::build_stream(path, tuple, &aliases, &series, false, |emit| {
            spool.visit(|doc| {
                if doc.key.kind == Kind::Song {
                    emit(&self.binding(&doc)?)?;
                }
                Ok(())
            })
        })
    }

    fn reader(
        &self,
        index: &Index,
        path: &Path,
        tuple: &Identity,
        prior: Option<&WorkKbHandle>,
    ) -> R<Arc<dyn KbReader>> {
        #[derive(Deserialize)]
        struct Metadata {
            dictionary_hash: String,
            series: Vec<SeriesEdge>,
        }
        node(path, true)?;
        let handle = WorkKbHandle::reopen(path, tuple, prior)?;
        let metadata: Metadata =
            serde_json::from_slice(&fs::read(path.join("work-kb.json")).map_err(bad)?)
                .map_err(bad)?;
        require(
            metadata.dictionary_hash == self.dictionary_hash
                && json_hash(&metadata.series)? == self.series_hash,
        )?;
        let engine = Engine::open(
            index,
            tuple.generation.clone(),
            tuple.revision,
            tuple.sequence,
        )?
        .bind_work_kb(handle)?
        .online_work_window();
        Ok(Arc::new(WorkKbReader(engine)))
    }
}

impl WorkKbSnapshot {
    pub fn verify_projection(&self, projection: &BindingProjection) -> R<()> {
        projection.validate()?;
        let verify = |kind: &str, id: &str, primary: &str, aliases: &[String]| {
            std::iter::once(primary)
                .chain(aliases.iter().map(String::as_str))
                .all(|name| {
                    self.proofs
                        .binary_search(&dictionary::proof(kind, &work_kb::normalize(name), id))
                        .is_ok()
                })
        };
        for work in &projection.works {
            require(verify("work", &work.work_id, &work.title, &work.aliases))?;
        }
        for (credit, (pid, _, _)) in projection.credits.iter().zip(&projection.slots) {
            require(verify("person", pid, &credit.name, &credit.aliases))?;
        }
        Ok(())
    }
}
impl KbSnapshot for WorkKbSnapshot {
    fn work_snapshot(&self) -> Option<&WorkKbSnapshot> {
        Some(self)
    }
    fn identity(&self) -> KbIdentity {
        self.identity.clone()
    }
    fn lookup(&self, row: &Doc) -> R<BindingProjection> {
        let projection = self.lookup.lock().map_err(bad)?.lookup(row)?;
        self.verify_projection(&projection)?;
        Ok(projection)
    }
    fn mount(&self, gen: &str, rev: u64, seq: u64, rows: &[Doc]) -> R<Arc<dyn KbReader>> {
        let tuple = self.identity.tuple(gen, rev, seq);
        let path = self.path(gen)?;
        let parent = path.parent().ok_or(Error::Corrupt)?;
        let index = index::open_mmap(&parent.join("tantivy"))?;
        if !path.try_exists().map_err(bad)? {
            let stage = parent.join(nonce()?);
            let (aliases, series) = self.dictionary()?;
            work_kb::build_with_series(&stage, &tuple, &self.bindings(rows)?, &aliases, &series)?;
            move_new(&stage, &path)?;
            File::open(parent)
                .and_then(|dir| dir.sync_all())
                .map_err(bad)?;
        }
        self.reader(&index, &path, &tuple, None)
    }

    fn open_committed(
        &self,
        index: &Index,
        tuple: &Identity,
        changes: Option<KbChanges<'_>>,
    ) -> R<Option<Arc<dyn KbReader>>> {
        let path = self.path(&tuple.generation)?;
        node(&path, true)?;
        let prior = changes.as_ref().and_then(|c| c.prior);
        if let Some(KbChanges {
            previous,
            added,
            removed,
            hot,
            through,
            ..
        }) = changes
        {
            let head = if path.join("head.json").try_exists().map_err(bad)? {
                "head.json"
            } else {
                "work-kb.json"
            };
            node(&path.join(head), false)?;
            let old: KbHead =
                serde_json::from_slice(&fs::read(path.join(head)).map_err(bad)?).map_err(bad)?;
            if old.identity != *tuple {
                require(old.identity == previous)?;
                require(path.join("head.pending").symlink_metadata().is_err())?;
                let (aliases, _) = self.dictionary()?;
                if old.segments.len() == 32 {
                    let parent = path.parent().ok_or(Error::Corrupt)?;
                    let stage = parent.join(nonce()?);
                    let retired = KbDisk::capture(&path)?;
                    work_kb::compact(&path, &stage, &old.identity, &aliases)?;
                    exchange(&stage, &path)?;
                    File::open(parent)
                        .and_then(|dir| dir.sync_all())
                        .map_err(bad)?;
                    retired.remove(&stage)?;
                }
                let puts = added
                    .iter()
                    .filter(|doc| doc.key.kind == Kind::Song)
                    .map(|doc| {
                        let projection = match hot_at(hot, doc, through)? {
                            Some(projection) => projection,
                            None => self.lookup(doc)?,
                        };
                        projection.into_binding(doc)
                    })
                    .collect::<R<Vec<_>>>()?;
                let retained: HashSet<_> = puts
                    .iter()
                    .map(|row| index::pk(&row.key, &row.library))
                    .collect();
                let mut deletes = Vec::new();
                for primary in removed.iter().filter(|key| !retained.contains(*key)) {
                    if let Some(rest) = primary.strip_prefix("4:song") {
                        let (length, body) = rest.split_once(':').ok_or(Error::Corrupt)?;
                        let (id, suffix) = body
                            .split_at_checked(length.parse().map_err(bad)?)
                            .ok_or(Error::Corrupt)?;
                        let (_, library) = suffix.split_once(':').ok_or(Error::Corrupt)?;
                        let key = Key {
                            kind: Kind::Song,
                            id: id.into(),
                        };
                        require(index::pk(&key, library) == *primary)?;
                        deletes.push((key, library.into()));
                    }
                }
                work_kb::append_checked(
                    &path,
                    &old.identity,
                    tuple,
                    &puts,
                    &deletes,
                    &aliases,
                    prior,
                )?;
            }
        }
        self.reader(index, &path, tuple, prior).map(Some)
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Part {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    companion: Option<Companion>,
    modified: (i64, i64),
    stage: String,
    inode: Node,
    sha: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base_sha: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    refs: Vec<Vec<String>>,
}
#[derive(Clone, Serialize, Deserialize)]
struct Generation {
    stage: String,
    begin: Begin,
    inode: Node,
    parts: Vec<Part>,
    state: State,
    intent: Option<Publish>,
    retired: bool,
    disk: Option<Disk>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kb: Option<KbIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kb_disk: Option<KbDisk>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kb_stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    detached_from: Option<u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    dictionary: BTreeMap<String, BindingProjection>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    wire_deltas: BTreeMap<u64, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    delta_refs: BTreeMap<u64, Vec<Vec<Vec<String>>>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    hot: BTreeMap<u64, HotBindings>,
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Disk {
    stage: String,
    inode: Node,
    meta: String,
    files: BTreeMap<String, Node>,
}
impl Disk {
    fn capture(path: &Path, stage: String) -> R<Self> {
        let mut files = BTreeMap::new();
        for entry in fs::read_dir(path).map_err(bad)? {
            let e = entry.map_err(bad)?;
            files.insert(
                e.file_name().into_string().map_err(bad)?,
                node(&e.path(), false)?,
            );
        }
        Ok(Self {
            stage,
            inode: node(path, true)?,
            meta: hash(&fs::read(path.join("meta.json")).map_err(bad)?),
            files,
        })
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Pending {
    delta: Delta,
    remove: Vec<String>,
    add: Vec<Doc>,
    context: Vec<Doc>,
    count: u64,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum DeltaMode {
    Live,
    Recover,
    RecoverForReadback,
}
impl Generation {
    fn digest(&self) -> String {
        digest(&self.parts.iter().map(|p| p.sha).collect::<Vec<_>>())
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Fence {
    key: Key,
    instance: String,
    seq: u64,
}
#[derive(Clone, Serialize, Deserialize)]
struct Manifest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    publication: Option<String>,
    owner: String,
    schema: String,
    root: Node,
    dirs: Node,
    owner_inode: Node,
    active: Option<String>,
    previous: Option<String>,
    rev: u64,
    seq: u64,
    gens: BTreeMap<String, Generation>,
    log: Vec<Logged>,
    pending: Option<Pending>,
    fence: String,
    checksum: String,
}
#[derive(Deserialize)]
struct KbHead {
    identity: Identity,
    #[serde(default)]
    segments: Vec<(String, Identity)>,
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
struct KbDisk {
    inode: Node,
    files: BTreeMap<String, Node>,
    segments: BTreeMap<String, KbDisk>,
}
impl KbDisk {
    fn leaf(path: &Path) -> R<Self> {
        #[derive(Deserialize)]
        struct Leaf {
            files: BTreeMap<String, String>,
        }
        let inode = node(path, true)?;
        let manifest = path.join("work-kb.json");
        let mut files = BTreeMap::from([("work-kb.json".to_owned(), node(&manifest, false)?)]);
        let leaf: Leaf = serde_json::from_slice(&fs::read(manifest).map_err(bad)?).map_err(bad)?;
        for name in leaf.files.into_keys() {
            require(safe(&name))?;
            files.insert(name.clone(), node(&path.join(name), false)?);
        }
        Ok(Self {
            inode,
            files,
            segments: BTreeMap::new(),
        })
    }
    fn capture(path: &Path) -> R<Self> {
        let mut disk = Self::leaf(path)?;
        let head = path.join("head.json");
        if head.try_exists().map_err(bad)? {
            disk.files.insert("head.json".into(), node(&head, false)?);
            let header: KbHead =
                serde_json::from_slice(&fs::read(head).map_err(bad)?).map_err(bad)?;
            for (name, id) in header.segments {
                require(name == format!("delta-{}-{}", id.revision, id.sequence))?;
                disk.segments
                    .insert(name.clone(), Self::leaf(&path.join(name))?);
            }
        }
        Ok(disk)
    }
    fn remove(self, path: &Path) -> R<()> {
        require(node(path, true)? == self.inode)?;
        for (name, segment) in self.segments {
            require(safe(&name))?;
            segment.remove(&path.join(name))?;
        }
        for (name, inode) in self.files {
            require(safe(&name))?;
            let moved = path.join(nonce()?);
            move_new(&path.join(name), &moved)?;
            require(node(&moved, false)? == inode)?;
            fs::remove_file(moved).map_err(bad)?;
        }
        fs::remove_dir(path).map_err(bad)
    }
}
struct Lease {
    seq: u64,
    searched: bool,
    ranked: bool,
    start: Instant,
    ttl: Duration,
    rev: u64,
    engine: Arc<Engine>,
    enhanced: bool,
    kb: Option<Arc<dyn KbReader>>,
}
struct Claimed {
    engine: Arc<Engine>,
    kb: Option<Arc<dyn KbReader>>,
}
impl Lease {
    fn release(&self, id: &str) {
        self.engine.release(id);
        if let Some(reader) = &self.kb {
            reader.release(id);
        }
    }
}
struct Inner {
    next_publication: Option<String>,
    m: Manifest,
    dead: bool,
    stamp: String,
    deleted: Vec<Fence>,

    index: Option<Index>,
    engine: Option<Arc<Engine>>,
    leases: HashMap<String, Lease>,
    pins: Vec<(String, Weak<Engine>)>,
    kb: Option<Arc<dyn KbReader>>,
}
impl Inner {
    fn active_identity(&self) -> Option<Identity> {
        let gen = self.m.active.as_ref()?;
        let kb = self.m.gens.get(gen)?.kb.as_ref()?;
        Some(kb.tuple(gen, self.m.rev, self.m.seq))
    }
}

// Keep just one wakeup pending. The worker pins the current reader, never
// a queue of retired readers, and does all index I/O outside the mutex.
fn warm_current(inner: &Weak<Mutex<Inner>>) -> Option<()> {
    let (reader, identity, _pin) = {
        let catalog = inner.upgrade()?;
        let s = catalog.lock().ok()?;
        if s.dead {
            return None;
        }
        (s.kb.clone()?, s.active_identity()?, s.engine.clone()?)
    };
    let engine = reader.projection_engine()?;
    let install = engine.prepare_projections(&identity)?;
    let catalog = inner.upgrade()?;
    let s = catalog.lock().ok()?;
    if !s.dead
        && s.kb
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, &reader))
        && s.active_identity().as_ref() == Some(&identity)
    {
        install();
    }
    drop(s);
    #[cfg(test)]
    crate::recall::soft_budget::after_install(engine, &identity);
    Some(())
}

pub struct Catalog {
    root: PathBuf,
    _lock: File,
    inner: Arc<Mutex<Inner>>,
    warm: std::sync::OnceLock<std::sync::mpsc::SyncSender<()>>,
    fail: AtomicUsize,
    building: Mutex<()>,
    hook: Mutex<Option<Arc<dyn KbSnapshot>>>,
    snapshots: Mutex<Vec<Arc<dyn KbSnapshot>>>,
}
impl Catalog {
    pub fn hot_binding(&self, generation: &str, row: &Doc) -> R<Option<BindingProjection>> {
        let state = self.lock()?;
        let target = state.m.gens.get(generation).ok_or(Error::Conflict)?;
        hot_at(&target.hot, row, state.m.seq)
    }
    pub fn delta_with_bindings(&self, r: Delta, hot: Option<HotBindings>) -> R<DeltaReply> {
        require(
            !r.events.is_empty()
                && r.events
                    .iter()
                    .enumerate()
                    .all(|(i, e)| r.from.checked_add(i as u64) == Some(e.seq)),
        )?;
        Message::Delta(r.clone()).encode()?;
        let mut s = self.lock()?;
        let reply = DeltaReply {
            v: 1,
            rid: r.rid.clone(),
            applied: r.events.len() as u64,
            visible: r.events.last().ok_or(Error::Invalid)?.seq,
        };
        if let Some(d) = s.m.log.iter().find(|d| d.from == r.from) {
            let t = s.m.gens.get(&r.gen).ok_or(Error::Conflict)?;
            require(
                d.gen == r.gen
                    && t.hot.get(&r.from) == hot.as_ref()
                    && d.rev == r.rev
                    && if t.kb.is_some() {
                        t.wire_deltas.get(&r.from)
                            == Some(&hash(&serde_json::to_vec(&r.events).map_err(bad)?))
                    } else {
                        d.events == r.events
                    },
            )?;
            return Ok(reply);
        }
        require(s.m.active.as_ref() == Some(&r.gen) && s.m.rev == r.rev && s.m.seq + 1 == r.from)?;
        // A retired cache can own tens of thousands of allocations. Keep
        // its last reference alive until after releasing the query mutex.
        let retired = s.kb.clone();
        #[cfg(test)]
        crate::recall::soft_budget::delta_locked();
        let result = self.apply(&mut s, r, hot);
        drop(s);
        drop(retired);
        result?;
        Ok(reply)
    }
    fn install_reader(&self, s: &mut Inner, reader: Option<Arc<dyn KbReader>>) {
        s.kb = reader;
        if s.kb.is_none() {
            return;
        }
        let wake = self.warm.get_or_init(|| {
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            let inner = Arc::downgrade(&self.inner);
            // Failure to start the optional worker leaves checked store reads enabled.
            let _ = std::thread::Builder::new()
                .name("kb-projections".into())
                .spawn(move || {
                    while rx.recv().is_ok() {
                        warm_current(&inner);
                    }
                });
            tx
        });
        let _ = wake.try_send(());
    }
    pub fn open(root: &Path, owner: &str, schema: &str) -> R<Self> {
        Self::open_with_kb(root, owner, schema, None)
    }
    pub fn open_with_kb(
        root: &Path,
        owner: &str,
        schema: &str,
        hook: Option<Arc<dyn KbSnapshot>>,
    ) -> R<Self> {
        Self::open_inner(root, owner, schema, hook, false)
    }
    // The Catalog stays private until readback validates the active parts.
    // Never defer verification across replay of a pending mutation.
    pub fn open_verified(
        root: &Path,
        owner: &str,
        schema: &str,
        hook: Option<Arc<dyn KbSnapshot>>,
    ) -> R<(Self, Option<Readback>)> {
        let (catalog, proof) = Self::open_for_recovery(root, owner, schema, hook, None)?;
        if let Some(proof) = &proof {
            catalog.admit_reader(proof)?;
        }
        Ok((catalog, proof))
    }
    /// Keep the catalog private until admit_reader. A pending publication
    /// may explicitly select no KB, distinct from retaining the current one.
    pub fn open_for_recovery(
        root: &Path,
        owner: &str,
        schema: &str,
        hook: Option<Arc<dyn KbSnapshot>>,
        pending: Option<Option<Arc<dyn KbSnapshot>>>,
    ) -> R<(Self, Option<Readback>)> {
        let catalog = Self::open_inner(root, owner, schema, hook, true)?;
        if let Some(next) = pending {
            catalog.select_snapshot(next)?;
        }
        let proof = catalog.readback()?;
        Ok((catalog, proof))
    }
    fn open_inner(
        root: &Path,
        owner: &str,
        schema: &str,
        hook: Option<Arc<dyn KbSnapshot>>,
        readback: bool,
    ) -> R<Self> {
        if let Some(h) = &hook {
            h.identity().validate()?;
        }
        for h in [owner, schema] {
            if h.len() != 64 || !h.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(Error::Denied);
            }
        }
        let id = node(root, true)?;
        if root.canonicalize().map_err(bad)? != root {
            return Err(Error::Denied);
        }
        let lock = File::open(root).map_err(bad)?;
        lock.try_lock().map_err(|_| Error::Busy)?;
        let dirs = root.join("generations");
        let binding = root.join("owner");
        let fresh = fs::read_dir(root).map_err(bad)?.next().is_none();
        let (m, stamp) = if fresh {
            fs::create_dir(&dirs).map_err(bad)?;
            let mut f = File::create_new(&binding).map_err(bad)?;
            f.write_all(owner.as_bytes()).map_err(bad)?;
            f.sync_all().map_err(bad)?;
            (
                Manifest {
                    publication: None,
                    owner: owner.into(),
                    schema: schema.into(),
                    root: id,
                    dirs: node(&dirs, true)?,
                    owner_inode: node(&binding, false)?,
                    active: None,
                    previous: None,
                    rev: 0,
                    seq: 0,
                    gens: BTreeMap::new(),
                    log: vec![],
                    pending: None,
                    fence: nonce()?,
                    checksum: hash(b"[]"),
                },
                String::new(),
            )
        } else {
            let p = root.join("active.json");
            node(&p, false)?;
            let reader = std::io::BufReader::new(File::open(&p).map_err(bad)?);
            let (sum, state): (String, Manifest) = serde_json::from_reader(reader).map_err(bad)?;
            if sum != json_hash(&state)? || state.owner != owner || state.schema != schema {
                return Err(Error::Corrupt);
            }
            (state, file_hash(&p)?)
        };
        let c = Self {
            root: root.into(),
            _lock: lock,
            fail: AtomicUsize::new(0),
            building: Mutex::new(()),
            snapshots: Mutex::new(hook.iter().cloned().collect()),
            hook: Mutex::new(hook),
            warm: Default::default(),
            inner: Arc::new(Mutex::new(Inner {
                next_publication: None,
                m,
                stamp,
                dead: false,
                deleted: vec![],

                index: None,
                engine: None,
                leases: HashMap::new(),
                pins: vec![],
                kb: None,
            })),
        };
        {
            let mut s = c.inner.lock().map_err(bad)?;
            if fresh {
                c.write(&c.root.join(&s.m.fence), b"[]")?;
                let m = s.m.clone();
                c.commit(&mut s, m)?
            }
            s.deleted = serde_json::from_slice(&c.validate(&s)?).map_err(bad)?;
            c.verify_companions(&s.m, readback && s.m.pending.is_none())?;
            if let Some(g) = &s.m.active {
                let tx = s.m.gens.get(g).ok_or(Error::Corrupt)?;
                if tx.state != State::Published || tx.retired {
                    return Err(Error::Corrupt);
                }
                let path = c.disk(tx)?;
                c.verify_parts(tx)?;
                if s.m.pending.is_some() {
                    let mode = if readback {
                        DeltaMode::RecoverForReadback
                    } else {
                        DeltaMode::Recover
                    };
                    c.finish_delta(&mut s, mode)?
                } else {
                    verify_meta(tx, &path)?;
                    if !readback {
                        s.index = Some(index::open_mmap(&path)?);
                        c.reload(&mut s)?
                    }
                }
            }
        }
        Ok(c)
    }
    fn validate(&self, s: &Inner) -> R<Vec<u8>> {
        let m = &s.m;
        let owner = self.root.join("owner");
        let active = self.root.join("active.json");
        let fence = self.root.join(&m.fence);
        if s.dead
            || node(&self.root, true)? != m.root
            || node(&self.root.join("generations"), true)? != m.dirs
            || node(&owner, false)? != m.owner_inode
            || fs::read_to_string(owner).map_err(bad)? != m.owner
            || !safe(&m.fence)
        {
            return Err(Error::Unready);
        }
        node(&active, false)?;
        node(&fence, false)?;
        let data = fs::read(fence).map_err(bad)?;
        if hash(&data) != m.checksum || file_hash(&active)? != s.stamp {
            return Err(Error::Corrupt);
        }
        Ok(data)
    }
    fn lock(&self) -> R<MutexGuard<'_, Inner>> {
        #[cfg(test)]
        let start = Instant::now();
        let mut s = self.inner.lock().map_err(bad)?;
        #[cfg(test)]
        crate::recall::soft_budget::lock_wait(start.elapsed());
        self.validate(&s)?;
        if let Some(g) = &s.m.active {
            let t = s.m.gens.get(g).ok_or(Error::Corrupt)?;
            verify_meta(t, &self.disk(t)?)?;
        }
        let active_rev = s.m.rev;
        s.leases.retain(|k, l| {
            if l.start.elapsed() >= l.ttl || (l.ttl > Duration::from_secs(2) && l.rev != active_rev)
            {
                l.release(k);
                false
            } else {
                true
            }
        });
        Ok(s)
    }
    #[doc(hidden)]
    pub fn fail_after_sync(&self, n: usize) {
        self.fail.store(n, Ordering::SeqCst)
    }
    fn sync(&self, f: &File) -> R<()> {
        f.sync_all().map_err(bad)?;
        if self
            .fail
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |x| x.checked_sub(1))
            == Ok(1)
        {
            return Err(Error::Unready);
        }
        Ok(())
    }
    fn write(&self, path: &Path, data: &[u8]) -> R<Node> {
        let parent = path.parent().ok_or(Error::Denied)?;
        let tmp = parent.join(format!(".tmp-{}", nonce()?));
        let mut file = File::create_new(&tmp).map_err(bad)?;
        let inode = node(&tmp, false)?;
        let result = (|| {
            file.write_all(data).map_err(bad)?;
            self.sync(&file)?;
            boundary(Boundary::FileSynced);
            move_new(&tmp, path)
        })();
        if result.is_err() && node(&tmp, false) == Ok(inode) {
            let _ = fs::remove_file(tmp);
        }
        result?;
        self.sync(&File::open(parent).map_err(bad)?)?;
        Ok(inode)
    }
    fn commit(&self, s: &mut Inner, m: Manifest) -> R<()> {
        let switching = m.rev != s.m.rev;
        let path = self.root.join(format!(".tmp-{}", nonce()?));
        let file = File::create_new(&path).map_err(bad)?;
        if switching {
            boundary(Boundary::Temp);
        }
        let result = (|| {
            let mut writer = std::io::BufWriter::new(file);
            serde_json::to_writer(&mut writer, &(json_hash(&m)?, &m)).map_err(bad)?;
            writer.flush().map_err(bad)?;
            if switching {
                boundary(Boundary::Flush);
            }
            self.sync(writer.get_ref())?;
            if switching {
                boundary(Boundary::Sync);
            }
            let stamp = file_hash(&path)?;
            fs::rename(&path, self.root.join("active.json")).map_err(bad)?;
            if switching {
                boundary(Boundary::Rename);
            }
            s.dead = true;
            self.sync(&File::open(&self.root).map_err(bad)?)?;
            s.stamp = stamp;
            s.m = m;
            s.dead = false;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(path);
        }
        result
    }
    // A checkpoint names an already synced inode. If the crash was between
    // checkpoint and final rename, finish only the registered move.
    fn finish_move(
        &self,
        parent: &Path,
        stage: &str,
        name: &str,
        inode: Node,
        dir: bool,
    ) -> R<PathBuf> {
        if !safe(stage) || !safe(name) {
            return Err(Error::Corrupt);
        }
        let dst = parent.join(name);
        if dst.symlink_metadata().is_err() {
            let src = parent.join(stage);
            require(node(&src, dir)? == inode)?;
            move_new(&src, &dst)?;
            self.sync(&File::open(parent).map_err(bad)?)?;
        }
        if node(&dst, dir)? != inode {
            return Err(Error::Corrupt);
        }
        Ok(dst)
    }
    fn dir(&self, t: &Generation) -> R<PathBuf> {
        let g = &t.begin.gen;
        if !safe(g) {
            return Err(Error::Denied);
        }
        self.finish_move(&self.root.join("generations"), &t.stage, g, t.inode, true)
    }
    fn disk(&self, t: &Generation) -> R<PathBuf> {
        let disk = t.disk.as_ref().ok_or(Error::Corrupt)?;
        self.finish_move(&self.dir(t)?, &disk.stage, "tantivy", disk.inode, true)
    }
    fn kb_path(&self, t: &Generation) -> R<PathBuf> {
        let disk = t.kb_disk.as_ref().ok_or(Error::Corrupt)?;
        self.finish_move(
            &self.dir(t)?,
            t.kb_stage.as_deref().unwrap_or("work_kb"),
            "work_kb",
            disk.inode,
            true,
        )
    }
    fn verify_parts(&self, t: &Generation) -> R<()> {
        let dir = self.dir(t)?;
        for (i, p) in t.parts.iter().enumerate() {
            let path = dir.join(format!("{i}.json"));
            p.check(&path)?;
            if let Some(side) = &p.companion {
                side.path(&dir)?;
            }
        }
        Ok(())
    }
    pub fn current(&self) -> R<(String, u64)> {
        let s = self.lock()?;
        Ok((s.m.active.clone().ok_or(Error::Unready)?, s.m.seq))
    }
    fn visit_parts(&self, t: &Generation, mut visit: impl FnMut(Vec<Doc>) -> R<()>) -> R<()> {
        let dir = self.dir(t)?;
        let verify = t.kb.is_some()
            && self
                .snapshots
                .lock()
                .map_err(bad)?
                .iter()
                .any(|hook| Some(hook.identity()) == t.kb);
        for (number, part) in t.parts.iter().enumerate() {
            let path = self.finish_move(
                &dir,
                &part.stage,
                &format!("{number}.json"),
                part.inode,
                false,
            )?;
            part.check(&path)?;
            let mut bytes = vec![];
            File::open(&path)
                .map_err(bad)?
                .take(8 * 1024 * 1024 + 1)
                .read_to_end(&mut bytes)
                .map_err(bad)?;
            Size::Write.check(bytes.len())?;
            require(Sha256::digest(&bytes)[..] == part.base_sha.unwrap_or(part.sha))?;
            let mut rows: Vec<Doc> = serde_json::from_slice(&bytes).map_err(bad)?;
            drop(bytes);
            require((1..=2048).contains(&rows.len()) && part.base_sha.is_some() == t.kb.is_some())?;
            if part.base_sha.is_some() {
                let projections: Vec<BindingProjection> = if let Some(side) = &part.companion {
                    let path = side.path(&dir)?;
                    let data = fs::read(path).map_err(bad)?;
                    require(hash(&data) == side.sha)?;
                    serde_json::from_slice(&data).map_err(bad)?
                } else {
                    part.refs
                        .iter()
                        .map(|refs| Self::restore_projection(t, refs))
                        .collect::<R<_>>()?
                };
                require(rows.len() == projections.len())?;
                for (row, projection) in rows.iter_mut().zip(projections) {
                    projection.validate()?;
                    if verify {
                        require(self.projection(t, row, false)? == projection)?;
                    }
                    projection.apply(row);
                }
                require(batch_hash(&rows)? == part.sha)?;
            }
            visit(rows)?;
        }
        Ok(())
    }
    fn spool(&self, t: &Generation, log: &[Logged], deleted: &[Fence]) -> R<index::Spool> {
        let spool = index::Spool::new()?;
        let insert = |row: &Doc| {
            if t.kb.is_some() {
                spool.insert(&base_doc(row))
            } else {
                spool.insert(row)
            }
        };
        self.visit_parts(t, |rows| rows.iter().try_for_each(insert))?;
        for event in log
            .iter()
            .flat_map(|delta| &delta.events)
            .filter(|event| event.seq > t.begin.base_seq)
        {
            spool.remove(&event.key, "")?;
            event.doc.iter().flatten().try_for_each(insert)?;
        }
        for fence in deleted {
            spool.remove(&fence.key, &fence.instance)?;
        }
        Ok(spool)
    }
    // A whole-key delete would also erase the surviving library. Compare both
    // effective generations at the same log position, before switching active.
    fn replacement_fences(
        &self,
        m: &Manifest,
        next: &index::Spool,
        deleted: &mut Vec<Fence>,
    ) -> R<()> {
        let Some(parent) = &m.active else {
            return Ok(());
        };
        let prior = m.gens.get(parent).ok_or(Error::Corrupt)?;
        let db = scratch()?;
        db.execute_batch(
            "CREATE TABLE bindings(kind TEXT,id TEXT,lib TEXT,old TEXT,live TEXT,
             PRIMARY KEY(kind,id,lib)) WITHOUT ROWID",
        )
        .map_err(bad)?;
        let mut insert = db
            .prepare("INSERT INTO bindings(kind,id,lib,old) VALUES(?,?,?,?)")
            .map_err(bad)?;
        self.spool(prior, &m.log, deleted)?.visit(|row| {
            insert
                .execute([
                    index::kind(row.key.kind),
                    &row.key.id,
                    &row.library,
                    &row.instance,
                ])
                .map_err(bad)?;
            Ok(())
        })?;
        let mut update = db
            .prepare(
                "INSERT INTO bindings(kind,id,lib,live) VALUES(?,?,?,?)
                      ON CONFLICT(kind,id,lib) DO UPDATE SET live=excluded.live",
            )
            .map_err(bad)?;
        next.visit(|row| {
            update
                .execute([
                    index::kind(row.key.kind),
                    &row.key.id,
                    &row.library,
                    &row.instance,
                ])
                .map_err(bad)?;
            Ok(())
        })?;
        // A new instance in the same library proves replacement directly.
        // A missing library still needs an unchanged sibling as evidence.
        let mut query = db
            .prepare(
                "SELECT kind,id,old,
                    a.live IS NOT NULL OR EXISTS(
                        SELECT 1 FROM bindings b WHERE b.kind=a.kind AND b.id=a.id
                        AND b.old=b.live),
                    EXISTS(SELECT 1 FROM bindings b WHERE b.kind=a.kind AND b.id=a.id
                           AND (b.live=a.old OR (b.lib<>a.lib AND b.old=a.old)))
                 FROM bindings a WHERE old IS NOT NULL AND old IS NOT live
                   AND EXISTS(SELECT 1 FROM bindings b WHERE b.kind=a.kind AND b.id=a.id
                              AND b.live IS NOT NULL)",
            )
            .map_err(bad)?;
        let mut rows = query.query([]).map_err(bad)?;
        while let Some(row) = rows.next().map_err(bad)? {
            let confirmed: bool = row.get(3).map_err(bad)?;
            let ambiguous: bool = row.get(4).map_err(bad)?;
            require(confirmed && !ambiguous)?;
            let kind = match row.get_ref(0).map_err(bad)?.as_str().map_err(bad)? {
                "song" => Kind::Song,
                "album" => Kind::Album,
                "artist" => Kind::Artist,
                _ => return Err(Error::Corrupt),
            };
            deleted.push(Fence {
                key: Key {
                    kind,
                    id: row.get(1).map_err(bad)?,
                },
                instance: row.get(2).map_err(bad)?,
                seq: m.seq,
            });
        }
        Ok(())
    }

    fn write_fences(&self, m: &mut Manifest, deleted: &[Fence]) -> R<()> {
        let bytes = serde_json::to_vec(deleted).map_err(bad)?;
        m.fence = nonce()?;
        m.checksum = hash(&bytes);
        self.write(&self.root.join(&m.fence), &bytes)?;
        Ok(())
    }

    fn reload(&self, s: &mut Inner) -> R<()> {
        let g = s.m.active.clone().ok_or(Error::Unready)?;
        let idx = s.index.as_ref().ok_or(Error::Unready)?;
        let e = Arc::new(Engine::open(idx, g.clone(), s.m.rev, s.m.seq)?);
        s.pins.retain(|(_, w)| w.strong_count() > 0);
        s.pins.push((g.clone(), Arc::downgrade(&e)));
        let reader = self.mount(&s.m, &g, idx, None)?;
        s.engine = Some(e);
        self.install_reader(s, reader);
        Ok(())
    }
    fn claim(&self, id: &str, enhanced: bool, rank: bool) -> R<Claimed> {
        let mut s = self.lock()?;
        let seq = s.m.seq;
        // A socket lease may finish against its pinned generation at the same seq.
        // In-process sessions also fence physical revisions in validate_reader.
        let lease = s.leases.get_mut(id).ok_or(Error::Stale)?;
        require(lease.enhanced == enhanced)?;
        if lease.seq != seq || (rank && !lease.searched) {
            return Err(Error::Stale);
        }
        let used = if rank {
            &mut lease.ranked
        } else {
            &mut lease.searched
        };
        if std::mem::replace(used, true) {
            return Err(Error::Conflict);
        }
        Ok(Claimed {
            engine: lease.engine.clone(),
            kb: lease.kb.clone(),
        })
    }
    pub fn snapshot(&self, lease: &str) -> R<Arc<Engine>> {
        let s = self.lock()?;
        let l = s.leases.get(lease).ok_or(Error::Stale)?;
        if l.seq != s.m.seq {
            return Err(Error::Stale);
        }
        Ok(l.engine.clone())
    }
    /// Visits live records under the catalog lock. The callback must not re-enter the catalog.
    pub fn visit_documents(
        &self,
        visit: impl FnMut(Doc) -> Result<(), index::DocumentError>,
    ) -> Result<(), index::DocumentError> {
        let state = self.lock().map_err(|_| index::DocumentError::Reader)?;
        index::visit_documents(
            state.index.as_ref().ok_or(index::DocumentError::Reader)?,
            visit,
        )
    }
    pub fn documents(&self) -> R<Vec<Doc>> {
        index::documents(self.lock()?.index.as_ref().ok_or(Error::Unready)?)
    }
    pub fn tombstone_path(&self) -> R<PathBuf> {
        Ok(self.root.join(&self.lock()?.m.fence))
    }
    fn projection(&self, t: &Generation, row: &Doc, verify: bool) -> R<BindingProjection> {
        let hook = self
            .snapshots
            .lock()
            .map_err(bad)?
            .iter()
            .find(|h| t.kb.as_ref() == Some(&h.identity()))
            .cloned()
            .ok_or(Error::Unready)?;
        // The snapshot pins the source. Doc.instance belongs to the entity.
        require(t.kb.as_ref() == Some(&hook.identity()))?;
        let mut p = hook.lookup(&base_doc(row))?;
        // v1 companion receipts bind display and credit projections only.
        p.recording_rid = None;
        p.validate()?;
        if verify {
            require(row.works == p.works && row.credits == p.credits)?;
        }
        Ok(p)
    }
    fn save_projection(t: &mut Generation, p: BindingProjection) -> R<Vec<String>> {
        let mut refs = Vec::new();
        let entries =
            p.works
                .into_iter()
                .map(|work| BindingProjection {
                    works: vec![work],
                    ..BindingProjection::default()
                })
                .chain(p.credits.into_iter().zip(p.slots).map(|(credit, slot)| {
                    BindingProjection {
                        credits: vec![credit],
                        slots: vec![slot],
                        ..BindingProjection::default()
                    }
                }));
        for entry in entries {
            let id = hash(&serde_json::to_vec(&entry).map_err(bad)?);
            t.dictionary.entry(id.clone()).or_insert(entry);
            refs.push(id);
        }
        Ok(refs)
    }
    fn restore_projection(t: &Generation, refs: &[String]) -> R<BindingProjection> {
        let mut p = BindingProjection::default();
        for id in refs {
            let entry = t.dictionary.get(id).ok_or(Error::Corrupt)?;
            p.works.extend(entry.works.clone());
            p.credits.extend(entry.credits.clone());
            p.slots.extend(entry.slots.clone());
        }
        p.validate()?;
        Ok(p)
    }
    fn verify_companions(&self, m: &Manifest, defer_active: bool) -> R<()> {
        for t in m.gens.values() {
            if let Some(identity) = &t.kb {
                identity.validate()?;
                for (id, p) in &t.dictionary {
                    p.validate()?;
                    require(*id == hash(&serde_json::to_vec(p).map_err(bad)?))?;
                }
                let verify_binding = self
                    .snapshots
                    .lock()
                    .map_err(bad)?
                    .iter()
                    .any(|h| h.identity() == *identity);
                if verify_binding && !(defer_active && m.active.as_ref() == Some(&t.begin.gen)) {
                    self.visit_parts(t, |_| Ok(()))?;
                }
                for d in m
                    .log
                    .iter()
                    .map(|entry| &**entry)
                    .chain(m.pending.iter().map(|p| &p.delta))
                    .filter(|d| d.gen == t.begin.gen)
                {
                    let mut events = d.events.clone();
                    let verify_binding =
                        verify_binding && t.detached_from.is_none_or(|seq| d.from < seq);
                    let refs = t.delta_refs.get(&d.from).ok_or(Error::Corrupt)?;
                    require(refs.len() == events.len())?;
                    for (event, slots) in events.iter_mut().zip(refs) {
                        require(event.doc.as_ref().map_or(0, Vec::len) == slots.len())?;
                        for (row, refs) in event.doc.iter_mut().flatten().zip(slots) {
                            let p = Self::restore_projection(t, refs)?;
                            if verify_binding {
                                let mut expected = match hot_at(&t.hot, row, d.from)? {
                                    Some(projection) => projection,
                                    None => self.projection(t, row, false)?,
                                };
                                expected.recording_rid = None;
                                require(expected == p)?;
                            }
                            p.apply(row);
                        }
                    }
                    require(
                        t.wire_deltas.get(&d.from)
                            == Some(&hash(&serde_json::to_vec(&events).map_err(bad)?)),
                    )?;
                }
            }
        }
        Ok(())
    }
    fn mount(
        &self,
        m: &Manifest,
        gen: &str,
        idx: &Index,
        changes: Option<KbChanges<'_>>,
    ) -> R<Option<Arc<dyn KbReader>>> {
        let t = m.gens.get(gen).ok_or(Error::Corrupt)?;
        if t.kb.is_none() || t.detached_from.is_some() {
            return Ok(None);
        }
        let Some(hook) = self
            .snapshots
            .lock()
            .map_err(bad)?
            .iter()
            .find(|h| t.kb.as_ref() == Some(&h.identity()))
            .cloned()
        else {
            return Ok(None);
        };
        require(t.kb.as_ref() == Some(&hook.identity()))?;
        if t.state == State::Published {
            let tuple = hook.identity().tuple(gen, m.rev, m.seq);
            if changes.is_none() {
                if let Some(disk) = &t.kb_disk {
                    require(&KbDisk::capture(&self.dir(t)?.join("work_kb"))? == disk)?;
                }
            }
            if let Some(reader) = hook.open_committed(idx, &tuple, changes)? {
                return Ok(Some(reader));
            }
        }
        let mut rows = index::documents(idx)?;
        for row in &mut rows {
            self.projection(t, row, false)?.apply(row);
        }
        hook.mount(gen, m.rev, m.seq, &rows).map(Some)
    }
    pub fn kb_version(&self) -> R<Option<String>> {
        let s = self.lock()?;
        Ok(if s.kb.is_some() {
            s.m.active
                .as_ref()
                .and_then(|g| s.m.gens[g].kb.as_ref().map(|i| i.version.clone()))
        } else {
            None
        })
    }
    pub fn disable_kb(&self) -> R<()> {
        let mut s = self.lock()?;
        s.kb = None;
        *self.hook.lock().map_err(bad)? = None;
        self.snapshots.lock().map_err(bad)?.clear();
        Ok(())
    }
    /// Select bindings for future begins; the active generation keeps its own snapshot.
    pub fn stage_kb(&self, hook: Arc<dyn KbSnapshot>) -> R<()> {
        hook.identity().validate()?;
        let _s = self.lock()?;
        let mut snapshots = self.snapshots.lock().map_err(bad)?;
        require(!snapshots.iter().any(|h| h.identity() == hook.identity()))?;
        snapshots.push(hook.clone());
        *self.hook.lock().map_err(bad)? = Some(hook);
        Ok(())
    }
    /// Release expired fixed readers even when no requests arrive after a hot close.
    pub fn reap_kb_leases(&self) -> R<()> {
        drop(self.lock()?);
        Ok(())
    }
    /// Check the pinned reader against the active generation without reopening the index.
    pub fn validate_reader(
        &self,
        acquired: &AcquireReply,
        owner: &str,
        kb: Option<(&str, &str, &str)>,
    ) -> R<()> {
        let s = self.lock()?;
        let l = s.leases.get(&acquired.lease).ok_or(Error::Stale)?;
        if s.m.owner != owner
            || s.m.active.as_ref() != Some(&acquired.gen)
            || l.rev != s.m.rev
            || l.seq != s.m.seq
            || l.rev != acquired.rev
            || l.seq != acquired.seq
            || l.enhanced != kb.is_some()
        {
            return Err(Error::Stale);
        }
        if let Some(expected) = kb {
            let identity =
                s.m.gens
                    .get(&acquired.gen)
                    .and_then(|g| g.kb.as_ref())
                    .ok_or(Error::Stale)?;
            if s.kb.is_none()
                || expected
                    != (
                        identity.source_instance.as_str(),
                        identity.version.as_str(),
                        identity.bindings_digest.as_str(),
                    )
            {
                return Err(Error::Stale);
            }
        }
        Ok(())
    }
    /// Diagnostic counts for leases, base contexts and enhanced contexts.
    pub fn reader_counts(&self) -> R<(usize, usize, usize)> {
        let s = self.lock()?;
        let base = s
            .engine
            .as_ref()
            .map(|e| e.active_contexts())
            .transpose()?
            .unwrap_or_default();
        let enhanced =
            s.kb.as_ref()
                .and_then(|kb| kb.projection_engine())
                .map(Engine::active_contexts)
                .transpose()?
                .unwrap_or_default();
        Ok((s.leases.len(), base, enhanced))
    }
    pub fn acquire_endpoint(&self, r: Acquire, enhanced: bool) -> R<AcquireReply> {
        self.acquire_online(r, enhanced, Duration::from_secs(2))
    }
    /// Only in-process requests can pin a longer reader. A revision change
    /// invalidates extended pins immediately, even before the request returns.
    pub fn acquire_online(&self, r: Acquire, enhanced: bool, ttl: Duration) -> R<AcquireReply> {
        let ttl = ttl.min(Duration::from_secs(5));
        let mut s = self.lock()?;
        if s.m.active.as_ref() != Some(&r.gen) {
            return Err(Error::Stale);
        }
        if s.leases.len() >= 256 {
            return Err(Error::Busy);
        }
        let kb = if enhanced {
            Some(s.kb.clone().ok_or(Error::Unready)?)
        } else {
            None
        };
        let lease = nonce()?;
        let rev = s.m.rev;
        let engine = s.engine.clone().ok_or(Error::Unready)?;
        let seq = s.m.seq;
        s.leases.insert(
            lease.clone(),
            Lease {
                seq,
                start: Instant::now(),
                ttl,
                searched: false,
                ranked: false,
                rev,
                engine,
                enhanced,
                kb,
            },
        );
        Ok(AcquireReply {
            v: 1,
            rid: r.rid,
            lease,
            rev,
            gen: r.gen,
            seq: s.m.seq,
            ttl_ms: ttl.as_millis() as u64,
        })
    }
    pub fn search_endpoint(
        &self,
        r: Search,
        enhanced: bool,
        cancel: &dyn crate::QueryControl,
    ) -> R<SearchReply> {
        let Claimed { engine: e, kb } = self.claim(&r.lease, enhanced, false)?;
        if let Some(kb) = kb {
            kb.search(&e, r, cancel)
        } else {
            e.search_cancel(r, cancel)
        }
    }
    pub fn rank_endpoint(
        &self,
        r: Rank,
        enhanced: bool,
        cancel: &dyn crate::QueryControl,
    ) -> R<RankReply> {
        let Claimed { engine: e, kb } = self.claim(&r.lease, enhanced, true)?;
        if let Some(kb) = kb {
            kb.rank(&e, r, cancel)
        } else {
            e.rank_cancel(r, cancel)
        }
    }
    pub fn check_endpoint(&self, r: Check, enhanced: bool) -> R<CheckReply> {
        self.check_locked(r, Some(enhanced))
    }
    fn check_locked(&self, r: Check, enhanced: Option<bool>) -> R<CheckReply> {
        // Validate the catalog once and bind both endpoint identity and the
        // entity check to the same published revision under this lock.
        let s = self.lock()?;
        let l = s.leases.get(&r.lease).ok_or(Error::Stale)?;
        require(enhanced.is_none_or(|mode| l.enhanced == mode))?;
        let valid = l.rev == r.rev
            && l.rev == s.m.rev
            && s.engine
                .as_ref()
                .ok_or(Error::Unready)?
                .contains(r.rev, &r.refs)?;
        Ok(CheckReply {
            v: 1,
            rid: r.rid,
            valid,
            epoch: s.m.rev,
        })
    }
    pub fn release_endpoint(&self, r: Release, enhanced: bool) -> R<ReleaseReply> {
        // Releasing memory must also work after a failed manifest validation.
        let mut s = self.inner.lock().map_err(bad)?;
        if let Some(l) = s.leases.get(&r.lease) {
            require(l.enhanced == enhanced)?;
        }
        Ok(Self::release_locked(&mut s, r))
    }
    fn release_locked(s: &mut Inner, r: Release) -> ReleaseReply {
        let l = s.leases.remove(&r.lease);
        if let Some(l) = &l {
            l.release(&r.lease)
        }
        ReleaseReply {
            v: 1,
            rid: r.rid,
            released: l.is_some(),
        }
    }
    pub fn seal_due(count: usize, elapsed: Duration) -> bool {
        count >= 512 || (count > 0 && elapsed >= Duration::from_millis(250))
    }
    /// Drain a bounded coordinator queue into one CAS. Wire Delta already
    /// carries a sealed batch, so that entry point does not wait a second time.
    pub fn receive_delta(
        &self,
        gen: String,
        rev: u64,
        queue: &std::sync::mpsc::Receiver<Event>,
    ) -> R<DeltaReply> {
        let first = queue.recv().map_err(|_| Error::Unready)?;
        let start = Instant::now();
        let from = first.seq;
        let mut events = vec![first];
        while !Self::seal_due(events.len(), start.elapsed()) {
            match queue.recv_timeout(Duration::from_millis(250).saturating_sub(start.elapsed())) {
                Ok(e) => events.push(e),
                Err(_) => break,
            }
        }
        self.delta(Delta {
            v: 1,
            rid: nonce()?[..32].into(),
            budget_ms: 5000,
            gen,
            rev,
            from,
            events,
        })
    }
    fn apply(&self, s: &mut Inner, d: Delta, hot: Option<HotBindings>) -> R<()> {
        let mut m = s.m.clone();
        let mut d = d;
        let t = m.gens.get_mut(&d.gen).ok_or(Error::Corrupt)?;
        require(hot.is_none() || t.kb.is_some())?;
        if t.kb.is_some() {
            let digest = hash(&serde_json::to_vec(&d.events).map_err(bad)?);
            let enabled = t.detached_from.is_none()
                && self
                    .snapshots
                    .lock()
                    .map_err(bad)?
                    .iter()
                    .any(|hook| Some(&hook.identity()) == t.kb.as_ref());
            if !enabled {
                require(hot.is_none())?;
                t.detached_from.get_or_insert(d.from);
            }
            if let Some(hot) = hot {
                let mut matched = 0;
                for row in d.events.iter().flat_map(|event| event.doc.iter().flatten()) {
                    if let Some(binding) = hot.get(row) {
                        require(binding.base_sha256 == crate::ingest::projection_digest(row)?)?;
                        matched += 1;
                    }
                }
                require(matched > 0 && matched == hot.rows.len())?;
                t.hot.insert(d.from, hot);
            }
            let mut refs = vec![];
            for event in &mut d.events {
                let mut slots = vec![];
                for row in event.doc.iter_mut().flatten() {
                    let p = if enabled {
                        match hot_at(&t.hot, row, d.from)? {
                            Some(mut projection) => {
                                require(
                                    row.works == projection.works
                                        && row.credits == projection.credits,
                                )?;
                                projection.recording_rid = None;
                                projection
                            }
                            None => self.projection(t, row, true)?,
                        }
                    } else {
                        require(row.works.is_empty() && row.credits.is_empty())?;
                        BindingProjection::default()
                    };
                    slots.push(Self::save_projection(t, p)?);
                    *row = base_doc(row);
                }
                refs.push(slots);
            }
            t.wire_deltas.insert(d.from, digest);
            t.delta_refs.insert(d.from, refs);
        }
        let mut deleted = s.deleted.clone();
        let targets: HashSet<_> = d
            .events
            .iter()
            .filter(|e| e.op == Op::Delete)
            .map(|e| (e.key.kind, e.key.id.as_str()))
            .collect();
        let mut history = HashMap::<(Kind, String), HashSet<String>>::new();
        if !targets.is_empty() {
            let mut observe = |row: &Doc| {
                if targets.contains(&(row.key.kind, &*row.key.id)) {
                    history
                        .entry((row.key.kind, row.key.id.clone()))
                        .or_default()
                        .insert(row.instance.clone());
                }
            };
            for t in m.gens.values().filter(|t| t.state != State::Aborted) {
                self.visit_parts(t, |batch| {
                    batch.iter().for_each(&mut observe);
                    Ok(())
                })?;
            }
            for row in m
                .log
                .iter()
                .flat_map(|d| &d.events)
                .flat_map(|e| e.doc.iter().flatten())
            {
                observe(row)
            }
        }

        for e in &d.events {
            let k = (e.key.kind, e.key.id.clone());
            if let Some(rows) = &e.doc {
                require(
                    rows.iter()
                        .all(|r| !blocked(&deleted, r) && r.instance == rows[0].instance),
                )?;
                history
                    .entry(k.clone())
                    .or_default()
                    .insert(rows[0].instance.clone());
            } else {
                let instances = history.entry(k.clone()).or_default();
                // With no known incarnation we cannot prove a later ID is new.
                if instances.is_empty() {
                    instances.insert(String::new());
                }
                for instance in instances.iter() {
                    deleted.push(Fence {
                        key: e.key.clone(),
                        instance: instance.clone(),
                        seq: e.seq,
                    });
                }
            }

            m.seq = e.seq;
        }
        let pending = prepare(s.index.as_ref().ok_or(Error::Unready)?, d)?;
        m.seq = s.m.seq;
        if deleted.len() != s.deleted.len() {
            boundary(Boundary::FenceStart);
            self.write_fences(&mut m, &deleted)?;
            boundary(Boundary::FenceEnd);
        }
        m.publication = s.next_publication.take();
        m.pending = Some(pending);
        boundary(Boundary::Pending);
        self.commit(s, m)?;
        s.deleted = deleted;
        boundary(Boundary::Durable);
        self.finish_delta(s, DeltaMode::Live)
    }
    // The durable intent includes the complete join closure. Recovery needs
    // neither a batch scan nor a second application after a committed opstamp.
    fn finish_delta(&self, s: &mut Inner, mode: DeltaMode) -> R<()> {
        s.dead = true;
        let mut m = s.m.clone();
        let mut p = m.pending.take().ok_or(Error::Corrupt)?;
        let t = m.gens.get_mut(&p.delta.gen).ok_or(Error::Corrupt)?;
        let path = self.disk(t)?;
        // A replay writer may have mapped files by name during update. Never
        // use its mapping cache to open a recovered reader, including the KB.
        let writer = match mode {
            DeltaMode::Live => s.index.as_ref().ok_or(Error::Corrupt)?.clone(),
            _ => index::open_mmap(&path)?,
        };
        let tag = hash(&serde_json::to_vec(&p.delta).map_err(bad)?);
        if writer.load_metas().map_err(bad)?.payload.as_deref() != Some(&tag) {
            verify_meta(t, &path)?;
            let rows = if t.kb.is_some() {
                p.add.clone()
            } else {
                std::mem::take(&mut p.add)
            };
            boundary(Boundary::Update);
            index::update(&writer, rows, &p.context, &p.remove, Some(&tag))?;
            boundary(Boundary::Updated);
        }
        index::sync_index(&path)?;
        let disk = Disk::capture(&path, nonce()?)?;
        let files = match mode {
            DeltaMode::Live => None,
            _ => {
                // Tantivy writes new segment names, never replaces an existing
                // segment in place. Don't bless a swapped inode on recapture.
                let prior = t.disk.as_ref().ok_or(Error::Corrupt)?;
                require(disk.inode == prior.inode)?;
                for (name, node) in &disk.files {
                    if name != "meta.json" && !name.starts_with('.') {
                        require(prior.files.get(name).is_none_or(|old| old == node))?;
                    }
                }
                Some(disk.verified_files(&path, Some(&tag))?)
            }
        };
        let idx = match &files {
            Some(files) => files.open(&path)?,
            None => writer.clone(),
        };
        if idx.reader().map_err(bad)?.searcher().num_docs() != p.count {
            return Err(Error::Corrupt);
        }
        t.disk = Some(disk);
        let gen = p.delta.gen.clone();
        let t = m.gens.get(&gen).ok_or(Error::Corrupt)?;
        let changes = t.kb.as_ref().map(|identity| KbChanges {
            prior: s
                .kb
                .as_ref()
                .and_then(|r| r.projection_engine())
                .map(Engine::handle),
            previous: identity.tuple(&gen, m.rev, m.seq),
            added: &p.add,
            removed: &p.remove,
            hot: &t.hot,
            through: p.delta.from,
        });
        m.seq = p.delta.events.last().ok_or(Error::Corrupt)?.seq;
        m.log.push(Logged(Arc::new(p.delta)));
        m.rev += 1;
        // Persist KB changes before the manifest switch. In runtime recovery
        // both online readers are built only from the later Shadow proof.
        let reader = self.mount(&m, &gen, &idx, changes)?;
        let generation = m.gens.get_mut(&gen).ok_or(Error::Corrupt)?;
        if reader.is_some() && generation.kb_disk.is_some() {
            generation.kb_disk = Some(KbDisk::capture(&self.dir(generation)?.join("work_kb"))?);
        }
        if mode == DeltaMode::RecoverForReadback {
            files.as_ref().ok_or(Error::Corrupt)?.check(&path)?;
            return self.commit(s, m);
        }
        let engine = Arc::new(Engine::open(&idx, gen.clone(), m.rev, m.seq)?);
        if let Some(files) = files {
            files.check(&path)?;
        }
        self.commit(s, m)?;
        s.index = Some(writer);
        s.pins.retain(|(_, pin)| pin.strong_count() > 0);
        s.pins.push((gen, Arc::downgrade(&engine)));
        s.engine = Some(engine);
        self.install_reader(s, reader);
        Ok(())
    }
    pub fn rollback(&self, old: &str, new: &str, rev: u64) -> R<PublishReply> {
        let (parent, seq, schema, owner, generation, log, deleted) = {
            let s = self.lock()?;
            require(s.m.rev == rev && s.m.previous.as_deref() == Some(old))?;
            (
                s.m.active.clone(),
                s.m.seq,
                s.m.schema.clone(),
                s.m.owner.clone(),
                s.m.gens[old].clone(),
                s.m.log.clone(),
                s.deleted.clone(),
            )
        };
        let spool = self.spool(&generation, &log, &deleted)?;
        let rid = nonce()?[..32].to_owned();
        self.begin(Begin {
            v: 1,
            rid: rid.clone(),
            budget_ms: 5000,
            gen: new.into(),
            parent: parent.clone(),
            base_seq: seq,
            schema,
            owner,
        })?;
        let mut hashes = vec![];
        let mut counts = vec![0; 3];
        let mut flush = |rows: Vec<Doc>| -> R<()> {
            let sha = batch_hash(&rows)?;
            self.batch(Batch {
                v: 1,
                rid: rid.clone(),
                budget_ms: 5000,
                tx: new.into(),
                part: hashes.len() as u64,
                sha256: hex(&sha),
                rows,
            })?;
            hashes.push(sha);
            Ok(())
        };
        let mut rows = Vec::new();
        let mut bytes = 0;
        spool.visit(|mut row| {
            if generation.kb.is_some() {
                self.projection(&generation, &row, false)?.apply(&mut row);
            }
            counts[row.key.kind as usize] += 1;
            let size = serde_json::to_vec(&row).map_err(bad)?.len() + 1;
            if !rows.is_empty() && (rows.len() == 512 || bytes + size > 7 * 1024 * 1024) {
                flush(std::mem::take(&mut rows))?;
                bytes = 0;
            }
            rows.push(row);
            bytes += size;
            Ok(())
        })?;
        if !rows.is_empty() {
            flush(rows)?;
        }
        drop(spool);
        self.publish(Publish {
            v: 1,
            rid,
            budget_ms: 5000,
            tx: new.into(),
            parent,
            through: seq,
            counts,
            digest: digest(&hashes),
        })
    }
    pub fn gc(&self) -> R<()> {
        let _building = self.building.try_lock().map_err(|_| Error::Busy)?;
        let mut s = self.lock()?;
        let mut m = s.m.clone();
        let mut removed = vec![];
        for (g, t) in &s.m.gens {
            if (!t.retired && t.state != State::Aborted)
                || Some(g) == m.previous.as_ref()
                || s.pins.iter().any(|(id, w)| id == g && w.strong_count() > 0)
            {
                continue;
            }
            self.visit_parts(t, |_| Ok(()))?;
            removed.push(t.clone());
            m.gens.remove(g);
        }
        if !removed.is_empty() {
            self.commit(&mut s, m)?
        }
        // A retired SQLite connection would keep the unlinked database allocated.
        // Keep hooks for all remaining generations (including pinned readers).
        let selected = self
            .hook
            .lock()
            .map_err(bad)?
            .as_ref()
            .map(|h| h.identity());
        self.snapshots.lock().map_err(bad)?.retain(|hook| {
            let identity = hook.identity();
            selected.as_ref() == Some(&identity)
                || s.m.gens.values().any(|g| g.kb.as_ref() == Some(&identity))
        });
        for t in removed {
            use std::os::unix::fs::DirBuilderExt;
            let quarantine = self.root.join(nonce()?);
            fs::DirBuilder::new()
                .mode(0o700)
                .create(&quarantine)
                .map_err(bad)?;
            let dir = quarantine.join("retired");
            move_new(&self.dir(&t)?, &dir)?;
            require(node(&dir, true)? == t.inode)?;
            for (i, p) in t.parts.iter().enumerate() {
                if let Some(side) = &p.companion {
                    let moved = quarantine.join(nonce()?);
                    move_new(&side.path(&dir)?, &moved)?;
                    require(node(&moved, false)? == side.inode)?;
                    fs::remove_file(moved).map_err(bad)?;
                }
                let path = dir.join(format!("{i}.json"));
                if node(&path, false)? == p.inode {
                    let moved = quarantine.join(nonce()?);
                    move_new(&path, &moved)?;
                    require(node(&moved, false)? == p.inode)?;
                    fs::remove_file(moved).map_err(bad)?
                }
            }
            if let Some(disk) = &t.kb_disk {
                let path = self.finish_move(
                    &dir,
                    t.kb_stage.as_deref().unwrap_or("work_kb"),
                    "work_kb",
                    disk.inode,
                    true,
                )?;
                disk.clone().remove(&path)?;
            }
            if let Some(disk) = t.disk {
                let path = self.finish_move(&dir, &disk.stage, "tantivy", disk.inode, true)?;
                require(node(&path, true)? == disk.inode)?;
                for (name, id) in disk.files {
                    let path = path.join(name);
                    if path.exists() {
                        let moved = quarantine.join(nonce()?);
                        move_new(&path, &moved)?;
                        require(node(&moved, false)? == id)?;
                        fs::remove_file(moved).map_err(bad)?;
                    }
                }
                fs::remove_dir(path).map_err(bad)?;
            }
            if node(&dir, true)? == t.inode {
                fs::remove_dir(dir).map_err(bad)?;
                fs::remove_dir(quarantine).map_err(bad)?
            }
        }
        Ok(())
    }
}
fn blocked(f: &[Fence], d: &Doc) -> bool {
    f.iter()
        .any(|x| x.key == d.key && (x.instance.is_empty() || x.instance == d.instance))
}
fn unique(docs: &[Doc]) -> R<()> {
    let mut keys = HashSet::new();
    require(
        docs.iter()
            .all(|d| keys.insert(index::pk(&d.key, &d.library))),
    )
}
// Bind the active manifest to the exact Tantivy commit.
fn verify_meta(t: &Generation, path: &Path) -> R<()> {
    let disk = t.disk.as_ref().ok_or(Error::Corrupt)?;
    let meta = path.join("meta.json");
    if Some(&node(&meta, false)?) != disk.files.get("meta.json")
        || hash(&fs::read(meta).map_err(bad)?) != disk.meta
    {
        return Err(Error::Corrupt);
    }
    Ok(())
}
fn prepare(idx: &Index, delta: Delta) -> R<Pending> {
    let p = index::projection(idx, &delta)?;
    unique(&p.rows)?;
    Ok(Pending {
        delta,
        add: p.rows,
        remove: p.remove,
        context: p.context,
        count: p.count,
    })
}
impl Store for Catalog {
    fn begin(&self, r: Begin) -> R<BeginReply> {
        Message::Begin(r.clone()).encode()?;
        let mut s = self.lock()?;
        let mut m = s.m.clone();
        if !safe(&r.gen) || r.owner != m.owner || r.schema != m.schema {
            return Err(Error::Denied);
        }
        let reply = BeginReply {
            v: 1,
            rid: r.rid.clone(),
            tx: r.gen.clone(),
        };
        if let Some(t) = m.gens.get(&r.gen) {
            require(
                t.begin.parent == r.parent
                    && t.begin.base_seq == r.base_seq
                    && t.state != State::Aborted,
            )?;
            self.dir(t)?;
            return Ok(reply);
        }
        require(m.active == r.parent && m.seq == r.base_seq)?;
        let parent = self.root.join("generations");
        require(parent.join(&r.gen).symlink_metadata().is_err())?;
        let stage = nonce()?;
        let dir = parent.join(&stage);
        fs::create_dir(&dir).map_err(|_| Error::Conflict)?;
        let inode = node(&dir, true)?;
        require(inode.0 == m.root.0)?;
        self.sync(&File::open(parent).map_err(bad)?)?;
        m.gens.insert(
            r.gen.clone(),
            Generation {
                stage,
                begin: r,
                inode,
                parts: vec![],
                state: State::Building,
                intent: None,
                retired: false,
                disk: None,
                kb_disk: None,
                kb_stage: None,
                detached_from: None,
                kb: self
                    .hook
                    .lock()
                    .map_err(bad)?
                    .as_ref()
                    .map(|h| h.identity()),
                dictionary: BTreeMap::new(),
                wire_deltas: BTreeMap::new(),
                delta_refs: BTreeMap::new(),
                hot: BTreeMap::new(),
            },
        );
        self.commit(&mut s, m)?;
        boundary(Boundary::BeginSaved);
        self.dir(&s.m.gens[&reply.tx])?;
        Ok(reply)
    }
    fn batch(&self, r: Batch) -> R<BatchReply> {
        let mut s = self.lock()?;
        let mut m = s.m.clone();
        let t = m.gens.get_mut(&r.tx).ok_or(Error::Conflict)?;
        let sha = batch_hash(&r.rows)?;
        require(hex(&sha) == r.sha256)?;
        Message::Batch(r.clone()).encode()?;
        let mut r = r;
        let mut refs = vec![];
        if t.kb.is_some() {
            for row in &mut r.rows {
                let p = self.projection(t, row, true)?;
                refs.push(p);
                *row = base_doc(row);
            }
        }
        let dir = self.dir(t)?;
        if let Some(part) = t.parts.get(r.part as usize) {
            require(part.sha == sha && t.state != State::Aborted)?;
            let path = self.finish_move(
                &dir,
                &part.stage,
                &format!("{}.json", r.part),
                part.inode,
                false,
            )?;
            part.check(&path)?;
            require(file_hash(&path)? == hex(&part.base_sha.unwrap_or(sha)))?;
            if let Some(side) = &part.companion {
                require(file_hash(&side.path(&dir)?)? == side.sha)?;
            }
        } else {
            require(t.state == State::Building && r.part == t.parts.len() as u64)?;
            let stage = nonce()?;
            let name = format!("{}.json", r.part);
            require(dir.join(&name).symlink_metadata().is_err())?;
            let bytes = canonical(&r.rows)?;
            let inode = self.write(&dir.join(&stage), &bytes)?;
            boundary(Boundary::PartSaved);
            let companion = if t.kb.is_some() {
                let name = nonce()?;
                let path = dir.join(&name);
                let data = serde_json::to_vec(&refs).map_err(bad)?;
                Some(Companion {
                    name,
                    inode: self.write(&path, &data)?,
                    modified: modified(&path)?,
                    len: data.len() as u64,
                    sha: hash(&data),
                })
            } else {
                None
            };
            t.parts.push(Part {
                size: Some(bytes.len() as u64),
                companion,
                modified: modified(&dir.join(&stage))?,
                stage: stage.clone(),
                inode,
                sha,
                base_sha: t.kb.as_ref().map(|_| batch_hash(&r.rows)).transpose()?,
                refs: vec![],
            });
            self.commit(&mut s, m)?;
            boundary(Boundary::PartRegistered);
            self.finish_move(&dir, &stage, &name, inode, false)?;
            boundary(Boundary::PartMoved);
        }
        Ok(BatchReply {
            v: 1,
            rid: r.rid,
            next_part: r.part + 1,
        })
    }
    fn publish(&self, r: Publish) -> R<PublishReply> {
        Message::Publish(r.clone()).encode()?;
        let _building = self.building.try_lock().map_err(|_| Error::Busy)?;
        let s = self.lock()?;
        let mut m = s.m.clone();
        let t = m.gens.get(&r.tx).ok_or(Error::Conflict)?;
        let reply = PublishReply {
            v: 1,
            rid: r.rid.clone(),
            gen: r.tx.clone(),
            visible: r.through,
        };
        require(t.begin.parent == r.parent && t.digest() == r.digest && t.state != State::Aborted)?;
        if let Some(p) = &t.intent {
            require(p.counts == r.counts && p.through == r.through)?;
            if t.state == State::Published {
                return Ok(reply);
            }
        }
        require(m.active == r.parent && m.seq == r.through)?;
        let dir = self.dir(t)?;
        let hook =
            t.kb.as_ref()
                .map(|identity| {
                    self.snapshots
                        .lock()
                        .map_err(bad)?
                        .iter()
                        .find(|entry| entry.identity() == *identity)
                        .cloned()
                        .ok_or(Error::Unready)
                })
                .transpose()?;
        let snapshot = hook.as_ref().and_then(|entry| entry.work_snapshot());
        let tuple = snapshot.map(|kb| kb.identity.tuple(&r.tx, m.rev + 1, m.seq));
        let mut deleted = s.deleted.clone();
        let stamp = s.stamp.clone();
        drop(s);
        let spool = self.spool(t, &m.log, &deleted)?;
        spool.validate(&r.counts)?;
        self.replacement_fences(&m, &spool, &mut deleted)?;
        let mut staged = None;
        let path = if t.disk.is_some() {
            self.disk(t)?
        } else {
            let stage = Stage::new(&dir)?;
            boundary(Boundary::Build);
            spool.build(&stage.path)?;
            boundary(Boundary::Built);
            let path = stage.path.clone();
            staged = Some(stage);
            path
        };
        let mut side = None;
        let kb_path = if let (Some(kb), Some(identity)) = (snapshot, &tuple) {
            if t.kb_disk.is_some() {
                Some(self.kb_path(t)?)
            } else {
                let stage = Stage::new(&dir)?;
                kb.build_candidate(&spool, &stage.path, identity)?;
                let path = stage.path.clone();
                side = Some(stage);
                Some(path)
            }
        } else {
            None
        };
        drop(spool);
        let disk = Disk::capture(
            &path,
            match &staged {
                Some(stage) => stage.name()?,
                None => t.disk.as_ref().ok_or(Error::Corrupt)?.stage.clone(),
            },
        )?;
        let files = index::VerifiedFiles::pin(&path, disk.inode, &disk.files)?;
        let candidate = files.open(&path)?;
        files.check_crc(&candidate, &candidate.load_metas().map_err(bad)?)?;
        require(
            candidate.reader().map_err(bad)?.searcher().num_docs() == r.counts.iter().sum::<u64>(),
        )?;
        drop(candidate);
        files.check(&path)?;
        files.cool();
        let online = files.open(&path)?;
        let kb_reader = if let (Some(kb), Some(identity), Some(path)) = (snapshot, &tuple, &kb_path)
        {
            Some(kb.reader(&online, path, identity, None)?)
        } else {
            None
        };
        let kb_disk = kb_path.as_deref().map(KbDisk::capture).transpose()?;
        if let Some(previous) = &t.disk {
            require(previous == &disk)?;
        }
        if t.kb_disk.is_some() {
            require(t.kb_disk == kb_disk)?;
        }
        self.sync(&File::open(&dir).map_err(bad)?)?;
        let mut s = self.lock()?;
        let check_hook = || -> R<()> {
            if let Some(hook) = &hook {
                require(
                    self.snapshots
                        .lock()
                        .map_err(bad)?
                        .iter()
                        .any(|entry| Arc::ptr_eq(entry, hook)),
                )?;
            }
            Ok(())
        };
        check_hook()?;
        require(s.stamp == stamp && s.m.active == r.parent && s.m.seq == r.through)?;
        let t = m.gens.get_mut(&r.tx).ok_or(Error::Conflict)?;
        self.verify_parts(t)?;
        t.disk = Some(disk);
        t.kb_disk = kb_disk;
        if let Some(stage) = &side {
            t.kb_stage = Some(stage.name()?);
        }
        t.state = State::Verified;
        t.intent = Some(r.clone());
        boundary(Boundary::Verify);
        let checkpoint = self.commit(&mut s, m.clone());
        for stage in staged.iter_mut().chain(side.iter_mut()) {
            stage.registered = checkpoint.is_ok() || s.dead;
        }
        checkpoint?;
        boundary(Boundary::Verified);
        let stamp = s.stamp.clone();
        let t = &m.gens[&r.tx];
        let path = self.disk(t)?;
        if t.kb_disk.is_some() {
            self.kb_path(t)?;
        }
        drop(s);
        let idx = index::open_mmap(&path)?;
        m.rev += 1;

        let engine = Arc::new(Engine::open(&online, r.tx.clone(), m.rev, m.seq)?);
        let kb_reader = if snapshot.is_some() {
            kb_reader
        } else {
            self.mount(&m, &r.tx, &online, None)?
        };
        let mut s = self.lock()?;
        check_hook()?;
        require(s.stamp == stamp && s.m.active == r.parent && s.m.seq == r.through)?;
        self.verify_parts(t)?;
        let disk = t.disk.as_ref().ok_or(Error::Corrupt)?;
        files.check(&path)?;
        require(Disk::capture(&path, disk.stage.clone())? == *disk)?;
        if let Some(expected) = &t.kb_disk {
            require(KbDisk::capture(&self.kb_path(t)?)? == *expected)?;
        }
        if let Some(g) = &m.active {
            m.gens.get_mut(g).ok_or(Error::Corrupt)?.retired = true
        }
        m.publication = s.next_publication.take();
        m.previous = m.active.replace(r.tx.clone());
        m.gens.get_mut(&r.tx).ok_or(Error::Corrupt)?.state = State::Published;
        if deleted.len() != s.deleted.len() {
            self.write_fences(&mut m, &deleted)?;
        }
        self.commit(&mut s, m)?;
        s.deleted = deleted;
        s.index = Some(idx);
        s.pins.retain(|(_, w)| w.strong_count() > 0);
        s.pins.push((r.tx, Arc::downgrade(&engine)));
        s.engine = Some(engine);
        self.install_reader(&mut s, kb_reader);
        Ok(reply)
    }
    fn delta(&self, r: Delta) -> R<DeltaReply> {
        self.delta_with_bindings(r, None)
    }
    fn acquire(&self, r: Acquire) -> R<AcquireReply> {
        self.acquire_endpoint(r, false)
    }
    fn check(&self, r: Check) -> R<CheckReply> {
        self.check_locked(r, None)
    }
    fn release(&self, r: Release) -> R<ReleaseReply> {
        let mut s = self.lock()?;
        Ok(Self::release_locked(&mut s, r))
    }
    fn status(&self, r: Status) -> R<StatusReply> {
        let s = self.lock()?;
        let t = s.m.gens.get(&r.tx).ok_or(Error::Conflict)?;
        let dir = self.dir(t)?;
        for (number, part) in t.parts.iter().enumerate() {
            let path = self.finish_move(
                &dir,
                &part.stage,
                &format!("{number}.json"),
                part.inode,
                false,
            )?;
            part.check(&path)?;
            require(file_hash(&path)? == hex(&part.base_sha.unwrap_or(part.sha)))?;
            if let Some(side) = &part.companion {
                require(file_hash(&side.path(&dir)?)? == side.sha)?;
            }
        }
        Ok(StatusReply {
            v: 1,
            rid: r.rid,
            next_part: t.parts.len() as u64,
            digest: t.digest(),
            state: t.state,
        })
    }
    fn abort(&self, r: Abort) -> R<AbortReply> {
        let mut s = self.lock()?;
        let mut m = s.m.clone();
        let t = m.gens.get_mut(&r.tx).ok_or(Error::Conflict)?;
        require(t.state != State::Published)?;
        t.state = State::Aborted;
        self.commit(&mut s, m)?;
        Ok(AbortReply {
            v: 1,
            rid: r.rid,
            aborted: true,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Retrieval;
    use serde_json::json;

    #[test]
    fn replacement_segment_is_searchable_before_restart() {
        let mut row:Doc=serde_json::from_value(json!({"key":{"kind":"song","id":"song1"},"library":"lib","instance":"i","name":"yesterday","aliases":[],"genres":[],"version":"unknown","edges":[]})).unwrap();
        let idx = Index::create_in_ram(index::schema());
        index::build(&idx, vec![row.clone()]).unwrap();

        row.name = "tomorrow".into();
        let d = Delta {
            v: 1,
            rid: "0".repeat(32),
            budget_ms: 5000,
            gen: "g".into(),
            rev: 1,
            from: 1,
            events: vec![Event {
                seq: 1,
                key: row.key.clone(),
                op: Op::Put,
                doc: Some(vec![row.clone()]),
            }],
        };
        let p = prepare(&idx, d).unwrap();
        index::update(&idx, p.add, &p.context, &p.remove, None).unwrap();
        let engine = Engine::open(&idx, "g".into(), 2, 1).unwrap();
        let q=serde_json::from_value(json!({"v":1,"rid":"0".repeat(32),"gen":"g","lease":"l","budget_ms":100,"libraries":["lib"],"kinds":["song"],"q":"tomorrow","min_seq":1,"filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":10})).unwrap();
        let result = engine.search(q).unwrap();
        assert_eq!(result.rev, 2);
        assert_eq!(result.hits[0].key.id, "song1");
    }
}

mod publication;
pub use publication::*;

#[cfg(all(test, target_os = "linux"))]
mod cold;
