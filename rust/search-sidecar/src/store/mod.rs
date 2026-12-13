//! Single writer. active.json is the commit record. Immutable parts and the
//! source fence are durable before a pointer to either becomes reachable.
use crate::{index, recall::Engine, wire::*, Store};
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
    use std::{
        ffi::{c_char, CString},
        os::unix::ffi::OsStrExt,
    };
    unsafe extern "C" {
        fn renameat2(a: i32, src: *const c_char, b: i32, dst: *const c_char, flags: u32) -> i32;
    }
    let a = CString::new(src.as_os_str().as_bytes()).map_err(bad)?;
    let b = CString::new(dst.as_os_str().as_bytes()).map_err(bad)?;
    // SAFETY: both absolute C paths live through renameat2(AT_FDCWD, RENAME_NOREPLACE).
    require(unsafe { renameat2(-100, a.as_ptr(), -100, b.as_ptr(), 1) } == 0)
}
fn safe(g: &str) -> bool {
    !matches!(g, "" | "." | "..")
        && g.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}
#[derive(Clone, Serialize, Deserialize)]
struct Part {
    modified: (i64, i64),
    stage: String,
    inode: Node,
    sha: [u8; 32],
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
}
#[derive(Clone, Serialize, Deserialize)]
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
    log: Vec<Delta>,
    pending: Option<Pending>,
    fence: String,
    checksum: String,
}
struct Lease {
    searched: bool,
    ranked: bool,
    start: Instant,
    rev: u64,
    engine: Arc<Engine>,
}
struct Inner {
    m: Manifest,
    dead: bool,
    stamp: String,
    deleted: Vec<Fence>,

    index: Option<Index>,
    engine: Option<Arc<Engine>>,
    leases: HashMap<String, Lease>,
    pins: Vec<(String, Weak<Engine>)>,
}
pub struct Catalog {
    root: PathBuf,
    _lock: File,
    inner: Mutex<Inner>,
    fail: AtomicUsize,
    building: Mutex<()>,
}
impl Catalog {
    pub fn open(root: &Path, owner: &str, schema: &str) -> R<Self> {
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
            let bytes = fs::read(p).map_err(bad)?;
            let (sum, state): (String, Manifest) = serde_json::from_slice(&bytes).map_err(bad)?;
            if sum != hash(&serde_json::to_vec(&state).map_err(bad)?)
                || state.owner != owner
                || state.schema != schema
            {
                return Err(Error::Corrupt);
            }
            (state, hash(&bytes))
        };
        let c = Self {
            root: root.into(),
            _lock: lock,
            fail: AtomicUsize::new(0),
            building: Mutex::new(()),
            inner: Mutex::new(Inner {
                m,
                stamp,
                dead: false,
                deleted: vec![],

                index: None,
                engine: None,
                leases: HashMap::new(),
                pins: vec![],
            }),
        };
        {
            let mut s = c.inner.lock().map_err(bad)?;
            if fresh {
                c.write(&c.root.join(&s.m.fence), b"[]")?;
                let m = s.m.clone();
                c.commit(&mut s, m)?
            }
            s.deleted = serde_json::from_slice(&c.validate(&s)?).map_err(bad)?;
            if let Some(g) = &s.m.active {
                let tx = s.m.gens.get(g).ok_or(Error::Corrupt)?;
                if tx.state != State::Published || tx.retired {
                    return Err(Error::Corrupt);
                }
                let path = c.disk(tx)?;
                c.verify_parts(tx)?;
                if s.m.pending.is_none() {
                    verify_meta(tx, &path)?;
                }
                s.index = Some(index::open_mmap(&path)?);
                if s.m.pending.is_some() {
                    c.finish_delta(&mut s)?
                } else {
                    Self::reload(&mut s)?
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
        if hash(&data) != m.checksum || hash(&fs::read(active).map_err(bad)?) != s.stamp {
            return Err(Error::Corrupt);
        }
        Ok(data)
    }
    fn lock(&self) -> R<MutexGuard<'_, Inner>> {
        let mut s = self.inner.lock().map_err(bad)?;
        self.validate(&s)?;
        if let Some(g) = &s.m.active {
            let t = s.m.gens.get(g).ok_or(Error::Corrupt)?;
            verify_meta(t, &self.disk(t)?)?;
        }
        s.leases.retain(|k, l| {
            if l.start.elapsed() >= Duration::from_secs(2) {
                l.engine.release(k);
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
        let mut f = File::create_new(&tmp).map_err(bad)?;
        f.write_all(data).map_err(bad)?;
        self.sync(&f)?;
        let inode = node(&tmp, false)?;
        if path == self.root.join("active.json") {
            fs::rename(tmp, path).map_err(bad)?
        } else {
            move_new(&tmp, path)?
        }
        self.sync(&File::open(parent).map_err(bad)?)?;
        Ok(inode)
    }
    fn commit(&self, s: &mut Inner, m: Manifest) -> R<()> {
        let bytes =
            serde_json::to_vec(&(hash(&serde_json::to_vec(&m).map_err(bad)?), &m)).map_err(bad)?;
        s.dead = true;
        self.write(&self.root.join("active.json"), &bytes)?;
        s.stamp = hash(&bytes);
        s.m = m;
        s.dead = false;
        Ok(())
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
    fn verify_parts(&self, t: &Generation) -> R<()> {
        let dir = self.dir(t)?;
        for (i, p) in t.parts.iter().enumerate() {
            let path = dir.join(format!("{i}.json"));
            if node(&path, false)? != p.inode || modified(&path)? != p.modified {
                return Err(Error::Corrupt);
            }
        }
        Ok(())
    }
    pub fn current(&self) -> R<(String, u64)> {
        let s = self.lock()?;
        Ok((s.m.active.clone().ok_or(Error::Unready)?, s.m.seq))
    }
    fn rows(&self, t: &Generation) -> R<Vec<Doc>> {
        let mut docs = vec![];
        self.visit_parts(t, |batch| docs.extend(batch))?;
        Ok(docs)
    }
    fn visit_parts(&self, t: &Generation, mut visit: impl FnMut(Vec<Doc>)) -> R<()> {
        let dir = self.dir(t)?;
        for (n, p) in t.parts.iter().enumerate() {
            let path = self.finish_move(&dir, &p.stage, &format!("{n}.json"), p.inode, false)?;
            if node(&path, false)? != p.inode || modified(&path)? != p.modified {
                return Err(Error::Corrupt);
            }
            let bytes = fs::read(path).map_err(bad)?;
            if Sha256::digest(&bytes)[..] != p.sha {
                return Err(Error::Corrupt);
            }
            visit(serde_json::from_slice::<Vec<Doc>>(&bytes).map_err(bad)?)
        }
        Ok(())
    }
    fn materialize(&self, log: &[Delta], deleted: &[Fence], t: &Generation) -> R<Vec<Doc>> {
        let mut docs = self.rows(t)?;
        for d in log {
            if d.events.last().ok_or(Error::Corrupt)?.seq > t.begin.base_seq {
                for e in &d.events {
                    if e.seq > t.begin.base_seq {
                        replace(&mut docs, e)
                    }
                }
            }
        }
        docs.retain(|d| !blocked(deleted, d));
        Ok(docs)
    }
    fn reload(s: &mut Inner) -> R<()> {
        let g = s.m.active.clone().ok_or(Error::Unready)?;
        let idx = s.index.as_ref().ok_or(Error::Unready)?;
        let e = Arc::new(Engine::open(idx, g.clone(), s.m.rev, s.m.seq)?);
        s.pins.retain(|(_, w)| w.strong_count() > 0);
        s.pins.push((g, Arc::downgrade(&e)));
        s.engine = Some(e);
        Ok(())
    }
    pub(crate) fn claim(&self, id: &str, rank: bool) -> R<Arc<Engine>> {
        let mut s = self.lock()?;
        let rev = s.m.rev;
        let lease = s.leases.get_mut(id).ok_or(Error::Stale)?;
        if lease.rev != rev || (rank && !lease.searched) {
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
        Ok(lease.engine.clone())
    }
    pub fn snapshot(&self, lease: &str) -> R<Arc<Engine>> {
        let s = self.lock()?;
        let l = s.leases.get(lease).ok_or(Error::Stale)?;
        if l.rev != s.m.rev {
            return Err(Error::Stale);
        }
        Ok(l.engine.clone())
    }
    pub fn documents(&self) -> R<Vec<Doc>> {
        index::documents(self.lock()?.index.as_ref().ok_or(Error::Unready)?)
    }
    pub fn tombstone_path(&self) -> R<PathBuf> {
        Ok(self.root.join(&self.lock()?.m.fence))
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
    fn apply(&self, s: &mut Inner, d: Delta) -> R<()> {
        let mut m = s.m.clone();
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
                self.visit_parts(t, |batch| batch.iter().for_each(&mut observe))?;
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
            let bytes = serde_json::to_vec(&deleted).map_err(bad)?;
            m.fence = nonce()?;
            m.checksum = hash(&bytes);
            self.write(&self.root.join(&m.fence), &bytes)?;
        }
        m.pending = Some(pending);
        self.commit(s, m)?;
        s.deleted = deleted;
        self.finish_delta(s)
    }
    // The durable intent includes the complete join closure. Recovery needs
    // neither a batch scan nor a second application after a committed opstamp.
    fn finish_delta(&self, s: &mut Inner) -> R<()> {
        s.dead = true;
        let mut m = s.m.clone();
        let p = m.pending.take().ok_or(Error::Corrupt)?;
        let idx = s.index.as_ref().ok_or(Error::Corrupt)?;
        let t = m.gens.get_mut(&p.delta.gen).ok_or(Error::Corrupt)?;
        let path = self.disk(t)?;
        let tag = hash(&serde_json::to_vec(&p.delta).map_err(bad)?);
        if idx.load_metas().map_err(bad)?.payload.as_deref() != Some(&tag) {
            verify_meta(t, &path)?;
            index::update(idx, p.add, &p.context, &p.remove, Some(&tag))?;
        }
        index::sync_index(&path)?;
        if idx.reader().map_err(bad)?.searcher().num_docs() != p.count {
            return Err(Error::Corrupt);
        }
        t.disk = Some(Disk::capture(&path, nonce()?)?);
        m.seq = p.delta.events.last().ok_or(Error::Corrupt)?.seq;
        m.log.push(p.delta);
        m.rev += 1;
        self.commit(s, m)?;
        s.dead = true;
        Self::reload(s)?;
        s.dead = false;
        Ok(())
    }
    pub fn rollback(&self, old: &str, new: &str, rev: u64) -> R<PublishReply> {
        let (parent, seq, schema, owner, docs) = {
            let s = self.lock()?;
            require(s.m.rev == rev && s.m.previous.as_deref() == Some(old))?;
            (
                s.m.active.clone(),
                s.m.seq,
                s.m.schema.clone(),
                s.m.owner.clone(),
                self.materialize(&s.m.log, &s.deleted, &s.m.gens[old])?,
            )
        };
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
        for (part, rows) in docs.chunks(512).enumerate() {
            let h = batch_hash(rows)?;
            hashes.push(h);
            self.batch(Batch {
                v: 1,
                rid: rid.clone(),
                budget_ms: 5000,
                tx: new.into(),
                part: part as u64,
                sha256: hex(&h),
                rows: rows.into(),
            })?;
        }
        self.publish(Publish {
            v: 1,
            rid,
            budget_ms: 5000,
            tx: new.into(),
            parent,
            through: seq,
            counts: counts(&docs),
            digest: digest(&hashes),
        })
    }
    pub fn gc(&self) -> R<()> {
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
            self.rows(t)?;
            removed.push(t.clone());
            m.gens.remove(g);
        }
        if !removed.is_empty() {
            self.commit(&mut s, m)?
        }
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
                let path = dir.join(format!("{i}.json"));
                if node(&path, false)? == p.inode {
                    let moved = quarantine.join(nonce()?);
                    move_new(&path, &moved)?;
                    require(node(&moved, false)? == p.inode)?;
                    fs::remove_file(moved).map_err(bad)?
                }
            }
            if let Some(disk) = t.disk {
                let path = dir.join("tantivy");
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
fn counts(docs: &[Doc]) -> Vec<u64> {
    let mut n = vec![0; 3];
    for d in docs {
        n[d.key.kind as usize] += 1
    }
    n
}
fn blocked(f: &[Fence], d: &Doc) -> bool {
    f.iter()
        .any(|x| x.key == d.key && (x.instance.is_empty() || x.instance == d.instance))
}
fn replace(docs: &mut Vec<Doc>, e: &Event) {
    docs.retain(|r| r.key != e.key);
    docs.extend(e.doc.iter().flatten().cloned())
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
            },
        );
        self.commit(&mut s, m)?;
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
            require(Sha256::digest(fs::read(path).map_err(bad)?)[..] == sha)?
        } else {
            require(t.state == State::Building && r.part == t.parts.len() as u64)?;
            let stage = nonce()?;
            let name = format!("{}.json", r.part);
            require(dir.join(&name).symlink_metadata().is_err())?;
            let inode = self.write(&dir.join(&stage), &canonical(&r.rows)?)?;
            t.parts.push(Part {
                modified: modified(&dir.join(&stage))?,
                stage: stage.clone(),
                inode,
                sha,
            });
            self.commit(&mut s, m)?;
            self.finish_move(&dir, &stage, &name, inode, false)?;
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
        let deleted = s.deleted.clone();
        let stamp = s.stamp.clone();
        drop(s);
        let docs = self.materialize(&m.log, &deleted, t)?;
        require(counts(&docs) == r.counts)?;
        unique(&docs)?;
        let keys: HashSet<_> = docs
            .iter()
            .map(|row| index::pk(&row.key, &row.library))
            .collect();
        require(docs.iter().all(|row| {
            row.edges
                .iter()
                .all(|a| keys.contains(&index::pk(&a.to, &row.library)))
        }))?;
        drop(keys);
        let disk = if let Some(disk) = &t.disk {
            disk.clone()
        } else {
            let stage = nonce()?;
            let path = dir.join(&stage);
            drop(index::build_on_disk(&path, docs)?);
            self.sync(&File::open(&dir).map_err(bad)?)?;
            Disk::capture(&path, stage)?
        };
        let mut s = self.lock()?;
        require(s.stamp == stamp)?;
        let t = m.gens.get_mut(&r.tx).ok_or(Error::Conflict)?;
        self.verify_parts(t)?;
        t.disk = Some(disk);
        t.state = State::Verified;
        t.intent = Some(r.clone());
        self.commit(&mut s, m.clone())?;
        let t = &m.gens[&r.tx];
        let path = self.disk(t)?;
        verify_meta(t, &path)?;
        let idx = index::open_mmap(&path)?;
        let engine = Arc::new(Engine::open(&idx, r.tx.clone(), m.rev + 1, m.seq)?);
        self.validate(&s)?;
        if let Some(g) = &m.active {
            m.gens.get_mut(g).ok_or(Error::Corrupt)?.retired = true
        }
        m.previous = m.active.replace(r.tx.clone());
        m.rev += 1;
        m.gens.get_mut(&r.tx).ok_or(Error::Corrupt)?.state = State::Published;
        self.commit(&mut s, m)?;
        s.index = Some(idx);
        s.pins.retain(|(_, w)| w.strong_count() > 0);
        s.pins.push((r.tx, Arc::downgrade(&engine)));
        s.engine = Some(engine);
        Ok(reply)
    }
    fn delta(&self, r: Delta) -> R<DeltaReply> {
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
            require(d.gen == r.gen && d.rev == r.rev && d.events == r.events)?;
            return Ok(reply);
        }
        require(s.m.active.as_ref() == Some(&r.gen) && s.m.rev == r.rev && s.m.seq + 1 == r.from)?;
        self.apply(&mut s, r)?;
        Ok(reply)
    }
    fn acquire(&self, r: Acquire) -> R<AcquireReply> {
        let mut s = self.lock()?;
        if s.m.active.as_ref() != Some(&r.gen) {
            return Err(Error::Stale);
        }
        if s.leases.len() >= 256 {
            return Err(Error::Busy);
        }
        let lease = nonce()?;
        let rev = s.m.rev;
        let engine = s.engine.clone().ok_or(Error::Unready)?;
        s.leases.insert(
            lease.clone(),
            Lease {
                start: Instant::now(),
                searched: false,
                ranked: false,
                rev,
                engine,
            },
        );
        Ok(AcquireReply {
            v: 1,
            rid: r.rid,
            lease,
            rev,
            gen: r.gen,
            seq: s.m.seq,
            ttl_ms: 2000,
        })
    }
    fn check(&self, r: Check) -> R<CheckReply> {
        let s = self.lock()?;
        let l = s.leases.get(&r.lease).ok_or(Error::Stale)?;
        let valid = l.rev == r.rev
            && l.rev == s.m.rev
            && index::contains(s.index.as_ref().ok_or(Error::Unready)?, &r.refs)?;
        Ok(CheckReply {
            v: 1,
            rid: r.rid,
            valid,
            epoch: s.m.rev,
        })
    }
    fn release(&self, r: Release) -> R<ReleaseReply> {
        let mut s = self.lock()?;
        let l = s.leases.remove(&r.lease);
        if let Some(l) = &l {
            l.engine.release(&r.lease)
        }
        Ok(ReleaseReply {
            v: 1,
            rid: r.rid,
            released: l.is_some(),
        })
    }
    fn status(&self, r: Status) -> R<StatusReply> {
        let s = self.lock()?;
        let t = s.m.gens.get(&r.tx).ok_or(Error::Conflict)?;
        self.rows(t)?;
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
