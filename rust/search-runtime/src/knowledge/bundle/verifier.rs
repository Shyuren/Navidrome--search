use super::sqlite::Connection;
use super::*;
use std::{
    fs::{self, File},
    io::Read,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

pub const PUBLIC_SCHEMA: &str = "0ac800d5fe9b9f10ccfe4f58a9e400f414a9416fb054655e5f632012013d21d3";
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Matched,
    EvaluatedEmpty,
    Rejected,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub task_id: String,
    pub status: Status,
    pub base_digest: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub member_digest: Option<String>,
    pub result_digest: String,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingReceipt {
    pub schema: String,
    pub task_digest: String,
    pub bundle_sha256: String,
    pub bindings_sha256: String,
    pub results: Vec<Outcome>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Current {
    sha256: String,
    kb_version: String,
}

#[derive(PartialEq, Eq, Debug)]
struct Stamp(u64, u64, u64, i64, i64, i64, i64);
fn stamp(path: &Path) -> Result<Stamp> {
    let meta = path.symlink_metadata()?;
    require(
        (meta.is_dir() || meta.is_file() && meta.nlink() == 1)
            && path.is_absolute()
            && path.canonicalize()? == path,
    )?;
    Ok(Stamp(
        meta.dev(),
        meta.ino(),
        meta.size(),
        meta.mtime(),
        meta.mtime_nsec(),
        meta.ctime(),
        meta.ctime_nsec(),
    ))
}
struct Files(Vec<(PathBuf, Stamp)>);
impl Files {
    fn track(&mut self, path: PathBuf, directory: bool) -> Result<PathBuf> {
        let before = stamp(&path)?;
        require(path.is_dir() == directory)?;
        self.0.push((path.clone(), before));
        Ok(path)
    }
    fn check(&self) -> Result<()> {
        for (path, before) in &self.0 {
            require(*before == stamp(path)?)?;
        }
        Ok(())
    }
    fn check_directory(&self, directory: &Path) -> Result<()> {
        for item in fs::read_dir(directory)? {
            let entry = item?;
            let path = entry.path();
            require(!entry.file_type()?.is_symlink() && self.0.iter().any(|file| file.0 == path))?;
        }
        Ok(())
    }
}
fn snapshot(path: &Path, expected: &str) -> Result<Connection> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut side = path.as_os_str().to_owned();
        side.push(suffix);
        require(
            matches!(fs::symlink_metadata(side),Err(error) if error.kind()==std::io::ErrorKind::NotFound),
        )?;
    }
    let mut file = File::open(path)?;
    let mut header = [0; 20];
    file.read_exact(&mut header)?;
    require(&header[..16] == b"SQLite format 3\0" && header[18..] == [1, 1])?;
    let mut hash = Sha256::new();
    hash.update(header);
    std::io::copy(&mut file, &mut hash)?;
    require(format!("{:x}", hash.finalize()) == expected)?;
    let db = Connection::immutable(path).ok_or(Error::Database)?;
    db.rows(c"PRAGMA trusted_schema=OFF", |_row: [String; 0]| {})
        .ok_or(Error::Database)?;
    Ok(db)
}
pub struct SnapshotVersions {
    pub digest: String,
    pub version: String,
    pub rules: String,
    pub norm: String,
    files: Files,
}
impl SnapshotVersions {
    pub fn current(&self, digest: &str, version: &str) -> bool {
        self.digest == digest && self.version == version && self.files.check().is_ok()
    }
    pub fn load(root: &Path, digest: &str, version: &str) -> Result<Self> {
        require(hex(digest))?;
        let mut files = Files(Vec::new());
        let directory = files.track(root.join(digest), true)?;
        let file = files.track(directory.join("work_kb.db"), false)?;
        let kb = snapshot(&file, digest)?;
        let [schema, rules, legacy]: [String; 3] =
            serde_json::from_str(include_str!("../aliases/versions.json"))?;
        let meta =
            |key: &str| projection::scalar(&kb, "SELECT value FROM meta WHERE key=?", &[key]);
        let norm = meta("norm_version")?;
        require(
            meta("kb_version")? == version
                && meta("schema")? == schema
                && meta("rules_version")? == rules
                && crate::knowledge::aliases::supported_normalizer(&norm, &legacy),
        )?;
        files.check()?;
        Ok(Self {
            digest: digest.into(),
            version: version.into(),
            rules,
            norm,
            files,
        })
    }
}

/// Read accepted versions from a sealed, checksum-verified public snapshot.
pub fn snapshot_versions(root: &Path, digest: &str, version: &str) -> Result<(String, String)> {
    let snapshot = SnapshotVersions::load(root, digest, version)?;
    Ok((snapshot.rules, snapshot.norm))
}

pub fn current_snapshot(root: &Path) -> Result<(String, String)> {
    let path = root.join("CURRENT");
    let before = stamp(&path)?;
    require(path.is_file() && path.metadata()?.len() <= 1024)?;
    let pointer: Current = serde_json::from_slice(&fs::read(&path)?)?;
    require(stamp(&path)? == before && hex(&pointer.sha256) && hex(&pointer.kb_version))?;
    Ok((pointer.sha256, pointer.kb_version))
}

/// No previous publication authenticates any rows in the bootstrap database.
pub fn empty_bindings(path: &Path) -> Result<String> {
    let before = stamp(path)?;
    require(path.is_file() && path.metadata()?.len() <= 64 * 1024)?;
    let digest = sha(fs::read(path)?);
    let db = snapshot(path, &digest)?;
    let extra = "SELECT count(*) FROM sqlite_master WHERE type IN ('trigger','view')
                    OR (type='table' AND name <> 'binding')";
    require(
        projection::scalar(&db, extra, &[])? == "0"
            && projection::scalar(&db, "SELECT count(*) FROM binding", &[])? == "0"
            && stamp(path)? == before,
    )?;
    Ok(digest)
}

fn metadata(path: &Path) -> Result<Vec<u8>> {
    require(path.metadata()?.len() <= 32 * 1024 * 1024)?;
    Ok(fs::read(path)?)
}

pub struct CandidateVerifier<'scope> {
    pub root: &'scope Path,
    pub queue: &'scope TaskQueue,
    pub base_bindings: &'scope Path,
    pub rules_version: &'scope str,
    pub norm_version: &'scope str,
    pub album_proof: &'scope dyn Fn(&AlbumTask, &Member) -> Option<AlbumProof>,
}
pub struct AlbumProof {
    pub wid: String,
    pub score: u64,
    pub runner: u64,
    pub required_components: bool,
    pub eligible: bool,
}
impl AlbumProof {
    pub(super) fn qualifies(&self) -> bool {
        self.eligible
            && self.required_components
            && (900..=1000).contains(&self.score)
            && self.score.saturating_sub(self.runner) >= 150
    }
}
pub struct Verified {
    pub manifest: BundleManifest,
    pub receipt: BindingReceipt,
    pub(crate) base_has_rows: bool,
    pub(crate) shared: bool,
    original: Shard,
    files: Files,
}
impl Verified {
    pub fn recheck(&self, queue: &TaskQueue, live: &Shard) -> Result<()> {
        self.files.check()?;
        if live != &self.original
            || queue.load(&self.original.envelope.task_digest)? != self.original
        {
            return Err(Error::Stale);
        }
        Ok(())
    }
}
impl CandidateVerifier<'_> {
    pub fn verify(&self, id: &str, live: &Shard) -> Result<Verified> {
        require(hex(id))?;
        let mut files = Files(Vec::new());
        let root = files.track(self.root.join(id), true)?;
        let raw = metadata(&files.track(root.join("bundle.json"), false)?)?;
        let manifest: BundleManifest = serde_json::from_slice(&raw)?;
        let current: Current =
            serde_json::from_slice(&metadata(&files.track(root.join("CURRENT"), false)?)?)?;
        let receipt: BindingReceipt =
            serde_json::from_slice(&metadata(&files.track(root.join("receipt.json"), false)?)?)?;
        require(
            receipt.schema == "nd-search-binding-receipt/v1"
                && manifest.task_digest == id
                && receipt.task_digest == id
                && [
                    &manifest.owner_fingerprint,
                    &manifest.rules_version,
                    &manifest.norm_version,
                    &manifest.alias_version,
                    &manifest.kb_sha256,
                    &manifest.bindings_sha256,
                ]
                .iter()
                .all(|field| hex(field)),
        )?;
        let mut ids = HashSet::new();
        for entry in &receipt.results {
            require(
                hex(&entry.task_id)
                    && hex(&entry.base_digest)
                    && hex(&entry.result_digest)
                    && entry.member_digest.as_deref().is_none_or(hex)
                    && ids.insert(&entry.task_id),
            )?;
        }
        // Legacy bundles embedded their public snapshot. New ones share a sealed
        // sibling selected solely by the authenticated digest, never a supplied path.
        let shared = !root.join(&manifest.kb_sha256).try_exists()?;
        let snapshot_root = if shared {
            let path = files.track(self.root.join(".public").join(&manifest.kb_sha256), true)?;
            let pointer = files.track(path.join("CURRENT"), false)?;
            require(metadata(&pointer)? == metadata(&root.join("CURRENT"))?)?;
            path
        } else {
            root.clone()
        };
        let public = files.track(snapshot_root.join(&manifest.kb_sha256), true)?;
        let kb_path = files.track(public.join("work_kb.db"), false)?;
        let private = files.track(root.join("bindings.db"), false)?;
        files.check_directory(&root)?;
        files.check_directory(&public)?;
        if shared {
            files.check_directory(&snapshot_root)?;
            require(kb_path.metadata()?.permissions().readonly())?;
        }
        require(
            receipt.bundle_sha256 == sha(raw)
                && current.sha256 == manifest.kb_sha256
                && receipt.bindings_sha256 == manifest.bindings_sha256,
        )?;
        let kb = snapshot(&kb_path, &manifest.kb_sha256)?;
        let bindings = snapshot(&private, &manifest.bindings_sha256)?;
        files.check()?;
        require(
            current.kb_version == manifest.kb_version
                && manifest.rules_version == self.rules_version
                && manifest.norm_version == self.norm_version,
        )?;
        projection::public(&kb, &manifest)?;
        let original = self.queue.load(id)?;
        let identity = &original.envelope.identity;
        let base = files.track(self.base_bindings.into(), false)?;
        let previous = snapshot(&base, &identity.base_bindings_sha256)?;
        let base_has_rows =
            projection::verify(self, &kb, &bindings, &previous, &original, &receipt)?;
        require(
            identity.source_instance == manifest.source_instance
                && identity.owner_fingerprint == manifest.owner_fingerprint
                && identity.kb_version == manifest.kb_version
                && identity.kb_sha256 == manifest.kb_sha256
                && identity.rules_version == manifest.rules_version
                && identity.norm_version == manifest.norm_version
                && identity.alias_version == manifest.alias_version
                && identity.base_generation == manifest.base_generation
                && identity.base_visible_seq == manifest.base_visible_seq
                && identity.policy_version == manifest.policy_version,
        )?;
        let verified = Verified {
            manifest,
            receipt,
            original,
            base_has_rows,
            shared,
            files,
        };
        verified.recheck(self.queue, live)?;
        Ok(verified)
    }
}
