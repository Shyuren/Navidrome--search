use super::*;
use rusqlite::{Connection, OpenFlags};
use search_runtime::{
    knowledge::bundle::{
        self, BindingTask, CandidateVerifier, EdgeRole, Error, Identity, Member, Shard, Song, Task,
        TaskQueue,
    },
    projection_key,
};
use std::{
    fs::{DirBuilder, File, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

pub(super) struct Rebind {
    root: PathBuf,
    pub snapshot: PathBuf,
    collected: Option<u64>,
    rejected: Option<String>,
    pinned: Option<String>,
    complete: Option<Identity>,
    versions: Option<bundle::SnapshotVersions>,
}
pub(super) struct Ready {
    pub shard: Shard,
    queue: TaskQueue,
    base: PathBuf,
    candidates: PathBuf,
    rules: String,
    norm: String,
}
impl Ready {
    pub fn acknowledge(&self) -> bundle::Result<()> {
        clear_job(&self.candidates.parent().ok_or(Error::Invalid)?.join("JOB"))?;
        self.queue.acknowledge(&self.shard.envelope.task_digest)
    }
    pub fn verifier(&self) -> CandidateVerifier<'_> {
        CandidateVerifier {
            root: &self.candidates,
            queue: &self.queue,
            base_bindings: &self.base,
            rules_version: &self.rules,
            norm_version: &self.norm,
            album_proof: &|_, _| None,
        }
    }
}
impl Rebind {
    pub fn new(root: PathBuf, snapshot: PathBuf, pinned: Option<String>) -> Self {
        Self {
            root,
            snapshot,
            pinned,
            collected: None,
            rejected: None,
            complete: None,
            versions: None,
        }
    }
    pub fn validate(
        &mut self,
        writer: &PublishAuthority,
    ) -> bundle::Result<Option<(ReadStamp, Option<PathBuf>)>> {
        let active = writer.active().map_err(|_| Error::Invalid)?;
        let bound = active
            .as_ref()
            .is_some_and(|a| a.stamp.kb_version != "none");
        if !self.snapshot.join("CURRENT").try_exists()? && !bound && self.pinned.is_none() {
            return Ok(None);
        }
        let (digest, version) = bundle::current_snapshot(&self.snapshot)?;
        if self.pinned.as_ref().is_some_and(|pin| pin != &version) {
            return Err(Error::Invalid);
        }
        if self
            .versions
            .as_ref()
            .is_none_or(|cached| !cached.current(&digest, &version))
        {
            self.versions = Some(bundle::SnapshotVersions::load(
                &self.snapshot,
                &digest,
                &version,
            )?);
        }
        let versions = self.versions.as_ref().ok_or(Error::Invalid)?;
        let Some(active) = active else {
            return Ok(None);
        };
        let stamp = active.stamp;
        let base = match writer.current_bindings().map_err(|_| Error::Invalid)? {
            Some((manifest, path))
                if manifest.kb_version == version
                    && stamp.kb_version == version
                    && stamp.bindings_digest == manifest.bindings_sha256
                    && stamp.alias_version == digest
                    && manifest.alias_version == digest
                    && manifest.kb_sha256 == digest
                    && manifest.rules_version == versions.rules
                    && manifest.norm_version == versions.norm
                    && manifest.source_instance == stamp.source_instance
                    && manifest.owner_fingerprint == stamp.owner_fingerprint
                    && path
                        == self
                            .root
                            .join("candidates")
                            .join(&manifest.task_digest)
                            .join("bindings.db") =>
            {
                Some(path)
            }
            None if !bound => None,
            _ => return Err(Error::Invalid),
        };
        Ok(Some((stamp, base)))
    }
    pub fn reject(&mut self, id: &str) -> bundle::Result<()> {
        self.rejected = Some(id.to_owned());
        clear_job(&self.root.join("JOB"))?;
        write_marker(&self.root, "REJECTED", id)
    }
    pub fn collect(&mut self, writer: &mut PublishAuthority) -> bundle::Result<()> {
        let Some((stamp, base)) = self.validate(writer)? else {
            return Ok(());
        };
        let candidates = self.root.join("candidates");
        if !candidates.try_exists()? {
            return Ok(());
        }
        if candidates.canonicalize()? != candidates
            || candidates.symlink_metadata()?.mode() & 0o077 != 0
            || self.snapshot.starts_with(&candidates)
        {
            return Err(Error::Invalid);
        }
        let directory = File::open(&candidates)?;
        directory.try_lock().map_err(|_| Error::QueueBusy)?;
        let queue = TaskQueue::open(&self.root.join("tasks"))?;
        let queue_lock = File::open(self.root.join("tasks"))?;
        queue_lock.try_lock().map_err(|_| Error::QueueBusy)?;
        let pending = queue.pending()?;
        let job = self.root.join("JOB");
        let descriptor = if job.try_exists()? {
            fs::read_to_string(job)?
        } else {
            String::new()
        };
        // REJECTED keeps the queue entry as a durable retry barrier. The bad
        // payload itself, including any redelivery, need not stay on disk.
        let rejected = fs::read_to_string(self.root.join("REJECTED")).ok();
        let mut unclaimed = Vec::new();
        for entry in fs::read_dir(&candidates)? {
            let entry = entry?;
            let Ok(id) = entry.file_name().into_string() else {
                continue;
            };
            let path = entry.path();
            if !entry.file_type()?.is_dir()
                || base.as_ref().is_some_and(|b| b.starts_with(&path))
                || descriptor.contains(&id)
                || (pending.contains(&id) && rejected.as_ref() != Some(&id))
            {
                continue;
            }
            if worker_output(&id, &path) {
                unclaimed.push(path);
            }
        }
        if unclaimed.is_empty() && self.collected == Some(stamp.physical_revision.0) {
            return Ok(());
        }
        // prepare only issues work against the active database or empty.db.
        // Defer if a different base is still referenced by any queued shard.
        let pending_bases = pending
            .iter()
            .map(|id| Ok(queue.load(id)?.envelope.identity.base_bindings_sha256))
            .collect::<bundle::Result<Vec<_>>>()?;
        if !pending_bases.is_empty() {
            let expected = match &base {
                Some(_) => stamp.bindings_digest,
                None => bundle::empty_bindings(&self.root.join("empty.db"))?,
            };
            if pending_bases.iter().any(|digest| digest != &expected) {
                return Err(Error::QueueBusy);
            }
        }
        writer
            .collect_rebind(self.collected.unwrap_or(0), |manifest, path| {
                let id = &manifest.task_digest;
                if id.len() != 64
                    || !id.bytes().all(|c| c.is_ascii_hexdigit())
                    || path != candidates.join(id)
                    || base.as_ref().is_some_and(|b| b.starts_with(path))
                {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                if pending.contains(id)
                    || pending_bases.contains(&manifest.bindings_sha256)
                    || descriptor.contains(id)
                {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                if !path.try_exists()? {
                    return Ok(());
                }
                if path.canonicalize()? != path || !path.symlink_metadata()?.is_dir() {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                fs::remove_dir_all(path)
            })
            .map_err(|_| Error::Invalid)?;
        // A failed journal retirement must never fall through to this sweep.
        for path in unclaimed {
            if path.try_exists()?
                && path.symlink_metadata()?.is_dir()
                && path.canonicalize()? == path
            {
                fs::remove_dir_all(path)?;
            }
        }
        directory.sync_all()?;
        self.collected = Some(stamp.physical_revision.0);
        Ok(())
    }
    pub fn prepare(
        &mut self,
        writer: &PublishAuthority,
        cancel: &sync::Cancellation,
    ) -> bundle::Result<Option<Ready>> {
        let validated = self.validate(writer);
        if !matches!(validated, Ok(Some(_)))
            && self.root.canonicalize().is_ok_and(|path| path == self.root)
        {
            clear_job(&self.root.join("JOB"))?;
        }
        let Some((stamp, previous)) = validated? else {
            return Ok(None);
        };
        let versions = self.versions.as_ref().ok_or(Error::Invalid)?;
        let (digest, version) = (versions.digest.as_str(), versions.version.as_str());
        if !self.root.try_exists()? {
            DirBuilder::new().mode(0o700).create(&self.root)?;
        }
        let stat = self.root.symlink_metadata()?;
        if !stat.is_dir() || stat.mode() & 0o077 != 0 || self.root.canonicalize()? != self.root {
            return Err(Error::Invalid);
        }
        let queue = TaskQueue::open(&self.root.join("tasks"))?;
        let candidates = self.root.join("candidates");
        let job = self.root.join("JOB");
        let (rules, norm) = (versions.rules.clone(), versions.norm.clone());
        let (base, base_hash) = if let Some(path) = previous {
            (path, stamp.bindings_digest.clone())
        } else {
            let base = self.root.join("empty.db");
            if !base.try_exists()? {
                empty_db(&base)?;
            }
            let digest = match bundle::empty_bindings(&base) {
                Ok(digest) => digest,
                Err(error) => {
                    clear_job(&job)?;
                    return Err(error);
                }
            };
            (base, digest)
        };
        let identity = Identity {
            source_key: stamp.source_key,
            source_instance: stamp.source_instance,
            owner_fingerprint: stamp.owner_fingerprint,
            base_generation: stamp.generation,
            base_logical_revision: stamp.logical_revision,
            base_physical_revision: stamp.physical_revision,
            base_visible_seq: stamp.visible_seq,
            authorization_epoch: stamp.authorization_epoch,
            deletion_epoch: stamp.deletion_epoch,
            policy_version: stamp.policy_version,
            kb_version: version.into(),
            kb_sha256: digest.into(),
            rules_version: rules.clone(),
            norm_version: norm.clone(),
            alias_version: digest.into(),
            base_bindings_sha256: base_hash,
        };
        let mut pending = None;
        for id in queue.pending()? {
            let shard = queue.load(&id)?;
            if shard.envelope.identity == identity && pending.is_none() {
                pending = Some(shard);
            } else {
                queue.acknowledge(&id)?;
            }
        }
        let shard = if let Some(shard) = pending {
            shard
        } else {
            if self.complete.as_ref() == Some(&identity) {
                return Ok(None);
            }
            let tasks = tasks(writer, &identity, &base, cancel)?;
            if tasks.is_empty() {
                clear_job(&job)?;
                self.complete = Some(identity);
                return Ok(None);
            }
            queue.enqueue(identity, tasks)?
        };
        let id = &shard.envelope.task_digest;
        if self.rejected.as_ref() == Some(id)
            || fs::read_to_string(self.root.join("REJECTED")).ok().as_ref() == Some(id)
        {
            clear_job(&job)?;
            return Ok(None);
        }
        let relative = base
            .strip_prefix(&self.root)
            .map_err(|_| Error::Invalid)?
            .to_str()
            .ok_or(Error::Invalid)?;
        let descriptor = format!(
            "{id}
{relative}
"
        );
        if fs::read_to_string(&job).ok().as_deref() != Some(descriptor.as_str()) {
            write_marker(&self.root, "JOB", &descriptor)?;
        }
        if !candidates.join(id).try_exists()? {
            return Ok(None);
        }
        let ready = Ready {
            shard,
            queue,
            base,
            candidates,
            rules,
            norm,
        };
        Ok(Some(ready))
    }
}
// Only the worker's digest directories and interrupted TemporaryDirectory
// stages belong to this sweep. Never descend into .public or follow links.
fn worker_output(id: &str, path: &Path) -> bool {
    let digest = id.len() == 64
        && id
            .bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase());
    let stage = id.strip_prefix("tmp").is_some_and(|name| {
        name.len() == 8
            && name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
    });
    let file = |name: &str| {
        path.join(name)
            .symlink_metadata()
            .is_ok_and(|s| s.is_file())
    };
    digest && (file("bindings.db") || file("bundle.json") || file("receipt.json"))
        || stage && file("CURRENT") && file("bindings.db")
}
fn write_marker(root: &Path, name: &str, value: &str) -> bundle::Result<()> {
    let temp = root.join(format!(".{name}.new"));
    clear_job(&temp)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp)?;
    file.write_all(value.as_bytes())?;
    file.sync_all()?;
    fs::rename(temp, root.join(name))?;
    File::open(root)?.sync_all()?;
    Ok(())
}
fn clear_job(path: &Path) -> bundle::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}
fn empty_db(path: &Path) -> bundle::Result<()> {
    let temp = path.with_extension("new");
    clear_job(&temp)?;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp)?;
    Connection::open(&temp).and_then(|db| db.execute_batch(
        "CREATE TABLE binding(instance TEXT,library TEXT,song TEXT,projection TEXT,kb_version TEXT,rid TEXT,scores TEXT,reason TEXT,refs TEXT,slots TEXT,truncated INTEGER,confidence INTEGER,locale TEXT,missing TEXT,sample INTEGER,PRIMARY KEY(instance,library,song,projection,kb_version));"
    )).map_err(|_| Error::Database)?;
    fs::set_permissions(&temp, fs::Permissions::from_mode(0o400))?;
    File::open(&temp)?.sync_all()?;
    fs::rename(temp, path)?;
    File::open(path.parent().ok_or(Error::Invalid)?)?.sync_all()?;
    Ok(())
}
fn tasks(
    writer: &PublishAuthority,
    identity: &Identity,
    base: &Path,
    cancel: &sync::Cancellation,
) -> bundle::Result<Vec<Task>> {
    let checkpoint = writer.checkpoint().map_err(|_| Error::Invalid)?;
    let db = Connection::open_with_flags(base, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|_| Error::Database)?;
    db.execute_batch("PRAGMA trusted_schema=OFF")
        .map_err(|_| Error::Database)?;
    let mut lookup = db.prepare("SELECT EXISTS(SELECT 1 FROM binding WHERE instance=?1 AND library=?2 AND song=?3 AND projection=?4 AND kb_version=?5)").map_err(|_| Error::Database)?;
    let docs: HashMap<_, _> = checkpoint
        .rows
        .iter()
        .filter_map(|r| r.public.as_ref())
        .filter(|d| d.key.kind != Kind::Song)
        .map(|d| {
            (
                (d.key.kind, d.key.id.as_str(), d.library.as_str()),
                d.name.as_str(),
            )
        })
        .collect();
    let mut tasks = Vec::new();
    for row in &checkpoint.rows {
        cancel.check().map_err(|_| Error::Invalid)?;
        let Some(doc) = row.public.as_ref().filter(|d| {
            d.key.kind == Kind::Song
                && !row.manual
                && row.state == search_runtime::isolation::State::V
        }) else {
            continue;
        };
        let mut albums = doc.edges.iter().filter(|e| e.role == EdgeRole::Album);
        let album = albums.next();
        if albums.next().is_some() {
            continue;
        }
        let artist = doc
            .edges
            .iter()
            .find(|e| e.role == EdgeRole::Primary && e.to.kind == Kind::Artist);
        let key = projection_key(&identity.source_instance, doc, &identity.kb_version)
            .map_err(|_| Error::Invalid)?;
        let bound: bool = lookup
            .query_row(
                [
                    &key.instance,
                    &key.library,
                    &key.song,
                    &key.projection,
                    &key.kb_version,
                ],
                |r| r.get(0),
            )
            .map_err(|_| Error::Database)?;
        if bound {
            continue;
        }
        let name = |edge: Option<&bundle::Edge>| {
            edge.and_then(|e| docs.get(&(e.to.kind, e.to.id.as_str(), doc.library.as_str())))
                .copied()
                .unwrap_or("")
                .to_owned()
        };
        let song = Song {
            title: doc.name.clone(),
            artist: name(artist),
            album: name(album),
            recording_id: doc
                .mbid
                .as_ref()
                .map(|id| format!("mb:recording:{id}"))
                .unwrap_or_default(),
            artist_id: String::new(),
            catalog: String::new(),
            disc: 0,
            track: 0,
            duration_ms: doc.duration_ms,
            year: doc.year,
            version: doc.version,
            deleted: false,
            authorized: true,
            locale: "und".into(),
            sample_correct: None,
        };
        tasks.push(Task::Binding(Box::new(BindingTask {
            task_id: String::new(),
            entity_instance: doc.instance.clone(),
            base_digest: key.projection,
            authorized: true,
            deleted: false,
            isolation_state: "V".into(),
            album_id: album.map(|e| e.to.id.clone()),
            member_digest: None,
            member: Member {
                library: doc.library.clone(),
                song_id: doc.key.id.clone(),
                doc: doc.clone(),
                song,
            },
        })));
        if tasks.len() == 256 {
            break;
        }
    }
    Ok(tasks)
}
