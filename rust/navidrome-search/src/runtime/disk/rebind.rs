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
    snapshot: PathBuf,
    complete: Option<Identity>,
    versions: Option<SnapshotVersions>,
}
struct SnapshotVersions {
    digest: String,
    version: String,
    rules: String,
    norm: String,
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
    pub fn new(root: PathBuf, snapshot: PathBuf) -> Self {
        Self {
            root,
            snapshot,
            complete: None,
            versions: None,
        }
    }
    pub fn prepare(
        &mut self,
        writer: &PublishAuthority,
        cancel: &sync::Cancellation,
    ) -> bundle::Result<Option<Ready>> {
        let current = self.snapshot.join("CURRENT");
        if !current.try_exists()? {
            return Ok(None);
        }
        let stat = current.symlink_metadata()?;
        if !stat.is_file() || stat.len() > 1024 || current.canonicalize()? != current {
            return Err(Error::Invalid);
        }
        let pointer: serde_json::Value = serde_json::from_slice(&fs::read(current)?)?;
        let object = pointer
            .as_object()
            .filter(|o| o.len() == 2)
            .ok_or(Error::Invalid)?;
        let digest = object
            .get("sha256")
            .and_then(serde_json::Value::as_str)
            .filter(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            })
            .ok_or(Error::Invalid)?;
        let version = object
            .get("kb_version")
            .and_then(serde_json::Value::as_str)
            .ok_or(Error::Invalid)?;
        let Some(active) = writer.active().map_err(|_| Error::Invalid)? else {
            return Ok(None);
        };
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
        if self
            .versions
            .as_ref()
            .is_none_or(|cached| cached.digest != digest || cached.version != version)
        {
            let (rules, norm) = bundle::snapshot_versions(&self.snapshot, digest, version)?;
            self.versions = Some(SnapshotVersions {
                digest: digest.into(),
                version: version.into(),
                rules,
                norm,
            });
        }
        let versions = self.versions.as_ref().ok_or(Error::Invalid)?;
        let (rules, norm) = (versions.rules.clone(), versions.norm.clone());
        let (base, base_hash) = match writer.current_bindings().map_err(|_| Error::Invalid)? {
            Some((manifest, path)) => {
                if (manifest.kb_version.as_str(), manifest.kb_sha256.as_str()) != (version, digest)
                {
                    clear_job(&job)?;
                    return Ok(None);
                }
                if path != candidates.join(&manifest.task_digest).join("bindings.db") {
                    return Err(Error::Invalid);
                }
                (path, manifest.bindings_sha256)
            }
            None => {
                let base = self.root.join("empty.db");
                if !base.try_exists()? {
                    empty_db(&base)?;
                }
                if !base.symlink_metadata()?.is_file() {
                    return Err(Error::Invalid);
                }
                let stat = base.metadata()?;
                if stat.len() > 64 * 1024 {
                    return Err(Error::Invalid);
                }
                let digest = hash(&fs::read(&base)?);
                (base, digest)
            }
        };
        let stamp = active.stamp;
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
            let temp = self.root.join(".JOB.new");
            clear_job(&temp)?;
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&temp)?;
            file.write_all(descriptor.as_bytes())?;
            file.sync_all()?;
            fs::rename(temp, job)?;
            File::open(&self.root)?.sync_all()?;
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
        ready
            .verifier()
            .verify(&ready.shard.envelope.task_digest, &ready.shard)?;
        Ok(Some(ready))
    }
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
