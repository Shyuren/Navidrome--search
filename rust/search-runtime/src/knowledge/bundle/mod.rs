mod projection;
mod queue;
mod sqlite;
#[cfg(test)]
mod tests;
mod verifier;
pub use crate::SnapshotBundle as BundleManifest;
use crate::{
    projection_key, AuthEpoch, DeletionEpoch, LogicalRevision, PhysicalRevision, VisibleSeq,
};
pub use queue::*;
use search_sidecar::wire::{self, Doc, Kind, Version};
pub use search_sidecar::wire::{Edge, EdgeRole};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
pub use verifier::*;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("offline queue full")]
    QueueFull,
    #[error("offline queue busy")]
    QueueBusy,
    #[error("invalid task or bundle")]
    Invalid,
    #[error("stale task")]
    Stale,
    #[error("invalid SQLite snapshot")]
    Database,
    #[error("file access failed")]
    Io(#[from] std::io::Error),
    #[error("invalid JSON")]
    Json(#[from] serde_json::Error),
}
pub type Result<T> = std::result::Result<T, Error>;
fn require(valid: bool) -> Result<()> {
    valid.then_some(()).ok_or(Error::Invalid)
}
fn sha(bytes: impl AsRef<[u8]>) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}
fn canonical(value: impl Serialize) -> Result<Vec<u8>> {
    let mut object = serde_json::to_value(value)?;
    object.sort_all_objects();
    Ok(serde_json::to_vec(&object)?)
}
fn digest(value: impl Serialize) -> Result<String> {
    Ok(sha(canonical(value)?))
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Identity {
    pub source_key: String,
    pub source_instance: String,
    pub owner_fingerprint: String,
    pub base_generation: String,
    pub base_logical_revision: LogicalRevision,
    pub base_physical_revision: PhysicalRevision,
    pub base_visible_seq: VisibleSeq,
    pub authorization_epoch: AuthEpoch,
    pub deletion_epoch: DeletionEpoch,
    pub policy_version: String,
    pub kb_version: String,
    pub kb_sha256: String,
    pub rules_version: String,
    pub norm_version: String,
    pub alias_version: String,
    pub base_bindings_sha256: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskEnvelope {
    pub schema: String,
    pub shard_id: String,
    #[serde(flatten)]
    pub identity: Identity,
    pub task_count: usize,
    pub payload_sha256: String,
    pub task_digest: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Song {
    pub title: String,
    pub artist: String,
    pub album: String,
    pub recording_id: String,
    pub artist_id: String,
    pub catalog: String,
    pub disc: u64,
    pub track: u64,
    pub duration_ms: Option<u64>,
    pub year: Option<u64>,
    pub version: Version,
    pub deleted: bool,
    pub authorized: bool,
    pub locale: String,
    pub sample_correct: Option<bool>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub library: String,
    pub song_id: String,
    pub doc: Doc,
    pub song: Song,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BindingTask {
    pub task_id: String,
    pub entity_instance: String,
    pub base_digest: String,
    pub authorized: bool,
    pub deleted: bool,
    pub isolation_state: String,
    pub album_id: Option<String>,
    pub member_digest: Option<String>,
    #[serde(flatten)]
    pub member: Member,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AlbumSeed {
    pub instance: String,
    pub library: String,
    pub album_id: String,
    pub source_rev: String,
    pub member_digest: String,
    pub public_title: String,
    pub year: Option<u64>,
    pub flags: Vec<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AlbumTask {
    pub task_id: String,
    pub library: String,
    pub album_id: String,
    pub album_instance: String,
    pub source_rev: String,
    pub member_digest: String,
    pub fact_version: String,
    pub album_policy_version: String,
    pub seed: AlbumSeed,
    pub members: Vec<Member>,
    pub flags: Vec<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Task {
    Binding(Box<BindingTask>),
    Album(Box<AlbumTask>),
}

pub fn member_digest(members: &[Member]) -> Result<String> {
    let mut rows = members.iter().map(canonical).collect::<Result<Vec<_>>>()?;
    rows.sort();
    Ok(sha(rows.join(&b'\n')))
}
impl Member {
    fn validate(&self, identity: &Identity, album: Option<&str>) -> Result<String> {
        let doc = &self.doc;
        let song = &self.song;
        let mut evidence = doc.clone();
        evidence.aliases = vec![
            song.artist.clone(),
            song.album.clone(),
            song.catalog.clone(),
            song.artist_id.clone(),
            song.recording_id.clone(),
        ];
        wire::canonical(&[evidence]).map_err(|_| Error::Invalid)?;
        require(song.disc <= i64::MAX as u64 && song.track <= i64::MAX as u64)?;
        let (language, region) = song
            .locale
            .split_once('-')
            .map_or((song.locale.as_str(), None), |(lang, region)| {
                (lang, Some(region))
            });
        require(
            (2..=3).contains(&language.len())
                && language.bytes().all(|letter| letter.is_ascii_lowercase())
                && region.is_none_or(|part| {
                    part.len() == 2 && part.bytes().all(|letter| letter.is_ascii_uppercase())
                }),
        )?;
        require(
            song.authorized
                && !song.deleted
                && song.title == doc.name
                && song.duration_ms == doc.duration_ms
                && song.year == doc.year
                && (doc.version == Version::Unknown || song.version == doc.version)
                && doc
                    .mbid
                    .as_ref()
                    .is_none_or(|id| song.recording_id == format!("mb:recording:{id}")),
        )?;
        let mut edges = doc.edges.iter().filter(|edge| edge.role == EdgeRole::Album);
        require(match (edges.next(), album) {
            (None, None) => true,
            (Some(edge), Some(id)) => {
                edge.to.kind == Kind::Album && edge.to.id == id && edges.next().is_none()
            }
            _ => false,
        })?;
        let key = projection_key(&identity.source_instance, doc, &identity.kb_version)
            .map_err(|_| Error::Invalid)?;
        require(key.library == self.library && key.song == self.song_id)?;
        Ok(key.projection)
    }
}
impl Task {
    pub fn id(&self) -> &str {
        match self {
            Self::Binding(task) => &task.task_id,
            Self::Album(task) => &task.task_id,
        }
    }
    pub fn members(&self) -> &[Member] {
        match self {
            Self::Binding(task) => std::slice::from_ref(&task.member),
            Self::Album(task) => &task.members,
        }
    }
    fn seal(&mut self, identity: &Identity) -> Result<()> {
        match self {
            Self::Binding(task) => {
                require(
                    task.authorized
                        && !task.deleted
                        && task.isolation_state == "V"
                        && task.entity_instance == task.member.doc.instance
                        && task
                            .member_digest
                            .as_deref()
                            .is_none_or(|value| hex(value) && task.album_id.is_some()),
                )?;
                require(
                    task.member.validate(identity, task.album_id.as_deref())? == task.base_digest,
                )?;
            }
            Self::Album(task) => {
                let seed = &task.seed;
                require(
                    !task.members.is_empty()
                        && !task.album_instance.is_empty()
                        && !task.source_rev.is_empty()
                        && task.album_policy_version == "v4"
                        && !task.fact_version.is_empty()
                        && task.flags.is_empty()
                        && seed.flags.is_empty()
                        && seed.library == task.library
                        && seed.instance == identity.source_instance
                        && seed.album_id == task.album_id
                        && seed.source_rev == task.source_rev
                        && seed.member_digest == task.member_digest,
                )?;
                let mut evidence = task.members[0].doc.clone();
                evidence.name.clone_from(&seed.public_title);
                evidence.aliases = vec![
                    task.album_instance.clone(),
                    task.source_rev.clone(),
                    task.fact_version.clone(),
                ];
                wire::canonical(&[evidence]).map_err(|_| Error::Invalid)?;
                for member in &task.members {
                    require(member.library == task.library)?;
                    member.validate(identity, Some(&task.album_id))?;
                }
                require(member_digest(&task.members)? == task.member_digest)?;
            }
        }
        let mut body = serde_json::to_value(&*self)?;
        body.as_object_mut()
            .ok_or(Error::Invalid)?
            .remove("task_id");
        let expected = digest((identity, body))?;
        let id = match self {
            Self::Binding(task) => &mut task.task_id,
            Self::Album(task) => &mut task.task_id,
        };
        require(id.is_empty() || *id == expected)?;
        *id = expected;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shard {
    pub envelope: TaskEnvelope,
    pub tasks: Vec<Task>,
}
impl Shard {
    pub fn new(identity: Identity, mut tasks: Vec<Task>) -> Result<Self> {
        require(
            !tasks.is_empty()
                && [
                    identity.base_visible_seq.0,
                    identity.base_logical_revision.0,
                    identity.base_physical_revision.0,
                    identity.authorization_epoch.0,
                    identity.deletion_epoch.0,
                ]
                .into_iter()
                .all(|counter| counter <= i64::MAX as u64)
                && [
                    &identity.source_key,
                    &identity.base_generation,
                    &identity.policy_version,
                    &identity.kb_version,
                ]
                .iter()
                .all(|field| {
                    !field.is_empty() && field.len() <= 256 && !field.chars().any(char::is_control)
                })
                && [
                    &identity.owner_fingerprint,
                    &identity.kb_sha256,
                    &identity.rules_version,
                    &identity.norm_version,
                    &identity.alias_version,
                    &identity.base_bindings_sha256,
                ]
                .iter()
                .all(|field| hex(field)),
        )?;
        for task in &mut tasks {
            task.seal(&identity)?;
        }
        tasks.sort_by(|left, right| left.id().cmp(right.id()));
        tasks.dedup();
        let mut keys = HashSet::new();
        let mut albums = HashSet::new();
        for task in &tasks {
            if let Task::Album(album) = task {
                require(albums.insert((&album.library, &album.album_id)))?;
            }
            for member in task.members() {
                require(keys.insert((&member.library, &member.song_id)))?;
            }
        }
        let payload_sha256 = sha(Self::payload(&tasks)?);
        let mut envelope = TaskEnvelope {
            schema: "nd-search-binding-tasks/v1".into(),
            shard_id: payload_sha256.clone(),
            identity,
            task_count: tasks.len(),
            payload_sha256,
            task_digest: String::new(),
        };
        let mut body = serde_json::to_value(&envelope)?;
        body.as_object_mut()
            .ok_or(Error::Invalid)?
            .remove("task_digest");
        envelope.task_digest = digest(body)?;
        Ok(Self { envelope, tasks })
    }
    fn payload(tasks: &[Task]) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        for task in tasks {
            bytes.extend(canonical(task)?);
            bytes.push(b'\n');
        }
        Ok(bytes)
    }
}
