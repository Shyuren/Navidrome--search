use super::*;
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

pub struct TaskQueue(PathBuf);
impl TaskQueue {
    pub fn open(path: &Path) -> Result<Self> {
        if !path.try_exists()? {
            DirBuilder::new().mode(0o700).create(path)?;
            File::open(path.parent().ok_or(Error::Invalid)?)?.sync_all()?;
        }
        let stat = path.symlink_metadata()?;
        require(stat.is_dir() && stat.mode() & 0o077 == 0 && path.canonicalize()? == path)?;
        Ok(Self(path.into()))
    }
    pub fn pending(&self) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        for item in fs::read_dir(&self.0)? {
            let name = item?.file_name();
            if let Some(id) = name.to_str().and_then(|name| name.strip_suffix(".jsonl")) {
                require(hex(id))?;
                ids.push(id.to_owned());
            }
        }
        ids.sort();
        Ok(ids)
    }
    pub fn enqueue(&self, identity: Identity, tasks: Vec<Task>) -> Result<Shard> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let shard = Shard::new(identity, tasks)?;
        let id = &shard.envelope.task_digest;
        let target = self.0.join(format!("{id}.jsonl"));
        if target.try_exists()? {
            return self.load(id);
        }
        let temp = self.0.join(format!(
            ".{id}.{}.{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)?;
        let result = (|| -> Result<()> {
            file.write_all(&shard.bytes()?)?;
            file.sync_all()?;
            fs::rename(&temp, target)?;
            File::open(&self.0)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(temp);
        }
        result?;
        Ok(shard)
    }
    pub fn load(&self, id: &str) -> Result<Shard> {
        require(hex(id))?;
        let path = self.0.join(format!("{id}.jsonl"));
        let stat = path.symlink_metadata()?;
        require(stat.is_file() && stat.mode() & 0o077 == 0)?;
        let bytes = fs::read(path)?;
        let mut lines = bytes
            .strip_suffix(b"\n")
            .ok_or(Error::Invalid)?
            .split(|byte| *byte == b'\n');
        let envelope: TaskEnvelope = serde_json::from_slice(lines.next().ok_or(Error::Invalid)?)?;
        let tasks = lines
            .map(serde_json::from_slice)
            .collect::<serde_json::Result<Vec<Task>>>()?;
        let shard = Shard::new(envelope.identity, tasks)?;
        require(shard.envelope.task_digest == id && shard.bytes()? == bytes)?;
        Ok(shard)
    }
}
impl Shard {
    fn bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = canonical(&self.envelope)?;
        bytes.push(b'\n');
        bytes.extend(Self::payload(&self.tasks)?);
        Ok(bytes)
    }
}
