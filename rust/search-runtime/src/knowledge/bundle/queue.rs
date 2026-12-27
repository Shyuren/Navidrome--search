use super::*;
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

pub struct TaskQueue {
    path: PathBuf,
    max_pending: usize,
    max_retries: u32,
    rejected: AtomicU64,
    exhausted: AtomicU64,
}
impl TaskQueue {
    pub fn open(path: &Path) -> Result<Self> {
        Self::with_limits(path, 256, 3)
    }
    pub fn with_limits(path: &Path, max_pending: usize, max_retries: u32) -> Result<Self> {
        if !path.try_exists()? {
            DirBuilder::new().mode(0o700).create(path)?;
            File::open(path.parent().ok_or(Error::Invalid)?)?.sync_all()?;
        }
        let stat = path.symlink_metadata()?;
        require(stat.is_dir() && stat.mode() & 0o077 == 0 && path.canonicalize()? == path)?;
        Ok(Self {
            path: path.into(),
            max_pending,
            max_retries,
            rejected: AtomicU64::new(0),
            exhausted: AtomicU64::new(0),
        })
    }
    pub fn rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }
    pub fn exhausted(&self) -> u64 {
        self.exhausted.load(Ordering::Relaxed)
    }
    fn try_writer(&self) -> Result<File> {
        let directory = File::open(&self.path)?;
        match directory.try_lock() {
            Ok(()) => Ok(directory),
            Err(std::fs::TryLockError::WouldBlock) => Err(Error::QueueBusy),
            Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
        }
    }
    pub fn pending(&self) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        for item in fs::read_dir(&self.path)? {
            let name = item?.file_name();
            if let Some(id) = name.to_str().and_then(|name| name.strip_suffix(".jsonl")) {
                require(hex(id))?;
                if ids.len() >= self.max_pending {
                    return Err(Error::QueueFull);
                }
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
        let directory = self.try_writer()?;
        let target = self.path.join(format!("{id}.jsonl"));
        if target.try_exists()? {
            return self.load(id);
        }
        match self.pending() {
            Ok(ids) if ids.len() < self.max_pending => (),
            Ok(_) | Err(Error::QueueFull) => {
                self.rejected.fetch_add(1, Ordering::Relaxed);
                return Err(Error::QueueFull);
            }
            Err(error) => return Err(error),
        }
        let temp = self.path.join(format!(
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
            directory.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(temp);
        }
        result?;
        Ok(shard)
    }
    pub fn acknowledge(&self, id: &str) -> Result<()> {
        require(hex(id))?;
        let directory = self.try_writer()?;
        self.retire(&directory, id)
    }
    fn retire(&self, directory: &File, id: &str) -> Result<()> {
        fs::remove_file(self.path.join(format!("{id}.jsonl")))?;
        directory.sync_all()?;
        match fs::remove_file(self.path.join(format!("{id}.retries"))) {
            Ok(()) => directory.sync_all()?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }
    pub fn record_failure(&self, id: &str) -> Result<bool> {
        require(hex(id))?;
        let directory = self.try_writer()?;
        let target = self.path.join(format!("{id}.jsonl"));
        require(target.symlink_metadata()?.is_file())?;
        let retries = self.path.join(format!("{id}.retries"));
        let count = match retries.symlink_metadata() {
            Ok(stat) => {
                require(stat.is_file() && stat.nlink() == 1)?;
                stat.len()
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error.into()),
        };
        if count >= u64::from(self.max_retries) {
            self.retire(&directory, id)?;
            self.exhausted.fetch_add(1, Ordering::Relaxed);
            return Ok(false);
        }
        let mut marker = OpenOptions::new()
            .append(true)
            .create(true)
            .mode(0o600)
            .open(retries)?;
        marker.write_all(b"1")?;
        marker.sync_all()?;
        directory.sync_all()?;
        Ok(true)
    }
    pub fn load(&self, id: &str) -> Result<Shard> {
        require(hex(id))?;
        let path = self.path.join(format!("{id}.jsonl"));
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
