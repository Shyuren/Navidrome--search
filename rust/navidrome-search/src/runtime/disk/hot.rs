use super::*;
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

pub(super) struct Queue(PathBuf);

impl Queue {
    pub(super) fn new(root: &Path) -> Self {
        Self(root.join("delta"))
    }

    pub(super) fn next(&self) -> io::Result<Option<(PathBuf, Vec<u8>)>> {
        match fs::symlink_metadata(&self.0) {
            Ok(meta) if meta.is_dir() => (),
            Ok(_) => return Err(io::ErrorKind::InvalidData.into()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        }
        let mut next = None;
        for entry in fs::read_dir(&self.0)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let path = entry.path();
            if path.extension().is_some_and(|ext| ext == "json")
                && next.as_ref().is_none_or(|first| path < *first)
            {
                next = Some(path);
            }
        }
        let Some(path) = next else { return Ok(None) };
        let mut raw = Vec::new();
        File::open(&path)?
            .take((1 << 20) + 1)
            .read_to_end(&mut raw)?;
        Ok(Some((path, raw)))
    }

    pub(super) fn rejected(&self, raw: &[u8], record: bool) -> io::Result<bool> {
        let dir = self.0.join("rejected");
        if record {
            match fs::create_dir(&dir) {
                Ok(()) => (),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => (),
                Err(err) => return Err(err),
            }
        }
        match fs::symlink_metadata(&dir) {
            Ok(meta) if meta.is_dir() => (),
            Ok(_) => return Err(io::ErrorKind::InvalidData.into()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(err) => return Err(err),
        }
        let marker = dir.join(hash(raw));
        if !record {
            return Ok(marker.symlink_metadata().is_ok_and(|meta| meta.is_file()));
        }
        File::options().write(true).create_new(true).open(&marker)?;
        let mut markers = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                markers.push((entry.metadata()?.modified()?, entry.path()));
            }
        }
        markers.sort_unstable();
        let purge = markers.len().saturating_sub(32);
        for (_, path) in markers.into_iter().take(purge) {
            fs::remove_file(path)?;
        }
        Ok(true)
    }
}
