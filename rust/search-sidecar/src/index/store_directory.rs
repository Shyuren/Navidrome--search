//! Keep postings mmap-backed, but read stored document blocks by offset.
//! Scattered KB bindings can span almost every store page. Mapping those
//! pages into each open generation defeats the bounded projection cache.
use super::VerifiedFiles;
use std::{
    io,
    path::{Path, PathBuf},
    sync::Arc,
};
use tantivy::directory::{
    error::{DeleteError, LockError, OpenReadError, OpenWriteError},
    Advice, Directory, DirectoryLock, FileHandle, FileSlice, Lock, MmapDirectory, WatchCallback,
    WatchHandle, WritePtr,
};

#[derive(Clone, Debug)]
pub(super) struct StoreDirectory {
    root: PathBuf,
    inner: MmapDirectory,
    pinned: Option<Arc<VerifiedFiles>>,
}

impl StoreDirectory {
    fn resolve(&self, path: &Path) -> Result<PathBuf, OpenReadError> {
        match &self.pinned {
            Some(files) => files
                .file_path(path)
                .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_owned())),
            None => Ok(self.root.join(path)),
        }
    }
    pub(super) fn open(path: &Path) -> io::Result<Self> {
        let root = path.canonicalize()?;
        let inner =
            MmapDirectory::open_with_madvice(&root, Advice::Random).map_err(io::Error::other)?;
        Ok(Self {
            root,
            inner,
            pinned: None,
        })
    }

    pub(super) fn pinned(path: &Path, files: Arc<VerifiedFiles>) -> io::Result<Self> {
        files
            .check(path)
            .map_err(|_| io::Error::other("pinned index changed"))?;
        let root = files.directory_path();
        let inner =
            MmapDirectory::open_with_madvice(&root, Advice::Random).map_err(io::Error::other)?;
        files
            .check(path)
            .map_err(|_| io::Error::other("pinned index changed"))?;
        Ok(Self {
            root,
            inner,
            pinned: Some(files),
        })
    }
}

impl Directory for StoreDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let resolved = self.resolve(path)?;
        if path.extension().is_some_and(|ext| ext == "store") {
            // Hold the open file for the lifetime of the segment, including
            // readers pinned across deletion. ManagedDirectory checks footers.
            let file = FileSlice::open(&resolved).map_err(|err| {
                if err.kind() == io::ErrorKind::NotFound {
                    OpenReadError::FileDoesNotExist(path.to_owned())
                } else {
                    OpenReadError::wrap_io_error(err, path.to_owned())
                }
            })?;
            return Ok(Arc::new(file));
        }
        self.inner.get_file_handle(&resolved)
    }
    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        if self.pinned.is_some() {
            return Err(DeleteError::IoError {
                io_error: Arc::new(io::ErrorKind::PermissionDenied.into()),
                filepath: path.to_owned(),
            });
        }
        self.inner.delete(path)
    }
    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        match &self.pinned {
            Some(files) => Ok(files.file_path(path).is_some()),
            None => self.inner.exists(path),
        }
    }
    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        if self.pinned.is_some() {
            return Err(OpenWriteError::wrap_io_error(
                io::ErrorKind::PermissionDenied.into(),
                path.to_owned(),
            ));
        }
        self.inner.open_write(path)
    }
    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        if let Some(files) = &self.pinned {
            return files
                .read_pinned(path)
                .map_err(|err| OpenReadError::wrap_io_error(err, path.to_owned()))?
                .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_owned()));
        }
        self.inner.atomic_read(path)
    }
    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        if self.pinned.is_some() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.inner.atomic_write(path, data)
    }
    fn sync_directory(&self) -> io::Result<()> {
        self.inner.sync_directory()
    }
    fn acquire_lock(&self, lock: &Lock) -> Result<DirectoryLock, LockError> {
        // MmapDirectory canonicalizes its root. The staging directory may
        // have moved since open, so resolve locks via the live descriptor.
        self.inner.acquire_lock(&Lock {
            filepath: self.root.join(&lock.filepath),
            is_blocking: lock.is_blocking,
        })
    }
    fn watch(&self, callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.inner.watch(callback)
    }
}
