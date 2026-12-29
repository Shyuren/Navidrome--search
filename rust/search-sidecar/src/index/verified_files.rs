//! A checked Tantivy commit. Readers reopen pinned descriptors, never the names
//! that were used to find them. This also keeps mmap out of the checksum pass.
use super::{open_directory, Error, Index, StoreDirectory};

use std::{
    collections::BTreeMap,
    fs::{File, Metadata},
    io,
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, MetadataExt},
    },
    path::{Path, PathBuf},
    sync::Arc,
};
use tantivy::HasLen;

type Node = (u64, u64);

// StoreDirectory uses positional reads for .store, so retaining a small
// generation's verified pages in the OS cache does not raise mapped RSS.
const RETAINED_STORE_BYTES: u64 = 8 * 1024 * 1024;

fn extension(name: &str) -> Option<&std::ffi::OsStr> {
    Path::new(name).extension()
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Stamp {
    node: Node,
    len: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}
impl Stamp {
    fn of(m: Metadata) -> Result<Self, Error> {
        if !m.is_file() || m.nlink() != 1 {
            return Err(Error::Corrupt);
        }
        Ok(Self {
            node: (m.dev(), m.ino()),
            len: m.len(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        })
    }
}
fn bad(_: io::Error) -> Error {
    Error::Corrupt
}

fn open_member(root: &Path, name: &str, expected: Node) -> Result<(File, Stamp), Error> {
    if name.is_empty() || name == "." || name == ".." || name.contains('/') {
        return Err(Error::Corrupt);
    }
    let path = root.join(name);
    let stamp = Stamp::of(path.symlink_metadata().map_err(bad)?)?;
    let file = File::open(path).map_err(bad)?;
    if stamp.node != expected || Stamp::of(file.metadata().map_err(bad)?)? != stamp {
        return Err(Error::Corrupt);
    }
    Ok((file, stamp))
}

#[derive(Debug)]
pub(crate) struct VerifiedFiles {
    dir: File,
    node: Node,
    files: BTreeMap<String, (File, Stamp)>,
}
impl VerifiedFiles {
    pub(crate) fn directory_path(&self) -> PathBuf {
        fd_path(&self.dir)
    }
    pub(crate) fn pin(
        path: &Path,
        node: Node,
        expected: &BTreeMap<String, Node>,
    ) -> Result<Arc<Self>, Error> {
        let dir = File::open(path).map_err(bad)?;
        let md = dir.metadata().map_err(bad)?;
        if !md.is_dir() || (md.dev(), md.ino()) != node {
            return Err(Error::Corrupt);
        }
        let root = fd_path(&dir);
        let mut files = BTreeMap::new();
        for (name, expected) in expected {
            files.insert(name.clone(), open_member(&root, name, *expected)?);
        }
        let pinned = Arc::new(Self { dir, node, files });
        pinned.check(path)?;
        Ok(pinned)
    }

    pub(crate) fn check(&self, path: &Path) -> Result<(), Error> {
        let md = path.symlink_metadata().map_err(bad)?;
        if !md.is_dir() || (md.dev(), md.ino()) != self.node {
            return Err(Error::Corrupt);
        }
        let root = fd_path(&self.dir);
        for (name, (file, stamp)) in &self.files {
            if Stamp::of(root.join(name).symlink_metadata().map_err(bad)?)? != *stamp
                || Stamp::of(file.metadata().map_err(bad)?)? != *stamp
            {
                return Err(Error::Corrupt);
            }
        }
        Ok(())
    }

    pub(crate) fn file_path(&self, path: &Path) -> Option<PathBuf> {
        self.files.get(path.to_str()?).map(|(f, _)| fd_path(f))
    }

    pub(super) fn read_pinned(&self, path: &Path) -> io::Result<Option<Vec<u8>>> {
        let Some((file, stamp)) = path.to_str().and_then(|name| self.files.get(name)) else {
            return Ok(None);
        };
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        let check = || {
            if Stamp::of(file.metadata()?).map_err(|_| invalid())? == *stamp {
                Ok(())
            } else {
                Err(invalid())
            }
        };
        check()?;
        let mut bytes = vec![0; usize::try_from(stamp.len).map_err(|_| invalid())?];
        file.read_exact_at(&mut bytes, 0)?;
        check()?;
        Ok(Some(bytes))
    }

    pub(crate) fn verify_cold_member(
        &self,
        name: &str,
        node: Node,
        verify: impl FnOnce(&Path) -> Result<(), Error>,
    ) -> Result<Stamp, Error> {
        let (file, stamp) = open_member(&self.directory_path(), name, node)?;
        let result = verify(&fd_path(&file));
        discard(&file);
        result?;
        if Stamp::of(file.metadata().map_err(bad)?)? != stamp {
            return Err(Error::Corrupt);
        }
        self.check_member(name, &stamp)?;
        Ok(stamp)
    }

    pub(crate) fn check_member(&self, name: &str, stamp: &Stamp) -> Result<(), Error> {
        if Stamp::of(
            self.directory_path()
                .join(name)
                .symlink_metadata()
                .map_err(bad)?,
        )? != *stamp
        {
            return Err(Error::Corrupt);
        }
        Ok(())
    }

    pub(crate) fn open(self: &Arc<Self>, path: &Path) -> Result<Index, Error> {
        open_directory(StoreDirectory::pinned(path, self.clone()).map_err(bad)?)
    }

    pub(crate) fn check_crc(&self, index: &Index, meta: &tantivy::IndexMeta) -> Result<(), Error> {
        let managed = index.directory().list_managed_files();
        let mut buf = vec![0; 256 * 1024];
        for path in meta
            .segments
            .iter()
            .flat_map(|segment| segment.list_files())
        {
            // Preserve Tantivy's coverage and also check present active files
            // even if a damaged managed-file list omits them.
            match self.files.get(path.to_str().ok_or(Error::Corrupt)?) {
                Some((file, stamp)) => {
                    checksum(file, stamp.len, &mut buf).map_err(bad)?;
                }
                None if managed.contains(&path) => return Err(Error::Corrupt),
                None => (),
            }
        }
        Ok(())
    }

    pub(crate) fn cool(&self) {
        let store_bytes = self
            .files
            .iter()
            .filter(|(name, _)| extension(name).is_some_and(|ext| ext == "store"))
            .fold(0u64, |total, (_, (_, stamp))| {
                total.saturating_add(stamp.len)
            });
        for (name, (file, _)) in &self.files {
            if extension(name).is_some_and(|ext| {
                if ext == "store" {
                    store_bytes > RETAINED_STORE_BYTES
                } else {
                    ["term", "idx", "pos", "fast", "fieldnorm", "del"]
                        .iter()
                        .any(|e| ext == *e)
                }
            }) {
                discard(file);
            }
        }
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        {
            unsafe extern "C" {
                fn malloc_trim(pad: usize) -> std::ffi::c_int;
            }
            // No scratch allocations or verification mappings remain live.
            unsafe { malloc_trim(0) };
        }
    }
}

fn fd_path(file: &File) -> PathBuf {
    #[cfg(target_os = "linux")]
    let root = "/proc/self/fd";
    #[cfg(not(target_os = "linux"))]
    let root = "/dev/fd";
    Path::new(root).join(file.as_raw_fd().to_string())
}

fn discard(file: &File) {
    #[cfg(target_os = "linux")]
    {
        unsafe extern "C" {
            fn posix_fadvise(
                fd: std::ffi::c_int,
                offset: std::ffi::c_long,
                len: std::ffi::c_long,
                advice: std::ffi::c_int,
            ) -> std::ffi::c_int;
        }
        #[cfg(target_arch = "s390x")]
        const DONTNEED: std::ffi::c_int = 6;
        #[cfg(not(target_arch = "s390x"))]
        const DONTNEED: std::ffi::c_int = 4;
        // An advisory failure cannot change the integrity decision.
        unsafe { posix_fadvise(file.as_raw_fd(), 0, 0, DONTNEED) };
    }
    #[cfg(not(target_os = "linux"))]
    let _ = file;
}

fn checksum(file: &File, len: u64, buf: &mut [u8]) -> io::Result<()> {
    use tantivy::directory::{footer::Footer, FileSlice};
    let invalid = || io::Error::from(io::ErrorKind::InvalidData);
    if len < 8 {
        return Err(invalid());
    }
    let (footer, body) = Footer::extract_footer(FileSlice::open(&fd_path(file))?)?;
    footer.is_compatible().map_err(|_| invalid())?;
    let body = body.len() as u64;
    let mut remaining = body;
    let mut crc = !0;
    while remaining != 0 {
        let n = remaining.min(buf.len() as u64) as usize;
        file.read_exact_at(&mut buf[..n], body - remaining)?;
        crc = update_crc(crc, &buf[..n]);
        remaining -= n as u64;
    }
    // extract_footer checks the trailer magic and length, but compatibility
    // ignores the writer's semver. Match every byte the locked writer emits,
    // including the exact JSON representation and the recomputed body CRC.
    let expected = serde_json::to_vec(&Footer {
        version: tantivy::version().clone(),
        crc: !crc,
    })?;
    if len != body + expected.len() as u64 + 8 {
        return Err(invalid());
    }
    file.read_exact_at(&mut buf[..expected.len()], body)?;
    if buf[..expected.len()] != expected {
        return Err(invalid());
    }
    Ok(())
}

// Reflected IEEE CRC32, slicing by eight. Keep the buffer and tables bounded.
static CRC: [[u32; 256]; 8] = {
    let mut table = [[0; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut bit = 0;
        while bit < 8 {
            c = (c >> 1) ^ ((c & 1) * 0xedb8_8320);
            bit += 1;
        }
        table[0][i] = c;
        i += 1;
    }
    let mut layer = 1;
    while layer < 8 {
        i = 0;
        while i < 256 {
            let c = table[layer - 1][i];
            table[layer][i] = (c >> 8) ^ table[0][(c & 255) as usize];
            i += 1;
        }
        layer += 1;
    }
    table
};
fn update_crc(mut crc: u32, bytes: &[u8]) -> u32 {
    let (words, tail) = bytes.as_chunks::<8>();
    for word in words {
        let a = (crc ^ u32::from_le_bytes(word[..4].try_into().unwrap())).to_le_bytes();
        crc = CRC[7][a[0] as usize]
            ^ CRC[6][a[1] as usize]
            ^ CRC[5][a[2] as usize]
            ^ CRC[4][a[3] as usize]
            ^ CRC[3][word[4] as usize]
            ^ CRC[2][word[5] as usize]
            ^ CRC[1][word[6] as usize]
            ^ CRC[0][word[7] as usize];
    }
    for &b in tail {
        crc = (crc >> 8) ^ CRC[0][((crc as u8) ^ b) as usize];
    }
    crc
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Seek, SeekFrom, Write};
    use tantivy::directory::{Directory, ManagedDirectory, MmapDirectory, TerminatingWrite};

    #[test]
    fn checksum_leaves_pinned_descriptor_offset_unchanged() {
        let dir = MmapDirectory::create_from_tempdir().unwrap();
        let managed = ManagedDirectory::wrap(Box::new(dir.clone())).unwrap();
        let path = Path::new("sample.store");
        let mut writer = managed.open_write(path).unwrap();
        writer.write_all(&[42; 513]).unwrap();
        writer.terminate().unwrap();
        let mapping = dir.get_file_handle(path).unwrap();
        let file = File::open(&dir.get_cache_info().mmapped[0]).unwrap();
        drop(mapping);
        let len = file.metadata().unwrap().len();
        let mut cursor = &file;
        cursor.seek(SeekFrom::Start(3)).unwrap();
        checksum(&file, len, &mut [0; 256]).unwrap();
        assert_eq!(cursor.stream_position().unwrap(), 3);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..16 {
                        checksum(&file, len, &mut [0; 256]).unwrap();
                    }
                });
            }
        });
        assert_eq!(cursor.stream_position().unwrap(), 3);
    }
}
