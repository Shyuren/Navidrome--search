use super::*;
use sha2::{Digest, Sha256};
use std::io::{self, BufRead, BufReader, BufWriter, Read};

const BLOCK: usize = 65536;

struct Hashing<T>(T, Sha256);
impl<T: Write> Write for Hashing<T> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let n = self.0.write(data)?;
        self.1.update(&data[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}
impl<T: Read> Read for Hashing<T> {
    fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read(data)?;
        self.1.update(&data[..n]);
        Ok(n)
    }
}
fn encode(output: impl Write, value: &impl Serialize) -> Result<String> {
    let mut writer = BufWriter::with_capacity(BLOCK, Hashing(output, Sha256::new()));
    serde_json::to_writer(&mut writer, value)?;
    writer.flush()?;
    Ok(format!(
        "{:x}",
        writer
            .into_inner()
            .map_err(|e| e.into_error())?
            .1
            .finalize()
    ))
}
impl PublishAuthority {
    pub(super) fn save_json(&self, value: &impl Serialize) -> Result<String> {
        let tmp = self.root.join(".writing");
        if tmp.try_exists()? {
            fs::remove_file(&tmp)?;
        }
        let file = File::create_new(&tmp)?;
        let id = encode(&file, value)?;
        file.sync_all()?;
        fs::rename(tmp, self.root.join(&id))?;
        File::open(&self.root)?.sync_all()?;
        Ok(id)
    }
}
struct Compare(BufReader<File>);
impl Write for Compare {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let actual = self.0.fill_buf()?;
        let n = actual.len().min(bytes.len());
        if n == 0 || actual[..n] != bytes[..n] {
            return Err(io::ErrorKind::InvalidData.into());
        }
        self.0.consume(n);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn open(root: &Path, id: &str) -> Result<File> {
    ensure(id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()))?;
    Ok(File::open(root.join(id))?)
}
// Only these two disk readers can mint a proof. The control gate binds it
// to the pending manifest again before Finish and activation.
pub(crate) struct VerifiedShadow(String, Option<Vec<u8>>);
impl VerifiedShadow {
    pub(super) fn inline(&self) -> Option<&str> {
        std::str::from_utf8(self.1.as_deref()?).ok()
    }
}
impl journal::ShadowProof for VerifiedShadow {
    fn matches(&self, id: &str) -> bool {
        self.0 == id
    }
}
pub(super) fn verify(root: &Path, id: &str, value: &impl Serialize) -> Result<VerifiedShadow> {
    let mut disk = Compare(BufReader::with_capacity(BLOCK, open(root, id)?));
    let digest = encode(&mut disk, value)?;
    ensure(disk.0.fill_buf()?.is_empty() && digest == id)?;
    Ok(VerifiedShadow(digest, None))
}
pub(super) fn load(root: &Path, id: &str) -> Result<(Checkpoint, VerifiedShadow)> {
    // Avoid per-byte reader dispatch on the lease acquisition path. Bound
    // the extra buffer even if the file grows after the metadata check.
    const INLINE_LIMIT: u64 = 1024 * 1024;
    let file = open(root, id)?;
    let len = file.metadata()?.len();
    if len <= INLINE_LIMIT {
        let mut bytes = Vec::with_capacity(len as usize + 1);
        file.take(len + 1).read_to_end(&mut bytes)?;
        ensure(bytes.len() as u64 == len && hash(&bytes) == id)?;
        return Ok((
            serde_json::from_slice(&bytes)?,
            VerifiedShadow(id.to_owned(), Some(bytes)),
        ));
    }
    let mut disk = BufReader::with_capacity(BLOCK, Hashing(file, Sha256::new()));
    let cp = serde_json::from_reader(&mut disk)?;
    let digest = format!("{:x}", disk.into_inner().1.finalize());
    ensure(digest == id)?;
    Ok((cp, VerifiedShadow(digest, None)))
}
