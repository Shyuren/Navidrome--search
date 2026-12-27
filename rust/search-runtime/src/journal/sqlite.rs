use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::path::Path;
use std::ptr::{null, null_mut};
type Handle = *mut c_void;
unsafe extern "C" {
    fn sqlite3_open_v2(
        path: *const c_char,
        db: *mut Handle,
        flags: c_int,
        vfs: *const c_char,
    ) -> c_int;
    fn sqlite3_close(db: Handle) -> c_int;
    fn sqlite3_prepare_v2(
        db: Handle,
        sql: *const c_char,
        len: c_int,
        stmt: *mut Handle,
        tail: *mut *const c_char,
    ) -> c_int;
    fn sqlite3_step(stmt: Handle) -> c_int;
    fn sqlite3_column_count(stmt: Handle) -> c_int;
    fn sqlite3_column_text(stmt: Handle, i: c_int) -> *const u8;
    fn sqlite3_column_bytes(stmt: Handle, i: c_int) -> c_int;
    fn sqlite3_finalize(stmt: Handle) -> c_int;
}
pub(super) struct Connection(Handle);
struct Statement(Handle);
impl Drop for Connection {
    fn drop(&mut self) {
        // SAFETY: sole owner, statements are scoped inside rows.
        unsafe {
            sqlite3_close(self.0);
        }
    }
}
impl Drop for Statement {
    fn drop(&mut self) {
        // SAFETY: sole owner of a successfully prepared statement.
        unsafe {
            sqlite3_finalize(self.0);
        }
    }
}
impl Connection {
    fn open(path: &CStr, flags: c_int) -> Option<Self> {
        let mut raw = null_mut();
        // SAFETY: terminated path, valid out pointer, default VFS.
        let rc = unsafe { sqlite3_open_v2(path.as_ptr(), &mut raw, flags, null()) };
        if raw.is_null() {
            return None;
        }
        let db = Self(raw);
        (rc == 0).then_some(db)
    }
    pub(super) fn rows<const N: usize>(
        &self,
        sql: &CStr,
        mut accept: impl FnMut([String; N]),
    ) -> Option<()> {
        let mut raw = null_mut();
        // SAFETY: connection outlives statement, SQLite reads to the CStr terminator.
        if unsafe { sqlite3_prepare_v2(self.0, sql.as_ptr(), -1, &mut raw, null_mut()) } != 0
            || raw.is_null()
        {
            return None;
        }
        let stmt = Statement(raw);
        // SAFETY: statement is live throughout iteration.
        if unsafe { sqlite3_column_count(stmt.0) } != N as i32 {
            return None;
        }
        loop {
            match unsafe { sqlite3_step(stmt.0) } {
                101 => return Some(()), // DONE
                100 => {}               // ROW
                _ => return None,
            }
            let mut row = std::array::from_fn(|_| String::new());
            for (i, value) in row.iter_mut().enumerate() {
                // SAFETY: in-range column of current row. Copy UTF-8 before next step.
                unsafe {
                    let p = sqlite3_column_text(stmt.0, i as i32);
                    if p.is_null() {
                        return None;
                    }
                    let n = usize::try_from(sqlite3_column_bytes(stmt.0, i as i32)).ok()?;
                    *value = std::str::from_utf8(std::slice::from_raw_parts(p, n))
                        .ok()?
                        .to_owned();
                }
            }
            accept(row);
        }
    }
    fn execute(&self, sql: &str) -> Result<()> {
        self.rows(
            &CString::new(sql).map_err(|_| Invalid)?,
            |_: [String; 0]| {},
        )
        .ok_or(Invalid)
    }
}
use super::*;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;

pub(super) fn random() -> Result<String> {
    let mut b = [0; 32];
    File::open("/dev/urandom")?.read_exact(&mut b)?;
    Ok(search_sidecar::wire::hex(&b))
}
fn identity(path: &Path) -> Result<(u64, u64)> {
    ensure(path.canonicalize()?.as_os_str() == path.as_os_str())?;
    let m = path.symlink_metadata()?;
    ensure(m.is_dir() || m.is_file() && m.nlink() == 1)?;
    Ok((m.dev(), m.ino()))
}

struct DirectoryLock(File);

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        // Linux File::open sets O_CLOEXEC, but a forked child still shares the
        // open file description until exec. Release flock before closing our fd.
        let _ = self.0.unlock();
    }
}

/// The directory itself is locked. Removing a lock file cannot grant a second owner.
pub struct OwnerLease {
    _lock: DirectoryLock,
    path: PathBuf,
    ids: [(u64, u64); 3],
    token: String,
}
impl OwnerLease {
    pub(super) fn acquire(path: &Path, create: bool) -> Result<Self> {
        let path = std::path::absolute(path)?;
        let dir = identity(&path)?;
        let lock = File::open(&path)?;
        lock.try_lock().map_err(|_| Invalid)?;
        let lock = DirectoryLock(lock);
        let marker = path.join(".initialized");
        let db = path.join("journal.db");
        if create {
            ensure(path.read_dir()?.next().is_none())?;
            let mut file = File::create_new(&marker)?;
            file.write_all(random()?.as_bytes())?;
            file.sync_all()?;
            File::create_new(&db)?.sync_all()?;
            lock.0.sync_all()?;
        }
        let ids = [dir, identity(&marker)?, identity(&db)?];
        let token = fs::read_to_string(marker)?;
        ensure(is_digest(&token))?;
        let lease = Self {
            _lock: lock,
            path,
            ids,
            token,
        };
        lease.check()?;
        Ok(lease)
    }
    pub(crate) fn check(&self) -> Result<()> {
        for (name, id) in ["", ".initialized", "journal.db"].iter().zip(self.ids) {
            let p = if name.is_empty() {
                self.path.clone()
            } else {
                self.path.join(name)
            };
            ensure(identity(&p)? == id)?;
        }
        ensure(fs::read_to_string(self.path.join(".initialized"))? == self.token)?;
        for name in ["journal.db-wal", "journal.db-shm"] {
            ensure(
                self.path
                    .join(name)
                    .symlink_metadata()
                    .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound),
            )?;
        }
        let rollback = self.path.join("journal.db-journal");
        if rollback.symlink_metadata().is_ok() {
            identity(&rollback)?;
        }
        Ok(())
    }
    fn connect(&self) -> Result<Connection> {
        self.check()?;
        let path = self.path.join("journal.db");
        let path = CString::new(path.as_os_str().as_encoded_bytes()).map_err(|_| Invalid)?;
        let db = Connection::open(&path, 2 | 0x01000000).ok_or(Invalid)?; // READWRITE | NOFOLLOW
        db.execute("PRAGMA synchronous=FULL")?;
        db.execute("PRAGMA trusted_schema=OFF")?;
        Ok(db)
    }
    pub(super) fn load(&self, create: bool) -> Result<(Vec<Record>, String)> {
        let db = self.connect()?;
        if create {
            db.execute("CREATE TABLE head(id INTEGER PRIMARY KEY CHECK(id=1), n INTEGER NOT NULL, digest TEXT NOT NULL)")?;
            db.execute("CREATE TABLE source_fence(source_instance TEXT NOT NULL,library INTEGER NOT NULL,kind TEXT NOT NULL,entity_id TEXT NOT NULL,entity_instance TEXT NOT NULL,source_delete_seq INTEGER NOT NULL,deletion_epoch INTEGER NOT NULL,ever_public INTEGER NOT NULL,PRIMARY KEY(source_instance,library,kind,entity_id,entity_instance)) WITHOUT ROWID")?;
            db.execute("CREATE TABLE journal(seq INTEGER PRIMARY KEY, body BLOB NOT NULL, digest TEXT NOT NULL)")?;
            db.execute("CREATE TABLE routing(id INTEGER PRIMARY KEY CHECK(id=1),epoch INTEGER,backend TEXT,blocked INTEGER)")?;
        }
        let mut rows = Vec::new();
        db.rows(
            c"SELECT seq,body,digest FROM journal ORDER BY seq",
            |r: [String; 3]| rows.push(r),
        )
        .ok_or(Invalid)?;
        let mut chain = self.token.clone();
        let mut records = Vec::new();
        for [seq, body, digest] in rows {
            ensure(
                seq == records.len().to_string()
                    && digest == hash([chain.as_str(), body.as_str()].concat().as_bytes()),
            )?;
            chain = digest;
            records.push(serde_json::from_str(&body)?);
        }
        let mut routing = Vec::new();
        db.rows(
            c"SELECT id,epoch,backend,blocked FROM routing",
            |r: [String; 4]| routing.push(r),
        )
        .ok_or(Invalid)?;
        if create {
            ensure(routing.is_empty() && records.is_empty())?;
        } else {
            Self::check_head(&db, records.len(), &chain)?;
            let last = records
                .iter()
                .rev()
                .find_map(|r| {
                    if let Record::Route(v) = r {
                        Some(v)
                    } else {
                        None
                    }
                })
                .ok_or(Invalid)?;
            ensure(
                routing
                    == [[
                        "1".into(),
                        last.epoch.0.to_string(),
                        last.backend.clone(),
                        u8::from(last.blocked).to_string(),
                    ]],
            )?;
        }
        self.check()?;
        Ok((records, chain))
    }
    fn check_head(db: &Connection, n: usize, chain: &str) -> Result<()> {
        let mut head = Vec::new();
        db.rows(c"SELECT n,digest FROM head", |r: [String; 2]| head.push(r))
            .ok_or(Invalid)?;
        ensure(head == [[n.to_string(), chain.to_owned()]])
    }
    pub(super) fn verify_fences(&self, expected: &Tombstones) -> Result<()> {
        let db = self.connect()?;
        let mut rows = Vec::new();
        db.rows(c"SELECT source_instance,library,kind,entity_id,entity_instance,source_delete_seq,deletion_epoch,ever_public FROM source_fence",|r:[String;8]|rows.push(r)).ok_or(Invalid)?;
        let mut wanted = expected.rows();
        rows.sort();
        wanted.sort();
        ensure(rows == wanted)
    }
    pub(super) fn append(
        &self,
        n: usize,
        chain: &str,
        r: &Record,
        changes: &[SourceFence],
        epoch: DeletionEpoch,
    ) -> Result<String> {
        let body = serde_json::to_string(r)?;
        let digest = hash([chain, &body].concat().as_bytes());
        let db = self.connect()?;
        db.execute("BEGIN IMMEDIATE")?;
        if n > 0 {
            Self::check_head(&db, n, chain)?;
        }
        db.execute(&format!("REPLACE INTO head VALUES(1,{},'{digest}')", n + 1))?;
        for change in changes {
            let row = change
                .row(epoch)
                .map(|s| format!("'{}'", s.replace('\'', "''")));
            db.execute(&format!(
                "REPLACE INTO source_fence VALUES({})",
                row.join(",")
            ))?;
        }
        db.execute(&format!(
            "INSERT INTO journal VALUES({n},CAST('{}' AS BLOB),'{digest}')",
            body.replace('\'', "''")
        ))?;
        if let Record::Route(v) = r {
            db.execute(&format!(
                "REPLACE INTO routing VALUES(1,{},'{}',{})",
                v.epoch.0,
                v.backend.replace('\'', "''"),
                u8::from(v.blocked)
            ))?;
        }
        db.execute("COMMIT")?;
        self.check()?;
        Ok(digest)
    }
}

#[cfg(test)]
impl OwnerLease {
    pub(crate) fn truncate_tail(&self) {
        self.connect()
            .unwrap()
            .execute("DELETE FROM journal WHERE seq=(SELECT max(seq) FROM journal)")
            .unwrap();
    }
}
