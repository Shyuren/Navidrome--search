//! Private, single-threaded SQLite binding to the sidecar's bundled library.
//! Statements never escape query(), including on errors.
use super::{Error, Result};
use std::{
    ffi::{c_char, c_int, c_void, CStr, CString},
    path::Path,
    ptr::{null, null_mut},
};
type Handle = *mut c_void;
type Authorizer = unsafe extern "C" fn(
    Handle,
    c_int,
    *const c_char,
    *const c_char,
    *const c_char,
    *const c_char,
) -> c_int;
unsafe extern "C" {
    fn sqlite3_open_v2(
        path: *const c_char,
        db: *mut Handle,
        flags: c_int,
        vfs: *const c_char,
    ) -> c_int;
    fn sqlite3_blob_open(
        db: Handle,
        schema: *const c_char,
        table: *const c_char,
        column: *const c_char,
        row: i64,
        write: c_int,
        blob: *mut Handle,
    ) -> c_int;
    fn sqlite3_blob_read(blob: Handle, buf: Handle, n: c_int, offset: c_int) -> c_int;
    fn sqlite3_blob_bytes(blob: Handle) -> c_int;
    fn sqlite3_blob_close(blob: Handle) -> c_int;
    fn sqlite3_close(db: Handle) -> c_int;
    fn sqlite3_prepare_v2(
        db: Handle,
        sql: *const c_char,
        n: c_int,
        stmt: *mut Handle,
        tail: *mut *const c_char,
    ) -> c_int;
    fn sqlite3_bind_text(
        stmt: Handle,
        index: c_int,
        data: *const c_char,
        len: c_int,
        free: Option<unsafe extern "C" fn(Handle)>,
    ) -> c_int;
    fn sqlite3_step(stmt: Handle) -> c_int;
    fn sqlite3_column_count(stmt: Handle) -> c_int;
    fn sqlite3_column_text(stmt: Handle, i: c_int) -> *const u8;
    fn sqlite3_column_bytes(stmt: Handle, i: c_int) -> c_int;
    fn sqlite3_finalize(stmt: Handle) -> c_int;
    fn sqlite3_set_authorizer(db: Handle, callback: Authorizer, data: Handle) -> c_int;
    fn sqlite3_db_readonly(db: Handle, name: *const c_char) -> c_int;
}
pub(crate) struct Db(Handle);
struct Statement(Handle);
impl Drop for Db {
    fn drop(&mut self) {
        // SAFETY: all statements have already been finalized.
        unsafe {
            sqlite3_close(self.0);
        }
    }
}
impl Drop for Statement {
    fn drop(&mut self) {
        // SAFETY: uniquely owned prepared statement.
        unsafe {
            sqlite3_finalize(self.0);
        }
    }
}
unsafe extern "C" fn authorize(
    _: Handle,
    op: c_int,
    a: *const c_char,
    b: *const c_char,
    _: *const c_char,
    origin: *const c_char,
) -> c_int {
    // SAFETY: SQLite supplies nullable, terminated names valid during this callback.
    let name = |p: *const c_char| {
        if p.is_null() {
            &[][..]
        } else {
            unsafe { CStr::from_ptr(p) }.to_bytes()
        }
    };
    let allowed = origin.is_null()
        && match op {
            21 => true, // SELECT
            20 => match name(a) {
                // READ
                b"media_file" | b"album" | b"artist" => {
                    matches!(name(b), b"id" | b"updated_at" | b"")
                }
                b"property" => matches!(name(b), b"key" | b"value"),
                b"library" => name(b) == b"id",
                _ => false,
            },
            19 => {
                matches!(name(a), b"data_version" | b"query_only" | b"journal_mode") && b.is_null()
                    || matches!(name(a), b"index_list" | b"index_info")
            }
            31 => matches!(name(b), b"count" | b"min" | b"max"),
            _ => false,
        };
    i32::from(!allowed)
}
impl Db {
    pub(crate) fn sealed(path: &Path) -> Result<Self> {
        use std::fmt::Write;
        let mut uri = String::from("file:");
        for byte in path.as_os_str().as_encoded_bytes() {
            write!(uri, "%{byte:02X}").unwrap();
        }
        uri.push_str("?mode=ro&immutable=1");
        let db = Self::connect(Path::new(&uri), 65)?;
        db.query("PRAGMA trusted_schema=OFF", &[])?;
        db.query("PRAGMA query_only=ON", &[])?;
        db.query("BEGIN", &[])?;
        Ok(db)
    }
    pub(crate) fn open(path: &Path, readonly: bool) -> Result<Self> {
        let db = Self::connect(path, if readonly { 1 } else { 6 })?;
        let raw = db.0;
        if readonly {
            db.query("PRAGMA query_only=ON", &[])?;
            db.query("PRAGMA trusted_schema=OFF", &[])?;
            // SAFETY: live connection and static callback with no context.
            if unsafe {
                sqlite3_db_readonly(raw, c"main".as_ptr()) != 1
                    || sqlite3_set_authorizer(raw, authorize, null_mut()) != 0
            } || db.one("PRAGMA query_only")? != "1"
                || db.one("PRAGMA journal_mode")? != "wal"
            {
                return Err(Error::Storage);
            }
        }
        Ok(db)
    }
    fn connect(path: &Path, flags: c_int) -> Result<Self> {
        let path = CString::new(path.as_os_str().as_encoded_bytes()).map_err(|_| Error::Storage)?;
        let mut raw = null_mut();
        let rc = unsafe { sqlite3_open_v2(path.as_ptr(), &mut raw, flags, null()) };
        if raw.is_null() {
            return Err(Error::Storage);
        }
        let db = Self(raw);
        if rc != 0 {
            return Err(Error::Storage);
        }
        Ok(db)
    }
    // Compare the durable baseline to the verified Shadow without materializing
    // another JSON string or even a full SQLite result column.
    pub(super) fn baseline_hash(&self) -> Result<String> {
        use sha2::{Digest, Sha256};
        let mut state = Sha256::new();
        let mut buf = vec![0u8; 65536];
        let mut blob = null_mut();
        // SAFETY: the read-only handle never escapes this connection. Each
        // read fits both the buffer and the remaining bytes, including EOF.
        unsafe {
            if sqlite3_blob_open(
                self.0,
                c"main".as_ptr(),
                c"checkpoint".as_ptr(),
                c"body".as_ptr(),
                1,
                0,
                &mut blob,
            ) != 0
            {
                return Err(Error::Storage);
            }
            let len = sqlite3_blob_bytes(blob);
            let mut pos = 0;
            while pos < len {
                let n = (len - pos).min(buf.len() as i32);
                if sqlite3_blob_read(blob, buf.as_mut_ptr().cast(), n, pos) != 0 {
                    break;
                }
                state.update(&buf[..n as usize]);
                pos += n;
            }
            if sqlite3_blob_close(blob) != 0 || pos != len {
                return Err(Error::Storage);
            }
        }
        Ok(format!("{:x}", state.finalize()))
    }
    pub(super) fn one(&self, sql: &str) -> Result<String> {
        let mut rows = self.query(sql, &[])?;
        if rows.len() != 1 || rows[0].len() != 1 {
            return Err(Error::Storage);
        }
        Ok(rows.remove(0).remove(0))
    }
    pub(crate) fn query(&self, sql: &str, args: &[&str]) -> Result<Vec<Vec<String>>> {
        let sql = CString::new(sql).map_err(|_| Error::Storage)?;
        let mut raw = null_mut();
        // SAFETY: SQL and bound slices outlive the statement. Copy each non-null
        // UTF-8 column before stepping again. No SQLite pointers leave this method.
        unsafe {
            if sqlite3_prepare_v2(self.0, sql.as_ptr(), -1, &mut raw, null_mut()) != 0
                || raw.is_null()
            {
                return Err(Error::Storage);
            }
            let stmt = Statement(raw);
            for (i, arg) in args.iter().enumerate() {
                if sqlite3_bind_text(
                    stmt.0,
                    i as i32 + 1,
                    arg.as_ptr().cast(),
                    arg.len().try_into().map_err(|_| Error::Storage)?,
                    None,
                ) != 0
                {
                    return Err(Error::Storage);
                }
            }
            let mut rows = vec![];
            loop {
                match sqlite3_step(stmt.0) {
                    101 => return Ok(rows),
                    100 => {
                        let mut row = vec![];
                        for i in 0..sqlite3_column_count(stmt.0) {
                            let p = sqlite3_column_text(stmt.0, i);
                            if p.is_null() {
                                return Err(Error::Storage);
                            }
                            let n = sqlite3_column_bytes(stmt.0, i) as usize;
                            row.push(
                                std::str::from_utf8(std::slice::from_raw_parts(p, n))
                                    .map_err(|_| Error::Storage)?
                                    .to_owned(),
                            );
                        }
                        rows.push(row);
                    }
                    _ => return Err(Error::Storage),
                }
            }
        }
    }
    pub(super) fn transaction<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        self.query("BEGIN IMMEDIATE", &[])?;
        let result = f().and_then(|v| {
            self.query("COMMIT", &[])?;
            Ok(v)
        });
        if result.is_err() {
            let _ = self.query("ROLLBACK", &[]);
        }
        result
    }
}
