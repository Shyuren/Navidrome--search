//! Narrow binding to SQLite already bundled by search-sidecar. Only static SQL,
//! no callbacks, no borrowed SQLite data escapes a step.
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
    pub(super) fn immutable(path: &Path) -> Option<Self> {
        let path = path.canonicalize().ok()?;
        let uri = path
            .to_str()?
            .replace('%', "%25")
            .replace('?', "%3F")
            .replace('#', "%23");
        let uri = CString::new(format!("file:{uri}?mode=ro&immutable=1")).ok()?;
        let db = Self::open(&uri, 0x01 | 0x40)?; // READONLY | URI
        db.rows(c"PRAGMA query_only=ON", |_: [String; 0]| {})?;
        db.rows(c"PRAGMA foreign_keys=ON", |_: [String; 0]| {})?;
        Some(db)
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
    #[cfg(test)]
    pub(super) fn fixture(path: &Path, sql: &str) {
        let db = Self::open(&CString::new(path.to_str().unwrap()).unwrap(), 6).unwrap();
        for statement in sql.split(';').filter(|v| !v.trim().is_empty()) {
            db.rows(&CString::new(statement).unwrap(), |_: [String; 0]| {})
                .unwrap();
        }
    }
}
