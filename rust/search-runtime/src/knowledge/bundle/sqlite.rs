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
    fn sqlite3_bind_text(
        stmt: Handle,
        index: c_int,
        value: *const c_char,
        length: c_int,
        destructor: Option<unsafe extern "C" fn(*mut c_void)>,
    ) -> c_int;
    fn sqlite3_bind_parameter_count(stmt: Handle) -> c_int;
    fn sqlite3_step(stmt: Handle) -> c_int;
    fn sqlite3_column_count(stmt: Handle) -> c_int;
    fn sqlite3_column_text(stmt: Handle, column: c_int) -> *const u8;
    fn sqlite3_column_bytes(stmt: Handle, column: c_int) -> c_int;
    fn sqlite3_finalize(stmt: Handle) -> c_int;
}
pub(super) struct Connection(Handle);
struct Statement(Handle);
impl Drop for Connection {
    fn drop(&mut self) {
        unsafe {
            sqlite3_close(self.0);
        }
    }
}
impl Drop for Statement {
    fn drop(&mut self) {
        unsafe {
            sqlite3_finalize(self.0);
        }
    }
}
impl Connection {
    fn open(path: &CStr, flags: c_int) -> Option<Self> {
        let mut raw = null_mut();
        let rc = unsafe { sqlite3_open_v2(path.as_ptr(), &mut raw, flags, null()) };
        if raw.is_null() {
            return None;
        }
        let db = Self(raw);
        (rc == 0).then_some(db)
    }
    pub(super) fn immutable(path: &Path) -> Option<Self> {
        if path.canonicalize().ok()? != path {
            return None;
        }
        let uri = path
            .to_str()?
            .replace('%', "%25")
            .replace('?', "%3F")
            .replace('#', "%23");
        let uri = CString::new(format!("file:{uri}?mode=ro&immutable=1")).ok()?;
        let db = Self::open(&uri, 0x01 | 0x40)?;
        db.rows(c"PRAGMA query_only=ON", |_: [String; 0]| {})?;
        db.rows(c"PRAGMA foreign_keys=ON", |_: [String; 0]| {})?;
        Some(db)
    }
    pub(super) fn rows<const N: usize>(
        &self,
        sql: &CStr,
        accept: impl FnMut([String; N]),
    ) -> Option<()> {
        self.query(sql, &[], accept)
    }
    pub(super) fn query<const N: usize>(
        &self,
        sql: &CStr,
        params: &[&str],
        mut accept: impl FnMut([String; N]),
    ) -> Option<()> {
        let mut raw = null_mut();
        if unsafe { sqlite3_prepare_v2(self.0, sql.as_ptr(), -1, &mut raw, null_mut()) } != 0
            || raw.is_null()
        {
            return None;
        }
        let stmt = Statement(raw);
        if unsafe { sqlite3_bind_parameter_count(stmt.0) } != i32::try_from(params.len()).ok()? {
            return None;
        }
        for (index, value) in params.iter().enumerate() {
            let length = i32::try_from(value.len()).ok()?;
            if unsafe {
                sqlite3_bind_text(
                    stmt.0,
                    (index + 1) as i32,
                    value.as_ptr().cast(),
                    length,
                    None,
                )
            } != 0
            {
                return None;
            }
        }
        if unsafe { sqlite3_column_count(stmt.0) } != N as i32 {
            return None;
        }
        loop {
            match unsafe { sqlite3_step(stmt.0) } {
                101 => return Some(()),
                100 => {}
                _ => return None,
            }
            let mut row = std::array::from_fn(|_| String::new());
            for (column, value) in row.iter_mut().enumerate() {
                unsafe {
                    let pointer = sqlite3_column_text(stmt.0, column as i32);
                    if pointer.is_null() {
                        return None;
                    }
                    let length =
                        usize::try_from(sqlite3_column_bytes(stmt.0, column as i32)).ok()?;
                    *value = std::str::from_utf8(std::slice::from_raw_parts(pointer, length))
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
        for statement in sql.split(';').filter(|part| !part.trim().is_empty()) {
            db.rows(&CString::new(statement).unwrap(), |_: [String; 0]| {})
                .unwrap();
        }
    }
}
