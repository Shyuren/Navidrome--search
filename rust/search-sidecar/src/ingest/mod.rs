//! Read-only projection. A scan is provisional until its final digest returns.
//! The receiver must discard all parts of an interrupted scan.
use crate::wire::*;
use rusqlite::{
    ffi::{
        sqlite3_set_authorizer, SQLITE_DENY, SQLITE_OK, SQLITE_PRAGMA, SQLITE_READ, SQLITE_SELECT,
    },
    types::ValueRef,
    Connection, OpenFlags,
};
use std::{
    ffi::{c_char, c_void, CStr},
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
type R<T> = Result<T, Error>;
fn db<T>(_: T) -> Error {
    Error::Unready
}
const SONG: &[&str] = &[
    "id",
    "title",
    "artist",
    "album",
    "updated_at",
    "library_id",
    "missing",
    "year",
    "duration",
    "genre",
    "recording_mbid",
    "isrc",
    "album_id",
    "artist_id",
    "album_artist_id",
    "featured_artist_ids",
    "writer_ids",
];
const ALBUM: &[&str] = &[
    "id",
    "name",
    "artist",
    "library_id",
    "missing",
    "release_date",
    "release_group_mbid",
    "artist_id",
    "album_artist_id",
    "featured_artist_ids",
    "writer_ids",
];
const ARTIST: &[&str] = &["id", "name", "library_id", "missing", "sort_name", "mbid"];
fn columns(t: &str) -> &'static [&'static str] {
    match t {
        "media_file" => SONG,
        "album" => ALBUM,
        "artist" => ARTIST,
        "library_artist" => &["artist_id", "library_id"],
        "library" => &["id", "name"],
        _ => &[],
    }
}
unsafe extern "C" fn authorize(
    _: *mut c_void,
    op: i32,
    a: *const c_char,
    b: *const c_char,
    schema: *const c_char,
    source: *const c_char,
) -> i32 {
    // SAFETY: SQLite owns these nullable, NUL-terminated strings for this call.
    let text = |p: *const c_char| {
        if p.is_null() {
            ""
        } else {
            unsafe { CStr::from_ptr(p) }.to_str().unwrap_or("")
        }
    };
    if source.is_null()
        && match op {
            SQLITE_SELECT => true,
            SQLITE_READ => text(schema) == "main" && columns(text(a)).contains(&text(b)),
            SQLITE_PRAGMA => text(a) == "data_version" && b.is_null(),
            _ => false,
        }
    {
        SQLITE_OK
    } else {
        SQLITE_DENY
    }
}
pub struct Importer {
    conn: Connection,
    path: PathBuf,
    id: (u64, u64),
}
fn identity(path: &Path) -> R<(u64, u64)> {
    let m = fs::symlink_metadata(path).map_err(db)?;
    if !m.is_file() {
        return Err(Error::Denied);
    }
    Ok((m.dev(), m.ino()))
}
impl Importer {
    pub fn open(path: &Path) -> R<Self> {
        let id = identity(path)?;
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(db)?;
        conn.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF;")
            .map_err(db)?;
        // SAFETY: the private connection outlives this call. Static callback, no userdata.
        if unsafe { sqlite3_set_authorizer(conn.handle(), Some(authorize), std::ptr::null_mut()) }
            != SQLITE_OK
        {
            return Err(Error::Denied);
        }
        let db = Self {
            conn,
            path: path.into(),
            id,
        };
        for sql in [
            "SELECT id,name FROM library",
            "SELECT id,name FROM artist",
            "SELECT id,name,artist FROM album",
            "SELECT id,title,artist,album,updated_at FROM media_file",
        ] {
            if !db.permits(sql) {
                return Err(Error::Schema);
            }
        }
        Ok(db)
    }
    pub fn permits(&self, sql: &str) -> bool {
        !sql.contains('*') && !sql.contains(';') && self.conn.prepare(sql).is_ok()
    }
    fn version(&self) -> R<i64> {
        if identity(&self.path)? != self.id {
            return Err(Error::Stale);
        }
        self.conn
            .query_row("PRAGMA data_version", [], |r| r.get(0))
            .map_err(db)
    }
    fn projection(&self, table: &str) -> R<String> {
        let mut fields = vec![];
        for (i, c) in columns(table).iter().enumerate() {
            if self.permits(&format!("SELECT {table}.{c} FROM {table}")) {
                fields.push(c.to_string())
            } else if i < 2 {
                return Err(Error::Schema);
            } else {
                fields.push(format!("NULL AS {c}"))
            }
        }
        Ok(fields.join(","))
    }
    pub fn scan(
        &self,
        tx: &str,
        instance: &str,
        size: usize,
        mut emit: impl FnMut(Batch) -> R<()>,
    ) -> R<String> {
        if !(1..=2048).contains(&size) {
            return Err(Error::Size);
        }
        let version = self.version()?;
        let libraries = {
            let mut q = self
                .conn
                .prepare("SELECT id FROM library ORDER BY id LIMIT 257")
                .map_err(db)?;
            let mut rows = q.query([]).map_err(db)?;
            let mut libs = std::collections::HashSet::new();
            while let Some(r) = rows.next().map_err(db)? {
                let id = value(r, "id")?;
                if id.is_empty() || !libs.insert(id) {
                    return Err(Error::Schema);
                }
            }
            if libs.is_empty() || libs.len() > 256 {
                return Err(Error::Denied);
            }
            libs
        };
        let memberships = self.permits("SELECT artist_id,library_id FROM library_artist");
        let mut hashes = vec![];
        let mut buffer = Vec::new();
        let mut flush = |rows: Vec<Doc>| -> R<()> {
            let h = batch_hash(&rows)?;
            let b = Batch {
                v: 1,
                rid: request_id()?,
                budget_ms: 5000,
                tx: tx.into(),
                part: hashes.len() as u64,
                sha256: hex(&h),
                rows,
            };
            Message::Batch(b.clone()).encode()?;
            emit(b)?;
            hashes.push(h);
            if self.version()? != version {
                return Err(Error::Stale);
            }
            Ok(())
        };
        for (kind, t) in [
            (Kind::Song, "media_file"),
            (Kind::Album, "album"),
            (Kind::Artist, "artist"),
        ] {
            let projection = self.projection(t)?;
            let sql=format!("SELECT {projection} FROM {t} WHERE id COLLATE BINARY > ?1 ORDER BY id COLLATE BINARY LIMIT ?2");
            let mut last = String::new();
            loop {
                let previous = last.clone();
                let page = {
                    let mut stmt = self.conn.prepare(&sql).map_err(db)?;
                    let mut rows = stmt.query(rusqlite::params![last, size]).map_err(db)?;
                    let mut page = vec![];
                    while let Some(row) = rows.next().map_err(db)? {
                        let mut d = project(row, kind, instance)?;
                        if d.key.id <= last {
                            return Err(Error::Schema);
                        }
                        last.clone_from(&d.key.id);
                        if matches!(value(row, "missing")?.as_str(), "1" | "true") {
                            continue;
                        }
                        let mut libs = vec![];
                        if kind == Kind::Artist && memberships {
                            let mut q=self.conn.prepare("SELECT DISTINCT library_id FROM library_artist WHERE artist_id=? ORDER BY library_id LIMIT 257").map_err(db)?;
                            let mut rs = q.query([&last]).map_err(db)?;
                            while let Some(row) = rs.next().map_err(db)? {
                                libs.push(value(row, "library_id")?)
                            }
                            if libs.len() > 256 {
                                return Err(Error::Size);
                            }
                        }
                        if !d.library.is_empty() {
                            libs.push(d.library.clone())
                        }
                        if libs.is_empty() && libraries.len() == 1 {
                            libs.extend(libraries.iter().cloned())
                        }
                        if libs.is_empty() || libs.iter().any(|id| !libraries.contains(id)) {
                            return Err(Error::Denied);
                        }
                        libs.sort();
                        libs.dedup();
                        for lib in libs {
                            d.library = lib;
                            page.push(d.clone())
                        }
                    }
                    page
                };
                if self.version()? != version {
                    return Err(Error::Stale);
                }
                if previous == last {
                    break;
                }
                for d in page {
                    buffer.push(d);
                    if buffer.len() == size {
                        flush(std::mem::take(&mut buffer))?
                    }
                }
            }
        }
        if !buffer.is_empty() {
            flush(buffer)?
        }
        if self.version()? != version {
            return Err(Error::Stale);
        }
        Ok(digest(&hashes))
    }
}
fn value(r: &rusqlite::Row<'_>, col: &str) -> R<String> {
    Ok(match r.get_ref(col).map_err(db)? {
        ValueRef::Null => String::new(),
        ValueRef::Integer(v) => v.to_string(),
        ValueRef::Real(v) => v.to_string(),
        ValueRef::Text(v) => std::str::from_utf8(v).map_err(db)?.into(),
        _ => return Err(Error::Schema),
    })
}
fn project(r: &rusqlite::Row<'_>, kind: Kind, instance: &str) -> R<Doc> {
    let get = |c: &str| value(r, c);
    let opt = |c: &str| -> R<Option<String>> {
        let v = get(c)?;
        Ok((!v.is_empty()).then_some(v))
    };
    let mut d = Doc {
        key: Key {
            kind,
            id: get("id")?,
        },
        library: get("library_id")?,
        instance: instance.into(),
        name: get(if kind == Kind::Song { "title" } else { "name" })?,
        aliases: vec![],
        genres: vec![],
        year: None,
        duration_ms: None,
        version: Version::Unknown,
        mbid: None,
        isrc: None,
        edges: vec![],
        works: vec![],
        credits: vec![],
        embedding_ref: None,
    };
    match kind {
        Kind::Song => {
            d.year = opt("year")?.map(|s| s.parse().map_err(db)).transpose()?;
            d.duration_ms = opt("duration")?
                .map(|s| s.parse().map_err(db))
                .transpose()?;
            d.genres = get("genre")?
                .split(';')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(Into::into)
                .collect();
            d.mbid = opt("recording_mbid")?;
            d.isrc = opt("isrc")?;
            if let Some(id) = opt("album_id")? {
                d.edges.push(Edge {
                    to: Key {
                        kind: Kind::Album,
                        id,
                    },
                    role: EdgeRole::Album,
                    relation: "album".into(),
                })
            }
        }
        Kind::Album => {
            d.mbid = opt("release_group_mbid")?;
            d.year = get("release_date")?.get(..4).and_then(|s| s.parse().ok())
        }
        Kind::Artist => {
            d.mbid = opt("mbid")?;
            d.aliases.extend(opt("sort_name")?);
            return Ok(d);
        }
    }
    for (column, role) in [
        ("artist_id", EdgeRole::Primary),
        ("album_artist_id", EdgeRole::AlbumArtist),
        ("featured_artist_ids", EdgeRole::Featured),
        ("writer_ids", EdgeRole::Artist),
    ] {
        let raw = get(column)?;
        let ids: Vec<String> = if raw.starts_with('[') {
            serde_json::from_str(&raw).map_err(db)?
        } else {
            raw.split([',', ';'])
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(Into::into)
                .collect()
        };
        for id in ids {
            d.edges.push(Edge {
                to: Key {
                    kind: Kind::Artist,
                    id,
                },
                role,
                relation: column.into(),
            })
        }
    }
    Ok(d)
}

fn request_id() -> R<String> {
    use std::io::Read;
    let mut bytes = [0u8; 32];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .map_err(db)?;
    Ok(hex(&bytes)[..32].into())
}
