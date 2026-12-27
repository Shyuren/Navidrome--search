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
pub struct WorkKbConfig {
    pub identity: crate::store::KbIdentity,
    pub bindings: PathBuf,
    pub base_socket: PathBuf,
    pub enhanced_socket: PathBuf,
}
impl WorkKbConfig {
    pub fn from_env() -> R<Option<Self>> {
        let enabled = std::env::var("WORK_KB_ENABLED").unwrap_or_default();
        match enabled.trim().to_ascii_lowercase().as_str() {
            "" | "false" | "0" => return Ok(None),
            "true" | "1" => {}
            _ => return Err(Error::Invalid),
        }
        let get = |key: &str| -> R<String> {
            std::env::var(key)
                .ok()
                .filter(|s| !s.trim().is_empty())
                .ok_or(Error::Invalid)
        };
        let snapshot = PathBuf::from(get("WORK_KB_SNAPSHOT_DIR")?);
        use sha2::{Digest, Sha256};
        let (_, version, dictionary_digest) = Self::open_snapshot(&snapshot)?;
        let bindings: PathBuf = get("WORK_KB_BINDINGS")?.into();
        let identity = crate::store::KbIdentity {
            version,
            source_instance: get("WORK_KB_SOURCE_INSTANCE")?,
            bindings_digest: format!("{:x}", Sha256::digest(fs::read(&bindings).map_err(db)?)),
            dictionary_digest,
            format: 1,
        };
        identity.validate()?;
        if identity.version != get("WORK_KB_VERSION")? {
            return Err(Error::Conflict);
        }
        let config = Self {
            identity,
            bindings,
            base_socket: get("WORK_KB_BASE_SOCKET")?.into(),
            enhanced_socket: get("WORK_KB_ENHANCED_SOCKET")?.into(),
        };
        if !config.bindings.is_absolute()
            || !config.base_socket.is_absolute()
            || !config.enhanced_socket.is_absolute()
            || config.base_socket == config.enhanced_socket
        {
            return Err(Error::Invalid);
        }
        Ok(Some(config))
    }
    fn open_snapshot(snapshot: &Path) -> R<(Connection, String, String)> {
        use sha2::{Digest, Sha256};
        if !snapshot.is_absolute() {
            return Err(Error::Invalid);
        }
        let pointer: serde_json::Value =
            serde_json::from_slice(&fs::read(snapshot.join("CURRENT")).map_err(db)?).map_err(db)?;
        let key = pointer["sha256"].as_str().ok_or(Error::Invalid)?;
        if key.len() != 64
            || !key
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error::Invalid);
        }
        let public = snapshot.join(key).join("work_kb.db");
        if format!("{:x}", Sha256::digest(fs::read(&public).map_err(db)?)) != key {
            return Err(Error::Corrupt);
        }
        let conn =
            Connection::open_with_flags(&public, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(db)?;
        conn.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; BEGIN")
            .map_err(db)?;
        let meta = |key: &str| -> R<String> {
            conn.query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r.get(0))
                .map_err(db)
        };
        let version = meta("kb_version")?;
        let dictionary = meta("norm_version")?;
        if pointer["kb_version"].as_str() != Some(&version) {
            return Err(Error::Conflict);
        }
        Ok((conn, version, dictionary))
    }
}
pub fn projection_digest(row: &Doc) -> R<String> {
    use sha2::{Digest, Sha256};
    let bytes = canonical(&[crate::store::base_doc(row)])?;
    Ok(format!("{:x}", Sha256::digest(&bytes[1..bytes.len() - 1])))
}
/// Exact T-21 private lookup. No matcher or network is used in this process.
pub struct BindingLookup {
    has_rid: bool,
    conn: Connection,
    kb: Connection,
    pub identity: crate::store::KbIdentity,
}
impl BindingLookup {
    pub fn open(path: &Path, identity: crate::store::KbIdentity) -> R<Self> {
        identity.validate()?;
        use sha2::{Digest, Sha256};
        let bytes = fs::read(path).map_err(db)?;
        let wal = PathBuf::from(format!("{}-wal", path.display()));
        if wal.exists() && fs::metadata(wal).map_err(db)?.len() != 0 {
            return Err(Error::Conflict);
        }
        if format!("{:x}", Sha256::digest(bytes)) != identity.bindings_digest {
            return Err(Error::Corrupt);
        }
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(db)?;
        conn.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; BEGIN")
            .map_err(db)?;
        let root = std::env::var_os("WORK_KB_SNAPSHOT_DIR").ok_or(Error::Invalid)?;
        let (kb, version, dictionary) = WorkKbConfig::open_snapshot(Path::new(&root))?;
        if version != identity.version || dictionary != identity.dictionary_digest {
            return Err(Error::Conflict);
        }
        Self::from_connections(conn, kb, identity)
    }
    pub(crate) fn from_connections(
        conn: Connection,
        kb: Connection,
        identity: crate::store::KbIdentity,
    ) -> R<Self> {
        let has_rid=conn.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('binding') WHERE name='rid' COLLATE NOCASE)",[],|r|r.get(0)).map_err(db)?;
        Ok(Self {
            conn,
            kb,
            identity,
            has_rid,
        })
    }
    fn check_credit(&self, pid: &str, credit: &CreditRef) -> R<()> {
        let name: String = self
            .kb
            .prepare_cached("SELECT name FROM person WHERE pid=?1")
            .map_err(db)?
            .query_row([pid], |r| r.get(0))
            .map_err(db)?;
        if credit.name != name {
            return Err(Error::Corrupt);
        }
        // T-21 display() keeps the first occurrence of each raw name in this order.
        let mut query = self
            .kb
            .prepare_cached(
                "SELECT raw FROM alias WHERE entity_id=?1 AND form='norm' AND raw<>?2
                 ORDER BY priority,locale,raw",
            )
            .map_err(db)?;
        let mut rows = query.query([pid, &name]).map_err(db)?;
        let mut aliases = Vec::new();
        while let Some(row) = rows.next().map_err(db)? {
            let raw: String = row.get(0).map_err(db)?;
            if !aliases.contains(&raw) {
                aliases.push(raw);
                if aliases.len() == 8 {
                    break;
                }
            }
        }
        if aliases != credit.aliases {
            return Err(Error::Corrupt);
        }
        Ok(())
    }
    pub fn lookup(&self, row: &Doc) -> R<crate::store::BindingProjection> {
        use crate::store::BindingProjection;
        if row.key.kind != Kind::Song {
            return Ok(BindingProjection::default());
        }
        let column = if self.has_rid { "rid" } else { "NULL" };
        let mut query = self.conn.prepare_cached(&format!("SELECT refs,slots,{column} FROM binding WHERE instance=?1 AND library=?2 AND song=?3 AND projection=?4 AND kb_version=?5")).map_err(db)?;
        let mut found = query
            .query(rusqlite::params![
                self.identity.source_instance,
                row.library,
                row.key.id,
                projection_digest(row)?,
                self.identity.version
            ])
            .map_err(db)?;
        let Some(record) = found.next().map_err(db)? else {
            return Ok(BindingProjection::default());
        };
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Refs {
            #[serde(default)]
            works: Vec<WorkRef>,
            #[serde(default)]
            credits: Vec<CreditRef>,
        }
        let refs: Refs =
            serde_json::from_str(&record.get::<_, String>(0).map_err(db)?).map_err(db)?;
        let p = BindingProjection {
            recording_rid: record
                .get::<_, Option<String>>(2)
                .map_err(db)?
                .filter(|id| crate::work_kb::valid_recording(id)),
            works: refs.works,
            credits: refs.credits,
            slots: serde_json::from_str(&record.get::<_, String>(1).map_err(db)?).map_err(db)?,
        };
        p.validate()?;
        for ((pid, _, _), credit) in p.slots.iter().zip(&p.credits) {
            self.check_credit(pid, credit)?;
        }
        if found.next().map_err(db)?.is_some() {
            return Err(Error::Conflict);
        }
        let mut check = crate::store::base_doc(row);
        p.apply(&mut check);
        batch_hash(&[check])?;
        Ok(p)
    }
}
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
        emit: impl FnMut(Batch) -> R<()>,
    ) -> R<String> {
        self.scan_with_bindings(tx, instance, size, None, emit)
    }
    pub fn scan_with_bindings(
        &self,
        tx: &str,
        instance: &str,
        size: usize,
        bindings: Option<&BindingLookup>,
        emit: impl FnMut(Batch) -> R<()>,
    ) -> R<String> {
        self.scan_with_isolation(tx, instance, size, bindings, emit, |_| Err(Error::Size))
    }
    /// Isolated single rows are reported explicitly; callers decide whether to publish.
    pub fn scan_with_isolation(
        &self,
        tx: &str,
        instance: &str,
        size: usize,
        bindings: Option<&BindingLookup>,
        mut emit: impl FnMut(Batch) -> R<()>,
        mut isolate: impl FnMut(&Doc) -> R<()>,
    ) -> R<String> {
        if !(1..=2048).contains(&size) {
            return Err(Error::Size);
        }
        if bindings.is_some_and(|b| b.identity.source_instance != instance) {
            return Err(Error::Conflict);
        }
        let version = self.version()?;
        let approvals = verified_names()?;
        let mut hidden_albums = std::collections::HashSet::new();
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
        {
            let sql = format!("SELECT {} FROM album", self.projection("album")?);
            let mut statement = self.conn.prepare(&sql).map_err(db)?;
            let mut rows = statement.query([]).map_err(db)?;
            while let Some(row) = rows.next().map_err(db)? {
                let mut album = project(row, Kind::Album)?;
                if album.library.is_empty() && libraries.len() == 1 {
                    album
                        .library
                        .clone_from(libraries.iter().next().ok_or(Error::Denied)?);
                }
                if !project_name(&mut album, instance, &approvals)? {
                    hidden_albums.insert((album.library, album.key.id));
                }
            }
        }
        let mut hashes = vec![];
        let mut buffer = Vec::new();
        // The empty rows array already accounts for both brackets. The part
        // number is the only variable-width field across frames in this scan.
        let mut envelope = Batch {
            v: 1,
            rid: "0".repeat(32),
            budget_ms: 5000,
            tx: tx.into(),
            part: 0,
            sha256: "0".repeat(64),
            rows: Vec::new(),
        };
        let envelope_len = |b: &Batch| serde_json::to_vec(b).map(|v| v.len()).map_err(db);
        let mut buffer_bytes = envelope_len(&envelope)?;
        let mut flush = |rows: Vec<Doc>| -> R<usize> {
            let h = batch_hash(&rows)?;
            let b = Batch {
                rid: request_id()?,
                sha256: hex(&h),
                rows,
                ..envelope.clone()
            };
            Message::Batch(b.clone()).encode()?;
            emit(b)?;
            hashes.push(h);
            if self.version()? != version {
                return Err(Error::Stale);
            }
            envelope.part += 1;
            envelope_len(&envelope)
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
                        let mut d = project(row, kind)?;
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
                for mut d in page {
                    if !project_name(&mut d, instance, &approvals)? {
                        continue;
                    }
                    d.edges.retain(|edge| {
                        edge.to.kind != Kind::Album
                            || !hidden_albums.contains(&(d.library.clone(), edge.to.id.clone()))
                    });
                    if let Some(bindings) = bindings {
                        bindings.lookup(&d)?.apply(&mut d);
                    }
                    let row_bytes = canonical(std::slice::from_ref(&d))?.len() - 2;
                    if !buffer.is_empty()
                        && Size::Write.check(buffer_bytes + row_bytes + 1).is_err()
                    {
                        buffer_bytes = flush(std::mem::take(&mut buffer))?;
                    }
                    if buffer.is_empty() && Size::Write.check(buffer_bytes + row_bytes).is_err() {
                        isolate(&d)?;
                        continue;
                    }
                    buffer_bytes += row_bytes + usize::from(!buffer.is_empty());
                    buffer.push(d);
                    if buffer.len() == size {
                        buffer_bytes = flush(std::mem::take(&mut buffer))?;
                    }
                }
            }
        }
        if !buffer.is_empty() {
            flush(buffer)?;
        }
        if self.version()? != version || verified_names()? != approvals {
            return Err(Error::Stale);
        }
        Ok(digest(&hashes))
    }
}
fn verified_names() -> R<Vec<serde_json::Value>> {
    let Some(path) = std::env::var_os("VERIFIED_NAMES_PATH") else {
        return Ok(Vec::new());
    };
    serde_json::from_slice(&fs::read(path).map_err(db)?).map_err(db)
}

fn project_name(doc: &mut Doc, owner: &str, records: &[serde_json::Value]) -> R<bool> {
    use std::sync::LazyLock;
    static PRIVATE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?i)^[^\p{Cc}:=]+ (?:token|password):[^\s:=;&]+$").unwrap()
    });
    let raw = &doc.name;
    if raw.len() > 4096 || raw.trim().is_empty() {
        return Err(Error::Invalid);
    }
    let private = PRIVATE.is_match(raw);
    let (shape, display, aliases) = if private && doc.key.kind == Kind::Song {
        ("private", String::new(), vec![])
    } else if raw.starts_with('\u{92}') && doc.key.kind == Kind::Song {
        ("lead92", raw['\u{92}'.len_utf8()..].to_owned(), vec![])
    } else if let Some((token, shape, _)) = [
        ("\x10\x10\x10", "inner10x3", Kind::Song),
        ("\u{8d} ", "inner8d-space", Kind::Song),
        ("\u{92}", "inner92", Kind::Song),
        (" \u{90}", "space-90", Kind::Album),
    ]
    .into_iter()
    .find(|(token, _, kind)| *kind == doc.key.kind && raw.contains(token))
    {
        let (left, right) = raw.split_once(token).ok_or(Error::Invalid)?;
        if left.is_empty()
            || right.is_empty()
            || left.ends_with(char::is_whitespace)
            || right.starts_with(char::is_whitespace)
        {
            return Err(Error::Invalid);
        }
        (
            shape,
            format!("{left} {right}"),
            vec![format!("{left}{right}")],
        )
    } else {
        return Ok(true);
    };
    let kind = if doc.key.kind == Kind::Song {
        "song"
    } else {
        "album"
    };
    let mut matched = records.iter().filter(|record| {
        record["source_key"] == owner
            && record["kind"] == kind
            && record["library"]
                .as_u64()
                .is_some_and(|id| id.to_string() == doc.library)
            && record["id"] == doc.key.id
            && record["instance"] == doc.instance
    });
    let evidence = matched.next();
    if matched.next().is_some() {
        return Err(Error::Conflict);
    }
    if !private {
        doc.name = display;
        doc.aliases = aliases;
        if doc.name.trim().is_empty() {
            return Err(Error::Invalid);
        }
        canonical(std::slice::from_ref(doc))?;
    }
    let Some(record) = evidence.filter(|record| record["shape"] == shape) else {
        return Ok(false);
    };
    if private {
        let Some(display) = record["display"].as_str() else {
            return Ok(false);
        };
        let Ok(aliases) = serde_json::from_value::<Vec<String>>(record["aliases"].clone()) else {
            return Ok(false);
        };
        doc.name = display.to_owned();
        doc.aliases = aliases;
        if display.trim().is_empty()
            || doc.aliases.iter().any(|item| item.trim().is_empty())
            || canonical(std::slice::from_ref(doc)).is_err()
        {
            return Ok(false);
        }
    }
    Ok(true)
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
fn project(r: &rusqlite::Row<'_>, kind: Kind) -> R<Doc> {
    let get = |c: &str| value(r, c);
    let opt = |c: &str| -> R<Option<String>> {
        let v = get(c)?;
        Ok((!v.is_empty()).then_some(v))
    };
    let id = get("id")?;
    let mut d = Doc {
        key: Key {
            kind,
            id: id.clone(),
        },
        library: get("library_id")?,
        instance: id,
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
