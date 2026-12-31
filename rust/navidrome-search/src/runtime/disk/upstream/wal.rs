use super::{record, sync, Error, Kind, Result, Scan, Upstream};
use rusqlite::{types::ValueRef, Connection, OpenFlags};
use serde_json::{json, Value};
use std::{os::unix::fs::MetadataExt, path::Path};

#[derive(Debug, PartialEq)]
pub(super) struct FileMark {
    device: u64,
    inode: u64,
    length: u64,
    seconds: i64,
    nanos: i64,
}
pub(super) fn marker(path: &Path) -> Result<Vec<FileMark>> {
    ["", "-wal", "-shm"]
        .into_iter()
        .map(|suffix| {
            let mut name = path.as_os_str().to_owned();
            name.push(suffix);
            let file = std::fs::symlink_metadata(name).map_err(|_| Error::Drift)?;
            if !file.is_file() {
                return Err(Error::Drift);
            }
            let shared = suffix == "-shm";
            Ok(FileMark {
                device: file.dev(),
                inode: file.ino(),
                length: if shared { 0 } else { file.len() },
                seconds: if shared { 0 } else { file.mtime() },
                nanos: if shared { 0 } else { file.mtime_nsec() },
            })
        })
        .collect()
}
fn storage(_: rusqlite::Error) -> Error {
    Error::Storage
}

fn raw_row(db: &Connection, table: &str, id: &str) -> Result<Value> {
    let mut query = db
        .prepare_cached(&format!("SELECT * FROM {table} WHERE id=?"))
        .map_err(storage)?;
    let columns: Vec<_> = query
        .column_names()
        .into_iter()
        .map(str::to_owned)
        .collect();
    query
        .query_one([id], |row| {
            columns
                .iter()
                .enumerate()
                .map(|(index, column)| {
                    let value = match row.get_ref(index)? {
                        ValueRef::Null => Value::Null,
                        ValueRef::Integer(value) => json!(value),
                        ValueRef::Real(value) => json!({"real_bits": value.to_bits()}),
                        ValueRef::Text(value) => json!({"text": value}),
                        ValueRef::Blob(value) => json!({"blob": value}),
                    };
                    Ok((column.clone(), value))
                })
                .collect::<rusqlite::Result<_>>()
                .map(Value::Object)
        })
        .map_err(storage)
}

impl Upstream {
    pub(super) fn database(
        &mut self,
        lower: Option<i64>,
        matched: Option<&mut sync::Matches<'_>>,
    ) -> Result<Scan> {
        self.read_database(lower, matched, false)
    }
    pub(super) fn read_database(
        &mut self,
        lower: Option<i64>,
        matched: Option<&mut sync::Matches<'_>>,
        probe: bool,
    ) -> Result<Scan> {
        let path = self
            .config
            .db
            .as_ref()
            .ok_or(Error::Invalid)?
            .canonicalize()
            .map_err(|_| Error::Storage)?;
        let mark = marker(&path)?;
        self.read_marked_database(&path, &mark, lower, matched, probe)
    }
    pub(super) fn read_marked_database(
        &mut self,
        path: &Path,
        mark: &[FileMark],
        lower: Option<i64>,
        mut matched: Option<&mut sync::Matches<'_>>,
        probe: bool,
    ) -> Result<Scan> {
        let db =
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(storage)?;
        db.busy_timeout(std::time::Duration::ZERO)
            .map_err(storage)?;
        db.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF")
            .map_err(storage)?;
        let scalar = |sql: &str| {
            db.query_row(sql, [], |row| row.get::<_, i64>(0))
                .map_err(storage)
        };
        let version = scalar("PRAGMA data_version")?;
        let check = || {
            if marker(path)? != mark || scalar("PRAGMA data_version")? != version {
                return Err(Error::Drift);
            }
            Ok(())
        };
        let mode = db
            .query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
            .map_err(storage)?;
        let views = scalar("SELECT count(*) FROM sqlite_schema WHERE type='view' AND name IN ('library','property','media_file','album','artist','library_artist')")?;
        if !db.is_readonly("main").map_err(storage)?
            || scalar("PRAGMA query_only")? != 1
            || mode != "wal"
            || views != 0
        {
            return Err(Error::Storage);
        }
        self.libraries = db
            .prepare("SELECT id FROM library")
            .map_err(storage)?
            .query_map([], |row| row.get::<_, i32>(0))
            .map_err(storage)?
            .map(|id| {
                self.cancel.check()?;
                id.ok()
                    .filter(|id| *id > 0)
                    .map(|id| id.to_string())
                    .ok_or(Error::Scope)
            })
            .collect::<Result<_>>()?;
        let property = |key: &str| {
            db.query_row(
                "SELECT min(CAST(value AS TEXT)) FROM property WHERE key=? HAVING count(*)=1",
                [key],
                |row| row.get(0),
            )
            .map_err(storage)
        };
        let mut scope = self.scope(
            property("InstanceUUID")?,
            property("IDGeneration")?,
            Some(path.to_str().ok_or(Error::Invalid)?.into()),
        );
        scope.db_identity = Some((mark[0].device, mark[0].inode));
        // A known scope change takes precedence over any later WAL drift.
        if self.expected.as_ref().is_some_and(|s| s != &scope) {
            return Err(Error::Scope);
        }
        if probe {
            check()?;
            return Ok(Scan {
                before: scope.clone(),
                after: scope,
                rows: vec![],
                complete: false,
                stable: true,
                authoritative_counts: Default::default(),
                scan: String::new(),
            });
        }
        let mut counts = sync::Counts::default();
        let mut rows = Vec::new();
        let linked = db.table_exists(None, "library_artist").map_err(storage)?;
        let single_library = self.libraries.first().cloned();
        let artist_library = if linked {
            "NULL"
        } else if scalar(
            "SELECT count(*) FROM pragma_table_info('artist') WHERE name='library_id'",
        )? == 1
        {
            "library_id"
        } else if self.libraries.len() == 1 {
            single_library.as_deref().unwrap()
        } else {
            return Err(Error::Scope);
        };
        for (table, kind, name, library, count) in [
            (
                "media_file",
                Kind::Song,
                "title",
                "library_id",
                &mut counts.song,
            ),
            (
                "album",
                Kind::Album,
                "name",
                "library_id",
                &mut counts.album,
            ),
            (
                "artist",
                Kind::Artist,
                "name",
                artist_library,
                &mut counts.artist,
            ),
        ] {
            *count = scalar(&format!("SELECT count(*) FROM {table}"))? as usize;
            let mut cursor = String::new();
            let mut seen = 0;
            let columns = db
                .prepare(&format!("SELECT * FROM {table} LIMIT 0"))
                .map_err(storage)?
                .column_names()
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            let fields = [
                "missing",
                "album_id",
                "artist_id",
                "album_artist_id",
                "featured_artist_ids",
                "writer_ids",
                "year",
                "subtitle",
                "duration",
                "duration_ms",
                "genre",
                "recording_mbid",
                "release_group_mbid",
                "mbid",
                "isrc",
            ]
            .into_iter()
            .chain(
                [
                    "album_mbid",
                    "mbz_album_id",
                    "album_artist",
                    "artist",
                    "cover_art",
                    "cover_art_id",
                    "song_count",
                ]
                .into_iter()
                .filter(|_| kind == Kind::Album),
            )
            .filter(|field| columns.iter().any(|name| name == field))
            .map(|field| format!("'{field}',{field}"))
            .collect::<Vec<_>>()
            .join(",");
            let mut query=db.prepare(&format!("SELECT id,{name},{library},updated_at,json_object({fields}) FROM {table} WHERE id>? ORDER BY id LIMIT 1000")).map_err(storage)?;
            while seen < *count {
                self.cancel.check()?;
                let page = query
                    .query_map([&cursor], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, Option<i32>>(2)?,
                            row.get::<_, String>(3)?,
                            row.get::<_, String>(4)?,
                        ))
                    })
                    .map_err(storage)?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(storage)?;
                if page.is_empty() {
                    return Err(Error::Inventory);
                }
                seen += page.len();
                for (id, title, library, stamp, extra) in page {
                    self.cancel.check()?;
                    cursor = id;
                    let updated = sync::timestamp(&stamp)?;
                    let data: serde_json::Value =
                        serde_json::from_str(&extra).map_err(|_| Error::Invalid)?;
                    let entity = if kind == Kind::Song { "song" } else { table };
                    let absent = super::missing(&data)?;
                    if !absent {
                        if self
                            .known
                            .get(entity)
                            .is_some_and(|keys| keys.contains_key(&cursor))
                        {
                            return Err(Error::InventoryDue);
                        }
                        if lower.is_some_and(|min| updated < min) {
                            continue;
                        }
                    }
                    let libraries = if kind == Kind::Artist && linked {
                        db.prepare_cached("SELECT library_id FROM library_artist WHERE artist_id=? ORDER BY library_id").map_err(storage)?.query_map([&cursor],|row|row.get::<_,i32>(0)).map_err(storage)?.collect::<rusqlite::Result<Vec<_>>>().map_err(storage)?
                    } else {
                        vec![library.ok_or(Error::Scope)?]
                    };
                    if libraries.is_empty() {
                        return Err(Error::Scope);
                    }
                    if absent {
                        for library in &libraries {
                            let row = record(
                                kind,
                                &cursor,
                                &title,
                                &library.to_string(),
                                updated,
                                &data,
                                sync::SourceKind::Db,
                            )?;
                            self.policy
                                .validate_missing(&self.binding.source_key, row)?;
                        }
                        self.missing.insert(
                            (entity.to_owned(), cursor.clone()),
                            sync::MissingRow {
                                libraries: libraries.iter().map(i32::to_string).collect(),
                                raw: if lower.is_none() {
                                    raw_row(&db, table, &cursor)?
                                } else {
                                    serde_json::Value::Null
                                },
                            },
                        );
                        continue;
                    }
                    for library in libraries {
                        self.cancel.check()?;
                        let row = record(
                            kind,
                            &cursor,
                            &title,
                            &library.to_string(),
                            updated,
                            &data,
                            sync::SourceKind::Db,
                        )?;
                        self.observe_album(&row, &data);
                        if let Some(m) = matched.as_deref_mut() {
                            m.accept(row)?
                        } else {
                            rows.push(row)
                        }
                    }
                    if lower.is_some() && rows.len() > sync::MAX_CLOSURE {
                        return Err(Error::Limit("closure"));
                    }
                }
                check()?;
            }
            if seen != *count {
                return Err(Error::Inventory);
            }
        }
        check()?;
        // WAL enumerates every physical key, even outside the lookback.
        if lower.is_some()
            && self.missing.len() != self.known.values().map(|keys| keys.len()).sum::<usize>()
        {
            return Err(Error::InventoryDue);
        }
        Ok(Scan {
            before: scope.clone(),
            after: scope,
            complete: true,
            stable: true,
            authoritative_counts: counts,
            rows,
            scan: super::hash(format!("{mark:?}").as_bytes()),
        })
    }
}
