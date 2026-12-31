//! Private, disposable projection. One SQLite transaction per accepted scan.
//! The checkpoint, outbox and delta-rebind wire format never contain paths.
use super::*;
use crate::native::physical::{field, image, parent};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Result};
use search_runtime::{
    isolation::Record,
    journal::{hash, Manifest},
};
use serde_json::Value;
use std::{
    fs,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};

// This versions only derived proposals. The input binding remains the digest
// of the verified checkpoint manifest across rule-only upgrades.
const PROPOSAL_VERSION: i32 = 3;

const SCHEMA: &str = "
PRAGMA trusted_schema=OFF;
PRAGMA cache_size=-2048;
PRAGMA temp_store=FILE;
PRAGMA temp.cache_size=-512;
PRAGMA mmap_size=0;
CREATE TABLE IF NOT EXISTS binding(id INTEGER PRIMARY KEY, stamp TEXT);
CREATE TABLE IF NOT EXISTS folders(id INTEGER PRIMARY KEY, lib TEXT, path TEXT, UNIQUE(lib,path));
CREATE TABLE IF NOT EXISTS images(id INTEGER PRIMARY KEY, hash TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS albums(id TEXT PRIMARY KEY, hint TEXT, year INTEGER, image INTEGER, artist TEXT, title TEXT) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS by_artist ON albums(artist);
CREATE TABLE IF NOT EXISTS artists(id TEXT, lib TEXT, name TEXT, PRIMARY KEY(id,lib)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS songs(id TEXT PRIMARY KEY, album TEXT, dir INTEGER, folder TEXT,
    disc INTEGER, track INTEGER, image INTEGER, updated INTEGER, year INTEGER, mbid TEXT, artist TEXT) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS by_dir ON songs(dir,album);
CREATE INDEX IF NOT EXISTS by_album ON songs(album,dir);
CREATE TABLE IF NOT EXISTS proposals(dir INTEGER PRIMARY KEY, members TEXT);
CREATE TEMP TABLE changed(album TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TEMP TABLE dirty(dir INTEGER PRIMARY KEY);
";

fn open(root: &Path) -> Option<Connection> {
    let path = root.join("album-directories-v1.sqlite");
    if !path.try_exists().ok()? {
        fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&path)
            .ok()?;
    }
    let meta = fs::symlink_metadata(&path).ok()?;
    if !meta.is_file() || meta.nlink() != 1 || meta.mode() & 0o277 != 0o200 {
        return None;
    }
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .ok()?;
    db.busy_timeout(std::time::Duration::ZERO).ok()?;
    db.execute_batch(SCHEMA).ok()?;
    // Old projections lack track-level release evidence. Never re-use their
    // proposals or combine a partial incremental window with those rows.
    if db
        .prepare("SELECT year, mbid, artist FROM songs LIMIT 0")
        .is_err()
    {
        db.execute_batch(
            "BEGIN IMMEDIATE;
             ALTER TABLE songs ADD COLUMN year INTEGER;
             ALTER TABLE songs ADD COLUMN mbid TEXT;
             ALTER TABLE songs ADD COLUMN artist TEXT;
             DELETE FROM binding;
             COMMIT;",
        )
        .ok()?;
    }
    // Legacy projections only gain songs.artist in the migration above.
    db.execute_batch("CREATE INDEX IF NOT EXISTS by_song_artist ON songs(artist,dir)")
        .ok()?;
    Some(db)
}

#[derive(Default)]
pub(crate) struct Store {
    db: Option<Connection>,
    bound: Option<String>,
    full: bool,
    changed: bool,
}

fn binding(manifest: &Manifest) -> String {
    hash(&serde_json::to_vec(manifest).expect("manifest is serializable"))
}

impl Store {
    pub(crate) fn new(root: &Path) -> Self {
        Self {
            db: open(root),
            bound: None,
            full: false,
            changed: false,
        }
    }

    pub(crate) fn recover(&mut self, manifest: &Manifest) {
        let Some(db) = &self.db else { return };
        let stamp = binding(manifest);
        self.bound = matches_binding(db, &stamp)
            .unwrap_or(false)
            .then_some(stamp);
    }

    // Do not materialize the entire album table on cold recovery.
    pub(super) fn hint(&self, id: &str) -> Option<Hint> {
        let db = self.db.as_ref().filter(|_| self.bound.is_some())?;
        let raw: String = db
            .prepare_cached("SELECT hint FROM albums WHERE id=?")
            .ok()?
            .query_row([id], |row| row.get(0))
            .ok()?;
        serde_json::from_str(&raw).ok()
    }

    pub(crate) fn begin(&mut self, full: bool, comparison: bool) {
        self.full = full || self.bound.is_none();
        self.changed = false;
        let Some(db) = &self.db else { return };
        let start = || -> Result<()> {
            if !db.is_autocommit() {
                db.execute_batch("ROLLBACK")?;
            }
            if full && !comparison {
                return Ok(());
            }
            db.execute_batch("BEGIN IMMEDIATE")?;
            if self.full {
                db.execute_batch(
                    "DELETE FROM folders; DELETE FROM images; DELETE FROM albums;
                    DELETE FROM songs; DELETE FROM proposals; DELETE FROM artists;",
                )?;
            }
            Ok(())
        };
        if start().is_err() {
            self.disable()
        }
    }

    fn disable(&mut self) {
        self.db = None;
        self.bound = None;
        self.changed = false;
    }

    pub(crate) fn observe(&mut self, record: &Record, row: &Value, hints: &Hints) {
        let Some(db) = &self.db else { return };
        if db.is_autocommit() {
            return;
        }
        match upsert(db, record, row, hints, self.full) {
            Ok(changed) => self.changed |= changed,
            Err(_) => self.disable(),
        }
    }

    #[cfg(test)]
    pub(super) fn cardinality(&self) -> (usize, usize, usize) {
        self.db.as_ref().unwrap().query_row(
            "SELECT (SELECT count(*) FROM songs), (SELECT count(*) FROM folders), (SELECT count(*) FROM images)",
            [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        ).unwrap()
    }

    pub(crate) fn pending(&self) -> bool {
        self.changed
    }

    pub(crate) fn idle(&mut self) {
        if let Some(db) = &self.db {
            if !db.is_autocommit() && db.execute_batch("ROLLBACK").is_err() {
                self.disable()
            }
        }
    }

    pub(crate) fn incomplete(&self, counts: &search_runtime::sync::Counts) -> bool {
        self.full
            && self.db.as_ref().is_some_and(|db| {
                db.query_row(
                    "SELECT ((SELECT count(*) FROM songs)<?1 OR (SELECT count(*) FROM albums)<?2)
             AND EXISTS(SELECT 1 FROM folders WHERE path<>'')",
                    params![counts.song, counts.album],
                    |r| r.get(0),
                )
                .unwrap_or(false)
            })
    }

    pub(crate) fn rollback(&mut self, hints: &mut Hints) {
        if self.bound.is_some() || self.full {
            hints.clear();
        }
        self.idle();
        self.changed = false;
    }

    pub(crate) fn rebind(&mut self, manifest: &Manifest) {
        if let Some(db) = self.db.as_ref().filter(|_| self.bound.is_some()) {
            let stamp = binding(manifest);
            if self.bound.as_ref() == Some(&stamp) {
                return;
            }
            if db
                .execute("REPLACE INTO binding VALUES(1,?)", [&stamp])
                .is_err()
            {
                self.disable()
            } else {
                self.bound = Some(stamp);
            }
        }
    }

    pub(crate) fn install(&mut self, manifest: &Manifest, rows: &[Member]) -> Vec<Vec<String>> {
        let Some(db) = &self.db else { return vec![] };
        let Ok(version) = db.pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))
        else {
            self.disable();
            return vec![];
        };
        let upgrade = version < PROPOSAL_VERSION;
        if version > PROPOSAL_VERSION {
            self.disable();
            return vec![];
        }
        if upgrade && db.is_autocommit() {
            let Some(stamp) = &self.bound else {
                return vec![];
            };
            // Recheck ownership under the write lock. A different checkpoint
            // may have been committed between recovery and view installation.
            if db.execute_batch("BEGIN IMMEDIATE").is_err()
                || !matches_binding(db, stamp).unwrap_or(false)
            {
                self.disable();
                return vec![];
            }
        }
        if !db.is_autocommit() {
            // A legacy checkpoint may have supplied only an incremental window.
            // Never infer that its directories are complete from partial evidence.
            let rebuild = self.full || upgrade;
            if rebuild && !complete(db, rows).unwrap_or(false) {
                let _ = db.execute_batch("ROLLBACK");
                self.changed = false;
                self.bound = None;
                return vec![];
            }
            let stamp = binding(manifest);
            if update(db, rows, rebuild, &stamp).is_err() {
                self.disable();
                return vec![];
            }
            self.bound = Some(stamp);
            self.changed = false;
        } else {
            self.rebind(manifest);
        }
        if self.bound.is_none() {
            return vec![];
        }
        let db = self.db.as_ref().unwrap();
        let read = || -> Result<Vec<Vec<String>>> {
            let mut stmt = db.prepare("SELECT members FROM proposals")?;
            let mut out = vec![];
            let mut items = stmt.query([])?;
            while let Some(row) = items.next()? {
                let ids: Vec<String> = serde_json::from_str(&row.get::<_, String>(0)?)
                    .map_err(|_| rusqlite::Error::InvalidQuery)?;
                out.push(ids);
            }
            Ok(out)
        };
        read().unwrap_or_default()
    }
}

fn matches_binding(db: &Connection, stamp: &str) -> Result<bool> {
    db.query_row("SELECT stamp=? FROM binding WHERE id=1", [stamp], |r| {
        r.get(0)
    })
}

fn complete(db: &Connection, rows: &[Member]) -> Result<bool> {
    let albums = rows.partition_point(|m| m.identity.kind == "album");
    let songs = rows.len() - rows.partition_point(|m| m.identity.kind != "song");
    db.query_row(
        "SELECT (SELECT count(*) FROM songs)=? AND (SELECT count(*) FROM albums)=?",
        params![songs, albums],
        |r| r.get(0),
    )
}

fn upsert(
    db: &Connection,
    record: &Record,
    row: &Value,
    hints: &Hints,
    full: bool,
) -> Result<bool> {
    let doc = &record.doc;
    let id = &doc.key.id;
    if doc.key.kind == Kind::Artist {
        let changed = db
            .prepare_cached(
                "INSERT INTO artists VALUES(?1,?2,?3) ON CONFLICT(id,lib)
             DO UPDATE SET name=?3 WHERE name<>?3",
            )?
            .execute(params![id, doc.library, hash(doc.name.as_bytes())])?
            != 0;
        if changed && !full {
            db.prepare_cached(
                "INSERT OR IGNORE INTO changed SELECT id FROM albums WHERE artist=?",
            )?
            .execute([id])?;
            db.prepare_cached("INSERT OR IGNORE INTO dirty SELECT dir FROM songs WHERE artist=?")?
                .execute([id])?;
        }
        return Ok(changed);
    }
    let cover = image(row);
    let img = if cover.is_empty() || cover.len() > 512 {
        0
    } else {
        db.prepare_cached("INSERT OR IGNORE INTO images(hash) VALUES(?)")?
            .execute([cover])?;
        db.prepare_cached("SELECT id FROM images WHERE hash=?")?
            .query_row([cover], |r| r.get::<_, i64>(0))?
    };
    let mark = |album: &str| -> Result<()> {
        db.prepare_cached("INSERT OR IGNORE INTO changed VALUES(?)")?
            .execute([album])?;
        Ok(())
    };
    if doc.key.kind == Kind::Album {
        let hint =
            serde_json::to_string(&hints.0[id]).map_err(|_| rusqlite::Error::InvalidQuery)?;
        // Zero can mean unknown or conflicting bounds. Never silently drop
        // contradictory nonzero years when accepting missing track tags.
        let mut known = None;
        let conflict = [
            field(row, "minYear", "min_year"),
            field(row, "maxYear", "max_year"),
            &row["year"],
        ]
        .into_iter()
        .filter_map(Value::as_u64)
        .filter(|&y| y != 0)
        .any(|y| *known.get_or_insert(y) != y);
        let changed =
            db.prepare_cached(
                "INSERT INTO albums VALUES(?1,?2,?3,?4,?5,?6)
             ON CONFLICT(id) DO UPDATE SET hint=?2,year=?3,image=?4,artist=?5,title=?6
             WHERE (hint,year,image,artist,title) IS NOT (?2,?3,?4,?5,?6)",
            )?
            .execute(params![
                id,
                hint,
                (!conflict).then_some(known.unwrap_or_default()),
                img,
                artist_id(doc),
                hash(doc.name.as_bytes())
            ])? != 0;
        if changed && !full {
            mark(id)?
        }
        return Ok(changed);
    }
    let path = parent(row["path"].as_str().unwrap_or_default()).unwrap_or_default();
    db.prepare_cached("INSERT OR IGNORE INTO folders(lib,path) VALUES(?,?)")?
        .execute(params![doc.library, path])?;
    let dir: i64 = db
        .prepare_cached("SELECT id FROM folders WHERE lib=? AND path=?")?
        .query_row(params![doc.library, path], |r| r.get(0))?;
    let album = doc
        .edges
        .iter()
        .find(|e| e.role == EdgeRole::Album)
        .map_or("", |e| e.to.id.as_str());
    let folder = match field(row, "folderId", "folder_id") {
        Value::String(s) if s.len() <= 512 => s.trim().to_owned(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    };
    let track = field(row, "trackNumber", "track_number")
        .as_i64()
        .unwrap_or(0);
    let disc = match field(row, "discNumber", "disc_number") {
        Value::Null => 0,
        v => v.as_i64().unwrap_or(-1),
    };
    // A song's plain mbid identifies the recording, not its release.
    let album_mbid = ["mbzAlbumId", "mbz_album_id", "albumMbid", "album_mbid"]
        .into_iter()
        .find_map(|key| row[key].as_str().map(str::trim).filter(|s| !s.is_empty()))
        .unwrap_or_default()
        .to_ascii_lowercase();
    let old: Option<(String, i64)> = if full {
        None
    } else {
        db.prepare_cached("SELECT album,dir FROM songs WHERE id=?")?
            .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?
    };
    let changed =
        db.prepare_cached(
            "INSERT INTO songs VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)
        ON CONFLICT(id) DO UPDATE SET album=?2,dir=?3,folder=?4,disc=?5,track=?6,image=?7,updated=?8,
        year=?9,mbid=?10,artist=?11
        WHERE (album,dir,folder,disc,track,image,updated,year,mbid,artist)<>(?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
        )?
        .execute(params![
            id,
            album,
            dir,
            folder,
            disc,
            track,
            img,
            record.updated_at,
            doc.year.or_else(|| row["year"].as_u64()).unwrap_or_default(),
            album_mbid,
            artist_id(doc)
        ])? != 0;
    if changed && !full {
        if let Some((prev, old_dir)) = old {
            mark(&prev)?;
            db.prepare_cached("INSERT OR IGNORE INTO dirty VALUES(?)")?
                .execute([old_dir])?;
        }
        mark(album)?;
    }
    Ok(changed)
}

fn update(db: &Connection, rows: &[Member], rebuild: bool, stamp: &str) -> Result<()> {
    if rebuild {
        // Include previously rejected leaves, and discard proposals whose
        // directories no longer have multiple members. Commit all or nothing.
        db.pragma_update(None, "user_version", PROPOSAL_VERSION)?;
        db.execute_batch(
            "DELETE FROM proposals; DELETE FROM changed; DELETE FROM dirty;
             INSERT INTO dirty SELECT dir FROM songs GROUP BY dir HAVING min(album)<>max(album)",
        )?;
    } else {
        db.execute_batch("INSERT OR IGNORE INTO dirty SELECT s.dir FROM changed c CROSS JOIN songs s ON s.album=c.album;
            DELETE FROM changed;")?;
        // A moved child can create or remove the leaf status of an ancestor.
        let mut dirs =
            db.prepare("SELECT lib,path FROM folders WHERE id IN (SELECT dir FROM dirty)")?;
        let mut scan = dirs.query([])?;
        let mut parents = db
            .prepare("INSERT OR IGNORE INTO dirty SELECT id FROM folders WHERE lib=? AND path=?")?;
        while let Some(row) = scan.next()? {
            let lib: String = row.get(0)?;
            let path: String = row.get(1)?;
            for (end, _) in path.match_indices('/') {
                parents.execute(params![lib, &path[..end]])?;
            }
        }
    }
    db.execute_batch("DELETE FROM proposals WHERE dir IN (SELECT dir FROM dirty)")?;
    let mut dirs =
        db.prepare("SELECT id,lib,path FROM folders WHERE id IN (SELECT dir FROM dirty)")?;
    let mut scan = dirs.query([])?;
    while let Some(row) = scan.next()? {
        let (dir, lib, path): (i64, String, String) = (row.get(0)?, row.get(1)?, row.get(2)?);
        if path.is_empty()
            || db
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM folders f WHERE lib=?1 AND path>=?2 AND path<?3
            AND EXISTS(SELECT 1 FROM songs WHERE dir=f.id))",
                )?
                .query_row(params![lib, format!("{path}/"), format!("{path}0")], |r| {
                    r.get::<_, bool>(0)
                })?
        {
            continue;
        }
        if let Some(ids) = candidate(db, rows, dir, &lib, &path)? {
            let data = serde_json::to_string(&ids).map_err(|_| rusqlite::Error::InvalidQuery)?;
            db.prepare_cached("INSERT INTO proposals VALUES(?,?)")?
                .execute(params![dir, data])?;
        }
    }
    db.execute("REPLACE INTO binding VALUES(1,?)", [stamp])?;
    db.execute_batch("DELETE FROM dirty; COMMIT")
}

fn visible<'a>(rows: &'a [Member], kind: &str, id: &str, lib: &str) -> Option<(&'a Doc, i64)> {
    let i =
        rows.partition_point(|m| (m.identity.kind.as_str(), m.identity.id.as_str()) < (kind, id));
    let m = rows.get(i)?;
    if m.identity.kind != kind
        || m.identity.id != id
        || m.identity.library != lib
        || rows
            .get(i + 1)
            .is_some_and(|n| n.identity.kind == kind && n.identity.id == id)
    {
        return None;
    }
    Some((m.public.as_ref()?, m.updated_at))
}

fn artist_id(doc: &Doc) -> &str {
    let mut ids = doc.edges.iter().filter(|e| e.role == EdgeRole::AlbumArtist);
    match (ids.next(), ids.next()) {
        (Some(edge), None) => &edge.to.id,
        _ => "",
    }
}

fn candidate(
    db: &Connection,
    rows: &[Member],
    dir: i64,
    lib: &str,
    path: &str,
) -> Result<Option<Vec<String>>> {
    let Some((_, leaf)) = path.rsplit_once('/') else {
        return Ok(None);
    };
    let leaf = norm(leaf);
    if forbidden(&leaf) {
        return Ok(None);
    }
    let mut query = db.prepare_cached(
        "SELECT s.album,count(*), min(s.folder), max(s.folder), a.year,
        EXISTS(SELECT 1 FROM songs t WHERE t.album=s.album AND t.dir<>?1), a.hint
        FROM songs s LEFT JOIN albums a ON a.id=s.album WHERE s.dir=?1 GROUP BY s.album LIMIT 65",
    )?;
    let mut albums = query.query([dir])?;
    let mut folder = None;
    let mut parts = Vec::new();
    while let Some(row) = albums.next()? {
        let id: String = row.get(0)?;
        let Some((doc, updated)) = visible(rows, "album", &id, lib) else {
            return Ok(None);
        };
        let Some(raw) = row.get::<_, Option<String>>(6)? else {
            return Ok(None);
        };
        let hint: Hint = serde_json::from_str(&raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
        if hint.updated != updated || hint.library != lib {
            return Ok(None);
        }
        let n: usize = row.get(1)?;
        let first: String = row.get(2)?;
        let last: String = row.get(3)?;
        if first.is_empty()
            || first != last
            || folder.get_or_insert(first) != &last
            || row.get::<_, bool>(5)?
            || parts.len() == 64
        {
            return Ok(None);
        }
        let artist = artist_id(doc);
        let credit = visible(rows, "artist", artist, lib).map_or("", |(d, _)| d.name.as_str());
        if credit.is_empty() && hint.artist.is_empty() {
            return Ok(None);
        }
        parts.push(ReleasePart {
            id,
            title: norm(&doc.name),
            artist: artist.to_owned(),
            credit: norm(if hint.artist.is_empty() {
                credit
            } else {
                &hint.artist
            }),
            artist_leaf: norm(credit) == leaf || norm(&hint.artist) == leaf,
            complete_year: hint.complete_year,
            year: row.get(4)?,
            mbid: hint.mbid.to_ascii_lowercase(),
            group: doc
                .mbid
                .as_deref()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase(),
            songs: n,
            declared: hint.count,
        });
    }
    if parts.len() < 2 {
        return Ok(None);
    }
    let mut evidence = TrackEvidence::default();
    let mut query = db.prepare_cached(
        "SELECT id,album,disc,track,updated,year,mbid,artist FROM songs WHERE dir=?",
    )?;
    let mut songs = query.query([dir])?;
    while let Some(row) = songs.next()? {
        let id: String = row.get(0)?;
        let album: String = row.get(1)?;
        let Some((doc, updated)) = visible(rows, "song", &id, lib) else {
            return Ok(None);
        };
        let (disc, track): (i64, i64) = (row.get(2)?, row.get(3)?);
        if updated != row.get::<_, i64>(4)?
            || !doc
                .edges
                .iter()
                .any(|e| e.role == EdgeRole::Album && e.to.id == album)
            || !(0..=65535).contains(&disc)
            || !(1..=65535).contains(&track)
            || !evidence
                .positions
                .entry(disc as u32)
                .or_default()
                .insert(track as u32)
        {
            return Ok(None);
        }
        let year: u64 = row.get(5)?;
        if year != 0 {
            evidence.years.insert(year);
        }
        let mbid: String = row.get(6)?;
        if !mbid.is_empty() {
            if !evidence.mbid.is_empty() && evidence.mbid != mbid {
                return Ok(None);
            }
            evidence.mbid = mbid;
        }
        let mut artist: String = row.get(7)?;
        if artist.is_empty() {
            if let Some(part) = parts.iter().find(|p| p.id == album) {
                artist.clone_from(&part.artist);
            }
        }
        // A track can name a different artist from every album summary.
        // Compilation tracks still count towards coverage and the denominator.
        if artist.is_empty()
            || various_credit(&norm(&artist))
            || visible(rows, "artist", &artist, lib)
                .is_some_and(|(doc, _)| various_credit(&norm(&doc.name)))
            || parts
                .iter()
                .any(|p| p.artist == artist && various_credit(&p.credit))
        {
            continue;
        }
        *evidence.artists.entry(artist).or_default() += 1;
    }
    Ok(release(&leaf, parts, evidence))
}

impl Store {
    // Require all currently visible checkpoint edges to belong to the same
    // physical member. Return whether this member supplies dated tracks.
    pub(super) fn validate_member(&self, id: &str, visible: u64) -> Option<bool> {
        let db = self
            .db
            .as_ref()
            .filter(|_| self.bound.is_some() && visible > 0)?;
        db.prepare_cached(
            "SELECT max(year)>0 FROM songs WHERE album=?1
             HAVING count(*)=?2 AND min(dir)=max(dir)",
        )
        .ok()?
        .query_row(params![id, visible], |r| r.get(0))
        .ok()
    }

    pub(super) fn collision(&self, group: &Group) -> bool {
        let Some(db) = self.db.as_ref().filter(|_| self.bound.is_some()) else {
            return false;
        };
        let [a, b] = group.member_ids.as_slice() else {
            return false;
        };
        if !group.discs.is_empty() {
            return false;
        }
        let check = || -> Result<bool> {
            db.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM albums a JOIN albums b
                WHERE a.id=?1 AND b.id=?2 AND a.image>0 AND b.image>0 AND a.image<>b.image
                AND ((a.year>0 AND b.year>0 AND a.year<>b.year) OR (a.artist<>'' AND b.artist<>'' AND a.artist<>b.artist))
                AND NOT EXISTS(SELECT 1 FROM songs WHERE album IN (?1,?2) AND disc<>0)
                AND ((SELECT count(*) FROM songs WHERE album=?1)>=4)<>((SELECT count(*) FROM songs WHERE album=?2)>=4)
                AND EXISTS(SELECT 1 FROM songs s JOIN songs t ON s.track=t.track
                    WHERE s.album=?1 AND t.album=?2 AND s.track>0))",
            )?.query_row(params![a,b],|r|r.get(0))
        };
        check().unwrap_or(false)
    }
}
