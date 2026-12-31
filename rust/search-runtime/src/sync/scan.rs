use super::*;
use sqlite::Db;
use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[derive(PartialEq, Eq, Clone)]
pub struct Page {
    pub total: usize,
    pub rows: Vec<Record>,
}
pub enum Response {
    /// Opaque transports retain the original adaptive pacing contract.
    Page(Page),
    /// HTTP transport already handled retries and returned a successful page.
    Http200(Page),
    RetryAfter(Duration),
}
/// Transport authenticates if needed, checks the instance and parses folders
/// and X-Total-Count strictly. 401/403 map to Unauthorized/Forbidden.
pub trait Api {
    fn probe(&mut self, deadline: Instant) -> Result<(Scope, String)>;
    /// GET kind?_sort=updated_at&_order=DESC&_start=start&_end=end
    fn descending(
        &mut self,
        kind: Kind,
        start: usize,
        end: usize,
        deadline: Instant,
    ) -> Result<Response>;
    fn take_throttled(&mut self) -> bool {
        false
    }
    fn full_interval(&self) -> Duration {
        Duration::from_millis(20)
    }
    fn excluded(&self, _row: &Record) -> bool {
        false
    }
    fn begin_scan(&mut self, _full: bool) {}
    fn full_scan_budget(&self) -> (usize, Duration) {
        (20, Duration::from_secs(60))
    }
    fn now(&self) -> Instant {
        Instant::now()
    }
    fn sleep(&mut self, d: Duration) {
        std::thread::sleep(d)
    }
}
pub struct ApiSource<A> {
    pub api: A,
    pub page_size: usize,
}
struct Requests<'a, A> {
    api: &'a mut A,
    next: Instant,
    deadline: Instant,
    pages: usize,
    max_pages: usize,
    interval: Duration,
    floor: Option<Duration>,
}
impl<A: Api> Requests<'_, A> {
    fn wait(&mut self) -> Result<()> {
        if self.next >= self.deadline {
            return Err(Error::Deadline);
        }
        let delay = self.next.saturating_duration_since(self.api.now());
        if !delay.is_zero() {
            self.api.sleep(delay);
        }
        let now = self.api.now();
        if now >= self.deadline {
            return Err(Error::Deadline);
        }
        self.next = now.checked_add(self.interval).ok_or(Error::Deadline)?;
        Ok(())
    }
    fn page(&mut self, k: Kind, start: usize, size: usize) -> Result<Page> {
        loop {
            self.pages += 1;
            if self.pages > self.max_pages {
                return Err(Error::Deadline);
            }
            self.wait()?;
            let started = self.api.now();
            let reply = self.api.descending(k, start, start + size, self.deadline)?;
            if self.api.now() >= self.deadline {
                return Err(Error::Deadline);
            }
            if let Some(floor) = self.floor {
                // HTTP retries are handled by the transport. For a 200 the
                // floor is start-to-start, including time spent in the request.
                if matches!(reply, Response::Http200(_)) {
                    self.interval = floor;
                    self.next = started.checked_add(floor).ok_or(Error::Deadline)?;
                } else if self.api.take_throttled()
                    || matches!(reply, Response::RetryAfter(_))
                    || self.api.now().saturating_duration_since(started)
                        >= Duration::from_millis(500)
                {
                    self.interval = self
                        .interval
                        .max(Duration::from_millis(10))
                        .saturating_mul(2)
                        .min(Duration::from_secs(2))
                        .max(floor);
                    self.next = self
                        .api
                        .now()
                        .checked_add(self.interval)
                        .ok_or(Error::Deadline)?;
                } else {
                    self.interval = (self.interval / 2).max(floor);
                }
            }
            match reply {
                Response::Page(p) | Response::Http200(p) => return Ok(p),
                Response::RetryAfter(d) => {
                    if d >= self.deadline.saturating_duration_since(self.api.now()) {
                        return Err(Error::Deadline);
                    }
                    self.next = self.next.max(self.api.now() + d)
                }
            }
        }
    }
}
impl<A: Api> Source for ApiSource<A> {
    fn scan(&mut self, lower: Option<i64>) -> Result<Scan> {
        self.scan_with(lower, None)
    }
    fn compare(&mut self, matched: &mut Matches<'_>) -> Result<Scan> {
        self.scan_with(None, Some(matched))
    }
}
impl<A: Api> ApiSource<A> {
    pub fn scan_with(
        &mut self,
        lower: Option<i64>,
        mut matched: Option<&mut Matches<'_>>,
    ) -> Result<Scan> {
        let size = self.page_size;
        if !(250..=500).contains(&size) {
            return Err(Error::Invalid);
        }
        let full = lower.is_none();
        self.api.begin_scan(full);
        let interval = if full {
            self.api.full_interval()
        } else {
            Duration::from_secs(1)
        };
        let next = self.api.now();
        let (max_pages, timeout) = if lower.is_none() {
            self.api.full_scan_budget()
        } else {
            (20, Duration::from_secs(60))
        };
        let deadline = next.checked_add(timeout).ok_or(Error::Deadline)?;
        let mut req = Requests {
            api: &mut self.api,
            next,
            deadline,
            pages: 0,
            max_pages,
            interval,
            floor: full.then_some(interval),
        };
        req.wait()?;
        let (before, scan) = req.api.probe(deadline)?;
        if before.source_kind != SourceKind::Api {
            return Err(Error::Drift);
        }
        before.validate()?;
        let mut restarted = false;
        'pass: loop {
            if let Some(m) = matched.as_deref_mut() {
                m.reset();
            }
            let mut rows = vec![];
            let mut counts = Counts::default();
            for (k, count) in [
                (Kind::Song, &mut counts.song),
                (Kind::Album, &mut counts.album),
                (Kind::Artist, &mut counts.artist),
            ] {
                let mut pages = vec![];
                let mut seen = BTreeSet::new();
                let mut previous = i64::MAX;
                let mut start = 0;
                loop {
                    let p = match req.page(k, start, size) {
                        Err(Error::Unauthorized) if full && !restarted => {
                            restarted = true;
                            // Until the replacement session is verified, a transient
                            // failure must not make the original 401 recoverable.
                            req.wait().map_err(|_| Error::Unauthorized)?;
                            req.api.begin_scan(true);
                            let (scope, identity) =
                                req.api.probe(deadline).map_err(|e| match e {
                                    Error::Forbidden | Error::Scope | Error::Isolation(..) => e,
                                    _ => Error::Unauthorized,
                                })?;
                            if scope != before || identity != scan {
                                return Err(Error::Scope);
                            }
                            if req.api.now() >= deadline {
                                return Err(Error::Unauthorized);
                            }
                            continue 'pass;
                        }
                        result => result?,
                    };
                    if start == 0 {
                        *count = p.total
                    }
                    if *count != p.total || p.rows.len() != size.min(p.total.saturating_sub(start))
                    {
                        return Err(Error::Drift);
                    }
                    if !full {
                        pages.push(p.clone());
                    }
                    for r in p.rows {
                        if r.doc.key.kind != k
                            || r.doc.key.id.is_empty()
                            || !before.libraries.contains(&r.doc.library)
                            || !seen.insert(r.doc.key.id.clone())
                            || (!full && r.updated_at > previous)
                        {
                            return Err(Error::Drift);
                        }
                        previous = r.updated_at;
                        if lower.is_none_or(|lo| previous >= lo) && !req.api.excluded(&r) {
                            if let Some(m) = matched.as_deref_mut() {
                                m.accept(r)?
                            } else {
                                rows.push(r)
                            }
                        }
                    }

                    if start + size >= *count || lower.is_some_and(|lo| previous < lo) {
                        break;
                    }
                    start += size;
                }
                if pages.len() > 1 {
                    for (i, p) in pages.into_iter().enumerate() {
                        if req.page(k, i * size, size)? != p {
                            return Err(Error::Drift);
                        }
                    }
                }
            }
            req.wait()?;
            let (after, end) = req.api.probe(deadline)?;
            if req.api.now() >= deadline {
                return Err(Error::Deadline);
            }
            if before != after {
                return Err(Error::Scope);
            }
            if end != scan {
                return Err(Error::Drift);
            }
            return Ok(Scan {
                before,
                after,
                scan,
                rows,
                complete: true,
                stable: true,
                authoritative_counts: counts,
            });
        }
    }
}

// Gregorian civil date to days relative to 1970-01-01 (March-based years).
fn days(y: i64, m: i64, d: i64) -> i64 {
    let y = y - i64::from(m <= 2);
    365 * y + y.div_euclid(4) - y.div_euclid(100)
        + y.div_euclid(400)
        + (153 * ((m + 9) % 12) + 2) / 5
        + d
        - 719469
}
fn number(s: &str) -> Result<i64> {
    if !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::Invalid);
    }
    s.parse().map_err(|_| Error::Invalid)
}
pub fn timestamp(s: &str) -> Result<i64> {
    if !s.is_ascii()
        || s.len() < 19
        || &s[4..5] != "-"
        || &s[7..8] != "-"
        || !matches!(&s[10..11], "T" | " ")
        || &s[13..14] != ":"
        || &s[16..17] != ":"
    {
        return Err(Error::Invalid);
    }
    let (y, m, d, h, min, sec) = (
        number(&s[..4])?,
        number(&s[5..7])?,
        number(&s[8..10])?,
        number(&s[11..13])?,
        number(&s[14..16])?,
        number(&s[17..19])?,
    );
    if !(1..=12).contains(&m)
        || d == 0
        || days(y, m, d) >= days(y + m / 12, m % 12 + 1, 1)
        || h >= 24
        || min >= 60
        || sec >= 60
    {
        return Err(Error::Invalid);
    }
    let mut tail = &s[19..];
    let mut ns = 0;
    if let Some(frac) = tail.strip_prefix('.') {
        let n = frac.bytes().take_while(u8::is_ascii_digit).count();
        if !(1..=9).contains(&n) {
            return Err(Error::Invalid);
        }
        ns = number(&frac[..n])? * 10i64.pow(9 - n as u32);
        tail = &frac[n..];
    }
    let offset = match tail {
        "" | "Z" => 0,
        v if v.len() == 6 && v.starts_with(['+', '-']) && &v[3..4] == ":" => {
            let (h, m) = (number(&v[1..3])?, number(&v[4..])?);
            if h > 23 || m > 59 {
                return Err(Error::Invalid);
            }
            (h * 3600 + m * 60) * if v.starts_with('-') { -1 } else { 1 }
        }
        _ => return Err(Error::Invalid),
    };
    (days(y, m, d) * 86400 + h * 3600 + min * 60 + sec - offset)
        .checked_mul(SECOND)
        .and_then(|n| n.checked_add(ns))
        .ok_or(Error::Invalid)
}
// A local timestamp may trail UTC by up to 23:59. Seek by the
// previous date alone so both separators and all offsets are covered.
// The index order is only a paging cursor, never a visibility test.
fn earliest_date(ns: i64) -> String {
    let date = ns.div_euclid(SECOND).div_euclid(86400) - 1;
    let mut y = 1970 + date.div_euclid(365);
    while days(y, 1, 1) > date {
        y -= 1
    }
    while days(y + 1, 1, 1) <= date {
        y += 1
    }
    let m = (1..=12).rev().find(|m| days(y, *m, 1) <= date).unwrap_or(1);
    format!("{y:04}-{m:02}-{:02}", date - days(y, m, 1) + 1)
}

#[derive(Serialize, PartialEq, Eq)]
struct Marker(Vec<(u64, u64, u64, i64, i64)>);
fn marker(path: &Path) -> Result<Marker> {
    let mut marks = vec![];
    for suffix in ["", "-wal", "-shm"] {
        let mut p = path.as_os_str().to_owned();
        p.push(suffix);
        let m = std::fs::symlink_metadata(p).map_err(|_| Error::Drift)?;
        if !m.is_file() {
            return Err(Error::Drift);
        }
        // SQLite readers can update SHM read marks.
        marks.push(if suffix == "-shm" {
            (m.dev(), m.ino(), 0, 0, 0)
        } else {
            (m.dev(), m.ino(), m.len(), m.mtime(), m.mtime_nsec())
        });
    }
    Ok(Marker(marks))
}
/// Read-only metadata projection supplied by the deployment. Each physical
/// ID must resolve to all of its independently verified library memberships.
pub trait WalProjection {
    fn probe(&mut self) -> Result<Scope>;
    fn records(&mut self, kind: Kind, id: &str, updated_at: i64) -> Result<Vec<Record>>;
}
pub struct WalSource<P> {
    pub path: PathBuf,
    pub projection: P,
    pub page_size: usize,
}
fn check_index(db: &Db, table: &str) -> Result<()> {
    for index in db.query(&format!("PRAGMA index_list({table})"), &[])? {
        if index[4] != "0" {
            continue;
        }
        let name = index[1].replace('"', "\"\"");
        let cols = db.query(&format!("PRAGMA index_info(\"{name}\")"), &[])?;
        if cols.len() >= 2 && cols[0][2] == "updated_at" && cols[1][2] == "id" {
            return Ok(());
        }
    }
    Err(Error::Invalid)
}
impl<P: WalProjection> Source for WalSource<P> {
    fn scan(&mut self, lower: Option<i64>) -> Result<Scan> {
        self.scan_with(lower, None)
    }
    fn compare(&mut self, matched: &mut Matches<'_>) -> Result<Scan> {
        self.scan_with(None, Some(matched))
    }
}
impl<P: WalProjection> WalSource<P> {
    pub fn scan_with(
        &mut self,
        lower: Option<i64>,
        mut matched: Option<&mut Matches<'_>>,
    ) -> Result<Scan> {
        if !(500..=2000).contains(&self.page_size) {
            return Err(Error::Invalid);
        }
        let path = self.path.canonicalize().map_err(|_| Error::Storage)?;
        let mark = marker(&path)?;
        let db = Db::open(&path, true)?;
        let version = db.one("PRAGMA data_version")?;
        let check = || {
            if marker(&path)? != mark || db.one("PRAGMA data_version")? != version {
                return Err(Error::Drift);
            }
            Ok(())
        };
        let mut before = self.projection.probe()?;
        let file_id = Some((mark.0[0].0, mark.0[0].1));
        before.db_identity = file_id;
        before.validate()?;
        let props = db.query(
            "SELECT key,value FROM property
             WHERE key IN ('InstanceUUID','IDGeneration') ORDER BY key",
            &[],
        )?;
        let libs = db
            .query("SELECT id FROM library ORDER BY id", &[])?
            .into_iter()
            .map(|mut r| r.remove(0))
            .collect::<BTreeSet<_>>();
        if before.source_kind != SourceKind::Db
            || before.db_file.as_deref() != path.to_str()
            || libs != before.libraries
            || props.len() != 2
            || props[0][1] != before.id_generation
            || props[1][1] != before.instance_uuid
        {
            return Err(Error::Scope);
        }
        let mut counts = Counts::default();
        let mut rows = vec![];
        for (table, k, count) in [
            ("media_file", Kind::Song, &mut counts.song),
            ("album", Kind::Album, &mut counts.album),
            ("artist", Kind::Artist, &mut counts.artist),
        ] {
            check_index(&db, table)?;
            *count = db
                .one(&format!("SELECT count(*) FROM {table}"))?
                .parse()
                .map_err(|_| Error::Storage)?;
            if *count == 0 {
                continue;
            }
            let missing = format!(
                "SELECT 1 FROM {table}
                WHERE updated_at IS NULL OR id IS NULL OR id='' LIMIT 1"
            );
            if !db.query(&missing, &[])?.is_empty() {
                return Err(Error::Invalid);
            }
            let bounds = db.query(
                &format!("SELECT min(updated_at),max(updated_at) FROM {table}"),
                &[],
            )?;
            let upper = &bounds[0][1];
            timestamp(upper)?;
            timestamp(&bounds[0][0])?;
            let mut cursor = lower.map(earliest_date).unwrap_or_default();
            let mut id = String::new();
            let mut seen = BTreeSet::new();
            let sql = format!(
                "SELECT updated_at,id FROM {table}
                WHERE (updated_at,id)>(?,?) AND updated_at<=? ORDER BY updated_at,id LIMIT ?"
            );
            let size = self.page_size.to_string();
            loop {
                let page = db.query(&sql, &[&cursor, &id, upper, &size])?;
                check()?;
                for r in &page {
                    cursor.clone_from(&r[0]);
                    id.clone_from(&r[1]);
                    let stamp = timestamp(&cursor)?;
                    if !seen.insert(id.clone()) {
                        return Err(Error::Drift);
                    }
                    if lower.is_some_and(|lo| stamp < lo) {
                        continue;
                    }
                    let records = self.projection.records(k, &id, stamp)?;
                    if records.is_empty()
                        || records.iter().any(|r| {
                            r.updated_at != stamp || r.doc.key.kind != k || r.doc.key.id != id
                        })
                    {
                        return Err(Error::Drift);
                    }
                    if let Some(m) = matched.as_deref_mut() {
                        for row in records {
                            m.accept(row)?
                        }
                    } else {
                        rows.extend(records);
                    }
                    if lower.is_some() && rows.len() > MAX_CLOSURE {
                        return Err(Error::Limit("closure"));
                    }
                }
                check()?;
                if page.len() < self.page_size {
                    break;
                }
            }
            if lower.is_none() && seen.len() != *count {
                return Err(Error::Inventory);
            }
        }
        let mut after = self.projection.probe()?;
        after.db_identity = file_id;
        check()?;
        if after != before {
            return Err(Error::Scope);
        }
        Ok(Scan {
            before,
            after,
            complete: true,
            stable: true,
            authoritative_counts: counts,
            scan: digest(&mark)?,
            rows,
        })
    }
}
