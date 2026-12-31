use super::{
    journal::{hash, Binding},
    sync::{self, Api, ApiSource, Error, Page, Response, Result, Scan, Scope, Source, SourceKind},
    watch, Pool, SyncConfig,
};
use axum::{
    body::{to_bytes, Body},
    extract::Request,
    http::{HeaderMap, HeaderValue},
};
use md5::{Digest, Md5};
mod authorization;
mod projection;
#[cfg(test)]
mod tests;
mod wal;
use projection::{missing, record};
use search_runtime::{isolation::Record, AuthEpoch, Kind};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    io,
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::runtime::Handle;

fn retry_delay(value: &str) -> Option<Duration> {
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let fields: Vec<_> = value.split_ascii_whitespace().collect();
    let [_, day, month, year, time, "GMT"] = fields.as_slice() else {
        return None;
    };
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ]
    .iter()
    .position(|name| name == month)?
        + 1;
    let stamp = sync::timestamp(&format!("{year}-{month:02}-{day}T{time}Z")).ok()?;
    let at = Duration::from_nanos(stamp.try_into().ok()?);
    Some(at.saturating_sub(SystemTime::now().duration_since(UNIX_EPOCH).ok()?))
}

async fn retry_wait(backoff: &mut Duration, minimum: Duration, deadline: Instant) -> Result<()> {
    *backoff = (*backoff * 2).min(Duration::from_secs(2));
    let delay = minimum.max(*backoff);
    if delay >= deadline.saturating_duration_since(Instant::now()) {
        return Err(Error::Deadline);
    }
    tokio::time::sleep(delay).await;
    Ok(())
}

#[derive(Default)]
pub(super) struct Diagnostic {
    pub stage: &'static str,
    pub kind: &'static str,
    pub pass: u32,
    subcode: Option<&'static str>,
    conversion: Option<u32>,
    entity: Option<&'static str>,
    offset: Option<usize>,
    status: Option<u16>,
    total: Option<usize>,
    expected_visible: Option<[usize; 3]>,
    actual_visible: Option<[usize; 3]>,
    native_missing_by_kind: Option<[usize; 3]>,
}
/// All triples follow Python's song, album, artist order.
#[derive(Default)]
pub(super) struct VisibleTotals {
    pub manual: [usize; 3],
    pub native_d: [usize; 3],
    pub actual: [usize; 3],
}
impl Diagnostic {
    pub(super) fn validate_visible(
        &mut self,
        physical: [usize; 3],
        present: [usize; 3],
        expected: Option<[usize; 3]>,
        totals: VisibleTotals,
    ) -> bool {
        let VisibleTotals {
            manual,
            native_d,
            actual,
        } = totals;
        self.expected_visible = expected;
        self.actual_visible = Some(actual);
        let mut missing = [0; 3];
        self.native_missing_by_kind = (0..3)
            .try_for_each(|i| {
                missing[i] = physical[i].checked_sub(present[i])?;
                Some(())
            })
            .map(|()| missing);
        let mut pre_missing = [0; 3];
        let valid = self.native_missing_by_kind.is_some()
            && manual == [2,0,1]
            && native_d.into_iter().try_fold(0usize, usize::checked_add).is_some_and(|n| n <= 5)
            && (0..3).all(|i| {
                let Some(before) = physical[i].checked_sub(manual[i]).and_then(|n| n.checked_sub(native_d[i])) else {return false};
                pre_missing[i] = before;
                before.checked_sub(missing[i]) == Some(actual[i])
            })
            // Legacy manifests include missing rows consistently across all kinds.
            && expected.is_none_or(|e| e == actual || e == pre_missing);
        if !valid {
            self.error(&Error::Isolation("binding.visible", "inventory"));
        }
        valid
    }
    pub fn fields(&self) -> Value {
        let delta = self
            .expected_visible
            .zip(self.actual_visible)
            .map(|(e, a)| [0, 1, 2].map(|i| e[i] as i128 - a[i] as i128));
        json!({
            "expected_visible":self.expected_visible,
            "actual_visible":self.actual_visible,
            "native_missing_by_kind":self.native_missing_by_kind,
            "visible_delta":delta,
            "last_error_subcode":self.subcode,"last_error_conversion_pass":self.conversion,"last_error_stage":self.stage,"last_error_kind":self.kind,"last_error_pass":self.pass,"last_error_entity":self.entity,"last_error_offset":self.offset,"last_error_status":self.status,"last_error_total":self.total})
    }
    pub fn error(&mut self, error: &Error) {
        self.kind = match error {
            Error::Invalid => "invalid",
            Error::Inventory => "inventory",
            Error::Scope => "scope",
            Error::Deadline => "deadline",
            Error::Drift => "drift",
            Error::Unauthorized => "unauthorized",
            Error::Forbidden => "forbidden",
            Error::Storage => "storage",
            Error::Closure
            | Error::MissingSongArtist
            | Error::MissingAlbumArtist
            | Error::CrossLibrary => {
                self.subcode = Some(match error {
                    Error::CrossLibrary => "closure.cross_library",
                    Error::MissingSongArtist => "closure.song.artist.missing_target",
                    Error::MissingAlbumArtist => "closure.album.artist.missing_target",
                    _ => "closure.song.album.missing_target",
                });
                "closure"
            }
            Error::Isolation(code, entity) => {
                self.subcode = Some(code);
                self.entity = Some(entity);
                self.conversion = Some(if self.stage == "inventory" && self.pass > 0 {
                    1
                } else {
                    self.pass
                });
                "name"
            }
            Error::Name => "name",
            Error::Binding => "binding",
            Error::Conflict => "conflict",
            Error::Pending => "pending",
            Error::Receipt => "receipt",
            Error::CandidateRequired(c) => c.reason,
            Error::Limit(_) => "limit",
            _ => "sync",
        };
    }
    pub fn stage(&mut self, stage: &'static str) {
        *self = Self {
            stage,
            pass: self.pass,
            kind: "invalid",
            ..Default::default()
        };
    }
}
pub(super) struct Upstream {
    pub directories: crate::album_merge::directory::Store,
    pub album_hints: crate::album_merge::Hints,
    pub expected: Option<Scope>,
    pub progress: Option<std::sync::Weak<super::Disk>>,
    pub config: SyncConfig,
    pub failed: bool,
    pub policy: super::Policy,
    pub gate: Option<super::quarantine::Gate>,
    pub bootstrap: bool,
    manual: BTreeSet<(String, String)>,
    pub diag: Diagnostic,
    full: bool,
    full_totals: [Option<usize>; 3],
    created: Option<i64>,
    missing: sync::MissingRows,
    known: std::sync::Arc<sync::MissingKeys>,
    binding: Binding,
    pool: Pool,
    url: String,
    stop: watch::Receiver<sync::Cancellation>,
    cancel: sync::Cancellation,
    token: Option<HeaderValue>,
    libraries: BTreeSet<String>,
    authorization: authorization::Lease,
}
impl Upstream {
    pub fn new(
        config: SyncConfig,
        binding: Binding,
        pool: Pool,
        url: String,
        stop: watch::Receiver<sync::Cancellation>,
        root: &Path,
    ) -> Self {
        let cancel = stop.borrow().clone();
        Self {
            // DB sync must never open or recover a previous directory projection.
            directories: if config.mode == "api" {
                crate::album_merge::directory::Store::new(root)
            } else {
                Default::default()
            },
            album_hints: Default::default(),
            expected: None,
            progress: None,
            cancel,
            config,
            binding,
            pool,
            url,
            stop,
            failed: false,
            policy: super::Policy {
                version: "v3".into(),
                ..Default::default()
            },
            gate: None,
            bootstrap: false,
            manual: Default::default(),
            diag: Default::default(),
            full: false,
            full_totals: [None; 3],
            created: None,
            missing: Default::default(),
            known: Default::default(),
            token: None,
            libraries: Default::default(),
            authorization: authorization::Lease::new(root),
        }
    }
    pub fn refuse(&mut self, code: &'static str) -> super::journal::Failure {
        self.diag.error(&Error::Isolation(code, "inventory"));
        super::journal::Failure::Invalid
    }
    fn scope(&self, uuid: String, generation: String, db_file: Option<String>) -> Scope {
        let database = db_file.is_some();
        Scope {
            source_kind: if database {
                SourceKind::Db
            } else {
                SourceKind::Api
            },
            source_key: self.binding.source_key.clone(),
            source_instance: self.binding.source_instance.clone(),
            owner_fingerprint: self.binding.owner_fingerprint.clone(),
            instance_uuid: uuid,
            canonical_url: (!database).then(|| self.url.clone()),
            db_file,
            db_identity: None,
            libraries: self.libraries.clone(),
            observed_libraries: self.libraries.clone(),
            schema: "navidrome-v3".into(),
            id_generation: generation,
            normalizer: "v3".into(),
            capabilities: ["song".into(), "album".into(), "artist".into()].into(),
            authorization_epoch: AuthEpoch(0),
        }
    }
    fn fetch(&mut self, request: Request, deadline: Instant) -> Result<(HeaderMap, Value)> {
        self.cancel.check()?;
        let (parts, body) = request.into_parts();
        let payload = Handle::current()
            .block_on(to_bytes(body, 16 << 20))
            .map_err(|_| Error::Invalid)?;
        let mut backoff = Duration::from_millis(20);
        loop {
            self.cancel.check()?;
            if Instant::now() >= deadline {
                return Err(Error::Deadline);
            }
            let request = Request::from_parts(parts.clone(), Body::from(payload.clone()));
            let exchange = async {
                let limit = deadline.min(Instant::now() + Duration::from_secs(60));
                let response = self.pool.search(request, limit.into()).await;
                let status = response.status().as_u16();
                self.diag.status = Some(status);
                match status {
                    // Pool maps transient connection failures/timeouts to 502.
                    429 | 500 | 502..=504 => {
                        let delay = response
                            .headers()
                            .get("retry-after")
                            .and_then(|v| retry_delay(v.to_str().ok()?))
                            .unwrap_or(if status == 429 {
                                Duration::from_secs(1)
                            } else {
                                Duration::ZERO
                            });
                        drop(response);
                        retry_wait(&mut backoff, delay, deadline).await?;
                        return Ok(None);
                    }
                    200 => (),
                    401 => return Err(Error::Unauthorized),
                    403 => return Err(Error::Forbidden),
                    _ => return Err(Error::Drift),
                }
                let (parts, body) = response.into_parts();
                self.diag.total = parts
                    .headers
                    .get("x-total-count")
                    .and_then(|value| value.to_str().ok()?.parse().ok());
                let bytes = match to_bytes(body, 16 << 20).await {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        if std::error::Error::source(&error)
                            .is_some_and(|cause| cause.is::<http_body_util::LengthLimitError>())
                        {
                            return Err(Error::Drift);
                        }
                        retry_wait(&mut backoff, Duration::ZERO, deadline).await?;
                        return Ok(None);
                    }
                };
                let body = serde_json::from_slice::<Value>(&bytes).map_err(|_| Error::Invalid)?;
                Ok(Some((parts.headers, body)))
            };
            let result = Handle::current().block_on(async {
                tokio::select! {
                    _ = self.stop.changed() => Err(Error::Deadline),
                    result = exchange => result,
                }
            });
            if matches!(result, Err(Error::Unauthorized | Error::Forbidden)) {
                self.authorization.revoke().map_err(|_| Error::Storage)?;
            }
            let Some((headers, body)) = result? else {
                continue;
            };
            if let Some(token) = headers.get("x-nd-authorization") {
                let raw = token.to_str().map_err(|_| Error::Unauthorized)?;
                let mut bearer = HeaderValue::from_str(&format!(
                    "Bearer {}",
                    raw.strip_prefix("Bearer ").unwrap_or(raw)
                ))
                .map_err(|_| Error::Unauthorized)?;
                bearer.set_sensitive(true);
                self.token = Some(bearer);
            }
            return Ok((headers, body));
        }
    }
}
impl Source for Upstream {
    fn cancellation(&self) -> sync::Cancellation {
        self.cancel.clone()
    }
    fn isolation_error(&mut self, error: &Error) {
        self.failed = true;
        self.diag.error(error);
    }
    fn take_missing_rows(&mut self) -> sync::MissingRows {
        std::mem::take(&mut self.missing)
    }
    fn scan(&mut self, lower: Option<i64>) -> Result<Scan> {
        self.scan_with(lower, None)
    }
    fn scan_incremental(
        &mut self,
        lower: i64,
        known: &std::sync::Arc<sync::MissingKeys>,
    ) -> Result<Scan> {
        self.known = known.clone();
        let result = self.scan(Some(lower));
        self.known = Default::default();
        result
    }
    fn compare(&mut self, m: &mut sync::Matches<'_>) -> Result<Scan> {
        self.scan_with(None, Some(m))
    }
}
impl Upstream {
    pub fn authorize_local(&mut self, expected: &Scope) -> io::Result<()> {
        match self.config.mode {
            "api" => self.authorization.verify(expected),
            "db" => self
                .authorize(expected)
                .map_err(|_| io::ErrorKind::InvalidData.into()),
            _ => Err(io::ErrorKind::PermissionDenied.into()),
        }
    }

    pub fn authorize(&mut self, expected: &Scope) -> Result<()> {
        let current = match self.config.mode {
            "api" => self.probe(Instant::now() + Duration::from_secs(60))?.0,
            "db" => self.read_database(None, None, true)?.before,
            _ => return Ok(()),
        };
        if current != *expected {
            if self.config.mode == "api" {
                self.authorization.revoke().map_err(|_| Error::Storage)?;
            }
            return Err(Error::Scope);
        }
        if self.config.mode == "api" {
            self.authorization
                .record(&current)
                .map_err(|_| Error::Storage)?;
        }
        Ok(())
    }
    fn scan_with(
        &mut self,
        lower: Option<i64>,
        matched: Option<&mut sync::Matches<'_>>,
    ) -> Result<Scan> {
        self.cancel.check()?;
        if lower.is_none() {
            self.diag.pass += 1;
            self.album_hints.clear();
            if matched.is_none() {
                self.full_totals = [None; 3];
            }
        }
        if let Some(disk) = self.progress.as_ref().and_then(|p| p.upgrade()) {
            let mut a = disk.activity.write().unwrap();
            a.stage = "scan";
            if lower.is_none() && a.mode == "incremental" {
                a.mode = "full";
                a.reason = "suspected_removal";
            }
        }
        // Full inventory publishes only after the comparison pass succeeds.
        self.directories.begin(lower.is_none(), matched.is_some());
        self.diag.stage("scan");
        self.manual.clear();
        self.missing.clear();
        let result = if self.config.mode == "db" {
            self.database(lower, matched)
        } else {
            ApiSource {
                api: &mut *self,
                page_size: 500,
            }
            .scan_with(lower, matched)
        };
        let result = result.and_then(|mut scan| {
            if self
                .expected
                .as_ref()
                .is_some_and(|scope| scope != &scan.before || scope != &scan.after)
            {
                return Err(Error::Scope);
            }
            if let Some(g) = &self.gate {
                if lower.is_none() && self.manual.len() != 3 {
                    return Err(Error::Isolation("project.manual_count", "inventory"));
                }
                if self.bootstrap && scan.authoritative_counts != g.physical {
                    return Err(Error::Isolation("binding.identity", "inventory"));
                }
            }
            if lower.is_some() {
                if self.directories.incomplete(&scan.authoritative_counts) {
                    return Err(Error::InventoryDue);
                }
                // Partial pages retain physical totals, including unseen missing keys.
                if self.missing.iter().any(|((kind, id), row)| {
                    self.known.get(kind).and_then(|keys| keys.get(id)) != Some(&row.libraries)
                }) {
                    return Err(Error::InventoryDue);
                }
            } else if !self.missing.is_empty() {
                scan.scan = hash(
                    serde_json::to_vec(&(&scan.scan, self.missing.keys().collect::<Vec<_>>()))
                        .map_err(|_| Error::Invalid)?
                        .as_slice(),
                );
                for (kind, _) in self.missing.keys() {
                    let count = match kind.as_str() {
                        "song" => &mut scan.authoritative_counts.song,
                        "album" => &mut scan.authoritative_counts.album,
                        _ => &mut scan.authoritative_counts.artist,
                    };
                    *count = count
                        .checked_sub(1)
                        .ok_or(Error::Isolation("binding.visible", "inventory"))?;
                }
            }
            Ok(scan)
        });
        let result = if self.config.mode == "api" {
            let update = match &result {
                Ok(scan) => self.authorization.record(&scan.after),
                Err(Error::Scope | Error::Unauthorized | Error::Forbidden) => {
                    self.authorization.revoke()
                }
                _ => Ok(()),
            };
            update.map_err(|_| Error::Storage).and(result)
        } else {
            result
        };
        if let Err(error) = &result {
            self.diag.error(error)
        } else {
            self.diag.stage("inventory")
        }
        if let Some(disk) = self.progress.as_ref().and_then(|p| p.upgrade()) {
            disk.activity.write().unwrap().stage = "verify";
        }
        self.failed =
            matches!(&result, Err(error) if !matches!(error,Error::Limit(_)|Error::InventoryDue));
        result
    }
}
impl Api for &mut Upstream {
    fn excluded(&self, r: &Record) -> bool {
        !self.missing.is_empty()
            && self.missing.contains_key(&(
                match r.doc.key.kind {
                    Kind::Song => "song",
                    Kind::Album => "album",
                    Kind::Artist => "artist",
                }
                .into(),
                r.doc.key.id.clone(),
            ))
    }
    fn begin_scan(&mut self, full: bool) {
        self.full = full;
        self.manual.clear();
        self.missing.clear();
        self.created = None;
    }
    fn full_interval(&self) -> Duration {
        Duration::from_millis(
            crate::config::setting("FULL_PAGE_INTERVAL_MS", &["SEARCH_FULL_PAGE_INTERVAL_MS"])
                .ok()
                .flatten()
                .and_then(|v| v.parse().ok())
                .unwrap_or(20),
        )
    }
    fn full_scan_budget(&self) -> (usize, Duration) {
        (7200, Duration::from_secs(10800))
    }
    fn sleep(&mut self, duration: Duration) {
        Handle::current().block_on(async {
            let _ = tokio::time::timeout(duration, self.stop.changed()).await;
        });
    }
    fn probe(&mut self, deadline: Instant) -> Result<(Scope, String)> {
        Upstream::probe(self, deadline)
    }
    fn descending(
        &mut self,
        kind: Kind,
        start: usize,
        end: usize,
        deadline: Instant,
    ) -> Result<Response> {
        self.page_api(kind, start, end, deadline)
    }
}

impl Upstream {
    fn probe(&mut self, deadline: Instant) -> Result<(Scope, String)> {
        // Do not let a subsequent page failure mask a scope revocation.
        let result = self.probe_api(deadline).and_then(|observation| {
            if self.expected.as_ref().is_some_and(|s| s != &observation.0) {
                return Err(Error::Scope);
            }
            Ok(observation)
        });
        if matches!(
            result,
            Err(Error::Unauthorized | Error::Forbidden | Error::Scope | Error::Isolation(..))
        ) {
            self.authorization.revoke().map_err(|_| Error::Storage)?;
        }
        result
    }

    fn probe_api(&mut self, deadline: Instant) -> Result<(Scope, String)> {
        self.diag.stage("probe");
        let user = self.config.user.as_deref().ok_or(Error::Invalid)?;
        let password = self.config.password.as_deref().ok_or(Error::Invalid)?;
        let salt = format!("{:016x}", getrandom::u64().map_err(|_| Error::Invalid)?);
        let token = format!(
            "{:x}",
            Md5::new()
                .chain_update(password)
                .chain_update(&salt)
                .finalize()
        );
        let form = form_urlencoded::Serializer::new(String::new())
            .extend_pairs([
                ("u", user),
                ("t", &token),
                ("s", &salt),
                ("f", "json"),
                ("v", "1.16.1"),
                ("c", "Sonara"),
            ])
            .finish();
        let login = json!({"username":user,"password":password}).to_string();
        let request = Request::post("/auth/login")
            .header("content-type", "application/json")
            .body(Body::from(login))
            .map_err(|_| Error::Invalid)?;
        let (_, login) = self.fetch(request, deadline)?;
        if login["isAdmin"] == true {
            return Err(Error::Forbidden);
        }
        let token = login["token"]
            .as_str()
            .filter(|token| !token.is_empty())
            .ok_or(Error::Unauthorized)?;
        let mut header =
            HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| Error::Invalid)?;
        header.set_sensitive(true);
        self.token = Some(header);
        let request = Request::post("/rest/getMusicFolders.view")
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Body::from(form))
            .map_err(|_| Error::Invalid)?;
        let (_, body) = self.fetch(request, deadline)?;
        let root = &body["subsonic-response"];
        if root["status"] != "ok" {
            return Err(Error::Forbidden);
        }
        self.libraries = root["musicFolders"]["musicFolder"]
            .as_array()
            .ok_or(Error::Scope)?
            .iter()
            .map(|folder| {
                self.cancel.check()?;
                folder["id"]
                    .as_i64()
                    .filter(|id| *id > 0 && *id <= i32::MAX as i64)
                    .map(|id| id.to_string())
                    .ok_or(Error::Scope)
            })
            .collect::<Result<_>>()?;
        let uuid = login["instanceUuid"]
            .as_str()
            .or(root["instanceUuid"].as_str())
            .map(str::to_owned)
            .unwrap_or_else(|| hash(self.url.as_bytes()));
        let generation = login["idGeneration"]
            .as_u64()
            .or(root["idGeneration"].as_u64())
            .map_or("unknown".into(), |id| id.to_string());
        if let Some(g) = &self.gate {
            if self.libraries != ["1".to_string()].into()
                || self.binding.source_key != g.source
                || super::quarantine::api_key(
                    &self.url,
                    self.config.user.as_deref().ok_or(Error::Scope)?,
                    &uuid,
                    &generation,
                ) != g.source
                || ["idGeneration", "instanceUuid"].iter().any(|&key| {
                    !login[key].is_null() && !root[key].is_null() && login[key] != root[key]
                })
            {
                return Err(Error::Isolation("binding.identity", "inventory"));
            }
        }
        let scope = self.scope(uuid, generation, None);
        Ok((scope, hash(root["musicFolders"].to_string().as_bytes())))
    }
    // Pin physical counts before filtering missing rows. A changed count on
    // the first comparison page already disproves the pair, even if the
    // entire prefix still matches. Only a new inventory can reset the pins.
    fn pin_total(&mut self, kind: Kind, total: usize) -> Result<()> {
        if self.full && *self.full_totals[kind as usize].get_or_insert(total) != total {
            return Err(Error::Drift);
        }
        Ok(())
    }
    fn page_api(
        &mut self,
        kind: Kind,
        start: usize,
        end: usize,
        deadline: Instant,
    ) -> Result<Response> {
        let endpoint = match kind {
            Kind::Song => "song",
            Kind::Album => "album",
            Kind::Artist => "artist",
        };
        self.diag.stage("page");
        self.diag.entity = Some(endpoint);
        self.diag.offset = Some(start);
        if start == 0 {
            self.created = None;
        }
        let sort = if self.full {
            "created_at&_order=ASC"
        } else {
            "updated_at&_order=DESC"
        };
        let request = Request::get(format!(
            "/api/{endpoint}?_sort={sort}&_start={start}&_end={end}"
        ))
        .header(
            "x-nd-authorization",
            self.token.as_ref().ok_or(Error::Unauthorized)?,
        )
        .body(Body::empty())
        .map_err(|_| Error::Invalid)?;
        let (headers, body) = self.fetch(request, deadline)?;
        let total = headers
            .get("x-total-count")
            .and_then(|value| value.to_str().ok()?.parse().ok())
            .ok_or(Error::Inventory)?;
        self.diag.total = Some(total);
        self.pin_total(kind, total)?;
        let rows = body
            .as_array()
            .ok_or(Error::Invalid)?
            .iter()
            .map(|row| {
                self.cancel.check()?;
                let field = |key: &str| row[key].as_str().ok_or(Error::Invalid);
                let library = row
                    .get("libraryId")
                    .or_else(|| row.get("library_id"))
                    .or_else(|| row.get("musicFolderId"));
                let library = match library {
                    Some(value) => value
                        .as_i64()
                        .map(|id| id.to_string())
                        .ok_or(Error::Scope)?,
                    None if self.libraries.len() == 1 => self.libraries.first().unwrap().clone(),
                    None => return Err(Error::Scope),
                };
                if ["libraryId", "library_id", "musicFolderId"]
                    .iter()
                    .filter_map(|key| row.get(*key))
                    .any(|value| value.as_i64().map(|id| id.to_string()).as_ref() != Some(&library))
                {
                    return Err(Error::Scope);
                }
                let updated =
                    sync::timestamp(field("updatedAt").or_else(|_| field("updated_at"))?)?;
                if self.full {
                    if let Some(raw) = row.get("createdAt").or_else(|| row.get("created_at")) {
                        let created = sync::timestamp(raw.as_str().ok_or(Error::Invalid)?)?;
                        if self.created.is_some_and(|prev| created < prev) {
                            return Err(Error::Drift);
                        }
                        self.created = Some(created);
                    }
                }
                let absent = missing(row)?;
                let id = field("id")?;
                let raw = field(if kind == Kind::Song { "title" } else { "name" })?;
                if self
                    .policy
                    .manual(&self.binding.source_key, kind, id, &library, raw, absent)?
                {
                    if kind == Kind::Song
                        && !["libraryId", "library_id", "musicFolderId"]
                            .iter()
                            .any(|k| row.get(*k).is_some())
                    {
                        return Err(Error::Isolation("binding.identity", endpoint));
                    }
                    if self.full && !self.manual.insert((endpoint.into(), id.into())) {
                        return Err(Error::Isolation("binding.duplicate", endpoint));
                    }
                }
                let projected = record(kind, id, raw, &library, updated, row, SourceKind::Api)?;
                if !absent {
                    self.observe_album(&projected, row);
                    self.directories.observe(&projected, row, &self.album_hints);
                }
                if absent {
                    self.policy
                        .validate_missing(&self.binding.source_key, projected.clone())?;
                    self.missing.insert(
                        (endpoint.into(), field("id")?.into()),
                        sync::MissingRow {
                            libraries: vec![library.clone()],
                            raw: row.clone(),
                        },
                    );
                } else if self
                    .known
                    .get(endpoint)
                    .is_some_and(|keys| keys.contains_key(id))
                {
                    return Err(Error::InventoryDue);
                }
                Ok(projected)
            })
            .collect::<Result<_>>()?;
        Ok(Response::Http200(Page { total, rows }))
    }
}
