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
mod projection;
#[cfg(test)]
mod tests;
mod wal;
use projection::{missing, record};
use search_runtime::{isolation::Record, AuthEpoch, Kind};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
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

#[derive(Default)]
pub(super) struct Diagnostic {
    pub stage: &'static str,
    pub kind: &'static str,
    pub pass: u32,
    entity: Option<&'static str>,
    offset: Option<usize>,
    status: Option<u16>,
    total: Option<usize>,
}
impl Diagnostic {
    pub fn fields(&self) -> Value {
        json!({"last_error_stage":self.stage,"last_error_kind":self.kind,"last_error_pass":self.pass,"last_error_entity":self.entity,"last_error_offset":self.offset,"last_error_status":self.status,"last_error_total":self.total})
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
            Error::Closure => "closure",
            Error::Name => "name",
            Error::Binding => "binding",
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
    pub config: SyncConfig,
    pub failed: bool,
    pub diag: Diagnostic,
    full: bool,
    created: Option<i64>,
    missing: sync::MissingRows,
    binding: Binding,
    pool: Pool,
    url: String,
    stop: watch::Receiver<sync::Cancellation>,
    cancel: sync::Cancellation,
    token: Option<HeaderValue>,
    libraries: BTreeSet<String>,
}
impl Upstream {
    pub fn new(
        config: SyncConfig,
        binding: Binding,
        pool: Pool,
        url: String,
        stop: watch::Receiver<sync::Cancellation>,
    ) -> Self {
        let cancel = stop.borrow().clone();
        Self {
            cancel,
            config,
            binding,
            pool,
            url,
            stop,
            failed: false,
            diag: Default::default(),
            full: false,
            created: None,
            missing: Default::default(),
            token: None,
            libraries: Default::default(),
        }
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
        loop {
            let request = Request::from_parts(parts.clone(), Body::from(payload.clone()));
            let exchange = async {
                let limit = deadline.min(Instant::now() + Duration::from_secs(60));
                let response = self.pool.search(request, limit.into()).await;
                let status = response.status().as_u16();
                self.diag.status = Some(status);
                match status {
                    429 => {
                        let delay = response
                            .headers()
                            .get("retry-after")
                            .and_then(|v| retry_delay(v.to_str().ok()?))
                            .unwrap_or(Duration::from_secs(1));
                        if delay >= deadline.saturating_duration_since(Instant::now()) {
                            return Err(Error::Deadline);
                        }
                        tokio::time::sleep(delay).await;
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
                let bytes = to_bytes(body, 16 << 20).await.map_err(|_| Error::Drift)?;
                let body = serde_json::from_slice::<Value>(&bytes).map_err(|_| Error::Invalid)?;
                Ok(Some((parts.headers, body)))
            };
            let Some((headers, body)) = Handle::current().block_on(async {
                tokio::select! {
                    _ = self.stop.changed() => Err(Error::Deadline),
                    result = exchange => result,
                }
            })?
            else {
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
    fn take_missing_rows(&mut self) -> sync::MissingRows {
        std::mem::take(&mut self.missing)
    }
    fn scan(&mut self, lower: Option<i64>) -> Result<Scan> {
        self.cancel.check()?;
        if lower.is_none() {
            self.diag.pass += 1;
        }
        self.diag.stage("scan");
        self.missing.clear();
        let result = if self.config.mode == "db" {
            self.database(lower)
        } else {
            ApiSource {
                api: &mut *self,
                page_size: 500,
            }
            .scan(lower)
        };
        let result = result.and_then(|mut scan| {
            if !self.missing.is_empty() {
                if lower.is_some() {
                    return Err(Error::InventoryDue);
                }
                scan.scan = hash(
                    serde_json::to_vec(&(&scan.scan, self.missing.keys().collect::<Vec<_>>()))
                        .map_err(|_| Error::Invalid)?
                        .as_slice(),
                );
                scan.rows.retain(|row| {
                    let kind = match row.doc.key.kind {
                        Kind::Song => "song",
                        Kind::Album => "album",
                        Kind::Artist => "artist",
                    };
                    !self
                        .missing
                        .contains_key(&(kind.to_string(), row.doc.key.id.clone()))
                });
                for (kind, _) in self.missing.keys() {
                    match kind.as_str() {
                        "song" => scan.authoritative_counts.song -= 1,
                        "album" => scan.authoritative_counts.album -= 1,
                        _ => scan.authoritative_counts.artist -= 1,
                    }
                }
            }
            Ok(scan)
        });
        if let Err(error) = &result {
            self.diag.error(error)
        } else {
            self.diag.stage("inventory")
        }
        self.failed =
            matches!(&result, Err(error) if !matches!(error,Error::Limit(_)|Error::InventoryDue));
        result
    }
}
impl Api for &mut Upstream {
    fn begin_scan(&mut self, full: bool) {
        self.full = full;
        self.missing.clear();
        self.created = None;
    }
    fn full_interval(&self) -> Duration {
        Duration::from_millis(
            std::env::var("SEARCH_FULL_PAGE_INTERVAL_MS")
                .ok()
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
        let scope = self.scope(uuid, generation, None);
        Ok((scope, hash(root["musicFolders"].to_string().as_bytes())))
    }
    fn descending(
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
                if missing(row)? {
                    self.missing.insert(
                        (endpoint.into(), field("id")?.into()),
                        sync::MissingRow {
                            libraries: vec![library.clone()],
                            raw: row.clone(),
                        },
                    );
                }
                record(
                    kind,
                    field("id")?,
                    field(if kind == Kind::Song { "title" } else { "name" })?,
                    &library,
                    updated,
                    row,
                )
            })
            .collect::<Result<_>>()?;
        Ok(Response::Page(Page { total, rows }))
    }
}
