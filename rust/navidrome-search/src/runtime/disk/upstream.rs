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
mod wal;
use search_runtime::{isolation::Record, AuthEpoch, Kind};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};
use tokio::runtime::Handle;

pub(super) struct Upstream {
    pub config: SyncConfig,
    pub failed: bool,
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
        let exchange = async {
            let limit = deadline.min(Instant::now() + Duration::from_secs(60));
            let response = self.pool.search(request, limit.into()).await;
            match response.status().as_u16() {
                200 => (),
                401 => return Err(Error::Unauthorized),
                403 => return Err(Error::Forbidden),
                _ => return Err(Error::Drift),
            }
            let (parts, body) = response.into_parts();
            let bytes = to_bytes(body, sync::MAX_FRAME)
                .await
                .map_err(|_| Error::Drift)?;
            let body = serde_json::from_slice::<Value>(&bytes).map_err(|_| Error::Invalid)?;
            Ok((parts.headers, body))
        };
        let (headers, body) = Handle::current().block_on(async {
            tokio::select! {
                _ = self.stop.changed() => Err(Error::Deadline),
                result = exchange => result,
            }
        })?;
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
        Ok((headers, body))
    }
}
impl Source for Upstream {
    fn cancellation(&self) -> sync::Cancellation {
        self.cancel.clone()
    }
    fn scan(&mut self, lower: Option<i64>) -> Result<Scan> {
        self.cancel.check()?;
        let result = if self.config.mode == "db" {
            self.database(lower)
        } else {
            ApiSource {
                api: &mut *self,
                page_size: 500,
            }
            .scan(lower)
        };
        self.failed = matches!(&result, Err(error) if !matches!(error,Error::Limit(_)));
        result
    }
}
fn record(kind: Kind, id: &str, name: &str, library: &str, updated_at: i64) -> Result<Record> {
    let instance = hash(format!("{kind:?}/{library}/{id}").as_bytes());
    use search_runtime::{
        search_sidecar::wire::{Doc, Version},
        EntityRef,
    };
    if id.is_empty() || !library.parse::<i32>().is_ok_and(|value| value > 0) {
        return Err(Error::Invalid);
    }
    let doc = Doc {
        key: EntityRef {
            kind,
            id: id.into(),
        },
        library: library.into(),
        instance,
        name: name.into(),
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
    Ok(Record {
        doc,
        updated_at,
        copies: vec![],
    })
}
impl Api for &mut Upstream {
    fn full_scan_budget(&self) -> (usize, Duration) {
        (7200, Duration::from_secs(10800))
    }
    fn sleep(&mut self, duration: Duration) {
        Handle::current().block_on(async {
            let _ = tokio::time::timeout(duration, self.stop.changed()).await;
        });
    }
    fn probe(&mut self, deadline: Instant) -> Result<(Scope, String)> {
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
        let request = Request::get(format!(
            "/api/{endpoint}?_sort=updated_at&_order=DESC&_start={start}&_end={end}"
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
                let updated =
                    sync::timestamp(field("updatedAt").or_else(|_| field("updated_at"))?)?;
                record(
                    kind,
                    field("id")?,
                    field(if kind == Kind::Song { "title" } else { "name" })?,
                    &library,
                    updated,
                )
            })
            .collect::<Result<_>>()?;
        Ok(Response::Page(Page { total, rows }))
    }
}
