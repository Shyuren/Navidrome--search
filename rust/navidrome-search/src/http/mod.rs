pub(crate) mod classify;
pub(crate) mod diagnostics;
mod pool;
use crate::config::{Config, InvalidConfig, Mode};
use axum::{
    extract::Request,
    http::{Method, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
pub use pool::{healthy, strip_entity, Pool};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::time::{timeout, timeout_at, Instant};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Endpoint {
    Search,
    Search2,
    Search3,
    Song,
    Album,
    Artist,
}
pub struct Search {
    pub endpoint: Endpoint,
    pub mode: Mode,
    pub term: String,
    pub params: Vec<(String, String)>,
    pub form: Vec<(String, String)>,
    pub libraries: Vec<i32>,
    pub deadline: Instant,
}
pub trait SearchHook: Send + Sync + 'static {
    fn ready(&self) -> bool {
        false
    }

    fn handle(
        &self,
        search: Search,
        request: Request,
        pool: Pool,
    ) -> impl Future<Output = Response> + Send;
}
pub struct Forward;
impl SearchHook for Forward {
    async fn handle(&self, search: Search, request: Request, pool: Pool) -> Response {
        pool.search(request, search.deadline).await
    }
}

pub trait Control: Send + Sync + 'static {
    type Lease: Send + 'static;
    fn acquire(&self) -> Option<Self::Lease>;
    fn bind(&self, _lease: &Self::Lease, _request: &mut Request) {}
    fn commit(&self, lease: Self::Lease) -> impl Future<Output = bool> + Send;
}
pub(crate) struct Standalone;
impl Control for Standalone {
    type Lease = ();
    fn acquire(&self) -> Option<()> {
        Some(())
    }
    async fn commit(&self, _lease: ()) -> bool {
        true
    }
}
fn failure(code: u16) -> Response {
    (
        StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY),
        match code {
            400 => "Invalid request",
            503 => "Unavailable",
            _ => "Upstream unavailable",
        },
    )
        .into_response()
}
fn json(ready: bool, body: &'static str) -> Response {
    (
        if ready {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        [("content-type", "application/json")],
        body,
    )
        .into_response()
}
fn native(path: &str) -> Option<Endpoint> {
    match path {
        "/api/song" => Some(Endpoint::Song),
        "/api/album" => Some(Endpoint::Album),
        "/api/artist" => Some(Endpoint::Artist),
        _ => None,
    }
}
fn subsonic(path: &str) -> Option<Endpoint> {
    match path.strip_suffix(".view").unwrap_or(path) {
        "/rest/search" => Some(Endpoint::Search),
        "/rest/search2" => Some(Endpoint::Search2),
        "/rest/search3" => Some(Endpoint::Search3),
        _ => None,
    }
}

pub fn router(config: Config, hook: impl SearchHook) -> Result<Router, InvalidConfig> {
    build(config, hook, None::<Standalone>)
}
pub fn managed_router(
    config: Config,
    hook: impl SearchHook,
    control: impl Control,
) -> Result<Router, InvalidConfig> {
    build(config, hook, Some(control))
}
fn build(
    config: Config,
    hook: impl SearchHook,
    control: Option<impl Control>,
) -> Result<Router, InvalidConfig> {
    pooled(Pool::new(config)?, hook, control)
}
pub(crate) fn pooled(
    pool: Pool,
    hook: impl SearchHook,
    control: Option<impl Control>,
) -> Result<Router, InvalidConfig> {
    let hook = Arc::new(hook);
    let control = control.map(Arc::new);
    Ok(Router::new().fallback(move |mut request: Request| {
        let pool = pool.clone();
        let hook = hook.clone();
        let control = control.clone();
        async move {
            let path = classify::path(request.uri().path());
            let trimmed = path.trim_end_matches('/');
            if matches!(path.as_str(), "/healthz" | "/healthz/")
                && matches!(*request.method(), Method::GET | Method::HEAD)
            {
                return json(true, "{\"status\":\"ok\"}");
            }
            if trimmed == "/readyz"
                && (control.is_some()
                    || (matches!(path.as_str(), "/readyz" | "/readyz/")
                        && request.method() == Method::GET))
            {
                let ready = control
                    .as_ref()
                    .map_or_else(|| hook.ready(), |control| control.acquire().is_some());
                return json(
                    ready,
                    if ready {
                        "{\"ready\":true}"
                    } else {
                        "{\"ready\":false}"
                    },
                );
            }
            if let Some(control) = control {
                let list = matches!(path.as_str(), "/api/song" | "/api/album" | "/api/artist")
                    && request.method() == Method::GET
                    && request
                        .uri()
                        .query()
                        .unwrap_or_default()
                        .split('&')
                        .all(|pair| {
                            matches!(
                                pair.split('=').next(),
                                Some("" | "_start" | "_end" | "_sort" | "_order")
                            )
                        });
                if trimmed.starts_with("/rest/search") || native(trimmed).is_some() && !list {
                    let Some(lease) = control.acquire() else {
                        diagnostics::Event::outer_503_acquire.record();
                        return failure(503);
                    };
                    control.bind(&lease, &mut request);
                    let response = dispatch(request, &path, pool, &*hook).await;
                    if !timeout(Duration::from_millis(300), control.commit(lease))
                        .await
                        .unwrap_or(false)
                    {
                        diagnostics::Event::outer_503_commit.record();
                        return failure(503);
                    }
                    return response;
                }
            }
            dispatch(request, &path, pool, &*hook).await
        }
    }))
}
async fn dispatch(
    mut request: Request,
    path: &str,
    pool: Pool,
    hook: &impl SearchHook,
) -> Response {
    let config = &pool.config;
    let now = Instant::now();
    let deadline = now + config.enhancement_timeout;
    let search = if let Some(endpoint) = native(path.strip_suffix('/').unwrap_or(path))
        .filter(|_| request.method() == Method::GET && config.native != Mode::Passthrough)
    {
        match classify::native_params(&request, endpoint, config.native) {
            Ok(input) => input,
            Err(code) => return failure(code),
        }
        .map(|(params, term)| Search {
            endpoint,
            mode: config.native,
            term,
            params,
            form: vec![],
            libraries: vec![],
            deadline: now + config.request_timeout,
        })
    } else if let Some(endpoint) = subsonic(if config.subsonic == Mode::Legacy {
        path.trim_end_matches('/')
    } else {
        path
    })
    .filter(|_| config.subsonic != Mode::Passthrough)
    {
        match classify::classify(&mut request, config.subsonic, endpoint, path, deadline).await {
            Ok(search) => search,
            Err(code) => return failure(code),
        }
    } else {
        None
    };
    match search {
        Some(search) => timeout_at(search.deadline, hook.handle(search, request, pool))
            .await
            .unwrap_or_else(|_| {
                if path.starts_with("/rest/") {
                    diagnostics::Event::subsonic_502_http.record()
                }
                failure(502)
            }),
        None => pool.forward(request).await,
    }
}
