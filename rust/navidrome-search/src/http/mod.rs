mod albums;
pub(crate) mod classify;
pub(crate) mod diagnostics;
mod pool;
use crate::{
    allowlist::Allowlist,
    config::{Config, InvalidConfig, Mode},
};
use axum::{
    extract::Request,
    http::{Method, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
pub use pool::{healthy, strip_entity, Pool};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::time::{timeout_at, Instant};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Endpoint {
    Search,
    Search2,
    Search3,
    Song,
    Album,
    Artist,
}
// Resolve with the original caller credentials only when a row needs inference.
// Explicit library rows need no additional WAN round trip.
#[derive(Clone)]
pub(crate) enum NativeScope {
    Upstream,
    Verified(Vec<i32>),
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
    fn albums(&self) -> Option<Arc<crate::album_merge::AlbumIndex>> {
        None
    }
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
    let pool = Pool::new(config)?;
    let allowlist = Allowlist::new(&pool.config, true);
    pooled(pool, hook, control, allowlist)
}
const INTERNAL: &str = "x-sonara-internal-token";
fn internal_web(request: &mut Request, config: &Config) -> bool {
    let mut entries = request.headers().get_all(INTERNAL).iter();
    let single = entries.next().is_some() && entries.next().is_none();
    let Some(value) = request.headers_mut().remove(INTERNAL) else {
        return false;
    };
    let Some(expected) = config
        .internal_web_token
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    else {
        return false;
    };
    if !single
        || !request
            .extensions()
            .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
            .is_some_and(|peer| peer.ip().is_loopback())
    {
        return false;
    }
    // Fixed work for the configured length. Do not allow LLVM to turn
    // the comparison into an early-exit memcmp.
    let bytes = value.as_bytes();
    let mut diff = bytes.len() ^ expected.len();
    for (i, byte) in expected.bytes().enumerate() {
        diff |= usize::from(std::hint::black_box(
            byte ^ bytes.get(i).copied().unwrap_or(0),
        ));
    }
    std::hint::black_box(diff) == 0
}
pub(crate) fn pooled(
    pool: Pool,
    hook: impl SearchHook,
    control: Option<impl Control>,
    allowlist: Option<Allowlist>,
) -> Result<Router, InvalidConfig> {
    let cache = Arc::new(albums::Cache::default());
    let hook = Arc::new(hook);
    let control = control.map(Arc::new);
    Ok(Router::new().fallback(move |mut request: Request| {
        let cache = cache.clone();
        let pool = pool.clone();
        let hook = hook.clone();
        let control = control.clone();
        let allowlist = allowlist.clone();
        async move {
            let internal = internal_web(&mut request, &pool.config);
            if let Some(allowlist) = allowlist.filter(|_| !internal) {
                if let Some(denial) = allowlist.check(&mut request, &pool.config).await {
                    return denial;
                }
            }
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
                if albums::relevant(trimmed) {
                    if let Some(index) = control.albums() {
                        request.extensions_mut().insert(index);
                        request.extensions_mut().insert(cache);
                    }
                }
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
                let album_route = albums::route(&mut request, trimmed, &pool.config).await;
                if matches!(album_route, Some(albums::Route::Pass)) {
                    return pool.forward(request).await;
                }
                if trimmed.starts_with("/rest/search")
                    || native(trimmed).is_some() && !list
                    || album_route.is_some()
                {
                    let Some(lease) = control.acquire() else {
                        if matches!(album_route, Some(albums::Route::Artist { .. })) {
                            return pool.forward(request).await;
                        }
                        diagnostics::Event::outer_503_acquire.record();
                        return failure(503);
                    };
                    control.bind(&lease, &mut request);
                    let proof = request
                        .extensions()
                        .get::<crate::subsonic::CommitProof>()
                        .cloned();
                    let index = request
                        .extensions()
                        .get::<Arc<crate::album_merge::AlbumIndex>>()
                        .cloned();
                    let response = match album_route {
                        Some(albums::Route::Artist { query, form }) => {
                            albums::artist(request, pool, query, form).await
                        }
                        Some(albums::Route::List2) => albums::list2(request, pool).await,
                        Some(albums::Route::Details(detail)) => {
                            albums::details(request, pool, detail).await
                        }
                        _ => dispatch(request, &path, pool, &*hook).await,
                    };
                    if index.as_ref().is_some_and(|old| {
                        !control
                            .albums()
                            .is_some_and(|current| Arc::ptr_eq(old, &current))
                    }) {
                        return failure(503);
                    }
                    let deadline = proof
                        .as_ref()
                        .and_then(|p| p.0.get()?.deadline)
                        .map(Instant::from_std)
                        .unwrap_or_else(|| Instant::now() + Duration::from_millis(300));
                    if Instant::now() >= deadline
                        || !timeout_at(deadline, control.commit(lease))
                            .await
                            .unwrap_or(false)
                        || Instant::now() >= deadline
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
        request.extensions_mut().insert(NativeScope::Upstream);
        match classify::native_params(&mut request, endpoint, config.native) {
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
    // Unsupported parameters and passthrough mode skip the search hook.
    let native_secrets =
        native(path.trim_end_matches('/')).map(|_| crate::native::secrets(request.headers()));
    let fold = albums::list_index(&request, search.as_ref());
    let observed = request
        .extensions()
        .get::<crate::search_log::Observed>()
        .is_some();
    let proof = request
        .extensions()
        .get::<crate::subsonic::CommitProof>()
        .cloned();
    let mut response = match search {
        Some(search) => timeout_at(search.deadline, hook.handle(search, request, pool))
            .await
            .unwrap_or_else(|_| {
                if path.starts_with("/rest/") {
                    diagnostics::Event::subsonic_502_http.record()
                }
                failure(502)
            }),
        None if fold.is_some() => pool.search(request, now + config.request_timeout).await,
        None => pool.forward(request).await,
    };
    if let Some(index) = fold.filter(|_| proof.as_ref().is_none_or(|p| p.0.get().is_none())) {
        response = albums::fold_response(response, &index, path, observed).await;
    }
    if let Some(secrets) = native_secrets {
        crate::native::filter_headers(response.headers_mut(), &secrets);
    }
    response
}
