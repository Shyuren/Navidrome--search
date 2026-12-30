use super::{
    classify, failure, strip_entity, Config, Endpoint, Mode, Pool, Request, Response, Search,
};
use crate::{
    album_merge::{norm, AlbumIndex, Group},
    subsonic::codec::{decode, encode, json_tree, Obj, V},
};
use axum::{
    body::{to_bytes, Body, Bytes},
    http::{header::*, HeaderMap, Method, Uri},
};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::Semaphore,
    task::JoinSet,
    time::{timeout_at, Instant},
};
const LIMIT: usize = 4 << 20;
type Pairs = Vec<(String, String)>;
fn parse(bytes: &[u8]) -> Pairs {
    form_urlencoded::parse(bytes).into_owned().collect()
}
fn op(path: &str) -> &str {
    path.strip_suffix(".view").unwrap_or(path)
}
fn browse(path: &str) -> bool {
    matches!(op(path), "/rest/getAlbumList" | "/rest/getAlbumList2")
}
pub(super) fn relevant(path: &str) -> bool {
    browse(path)
        || matches!(
            op(path),
            "/rest/getAlbum" | "/rest/search2" | "/rest/search3" | "/api/album" | "/api/song"
        )
        || path.starts_with("/api/album/")
}
pub(super) fn list_index(request: &Request, search: Option<&Search>) -> Option<Arc<AlbumIndex>> {
    if request.extensions().get::<Browsing>().is_some()
        || search.is_some_and(|s| {
            matches!(
                s.endpoint,
                Endpoint::Album | Endpoint::Search2 | Endpoint::Search3
            )
        })
    {
        return request.extensions().get::<Arc<AlbumIndex>>().cloned();
    }
    None
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Sub,
    Native,
    Songs,
}
pub(super) struct Detail {
    group: Arc<Group>,
    requested: String,
    kind: Kind,
    query: Pairs,
    form: Pairs,
}
#[derive(Clone)]
struct Browsing;
pub(super) enum Route {
    Pass,
    Details(Detail),
    List,
}
fn one<'a>(query: &'a Pairs, form: &'a Pairs, key: &str) -> Option<&'a str> {
    let mut values = query
        .iter()
        .chain(form)
        .filter(|(k, _)| k == key)
        .map(|(_, v)| v.as_str());
    let first = values.next()?;
    values.next().is_none().then_some(first)
}
pub(super) async fn route(request: &mut Request, path: &str, config: &Config) -> Option<Route> {
    let index = request.extensions().get::<Arc<AlbumIndex>>()?.clone();
    if browse(path)
        && config.subsonic != Mode::Passthrough
        && matches!(*request.method(), Method::GET | Method::POST)
    {
        request.extensions_mut().insert(Browsing);
        return Some(Route::List);
    }
    let kind = match op(path) {
        "/rest/getAlbum" if config.subsonic != Mode::Passthrough => Kind::Sub,
        "/api/song" if config.native != Mode::Passthrough => Kind::Songs,
        _ if path.starts_with("/api/album/") && config.native != Mode::Passthrough => Kind::Native,
        _ => return None,
    };
    let query = parse(request.uri().query().unwrap_or_default().as_bytes());
    let form = match *request.method() {
        Method::GET => vec![],
        Method::POST
            if kind == Kind::Sub
                && request
                    .headers()
                    .get(CONTENT_TYPE)?
                    .to_str()
                    .ok()?
                    .starts_with("application/x-www-form-urlencoded") =>
        {
            let bytes =
                tokio::time::timeout(config.request_timeout, classify::read(request, false))
                    .await
                    .ok()?
                    .ok()??;
            parse(&bytes)
        }
        _ => return None,
    };
    let requested = match kind {
        Kind::Sub => one(&query, &form, "id")?,
        Kind::Native => path
            .strip_prefix("/api/album/")
            .filter(|v| !v.contains('/'))?,
        Kind::Songs => {
            if query
                .iter()
                .any(|(k, _)| matches!(k.as_str(), "title" | "q" | "query"))
            {
                return None;
            }
            one(&query, &form, "album_id")?
        }
    }
    .to_owned();
    let Some(group) = index.get(&requested) else {
        return Some(Route::Pass);
    };
    Some(Route::Details(Detail {
        group: group.clone(),
        requested,
        kind,
        query,
        form,
    }))
}
fn replace(response: &mut Response, data: String) {
    strip_entity(response.headers_mut());
    response.headers_mut().remove(CONTENT_RANGE);
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    *response.body_mut() = Body::from(data);
}
fn xml_safe(m: &Obj) -> bool {
    m.iter().all(|(k, v)| {
        (k == "#text"
            || k.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')))
            && match v {
                V::Obj(o) => xml_safe(o),
                V::Array(a) => a.iter().all(|v| v.object().is_some_and(xml_safe)),
                _ => true,
            }
    })
}
fn fold(index: &AlbumIndex, rows: &mut Vec<V>, json: bool) -> bool {
    let mut changed = false;
    let mut seen = HashSet::new();
    rows.retain_mut(|v| {
        let V::Obj(row) = v else { return true };
        let Some(g) = index.project(row, json) else {
            return true;
        };
        changed = true;
        seen.insert(&g.representative_id)
    });
    changed
}
fn folded(data: &[u8], index: &AlbumIndex, native: bool) -> Option<(String, usize)> {
    if native {
        let V::Array(mut rows) = json_tree(data)? else {
            return None;
        };
        let n = rows.len();
        if !fold(index, &mut rows, true) {
            return None;
        }
        let mut result = String::new();
        let removed = n - rows.len();
        V::Array(rows).json(&mut result);
        return Some((result, removed));
    }
    let json = !data.trim_ascii_start().starts_with(b"<");
    let mut root = decode(data)?;
    if root.get("status")?.string()? != "ok" || !json && !xml_safe(&root) {
        return None;
    }
    for key in ["albumList", "albumList2", "searchResult2", "searchResult3"] {
        if let Some(V::Obj(list)) = root.get_mut(key) {
            if let Some(V::Array(rows)) = list.get_mut("album") {
                if fold(index, rows, json) {
                    return Some((encode(root, json), 0));
                }
            }
        }
    }
    None
}
pub(super) async fn fold_response(
    mut response: Response,
    index: &AlbumIndex,
    path: &str,
) -> Response {
    if response.status() != 200
        || response.headers().contains_key(CONTENT_ENCODING)
            && response.headers()[CONTENT_ENCODING] != "identity"
    {
        return response;
    }
    let Ok(data) = to_bytes(std::mem::take(response.body_mut()), LIMIT).await else {
        return failure(502);
    };
    if let Some((body, removed)) = folded(&data, index, path.starts_with("/api/")) {
        if removed > 0 {
            if let Some(total) = response
                .headers()
                .get("x-total-count")
                .and_then(|v| v.to_str().ok()?.parse::<usize>().ok())
            {
                response
                    .headers_mut()
                    .insert("x-total-count", total.saturating_sub(removed).into());
            }
        }
        replace(&mut response, body);
    } else {
        *response.body_mut() = Body::from(data)
    }
    response
}
// Cache only successful sibling reads. Always read the requested ID live.
// A digest includes all credentials, parameters, method and the group instance.
type Cell = Arc<tokio::sync::Mutex<Option<Bytes>>>;
type CacheEntry = (Instant, std::sync::Weak<Group>, Cell);
pub(super) struct Cache {
    slots: Semaphore,
    cells: Mutex<HashMap<String, CacheEntry>>,
}
impl Default for Cache {
    fn default() -> Self {
        Self {
            slots: Semaphore::new(8),
            cells: Default::default(),
        }
    }
}
impl Cache {
    fn cell(&self, key: String, group: &Arc<Group>) -> Cell {
        let mut cells = self.cells.lock().unwrap();
        if let Some((since, current, cell)) = cells.get(&key) {
            if since.elapsed() < Duration::from_secs(60) && current.ptr_eq(&Arc::downgrade(group)) {
                return cell.clone();
            }
        }
        if cells.len() >= 128 {
            if let Some(old) = cells
                .iter()
                .min_by_key(|(_, v)| v.0)
                .map(|(k, _)| k.clone())
            {
                cells.remove(&old);
            }
        }
        let cell = Cell::default();
        cells.insert(key, (Instant::now(), Arc::downgrade(group), cell.clone()));
        cell
    }
}
struct Fetch {
    remaining: std::sync::atomic::AtomicUsize,
    pool: Pool,
    cache: Arc<Cache>,
    detail: Detail,
    headers: HeaderMap,
    path: String,
    method: Method,
    deadline: Instant,
}
impl Fetch {
    fn request(&self, id: &str, songs: bool) -> Option<(Request, String)> {
        let mut query = self.detail.query.clone();
        let mut form = self.detail.form.clone();
        let path = if songs {
            query.retain(|(k, _)| !matches!(k.as_str(), "album_id" | "_start" | "_end"));
            query.extend([
                ("album_id".into(), id.into()),
                ("_start".into(), "0".into()),
                ("_end".into(), "10000".into()),
            ]);
            "/api/song".to_string()
        } else if self.detail.kind == Kind::Native {
            if matches!(id, "." | "..") || id.contains('/') || id.contains(char::from(92)) {
                return None;
            }
            format!(
                "/api/album/{}",
                form_urlencoded::byte_serialize(id.as_bytes())
                    .collect::<String>()
                    .replace('+', "%20")
            )
        } else {
            for (k, v) in query.iter_mut().chain(&mut form) {
                if k == "id" {
                    id.clone_into(v)
                }
            }
            self.path.clone()
        };
        let uri: Uri = if query.is_empty() {
            path
        } else {
            format!("{path}?{}", crate::native::query(&query))
        }
        .parse()
        .ok()?;
        let data = crate::native::query(&form);
        let mut request = Request::builder()
            .method(self.method.clone())
            .uri(uri)
            .body(Body::from(data.clone()))
            .ok()?;
        *request.headers_mut() = self.headers.clone();
        let mut bytes = Vec::new();
        for field in [
            request.method().as_str(),
            request.uri().to_string().as_str(),
            data.as_str(),
        ] {
            bytes.extend_from_slice(field.as_bytes());
            bytes.push(0);
        }
        for (k, v) in request.headers() {
            bytes.extend_from_slice(k.as_str().as_bytes());
            bytes.push(0);
            bytes.extend_from_slice(v.as_bytes());
            bytes.push(0);
        }
        Some((request, search_runtime::journal::hash(&bytes)))
    }
    async fn read(&self, id: &str, songs: bool) -> Option<Bytes> {
        use std::sync::atomic::Ordering::Relaxed;
        let data = self.fetch(id, songs).await?;
        self.remaining
            .fetch_update(Relaxed, Relaxed, |n| n.checked_sub(data.len()))
            .ok()?;
        Some(data)
    }
    async fn fetch(&self, id: &str, songs: bool) -> Option<Bytes> {
        let (request, key) = self.request(id, songs)?;
        let cell = if id == self.detail.requested {
            Cell::default()
        } else {
            self.cache.cell(key, &self.detail.group)
        };
        let mut cached = cell.lock().await;
        if let Some(data) = cached.as_ref() {
            return Some(data.clone());
        }
        let _slot = self.cache.slots.acquire().await.ok()?;
        let response = self.pool.search(request, self.deadline).await;
        if response.status() != 200
            || response
                .headers()
                .get(CONTENT_ENCODING)
                .is_some_and(|v| v != "identity")
        {
            return None;
        }
        let total = response
            .headers()
            .get("x-total-count")
            .and_then(|v| v.to_str().ok()?.parse::<usize>().ok());
        let data = to_bytes(response.into_body(), LIMIT).await.ok()?;
        if songs
            && total.is_some_and(|n| !matches!(json_tree(&data),Some(V::Array(a)) if a.len()==n))
        {
            return None;
        }
        if data.len() <= 128 * 1024
            && (self.detail.kind != Kind::Sub || decode(&data)?.get("status")?.string()? == "ok")
        {
            *cached = Some(data.clone());
        }
        Some(data)
    }
    async fn member(&self, id: &str) -> Option<Part> {
        let kind = self.detail.kind;
        let mut root = Obj::new();
        let mut json = true;
        let mut album = match kind {
            Kind::Sub => {
                let data = self.read(id, false).await?;
                json = !data.trim_ascii_start().starts_with(b"<");
                root = decode(&data)?;
                if root.get("status")?.string()? != "ok"
                    || root.contains_key("error")
                    || !json && !xml_safe(&root)
                {
                    return None;
                }
                let V::Obj(album) = root.remove("album")? else {
                    return None;
                };
                album
            }
            Kind::Native => {
                let V::Obj(album) = json_tree(&self.read(id, false).await?)? else {
                    return None;
                };
                album
            }
            Kind::Songs => Obj::new(),
        };
        if kind != Kind::Songs && album.get("id")?.string()? != id {
            return None;
        }
        let songs = match album.remove("song").or_else(|| album.remove("songs")) {
            Some(V::Array(rows)) => rows,
            _ if kind != Kind::Sub => {
                let V::Array(rows) = json_tree(&self.read(id, true).await?)? else {
                    return None;
                };
                rows
            }
            _ => return None,
        };
        if songs.is_empty() {
            return None;
        }
        let mut tracks = Vec::new();
        for v in songs {
            let V::Obj(mut row) = v else { return None };
            if row.get("id")?.string()?.trim().is_empty()
                || row
                    .get("albumId")
                    .and_then(V::string)
                    .is_some_and(|a| !a.is_empty() && a != id)
            {
                return None;
            }
            if let Some(n) = self.detail.group.discs.get(id) {
                row.insert("discNumber".into(), V::Atom(n.to_string()));
            }
            tracks.push(row);
        }
        Some(Part {
            root,
            album,
            tracks,
            json,
        })
    }
}
struct Part {
    root: Obj,
    album: Obj,
    tracks: Vec<Obj>,
    json: bool,
}
fn text<'a>(row: &'a Obj, k: &str) -> &'a str {
    row.get(k).and_then(V::text).unwrap_or_default()
}
fn number(row: &Obj, k: &str) -> u64 {
    text(row, k).parse().unwrap_or_default()
}
fn tracks(mut rows: Vec<Obj>) -> (Vec<V>, u64) {
    rows.sort_by(|a, b| {
        let key = |row: &Obj| (number(row, "discNumber").max(1), number(row, "track"));
        key(a)
            .cmp(&key(b))
            .then_with(|| text(a, "title").cmp(text(b, "title")))
    });
    let mut ids = HashSet::new();
    let mut recordings = HashMap::new();
    let mut total = 0.0;
    let mut songs = vec![];
    for row in rows {
        if !ids.insert(text(&row, "id").to_owned()) {
            continue;
        }
        let duration = text(&row, "duration")
            .parse::<f64>()
            .ok()
            .filter(|n| n.is_finite() && *n >= 0.0);
        if let Some(seconds) = duration {
            let key = (norm(text(&row, "title")), norm(text(&row, "artist")));
            if !key.0.is_empty() {
                let times = recordings.entry(key).or_insert_with(Vec::<f64>::new);
                if times.iter().any(|d| (d - seconds).abs() <= 2.0) {
                    continue;
                }
                times.push(seconds);
            }
            total += seconds;
        }
        songs.push(V::Obj(row));
    }
    (songs, total.round() as u64)
}
async fn aggregate(fetch: Arc<Fetch>) -> Option<Response> {
    let detail = &fetch.detail;
    let group = &detail.group;
    let mut tasks = JoinSet::new();
    let mut next = group.member_ids.iter().enumerate();
    let mut parts: Vec<Option<Part>> = (0..group.member_ids.len()).map(|_| None).collect();
    loop {
        while tasks.len() < 8 {
            let Some((i, id)) = next.next() else { break };
            let fetch = fetch.clone();
            let id = id.clone();
            tasks.spawn(async move { (i, fetch.member(&id).await) });
        }
        let Some(result) = tasks.join_next().await else {
            break;
        };
        let (i, part) = result.ok()?;
        // All-or-original: never present an incomplete album as complete.
        parts[i] = Some(part?);
    }
    // A restored snapshot can predate release-level MBIDs. Do not bridge
    // distinct releases when the current upstream has stronger evidence.
    let mut mbids = parts.iter().flatten().filter_map(|part| {
        ["musicBrainzId", "mbid", "albumMbid"].iter().find_map(|k| {
            part.album
                .get(*k)?
                .string()
                .map(str::trim)
                .filter(|v| !v.is_empty())
        })
    });
    if let Some(first) = mbids.next() {
        if mbids.any(|id| !id.eq_ignore_ascii_case(first)) {
            return None;
        }
    }
    let mut primary = parts[0].take()?;
    let mut rows = std::mem::take(&mut primary.tracks);
    for part in parts.into_iter().flatten() {
        if part.json != primary.json {
            return None;
        }
        rows.extend(part.tracks);
    }
    let (mut songs, duration) = tracks(rows);
    if songs.is_empty() {
        return None;
    }
    let count = songs.len();
    let mut body = String::new();
    if detail.kind == Kind::Songs {
        let page = |key, default| {
            one(&detail.query, &detail.form, key).map_or(Some(default), |s| s.parse::<usize>().ok())
        };
        let start = page("_start", 0)?;
        songs.truncate(page("_end", count)?);
        V::Array(songs.into_iter().skip(start).collect()).json(&mut body);
    } else {
        let album = &mut primary.album;
        album.insert("name".into(), V::Str(group.display_name.clone()));
        album.insert("songCount".into(), V::Atom(count.to_string()));
        album.insert("duration".into(), V::Atom(duration.to_string()));
        if !primary.json {
            album.remove("sonaraMergedCount");
        }
        if primary.json {
            album.insert(
                "sonaraMergedCount".into(),
                V::Atom(group.member_ids.len().to_string()),
            );
        }
        if detail.kind == Kind::Sub {
            album.insert("song".into(), V::Array(songs));
            primary.root.insert("album".into(), V::Obj(primary.album));
            body = encode(primary.root, primary.json);
        } else {
            album.insert("songs".into(), V::Array(songs));
            V::Obj(primary.album).json(&mut body);
        }
    }
    if body.len() > LIMIT * 4 {
        return None;
    }
    let mut response = Response::builder()
        .header(
            CONTENT_TYPE,
            if primary.json {
                "application/json"
            } else {
                "application/xml"
            },
        )
        .header(CACHE_CONTROL, "private, no-store");
    if detail.kind == Kind::Songs {
        response = response
            .header("x-total-count", count)
            .header(ACCESS_CONTROL_EXPOSE_HEADERS, "X-Total-Count");
    }
    response.body(Body::from(body)).ok()
}
pub(super) async fn details(request: Request, pool: Pool, detail: Detail) -> Response {
    let deadline = Instant::now()
        + pool
            .config
            .enhancement_timeout
            .min(pool.config.request_timeout);
    let mut headers = request.headers().clone();
    for key in [
        CONTENT_LENGTH,
        IF_NONE_MATCH,
        IF_MODIFIED_SINCE,
        RANGE,
        IF_RANGE,
    ] {
        headers.remove(key);
    }
    let fetch = Arc::new(Fetch {
        remaining: std::sync::atomic::AtomicUsize::new(4 * LIMIT),
        pool: pool.clone(),
        cache: request.extensions().get::<Arc<Cache>>().unwrap().clone(),
        detail,
        headers,
        path: request.uri().path().to_owned(),
        method: request.method().clone(),
        deadline,
    });
    match timeout_at(deadline, aggregate(fetch)).await {
        Ok(Some(response)) => response,
        _ => pool.forward(request).await,
    }
}
