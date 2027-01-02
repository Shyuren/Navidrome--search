use super::{
    classify, failure, strip_entity, Config, Endpoint, Mode, Pool, Request, Response, Search,
};
use crate::{
    album_merge::{norm, AlbumIndex, Group},
    subsonic::{
        album_library, caller_has_single_library,
        codec::{decode, encode, json_tree, Obj, V},
        AUTH,
    },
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
            "/rest/getAlbum"
                | "/rest/getArtist"
                | "/rest/search2"
                | "/rest/search3"
                | "/api/album"
                | "/api/song"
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
    Artist { query: Pairs, form: Pairs },
    Details(Detail),
    List,
    List2,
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
        if op(path) == "/rest/getAlbumList2" {
            return Some(Route::List2);
        }
        request.extensions_mut().insert(Browsing);
        return Some(Route::List);
    }
    let kind = match op(path) {
        "/rest/getAlbum" | "/rest/getArtist" if config.subsonic != Mode::Passthrough => Kind::Sub,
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
    if op(path) == "/rest/getArtist" {
        return Some(Route::Artist { query, form });
    }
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
                if fold(index, rows, json) || !json && key == "albumList2" {
                    if !json {
                        strip_custom(&mut root)
                    }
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
    observed: bool,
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
        if observed {
            response
                .extensions_mut()
                .insert(crate::search_log::Enhanced);
        }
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
    cursors: Mutex<HashMap<String, Cursor>>,
}
impl Default for Cache {
    fn default() -> Self {
        Self {
            slots: Semaphore::new(8),
            cells: Default::default(),
            cursors: Default::default(),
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
    remaining: Arc<std::sync::atomic::AtomicUsize>,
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
            let V::Obj(row) = v else { return None };
            if row.get("id")?.string()?.trim().is_empty()
                || row
                    .get("albumId")
                    .and_then(V::string)
                    .is_some_and(|a| !a.is_empty() && a != id)
            {
                return None;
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
        let key = |row: &Obj| {
            (
                number(row, "discNumber").max(1),
                number(row, "track").max(number(row, "trackNumber")),
            )
        };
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
fn consistent_release_mbid(first: &mut Option<String>, album: &Obj) -> bool {
    [
        "mbzAlbumId",
        "musicBrainzId",
        "mbid",
        "albumMbid",
        "mbz_album_id",
        "album_mbid",
    ]
    .into_iter()
    .filter_map(|key| album.get(key)?.string())
    .map(str::trim)
    .filter(|id| !id.is_empty())
    .all(|id| {
        first
            .get_or_insert_with(|| id.to_owned())
            .eq_ignore_ascii_case(id)
    })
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
        let mut part = part?;
        if let Some(disc) = group.discs.get(&group.member_ids[i]) {
            for row in &mut part.tracks {
                row.insert("discNumber".into(), V::Atom(disc.to_string()));
            }
        }
        parts[i] = Some(part);
    }
    // A restored snapshot can predate release-level MBIDs. Do not bridge
    // distinct releases when the current upstream has stronger evidence.
    let mut mbid = None;
    if parts
        .iter()
        .flatten()
        .any(|part| !consistent_release_mbid(&mut mbid, &part.album))
    {
        return None;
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
        if primary.json {
            album.insert(
                "sonaraMergedCount".into(),
                V::Atom(group.member_ids.len().to_string()),
            );
        }
        if detail.kind == Kind::Sub {
            album.insert("song".into(), V::Array(songs));
            primary.root.insert("album".into(), V::Obj(primary.album));
            if !primary.json {
                strip_custom(&mut primary.root)
            }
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
fn fetcher(
    request: &Request,
    pool: Pool,
    path: String,
    deadline: Instant,
) -> impl Fn(Detail) -> Fetch {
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
    let remaining = Arc::new(std::sync::atomic::AtomicUsize::new(4 * LIMIT));
    let cache = request.extensions().get::<Arc<Cache>>().unwrap().clone();
    let method = request.method().clone();
    move |detail| Fetch {
        remaining: remaining.clone(),
        pool: pool.clone(),
        cache: cache.clone(),
        detail,
        headers: headers.clone(),
        path: path.clone(),
        method: method.clone(),
        deadline,
    }
}
pub(super) async fn details(request: Request, pool: Pool, detail: Detail) -> Response {
    let deadline = Instant::now()
        + pool
            .config
            .enhancement_timeout
            .min(pool.config.request_timeout);
    let make = fetcher(
        &request,
        pool.clone(),
        request.uri().path().into(),
        deadline,
    );
    let fetch = Arc::new(make(detail));
    match timeout_at(deadline, aggregate(fetch)).await {
        Ok(Some(response)) => response,
        _ => pool.forward(request).await,
    }
}

fn folders_request(request: &Request, query: &Pairs, form: &Pairs) -> Option<Request> {
    let auth = |pairs: &Pairs| {
        crate::native::query(
            &pairs
                .iter()
                .filter(|(key, _)| AUTH.contains(&key.as_str()) || key == "apiKey")
                .cloned()
                .collect::<Pairs>(),
        )
    };
    let mut folders = Request::builder()
        .method(request.method().clone())
        .uri(format!("/rest/getMusicFolders.view?{}", auth(query)))
        .body(Body::from(auth(form)))
        .ok()?;
    *folders.headers_mut() = request.headers().clone();
    for key in [
        CONTENT_LENGTH,
        IF_NONE_MATCH,
        IF_MODIFIED_SINCE,
        RANGE,
        IF_RANGE,
    ] {
        folders.headers_mut().remove(key);
    }
    Some(folders)
}

struct ArtistScope<'a> {
    single_library: Option<&'a str>,
    request: Option<Request>,
    pool: Pool,
    deadline: Instant,
    confirmed: bool,
}
impl ArtistScope<'_> {
    async fn allows_inference(&mut self, library: &str) -> bool {
        if self.single_library != Some(library) {
            return false;
        }
        if let Some(request) = self.request.take() {
            self.confirmed = self.confirm(request, library).await.is_some();
        }
        self.confirmed
    }

    async fn confirm(&mut self, request: Request, library: &str) -> Option<()> {
        let response = self.pool.search(request, self.deadline).await;
        if response.status() != 200
            || response
                .headers()
                .get_all(CONTENT_ENCODING)
                .iter()
                .any(|v| v != "identity")
        {
            return None;
        }
        let body = to_bytes(response.into_body(), LIMIT).await.ok()?;
        caller_has_single_library(&body, library)
    }
}

async fn artist_album(
    group: &Group,
    visible: &HashMap<&str, &Obj>,
    json: bool,
    scope: &mut ArtistScope<'_>,
    mut lookup: impl FnMut(&str) -> Option<Fetch>,
) -> Option<Obj> {
    let mut primary = visible
        .get(group.representative_id.as_str())
        .copied()
        .cloned();
    let mut mbid = None;
    let mut missing_library = false;
    for member in &group.member_ids {
        if let Some(album) = visible.get(member.as_str()) {
            missing_library |= !album_library(album, &group.library)?;
            if !consistent_release_mbid(&mut mbid, album) {
                return None;
            }
            continue;
        }
        let part = lookup(member)?.member(member).await?;
        if part.json != json
            || album_library(&part.root, &group.library).is_none()
            || !consistent_release_mbid(&mut mbid, &part.album)
            || part
                .tracks
                .iter()
                .any(|track| album_library(track, &group.library).is_none())
        {
            return None;
        }
        missing_library |= !album_library(&part.album, &group.library)?;
        if member == &group.representative_id {
            primary = Some(part.album);
        }
    }
    if missing_library && !scope.allows_inference(&group.library).await {
        return None;
    }
    let mut primary = primary?;
    group.project(&mut primary, json);
    if !json {
        strip_custom(&mut primary);
    }
    Some(primary)
}

async fn artist_body(
    data: &[u8],
    index: &AlbumIndex,
    query: Pairs,
    form: Pairs,
    make: impl Fn(Detail) -> Fetch,
    mut scope: ArtistScope<'_>,
) -> Option<String> {
    let json = !data.trim_ascii_start().starts_with(b"<");
    let mut root = decode(data)?;
    if root.get("status")?.string()? != "ok"
        || root.contains_key("error")
        || !json && !xml_safe(&root)
    {
        return None;
    }
    let V::Obj(mut artist) = root.remove("artist")? else {
        return None;
    };
    if artist.get("id")?.string()? != one(&query, &form, "id")? {
        return None;
    }
    let albums = artist.remove("album");
    let rows = match &albums {
        Some(V::Array(rows)) => rows.as_slice(),
        None => &[],
        _ => return None,
    };
    let mut visible = HashMap::new();
    let mut duplicates = HashSet::new();
    for row in rows {
        let album = row.object()?;
        let id = album.get("id")?.string()?;
        if id.trim().is_empty() {
            return None;
        }
        match visible.entry(id) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(album);
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                duplicates.insert(id);
            }
        }
    }
    let folders: HashSet<_> = query
        .iter()
        .chain(&form)
        .filter(|(key, value)| key == "musicFolderId" && !value.is_empty())
        .map(|(_, value)| value.as_str())
        .collect();
    if folders.len() > 1
        || scope.single_library.is_some_and(|library| {
            rows.iter().any(|row| {
                row.object()
                    .and_then(|album| album_library(album, library))
                    .is_none()
            })
        })
    {
        scope.single_library = None;
    }
    let mut attempted = HashSet::new();
    let mut folded = HashSet::new();
    let mut output = Vec::with_capacity(rows.len());
    let mut remaining = 64usize;
    for row in rows {
        let id = row.object()?.get("id")?.string()?;
        let Some(group) = index.get(id) else {
            output.push(row.clone());
            continue;
        };
        if folded.contains(&group.representative_id) {
            continue;
        }
        if attempted.insert(&group.representative_id)
            && (folders.is_empty() || folders.contains(group.library.as_str()))
            && !group
                .member_ids
                .iter()
                .any(|id| duplicates.contains(id.as_str()))
            && album_library(&root, &group.library).is_some()
            && album_library(&artist, &group.library).is_some()
        {
            let lookup = |member: &str| {
                remaining = remaining.checked_sub(1)?;
                Some(make(Detail {
                    group: group.clone(),
                    requested: member.to_owned(),
                    kind: Kind::Sub,
                    query: query.clone(),
                    form: form.clone(),
                }))
            };
            if let Some(primary) = artist_album(group, &visible, json, &mut scope, lookup).await {
                folded.insert(&group.representative_id);
                output.push(V::Obj(primary));
                continue;
            }
        }
        output.push(row.clone());
    }
    let count = output.len().to_string();
    if folded.is_empty() && text(&artist, "albumCount") == count {
        return None;
    }
    if albums.is_some() {
        artist.insert("album".into(), V::Array(output));
    }
    artist.insert("albumCount".into(), V::Atom(count));
    root.insert("artist".into(), V::Obj(artist));
    Some(encode(root, json))
}

pub(super) async fn artist(request: Request, pool: Pool, query: Pairs, form: Pairs) -> Response {
    let index = request
        .extensions()
        .get::<Arc<AlbumIndex>>()
        .unwrap()
        .clone();
    let deadline = Instant::now() + pool.config.request_timeout;
    let end = deadline.min(Instant::now() + pool.config.enhancement_timeout);
    let make = fetcher(&request, pool.clone(), "/rest/getAlbum".into(), end);
    let scope = ArtistScope {
        single_library: index.single_library(),
        request: index
            .single_library()
            .and_then(|_| folders_request(&request, &query, &form)),
        pool: pool.clone(),
        deadline: end,
        confirmed: false,
    };
    let mut response = pool.search(request, deadline).await;
    if response.status() != 200
        || response
            .headers()
            .get_all(CONTENT_ENCODING)
            .iter()
            .any(|v| v != "identity")
    {
        return response;
    }
    let data = match classify::buffer(response.body_mut(), LIMIT).await {
        Ok(Some(data)) => data,
        Ok(None) => return response,
        Err(_) => return failure(502),
    };
    if let Ok(Some(body)) =
        timeout_at(end, artist_body(&data, &index, query, form, make, scope)).await
    {
        replace(&mut response, body);
    }
    response
}

// Store only progress, never response bytes or credentials. Every request,
// including a cursor hit at EOF, must still pass live upstream authorization.
struct Cursor {
    since: Instant,
    index: std::sync::Weak<AlbumIndex>,
    epoch: u64,
    raw: usize,
    seen: HashSet<String>,
}

impl Cache {
    fn resume(&self, key: &str, index: &Arc<AlbumIndex>, offset: usize) -> Cursor {
        let epoch = index.cursor_epoch();
        let weak = Arc::downgrade(index);
        let mut cursors = self.cursors.lock().unwrap();
        if let Some(cursor) = cursors.remove(key) {
            if cursor.since.elapsed() < Duration::from_secs(20)
                && cursor.index.ptr_eq(&weak)
                && cursor.epoch == epoch
                && cursor.seen.len() <= offset
            {
                return cursor;
            }
        }
        Cursor {
            since: Instant::now(),
            index: weak,
            epoch,
            raw: 0,
            seen: HashSet::new(),
        }
    }

    fn save(&self, key: String, cursor: Cursor) {
        if cursor.seen.len() > 16384
            || cursor.seen.iter().map(String::len).sum::<usize>() > 512 * 1024
        {
            return;
        }
        let mut cursors = self.cursors.lock().unwrap();
        if cursors.len() >= 4 {
            if let Some(old) = cursors
                .iter()
                .min_by_key(|(_, c)| c.since)
                .map(|(k, _)| k.clone())
            {
                cursors.remove(&old);
            }
        }
        cursors.insert(key, cursor);
    }
}

struct ListParams {
    query: Pairs,
    form: Pairs,
    size: usize,
    offset: usize,
}
impl ListParams {
    fn parse(request: &Request, body: &[u8]) -> Option<Self> {
        let mut query = classify::pairs(request.uri().query().unwrap_or_default(), None).ok()?;
        let mut form = classify::pairs(std::str::from_utf8(body).ok()?, None).ok()?;
        for key in ["size", "offset", "type"] {
            if query.iter().chain(&form).filter(|(k, _)| k == key).count() > 1 {
                return None;
            }
        }
        if one(&query, &form, "type").is_some_and(|v| v.eq_ignore_ascii_case("random"))
            || query.iter().chain(&form).any(|(k, v)| {
                matches!(k.as_str(), "callback" | "jsonp")
                    || k == "f" && v.eq_ignore_ascii_case("jsonp")
            })
        {
            return None;
        }
        let size = one(&query, &form, "size")
            .unwrap_or("10")
            .parse::<usize>()
            .ok()?
            .min(500);
        let offset = one(&query, &form, "offset")
            .unwrap_or("0")
            .parse::<usize>()
            .ok()?;
        if size == 0 {
            return None;
        }
        for pairs in [&mut query, &mut form] {
            pairs.retain(|(k, _)| !matches!(k.as_str(), "offset" | "size"))
        }
        Some(Self {
            query,
            form,
            size,
            offset,
        })
    }
    fn key(&self, request: &Request) -> String {
        let mut bytes = serde_json::to_vec(&(
            request.method().as_str(),
            request.uri().path(),
            &self.query,
            &self.form,
        ))
        .unwrap();
        for (k, v) in request.headers() {
            if k != CONTENT_LENGTH {
                bytes.push(0);
                bytes.extend_from_slice(k.as_str().as_bytes());
                bytes.push(0);
                bytes.extend_from_slice(v.as_bytes());
            }
        }
        search_runtime::journal::hash(&bytes)
    }
    fn page(&self, request: &Request, offset: usize, size: usize) -> Option<Request> {
        let mut query = self.query.clone();
        let mut form = self.form.clone();
        let target = if *request.method() == Method::POST && !form.is_empty() {
            &mut form
        } else {
            &mut query
        };
        target.extend([
            ("offset".into(), offset.to_string()),
            ("size".into(), size.to_string()),
        ]);
        let mut uri = request.uri().path().to_owned();
        if !query.is_empty() {
            uri.push('?');
            uri.push_str(&crate::native::query(&query));
        }
        let mut page = Request::builder()
            .method(request.method())
            .uri(uri)
            .body(Body::from(crate::native::query(&form)))
            .ok()?;
        *page.headers_mut() = request.headers().clone();
        for name in [
            CONTENT_LENGTH,
            IF_NONE_MATCH,
            IF_MODIFIED_SINCE,
            RANGE,
            IF_RANGE,
        ] {
            page.headers_mut().remove(name);
        }
        Some(page)
    }
}

pub(super) async fn list2(request: Request, pool: Pool) -> Response {
    let deadline = Instant::now() + pool.config.request_timeout;
    timeout_at(deadline, list_pages(request, pool, deadline))
        .await
        .unwrap_or_else(|_| failure(502))
}

async fn list_pages(mut request: Request, pool: Pool, deadline: Instant) -> Response {
    let body = if request.method() == Method::POST {
        let Ok(Some(bytes)) = classify::read(&mut request, false).await else {
            return failure(400);
        };
        if !bytes.is_empty()
            && !request
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| {
                    v.split(';')
                        .next()
                        .unwrap_or_default()
                        .trim()
                        .eq_ignore_ascii_case("application/x-www-form-urlencoded")
                })
        {
            return pool.search(request, deadline).await;
        }
        bytes
    } else {
        Bytes::new()
    };
    let index = request
        .extensions()
        .get::<Arc<AlbumIndex>>()
        .unwrap()
        .clone();
    let cache = request.extensions().get::<Arc<Cache>>().unwrap().clone();
    let Some(params) = ListParams::parse(&request, &body) else {
        return fold_response(
            pool.search(request, deadline).await,
            &index,
            "/rest/getAlbumList2",
            false,
        )
        .await;
    };
    let key = params.key(&request);
    let mut cursor = cache.resume(&key, &index, params.offset);
    let mut output = Vec::new();
    let mut pages = HashSet::new();
    let mut envelope = None;
    let mut budget = LIMIT * 4;
    for _ in 0..32 {
        let batch = params
            .offset
            .saturating_sub(cursor.seen.len())
            .saturating_add(params.size)
            .min(500);
        let Some(page) = params.page(&request, cursor.raw, batch) else {
            return failure(400);
        };
        let mut response = pool.search(page, deadline).await;
        if response.status() != 200 {
            return response;
        }
        if response
            .headers()
            .get(CONTENT_ENCODING)
            .is_some_and(|v| v != "identity")
        {
            return failure(502);
        }
        let Ok(data) = to_bytes(std::mem::take(response.body_mut()), LIMIT).await else {
            return failure(502);
        };
        let json = !data.trim_ascii_start().starts_with(b"<");
        let Some(mut root) = decode(&data) else {
            return failure(502);
        };
        if root.get("status").and_then(V::string) != Some("ok") || root.contains_key("error") {
            *response.body_mut() = Body::from(data);
            return response;
        }
        if !json && !xml_safe(&root) {
            return failure(502);
        }
        let Some(V::Obj(list)) = root.get_mut("albumList2") else {
            return failure(502);
        };
        let rows = match list.remove("album") {
            Some(V::Array(rows)) => rows,
            Some(V::Atom(value)) if value == "null" => vec![],
            None => vec![],
            _ => return failure(502),
        };
        if let Some((_, _, is_json)) = &envelope {
            if json != *is_json {
                return failure(502);
            }
        } else {
            envelope = Some((response, root, json));
        }
        let n = rows.len();
        let mut fingerprint = Vec::new();
        for row in &rows {
            let Some(id) = row
                .object()
                .and_then(|m| m.get("id"))
                .and_then(V::string)
                .filter(|v| !v.is_empty() && v.len() <= 1024)
            else {
                return failure(502);
            };
            fingerprint.extend_from_slice(&id.len().to_le_bytes());
            fingerprint.extend_from_slice(id.as_bytes());
        }
        if n == 0 || !pages.insert(search_runtime::journal::hash(&fingerprint)) {
            break;
        }
        let before = output.len();
        for row in rows {
            let V::Obj(mut row) = row else { unreachable!() };
            // Resume at the first unconsumed raw row. Fetch any tail live
            // on the next request so a cursor never bypasses authorization.
            cursor.raw += 1;
            index.project(&mut row, json);
            let id = text(&row, "id");
            if cursor.seen.insert(id.to_owned()) && cursor.seen.len() > params.offset {
                output.push(V::Obj(row));
                if output.len() == params.size {
                    break;
                }
            }
        }
        if output.len() > before {
            let Some(left) = budget.checked_sub(data.len()) else {
                return failure(502);
            };
            budget = left;
        }
        if output.len() == params.size || n < batch {
            break;
        }
    }
    let Some((mut response, mut root, json)) = envelope else {
        return failure(502);
    };
    let Some(V::Obj(list)) = root.get_mut("albumList2") else {
        return failure(502);
    };
    list.insert("album".into(), V::Array(output));
    if !json {
        strip_custom(&mut root)
    }
    replace(&mut response, encode(root, json));
    cache.save(key, cursor);
    response
}

fn strip_custom(row: &mut Obj) {
    row.retain(|key, value| {
        if key.starts_with("sonara") {
            return false;
        }
        match value {
            V::Obj(o) => strip_custom(o),
            V::Array(values) => {
                for v in values {
                    if let V::Obj(o) = v {
                        strip_custom(o)
                    }
                }
            }
            _ => (),
        }
        true
    });
}
