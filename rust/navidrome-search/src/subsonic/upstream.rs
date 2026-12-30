use super::*;
use axum::http::header::*;
use std::{net::IpAddr, pin::Pin};
/// Transport supplied by deployment, outside the public HTTP pool. Must create
/// a fresh CA-verified mTLS connection to the pinned IP, without proxy or
/// redirects. POST form only to /internal/v1/subsonic/resolve.
pub trait PrivateBatch: Send + Sync {
    fn peer(&self) -> BatchPeer;
    fn resolve(
        &self,
        peer: BatchPeer,
        form: String,
    ) -> Pin<Box<dyn Future<Output = Response> + Send + '_>>;
}
pub struct BatchPeer {
    pub ip: IpAddr,
    pub https: bool,
    pub ca_verified: bool,
    pub client_certificate: bool,
    pub source: ReadStamp,
}
impl BatchPeer {
    pub(super) fn valid(&self, stamp: &ReadStamp) -> bool {
        self.https
            && self.ca_verified
            && self.client_certificate
            && self.source == *stamp
            && match self.ip {
                IpAddr::V4(ip) => ip.is_private() || ip.is_loopback(),
                IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local(),
            }
    }
}
pub(super) struct Caller {
    pool: Pool,
    headers: HeaderMap,
    auth: String,
    secrets: Vec<String>,
    pub(super) batch_auth: bool,
    json: bool,
    pub deadline: tokio::time::Instant,
    remaining: AtomicUsize,
}
#[derive(PartialEq)]
pub(super) struct Scope {
    pub allowed: Libraries,
    pub target: Libraries,
    pub meta: Obj,
}
fn escape(s: &str) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            out.push(b as char)
        } else {
            write!(out, "%{b:02X}").unwrap()
        }
    }
    out
}
fn denied(r: &Response) -> bool {
    matches!(r.status().as_u16(), 401 | 403)
}
fn denial(r: Response) -> Response {
    let mut out = r.status().into_response();
    for v in r.headers().get_all(WWW_AUTHENTICATE) {
        if let Some(scheme) = v
            .to_str()
            .ok()
            .and_then(|value| value.split_ascii_whitespace().next())
        {
            if scheme.eq_ignore_ascii_case("basic") {
                out.headers_mut().append(
                    WWW_AUTHENTICATE,
                    axum::http::HeaderValue::from_static("Basic"),
                );
            } else if scheme.eq_ignore_ascii_case("bearer") {
                out.headers_mut().append(
                    WWW_AUTHENTICATE,
                    axum::http::HeaderValue::from_static("Bearer"),
                );
            }
        }
    }
    out.headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    out
}
fn library(v: &V) -> Option<i32> {
    let x = v.text()?;
    if !x.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    x.parse().ok().filter(|n| *n > 0)
}
pub(super) fn meta_default() -> Obj {
    Obj::from([
        ("version".into(), V::Str("1.16.1".into())),
        ("xmlns".into(), V::Str("http://subsonic.org/restapi".into())),
    ])
}
fn metadata(m: &Obj) -> Flow<Obj> {
    let mut meta = meta_default();
    for key in ["version", "xmlns", "type", "serverVersion", "openSubsonic"] {
        if let Some(v) = m.get(key) {
            let t = v.text().ok_or(Unsafe)?;
            require(
                clean(t)
                    && (v.string().is_some()
                        || key == "openSubsonic" && matches!(t, "true" | "false")),
            )?;
            meta.insert(key.into(), v.clone());
        }
    }
    Ok(meta)
}
pub(super) fn directories(root: &Obj, requested: &[i32], json: bool) -> Flow<Scope> {
    let meta = metadata(root)?;
    let folders = root.get("musicFolders").and_then(V::object).ok_or(Unsafe)?;
    let allowed = array(folders, "musicFolder")
        .ok_or(Unsafe)?
        .iter()
        .map(|v| library(v.object()?.get("id")?))
        .collect::<Option<Libraries>>()
        .ok_or(Unsafe)?;
    for id in requested {
        if !allowed.contains(id) {
            return reject(failure(
                json,
                &meta,
                200,
                70,
                &format!("Library {id} not found or not accessible"),
            ));
        }
    }
    let target = if requested.is_empty() {
        allowed.clone()
    } else {
        requested.iter().copied().collect()
    };
    Ok(Scope {
        allowed,
        target,
        meta,
    })
}
impl Caller {
    pub fn new(s: &Search, h: &HeaderMap, pool: Pool) -> Self {
        let mut headers = HeaderMap::new();
        for key in [AUTHORIZATION, COOKIE, USER_AGENT] {
            for value in h.get_all(&key) {
                headers.append(key.clone(), value.clone());
            }
        }
        let mut secrets = crate::native::secrets(h);
        let mut pairs = BTreeMap::new();
        let mut batch_auth = !h.keys().any(|k| {
            matches!(
                k.as_str(),
                "cookie" | "authorization" | "remote-user" | "forwarded"
            ) || k.as_str().starts_with("x-")
        });
        for (k, v) in s.params.iter().chain(&s.form) {
            if matches!(k.as_str(), "u" | "p" | "s" | "t") && !v.is_empty() {
                secrets.push(v.clone());
                let encoded = escape(v);
                if encoded != *v {
                    secrets.push(encoded);
                }
            }
            if AUTH.contains(&k.as_str()) && pairs.insert(k.as_str(), v.as_str()).is_some() {
                batch_auth = false
            }
        }
        let has = |k: &str| pairs.get(k).is_some_and(|v| !v.is_empty());
        batch_auth &= has("u")
            && ((has("p") && !pairs.contains_key("t") && !pairs.contains_key("s"))
                || (!pairs.contains_key("p") && has("t") && has("s")));
        let json = pairs
            .get("f")
            .is_some_and(|v| v.eq_ignore_ascii_case("json"));
        let auth = pairs
            .iter()
            .map(|(k, v)| format!("{k}={}", escape(v)))
            .collect::<Vec<_>>()
            .join("&");
        Self {
            pool,
            headers,
            auth,
            secrets,
            batch_auth,
            json,
            deadline: s.deadline,
            remaining: AtomicUsize::new(3 * LIMIT),
        }
    }
    async fn get(&self, op: &str, id: Option<&str>) -> Flow<Response> {
        let mut uri = format!("/rest/{op}.view?{}", self.auth);
        if let Some(id) = id {
            uri.push_str("&id=");
            uri.push_str(&escape(id))
        }
        let mut request = Request::get(uri).body(Body::empty()).map_err(|_| Unsafe)?;
        *request.headers_mut() = self.headers.clone();
        let r = self.pool.subsonic(request, self.deadline).await;
        if denied(&r) {
            return reject(denial(r));
        }
        Ok(r)
    }
    async fn bytes(&self, r: Response) -> Flow<axum::body::Bytes> {
        require(
            r.headers()
                .get_all(CONTENT_ENCODING)
                .iter()
                .all(|v| v == "identity"),
        )?;
        let b = to_bytes(
            r.into_body(),
            LIMIT.min(self.remaining.load(Ordering::Acquire)),
        )
        .await
        .map_err(|_| Unsafe)?;
        self.remaining
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                n.checked_sub(b.len())
            })
            .map_err(|_| Unsafe)?;
        Ok(b)
    }
    async fn frame(&self, r: Response) -> Flow<Obj> {
        if denied(&r) {
            return reject(denial(r));
        }
        if r.status() != StatusCode::OK {
            return Err(Unavailable);
        }
        let b = self.bytes(r).await?;
        let m = decode(&b).ok_or(Unsafe)?;
        require(metadata(&m)?.values().all(|v| self.safe_fallback(v)))?;
        match m.get("status").and_then(V::string) {
            Some("ok") if !m.contains_key("error") => Ok(m),
            Some("failed") => {
                let error = m.get("error").and_then(V::object).ok_or(Unsafe)?;
                // Only the code survives projection. Check both the wire
                // value and its normalized spelling (e.g. XML code="00123").
                let raw = error.get("code").ok_or(Unsafe)?;
                let code: u32 = raw.text().and_then(|x| x.parse().ok()).ok_or(Unsafe)?;
                require(self.safe_fallback(raw) && !self.echo(&code.to_string()))?;
                reject(failure(
                    self.json,
                    &metadata(&m)?,
                    200,
                    code,
                    "Request rejected",
                ))
            }
            _ => Err(Unsafe),
        }
    }
    fn echo(&self, x: &str) -> bool {
        crate::native::echo(x, &self.secrets)
    }
    pub async fn authorize(&self, requested: &[i32]) -> Flow<Scope> {
        let result = async {
            let r = self.get("getMusicFolders", None).await?;
            // Pool synthesizes a plain 502 for IO failures. A protocol
            // upstream 502 with a Date header remains an upstream rejection.
            if r.status() == StatusCode::BAD_GATEWAY && !r.headers().contains_key(DATE) {
                return Err(Unavailable);
            }
            let root =
                self.frame(r)
                    .await
                    .map_err(|e| if matches!(e, Unavailable) { Unsafe } else { e })?;
            directories(&root, requested, self.json)
        }
        .await;
        match result {
            Err(e @ (Unavailable | Unsafe)) => {
                if matches!(e, Unsafe) {
                    Metric::subsonic_502_auth.record()
                }
                reject(failure(
                    self.json,
                    &meta_default(),
                    if matches!(e, Unavailable) { 503 } else { 502 },
                    0,
                    "Upstream unavailable",
                ))
            }
            other => other,
        }
    }
    pub async fn recheck(&self, scope: &Scope) -> Flow<()> {
        if self.authorize(&[]).await?.allowed_meta() != scope.allowed_meta() {
            return reject(failure(
                self.json,
                &scope.meta,
                200,
                70,
                "Library not accessible",
            ));
        }
        Ok(())
    }
    async fn one(&self, scope: &Scope, key: &EntityRef) -> Flow<Option<Obj>> {
        self.recheck(scope).await?;
        let r = self
            .get(
                match key.kind {
                    Song => "getSong",
                    Album => "getAlbum",
                    Artist => "getArtist",
                },
                Some(&key.id),
            )
            .await?;
        if r.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if r.status() != StatusCode::OK {
            return Err(Incomplete);
        }
        let mut m = self
            .frame(r)
            .await
            .map_err(|e| if matches!(e, Unsafe) { Decode } else { e })?;
        require(
            metadata(&m)? == scope.meta
                && GROUPS
                    .iter()
                    .all(|k| m.contains_key(name(*k)) == (*k == key.kind)),
        )?;
        let Some(V::Obj(row)) = m.remove(name(key.kind)) else {
            return Err(Unsafe);
        };
        Ok(Some(row))
    }
    pub async fn stock(
        self: &Arc<Self>,
        scope: Arc<Scope>,
        slots: Arc<Semaphore>,
        plan: &Plan<'_>,
        wide: bool,
    ) -> Flow<Vec<Option<Obj>>> {
        // WAN requests reauthorize inside each slot. Refill a freed slot
        // immediately so one slow song cannot stall the next eleven reads.
        // Keep local six-read barriers and collect results in plan order.
        let mut rows = vec![None; plan.items.len()];
        let mut queue = plan.items.iter().enumerate();
        let mut reads = tokio::task::JoinSet::new();
        let mut pending = None;
        loop {
            if pending.is_none() && (wide || reads.is_empty()) {
                let width = if wide { WAN_READS } else { 6 };
                for (i, candidate) in queue.by_ref().take(width - reads.len()) {
                    let (caller, scope, slots, key) = (
                        self.clone(),
                        scope.clone(),
                        slots.clone(),
                        candidate.hit.key.clone(),
                    );
                    reads.spawn(async move {
                        let _permit = slots.acquire().await.map_err(|_| Cancelled)?;
                        caller.one(&scope, &key).await.map(|row| (i, row))
                    });
                }
            }
            let Some(result) = reads.join_next().await else {
                break;
            };
            match result.unwrap_or(Err(Unsafe)) {
                Ok((i, row)) => rows[i] = row,
                Err(e @ Rejected(_)) => {
                    reads.shutdown().await;
                    return Err(e);
                }
                Err(e) => {
                    if pending.is_none() || matches!(e, Unsafe | Decode) {
                        pending = Some(e)
                    }
                }
            }
            if !wide && reads.is_empty() {
                self.recheck(&scope).await?
            }
        }
        if let Some(e) = pending {
            return Err(e);
        }
        Ok(rows)
    }
    pub async fn batch(
        &self,
        b: &dyn PrivateBatch,
        stamp: &ReadStamp,
        s: &Spec,
        scope: &Scope,
        plan: &Plan<'_>,
    ) -> Flow<Vec<Option<Obj>>> {
        let mut peer = b.peer();
        if !self.batch_auth || !peer.valid(stamp) {
            return Err(Unavailable);
        }
        if plan.items.is_empty() {
            return Ok(vec![]);
        }
        let mut prefix = format!(
            "{}&shape={}",
            self.auth,
            match s.op {
                Endpoint::Search => "search",
                Endpoint::Search2 => "search2",
                _ => "search3",
            }
        );
        for id in &scope.target {
            prefix.push_str(&format!("&musicFolderId={id}"))
        }
        let mut rows = Vec::with_capacity(plan.items.len());
        let max_items = 64.min(128usize.saturating_sub(prefix.split('&').count()));
        loop {
            let start = rows.len();
            let mut form = prefix.clone();
            let mut end = start;
            for candidate in plan.items[start..].iter().take(max_items) {
                let key = &candidate.hit.key;
                let pair = format!("&{}Id={}", name(key.kind), escape(&key.id));
                if form.len() + pair.len() > 65536 {
                    break;
                }
                form.push_str(&pair);
                end += 1;
            }
            require(end > start)?;
            let m = self.frame(b.resolve(peer, form).await).await?;
            rows.extend(batch_rows(&m, scope, &plan.items[start..end])?);
            if end == plan.items.len() {
                break;
            }
            peer = b.peer();
            if !peer.valid(stamp) {
                return Err(Unavailable);
            }
        }
        Ok(rows)
    }
    fn inspect(
        &self,
        v: &V,
        scope: crate::native::PublicScope,
        valid_text: fn(&str) -> bool,
    ) -> Result<(), Metric> {
        if matches!(scope, crate::native::PublicScope::Songs)
            && !matches!(v, V::Array(items) if items.iter().all(|item| item.object().is_some()))
        {
            return Err(Metric::subsonic_502_fallback_envelope);
        }
        match v {
            V::Obj(m) => m.iter().try_for_each(|(k, v)| {
                if !scope.allows(k, v.string()) {
                    return Err(Metric::subsonic_502_fallback_key);
                }
                if self.echo(k) {
                    return Err(Metric::subsonic_502_fallback_echo);
                }
                self.inspect(v, scope.field(k), valid_text)
            }),
            V::Array(a) => a
                .iter()
                .try_for_each(|v| self.inspect(v, scope.item(), valid_text)),
            V::Str(x) if !valid_text(x) => Err(Metric::subsonic_502_fallback_value),
            V::Atom(raw) => {
                let echoed = match raw.as_str() {
                    "null" => false,
                    "true" | "false" => self.echo(raw),
                    _ => crate::native::number_echo(raw, &self.secrets),
                };
                if echoed {
                    Err(Metric::subsonic_502_fallback_echo)
                } else {
                    Ok(())
                }
            }
            V::Str(x) if self.echo(x) => Err(Metric::subsonic_502_fallback_echo),
            _ => Ok(()),
        }
    }
    // Inspect the unprojected tree for keys and echoes, even on fields that
    // won't be rendered. Only verify() can approve a title or album repair.
    pub(super) fn check_row(&self, kind: Kind, row: &Obj) -> Flow<()> {
        let scope = crate::native::PublicScope::row(kind);
        for (key, value) in row {
            if !scope.allows(key, value.string()) {
                return Err(Verify(Metric::subsonic_502_verify_key));
            }
            if self.echo(key) {
                return Err(Verify(Metric::subsonic_502_verify_echo));
            }
            let inspect = |v: &V| {
                self.inspect(v, scope.field(key), metadata_text)
                    .map_err(|reason| {
                        Verify(match reason {
                            Metric::subsonic_502_fallback_key => Metric::subsonic_502_verify_key,
                            Metric::subsonic_502_fallback_echo => Metric::subsonic_502_verify_echo,
                            Metric::subsonic_502_fallback_value => Metric::subsonic_502_verify_text,
                            _ => Metric::subsonic_502_verify_shape,
                        })
                    })
            };
            let check_echo = |text: &str| {
                (!self.echo(text))
                    .then_some(())
                    .ok_or(Verify(Metric::subsonic_502_verify_echo))
            };
            match value {
                V::Str(text) => check_echo(text)?,
                V::Array(items) if key == "albums" => {
                    for item in items {
                        match item {
                            V::Str(text) if text.contains(" \u{90}") => {
                                check_echo(text)?;
                                if !metadata_text(&text.replace(" \u{90}", " ")) {
                                    return Err(Verify(Metric::subsonic_502_verify_text));
                                }
                            }
                            _ => inspect(item)?,
                        }
                    }
                }
                _ => inspect(value)?,
            }
        }
        Ok(())
    }
    pub(super) fn check_projected(&self, value: &V) -> Flow<()> {
        self.inspect(value, crate::native::PublicScope::Other, metadata_text)
            .map_err(|_| Verify(Metric::subsonic_502_verify_echo))
    }
    pub(super) fn safe_fallback(&self, v: &V) -> bool {
        self.inspect(
            v,
            crate::native::PublicScope::Other,
            crate::native::metadata,
        )
        .is_ok()
    }
    pub async fn fallback(&self, r: Request) -> Response {
        let r = self.pool.search(r, self.deadline).await;
        if denied(&r) {
            return denial(r);
        }
        let status = r.status();
        let reject = |reason: Metric| {
            reason.record();
            StatusCode::BAD_GATEWAY.into_response()
        };
        let Ok(bytes) = self.bytes(r).await else {
            return reject(Metric::subsonic_502_fallback_read);
        };
        if status != StatusCode::OK {
            return reject(Metric::subsonic_502_fallback_status);
        }
        let Some(m) = decode(&bytes) else {
            return reject(Metric::subsonic_502_fallback_decode);
        };
        let envelope = match m.get("status").and_then(V::string) {
            Some("ok") => {
                !m.contains_key("error")
                    && ["searchResult2", "searchResult3"]
                        .iter()
                        .any(|k| m.get(*k).and_then(V::object).is_some())
            }
            Some("failed") => m.get("error").and_then(V::object).is_some(),
            _ => false,
        };
        if !envelope {
            return reject(Metric::subsonic_502_fallback_envelope);
        }
        let valid_text = if bytes.trim_ascii_start().starts_with(b"<") {
            metadata_text
        } else {
            crate::native::metadata
        };
        if let Err(reason) =
            self.inspect(&V::Obj(m), crate::native::PublicScope::Envelope, valid_text)
        {
            return reject(reason);
        }
        wire(self.json, 200, bytes)
    }
}
impl Scope {
    fn allowed_meta(&self) -> (&Libraries, &Obj) {
        (&self.allowed, &self.meta)
    }
}
pub(super) fn batch_rows(m: &Obj, scope: &Scope, items: &[&Candidate]) -> Flow<Vec<Option<Obj>>> {
    require(m.get("version").and_then(V::string) == Some("1.16.1"))?;
    let data = m.get("resolve").and_then(V::object).ok_or(Unsafe)?;
    require(
        data.keys()
            .all(|k| matches!(k.as_str(), "musicFolderId" | "artist" | "album" | "song")),
    )?;
    let ids = array(data, "musicFolderId").ok_or(Unsafe)?;
    require(
        ids.len() == scope.target.len()
            && ids
                .iter()
                .map(library)
                .collect::<Option<Libraries>>()
                .as_ref()
                == Some(&scope.target),
    )?;
    let mut rows = vec![None; items.len()];
    for k in GROUPS {
        for item in array(data, name(k)).ok_or(Unsafe)? {
            let obj = item.object().ok_or(Unsafe)?;
            let id = obj.get("id").and_then(V::string).ok_or(Unsafe)?;
            let i = items
                .iter()
                .position(|c| c.hit.key.kind == k && c.hit.key.id == id)
                .ok_or(Unsafe)?;
            require(rows[i].replace(obj.clone()).is_none())?
        }
    }
    Ok(rows)
}
