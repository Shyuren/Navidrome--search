//! Read-only beta membership. Navidrome still authenticates admitted requests.
use crate::config::Config;
use axum::{
    body::{to_bytes, Body, Bytes},
    extract::Request,
    http::{header, Method, StatusCode},
    response::{IntoResponse, Response},
};
use search_runtime::serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use std::{
    collections::{HashMap, HashSet},
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, Once, RwLock,
    },
    time::Duration,
};

const LOGIN_LIMIT: usize = 8 << 10;
const FORM_LIMIT: usize = 10 << 20;
const ND_AUTH: &str = "x-nd-authorization";
type Fields<'a> = HashMap<String, &'a RawValue>;

#[derive(Clone, Copy, Default)]
enum Mode {
    #[default]
    Allowlist,
    Open,
}

#[derive(Deserialize)]
#[serde(crate = "search_runtime::serde")]
#[serde(deny_unknown_fields)]
struct AllowlistDocument {
    schema_version: u64,
    mode: String,
    max_seats: u64,
    users: Vec<String>,
    updated_at: String,
    revision: u64,
}

#[derive(Default)]
struct AllowlistSnapshot {
    mode: Mode,
    users: HashSet<String>,
    revision: Option<u64>,
}

impl AllowlistSnapshot {
    fn parse(raw: &[u8]) -> Option<Self> {
        // Serde also accepts positional arrays for structs. The contract only accepts objects.
        if raw.iter().copied().find(|b| !b.is_ascii_whitespace()) != Some(b'{') {
            return None;
        }
        let doc: AllowlistDocument = serde_json::from_slice(raw).ok()?;
        if doc.schema_version != 1 || doc.max_seats > 100_000 || !utc_seconds(&doc.updated_at) {
            return None;
        }
        let mode = match doc.mode.as_str() {
            "allowlist" => Mode::Allowlist,
            "open" => Mode::Open,
            _ => return None,
        };
        let mut users = HashSet::new();
        for user in doc.users {
            if !(1..=64).contains(&user.len())
                || !user
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._@-".contains(&b))
                || !users.insert(user.to_ascii_lowercase())
            {
                return None;
            }
        }
        Some(Self {
            mode,
            users,
            revision: Some(doc.revision),
        })
    }
}

fn utc_seconds(s: &str) -> bool {
    let b = s.as_bytes();
    let [_, _, _, _, b'-', _, _, b'-', _, _, b'T', _, _, b':', _, _, b':', _, _, b'Z'] = *b else {
        return false;
    };
    let number = |start, end| {
        b[start..end].iter().try_fold(0u16, |total, &c| {
            c.is_ascii_digit().then(|| total * 10 + u16::from(c - b'0'))
        })
    };
    let (Some(year), Some(month), Some(day), Some(hour), Some(min), Some(sec)) = (
        number(0, 4),
        number(5, 7),
        number(8, 10),
        number(11, 13),
        number(14, 16),
        number(17, 19),
    ) else {
        return false;
    };
    let days = match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        _ => return false,
    };
    (1..=days).contains(&day) && hour <= 23 && min <= 59 && sec <= 59
}

fn normalize(user: &str) -> String {
    user.trim().to_lowercase()
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileStamp(u64, u64, i64, i64, u64);

fn stamp(path: &Path) -> io::Result<FileStamp> {
    let meta = fs::metadata(path)?;
    if !meta.is_file() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(FileStamp(
        meta.dev(),
        meta.ino(),
        meta.mtime(),
        meta.mtime_nsec(),
        meta.len(),
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Observed {
    Missing(io::ErrorKind),
    Unreadable(FileStamp, io::ErrorKind),
    Invalid(FileStamp),
    Loaded(FileStamp),
}

struct State {
    path: PathBuf,
    register_url: String,
    message: String,
    log_errors: bool,
    snapshot: RwLock<Arc<AllowlistSnapshot>>,
    observed: Mutex<Option<Observed>>,
    reload_errors: AtomicU64,
    polling: Once,
}

impl State {
    fn reload(&self) {
        let mut observed = self.observed.lock().unwrap();
        let next = match stamp(&self.path) {
            Ok(file) => {
                if matches!(*observed, Some(Observed::Loaded(old) | Observed::Invalid(old)) if old == file)
                {
                    return;
                }
                match fs::read(&self.path) {
                    Ok(raw) => {
                        // A concurrent replacement should be picked up from its own inode.
                        if stamp(&self.path).ok() != Some(file) {
                            return;
                        }
                        if let Some(parsed) = AllowlistSnapshot::parse(&raw) {
                            *self.snapshot.write().unwrap() = Arc::new(parsed);
                            Observed::Loaded(file)
                        } else {
                            Observed::Invalid(file)
                        }
                    }
                    // Retry I/O failures even when chmod leaves the file stamp unchanged.
                    Err(error) => Observed::Unreadable(file, error.kind()),
                }
            }
            Err(error) => Observed::Missing(error.kind()),
        };
        if *observed != Some(next) && !matches!(next, Observed::Loaded(_)) {
            self.reload_errors.fetch_add(1, Ordering::Relaxed);
            if self.log_errors {
                eprintln!("sonara allowlist reload failed");
            }
        }
        *observed = Some(next);
    }
}

#[derive(Clone)]
pub(crate) struct Allowlist(Arc<State>);

impl Allowlist {
    pub(crate) fn new(config: &Config, log_errors: bool) -> Option<Self> {
        let path = config
            .allowlist_path
            .as_ref()
            .filter(|p| !p.as_os_str().is_empty())?
            .clone();
        let register_url = config.beta_register_url.clone();
        let this = Self(Arc::new(State {
            path,
            message: format!("Sonara beta access required: please register at {register_url}"),
            register_url,
            log_errors,
            snapshot: RwLock::new(Arc::default()),
            observed: Mutex::new(None),
            reload_errors: AtomicU64::new(0),
            polling: Once::new(),
        }));
        this.0.reload();
        this.start_polling();
        Some(this)
    }

    fn start_polling(&self) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        self.0.polling.call_once(|| {
            let state = Arc::downgrade(&self.0);
            let period = Duration::from_secs(1);
            let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            tokio::spawn(async move {
                loop {
                    ticks.tick().await;
                    let Some(state) = state.upgrade() else { return };
                    if tokio::task::spawn_blocking(move || state.reload())
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            });
        });
    }

    fn snapshot(&self) -> Arc<AllowlistSnapshot> {
        self.0.snapshot.read().unwrap().clone()
    }

    pub(crate) async fn check(&self, request: &mut Request, config: &Config) -> Option<Response> {
        self.start_polling();
        if matches!(self.snapshot().mode, Mode::Open) {
            return None;
        }
        let route = protected_route(request.uri().path(), request.method())?;
        match route {
            Route::Subsonic => {
                let mut params = SubsonicParams::default();
                params.parse(request.uri().query().unwrap_or_default().as_bytes(), false);
                if matches!(
                    *request.method(),
                    Method::POST | Method::PUT | Method::PATCH
                ) && request
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .is_some_and(|v| {
                        v.as_bytes()
                            .split(|b| *b == b';')
                            .next()
                            .is_some_and(|media| {
                                media
                                    .trim_ascii()
                                    .eq_ignore_ascii_case(b"application/x-www-form-urlencoded")
                            })
                    })
                {
                    if let Some(bytes) = buffer(request, config.request_timeout, FORM_LIMIT).await {
                        params.parse(&bytes, true);
                    } else {
                        params.invalid = true;
                    }
                }
                let admitted =
                    !params.invalid && params.user.as_ref().is_some_and(|user| self.admits(user));
                (!admitted).then(|| self.subsonic_denied(&params))
            }
            Route::Login => {
                let user = buffer(request, config.request_timeout, LOGIN_LIMIT)
                    .await
                    .and_then(|body| {
                        // Keep other fields as borrowed JSON; never decode the password.
                        let fields: Fields<'_> = serde_json::from_slice(&body).ok()?;
                        field(&fields, "username")
                    });
                (!user.is_some_and(|user| self.admits(&user))).then(|| self.native_denied())
            }
            Route::Native => (!jwt_user(request, config).is_some_and(|user| self.admits(&user)))
                .then(|| self.native_denied()),
        }
    }

    fn admits(&self, normalized: &str) -> bool {
        let snapshot = self.snapshot();
        matches!(snapshot.mode, Mode::Open) || snapshot.users.contains(normalized)
    }

    fn subsonic_denied(&self, params: &SubsonicParams) -> Response {
        let message = &self.0.message;
        let format = params.format.as_deref().unwrap_or_default();
        let (content_type, body) = if format.eq_ignore_ascii_case("jsonp")
            || format.eq_ignore_ascii_case("json")
        {
            let payload = json!({"subsonic-response": {
                "status": "failed", "version": "1.16.1", "error": {"code": 50, "message": message}
            }});
            match params
                .callback
                .as_deref()
                .filter(|cb| format.eq_ignore_ascii_case("jsonp") && safe_callback(cb))
            {
                Some(callback) => ("application/javascript", format!("{callback}({payload})")),
                None => ("application/json", payload.to_string()),
            }
        } else {
            let escaped = quick_xml::escape::escape(message.as_str());
            (
                "application/xml",
                format!(
                    concat!(
                        r#"<?xml version="1.0" encoding="UTF-8"?>"#,
                        r#"<subsonic-response xmlns="http://subsonic.org/restapi" status="failed" version="1.16.1">"#,
                        r#"<error code="50" message="{escaped}"/></subsonic-response>"#
                    ),
                    escaped = escaped
                ),
            )
        };
        response(StatusCode::OK, content_type, body)
    }

    fn native_denied(&self) -> Response {
        response(StatusCode::FORBIDDEN, "application/json", json!({
            "error": self.0.message, "code": "BETA_ACCESS_DENIED", "register_url": self.0.register_url
        }).to_string())
    }
}

pub(crate) fn status_fields(body: &mut Value, allowlist: Option<&Allowlist>) {
    let snapshot = allowlist.map(Allowlist::snapshot);
    body["allowlist_enabled"] = allowlist.is_some().into();
    body["allowlist_mode"] = snapshot
        .as_ref()
        .map(|s| match s.mode {
            Mode::Allowlist => "allowlist",
            Mode::Open => "open",
        })
        .into();
    body["allowlist_user_count"] = snapshot.as_ref().map_or(0, |s| s.users.len()).into();
    body["allowlist_revision"] = snapshot.and_then(|s| s.revision).into();
    body["allowlist_reload_errors"] = allowlist
        .map_or(0, |s| s.0.reload_errors.load(Ordering::Relaxed))
        .into();
}

fn response(status: StatusCode, content_type: &'static str, body: String) -> Response {
    (
        status,
        [
            ("content-type", content_type),
            ("cache-control", "no-store"),
            ("x-content-type-options", "nosniff"),
        ],
        body,
    )
        .into_response()
}

async fn buffer(request: &mut Request, timeout: Duration, limit: usize) -> Option<Bytes> {
    let body = std::mem::take(request.body_mut());
    let bytes = tokio::time::timeout(timeout, to_bytes(body, limit))
        .await
        .ok()?
        .ok()?;
    *request.body_mut() = Body::from(bytes.clone());
    Some(bytes)
}

fn field(fields: &Fields<'_>, name: &str) -> Option<String> {
    let raw = fields.get(name)?;
    let user: String = serde_json::from_str(raw.get()).ok()?;
    let user = normalize(&user);
    (!user.is_empty()).then_some(user)
}

#[derive(Clone, Copy)]
enum Route {
    Subsonic,
    Login,
    Native,
}

fn protected_route(path: &str, method: &Method) -> Option<Route> {
    let classify = |root: &[u8], tail: &[&[u8]]| match root {
        b"rest" => Some(Route::Subsonic),
        b"api" => Some(Route::Native),
        b"auth" if *method == Method::POST && tail == [b"login" as &[u8]] => Some(Route::Login),
        _ => None,
    };
    let decoded = unescape(path.as_bytes(), false)?;
    let mut segments = Vec::new();
    for part in decoded.split(|&b| b == b'/') {
        match part {
            b"" | b"." => (),
            b".." => {
                segments.pop();
            }
            _ => segments.push(part),
        }
    }
    // Match both the original decoded root and the cleaned routing path.
    let mut original = decoded.split(|&b| b == b'/').filter(|p| !p.is_empty());
    segments
        .split_first()
        .and_then(|(&root, tail)| classify(root, tail))
        .or_else(|| match original.next()? {
            b"rest" => Some(Route::Subsonic),
            b"api" => Some(Route::Native),
            _ => None,
        })
}

fn unescape(raw: &[u8], form: bool) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(raw.len());
    let mut pos = 0;
    while pos < raw.len() {
        let byte = raw[pos];
        if byte == b'%' {
            let escape = raw.get(pos + 1..pos + 3).and_then(|pair| {
                let high = (pair[0] as char).to_digit(16)?;
                let low = (pair[1] as char).to_digit(16)?;
                Some((high * 16 + low) as u8)
            });
            if let Some(escape) = escape {
                out.push(escape);
                pos += 3;
                continue;
            }
            if form {
                return None;
            }
        }
        out.push(if byte == b'+' && form { b' ' } else { byte });
        pos += 1;
    }
    Some(out)
}

#[derive(Default)]
struct SubsonicParams {
    user: Option<String>,
    format: Option<String>,
    callback: Option<String>,
    invalid: bool,
}

impl SubsonicParams {
    fn parse(&mut self, raw: &[u8], body: bool) {
        let (mut format, mut callback) = (None, None);
        for parameter in raw.split(|&b| b == b'&') {
            let mut pair = parameter.splitn(2, |&b| b == b'=');
            let key = pair.next().unwrap_or_default();
            let value = pair.next().unwrap_or_default();
            match unescape(key, true).as_deref() {
                Some(b"u") => {
                    let user = unescape(value, true)
                        .and_then(|v| String::from_utf8(v).ok())
                        .map(|v| normalize(&v));
                    if parameter.contains(&b';')
                        || user.as_ref().is_none_or(String::is_empty)
                        || self
                            .user
                            .as_ref()
                            .is_some_and(|old| Some(old) != user.as_ref())
                    {
                        self.invalid = true;
                    }
                    self.user = user;
                }
                Some(b"f") if format.is_none() => {
                    format = unescape(value, true).and_then(|v| String::from_utf8(v).ok())
                }
                Some(b"callback") if callback.is_none() => {
                    callback = unescape(value, true).and_then(|v| String::from_utf8(v).ok())
                }
                // Navidrome's API-key branch can authenticate a different account than u.
                Some(b"apiKey") if !value.is_empty() => self.invalid = true,
                _ => (),
            }
        }
        if body || self.format.is_none() {
            self.format = format.or(self.format.take());
        }
        if body || self.callback.is_none() {
            self.callback = callback.or(self.callback.take());
        }
    }
}

fn safe_callback(callback: &str) -> bool {
    callback.len() <= 128
        && callback.split('.').all(|part| {
            let mut bytes = part.bytes();
            bytes
                .next()
                .is_some_and(|b| b.is_ascii_alphabetic() || matches!(b, b'_' | b'$'))
                && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$'))
        })
}

fn jwt_user(request: &Request, config: &Config) -> Option<String> {
    let headers = request.headers();
    let mut user = None;
    for name in [ND_AUTH, "authorization"] {
        for value in headers.get_all(name) {
            if config
                .strip_auth_headers
                .iter()
                .any(|header| *header == name)
                || headers.get_all(header::CONNECTION).iter().any(|v| {
                    v.as_bytes()
                        .split(|b| *b == b',')
                        .any(|token| token.trim_ascii().eq_ignore_ascii_case(name.as_bytes()))
                })
            {
                return None;
            }
            let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
            if !scheme.eq_ignore_ascii_case("bearer") {
                return None;
            }
            let subject = jwt_subject(token)?;
            if user.as_ref().is_some_and(|old| *old != subject) {
                return None;
            }
            user = Some(subject);
        }
    }
    let user = user?;
    // Stock Navidrome also accepts cookie and query tokens. They may not
    // override the caller whose mandatory Bearer header we just checked.
    for cookie in headers.get_all(header::COOKIE) {
        for item in cookie.to_str().ok()?.split(';') {
            if let Some((_, token)) = item
                .trim_ascii()
                .split_once('=')
                .filter(|(name, _)| name.trim_ascii() == "jwt")
            {
                let token = token
                    .strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                    .unwrap_or(token);
                if jwt_subject(token).as_deref() != Some(&user) {
                    return None;
                }
            }
        }
    }
    for (key, token) in form_urlencoded::parse(request.uri().query().unwrap_or_default().as_bytes())
    {
        if key == "jwt" && jwt_subject(&token).as_deref() != Some(&user) {
            return None;
        }
    }
    Some(user)
}

fn jwt_subject(token: &str) -> Option<String> {
    let mut parts = token.split('.');
    let header = parts.next()?;
    let payload = parts.next()?;
    let signature = parts.next()?;
    if header.is_empty()
        || signature.is_empty()
        || parts.next().is_some()
        || !header
            .bytes()
            .chain(signature.bytes())
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'='))
    {
        return None;
    }
    let decoded = base64url(payload)?;
    let fields: Fields<'_> = serde_json::from_slice(&decoded).ok()?;
    match (fields.contains_key("sub"), fields.contains_key("u")) {
        (true, true) => {
            let sub = field(&fields, "sub")?;
            (field(&fields, "u")? == sub).then_some(sub)
        }
        (true, false) => field(&fields, "sub"),
        (false, true) => field(&fields, "u"),
        (false, false) => None,
    }
}

fn base64url(encoded: &str) -> Option<Vec<u8>> {
    let data = encoded.trim_end_matches('=');
    let padding = encoded.len() - data.len();
    if data.len() % 4 == 1 || padding != 0 && (padding > 2 || !encoded.len().is_multiple_of(4)) {
        return None;
    }
    let mut out = Vec::with_capacity(data.len() / 4 * 3 + 2);
    let (mut acc, mut bits) = (0u16, 0);
    for b in data.bytes() {
        let digit = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
        acc = (acc << 6) | u16::from(digit);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    (acc == 0).then_some(out)
}
