use super::{
    json::{encode_object, Object, Value},
    Event, PublicScope, Stop,
};
use crate::http::{strip_entity, Pool};
use axum::{
    body::{to_bytes, Body, Bytes},
    extract::Request,
    http::{header::*, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use std::time::Duration;
use tokio::time::{timeout_at, Instant};
pub(super) const LIMIT: usize = 2 * 1024 * 1024;
const TOTAL: &str = "x-total-count";
fn identity(headers: &HeaderMap) -> bool {
    headers
        .get_all(CONTENT_ENCODING)
        .iter()
        .all(|value| value.as_bytes().eq_ignore_ascii_case(b"identity"))
}
fn response(mut headers: HeaderMap, status: StatusCode, body: Bytes) -> Response {
    strip_entity(&mut headers);
    headers.remove(CONTENT_RANGE);
    headers.remove(TOTAL);
    headers.insert(CONTENT_LENGTH, body.len().into());
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    (status, headers, body).into_response()
}
struct GuardedBytes<Guard> {
    data: String,
    _guard: Guard,
}
impl<Guard> AsRef<[u8]> for GuardedBytes<Guard> {
    fn as_ref(&self) -> &[u8] {
        self.data.as_bytes()
    }
}
pub fn encode(rows: &[Object], start: usize, end: usize) -> String {
    let mut body = String::from("[");
    for (index, row) in rows.iter().take(end).skip(start).enumerate() {
        if index != 0 {
            body.push(',')
        }
        encode_object(row, &mut body)
    }
    body.push(']');
    body
}
pub fn render(
    mut headers: HeaderMap,
    data: String,
    total: usize,
    guard: impl Send + 'static,
) -> Response {
    let body = Bytes::from_owner(GuardedBytes {
        data,
        _guard: guard,
    });
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if !headers
        .get_all(ACCESS_CONTROL_EXPOSE_HEADERS)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
        .any(|name| name.trim_ascii().eq_ignore_ascii_case(TOTAL.as_bytes()))
    {
        headers.append(
            ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static("X-Total-Count"),
        );
    }
    let mut result = response(headers, StatusCode::OK, body);
    result.headers_mut().insert(TOTAL, total.into());
    result
}

pub fn secrets(headers: &HeaderMap) -> Vec<String> {
    let mut values = vec![];
    for key in ["authorization", "x-nd-authorization"] {
        for value in headers.get_all(key) {
            let Ok(value) = value.to_str() else { continue };
            let value = value.trim();
            let token = value
                .split_once(char::is_whitespace)
                .map_or(value, |(_, v)| v.trim());
            if !token.is_empty() {
                values.push(token.to_owned());
            }
        }
    }
    // Short cookie flags commonly coincide with IDs. Explicit authorization
    // tokens above must still be protected regardless of length.
    for cookie in headers.get_all(COOKIE) {
        let Ok(cookie) = cookie.to_str() else {
            continue;
        };
        values.extend(
            cookie
                .split(';')
                .filter_map(|v| v.split_once('=').map(|(_, v)| v.trim()))
                .filter(|v| v.len() >= 3)
                .map(str::to_owned),
        );
    }
    values
}

// Drop individual tainted header values, including opaque byte values
// that cannot be checked as text. Check encoding before removing anything.
pub(crate) fn filter_headers(headers: &mut HeaderMap, secrets: &[String]) {
    filter_response_headers(headers, false, secrets);
}

fn filter_response_headers(headers: &mut HeaderMap, search: bool, secrets: &[String]) {
    // HeaderName is already ASCII-lowercased by http. Keep values case sensitive.
    let folded: Vec<_> = secrets.iter().map(|s| s.to_ascii_lowercase()).collect();
    // Search reads treat a repeated field as a unit, except for independent
    // Set-Cookie lines. Direct passthrough preserves each clean value.
    let mut remove = Vec::new();
    headers.retain(|name, value| {
        let clean = !super::echo(name.as_str(), &folded)
            && std::str::from_utf8(value.as_bytes()).is_ok_and(|text| !super::echo(text, secrets));
        if search && !clean && name != SET_COOKIE {
            remove.push(name.clone());
        }
        clean
    });
    for name in remove {
        headers.remove(name);
    }
}
pub struct Caller<'a> {
    pub pool: &'a Pool,
    pub headers: &'a HeaderMap,
    pub end: Instant,
}
impl Caller<'_> {
    pub async fn get(&self, uri: &str) -> Result<(HeaderMap, Bytes), Stop> {
        self.read(uri, Stop::Fallback).await
    }
    pub async fn read(&self, uri: &str, unreadable: Stop) -> Result<(HeaderMap, Bytes), Stop> {
        if Instant::now() >= self.end {
            return Err(Stop::Fallback);
        }
        let mut request = Request::get(uri)
            .body(Body::empty())
            .map_err(|_| Stop::Fallback)?;
        *request.headers_mut() = self.headers.clone();
        let (mut parts, body) = self.pool.search(request, self.end).await.into_parts();
        let denied = matches!(parts.status.as_u16(), 401 | 403);
        if !denied && parts.status != StatusCode::OK {
            return Err(Stop::Fallback);
        }
        let data = if identity(&parts.headers) {
            timeout_at(self.end - Duration::from_millis(1), to_bytes(body, LIMIT))
                .await
                .ok()
                .and_then(Result::ok)
        } else {
            None
        };
        filter_response_headers(&mut parts.headers, true, &secrets(self.headers));
        if denied {
            return Err(Stop::Denied(Box::new(response(
                parts.headers,
                parts.status,
                data.filter(|body| body.as_ref() == b"denied")
                    .unwrap_or_default(),
            ))));
        }
        Ok((parts.headers, data.ok_or(unreadable)?))
    }
}
pub async fn fallback(
    pool: &Pool,
    request: Request,
    end: Instant,
    kind: search_runtime::Kind,
) -> Response {
    Event::native_fallback.record();
    let secrets = secrets(request.headers());
    let scope = if kind == search_runtime::Kind::Song {
        PublicScope::Songs
    } else {
        PublicScope::Other
    };
    let result = pool.search(request, end).await;
    if result.status() == StatusCode::SERVICE_UNAVAILABLE {
        Event::native_503_fallback.record();
    }
    if result.status() != StatusCode::OK {
        return result.status().into_response();
    }
    let (mut parts, body) = result.into_parts();
    if identity(&parts.headers) {
        if let Ok(data) = to_bytes(body, LIMIT).await {
            if std::str::from_utf8(&data)
                .ok()
                .and_then(Value::parse)
                .is_some_and(|value| {
                    matches!(value, Value::Array(_) | Value::Object(_))
                        && scope.public(&value)
                        && !super::verify::echoes(&value, &secrets)
                })
            {
                filter_response_headers(&mut parts.headers, true, &secrets);
                return Response::from_parts(parts, Body::from(data));
            }
        }
    }
    Event::native_503_fallback.record();
    StatusCode::SERVICE_UNAVAILABLE.into_response()
}
