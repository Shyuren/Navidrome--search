use super::{
    json::{encode_object, Object, Value},
    PublicScope, Stop,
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
const LIMIT: usize = 2 * 1024 * 1024;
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
    for (key, value) in headers {
        let Ok(value) = value.to_str() else { continue };
        match key.as_str() {
            "authorization" | "x-nd-authorization" => values.push(
                value
                    .trim()
                    .split_once(char::is_whitespace)
                    .map_or(value, |(_, v)| v)
                    .trim()
                    .to_owned(),
            ),
            "cookie" => values.extend(
                value
                    .split(';')
                    .filter_map(|v| v.split_once('=').map(|(_, v)| v.trim().to_owned())),
            ),
            _ => (),
        }
    }
    values.retain(|v| !v.is_empty());
    values
}
pub struct Caller<'a> {
    pub pool: &'a Pool,
    pub headers: &'a HeaderMap,
    pub end: Instant,
}
impl Caller<'_> {
    pub async fn get(&self, uri: &str) -> Result<(HeaderMap, Bytes), Stop> {
        if Instant::now() >= self.end {
            return Err(Stop::Fallback);
        }
        let mut request = Request::get(uri)
            .body(Body::empty())
            .map_err(|_| Stop::Fallback)?;
        *request.headers_mut() = self.headers.clone();
        let (parts, body) = self.pool.search(request, self.end).await.into_parts();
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
        if denied {
            return Err(Stop::Denied(Box::new(response(
                parts.headers,
                parts.status,
                data.filter(|body| body.as_ref() == b"denied")
                    .unwrap_or_default(),
            ))));
        }
        Ok((parts.headers, data.ok_or(Stop::Fallback)?))
    }
}
pub async fn fallback(
    pool: &Pool,
    request: Request,
    end: Instant,
    kind: search_runtime::Kind,
) -> Response {
    let secrets = secrets(request.headers());
    let scope = if kind == search_runtime::Kind::Song {
        PublicScope::Songs
    } else {
        PublicScope::Other
    };
    let result = pool.search(request, end).await;
    if result.status() != StatusCode::OK {
        return result.status().into_response();
    }
    let (parts, body) = result.into_parts();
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
                return Response::from_parts(parts, Body::from(data));
            }
        }
    }
    StatusCode::SERVICE_UNAVAILABLE.into_response()
}
