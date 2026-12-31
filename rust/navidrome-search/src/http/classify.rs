use super::{pool::StreamBody, Endpoint, Search};
use crate::config::Mode;
use axum::{
    body::{Body, Bytes},
    extract::Request,
    http::{header::*, Method},
};
use http_body_util::BodyExt;
use std::collections::HashMap;
use tokio::time::{timeout_at, Instant};

const LIMIT: usize = 65536;
fn decode(raw: &str, form: bool) -> Result<String, u16> {
    let mut bytes = raw.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    while let Some((&byte, rest)) = bytes.split_first() {
        bytes = rest;
        if byte == b'%' && bytes.len() >= 2 {
            if let (Some(high), Some(low)) = (
                (bytes[0] as char).to_digit(16),
                (bytes[1] as char).to_digit(16),
            ) {
                decoded.push((high * 16 + low) as u8);
                bytes = &bytes[2..];
                continue;
            }
        }
        decoded.push(if form && byte == b'+' { b' ' } else { byte });
    }
    String::from_utf8(decoded).map_err(|_| 400u16)
}
pub(crate) fn path(raw: &str) -> String {
    decode(raw, false).unwrap_or_default()
}
type Pairs = Vec<(String, String)>;

mod native;

fn jsonp_format(params: &Pairs) -> bool {
    params
        .iter()
        .any(|(key, value)| key == "f" && value.eq_ignore_ascii_case("jsonp"))
}

pub(super) fn native_params(
    request: &mut Request,
    endpoint: Endpoint,
    mode: Mode,
) -> Result<Option<(Pairs, String)>, u16> {
    let Ok(mut params) = pairs(request.uri().query().unwrap_or_default(), None) else {
        return Ok(None);
    };
    if mode == Mode::Ids {
        let field = if endpoint == Endpoint::Song {
            "title"
        } else {
            "name"
        };
        // Canonicalize before any classification bypass (including unsupported filters).
        let text = |key: &str| {
            ["q", "query", field]
                .iter()
                .any(|name| key.eq_ignore_ascii_case(name))
        };
        let mut value = None;
        let mut field_seen = false;
        for (key, raw) in &params {
            if !text(key) {
                continue;
            }
            // Direct fields use the first value, even when empty. Aliases must still agree.
            if key.eq_ignore_ascii_case(field) {
                if field_seen {
                    continue;
                }
                field_seen = true;
            }
            if raw.trim().trim_matches('"').trim().is_empty() {
                continue;
            }
            if value.replace(raw).is_some_and(|previous| previous != raw) {
                return Err(400);
            }
        }
        if let Some(raw) = value.cloned() {
            let mut first = Some(raw);
            params.retain_mut(|(key, value)| {
                if !text(key) {
                    return true;
                }
                let Some(raw) = first.take() else {
                    return false;
                };
                *key = field.into();
                *value = raw;
                true
            });
            let query = crate::native::query(&params);
            *request.uri_mut() = format!("{}?{query}", request.uri().path())
                .parse()
                .map_err(|_| 400u16)?;
        }
    }
    if jsonp_format(&params)
        || params
            .iter()
            .any(|(key, _)| matches!(key.as_str(), "callback" | "jsonp"))
    {
        return Ok(None);
    }
    Ok(native::term(&params, endpoint, mode).map(|term| (params, term)))
}
pub(super) fn pairs(raw: &str, limit: Option<usize>) -> Result<Pairs, u16> {
    let mut result = vec![];
    for pair in raw.split('&').filter(|pair| !pair.is_empty()) {
        if limit == Some(result.len()) {
            return Err(400);
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        result.push((decode(key, true)?, decode(value, true)?));
    }
    Ok(result)
}
pub(super) async fn read(request: &mut Request, strict: bool) -> Result<Option<Bytes>, u16> {
    let bytes = buffer(request.body_mut(), LIMIT)
        .await
        .map_err(|_| 400u16)?;
    if strict && bytes.is_none() {
        return Err(400);
    }
    Ok(bytes)
}

pub(super) async fn buffer(body: &mut Body, limit: usize) -> Result<Option<Bytes>, axum::Error> {
    let mut data = Vec::new();
    while let Some(frame) = body.frame().await {
        let Ok(chunk) = frame?.into_data() else {
            continue;
        };
        if chunk.len() > limit - data.len() {
            let remainder = std::mem::take(body);
            let tail = Body::new(StreamBody {
                prefix: Some(chunk),
                inner: remainder,
                deadline: None,
            });
            *body = Body::new(StreamBody {
                prefix: (!data.is_empty()).then(|| data.into()),
                inner: tail,
                deadline: None,
            });
            return Ok(None);
        }
        data.extend_from_slice(&chunk);
    }
    let data = Bytes::from(data);
    *body = Body::from(data.clone());
    Ok(Some(data))
}

fn merge<'a>(
    params: &'a Pairs,
    fields: &'a Pairs,
    strict: bool,
    jsonp: bool,
) -> Result<HashMap<&'a str, &'a str>, u16> {
    let mut values = HashMap::new();
    for location in [params, fields] {
        let mut local = HashMap::new();
        for (key, value) in location {
            let key = key.as_str();
            if matches!(key, "musicFolderId" | "callback" | "jsonp") || jsonp && key == "f" {
                continue;
            }
            let value = value.as_str();
            let duplicate = local.insert(key, value);
            if strict
                && (duplicate.is_some_and(|old| old != value)
                    || (matches!(
                        key,
                        "u" | "t" | "s" | "p" | "c" | "v" | "f" | "format" | "player"
                    ) && values.get(key).is_some_and(|old| *old != value)))
            {
                return Err(400);
            }
        }
        values.extend(local);
    }
    Ok(values)
}

fn library_ids(params: &Pairs, fields: &Pairs) -> Result<Vec<i32>, u16> {
    let mut libraries = Vec::new();
    let mut blank = false;
    for (_, value) in params
        .iter()
        .chain(fields)
        .filter(|(key, _)| key == "musicFolderId")
    {
        if value.is_empty() {
            blank = true;
            continue;
        }
        if !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(400);
        }
        let id = value.parse::<i32>().map_err(|_| 400u16)?;
        if id == 0 {
            return Err(400);
        }
        if !libraries.contains(&id) {
            libraries.push(id);
        }
    }
    if blank && !libraries.is_empty() {
        return Err(400);
    }
    Ok(libraries)
}

pub(super) async fn classify(
    request: &mut Request,
    mode: Mode,
    endpoint: Endpoint,
    path: &str,
    deadline: Instant,
) -> Result<Option<Search>, u16> {
    let strict = mode == Mode::Ids;
    let headers = request.headers();
    let post = request.method() == Method::POST;
    let form =
        post && headers.get(CONTENT_TYPE).is_some_and(|header| {
            header
                .as_bytes()
                .split(|byte| *byte == b';')
                .next()
                .unwrap_or_default()
                .trim_ascii()
                .eq_ignore_ascii_case(b"application/x-www-form-urlencoded")
        }) && (!strict
            || (!headers.contains_key(CONTENT_ENCODING)
                && headers.get_all(CONTENT_TYPE).iter().count() == 1));
    let empty_allowed = endpoint != Endpoint::Search
        && !headers.contains_key(CONTENT_TYPE)
        && !headers.contains_key(CONTENT_ENCODING)
        && !headers.contains_key(TRANSFER_ENCODING)
        && headers
            .get(CONTENT_LENGTH)
            .is_none_or(|length| length == "0");
    if !strict && request.method() != Method::GET && !form {
        return Ok(None);
    }
    let body = if request.method() == Method::GET || request.method() == Method::HEAD {
        Bytes::new()
    } else {
        let result = if strict {
            timeout_at(deadline, read(request, true))
                .await
                .map_err(|_| 504u16)??
        } else {
            read(request, false).await?
        };
        let Some(data) = result else { return Ok(None) };
        data
    };
    let raw = request.uri().query().unwrap_or_default();
    if strict && path.len() + raw.len() > 8192 {
        return Err(400);
    }
    let parsed: Result<_, u16> = (|| {
        let params = pairs(raw, strict.then_some(128))?;
        let fields = if form {
            pairs(
                std::str::from_utf8(&body).map_err(|_| 400u16)?,
                strict.then(|| 128 - params.len()),
            )?
        } else {
            vec![]
        };
        Ok((params, fields))
    })();
    let (params, fields) = match parsed {
        Err(_) if !strict => return Ok(None),
        other => other?,
    };
    let jsonp = jsonp_format(&params) || jsonp_format(&fields);
    let callback = params
        .iter()
        .chain(&fields)
        .any(|(key, _)| matches!(key.as_str(), "callback" | "jsonp"));
    let values = merge(&params, &fields, strict, jsonp)?;
    if !matches!(*request.method(), Method::GET | Method::POST)
        || post && !(form || empty_allowed && body.is_empty())
        || callback
    {
        return Ok(None);
    }
    let format = values.get("f").copied().unwrap_or("xml");
    if jsonp
        || strict && !format.eq_ignore_ascii_case("xml") && !format.eq_ignore_ascii_case("json")
    {
        return Ok(None);
    }
    let raw_term = values.get("query").copied().unwrap_or_default();
    let mut term = raw_term.trim();
    let mut libraries = vec![];
    if strict {
        term = term.trim_matches(['\'', '"']).trim();
        let legacy = endpoint == Endpoint::Search;
        let mut filtered = false;
        for key in ["artist", "album", "title", "any"] {
            if let Some(value) = values.get(key).filter(|value| !value.is_empty()) {
                if value.chars().count() > 256 || legacy && key == "any" && !term.is_empty() {
                    return Err(400);
                }
                filtered = true;
            }
        }
        if term.chars().count() > 256 {
            return Err(400);
        }
        let valid_number = |key: &str| {
            values
                .get(key)
                .is_none_or(|value| value.trim().parse::<i64>().is_ok_and(|num| num >= 0))
        };
        if !valid_number("newerThan") {
            return Err(400);
        }
        if term.is_empty() && !(legacy && (filtered || values.contains_key("newerThan"))) {
            return Ok(None);
        }
        libraries = library_ids(&params, &fields)?;
        let keys: &[&str] = if legacy {
            &["offset", "count"]
        } else {
            &[
                "songOffset",
                "songCount",
                "artistOffset",
                "artistCount",
                "albumOffset",
                "albumCount",
            ]
        };
        if !keys.iter().copied().all(valid_number) {
            return Err(400);
        }
    } else {
        if raw_term.chars().count() > 256 {
            return Ok(None);
        }
        if let Some(inner) = term
            .strip_prefix('"')
            .and_then(|inner| inner.strip_suffix('"'))
        {
            term = inner.trim();
        }
        if term.is_empty() || term.len() == 1 && term.as_bytes()[0].is_ascii_alphabetic() {
            return Ok(None);
        }
    }
    Ok(Some(Search {
        endpoint,
        mode,
        term: term.to_owned(),
        params,
        form: fields,
        libraries,
        deadline,
    }))
}

#[test]
fn native_aliases_canonicalize_before_fallback() {
    for (key, field, endpoint) in [
        ("title=&q=demo&q=demo", "title", Endpoint::Song),
        ("Q=demo&%71=demo", "title", Endpoint::Song),
        ("%54itle=+&q=&Q=demo", "title", Endpoint::Song),
        ("NaMe=&%71=demo", "name", Endpoint::Artist),
        ("q=demo&%4Eame=demo", "name", Endpoint::Album),
    ] {
        let mut req = Request::get(format!("/?{key}&_start=128&_end=129"))
            .body(Body::empty())
            .unwrap();
        let (_, term) = native_params(&mut req, endpoint, Mode::Ids)
            .unwrap()
            .unwrap();
        assert_eq!(term, "demo");
        assert_eq!(
            req.uri().query().unwrap(),
            format!("{field}=demo&_start=128&_end=129")
        );
    }
    let mut req = Request::get("/?TITLE=other&%71=demo")
        .body(Body::empty())
        .unwrap();
    assert_eq!(native_params(&mut req, Endpoint::Song, Mode::Ids), Err(400));
}

#[test]
fn native_direct_duplicates_keep_first_and_aliases_rewrite() {
    for (path, endpoint, raw, expected) in [
        ("/api/song", Endpoint::Song, "title=A&title=B", "title=A"),
        ("/api/album", Endpoint::Album, "name=A&name=B", "name=A"),
        ("/api/artist", Endpoint::Artist, "name=A&name=B", "name=A"),
        ("/api/song", Endpoint::Song, "title=&q=demo", "title=demo"),
        ("/api/album", Endpoint::Album, "name=&q=demo", "name=demo"),
        ("/api/song", Endpoint::Song, "Q=demo&%71=demo", "title=demo"),
    ] {
        let mut req = Request::get(format!("{path}?{raw}"))
            .body(Body::empty())
            .unwrap();
        let (_, term) = native_params(&mut req, endpoint, Mode::Ids)
            .unwrap()
            .unwrap();
        assert_eq!(term, expected.split_once('=').unwrap().1);
        assert_eq!(req.uri().query(), Some(expected));
    }
}

#[test]
fn native_empty_first_field_preserves_original_fallback() {
    for (uri, endpoint) in [
        ("/api/song?title=&title=B", Endpoint::Song),
        ("/api/album?name=&name=B", Endpoint::Album),
        ("/api/artist?name=&name=B", Endpoint::Artist),
    ] {
        let mut req = Request::get(uri).body(Body::empty()).unwrap();
        assert_eq!(native_params(&mut req, endpoint, Mode::Ids), Ok(None));
        assert_eq!(req.uri(), uri);
    }
}
