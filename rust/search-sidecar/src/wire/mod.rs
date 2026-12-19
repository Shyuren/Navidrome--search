//! Only decode/Message::encode are wire boundaries. Serde DTOs alone
//! intentionally carry no authorization or cross-field guarantees.
use sha2::{Digest, Sha256};
use std::sync::LazyLock;
mod http;
pub use http::*;
mod validate;
trait Validate {
    fn valid(&self) -> bool;
}

macro_rules! messages {
    ($($ty:ident),*)=>{
        #[derive(Debug)]
        pub enum Message { $($ty($ty),)* Metrics(String) }
        impl Message {
            pub fn kind(&self)->&'static str {
                match self {$(Self::$ty(_)=>stringify!($ty),)* Self::Metrics(_)=>"Metrics"}
            }
            pub fn encode(&self)->Result<Vec<u8>,Error>{
                use super::Validate;
                let raw=match self{
                    $(Self::$ty(obj) if obj.valid()=>serde_json::to_vec(obj).map_err(|_|Error::Invalid)?,)*
                    Self::Metrics(text) if super::metrics(text)=>text.as_bytes().to_vec(),
                    _=>return Err(Error::Schema)
                };
                super::Size::for_kind(self.kind()).check(raw.len())?;
                Ok(raw)
            }
        }
        pub fn decode(kind:&str,raw:&[u8])->Result<Message,Error>{
            super::Size::for_kind(kind).check(raw.len())?;
            match kind{
                $(stringify!($ty)=>super::parse(raw).map(Message::$ty),)*
                "Metrics"=>{
                    let text=std::str::from_utf8(raw).map_err(|_|Error::Invalid)?;
                    if !super::metrics(text){return Err(Error::Schema)}
                    Ok(Message::Metrics(text.to_owned()))
                }
                _=>Err(Error::Invalid)
            }
        }
    }
}
mod dto;
pub use dto::*;

fn parse<T: serde::de::DeserializeOwned + serde::Serialize + Validate>(
    raw: &[u8],
) -> Result<T, Error> {
    // Deserialize directly to closed structs first. A Value-first parser loses
    // duplicate keys. Then reject positional arrays and implicit None fields.
    let obj: T = serde_json::from_slice(raw).map_err(|e| {
        if e.is_data() {
            Error::Schema
        } else {
            Error::Invalid
        }
    })?;
    let mut input = serde_json::from_slice::<serde_json::Value>(raw).map_err(|_| Error::Invalid)?;
    omit_defaults(&mut input);
    if !obj.valid() || input != serde_json::to_value(&obj).map_err(|_| Error::Invalid)? {
        return Err(Error::Schema);
    }
    Ok(obj)
}

// Only these extension keys may disappear on serialization. Closed DTOs
// have already rejected unknown keys and duplicates at every depth.
fn omit_defaults(value: &mut serde_json::Value) {
    use serde_json::Value;
    match value {
        Value::Array(items) => items.iter_mut().for_each(omit_defaults),
        Value::Object(fields) => fields.retain(|key, item| {
            let omit = match key.as_str() {
                "works" | "credits" => item.as_array().is_some_and(Vec::is_empty),
                "embedding_ref" | "kb_version" | "embedding_model" => item.is_null(),
                "semantic_mode" => item == "off",
                _ => false,
            };
            omit_defaults(item);
            !omit
        }),
        _ => {}
    }
}

static CREDENTIAL: LazyLock<regex::bytes::Regex> = LazyLock::new(|| {
    regex::bytes::Regex::new(concat!(
        r"(?i-u)",
        r#"(?:^|[^a-z0-9_])(?:bearer\s+\S|enc:[a-f0-9]+|"#,
        r#"(?:password|passwd|(?:client_)?secret|(?:(?:access|refresh)_)?token|salt|"#,
        r#"authorization|cookie|api[_-]?key)['"]?\s*[:=]\s*['"]?[^\s'"&;])|"#,
        r#"(?:^|[^a-z0-9_-])(?:ey[a-z0-9_-]+|ew[a-z0-9_-]+|e30)\.[a-z0-9_-]+\.[a-z0-9_-]+|"#,
        r#"(?:^|[?&;\s])(?:session|auth|user|username)\s*=\s*[^\s&;]|"#,
        r#"(?:[?&;]\s*[upts]\s*=\s*|^\s*[upts]=)[^\s&;]|"#,
        r#"(?:^|[\s{,])['"]?[upts]['"]?\s*[:=]\s*[^\s&;,]+[&;,\s]+['"]?[upts]['"]?\s*[:=]"#,
    ))
    .unwrap()
});

static BASIC: LazyLock<regex::bytes::Regex> = LazyLock::new(|| {
    regex::bytes::Regex::new(r"(?i-u)(?:^|[^a-z0-9_])basic\s+([a-z0-9+/]{4,}|[a-z0-9+/]{3}=)")
        .unwrap()
});
static BASE64_COLON: LazyLock<regex::bytes::Regex> = LazyLock::new(|| {
    regex::bytes::Regex::new(concat!(
        r"^(?:[A-Za-z0-9+/]{4})*",
        r"(?:O[g-v]|[A-Za-z0-9+/][DTjz][o-r]|[A-Za-z0-9+/]{2}[AEIMQUYcgkosw048]6)",
    ))
    .unwrap()
});

static ENCODED_KEY: LazyLock<regex::bytes::Regex> = LazyLock::new(|| {
    regex::bytes::Regex::new(r"(?-u)(?:^|[?&;\s])([a-zA-Z0-9_+-]*%[a-zA-Z0-9_%+-]*)\s*=\s*[^\s&;]")
        .unwrap()
});

fn decoded_key(key: &[u8]) -> Option<String> {
    let mut bytes = key.iter().copied();
    let mut decoded = String::new();
    while let Some(byte) = bytes.next() {
        let value = if byte == b'%' {
            let high = char::from(bytes.next()?).to_digit(16)?;
            let low = char::from(bytes.next()?).to_digit(16)?;
            char::from_u32(high * 16 + low)?
        } else {
            char::from(byte)
        };
        decoded.push(value);
    }
    Some(decoded)
}

fn public(text: &str) -> bool {
    if text.chars().any(char::is_control) || CREDENTIAL.is_match(text.as_bytes()) {
        return false;
    }
    if BASIC
        .captures_iter(text.as_bytes())
        .any(|captures| captures[1].len() % 4 != 1 && BASE64_COLON.is_match(&captures[1]))
    {
        return false;
    }
    if !text.contains('%') || !text.contains('=') {
        return true;
    }
    !ENCODED_KEY.captures_iter(text.as_bytes()).any(|captures| {
        decoded_key(&captures[1]).is_some_and(|key| {
            let key = key.trim_matches(|ch: char| ch.is_ascii_whitespace() || ch == '\x0b');
            key.bytes()
                .all(|byte| byte.is_ascii_alphabetic() || matches!(byte, b'-' | b'_'))
                && CREDENTIAL
                    .find(format!("?{key}=x").as_bytes())
                    .is_some_and(|matched| matched.start() == 0)
        })
    })
}
fn name(text: &str) -> bool {
    text.len() <= 4096 && public(text)
}
fn query(text: &str) -> bool {
    !text.is_empty() && text.len() <= 1024 && text.chars().count() <= 256 && public(text)
}
fn id(text: &str) -> bool {
    !text.is_empty() && text.len() <= 256 && public(text)
}
fn is_hex(text: &str, n: usize) -> bool {
    text.len() == n
        && text
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
fn sorted_scope(ids: &[String]) -> bool {
    ids.iter().all(|s| s != "*") && ids.windows(2).all(|pair| pair[0] < pair[1])
}
pub fn canonical(rows: &[Doc]) -> Result<Vec<u8>, Error> {
    if !rows.iter().all(Validate::valid) {
        return Err(Error::Schema);
    }
    serde_json::to_vec(rows).map_err(|_| Error::Invalid)
}
pub fn batch_hash(rows: &[Doc]) -> Result<[u8; 32], Error> {
    Ok(Sha256::digest(canonical(rows)?).into())
}
pub fn hex(hash: &[u8; 32]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(64);
    for b in hash {
        write!(&mut out, "{b:02x}").unwrap();
    }
    out
}
pub fn digest(parts: &[[u8; 32]]) -> String {
    let mut state = Sha256::new();
    for part in parts {
        state.update(part);
    }
    hex(&state.finalize().into())
}

// Prometheus samples with finite label values. No arbitrary label text.
static SAMPLE: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(
    r"^[a-zA-Z_:][a-zA-Z0-9_:]*(?:\{([^{}]+)\})? (?:NaN|[+-]Inf|[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)$"
).unwrap()
});
fn metrics(text: &str) -> bool {
    text.ends_with('\n')
        && text.split_terminator('\n').all(|line| {
            let Some(parts) = SAMPLE.captures(line) else {
                return false;
            };
            let Some(labels) = parts.get(1) else {
                return true;
            };
            let mut seen = std::collections::HashSet::new();
            labels.as_str().split(',').all(|pair| {
                let Some((key, quoted)) = pair.split_once('=') else {
                    return false;
                };
                let Some(value) = quoted.strip_prefix('"').and_then(|s| s.strip_suffix('"')) else {
                    return false;
                };
                seen.insert(key)
                    && match key {
                        "method" => matches!(
                            value,
                            "acquire"
                                | "search"
                                | "rank"
                                | "check"
                                | "release"
                                | "begin"
                                | "batch"
                                | "delta"
                                | "publish"
                                | "status"
                                | "abort"
                                | "readyz"
                                | "metrics"
                        ),
                        "kind" => matches!(value, "song" | "album" | "artist"),
                        "outcome" => matches!(
                            value,
                            "ok" | "invalid"
                                | "denied"
                                | "stale"
                                | "conflict"
                                | "size"
                                | "schema"
                                | "busy"
                                | "unready"
                                | "corrupt"
                                | "deadline"
                        ),
                        "lane" => matches!(
                            value,
                            "literal" | "combination" | "pinyin" | "typo" | "longtail"
                        ),
                        _ => false,
                    }
            })
        })
}
