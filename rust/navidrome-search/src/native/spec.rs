use super::json::{encode_object, Object, Value};
use search_runtime::{knowledge::aliases::strip_query_quotes, Filter, Kind, SearchPlan};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fmt::Write,
};

type Params = Vec<(String, String)>;
#[derive(Clone)]
pub struct NativeSpec {
    pub kind: Kind,
    pub term: String,
    pub start: usize,
    pub end: usize,
    pub sort: Option<String>,
    pub restrict_ids: BTreeSet<String>,
    pub library: Option<i32>,
    pub params: Params,
    pub fallback_filters: Option<String>,
}
pub fn valid_id(raw: &str) -> bool {
    !raw.trim().is_empty() && !raw.chars().any(|ch| ch.is_ascii_control())
}
fn component(raw: &str) -> String {
    let mut out = String::new();
    for byte in raw.bytes() {
        match byte {
            b' ' => out.push('+'),
            b'-' | b'_' | b'.' | b'~' | b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z' => {
                out.push(byte.into())
            }
            _ => write!(out, "%{byte:02X}").unwrap(),
        }
    }
    out
}
pub(crate) fn query(params: &Params) -> String {
    params
        .iter()
        .map(|(key, value)| format!("{}={}", component(key), component(value)))
        .collect::<Vec<_>>()
        .join("&")
}
fn decode(raw: &str) -> Option<String> {
    let mut out = Vec::new();
    let mut bytes = raw.bytes();
    while let Some(byte) = bytes.next() {
        out.push(match byte {
            b'+' => b' ',
            b'%' => {
                let high = char::from(bytes.next()?).to_digit(16)?;
                let low = char::from(bytes.next()?).to_digit(16)?;
                (high * 16 + low) as u8
            }
            other => other,
        })
    }
    String::from_utf8(out).ok()
}
fn envelope(raw: &str) -> Option<Object> {
    for (index, _) in raw.match_indices('%') {
        let tail = &raw.as_bytes()[index + 1..];
        if tail.first().is_some_and(u8::is_ascii_alphanumeric)
            && !tail
                .get(..2)
                .is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit))
        {
            return None;
        }
    }
    match Value::parse(raw).or_else(|| Value::parse(&decode(raw)?))? {
        Value::Object(fields) => Some(fields),
        _ => None,
    }
}
fn encode(fields: &Object) -> String {
    let mut out = String::new();
    encode_object(fields, &mut out);
    out.replace('+', r"\u002b").replace('%', r"\u0025")
}
fn library_id(raw: &str) -> Option<i32> {
    raw.bytes()
        .all(|byte| byte.is_ascii_digit())
        .then_some(())?;
    raw.parse().ok().filter(|value| *value > 0)
}
fn ids(values: &[String]) -> Option<BTreeSet<String>> {
    values
        .iter()
        .filter(|value| !value.trim().is_empty())
        .map(|value| valid_id(value).then(|| value.clone()))
        .collect()
}
impl NativeSpec {
    pub fn parse(path: &str, method: &str, input: &Params) -> Option<Self> {
        if method != "GET" {
            return None;
        }
        let kind = match path.strip_suffix('/').unwrap_or(path) {
            "/api/song" => Kind::Song,
            "/api/artist" => Kind::Artist,
            "/api/album" => Kind::Album,
            _ => return None,
        };
        let field = if kind == Kind::Song { "title" } else { "name" };
        let texts = [field, "q", "query"];
        let filters = [
            "id",
            "album_id",
            "artist_id",
            "library_id",
            "year",
            "genre_id",
            "starred",
        ];
        let mut first = HashMap::new();
        let mut envelopes = HashMap::new();
        let mut direct = Vec::new();
        let mut nested = Vec::new();
        let mut libraries = Vec::new();
        for (name, raw) in input {
            let key = name.as_str();
            if first.contains_key(key) && !texts.contains(&key) && !filters.contains(&key) {
                return None;
            }
            first.entry(key).or_insert(raw.as_str());
            match key {
                "_start" | "_end" | "_sort" | "_order" => (),
                "id" => direct.push(raw.clone()),
                "library_id" => libraries.push(library_id(raw)?),
                "_filters" | "filter" | "_filter" => {
                    let fields = envelope(raw)?;
                    for (name, value) in &fields {
                        match name.as_str() {
                            "id" => {
                                if key != "_filters" {
                                    return None;
                                }
                                match value {
                                    Value::Array(items) => {
                                        for item in items {
                                            nested.push(item.text()?.to_owned())
                                        }
                                    }
                                    _ => nested.push(value.text()?.to_owned()),
                                }
                            }
                            "library_id" => libraries.push(library_id(value.scalar()?)?),
                            other if texts.contains(&other) || filters.contains(&other) => (),
                            _ => return None,
                        }
                    }
                    envelopes.insert(key, fields);
                }
                other if texts.contains(&other) || filters.contains(&other) => (),
                _ => return None,
            }
        }
        if libraries.len() > 1 {
            return None;
        }
        let nested = ids(&nested)?;
        let restrict_ids = if direct.is_empty() {
            nested
        } else {
            ids(&direct)?
        };
        let mut keys = texts.into_iter().filter(|key| {
            first.contains_key(key) || envelopes.values().any(|fields| fields.contains_key(*key))
        });
        let key = keys.next()?;
        if keys.next().is_some() {
            return None;
        }
        let raw = if let Some(value) = first.get(key) {
            *value
        } else {
            let mut values = envelopes.values().filter_map(|fields| fields.get(key));
            let value = values.next()?.text()?;
            if values.next().is_some() {
                return None;
            }
            value
        };
        let term = strip_query_quotes(raw).to_owned();
        if term.is_empty() || term.chars().count() > 256 {
            return None;
        }
        let page = |name, default| {
            first
                .get(name)
                .copied()
                .unwrap_or(default)
                .trim()
                .parse::<usize>()
                .ok()
        };
        let start = page("_start", "0")?;
        let end = page("_end", "20")?;
        let sort = first.get("_sort").copied();
        if end < start
            || sort.is_some_and(|value| ![field, "id", "relevance"].contains(&value))
            || first
                .get("_order")
                .is_some_and(|value| sort.is_none() || !matches!(*value, "ASC" | "DESC"))
        {
            return None;
        }
        let mut params = vec![];
        let mut fallback_filters = None;
        let mut mirror = None;
        let single = envelopes.len() == 1 && !envelopes.contains_key("_filters");
        for (name, raw) in input {
            if matches!(name.as_str(), "id" | "_start" | "_end")
                || name == key
                || sort == Some("relevance") && matches!(name.as_str(), "_sort" | "_order")
            {
                continue;
            }
            let value = if let Some(mut fields) = envelopes.remove(name.as_str()) {
                let eligible =
                    single && !fields.keys().any(|name| first.contains_key(name.as_str()));
                if eligible {
                    fallback_filters = Some(encode(&fields))
                }
                fields.remove(key);
                fields.remove("id");
                let encoded = encode(&fields);
                if eligible && !fields.is_empty() {
                    mirror = Some(encoded.clone())
                }
                encoded
            } else {
                raw.clone()
            };
            params.push((name.clone(), value));
        }
        if let Some(value) = mirror {
            params.push(("_filters".into(), value))
        }
        Some(Self {
            kind,
            term,
            start,
            end,
            sort: sort.map(str::to_owned),
            restrict_ids,
            library: libraries.pop(),
            params,
            fallback_filters,
        })
    }
    /// Normalize only a single text source at the Navidrome boundary.
    /// Other upstreams using NativeHook may support q directly.
    pub(crate) fn normalize_text(kind: Kind, input: &mut Params) -> Option<String> {
        let field = if kind == Kind::Song { "title" } else { "name" };
        let mut source = None;
        for (i, (key, value)) in input.iter().enumerate() {
            if matches!(key.as_str(), "q" | "query") {
                if source.replace((i, None)).is_some() {
                    return None;
                }
            } else if matches!(key.as_str(), "filter" | "_filter" | "_filters") {
                let mut fields = envelope(value)?;
                if let Some(text) = fields.remove("q").or_else(|| fields.remove("query")) {
                    fields.insert(field.into(), text);
                    if source.replace((i, Some(encode(&fields)))).is_some() {
                        return None;
                    }
                }
            }
        }
        let (index, nested) = source?;
        if let Some(value) = nested {
            input[index].1 = value
        } else {
            input[index].0 = field.into()
        }
        Some(query(input))
    }
    pub(super) fn fallback(&self, input: &Params) -> Option<String> {
        let relevance = self.sort.as_deref() == Some("relevance");
        if !relevance && self.fallback_filters.is_none() {
            return None;
        }
        let mut params = input.clone();
        if relevance {
            params.retain(|(key, _)| !matches!(key.as_str(), "_sort" | "_order"))
        }
        if let Some(value) = &self.fallback_filters {
            params.push(("_filters".into(), value.clone()))
        }
        Some(query(&params))
    }
    pub(super) fn libraries(&self, configured: &[i32]) -> Option<Vec<String>> {
        let ids = match self.library {
            Some(id) if configured.is_empty() || configured.contains(&id) => vec![id],
            None if !configured.is_empty() => configured.to_vec(),
            _ => return None,
        };
        ids.into_iter()
            .map(|id| (id > 0).then(|| id.to_string()))
            .collect()
    }
    pub(super) fn plan(&self, libraries: &[String], term: String) -> SearchPlan {
        SearchPlan {
            libraries: libraries.to_vec(),
            kinds: vec![self.kind],
            q: term,
            filters: Filter {
                ids: self.restrict_ids.iter().cloned().collect(),
                year_min: None,
                year_max: None,
                genres: vec![],
            },
            limit: super::RECALL_LIMIT,
            offset: 0,
            semantic_mode: Default::default(),
            diversity: Default::default(),
        }
    }
    pub(super) fn batches<'a>(
        &self,
        base: usize,
        candidates: impl Iterator<Item = &'a str>,
    ) -> Option<Vec<Batch>> {
        let path = match self.kind {
            Kind::Song => "/api/song",
            Kind::Album => "/api/album",
            Kind::Artist => "/api/artist",
        };
        let mut prefix = format!("{path}?{}", query(&self.params));
        if !self.params.is_empty() {
            prefix.push('&')
        }
        let mut batches = Vec::new();
        let mut seen = HashSet::new();
        let mut batch = Batch::default();
        let mut ids = prefix.clone();
        for id in candidates {
            if !valid_id(id) {
                return None;
            }
            if !seen.insert(id) || !self.restrict_ids.is_empty() && !self.restrict_ids.contains(id)
            {
                continue;
            }
            let param = format!("id={}&", component(id));
            let mut tail = format!("_start=0&_end={}", batch.selected.len() + 1);
            if batch.selected.len() == 64 || base + ids.len() + param.len() + tail.len() > 4096 {
                if batch.selected.is_empty() {
                    return None;
                }
                batches.push(batch);
                batch = Batch::default();
                ids.clone_from(&prefix);
                tail = "_start=0&_end=1".into();
                if base + ids.len() + param.len() + tail.len() > 4096 {
                    return None;
                }
            }
            ids.push_str(&param);
            batch.uri = format!("{ids}{tail}");
            batch.selected.insert(id.to_owned());
        }
        if batch.selected.is_empty() {
            return None;
        }
        batches.push(batch);
        Some(batches)
    }
}
#[derive(Default)]
pub(super) struct Batch {
    pub uri: String,
    pub selected: HashSet<String>,
}
