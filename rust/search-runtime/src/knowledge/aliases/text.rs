use search_sidecar::wire::{self, Doc, Key, Kind, Version};
use std::{collections::HashMap, sync::LazyLock};

pub fn safe(s: &str) -> bool {
    if s.len() > 4096 || s.trim().is_empty() {
        return false;
    }
    // The wire name validator implements the same credential and control checks.
    let doc = Doc {
        key: Key {
            kind: Kind::Song,
            id: "1".into(),
        },
        library: "1".into(),
        instance: "1".into(),
        name: s.into(),
        aliases: vec![],
        genres: vec![],
        year: None,
        duration_ms: None,
        version: Version::Unknown,
        mbid: None,
        isrc: None,
        edges: vec![],
        works: vec![],
        credits: vec![],
        embedding_ref: None,
    };
    wire::canonical(&[doc]).is_ok()
}
pub(super) fn trim(s: &str) -> &str {
    s.trim_matches(|c: char| c.is_whitespace() || ('\x1c'..='\x1f').contains(&c))
}
pub fn strip_query_quotes(s: &str) -> &str {
    let s = trim(s);
    s.strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .map(trim)
        .unwrap_or(s)
}

type Map = HashMap<&'static str, &'static str>;
static TABLES: LazyLock<[Map; 5]> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../../../search-sidecar/src/analysis/tables.json"
    ))
    .unwrap()
});
static MAX: LazyLock<[usize; 5]> = LazyLock::new(|| {
    TABLES
        .each_ref()
        .map(|m| m.keys().map(|s| s.len()).max().unwrap())
});
fn convert(mut s: &str, n: usize) -> String {
    let mut out = String::new();
    while !s.is_empty() {
        if let Some((len, v)) = (1..=s.len().min(MAX[n]))
            .rev()
            .find_map(|len| Some((len, TABLES[n].get(s.get(..len)?)?)))
        {
            out.push_str(v);
            s = &s[len..]
        } else {
            let c = s.chars().next().unwrap();
            out.push(c);
            s = &s[c.len_utf8()..]
        }
    }
    out
}

pub use search_sidecar::analysis::normalized as normalize;
pub fn key(s: &str) -> String {
    normalize(s).replace(' ', "")
}
pub fn foreign_key(s: &str) -> String {
    convert(&key(s), 2)
}
pub(super) fn variants(s: &str) -> Vec<String> {
    let orig = normalize(s);
    let simple = convert(&convert(&orig, 1), 2);
    let mut py = String::new();
    let mut initials = String::new();
    let mut latin = false;
    let mut rest = simple.as_str();
    while !rest.is_empty() {
        if let Some((len, v)) = (1..=rest.len().min(MAX[4]))
            .rev()
            .find_map(|len| Some((len, TABLES[4].get(rest.get(..len)?)?)))
        {
            for syllable in v.split_whitespace() {
                py.push_str(syllable);
                initials.extend(syllable.chars().take(1))
            }
            latin = false;
            rest = &rest[len..];
        } else {
            let c = rest.chars().next().unwrap();
            py.push(c);
            if !latin || !c.is_ascii_alphabetic() {
                initials.push(c)
            }
            latin = c.is_ascii_alphabetic();
            rest = &rest[c.len_utf8()..];
        }
    }
    let mut out = vec![];
    for v in [
        convert(&orig, 2),
        convert(&orig, 3),
        orig,
        simple,
        py,
        initials,
    ] {
        let v = normalize(&v);
        for form in [v.replace(' ', ""), v] {
            if !form.is_empty() && !out.contains(&form) {
                out.push(form)
            }
        }
    }
    out
}

// Offline Python Unicode tables preserve case and internal whitespace for short_names.
#[derive(serde::Deserialize)]
struct Unicode(
    HashMap<char, String>,
    HashMap<char, u8>,
    HashMap<String, char>,
    String,
);
static U: LazyLock<Unicode> =
    LazyLock::new(|| serde_json::from_str(include_str!("unicode.json")).unwrap());
pub(super) fn decimal(c: char) -> bool {
    U.3.contains(c)
}
fn compose(a: char, b: char) -> Option<char> {
    let (x, y) = (a as u32, b as u32);
    match (x, y) {
        (0x1100..=0x1112, 0x1161..=0x1175) => {
            char::from_u32(0xac00 + ((x - 0x1100) * 21 + y - 0x1161) * 28)
        }
        (0xac00..=0xd7a3, 0x11a8..=0x11c2) if (x - 0xac00) % 28 == 0 => {
            char::from_u32(x + y - 0x11a7)
        }
        _ => U.2.get(&format!("{a}{b}")).copied(),
    }
}
pub(super) fn nfkc(s: &str) -> String {
    let class = |c: &char| U.1.get(c).copied().unwrap_or(0);
    let mut parts = Vec::new();
    for c in s.chars() {
        if let Some(d) = U.0.get(&c) {
            parts.extend(d.chars())
        } else {
            parts.push(c)
        }
    }
    let mut start = 0;
    for i in 0..=parts.len() {
        if i == parts.len() || class(&parts[i]) == 0 {
            parts[start..i].sort_by_key(class);
            start = i + 1
        }
    }
    let mut out = Vec::new();
    let mut starter = None::<usize>;
    let mut last = 0;
    for c in parts {
        let k = class(&c);
        if let Some(i) = starter {
            if last == 0 || last < k {
                if let Some(v) = compose(out[i], c) {
                    out[i] = v;
                    continue;
                }
            }
        }
        if k == 0 {
            starter = Some(out.len())
        }
        out.push(c);
        last = k;
    }
    out.into_iter().collect()
}
