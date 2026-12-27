//! Raw names and nested display copies never enter the outbox.
use crate::sync::{hash, Error, Result};
use search_sidecar::wire::{Doc, Edge, Key, Kind, Version};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn kind(k: Kind) -> &'static str {
    match k {
        Kind::Song => "song",
        Kind::Album => "album",
        Kind::Artist => "artist",
    }
}
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct Identity {
    pub kind: String,
    pub id: String,
    pub library: String,
    pub instance: String,
}
impl Identity {
    pub fn of(d: &Doc) -> Self {
        Self {
            kind: kind(d.key.kind).into(),
            id: d.key.id.clone(),
            library: d.library.clone(),
            instance: d.instance.clone(),
        }
    }
    pub(crate) fn key(&self) -> String {
        format!("{}:{}", self.kind, self.id)
    }
    pub(crate) fn slot(&self) -> (String, String) {
        (self.library.clone(), self.key())
    }
    pub(crate) fn target(&self, k: &Key) -> (String, String) {
        (self.library.clone(), format!("{}:{}", kind(k.kind), k.id))
    }
}
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum State {
    V,
    C,
    S,
    P,
    D,
}
impl State {
    pub fn public(self) -> bool {
        matches!(self, Self::V | Self::C | Self::S)
    }
}
#[derive(Clone, Serialize)]
pub struct Approval {
    pub source_key: String,
    pub identity: Identity,
    pub shape: String,
    pub display: String,
    pub aliases: Vec<String>,
}
#[derive(Clone, Serialize)]
pub struct M6 {
    pub decision: String,
    pub songs: BTreeMap<String, String>,
    pub artists: BTreeMap<String, String>,
    pub native_d_keys: BTreeSet<Identity>,
}
#[derive(Clone, Default, Serialize)]
pub struct Policy {
    pub version: String,
    pub verified_names: Vec<Approval>,
    pub m6: Option<M6>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Member {
    pub identity: Identity,
    pub state: State,
    pub manual: bool,
    pub source_edges: Vec<Edge>,
    pub public: Option<Doc>,
    pub updated_at: i64,
}
/// UTC Unix nanoseconds. Copies are evidence only, never public aliases.
#[derive(Clone, Eq, PartialEq)]
pub struct Record {
    pub doc: Doc,
    pub updated_at: i64,
    pub copies: Vec<String>,
}

fn safe(s: &str) -> bool {
    if s.trim().is_empty() || s.len() > 4096 {
        return false;
    }
    // Reuse v1 credential detection, including encoded keys.
    let d = Doc {
        key: Key {
            kind: Kind::Song,
            id: "x".into(),
        },
        library: "1".into(),
        instance: "x".into(),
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
    crate::canonical_base(&d).is_ok()
}
fn private(s: &str) -> bool {
    let Some((left, value)) = s.split_once(':') else {
        return false;
    };
    let Some((title, label)) = left.rsplit_once(' ') else {
        return false;
    };
    !title.is_empty()
        && !title.contains('=')
        && (label.eq_ignore_ascii_case("token") || label.eq_ignore_ascii_case("password"))
        && !value.is_empty()
        && !value
            .chars()
            .any(|c| c.is_whitespace() || ":=;&".contains(c))
}
fn classify(d: &mut Doc, a: Option<&Approval>) -> Result<State> {
    let raw = d.name.as_str();
    if raw.trim().is_empty() || raw.len() > 4096 {
        return Err(Error::Name);
    }
    let shape = a.map(|v| v.shape.as_str());
    d.aliases.clear();
    if safe(raw) {
        return Ok(State::V);
    }
    if raw.contains(['\n', '\r']) {
        let lines: Vec<_> = raw.split(['\n', '\r']).filter(|v| !v.is_empty()).collect();
        let name = lines.join(" ");
        if lines.iter().all(|s| safe(s)) && safe(&name) {
            d.name = name;
            return Ok(State::V);
        }
        return Err(Error::Name);
    }
    if d.key.kind == Kind::Song && !raw.chars().any(char::is_control) && private(raw) {
        if let Some(a) = a.filter(|a| {
            a.shape == "private" && safe(&a.display) && a.aliases.iter().all(|s| safe(s))
        }) {
            d.name = a.display.clone();
            d.aliases = a.aliases.clone();
            d.genres.clear();
            d.version = Version::Unknown;
            return Ok(State::S);
        }
        return Ok(State::P);
    }
    if let Some(rest) = raw.strip_prefix('\u{92}') {
        if d.key.kind == Kind::Song && safe(rest) && !rest.starts_with(char::is_whitespace) {
            if shape != Some("lead92") {
                return Ok(State::D);
            }
            d.name = rest.into();
            return Ok(State::C);
        }
    }
    for (tag, marker, k) in [
        ("inner10x3", "\x10\x10\x10", Kind::Song),
        ("inner8d-space", "\u{8d} ", Kind::Song),
        ("inner92", "\u{92}", Kind::Song),
        ("space-90", " \u{90}", Kind::Album),
    ] {
        if let Some((l, r)) = raw.split_once(marker) {
            let name = format!("{l} {r}");
            let alias = format!("{l}{r}");
            if k == d.key.kind
                && !l.ends_with(char::is_whitespace)
                && !r.starts_with(char::is_whitespace)
                && [l, r, &name, &alias].into_iter().all(safe)
            {
                if shape != Some(tag) {
                    return Ok(State::D);
                }
                d.name = name;
                d.aliases.push(alias);
                return Ok(State::C);
            }
        }
    }
    Err(Error::Name)
}
impl Policy {
    pub(crate) fn validate(&self, source: &str, libraries: &BTreeSet<String>) -> Result<()> {
        let mut seen = BTreeSet::new();
        if self.version.is_empty()
            || self.verified_names.iter().any(|a| {
                a.source_key != source
                    || !libraries.contains(&a.identity.library)
                    || !seen.insert(&a.identity)
            })
        {
            return Err(Error::Name);
        }
        if let Some(m) = &self.m6 {
            if m.decision != "A_modified_offline_only"
                || libraries != &BTreeSet::from(["1".into()])
                || m.songs.len() != 2
                || m.artists.len() != 1
                || m.native_d_keys.len() > 5
            {
                return Err(Error::Name);
            }
        }
        Ok(())
    }
    pub(crate) fn member(&self, source: &str, row: Record) -> Result<Member> {
        let mut d = row.doc;
        let identity = Identity::of(&d);
        let mut manual = false;
        if let Some(m) = &self.m6 {
            let key = format!("{source}|1|{}|{}", identity.kind, identity.id);
            let expected = match d.key.kind {
                Kind::Song => m.songs.get(&hash(key.as_bytes())),
                Kind::Artist => m.artists.get(&hash(key.as_bytes())),
                _ => None,
            };
            if let Some(expected) = expected {
                let raw = &d.name;
                let valid = match d.key.kind {
                    Kind::Song => {
                        raw.len() == 21
                            && !safe(raw)
                            && !private(raw)
                            && !raw.chars().any(char::is_control)
                            && raw.to_ascii_lowercase().split_once("secret").is_some_and(
                                |(_, tail)| {
                                    tail.trim_start_matches(['\'', '"'])
                                        .trim_start()
                                        .starts_with(':')
                                },
                            )
                    }
                    Kind::Artist => raw.len() == 1 && raw.trim().is_empty(),
                    _ => false,
                };
                if !valid || hash(format!("{key}|{raw}").as_bytes()) != *expected {
                    return Err(Error::Name);
                }
                manual = true;
            }
        }
        let a = self.verified_names.iter().find(|a| a.identity == identity);
        let state = if manual {
            State::D
        } else {
            classify(&mut d, a)?
        };
        let source_edges = std::mem::take(&mut d.edges);
        if !state.public() {
            d.name = "hidden".into()
        }
        if identity.library == "*" || identity.instance == "*" || identity.id == "*" {
            return Err(Error::Invalid);
        }
        crate::canonical_base(&d).map_err(|_| Error::Name)?;
        Ok(Member {
            identity,
            state,
            manual,
            source_edges,
            public: state.public().then_some(d),
            updated_at: row.updated_at,
        })
    }
}
/// Resolve each edge to a unique same-library instance before publication.
pub(crate) fn project(rows: &mut [Member], policy: &Policy, incremental: bool) -> Result<()> {
    let states: BTreeMap<_, _> = rows.iter().map(|r| (r.identity.slot(), r.state)).collect();
    if states.len() != rows.len() {
        return Err(Error::Invalid);
    }
    if let Some(m) = &policy.m6 {
        let hidden: BTreeSet<_> = rows
            .iter()
            .filter(|r| !r.manual && !r.state.public())
            .map(|r| r.identity.clone())
            .collect();
        if rows.iter().filter(|r| r.manual).count() != 3
            || hidden != m.native_d_keys
            || (incremental && hidden.len() != 5)
            || rows.iter().any(|r| r.state == State::P)
        {
            return Err(Error::Name);
        }
    }
    for r in rows {
        let mut edges = vec![];
        for e in &r.source_edges {
            let target = states
                .get(&r.identity.target(&e.to))
                .ok_or(Error::Closure)?;
            if target.public() && r.state.public() {
                edges.push(e.clone())
            }
        }
        if let Some(d) = &mut r.public {
            d.edges = edges;
            if d.edges.len() > 512 {
                return Err(Error::Limit("edges"));
            }
            crate::canonical_base(d).map_err(|_| Error::Invalid)?;
        }
    }
    Ok(())
}
