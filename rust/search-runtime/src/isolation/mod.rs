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
// SECRET_KW_RE is a subset of the Python PRIVATE credential detector.
// Its whitespace and word boundaries are ASCII, including for UTF-8 input.
fn secret(raw: &str) -> bool {
    let s = raw.to_ascii_lowercase();
    s.match_indices("secret").any(|(i, _)| {
        if i > 0 && (s.as_bytes()[i - 1].is_ascii_alphanumeric() || s.as_bytes()[i - 1] == b'_') {
            return false;
        }
        let quote = |c| matches!(c, '\'' | '"');
        let tail = &s[i + 6..];
        let Some(value) = tail
            .strip_prefix(quote)
            .unwrap_or(tail)
            .trim_ascii_start()
            .strip_prefix(':')
        else {
            return false;
        };
        let value = value.trim_ascii_start();
        value
            .strip_prefix(quote)
            .unwrap_or(value)
            .chars()
            .next()
            .is_some_and(|c| !c.is_ascii_whitespace() && !quote(c) && !matches!(c, '&' | ';'))
    })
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
    pub fn manual(
        &self,
        source: &str,
        k: Kind,
        id: &str,
        library: &str,
        raw: &str,
        missing: bool,
    ) -> Result<bool> {
        let Some(m) = &self.m6 else { return Ok(false) };
        let fail = |code| Error::Isolation(code, kind(k));
        if library != "1" {
            return Err(fail("binding.identity"));
        }
        let map = match k {
            Kind::Song => &m.songs,
            Kind::Artist => &m.artists,
            _ => return Ok(false),
        };
        let key = format!("{source}|1|{}|{id}", kind(k));
        let Some(expected) = map.get(&hash(key.as_bytes())) else {
            return Ok(false);
        };
        if missing {
            return Err(fail("binding.missing"));
        }
        if hash(format!("{key}|{raw}").as_bytes()) != *expected {
            return Err(fail("binding.digest"));
        }
        let valid = match k {
            Kind::Song => {
                raw.len() == 21
                    && !raw.chars().any(char::is_control)
                    && !private(raw)
                    && secret(raw)
            }
            Kind::Artist => {
                raw.len() == 1 && (raw.trim().is_empty() || matches!(raw.as_bytes()[0], 28..=31))
            }
            _ => false,
        };
        if !valid {
            return Err(fail("binding.shape"));
        }
        Ok(true)
    }
    #[cfg(test)]
    pub(crate) fn member(&self, source: &str, row: Record) -> Result<Member> {
        self.detailed(source, row).map_err(|e| {
            if matches!(e, Error::Isolation(..)) {
                Error::Name
            } else {
                e
            }
        })
    }
    pub(crate) fn detailed(&self, source: &str, row: Record) -> Result<Member> {
        self.classify_record(source, row, false)
    }

    /// Apply the same raw-name policy before excluding a native missing row.
    pub fn validate_missing(&self, source: &str, row: Record) -> Result<()> {
        self.classify_record(source, row, true).map(drop)
    }

    fn classify_record(&self, source: &str, row: Record, missing: bool) -> Result<Member> {
        let mut d = row.doc;
        let identity = Identity::of(&d);
        let manual = self.manual(
            source,
            d.key.kind,
            &identity.id,
            &identity.library,
            &d.name,
            missing,
        )?;
        let entity = kind(d.key.kind);
        let a = self.verified_names.iter().find(|a| a.identity == identity);
        let state = if manual {
            State::D
        } else {
            classify(&mut d, a).map_err(|_| {
                Error::Isolation(
                    if d.name.trim().is_empty() {
                        "member.blank"
                    } else if d.name.len() > 4096 {
                        "member.oversize"
                    } else if d.name.contains(['\r', '\n']) {
                        "member.multiline"
                    } else {
                        "member.unsafe"
                    },
                    entity,
                )
            })?
        };
        let source_edges = std::mem::take(&mut d.edges);
        if !state.public() {
            d.name = "hidden".into()
        }
        if identity.library == "*" || identity.instance == "*" || identity.id == "*" {
            return Err(Error::Invalid);
        }
        crate::canonical_base(&d).map_err(|_| Error::Isolation("member.canonical", entity))?;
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
    // Both inventory and merged delta rows are in identity order. Use
    // their prefix (kind, id, library) as the unique edge lookup index.
    fn slot(r: &Member) -> (&str, &str, &str) {
        (&r.identity.kind, &r.identity.id, &r.identity.library)
    }
    if rows.windows(2).any(|pair| slot(&pair[0]) >= slot(&pair[1])) {
        return Err(Error::Invalid);
    }
    if let Some(m) = &policy.m6 {
        let hidden: BTreeSet<_> = rows
            .iter()
            .filter(|r| !r.manual && !r.state.public())
            .map(|r| r.identity.clone())
            .collect();
        if rows.iter().filter(|r| r.manual).count() != 3 {
            return Err(Error::Isolation("project.manual_count", "inventory"));
        }
        if rows.iter().any(|r| r.state == State::P) {
            return Err(Error::Isolation("project.private", "song"));
        }
        if hidden.len() > 5
            || (!m.native_d_keys.is_empty() && hidden != m.native_d_keys)
            || (incremental && hidden.len() != 5)
        {
            return Err(Error::Isolation("project.native_set", "inventory"));
        }
    }
    // docs.preflight_edges: the same 50 bps limit applies to every
    // (source kind, library), hence also to their weighted global sum.
    #[derive(Default)]
    struct Budget {
        total: usize,
        missing: usize,
        first_target: Option<Kind>,
    }
    let mut groups: BTreeMap<_, Budget> = BTreeMap::new();
    for i in 0..rows.len() {
        let r = &rows[i];
        let Some(doc) = &r.public else { continue };
        let budget = groups
            .entry((kind(doc.key.kind), r.identity.library.clone()))
            .or_default();
        let mut edges = vec![];
        for e in &r.source_edges {
            let key = (
                kind(e.to.kind),
                e.to.id.as_str(),
                r.identity.library.as_str(),
            );
            match rows.binary_search_by(|m| slot(m).cmp(&key)) {
                Ok(index) => {
                    let target = &rows[index];
                    // M6 already knows the native D set from the proof pass.
                    // Its gate prunes hidden links before preflight counts them.
                    if policy.m6.is_some() && !target.state.public() {
                        continue;
                    }
                    if target.state.public() {
                        edges.push(e.clone());
                    }
                }
                Err(_) => {
                    let start = rows.partition_point(|m| {
                        (m.identity.kind.as_str(), m.identity.id.as_str()) < (key.0, key.1)
                    });
                    // A foreign membership blocks the edge even when quarantined.
                    if rows
                        .get(start)
                        .is_some_and(|m| m.identity.kind == key.0 && m.identity.id == key.1)
                    {
                        return Err(Error::CrossLibrary);
                    }
                    budget.missing += 1;
                    budget.first_target.get_or_insert(e.to.kind);
                }
            }
            budget.total += 1;
        }
        if let Some(d) = &mut rows[i].public {
            d.edges = edges;
            if d.edges.len() > 512 {
                return Err(Error::Limit("edges"));
            }
            crate::canonical_base(d).map_err(|_| Error::Invalid)?;
        }
    }
    for ((source, _), budget) in groups {
        if budget.missing > budget.total / 200 {
            return Err(match (source, budget.first_target) {
                ("song", Some(Kind::Artist)) => Error::MissingSongArtist,
                ("album", Some(Kind::Artist)) => Error::MissingAlbumArtist,
                _ => Error::Closure,
            });
        }
    }
    Ok(())
}
