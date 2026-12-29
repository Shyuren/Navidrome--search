use super::{
    json::{Object, Value},
    spec::valid_id,
    NativeSpec,
};
use super::{transport::RowSecrets, Event};
use search_runtime::{
    knowledge::aliases::safe, Accepted, EntityRef, Hit, Kind, RankedSet, ReadStamp,
};
use std::collections::{HashMap, HashSet};

#[derive(PartialEq, Eq)]
pub struct Approval {
    pub stamp: ReadStamp,
    pub key: EntityRef,
    pub library: String,
    pub instance: String,
    pub shape: String,
    pub display: String,
    pub aliases: Vec<String>,
}
fn approval<'a>(
    records: &'a [Approval],
    stamp: &ReadStamp,
    library: &str,
    key: &EntityRef,
) -> Option<&'a Approval> {
    let mut matching = records.iter().filter(|record| {
        &record.stamp == stamp
            && record.library == library
            && record.key == *key
            && record.instance == key.id
    });
    let record = matching.next()?;
    matching.next().is_none().then_some(record)
}
fn clean(raw: &str) -> bool {
    !raw.chars().any(char::is_control) && (raw.trim().is_empty() || safe(raw))
}
// Scan metadata under the response byte cap, without the indexed name length limit.
// Overlap UTF-8 windows so credential markers crossing a boundary are checked too.
pub(crate) fn metadata(mut raw: &str) -> bool {
    while raw.len() > 4096 {
        let mut end = 4096;
        while !raw.is_char_boundary(end) {
            end -= 1
        }
        if !clean(&raw[..end]) {
            return false;
        }
        let mut start = end - 512;
        while !raw.is_char_boundary(start) {
            start -= 1
        }
        raw = &raw[start..];
    }
    clean(raw)
}
pub fn public_key(key: &str) -> bool {
    if !metadata(key) {
        return false;
    }
    let normalized = key.trim().to_ascii_lowercase().replace(['_', '-', ' '], "");
    let sensitive = [
        "password",
        "passwd",
        "secret",
        "token",
        "cookie",
        "authorization",
        "salt",
        "apikey",
        "sessionid",
        "session",
        "auth",
        "credential",
        "credentials",
        "accesskey",
        "secretkey",
        "privatekey",
    ];
    !sensitive.iter().any(|suffix| normalized.ends_with(suffix))
        && !matches!(normalized.as_str(), "p" | "t" | "s")
}
fn matches_secret(text: &str, secret: &str) -> bool {
    if secret.is_empty() || text.len() < secret.len() {
        return false;
    }
    if secret.len() >= 6 {
        return text.contains(secret);
    }
    // Check the boundaries of the entire token, including internal punctuation.
    text.char_indices().any(|(i, _)| {
        text[i..].strip_prefix(secret).is_some_and(|rest| {
            !text[..i].ends_with(char::is_alphanumeric) && !rest.starts_with(char::is_alphanumeric)
        })
    })
}

pub(crate) fn echo(text: &str, secrets: &[String]) -> bool {
    secrets.iter().any(|secret| matches_secret(text, secret))
}

// Both decoders retain the validated JSON lexeme. Move the decimal point
// directly, bounding added padding even for underflowing exponents.
fn decimal(raw: &str) -> Option<String> {
    let unsigned = raw.strip_prefix('-').unwrap_or(raw);
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<isize>().ok()?),
        None => (unsigned, 0),
    };
    let point = mantissa.find('.').unwrap_or(mantissa.len()) as isize;
    let digits = mantissa.replace('.', "");
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return Some("0".into());
    }
    let point = (point - (digits.len() - significant.len()) as isize).checked_add(exponent)?;
    let mut out = String::from(if raw.starts_with('-') { "-" } else { "" });
    if point <= 0 {
        let zeros = point.unsigned_abs();
        if zeros > 4096 {
            return None;
        }
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', zeros));
        out.push_str(significant);
    } else if point as usize >= significant.len() {
        let zeros = point as usize - significant.len();
        if zeros > 4096 {
            return None;
        }
        out.push_str(significant);
        out.extend(std::iter::repeat_n('0', zeros));
    } else {
        let (left, right) = significant.split_at(point as usize);
        out.push_str(left);
        out.push('.');
        out.push_str(right);
    }
    Some(out)
}

pub(crate) fn number_echo(raw: &str, secrets: &[String]) -> bool {
    if secrets.is_empty() {
        return false;
    }
    if echo(raw, secrets) {
        return true;
    }
    if !raw.contains(['.', 'e', 'E']) {
        return false;
    }
    let Some(expanded) = decimal(raw) else {
        return true;
    };
    echo(&expanded, secrets)
        || expanded.contains('.')
            && echo(
                expanded.trim_end_matches('0').trim_end_matches('.'),
                secrets,
            )
}

impl RowSecrets {
    fn field_echo(&self, key: &str, value: &Value) -> bool {
        // A one-digit cookie flag can coincide with a catalog library ID.
        // Limit this exception to numeric scope fields of hydrated rows.
        let secrets =
            if LIBRARY_FIELDS.contains(&key) && matches!(value, Value::Number(n) if n.len() == 1) {
                &self.values[..self.auth_len]
            } else {
                &self.values
            };
        echo(key, &self.values) || echoes(value, secrets)
    }
}

fn row_echoes(row: &Object, secrets: &[String]) -> bool {
    row.iter()
        .any(|(k, v)| echo(k, secrets) || echoes(v, secrets))
}

pub fn echoes(value: &Value, secrets: &[String]) -> bool {
    match value {
        Value::Text(t) => echo(t, secrets),
        Value::Number(n) => number_echo(n, secrets),
        Value::Object(m) => row_echoes(m, secrets),
        Value::Array(a) => a.iter().any(|v| echoes(v, secrets)),
        _ => false,
    }
}
#[derive(Clone, Copy)]
pub(crate) enum PublicScope {
    Envelope,
    SearchResult,
    Songs,
    Song,
    Extension,
    Other,
}
impl PublicScope {
    pub fn row(kind: Kind) -> Self {
        if kind == Kind::Song {
            Self::Song
        } else {
            Self::Other
        }
    }
    pub fn field(self, key: &str) -> Self {
        match (self, key) {
            (Self::Envelope, "searchResult2" | "searchResult3") => Self::SearchResult,
            (Self::SearchResult, "song") => Self::Songs,
            (Self::Song, "extension") => Self::Extension,
            _ => Self::Other,
        }
    }
    pub fn item(self) -> Self {
        if matches!(self, Self::Songs) {
            Self::Song
        } else {
            Self::Other
        }
    }
    pub fn allows(self, key: &str, text: Option<&str>) -> bool {
        public_key(key)
            || (matches!(self, Self::Extension)
                && key == "colorToken"
                && matches!(
                    text,
                    Some(
                        "black"
                            | "silver"
                            | "gray"
                            | "white"
                            | "maroon"
                            | "red"
                            | "purple"
                            | "fuchsia"
                            | "green"
                            | "lime"
                            | "olive"
                            | "yellow"
                            | "navy"
                            | "blue"
                            | "teal"
                            | "aqua"
                    )
                ))
    }
    pub fn public(self, value: &Value) -> bool {
        self.validate(value, true)
    }

    fn validate(self, value: &Value, check_text: bool) -> bool {
        if matches!(self, Self::Songs) {
            let Value::Array(items) = value else {
                return false;
            };
            return items
                .iter()
                .all(|v| v.object().is_some() && self.item().validate(v, check_text));
        }
        match value {
            Value::Text(raw) => !check_text || metadata(raw),
            Value::Array(items) => items.iter().all(|v| self.item().validate(v, check_text)),
            Value::Object(fields) => fields.iter().all(|(key, value)| {
                self.allows(key, value.text()) && self.field(key).validate(value, check_text)
            }),
            _ => true,
        }
    }

    pub(super) fn safe_reread(self, row: &Object, unchanged: bool, secrets: &RowSecrets) -> bool {
        row.iter().all(|(key, value)| {
            // Only the projected display of an unchanged approved private title
            // can be emitted. Its raw credential marker is never rendered.
            let approved_title = unchanged
                && matches!(self, Self::Song)
                && key == "title"
                && value.text().is_some_and(private);
            self.allows(key, value.text())
                && if approved_title {
                    !echo(key, &secrets.values)
                } else {
                    !secrets.field_echo(key, value) && self.field(key).validate(value, !unchanged)
                }
        })
    }
}
fn private(raw: &str) -> bool {
    let Some((prefix, secret)) = raw.split_once(':') else {
        return false;
    };
    let Some((name, label)) = prefix.rsplit_once(' ') else {
        return false;
    };
    !name.is_empty()
        && !name.contains('=')
        && matches!(label.to_ascii_lowercase().as_str(), "token" | "password")
        && !secret.is_empty()
        && !secret.contains([':', '=', ';', '&'])
        && !raw.chars().any(char::is_control)
        && !secret.contains(char::is_whitespace)
}
fn display(raw: &str, kind: Kind, term: &str, record: Option<&Approval>) -> Option<(String, bool)> {
    if raw.len() > 4096 {
        return None;
    }
    if safe(raw) {
        return Some((raw.into(), false));
    }
    if raw.contains(['\n', '\r']) {
        let lines: Vec<_> = raw
            .split(['\n', '\r'])
            .filter(|part| !part.is_empty())
            .collect();
        let name = lines.join(" ");
        return (lines.iter().all(|part| clean(part)) && safe(&name)).then_some((name, false));
    }
    let record = record?;
    let shape = record.shape.as_str();
    if kind == Kind::Song && shape == "private" && private(raw) {
        let names = std::iter::once(&record.display).chain(&record.aliases);
        return (names.clone().all(|name| safe(name))
            && names
                .into_iter()
                .any(|name| name.to_lowercase() == term.to_lowercase()))
        .then(|| (record.display.clone(), true));
    }
    if kind == Kind::Song && shape == "lead92" {
        let name = raw.strip_prefix('\u{92}')?;
        return (safe(name) && !name.starts_with(char::is_whitespace)).then(|| (name.into(), true));
    }
    let marker = match (kind, shape) {
        (Kind::Song, "inner10x3") => "\x10\x10\x10",
        (Kind::Song, "inner8d-space") => "\u{8d} ",
        (Kind::Song, "inner92") => "\u{92}",
        (Kind::Album, "space-90") => " \u{90}",
        _ => return None,
    };
    let (left, right) = raw.split_once(marker)?;
    let name = format!("{left} {right}");
    (safe(left)
        && safe(right)
        && !left.ends_with(char::is_whitespace)
        && !right.starts_with(char::is_whitespace)
        && safe(&format!("{left}{right}"))
        && safe(&name))
    .then_some((name, true))
}
fn sanitize(
    row: &mut Object,
    hit: &Hit,
    term: &str,
    stamp: &ReadStamp,
    records: &[Approval],
    detail: &mut Event,
) -> Option<()> {
    *detail = Event::native_503_projection_title;
    let kind = hit.key.kind;
    let field = if kind == Kind::Song { "title" } else { "name" };
    let (name, approved) = display(
        row.get(field)?.text()?,
        kind,
        term,
        approval(records, stamp, &hit.library, &hit.key),
    )?;
    row.insert(field.into(), Value::Text(name));
    let album = row.get("albumId").and_then(relation_id).map(str::to_owned);
    let mut remove = vec![];
    for (key, value) in row.iter_mut() {
        if !public_key(key) {
            *detail = Event::native_503_projection_key;
            return None;
        }
        if PublicScope::row(kind).field(key).public(value) {
            continue;
        }
        if kind == Kind::Album
            && !matches!(
                key.as_str(),
                "id" | "name"
                    | "libraryId"
                    | "library_id"
                    | "musicFolderId"
                    | "artistId"
                    | "albumArtistId"
                    | "albumId"
                    | "artists"
            )
        {
            remove.push(key.clone())
        } else if matches!(key.as_str(), "album" | "albums" | "sortAlbumName") {
            *detail = Event::native_503_projection_album_copy;
            let record = approval(
                records,
                stamp,
                &hit.library,
                &EntityRef {
                    kind: Kind::Album,
                    id: album.clone()?,
                },
            )?;
            if record.shape != "space-90" || !safe(&record.display) {
                return None;
            }
            if key == "album" {
                *value = Value::Text(record.display.clone())
            } else {
                remove.push(key.clone())
            }
        } else if approved && key.starts_with("sort") {
            remove.push(key.clone())
        } else {
            *detail = if matches!(value, Value::Array(_) | Value::Object(_)) {
                Event::native_503_projection_nested
            } else {
                Event::native_503_projection_optional_text
            };
            return None;
        }
    }
    for key in remove {
        row.remove(&key);
    }
    Some(())
}

pub fn entities(bytes: &[u8], selected: &HashSet<String>) -> Option<Vec<Object>> {
    let Value::Array(items) = Value::parse(std::str::from_utf8(bytes).ok()?)? else {
        return None;
    };
    let mut rows = vec![];
    let mut seen = HashMap::new();
    for item in items {
        let Value::Object(fields) = item else {
            return None;
        };
        let id = fields.get("id")?.text()?;
        if !valid_id(id) || !selected.contains(id) {
            return None;
        }
        if let Some(index) = seen.get(id) {
            if rows[*index] != fields {
                return None;
            }
        } else {
            seen.insert(id.to_owned(), rows.len());
            rows.push(fields)
        }
    }
    Some(rows)
}
const LIBRARY_FIELDS: [&str; 3] = ["musicFolderId", "libraryId", "library_id"];
pub(super) fn missing_library(row: &Object) -> bool {
    !LIBRARY_FIELDS.iter().any(|key| row.contains_key(*key))
}
fn library(row: &Object, hit: &Hit) -> Option<bool> {
    fn nested(v: &Value, hit: &Hit) -> Option<()> {
        match v {
            Value::Object(m) => {
                library(m, hit)?;
            }
            Value::Array(a) => {
                for child in a {
                    nested(child, hit)?
                }
            }
            _ => (),
        }
        Some(())
    }
    for value in row.values() {
        nested(value, hit)?
    }
    if [
        "libraries",
        "libraryIds",
        "library_ids",
        "musicFolderIds",
        "library",
    ]
    .iter()
    .any(|name| row.contains_key(*name))
    {
        return None;
    }
    let mut found = false;
    for value in LIBRARY_FIELDS.iter().filter_map(|key| row.get(*key)) {
        if value.scalar()? != hit.library {
            return None;
        }
        found = true
    }
    Some(found)
}
fn relation_id(value: &Value) -> Option<&str> {
    match value {
        Value::Number(n) if n.bytes().all(|b| b.is_ascii_digit()) => Some(n),
        _ => value.text(),
    }
}
fn proofs(
    row: &Object,
    hit: &Hit,
    refs: &mut HashSet<(Kind, String)>,
    detail: &mut Event,
) -> Option<Vec<u64>> {
    *detail = Event::native_503_projection_relation_id;
    refs.insert((hit.key.kind, hit.key.id.clone()));
    for (field, kind) in [
        ("artistId", Kind::Artist),
        ("albumArtistId", Kind::Artist),
        ("albumId", Kind::Album),
    ] {
        if let Some(value) = row.get(field) {
            if matches!(value, Value::Null) || value.text() == Some("") {
                continue;
            }
            let id = relation_id(value)?;
            if !valid_id(id) {
                return None;
            }
            refs.insert((kind, id.into()));
        }
    }
    let mut roles = HashSet::new();
    if let Some(value) = row.get("artists").filter(|v| !matches!(v, Value::Null)) {
        let Value::Array(items) = value else {
            return None;
        };
        for item in items {
            let artist = item.object()?;
            let id = relation_id(artist.get("id")?)?;
            if !valid_id(id) {
                return None;
            }
            refs.insert((Kind::Artist, id.into()));
            if let Some(role) = artist.get("role").filter(|v| !matches!(v, Value::Null)) {
                *detail = Event::native_503_projection_artist_role;
                roles.insert((id, role.text()?));
                *detail = Event::native_503_projection_relation_id;
            }
        }
    }
    *detail = Event::native_503_projection_evidence;
    let mut proof = vec![];
    for (index, evidence) in hit.evidence.iter().enumerate() {
        let role = format!("{:?}", evidence.role);
        let valid = match (&evidence.related, &evidence.relation) {
            (None, None) => {
                matches!(role.as_str(), "Title" | "Version")
                    || role == "Album" && hit.key.kind == Kind::Album
                    || role == "Artist" && hit.key.kind == Kind::Artist
                    || role == "Writer"
                        && hit.key.kind == Kind::Song
                        && format!("{:?}", evidence.lane) == "WorkKb"
            }
            (Some(key), Some(id)) if key.id == *id => match key.kind {
                Kind::Album if hit.key.kind == Kind::Song && role == "Album" => {
                    row.get("albumId").and_then(relation_id) == Some(id)
                }
                Kind::Artist if hit.key.kind != Kind::Artist => {
                    let name = match role.as_str() {
                        "Main" => "main",
                        "Featured" => "featured",
                        "AlbumArtist" => "album-artist",
                        "Writer" => "writer",
                        "Artist" => "artist",
                        _ => return None,
                    };
                    roles.contains(&(id.as_str(), name))
                }
                _ => return None,
            },
            _ => return None,
        };
        if valid {
            proof.push(index as u64)
        }
    }
    Some(proof)
}

pub struct Candidate {
    pub hit: Hit,
    pub index: Option<u64>,
}
impl Candidate {
    pub fn weak(&self) -> bool {
        self.hit
            .evidence
            .iter()
            .all(|item| format!("{:?}", item.lane) == "Typo")
    }
}
pub struct Verified {
    pub accepted: Vec<Accepted>,
    pub refs: Vec<EntityRef>,
    rows: Vec<(String, Object)>,
    authorized: HashMap<u64, (String, bool)>,
    extras: Vec<(usize, String)>,
}
impl Verified {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        spec: &NativeSpec,
        stamp: &ReadStamp,
        records: &[Approval],
        inferred: Option<&str>,
        hits: &[Candidate],
        rows: &[Object],
        source: &impl super::Backend,
        stage: &mut super::Event,
        secrets: &RowSecrets,
    ) -> Option<Self> {
        let mut accepted = vec![];
        let mut refs = HashSet::new();
        let mut authorized = HashMap::new();
        let mut extras = vec![];
        let mut visible = vec![];
        for row in rows {
            let id = row.get("id")?.text()?;
            let (position, candidate) = hits
                .iter()
                .enumerate()
                .find(|(_, candidate)| candidate.hit.key.id == id)?;
            let hit = &candidate.hit;
            *stage = super::Event::native_503_library;
            let explicit = library(row, hit).or_else(|| {
                Event::native_503_library_conflict.record();
                None
            })?;
            let mut instance = None;
            for field in ["instance", "instanceId"] {
                if let Some(v) = row.get(field) {
                    let id = v.text().filter(|s| valid_id(s)).or_else(|| {
                        Event::native_503_library_instance.record();
                        None
                    })?;
                    if instance.replace(id).is_some_and(|prev| prev != id) {
                        Event::native_503_library_instance.record();
                        return None;
                    }
                }
            }
            if !explicit && inferred != Some(hit.library.as_str()) {
                Event::native_503_library_missing.record();
                return None;
            }
            if (instance.is_some() || !explicit && hit.key.kind != Kind::Artist)
                && !source.instance(stamp, &hit.library, &hit.key, instance)
            {
                Event::native_503_library_instance.record();
                return None;
            }
            *stage = super::Event::native_503_projection;
            let mut clean = row.clone();
            let mut detail = Event::native_503_projection_title;
            let proof = sanitize(&mut clean, hit, &spec.term, stamp, records, &mut detail)
                .and_then(|()| proofs(&clean, hit, &mut refs, &mut detail))
                .or_else(|| {
                    detail.record();
                    None
                })?;
            if clean.iter().any(|(k, v)| secrets.field_echo(k, v)) {
                Event::native_503_projection_optional_text.record();
                return None;
            }
            if let Some(index) = candidate.index {
                let weak = proof
                    .iter()
                    .all(|index| format!("{:?}", hit.evidence[*index as usize].lane) == "Typo");
                authorized.insert(index, (id.to_owned(), weak));
                accepted.push(Accepted {
                    hit: index,
                    proof,
                    primary_complete: false,
                })
            } else if !proof.is_empty() {
                extras.push((position, id.to_owned()))
            }
            visible.push((id.to_owned(), clean))
        }
        extras.sort_by_key(|entry| entry.0);
        let refs = refs
            .into_iter()
            .map(|(kind, id)| EntityRef { kind, id })
            .collect();
        Some(Self {
            accepted,
            refs,
            rows: visible,
            authorized,
            extras,
        })
    }
    pub fn validate_rank(&self, ranked: RankedSet) -> Option<Vec<String>> {
        if !ranked.folded.is_empty() {
            return None;
        }
        let mut order = vec![];
        let mut weak = vec![];
        let mut seen = HashSet::new();
        for index in ranked.order {
            if !seen.insert(index) {
                return None;
            }
            let (id, typo) = self.authorized.get(&index)?;
            if *typo && !self.extras.is_empty() {
                weak.push(id.clone())
            } else {
                order.push(id.clone())
            }
        }
        order.extend(self.extras.iter().map(|(_, id)| id.clone()));
        order.extend(weak);
        Some(order)
    }
    pub fn ordered(self, order: Vec<String>, upstream: bool) -> Option<Vec<Object>> {
        if upstream {
            return Some(
                self.rows
                    .into_iter()
                    .filter_map(|(id, row)| order.contains(&id).then_some(row))
                    .collect(),
            );
        }
        let mut rows: HashMap<_, _> = self.rows.into_iter().collect();
        order.iter().map(|id| rows.remove(id)).collect()
    }
}

#[cfg(test)]
mod parity {
    use super::*;
    #[test]
    fn omitted_or_null_role_never_grants_main_credit() {
        let hit = Hit {
            key: EntityRef { kind:Kind::Song,id:"song".into() },
            library:"1".into(),score:1,mask:0,
            evidence:serde_json::from_value(serde_json::json!([{"lane":"literal","role":"main","start":0,"end":1,"confidence":1,"relation":"42","related":{"kind":"artist","id":"42"}}])).unwrap()
        };
        for (artist, expected) in [
            (r#"{"id":42}"#, 0),
            (r#"{"id":"42","role":null}"#, 0),
            (r#"{"id":42,"role":"main"}"#, 1),
        ] {
            let row = Value::parse(&format!(r#"{{"artists":[{artist}]}}"#)).unwrap();
            let mut detail = Event::native_503_projection_evidence;
            assert_eq!(
                proofs(
                    row.object().unwrap(),
                    &hit,
                    &mut HashSet::new(),
                    &mut detail
                )
                .unwrap()
                .len(),
                expected
            );
        }
    }
}
