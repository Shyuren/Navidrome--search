use super::*;
use crate::native::physical::field;
use search_runtime::{
    search_sidecar::wire::{Doc, Version},
    EntityRef,
};

pub(super) fn missing(row: &Value) -> Result<bool> {
    match row.get("missing") {
        None | Some(Value::Bool(false)) => Ok(false),
        Some(Value::Bool(true)) => Ok(true),
        Some(value) if value == 0 || value == 1 => Ok(value == 1),
        _ => Err(Error::Invalid),
    }
}

impl Upstream {
    pub(super) fn observe(&mut self, record: &Record, row: &Value) {
        let doc = &record.doc;
        if doc.key.kind == Kind::Album {
            self.album_hints
                .observe(&doc.key.id, &doc.library, record.updated_at, row);
        }
        self.directories.observe(record, row, &self.album_hints);
    }
}

fn text(value: &Value) -> Result<Option<String>> {
    serde_json::from_value(value.clone()).map_err(|_| Error::Invalid)
}
fn number(value: &Value) -> Result<Option<u64>> {
    serde_json::from_value(value.clone()).map_err(|_| Error::Invalid)
}
fn genres(row: &Value) -> Result<Vec<String>> {
    let mut names = Vec::new();
    let values = if row["genres"].is_null() {
        &row["genre"]
    } else {
        &row["genres"]
    };
    if values.is_null() || values.as_str().is_some_and(|s| s.trim().is_empty()) {
        return Ok(names);
    }
    let items = values
        .as_array()
        .map_or(std::slice::from_ref(values), Vec::as_slice);
    if items.len() > 32 {
        return Err(Error::Invalid);
    }
    for item in items {
        let name = item
            .get("name")
            .unwrap_or(item)
            .as_str()
            .ok_or(Error::Invalid)?
            .trim();
        if name.is_empty() || name.chars().count() > 255 {
            return Err(Error::Invalid);
        }
        if !names.iter().any(|v| v == name) {
            names.push(name.to_owned());
        }
    }
    for name in &mut names {
        if name.contains("\r\n") {
            *name = name
                .split("\r\n")
                .filter(|part| !part.is_empty())
                .collect::<Vec<_>>()
                .join(" ");
        }
    }
    Ok(names)
}
pub(super) fn record(
    kind: Kind,
    id: &str,
    name: &str,
    library: &str,
    updated_at: i64,
    row: &Value,
    source: SourceKind,
) -> Result<Record> {
    if id.trim().is_empty() || !library.parse::<i32>().is_ok_and(|value| value > 0) {
        return Err(Error::Invalid);
    }
    let song = kind == Kind::Song;
    let mut doc = Doc {
        key: EntityRef {
            kind,
            id: id.into(),
        },
        library: library.into(),
        instance: crate::runtime::entity_instance(kind, library, id),
        name: name.into(),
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
    if !missing(row)? {
        doc.mbid = text(match kind {
            Kind::Song => field(row, "mbid", "recording_mbid"),
            Kind::Album => field(row, "releaseGroupMbid", "release_group_mbid"),
            Kind::Artist => &row["mbid"],
        })?;
        if song {
            doc.isrc = text(&row["isrc"])?;
            doc.year = number(&row["year"])?;
            doc.genres = genres(row)?;
            doc.duration_ms =
                if let Some(ms) = row.get("duration_ms").or_else(|| row.get("durationMs")) {
                    number(ms)?
                } else if row["duration"].is_null() {
                    None
                } else {
                    Some(
                        (row["duration"]
                            .as_f64()
                            .filter(|seconds| (0.0..8796093022208.0).contains(seconds))
                            .ok_or(Error::Invalid)?
                            * 1000.) as u64,
                    )
                };
            let title = format!("{} {}", name, row["subtitle"].as_str().unwrap_or_default())
                .to_ascii_lowercase();
            for (tag, version) in [
                ("live", Version::Live),
                ("instrumental", Version::Instrumental),
                ("remix", Version::Remix),
                ("cover", Version::Cover),
            ] {
                if title
                    .split(|ch: char| !ch.is_ascii_alphabetic())
                    .any(|part| part == tag)
                {
                    doc.version = version;
                    break;
                }
            }
        }
        if kind != Kind::Artist {
            // sync_sources.role_edges only consumes explicit IDs, never participants.
            let mut edges = BTreeSet::new();
            for (camel, snake, role) in [
                ("albumId", "album_id", "album"),
                (
                    "artistId",
                    "artist_id",
                    if song { "primary" } else { "album_artist" },
                ),
                ("albumArtistId", "album_artist_id", "album_artist"),
                ("featuredArtistIds", "featured_artist_ids", "featured"),
                ("writerIds", "writer_ids", "artist"),
            ] {
                let value = field(row, camel, snake);
                if value.is_null() || role == "album" && !song {
                    continue;
                }
                let items = value
                    .as_array()
                    .map_or(std::slice::from_ref(value), Vec::as_slice);
                let plural = snake.ends_with("_ids");
                if items.len() > 32
                    || value.is_array() && !plural
                    || plural && !value.is_array() && source == SourceKind::Api
                {
                    return Err(Error::Invalid);
                }
                for item in items {
                    let target = if let Some(num) = item.as_i64() {
                        num.to_string()
                    } else {
                        item.as_str().ok_or(Error::Invalid)?.to_owned()
                    };
                    if target.trim().is_empty() || target.chars().count() > 255 {
                        return Err(Error::Invalid);
                    }
                    edges.insert((
                        if role == "album" { "album" } else { "artist" },
                        target,
                        role,
                    ));
                }
            }
            for (kind, id, role) in edges {
                doc.edges.push(
                    serde_json::from_value(
                        json!({"to":{"kind":kind,"id":id},"role":role,"relation":id}),
                    )
                    .map_err(|_| Error::Invalid)?,
                );
            }
        }
    }
    Ok(Record {
        doc,
        updated_at,
        copies: vec![],
    })
}
