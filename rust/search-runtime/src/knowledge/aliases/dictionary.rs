use super::{text::*, Candidate};
use crate::Kind::{self, *};
use serde::{
    de::{MapAccess, Visitor},
    Deserialize, Deserializer,
};
use std::{collections::HashMap, fmt, marker::PhantomData};

// serde_json::Value sorts object keys. Preserve source order and last-definition wins.
struct Entries<T>(Vec<(String, T)>);
impl<T> Default for Entries<T> {
    fn default() -> Self {
        Self(vec![])
    }
}
impl<'de, T: Deserialize<'de>> Deserialize<'de> for Entries<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Ordered<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for Ordered<T> {
            type Value = Entries<T>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("alias object")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut positions = HashMap::<String, usize>::new();
                let mut out = Vec::<(String, T)>::new();
                while let Some((k, v)) = map.next_entry::<String, T>()? {
                    if let Some(i) = positions.get(&k) {
                        out[*i].1 = v
                    } else {
                        positions.insert(k.clone(), out.len());
                        out.push((k, v))
                    }
                }
                Ok(Entries(out))
            }
        }
        d.deserialize_map(Ordered(PhantomData))
    }
}
// Derived structs also accept positional arrays. The dictionaries require objects.
pub(super) fn object<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    if bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return None;
    }
    serde_json::from_slice(bytes).ok()
}
type Names = Entries<Vec<String>>;
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Groups {
    artists: Names,
    albums: Names,
    songs: Names,
    song_queries: Names,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Works {
    #[serde(default)]
    artists: Names,
    #[serde(default)]
    albums: Names,
    #[serde(default)]
    songs: Names,
    song_queries: Names,
    #[serde(default)]
    query_only: Entries<serde_json::Value>,
}
impl Groups {
    fn merge(&mut self, other: Groups) -> Option<()> {
        for (dest, src, one_way) in [
            (&mut self.artists, other.artists, false),
            (&mut self.albums, other.albums, false),
            (&mut self.songs, other.songs, false),
            (&mut self.song_queries, other.song_queries, true),
        ] {
            let mut positions: HashMap<_, _> = dest
                .0
                .iter()
                .enumerate()
                .map(|(i, (k, _))| (k.clone(), i))
                .collect();
            for (name, values) in src.0 {
                let all = std::iter::once(&name).chain(&values);
                if all.clone().any(|v| trim(v).is_empty()) {
                    return None;
                }
                if !all.clone().all(|v| safe(v)) {
                    continue;
                }
                if one_way
                    && (!(1..=3).contains(&values.len())
                        || all.clone().any(|v| v.chars().count() > 256))
                {
                    return None;
                }
                let name = trim(&name).to_owned();
                let i = *positions.entry(name.clone()).or_insert_with(|| {
                    dest.0.push((name, vec![]));
                    dest.0.len() - 1
                });
                let names = &mut dest.0[i].1;
                if one_way {
                    names.clear()
                }
                names.extend(values.iter().map(|v| trim(v).to_owned()));
            }
        }
        Some(())
    }
}
#[derive(Default)]
pub struct QueryAliases(HashMap<Kind, HashMap<String, Vec<String>>>);
impl QueryAliases {
    pub fn load(builtin: &[u8], works: &[u8], custom: Option<&[u8]>) -> Option<Self> {
        let mut groups = Groups::default();
        groups.merge(object(builtin)?)?;
        let mut w: Works = object(works)?;
        if custom.is_none() {
            for (name, raw) in w.query_only.0 {
                let values: Vec<String> = serde_json::from_value(raw).ok()?;
                if let Some((_, v)) = w.song_queries.0.iter_mut().find(|(k, _)| k == &name) {
                    v.extend(values)
                } else {
                    w.song_queries.0.push((name, values))
                }
            }
        }
        groups.merge(Groups {
            artists: w.artists,
            albums: w.albums,
            songs: w.songs,
            song_queries: w.song_queries,
        })?;
        if let Some(bytes) = custom {
            groups.merge(object(bytes)?)?
        }
        let mut out = Self::default();
        for (kind, entries) in [
            (Artist, groups.artists),
            (Album, groups.albums),
            (Song, groups.songs),
        ] {
            for (name, mut names) in entries.0 {
                names.insert(0, name);
                for trigger in &names {
                    out.add(kind, trigger, &names)
                }
            }
        }
        for (trigger, values) in groups.song_queries.0 {
            out.add(Song, &trigger, &values)
        }
        Some(out)
    }
    fn add(&mut self, kind: Kind, trigger: &str, names: &[String]) {
        let map = self.0.entry(kind).or_default();
        for form in variants(trigger) {
            let v = map.entry(form).or_default();
            for name in names {
                if !v.contains(name) {
                    v.push(name.clone())
                }
            }
        }
    }
    pub fn expand_by_kind(
        &self,
        s: &str,
        kind: Option<Kind>,
        limit: usize,
    ) -> HashMap<Kind, Vec<String>> {
        let norm = normalize(s);
        let keys = [norm.as_str(), &norm.replace(' ', "")];
        let mut result = HashMap::new();
        for k in [Artist, Album, Song] {
            if kind.is_some_and(|v| v != Song && k != v) {
                continue;
            }
            let mut names = vec![];
            for key in keys {
                if let Some(values) = self.0.get(&k).and_then(|m| m.get(key)) {
                    for name in values {
                        if names.len() == limit {
                            break;
                        }
                        if !names.contains(name) {
                            names.push(name.clone())
                        }
                    }
                }
            }
            result.insert(k, names);
        }
        result
    }
}
#[derive(Deserialize)]
struct Record {
    title: String,
    artist: String,
    artist_aliases: Vec<String>,
}
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Foreign {
    songs: Names,
    artists: Names,
    ambiguous_songs: Entries<Vec<serde_json::Map<String, serde_json::Value>>>,
}
type Lookup = HashMap<String, Vec<Candidate>>;
#[derive(Default)]
pub struct ForeignAliases {
    normal: Lookup,
    bare: Lookup,
}
impl ForeignAliases {
    pub fn load(bytes: &[u8]) -> Option<Self> {
        let data: Foreign = object(bytes)?;
        let mut out = Self::default();
        fn add(map: &mut Lookup, trigger: &str, name: &str, kind: Kind) {
            let values = map.entry(foreign_key(trigger)).or_default();
            let item = (name.to_owned(), kind);
            if values.len() < 8 && !values.contains(&item) {
                values.push(item)
            }
        }
        let valid = |v: &String| safe(v) && v.chars().count() <= 256;
        for (kind, entries) in [(Song, data.songs), (Artist, data.artists)] {
            for (original, mut names) in entries.0 {
                names.insert(0, original);
                if !names.iter().all(valid) {
                    return None;
                }
                for trigger in &names {
                    for name in names.iter().take(8) {
                        if trigger != name {
                            add(&mut out.normal, trigger, name, kind)
                        }
                    }
                }
            }
        }
        for (alias, rows) in data.ambiguous_songs.0 {
            for row in rows {
                let Record {
                    title,
                    artist,
                    artist_aliases,
                } = serde_json::from_value(serde_json::Value::Object(row)).ok()?;
                if ![&alias, &title, &artist]
                    .into_iter()
                    .chain(&artist_aliases)
                    .all(valid)
                {
                    return None;
                }
                add(&mut out.bare, &alias, &title, Song);
                for singer in std::iter::once(&artist).chain(&artist_aliases) {
                    for trigger in [format!("{alias}{singer}"), format!("{singer}{alias}")] {
                        add(
                            &mut out.normal,
                            &trigger,
                            &format!("{title} {artist}"),
                            Song,
                        )
                    }
                }
            }
        }
        Some(out)
    }
    pub fn lookup(&self, s: &str) -> (&[Candidate], &[Candidate]) {
        let k = foreign_key(s);
        (
            self.normal.get(&k).map_or(&[], Vec::as_slice),
            self.bare.get(&k).map_or(&[], Vec::as_slice),
        )
    }
}
