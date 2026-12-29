//! Private generation-bound knowledge projection. Online readers retain no display JSON.
use crate::wire::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Read,
    path::Path,
    sync::Arc,
};
mod language;
mod storage;
pub(crate) use storage::append_checked;
pub use storage::{append_delta, compact};
/// An externally reviewed family edge. Explicit season aliases never expand.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SeriesEdge {
    pub parent: String,
    pub child: String,
}
fn families<'a>(
    aliases: &[Alias],
    series: &'a [SeriesEdge],
) -> Result<BTreeMap<&'a str, BTreeSet<&'a str>>, Error> {
    let works: BTreeSet<_> = aliases
        .iter()
        .filter(|alias| alias.kind == "work")
        .map(|alias| alias.entity_id.as_str())
        .collect();
    let mut graph: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for edge in series {
        if edge.parent == edge.child
            || !works.contains(edge.parent.as_str())
            || !works.contains(edge.child.as_str())
        {
            return Err(Error::Invalid);
        }
        graph.entry(&edge.parent).or_default().insert(&edge.child);
    }
    let mut result = BTreeMap::new();
    for &root in graph.keys() {
        let mut todo = vec![root];
        let mut seen = BTreeSet::new();
        while let Some(parent) = todo.pop() {
            if !seen.insert(parent) {
                continue;
            }
            if seen.len() > 32 {
                return Err(Error::Invalid);
            }
            if let Some(children) = graph.get(parent) {
                if children.contains(root) {
                    return Err(Error::Invalid);
                }
                todo.extend(children);
            }
        }
        result.insert(root, seen);
    }
    Ok(result)
}
fn explicit_season(name: &str) -> bool {
    name.chars().any(|c| c.is_numeric())
        || name.contains(['季', '期'])
        || name.to_lowercase().contains("season")
}
use tantivy::postings::TermInfo;
use tantivy::{
    directory::{Directory, MmapDirectory, OwnedBytes},
    schema::*,
    termdict::{TermDictionary, TermDictionaryBuilder},
    Index, TantivyDocument,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Identity {
    pub generation: String,
    pub revision: u64,
    pub sequence: u64,
    pub instance: String,
    pub kb_version: String,
    pub dictionary_version: String,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Alias {
    pub form: String,
    pub norm: String,
    pub kind: String,
    pub entity_id: String,
    pub priority: u64,
    pub locale: String,
    pub raw: String,
    pub ambiguous: u8,
}
pub type CreditSlot = (String, CreditRole, u16);
#[derive(Clone, Debug)]
pub struct BindingEdge {
    pub entity_id: String,
    pub role: Option<CreditRole>,
    pub relation: Option<WorkRelation>,
    pub confidence: u16,
}
#[derive(Clone, Debug)]
pub struct BindingRow {
    pub recording_rid: Option<String>,
    pub key: Key,
    pub library: String,
    pub instance: String,
    pub edges: Vec<BindingEdge>,
}
// Offline imports use the source or song id. Live API/WAL documents use
// the deterministic entity instance, which must survive companion round trips.
fn valid_instance(source: &str, library: &str, song: &str, instance: &str) -> bool {
    instance == source
        || instance == song
        || instance == format!("{:x}", Sha256::digest(format!("Song/{library}/{song}")))
}
impl BindingRow {
    /// Verify private slot identity against the same versioned entity dictionary.
    pub fn from_projection_checked(
        doc: &Doc,
        slots: &[CreditSlot],
        aliases: &[Alias],
    ) -> Result<Self, Error> {
        let row = Self::from_projection(doc, slots)?;
        let mut names = BTreeMap::new();
        for alias in aliases.iter().filter(|alias| alias.form == "norm") {
            let name = normalize(&alias.raw);
            if name.is_empty() || name != normalize(&alias.norm) {
                return Err(Error::Invalid);
            }
            let id = (alias.ambiguous == 0).then_some(alias.entity_id.as_str());
            names
                .entry((alias.kind.as_str(), name))
                .and_modify(|previous| {
                    if *previous != id {
                        *previous = None;
                    }
                })
                .or_insert(id);
        }
        let verify = |kind: &str, id: &str, primary: &str, display: &[String]| {
            std::iter::once(primary)
                .chain(display.iter().map(String::as_str))
                .all(|name| names.get(&(kind, normalize(name))) == Some(&Some(id)))
        };
        for (credit, (pid, _, _)) in doc.credits.iter().zip(slots) {
            if !verify("person", pid, &credit.name, &credit.aliases) {
                return Err(Error::Invalid);
            }
        }
        for work in &doc.works {
            if !verify("work", &work.work_id, &work.title, &work.aliases) {
                return Err(Error::Invalid);
            }
        }
        Ok(row)
    }
    pub fn from_projection(doc: &Doc, slots: &[CreditSlot]) -> Result<Self, Error> {
        if doc.key.kind != Kind::Song || slots.len() != doc.credits.len() {
            return Err(Error::Invalid);
        }
        let mut edges = vec![];
        for w in &doc.works {
            if !(850..=1000).contains(&w.confidence) {
                return Err(Error::Invalid);
            }
            edges.push(BindingEdge {
                entity_id: w.work_id.clone(),
                role: None,
                relation: Some(w.relation),
                confidence: w.confidence as u16,
            });
        }
        for (c, (pid, role, confidence)) in doc.credits.iter().zip(slots) {
            if c.role != *role || pid.is_empty() || !(850..=1000).contains(confidence) {
                return Err(Error::Invalid);
            }
            edges.push(BindingEdge {
                entity_id: pid.clone(),
                role: Some(*role),
                relation: None,
                confidence: *confidence,
            });
        }
        Ok(Self {
            recording_rid: None,
            key: doc.key.clone(),
            library: doc.library.clone(),
            instance: doc.instance.clone(),
            edges,
        })
    }
}
fn code(e: &BindingEdge) -> u8 {
    if let Some(r) = e.role {
        return match r {
            CreditRole::Composer => 16,
            CreditRole::Lyricist => 17,
            CreditRole::Arranger => 18,
            CreditRole::Conductor => 19,
            CreditRole::Other => 20,
        };
    }
    match e.relation.unwrap_or(WorkRelation::Other) {
        WorkRelation::Op => 0,
        WorkRelation::Ed => 1,
        WorkRelation::Ost => 2,
        WorkRelation::Insert => 3,
        WorkRelation::Theme => 4,
        WorkRelation::Other => 5,
    }
}
fn layer(c: u8) -> u8 {
    match c {
        0 | 1 | 4 | 16 => 0,
        3 => 1,
        2 => 2,
        _ => 3,
    }
}
pub fn schema() -> Schema {
    let mut b = Schema::builder();
    let options = TextOptions::default().set_indexing_options(
        TextFieldIndexing::default()
            .set_tokenizer("raw")
            .set_index_option(IndexRecordOption::Basic)
            .set_fieldnorms(false),
    );
    for name in ["pk", "lib", "entity"] {
        b.add_text_field(name, options.clone());
    }
    b.add_u64_field("ord", FAST);
    b.build()
}
#[derive(Serialize, Deserialize)]
struct Manifest {
    format: u8,
    identity: Identity,
    dictionary_hash: String,
    series: Vec<SeriesEdge>,
    files: BTreeMap<String, String>,
}
fn dictionary_hash(aliases: &[Alias]) -> Result<String, Error> {
    let mut sorted: Vec<_> = aliases.iter().collect();
    sorted.sort_unstable();
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, &sorted).map_err(|_| Error::Invalid)?;
    Ok(format!("{:x}", hash.finalize()))
}
fn digest(path: &Path) -> Result<String, Error> {
    let mut file = fs::File::open(path).map_err(|_| Error::Corrupt)?;
    let mut hash = Sha256::new();
    let mut chunk = [0; 65536];
    loop {
        let n = file.read(&mut chunk).map_err(|_| Error::Corrupt)?;
        if n == 0 {
            break;
        }
        hash.update(&chunk[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}
fn io<T>(value: std::io::Result<T>) -> Result<T, Error> {
    value.map_err(|_| Error::Corrupt)
}
const FORMAT: u8 = 4;
const PREFIX_REF: u32 = 1 << 31;
const SUFFIX: usize = 8;

use rusqlite::{params, Connection, OptionalExtension};
use std::io::{BufWriter, Write};
fn sql<T>(result: rusqlite::Result<T>) -> Result<T, Error> {
    result.map_err(|_| Error::Corrupt)
}
fn output(path: &Path, name: &str) -> Result<BufWriter<fs::File>, Error> {
    Ok(BufWriter::new(io(fs::File::create(path.join(name)))?))
}
struct StringTable<'db> {
    db: &'db Connection,
    bytes: BufWriter<fs::File>,
    length: u32,
}
impl StringTable<'_> {
    fn intern(&mut self, value: &str) -> Result<u32, Error> {
        let mut select = sql(self
            .db
            .prepare_cached("SELECT pos FROM strings WHERE value=?"))?;
        if let Some(offset) = sql(select.query_row([value], |row| row.get(0)).optional())? {
            return Ok(offset);
        }
        let offset = self.length;
        if offset >= PREFIX_REF || value.len() >= PREFIX_REF as usize {
            return Err(Error::Invalid);
        }
        let mut header = value.len() as u32;
        let mut payload = value.as_bytes();
        if value.len() >= 24 && value.is_char_boundary(value.len() - SUFFIX) {
            let (prefix, suffix) = value.split_at(value.len() - SUFFIX);
            let mut anchor = sql(self
                .db
                .prepare_cached("SELECT pos FROM anchors WHERE prefix=?"))?;
            if let Some(pos) = sql(anchor
                .query_row([prefix], |row| row.get::<_, u32>(0))
                .optional())?
            {
                header = PREFIX_REF | pos;
                payload = suffix.as_bytes();
            } else {
                sql(
                    sql(self.db.prepare_cached("INSERT INTO anchors VALUES(?,?)"))?
                        .execute(params![prefix, offset]),
                )?;
            }
        }
        io(self.bytes.write_all(&header.to_le_bytes()))?;
        io(self.bytes.write_all(payload))?;
        self.length = offset
            .checked_add(4 + payload.len() as u32)
            .ok_or(Error::Invalid)?;
        sql(
            sql(self.db.prepare_cached("INSERT INTO strings VALUES(?,?)"))?
                .execute(params![value, offset]),
        )?;
        Ok(offset)
    }
}
fn write_postings(db: &Connection, path: &Path) -> Result<(), Error> {
    let mut touched = io(TermDictionaryBuilder::create(output(path, "touched.fst")?))?;
    let mut select = sql(db.prepare("SELECT pk FROM touched ORDER BY pk"))?;
    let mut cursor = sql(select.query([]))?;
    while let Some(row) = sql(cursor.next())? {
        io(touched.insert(sql(row.get::<_, String>(0))?, &TermInfo::default()))?;
    }
    io(io(touched.finish())?.flush())?;
    let mut edges = output(path, "edges.bin")?;
    let mut groups = io(TermDictionaryBuilder::create(output(path, "groups.fst")?))?;
    let mut select=sql(db.prepare("SELECT label,confidence,ord,entity,code FROM postings ORDER BY label,confidence DESC,id,ord"))?;
    let mut cursor = sql(select.query([]))?;
    let mut current = String::new();
    let mut start = 0;
    let mut end = 0;
    let mut emit = |key: &str, start: usize, end: usize| {
        if start != end {
            io(groups.insert(
                key,
                &TermInfo {
                    doc_freq: u32::try_from(end - start).map_err(|_| Error::Invalid)?,
                    postings_range: start..end,
                    positions_range: 0..0,
                },
            ))?;
        }
        Ok::<_, Error>(())
    };
    while let Some(row) = sql(cursor.next())? {
        let label: String = sql(row.get(0))?;
        if current != label {
            emit(&current, start, end)?;
            current = label;
            start = end;
        }
        io(edges.write_all(&sql(row.get::<_, u32>(2))?.to_le_bytes()))?;
        io(edges.write_all(&sql(row.get::<_, u32>(3))?.to_le_bytes()))?;
        io(edges.write_all(&[sql(row.get(4))?, 0]))?;
        io(edges.write_all(&sql(row.get::<_, u16>(1))?.to_le_bytes()))?;
        end += 12;
    }
    emit(&current, start, end)?;
    io(io(groups.finish())?.flush())?;
    io(edges.flush())
}
fn term(entity: u32, library: &str) -> String {
    format!("{entity:08x}:{library}")
}
fn dictionary(path: &Path, values: BTreeMap<String, (usize, usize)>) -> Result<(), Error> {
    let mut b = io(TermDictionaryBuilder::create(io(fs::File::create(path))?))?;
    for (key, (start, end)) in values {
        io(b.insert(
            key,
            &TermInfo {
                doc_freq: (end - start) as u32,
                postings_range: start..end,
                positions_range: 0..0,
            },
        ))?;
    }
    io(b.finish())?;
    Ok(())
}
/// Build a new unpublished directory. Publication and base tuple fsync belong to the caller.
pub fn build(
    path: &Path,
    identity: &Identity,
    rows: &[BindingRow],
    aliases: &[Alias],
) -> Result<(), Error> {
    build_with_series(path, identity, rows, aliases, &[])
}
pub fn build_with_series(
    path: &Path,
    identity: &Identity,
    rows: &[BindingRow],
    aliases: &[Alias],
    series: &[SeriesEdge],
) -> Result<(), Error> {
    build_segment(path, identity, rows, aliases, series, false)
}
fn build_segment(
    path: &Path,
    identity: &Identity,
    rows: &[BindingRow],
    aliases: &[Alias],
    series: &[SeriesEdge],
    delta: bool,
) -> Result<(), Error> {
    if path.exists() {
        return Err(Error::Conflict);
    }
    io(fs::create_dir_all(path))?;
    build_stream(path, identity, aliases, series, delta, |visit| {
        rows.iter().try_for_each(visit)
    })
}
fn entity_kinds(aliases: &[Alias]) -> Result<BTreeMap<String, String>, Error> {
    let mut entity_kinds: BTreeMap<String, String> = BTreeMap::new();
    for alias in aliases {
        if let Some(previous) = entity_kinds.insert(alias.entity_id.clone(), alias.kind.clone()) {
            if previous != alias.kind {
                return Err(Error::Invalid);
            }
        }
    }
    Ok(entity_kinds)
}
pub(crate) fn validate_dictionary(aliases: &[Alias], series: &[SeriesEdge]) -> Result<(), Error> {
    families(aliases, series)?;
    entity_kinds(aliases)?;
    Ok(())
}
pub(crate) fn build_stream(
    path: &Path,
    identity: &Identity,
    aliases: &[Alias],
    series: &[SeriesEdge],
    delta: bool,
    stream: impl FnOnce(&mut dyn FnMut(&BindingRow) -> Result<(), Error>) -> Result<(), Error>,
) -> Result<(), Error> {
    let families = families(aliases, series)?;
    let index = Index::create_in_dir(path, schema()).map_err(|_| Error::Corrupt)?;
    let s = index.schema();
    let f = |n| s.get_field(n).unwrap();
    let mut writer = index
        .writer_with_num_threads(1, 15_000_000)
        .map_err(|_| Error::Corrupt)?;
    let db = crate::store::scratch()?;
    sql(db.execute_batch("CREATE TABLE strings(value TEXT PRIMARY KEY,pos INTEGER) WITHOUT ROWID;
        CREATE TABLE anchors(prefix TEXT PRIMARY KEY,pos INTEGER) WITHOUT ROWID;
        CREATE TABLE touched(pk TEXT PRIMARY KEY) WITHOUT ROWID;
        CREATE TABLE postings(label TEXT,confidence INTEGER,id TEXT,ord INTEGER,entity INTEGER,code INTEGER,PRIMARY KEY(label,confidence DESC,id,ord)) WITHOUT ROWID;"))?;
    let mut strings = StringTable {
        db: &db,
        bytes: output(path, "strings.bin")?,
        length: 0,
    };
    let mut keys = output(path, "keys.bin")?;
    let mut rids = output(path, "rids.bin")?;
    let mut next_ord = 0u32;
    let mut touch = sql(db.prepare("INSERT OR IGNORE INTO touched VALUES(?)"))?;
    let mut post = sql(db.prepare("INSERT INTO postings VALUES(?,?,?,?,?,?)"))?;
    let entity_kinds = entity_kinds(aliases)?;
    stream(&mut |row| {
        if row.edges.is_empty() && !delta {
            return Ok(());
        }
        if !valid_instance(&identity.instance, &row.library, &row.key.id, &row.instance)
            || row.key.kind != Kind::Song
            || row.key.id.is_empty()
            || row.library.is_empty()
            || sql(touch.execute([crate::index::pk(&row.key, &row.library)]))? != 1
        {
            return Err(Error::Invalid);
        }
        if row.edges.is_empty() {
            return Ok(());
        }
        let ord = next_ord;
        next_ord = next_ord.checked_add(1).ok_or(Error::Invalid)?;
        let mut d = TantivyDocument::default();
        d.add_text(f("pk"), crate::index::pk(&row.key, &row.library));
        d.add_text(f("lib"), &row.library);
        d.add_u64(f("ord"), ord as u64);
        for value in [&row.key.id, &row.library, &row.instance] {
            io(keys.write_all(&strings.intern(value)?.to_le_bytes()))?;
        }
        let rid = match row.recording_rid.as_deref() {
            Some(id) if valid_recording(id) => strings.intern(id)?,
            _ => u32::MAX,
        };
        io(rids.write_all(&rid.to_le_bytes()))?;
        let mut unique = BTreeSet::new();
        for edge in &row.edges {
            if !(850..=1000).contains(&edge.confidence)
                || edge.entity_id.is_empty()
                || edge.role.is_some() == edge.relation.is_some()
                || entity_kinds.get(&edge.entity_id).is_some_and(|kind| {
                    kind.as_str()
                        != if edge.role.is_some() {
                            "person"
                        } else {
                            "work"
                        }
                })
                || !unique.insert((edge.entity_id.clone(), code(edge)))
            {
                return Err(Error::Invalid);
            }
            let entity = strings.intern(&edge.entity_id)?;
            let c = code(edge);
            d.add_text(f("entity"), format!("{c}:{}", edge.entity_id));
            sql(post.execute(params![
                format!("{}:{c:02}", term(entity, &row.library)),
                edge.confidence,
                row.key.id,
                ord,
                entity,
                c
            ]))?;
        }
        writer.add_document(d).map_err(|_| Error::Corrupt)?;
        Ok(())
    })?;
    io(keys.flush())?;
    io(rids.flush())?;
    writer.commit().map_err(|_| Error::Corrupt)?;
    writer.wait_merging_threads().map_err(|_| Error::Corrupt)?;
    write_postings(&db, path)?;
    let mut names: BTreeMap<String, BTreeSet<u32>> = BTreeMap::new();
    let mut reviewed = BTreeMap::new();
    let mut contextual = BTreeSet::new();
    for alias in aliases {
        let abbreviated = matches!(
            alias.form.as_str(),
            "abbr" | "abbrev" | "abbreviation" | "initial" | "initials" | "acronym"
        );
        if (!abbreviated
            && !["norm", "hans", "hant", "pinyin", "hepburn"].contains(&alias.form.as_str()))
            || !["work", "person"].contains(&alias.kind.as_str())
            || alias.entity_id.is_empty()
            || (alias.form == "pinyin"
                && !alias
                    .locale
                    .split('-')
                    .next()
                    .unwrap()
                    .eq_ignore_ascii_case("zh"))
        {
            return Err(Error::Invalid);
        }
        let entity = strings.intern(&alias.entity_id)?;
        for key in language::keys_for(&alias.norm, Some(&alias.locale)) {
            if abbreviated {
                contextual.insert(key.clone());
            }
            let entries = names.entry(key.clone()).or_default();
            entries.insert(entity);
            if alias.ambiguous != 0 {
                entries.insert(u32::MAX);
            }
            if let Some(family) = families.get(alias.entity_id.as_str()) {
                if !explicit_season(&key) && !explicit_season(&alias.raw) {
                    let members: BTreeSet<_> = family
                        .iter()
                        .map(|id| strings.intern(id))
                        .collect::<Result<_, _>>()?;
                    entries.extend(&members);
                    reviewed.entry(key).or_insert(members);
                }
            }
        }
    }
    let mut ambiguity = vec![];
    let mut ranges = BTreeMap::new();
    for (name, entities) in names {
        let start = ambiguity.len();
        if contextual.contains(&name) {
            ambiguity.extend(CONTEXT_ONLY.to_le_bytes());
        }
        if reviewed.get(&name) == Some(&entities) {
            ambiguity.extend((u32::MAX - 1).to_le_bytes());
        }
        for id in entities {
            ambiguity.extend(id.to_le_bytes());
        }
        ranges.insert(name, (start, ambiguity.len()));
    }
    dictionary(&path.join("aliases.fst"), ranges)?;
    io(strings.bytes.flush())?;
    io(fs::write(path.join("ambiguity.bin"), ambiguity))?;
    let mut files = BTreeMap::new();
    for entry in io(fs::read_dir(path))? {
        let entry = io(entry)?;
        if entry.file_type().map_err(|_| Error::Corrupt)?.is_file() {
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| Error::Corrupt)?;
            files.insert(name, digest(&entry.path())?);
        }
    }
    io(fs::write(
        path.join("work-kb.json"),
        serde_json::to_vec(&Manifest {
            format: FORMAT,
            identity: identity.clone(),
            dictionary_hash: dictionary_hash(aliases)?,
            series: series.to_vec(),
            files,
        })
        .map_err(|_| Error::Corrupt)?,
    ))?;
    storage::sync_dir(path)?;
    Ok(())
}
pub fn normalize(raw: &str) -> String {
    language::norm(raw)
}
struct Reader {
    manifest_hash: [u8; 32],
    identity: Identity,
    dictionary_hash: String,
    series: Vec<SeriesEdge>,
    _index: Index,
    strings: OwnedBytes,
    keys: OwnedBytes,
    rids: Option<OwnedBytes>,
    edges: OwnedBytes,
    ambiguity: OwnedBytes,
    aliases: TermDictionary,
    groups: TermDictionary,
    touched: TermDictionary,
    older: Vec<Arc<Reader>>,
}
#[derive(Clone, Default)]
pub struct WorkKbHandle(Option<Arc<Reader>>);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub(crate) recording_rid: Option<String>,
    segment: usize,
    offset: usize,
    pub key: Key,
    pub library: String,
    pub instance: String,
    pub entity_id: String,
    pub code: u8,
    pub confidence: u16,
}
impl Candidate {
    // Same relation tier and confidence band as the public WorkKb evidence.
    fn grade(&self) -> (u8, bool) {
        (layer(self.code), self.confidence < 950)
    }

    pub fn order(&self) -> (u8, std::cmp::Reverse<u16>, &str, &str) {
        (
            layer(self.code),
            std::cmp::Reverse(self.confidence),
            &self.key.id,
            &self.library,
        )
    }
}
fn sort_unique(out: &mut Vec<Candidate>) {
    out.sort_by(|a, b| a.order().cmp(&b.order()));
    // Series merge the same leading songs repeatedly. Borrow the sorted keys
    // for the decision pass instead of cloning two strings per song per merge.
    let mut unique = BTreeSet::new();
    let keep: Vec<_> = out
        .iter()
        .map(|a| unique.insert((&a.key.id, &a.library)))
        .collect();
    let mut keep = keep.into_iter();
    out.retain(|_| keep.next().unwrap());
}

pub(crate) fn valid_recording(id: &str) -> bool {
    let mut parts = id.rsplit(':');
    parts
        .next()
        .is_some_and(|last| last.bytes().any(|b| !matches!(b, b'0' | b'-')))
        && parts.all(|p| !p.is_empty())
        && !id.chars().any(|c| c.is_whitespace() || c.is_control())
}

pub const MAX_CANDIDATES: usize = 200;

// Preserve priority bands, sharing a series band between its works before
// taking any prefix. The result is independent of the requested page size.
fn share_series(rows: &mut [Candidate]) {
    for band in rows.chunk_by_mut(|a, b| a.grade() == b.grade()) {
        let mut counts = BTreeMap::new();
        let mut rounds = BTreeMap::new();
        for hit in band.iter() {
            let round = counts.entry(&hit.entity_id).or_insert(0);
            rounds.insert((hit.segment, hit.offset), *round);
            *round += 1;
        }
        band.sort_by_key(|hit| rounds[&(hit.segment, hit.offset)]);
    }
}

const CONTEXT_ONLY: u32 = u32::MAX - 2;
fn u32_at(bytes: &[u8], p: usize) -> Result<u32, Error> {
    Ok(u32::from_le_bytes(
        bytes
            .get(p..p + 4)
            .ok_or(Error::Corrupt)?
            .try_into()
            .map_err(|_| Error::Corrupt)?,
    ))
}
impl Reader {
    fn string_parts(&self, offset: usize) -> Result<(&str, &str), Error> {
        let text = |start: usize, len: usize| {
            std::str::from_utf8(self.strings.get(start..start + len).ok_or(Error::Corrupt)?)
                .map_err(|_| Error::Corrupt)
        };
        let header = u32_at(&self.strings, offset)?;
        if header & PREFIX_REF == 0 {
            return Ok(("", text(offset + 4, header as usize)?));
        }
        let anchor = (header & !PREFIX_REF) as usize;
        let len = u32_at(&self.strings, anchor)?;
        if len & PREFIX_REF != 0 || len < 24 || anchor + 4 + len as usize > offset {
            return Err(Error::Corrupt);
        }
        Ok((
            text(anchor + 4, len as usize - SUFFIX)?,
            text(offset + 4, SUFFIX)?,
        ))
    }
    fn string(&self, offset: u32) -> Result<String, Error> {
        let (prefix, tail) = self.string_parts(offset as usize)?;
        let mut value = String::with_capacity(prefix.len() + tail.len());
        value.push_str(prefix);
        value.push_str(tail);
        Ok(value)
    }
}
impl WorkKbHandle {
    pub fn disabled() -> Self {
        Self(None)
    }
    pub fn identity(&self) -> Option<&Identity> {
        self.0.as_ref().map(|r| &r.identity)
    }
    /// Only bindings can reach the base-song lookup. Newer layers get
    /// first use of the optional cache. Lookup still resolves tombstones.
    pub(crate) fn binding_keys(&self) -> impl Iterator<Item = Result<String, Error>> + '_ {
        self.0.iter().flat_map(|root| {
            std::iter::once(root.as_ref())
                .chain(root.older.iter().map(AsRef::as_ref))
                .flat_map(|reader| {
                    (0..reader.keys.len()).step_by(12).map(move |p| {
                        let key = Key {
                            kind: Kind::Song,
                            id: reader.string(u32_at(&reader.keys, p)?)?,
                        };
                        let library = reader.string(u32_at(&reader.keys, p + 4)?)?;
                        Ok(crate::index::pk(&key, &library))
                    })
                })
        })
    }
    pub(crate) fn verify(&self, candidate: &Candidate) -> Result<(), Error> {
        let latest = self.0.as_deref().ok_or(Error::Stale)?;
        let mut segments = std::iter::once(latest).chain(latest.older.iter().map(AsRef::as_ref));
        if candidate.segment > 0 {
            let pk = crate::index::pk(&candidate.key, &candidate.library);
            for newer in segments.by_ref().take(candidate.segment) {
                if io(newer.touched.get(&pk))?.is_some() {
                    return Err(Error::Stale);
                }
            }
        }
        let reader = segments.next().ok_or(Error::Corrupt)?;
        let mut actual = storage::candidate(reader, candidate.offset)?;
        actual.segment = candidate.segment;
        if &actual != candidate {
            return Err(Error::Corrupt);
        }
        Ok(())
    }
    pub fn open_readonly(path: &Path, expected: &Identity) -> Result<Self, Error> {
        Self::reopen(path, expected, None)
    }
    pub(crate) fn reopen(
        path: &Path,
        expected: &Identity,
        previous: Option<&Self>,
    ) -> Result<Self, Error> {
        language::keys("作品");
        if path.join("head.json").exists() {
            return storage::open_head(path, expected, previous);
        }
        Self::open_leaf(path, expected, previous)
    }
    fn open_leaf(path: &Path, expected: &Identity, previous: Option<&Self>) -> Result<Self, Error> {
        let verified = previous
            .and_then(|handle| handle.0.as_ref())
            .and_then(|root| {
                std::iter::once(root)
                    .chain(&root.older)
                    .find(|leaf| leaf.identity == *expected)
                    .map(|leaf| leaf.manifest_hash)
            });
        Self::load_leaf(path, expected, verified, false)
    }
    fn load_leaf(
        path: &Path,
        expected: &Identity,
        verified: Option<[u8; 32]>,
        remap: bool,
    ) -> Result<Self, Error> {
        storage::regular(&path.join("work-kb.json"))?;
        let bytes = io(fs::read(path.join("work-kb.json")))?;
        let manifest_hash = Sha256::digest(&bytes).into();
        let m: Manifest = serde_json::from_slice(&bytes).map_err(|_| Error::Corrupt)?;
        if m.format != FORMAT || &m.identity != expected {
            return Err(Error::Stale);
        }
        for required in [
            "strings.bin",
            "keys.bin",
            "edges.bin",
            "ambiguity.bin",
            "groups.fst",
            "aliases.fst",
            "touched.fst",
            "meta.json",
        ] {
            if !m.files.contains_key(required) {
                return Err(Error::Corrupt);
            }
        }
        for (name, hash) in &m.files {
            if !storage::safe_name(name) {
                return Err(Error::Corrupt);
            }
            storage::regular(&path.join(name))?;
            if digest(&path.join(name))? != *hash {
                return Err(Error::Corrupt);
            }
        }
        let dir = MmapDirectory::open(path).map_err(|_| Error::Corrupt)?;
        let bytes = |name: &str| {
            dir.open_read(Path::new(name))
                .map_err(|_| Error::Corrupt)?
                .read_bytes()
                .map_err(|_| Error::Corrupt)
        };
        let dict = |name: &str| {
            TermDictionary::open(dir.open_read(Path::new(name)).map_err(|_| Error::Corrupt)?)
                .map_err(|_| Error::Corrupt)
        };
        let index = Index::open(dir.clone()).map_err(|_| Error::Corrupt)?;
        if index.schema() != schema() {
            return Err(Error::Schema);
        }
        let reader = Reader {
            manifest_hash,
            identity: expected.clone(),
            dictionary_hash: m.dictionary_hash,
            series: m.series,
            _index: index,
            strings: bytes("strings.bin")?,
            keys: bytes("keys.bin")?,
            rids: m
                .files
                .contains_key("rids.bin")
                .then(|| bytes("rids.bin"))
                .transpose()?,
            edges: bytes("edges.bin")?,
            ambiguity: bytes("ambiguity.bin")?,
            aliases: dict("aliases.fst")?,
            groups: dict("groups.fst")?,
            touched: dict("touched.fst")?,
            older: vec![],
        };
        // File digests above are always checked. Reuse the structural scan
        // only for the exact manifest and bytes of a validated immutable leaf.
        if verified != Some(manifest_hash) {
            if remap {
                return Err(Error::Corrupt);
            }
            storage::validate(&reader)?;
            drop(reader);
            drop(dir);
            return Self::load_leaf(path, expected, Some(manifest_hash), true);
        }
        Ok(Self(Some(Arc::new(reader))))
    }
    /// The caller supplies the shared lane/request clock. Incomplete blocks are discarded.
    pub fn lookup(
        &self,
        query: &str,
        libraries: &[String],
        cancel: &dyn crate::QueryControl,
        check: impl Fn() -> Result<(), Error>,
    ) -> Result<Vec<Candidate>, Error> {
        self.lookup_filtered(
            query,
            libraries,
            &[],
            (cancel, MAX_CANDIDATES),
            check,
            |_| Ok(true),
        )
        .map(|(hits, _)| hits)
    }
    pub(crate) fn lookup_filtered(
        &self,
        query: &str,
        libraries: &[String],
        ids: &[String],
        (cancel, limit): (&dyn crate::QueryControl, usize),
        check: impl Fn() -> Result<(), Error>,
        mut eligible: impl FnMut(&str) -> Result<bool, Error>,
    ) -> Result<(Vec<Candidate>, bool), Error> {
        let Some(reader) = &self.0 else {
            return Ok((vec![], false));
        };
        let tick = || {
            check()?;
            if cancel.cancelled() {
                Err(Error::Deadline)
            } else {
                Ok(())
            }
        };
        tick()?;
        let whole = normalize(query);
        let (mut name, mut wanted) = intent(&whole);
        if wanted.is_some() {
            for key in language::keys_for(&whole, Some("und")) {
                tick()?;
                if io(reader.aliases.get(&key))?.is_some() {
                    name = whole;
                    wanted = None;
                    break;
                }
            }
        }
        if wanted.is_none() && name.is_ascii() {
            let parts = name.split_ascii_whitespace();
            if parts
                .clone()
                .all(|part| part.bytes().all(|byte| byte.is_ascii_alphanumeric()))
                && (parts.clone().map(str::len).sum::<usize>() <= 3
                    || parts.clone().all(|part| part.len() == 1))
            {
                return Ok((vec![], false));
            }
        }
        let keys = language::keys(&name);
        let unique_libraries = libraries.iter().collect::<BTreeSet<_>>();
        let mut out: Vec<Candidate> = vec![];
        let mut series = false;
        let segments: Vec<_> = std::iter::once(reader.as_ref())
            .chain(reader.older.iter().map(AsRef::as_ref))
            .collect();
        for (segment_no, reader) in segments.iter().enumerate() {
            let mut entities = BTreeSet::new();
            for key in &keys {
                // A Han typo sharing a pronunciation is not an exact name match.
                if name.chars().any(|c| ('一'..='鿿').contains(&c)) && key.is_ascii() {
                    continue;
                }
                tick()?;
                if let Some(alias) = io(reader.aliases.get(key))? {
                    let mut start = alias.postings_range.start;
                    if u32_at(&reader.ambiguity, start)? == CONTEXT_ONLY {
                        if wanted.is_none() {
                            return Ok((vec![], false));
                        }
                        start += 4;
                    }
                    let reviewed = u32_at(&reader.ambiguity, start)? == u32::MAX - 1;
                    if alias.postings_range.end != start + 4 && !reviewed {
                        return Ok((vec![], false));
                    }
                    if reviewed && explicit_season(&name) {
                        return Ok((vec![], false));
                    }
                    let mut matched = BTreeSet::new();
                    for p in
                        (start + if reviewed { 4 } else { 0 }..alias.postings_range.end).step_by(4)
                    {
                        let entity = u32_at(&reader.ambiguity, p)?;
                        if entity == u32::MAX {
                            return Ok((vec![], false));
                        }
                        matched.insert(entity);
                    }
                    if !entities.is_empty() && entities != matched {
                        return Ok((vec![], false));
                    }
                    entities = matched;
                }
            }
            series |= entities.len() > 1;
            for entity in entities {
                for &library in &unique_libraries {
                    tick()?;
                    let prefix = term(entity, library);
                    for c in [0, 1, 2, 3, 4, 5, 16, 17, 18, 19, 20] {
                        if wanted.is_some_and(|w| w != c) {
                            continue;
                        }
                        let Some(range) = io(reader.groups.get(format!("{prefix}:{c:02}")))? else {
                            continue;
                        };
                        for start in
                            (range.postings_range.start..range.postings_range.end).step_by(12 * 32)
                        {
                            tick()?;
                            for p in
                                (start..(start + 12 * 32).min(range.postings_range.end)).step_by(12)
                            {
                                let mut candidate = storage::candidate(reader, p)?;
                                candidate.segment = segment_no;
                                if u32_at(&reader.edges, p + 4)? != entity
                                    || candidate.code != c
                                    || &candidate.library != library
                                {
                                    return Err(Error::Corrupt);
                                }
                                if !ids.is_empty() && !ids.contains(&candidate.key.id) {
                                    continue;
                                }
                                let pk = crate::index::pk(&candidate.key, &candidate.library);
                                let mut replaced = false;
                                for newer in &segments[..segment_no] {
                                    if io(newer.touched.get(&pk))?.is_some() {
                                        replaced = true;
                                        break;
                                    }
                                }
                                if !replaced && eligible(&pk)? {
                                    out.push(candidate);
                                }
                            }
                            tick()?;
                        }
                    }
                }
            }
        }
        tick()?;
        sort_unique(&mut out);
        if series {
            share_series(&mut out);
        }
        tick()?;
        // Each unbound physical key has a unique ordinal after sort_unique.
        // Disjoint namespaces avoid collisions with opaque recording IDs.
        let groups: Vec<_> = out
            .iter()
            .enumerate()
            .map(|(i, c)| match &c.recording_rid {
                Some(id) => format!("known:{id}"),
                None => format!("unknown:file{i}"),
            })
            .collect();
        let ranked: Vec<_> = out
            .iter()
            .zip(&groups)
            .map(|(c, id)| (id.as_str(), c.code == 3))
            .collect();
        let limit = limit.clamp(1, MAX_CANDIDATES);
        let order = cancel.page(&ranked, limit)?;
        tick()?;
        let hits = order
            .into_iter()
            .map(|i| out.get(i).cloned().ok_or(Error::Invalid))
            .collect::<Result<_, _>>()?;
        Ok((hits, out.len() > limit))
    }
}
fn intent(q: &str) -> (String, Option<u8>) {
    for (tag, code) in [
        ("作曲", 16),
        ("作词", 17),
        ("作詞", 17),
        ("编曲", 18),
        ("編曲", 18),
        ("指挥", 19),
        ("指揮", 19),
        ("片头曲", 0),
        ("片頭曲", 0),
        ("片尾曲", 1),
        ("插曲", 3),
        ("原声", 2),
        ("原聲", 2),
        ("op", 0),
        ("ed", 1),
        ("ost", 2),
        ("composer", 16),
        ("lyricist", 17),
        ("arranger", 18),
        ("conductor", 19),
        ("soundtrack", 2),
        ("theme", 4),
    ] {
        if let Some(s) = q.strip_suffix(tag).or_else(|| q.strip_prefix(tag)) {
            if tag.is_ascii() && !s.starts_with(' ') && !s.ends_with(' ') {
                continue;
            }
            if !s.trim().is_empty() {
                return (s.trim().into(), Some(code));
            }
        }
    }
    (q.into(), None)
}
pub mod compatibility;
