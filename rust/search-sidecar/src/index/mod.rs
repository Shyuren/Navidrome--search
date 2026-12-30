//! Builds immutable Tantivy generations. The caller owns storage and publication.
use crate::{analysis::*, wire::*};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use tantivy::{
    schema::*,
    tokenizer::{PreTokenizedString, Token},
    Index, TantivyDocument,
};

pub fn kind(k: Kind) -> &'static str {
    match k {
        Kind::Song => "song",
        Kind::Artist => "artist",
        Kind::Album => "album",
    }
}
pub fn pk(k: &Key, lib: &str) -> String {
    [kind(k.kind), &k.id, lib]
        .iter()
        .map(|s| format!("{}:{s}", s.len()))
        .collect()
}
pub fn schema() -> Schema {
    let mut b = Schema::builder();
    for name in [
        "pk",
        "kind",
        "library",
        "id",
        "instance",
        "relation",
        "entity",
        "dependent",
        "owner_term",
        "mbid",
        "isrc",
        "genre",
    ] {
        b.add_text_field(name, STRING);
    }
    for name in ["year", "duration_ms", "version", "roles"] {
        b.add_u64_field(name, FAST);
    }
    for name in [
        "literal", "compact", "han", "pinyin", "syllable", "initial", "phonetic", "tri", "alias",
        "related", "prefix", "short",
    ] {
        b.add_text_field(name, TEXT);
    }
    b.add_bytes_field("record", STORED);
    b.build()
}
pub fn schema_hash(alias_revision: &str) -> String {
    let mut h = Sha256::new();
    h.update(b"analysis-v1:unique-alias-v1:retrieval-v1:");
    h.update(serde_json::to_vec(&schema()).unwrap());
    h.update(DATA);
    h.update(alias_revision);
    format!("{:x}", h.finalize())
}
#[derive(Serialize, Deserialize)]
pub(crate) struct Record {
    pub doc: Doc,
    pub name: Analysis,
    pub aliases: Vec<Analysis>,
    pub related: Vec<(usize, String, Vec<String>)>,
}
fn push(d: &mut TantivyDocument, f: Field, values: impl IntoIterator<Item = String>) {
    let mut text = String::new();
    let mut tokens = vec![];
    for value in values {
        if value.is_empty() {
            continue;
        }
        let offset_from = text.len();
        text.push_str(&value);
        tokens.push(Token {
            offset_from,
            offset_to: text.len(),
            position: tokens.len(),
            text: value,
            position_length: 1,
        });
        text.push(' ');
    }
    if !tokens.is_empty() {
        d.add_pre_tokenized_text(f, PreTokenizedString { text, tokens })
    }
}
fn keys(a: &Analysis) -> Vec<String> {
    a.forms
        .iter()
        .map(|(_, s)| s.clone())
        .chain([
            short(&compact(&a.syllables.concat())),
            short(&compact(&a.initials)),
        ])
        .collect()
}
fn prefixes(s: &str) -> impl Iterator<Item = String> + '_ {
    s.char_indices()
        .skip(1)
        .take(63)
        .map(|(i, _)| s[..i].to_owned())
}
fn index_name(d: &mut TantivyDocument, s: &Schema, a: &Analysis) {
    let mut add = |name: &str, v: Vec<String>| push(d, s.get_field(name).unwrap(), v);
    add(
        "literal",
        a.forms
            .iter()
            .filter(|(k, _)| {
                matches!(
                    k.as_str(),
                    "original" | "simplified" | "traditional" | "segmented"
                )
            })
            .map(|(_, v)| v.clone())
            .collect(),
    );
    let c = short(&compact(&a.simple));
    let py = short(&compact(&a.syllables.concat()));
    add("compact", vec![c.clone()]);
    add("han", a.segments.iter().map(|v| short(v)).collect());
    add("pinyin", vec![py.clone()]);
    add("syllable", a.syllables.iter().take(64).cloned().collect());
    add("initial", vec![short(&compact(&a.initials))]);
    add(
        "phonetic",
        a.syllables.iter().take(64).flat_map(|s| fuzzy(s)).collect(),
    );
    add("tri", a.tri.iter().take(62).cloned().collect());
    add("prefix", prefixes(&c).chain(prefixes(&py)).collect());
    add("short", c.chars().map(|c| c.to_string()).collect());
}
fn valid_edge(k: Kind, e: &Edge) -> bool {
    match e.role {
        EdgeRole::Album => k == Kind::Song && e.to.kind == Kind::Album,
        _ => k != Kind::Artist && e.to.kind == Kind::Artist,
    }
}
pub fn build(index: &Index, docs: Vec<Doc>) -> Result<(), Error> {
    let s = index.schema();
    if s != schema()
        || !index
            .searchable_segment_ids()
            .map_err(|_| Error::Corrupt)?
            .is_empty()
    {
        return Err(Error::Schema);
    }
    update(index, docs, &[], &[], None)
}
pub(crate) fn update(
    index: &Index,
    mut docs: Vec<Doc>,
    context: &[Doc],
    remove: &[String],
    payload: Option<&str>,
) -> Result<(), Error> {
    let s = index.schema();
    // Canonical insertion order is also the tie break for the bounded BM25 heap.
    docs.sort_unstable_by(|a, b| {
        (&a.key.id, kind(a.key.kind), &a.library).cmp(&(&b.key.id, kind(b.key.kind), &b.library))
    });
    if docs
        .windows(2)
        .any(|w| w[0].key == w[1].key && w[0].library == w[1].library)
    {
        return Err(Error::Conflict);
    }
    // Keep the join side only. Songs never serve as an edge target.
    let mut owners = HashMap::new();
    let kinds: HashSet<_> = docs
        .iter()
        .chain(context)
        .filter(|d| !d.aliases.is_empty())
        .map(|d| d.key.kind)
        .collect();
    for d in docs
        .iter()
        .chain(context)
        .filter(|d| kinds.contains(&d.key.kind))
    {
        for name in std::iter::once(&d.name).chain(&d.aliases) {
            let key = (d.key.kind, normalized(name));
            owners
                .entry(key)
                .and_modify(|id: &mut Option<String>| {
                    if id.as_ref() != Some(&d.key.id) {
                        *id = None
                    }
                })
                .or_insert_with(|| Some(d.key.id.clone()));
        }
    }
    let bind = |d: &Doc| {
        let mut seen = HashSet::new();
        let unique = |key: String| {
            owners.get(&(d.key.kind, key)).and_then(Option::as_ref) == Some(&d.key.id)
        };
        if d.aliases.is_empty() || !unique(normalized(&d.name)) {
            return vec![];
        }
        d.aliases
            .iter()
            .map(|n| analyze(n))
            .filter(|a| unique(a.original.clone()) && seen.insert(a.original.clone()))
            .collect::<Vec<_>>()
    };
    let names: HashMap<_, _> = docs
        .iter()
        .chain(context)
        .filter(|d| d.key.kind != Kind::Song)
        .map(|d| {
            (
                pk(&d.key, &d.library),
                (&d.instance, analyze(&d.name), bind(d)),
            )
        })
        .collect();
    let mut writer = index
        .writer_with_num_threads::<TantivyDocument>(1, 32_000_000)
        .map_err(|_| Error::Unready)?;
    for key in remove {
        writer.delete_term(tantivy::Term::from_field_text(
            s.get_field("pk").unwrap(),
            key,
        ));
    }
    for doc in &docs {
        let (name, aliases) = names
            .get(&pk(&doc.key, &doc.library))
            .map(|(_, name, aliases)| (name.clone(), aliases.clone()))
            .unwrap_or_else(|| (analyze(&doc.name), bind(doc)));
        let d = encode(&s, doc, name, aliases, |key, library| {
            Ok(names
                .get(&pk(key, library))
                .map(|(instance, name, aliases)| {
                    ((*instance).clone(), name.clone(), aliases.clone())
                }))
        })?;
        writer.add_document(d).map_err(|_| Error::Corrupt)?;
    }
    let mut commit = writer.prepare_commit().map_err(|_| Error::Corrupt)?;
    if let Some(tag) = payload {
        commit.set_payload(tag);
    }
    commit.commit().map_err(|_| Error::Corrupt)?;
    writer.wait_merging_threads().map_err(|_| Error::Corrupt)?;
    Ok(())
}

type Joined = (String, Analysis, Vec<Analysis>);
fn encode(
    s: &Schema,
    doc: &Doc,
    name: Analysis,
    aliases: Vec<Analysis>,
    mut lookup: impl FnMut(&Key, &str) -> Result<Option<Joined>, Error>,
) -> Result<TantivyDocument, Error> {
    let key = pk(&doc.key, &doc.library);
    let mut d = TantivyDocument::new();
    let f = |n| s.get_field(n).unwrap();
    for (n, v) in [
        ("pk", key.as_str()),
        ("kind", kind(doc.key.kind)),
        ("library", &doc.library),
        ("id", &doc.key.id),
        ("instance", &doc.instance),
    ] {
        d.add_text(f(n), v)
    }
    for (n, v) in [("mbid", &doc.mbid), ("isrc", &doc.isrc)] {
        if let Some(v) = v {
            d.add_text(f(n), v)
        }
    }
    d.add_text(f("entity"), pk(&doc.key, ""));
    for name in owner_terms(doc) {
        d.add_text(f("owner_term"), name);
    }
    for g in &doc.genres {
        d.add_text(f("genre"), g)
    }
    if let Some(v) = doc.year {
        d.add_u64(f("year"), v)
    }
    if let Some(v) = doc.duration_ms {
        d.add_u64(f("duration_ms"), v)
    }
    d.add_u64(f("version"), doc.version as u64);
    let mut roles = 0;
    let mut related = vec![];
    for (i, e) in doc.edges.iter().enumerate() {
        let target = pk(&e.to, &doc.library);
        d.add_text(f("dependent"), &target);
        d.add_text(
            f("relation"),
            format!("{}:{}{}", e.relation.len(), e.relation, target),
        );
        roles |= 1 << e.role as u64;
        if !valid_edge(doc.key.kind, e) {
            continue;
        }
        if let Some((instance, a, bound)) = lookup(&e.to, &doc.library)? {
            if instance != doc.instance {
                continue;
            }
            push(
                &mut d,
                f("related"),
                keys(&a).into_iter().chain(bound.iter().flat_map(keys)),
            );
            related.push((
                i,
                a.original.clone(),
                bound.iter().map(|v| v.original.clone()).collect(),
            ));
        }
    }
    d.add_u64(f("roles"), roles);
    index_name(&mut d, s, &name);
    for alias in &aliases {
        let c = short(&compact(&alias.simple));
        push(
            &mut d,
            f("alias"),
            keys(alias).into_iter().chain(prefixes(&c)),
        );
    }
    let record = Record {
        doc: doc.clone(),
        name,
        aliases,
        related,
    };
    d.add_bytes(
        f("record"),
        &serde_json::to_vec(&record).map_err(|_| Error::Schema)?,
    );
    Ok(d)
}
use rusqlite::{params, Connection};
fn sql_error(_: rusqlite::Error) -> Error {
    Error::Corrupt
}

pub(crate) struct Spool(Connection);
impl Spool {
    pub(crate) fn new() -> Result<Self, Error> {
        let db = crate::store::scratch()?;
        db.execute_batch("CREATE TABLE docs(id TEXT,kind TEXT,lib TEXT,instance TEXT,body BLOB,aliases INTEGER,PRIMARY KEY(id,kind,lib)) WITHOUT ROWID;
            CREATE TABLE owners(kind TEXT,name TEXT,id TEXT,PRIMARY KEY(kind,name)) WITHOUT ROWID;").map_err(sql_error)?;
        Ok(Self(db))
    }
    pub(crate) fn insert(&self, doc: &Doc) -> Result<(), Error> {
        let mut insert = self
            .0
            .prepare_cached("INSERT INTO docs VALUES(?,?,?,?,?,?)")
            .map_err(sql_error)?;
        insert
            .execute(params![
                doc.key.id,
                kind(doc.key.kind),
                doc.library,
                doc.instance,
                serde_json::to_vec(doc).map_err(|_| Error::Schema)?,
                !doc.aliases.is_empty()
            ])
            .map_err(|err| {
                if err.sqlite_error_code() == Some(rusqlite::ErrorCode::ConstraintViolation) {
                    Error::Conflict
                } else {
                    Error::Corrupt
                }
            })?;
        Ok(())
    }
    pub(crate) fn remove(&self, key: &Key, instance: &str) -> Result<(), Error> {
        self.0
            .prepare_cached("DELETE FROM docs WHERE id=?1 AND kind=?2 AND (?3='' OR instance=?3)")
            .map_err(sql_error)?
            .execute(params![key.id, kind(key.kind), instance])
            .map_err(sql_error)?;
        Ok(())
    }
    pub(crate) fn visit(
        &self,
        mut visit: impl FnMut(Doc) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let mut query = self
            .0
            .prepare("SELECT body FROM docs ORDER BY id,kind,lib")
            .map_err(sql_error)?;
        let mut rows = query.query([]).map_err(sql_error)?;
        while let Some(row) = rows.next().map_err(sql_error)? {
            visit(
                serde_json::from_slice(
                    row.get_ref(0)
                        .map_err(sql_error)?
                        .as_blob()
                        .map_err(|_| Error::Corrupt)?,
                )
                .map_err(|_| Error::Corrupt)?,
            )?;
        }
        Ok(())
    }
    pub(crate) fn validate(&self, expected: &[u64]) -> Result<(), Error> {
        let mut counts = [0u64; 3];
        let mut select = self
            .0
            .prepare("SELECT DISTINCT kind FROM docs WHERE aliases")
            .map_err(sql_error)?;
        let kinds = select
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sql_error)?
            .collect::<Result<HashSet<_>, _>>()
            .map_err(sql_error)?;
        let mut owner=self.0.prepare("INSERT INTO owners VALUES(?,?,?) ON CONFLICT(kind,name) DO UPDATE SET id=NULL WHERE id<>excluded.id").map_err(sql_error)?;
        let mut exists = self
            .0
            .prepare("SELECT 1 FROM docs WHERE id=? AND kind=? AND lib=?")
            .map_err(sql_error)?;
        self.visit(|doc| {
            counts[doc.key.kind as usize] += 1;
            for edge in &doc.edges {
                if !exists
                    .exists(params![edge.to.id, kind(edge.to.kind), doc.library])
                    .map_err(sql_error)?
                {
                    return Err(Error::Conflict);
                }
            }
            if kinds.contains(kind(doc.key.kind)) {
                for name in std::iter::once(&doc.name).chain(&doc.aliases) {
                    owner
                        .execute(params![kind(doc.key.kind), normalized(name), doc.key.id])
                        .map_err(sql_error)?;
                }
            }
            Ok(())
        })?;
        if counts != expected {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    fn bind(&self, doc: &Doc) -> Result<Vec<Analysis>, Error> {
        if doc.aliases.is_empty() {
            return Ok(vec![]);
        }
        let mut query = self
            .0
            .prepare_cached("SELECT 1 FROM owners WHERE kind=? AND name=? AND id=?")
            .map_err(sql_error)?;
        let mut unique = |name: &str| {
            query
                .exists(params![kind(doc.key.kind), name, doc.key.id])
                .map_err(sql_error)
        };
        let mut aliases = vec![];
        if unique(&normalized(&doc.name))? {
            let mut seen = HashSet::new();
            for alias in &doc.aliases {
                let analysis = analyze(alias);
                if unique(&analysis.original)? && seen.insert(analysis.original.clone()) {
                    aliases.push(analysis)
                }
            }
        }
        Ok(aliases)
    }
    pub(crate) fn build(&self, path: &Path) -> Result<(), Error> {
        let index = Index::create_in_dir(path, schema()).map_err(|_| Error::Corrupt)?;
        let schema = index.schema();
        let mut writer = index
            .writer_with_num_threads(1, 64 * 1024 * 1024)
            .map_err(|_| Error::Unready)?;
        let mut cache = HashMap::<String, Joined>::new();
        let mut target = self
            .0
            .prepare("SELECT body FROM docs WHERE id=? AND kind=? AND lib=?")
            .map_err(sql_error)?;
        self.visit(|doc| {
            let encoded = encode(
                &schema,
                &doc,
                analyze(&doc.name),
                self.bind(&doc)?,
                |key, library| {
                    let primary = pk(key, library);
                    if let Some(value) = cache.get(&primary) {
                        return Ok(Some(value.clone()));
                    }
                    let bytes: Vec<u8> = target
                        .query_row(params![key.id, kind(key.kind), library], |row| row.get(0))
                        .map_err(sql_error)?;
                    let related: Doc =
                        serde_json::from_slice(&bytes).map_err(|_| Error::Corrupt)?;
                    let value = (
                        related.instance.clone(),
                        analyze(&related.name),
                        self.bind(&related)?,
                    );
                    if cache.len() >= 128 {
                        cache.clear()
                    }
                    cache.insert(primary, value.clone());
                    Ok(Some(value))
                },
            )?;
            writer.add_document(encoded).map_err(|_| Error::Corrupt)?;
            Ok(())
        })?;
        writer.commit().map_err(|_| Error::Corrupt)?;
        writer.wait_merging_threads().map_err(|_| Error::Corrupt)?;
        sync_index(path)
    }
}

use std::path::Path;
mod store_directory;
mod verified_files;
use store_directory::StoreDirectory;
pub(crate) use verified_files::VerifiedFiles;

pub fn build_on_disk(path: &Path, docs: Vec<Doc>) -> Result<Index, Error> {
    std::fs::create_dir(path).map_err(|_| Error::Conflict)?;
    let dir = StoreDirectory::open(path).map_err(|_| Error::Unready)?;
    let idx = Index::create(dir, schema(), Default::default()).map_err(|_| Error::Unready)?;
    build(&idx, docs)?;
    sync_index(path)?;
    Ok(idx)
}
pub(crate) fn sync_index(path: &Path) -> Result<(), Error> {
    let sync = || -> std::io::Result<()> {
        for entry in std::fs::read_dir(path)? {
            let e = entry?;
            if !e.file_type()?.is_file() {
                return Err(std::io::ErrorKind::InvalidData.into());
            }
            std::fs::File::open(e.path())?.sync_all()?;
        }
        std::fs::File::open(path)?.sync_all()
    };
    sync().map_err(|_| Error::Corrupt)
}
pub fn open_mmap(path: &Path) -> Result<Index, Error> {
    let dir = StoreDirectory::open(path).map_err(|_| Error::Corrupt)?;
    open_directory(dir)
}
fn open_directory(dir: StoreDirectory) -> Result<Index, Error> {
    let idx = Index::open(dir).map_err(|_| Error::Corrupt)?;
    if idx.schema() != schema() {
        return Err(Error::Schema);
    }
    Ok(idx)
}
pub(crate) fn documents(idx: &Index) -> Result<Vec<Doc>, Error> {
    let mut docs = Vec::new();
    visit_documents(idx, |d| {
        docs.push(d);
        Ok(())
    })
    .map_err(|_| Error::Corrupt)?;
    Ok(docs)
}
#[derive(Clone, Copy, Debug)]
pub enum DocumentError {
    Reader,
    Segment,
    Record,
    Decode,
    Rejected,
}
// The schema has a single stored bytes field. Avoid constructing and copying
// a general-purpose TantivyDocument for every row in a recovery scan.
struct StoredRecord(Option<(Field, Vec<u8>)>);
impl tantivy::schema::document::DocumentDeserialize for StoredRecord {
    fn deserialize<'de, D: tantivy::schema::document::DocumentDeserializer<'de>>(
        mut decoder: D,
    ) -> Result<Self, tantivy::schema::document::DeserializeError> {
        let row = decoder.next_field::<Vec<u8>>()?;
        if decoder.next_field::<Vec<u8>>()?.is_some() {
            return Ok(Self(None));
        }
        Ok(Self(row))
    }
}

pub(crate) fn visit_documents(
    idx: &Index,
    mut visit: impl FnMut(Doc) -> Result<(), DocumentError>,
) -> Result<(), DocumentError> {
    let reader = idx
        .reader_builder()
        .reload_policy(tantivy::ReloadPolicy::Manual)
        .try_into()
        .map_err(|_| DocumentError::Reader)?;
    let searcher = reader.searcher();
    let field = idx
        .schema()
        .get_field("record")
        .map_err(|_| DocumentError::Reader)?;
    for segment in searcher.segment_readers() {
        let store = segment
            .get_store_reader(0)
            .map_err(|_| DocumentError::Segment)?;
        // Decode each store block once, preserving the segment deletion mask.
        for row in store.iter::<StoredRecord>(segment.alive_bitset()) {
            let row = row.map_err(|_| DocumentError::Segment)?;
            #[derive(Deserialize)]
            struct Stored {
                doc: Doc,
            }
            let (_, bytes) = row
                .0
                .filter(|(key, _)| *key == field)
                .ok_or(DocumentError::Record)?;
            visit(
                serde_json::from_slice::<Stored>(&bytes)
                    .map_err(|_| DocumentError::Decode)?
                    .doc,
            )?;
        }
    }
    Ok(())
}
/// Exact live terms copied from the admitted reader. Keep a compact sorted
/// table per segment, so the submission fence does not fault in postings or
/// dictionaries after cold recovery. No hash or probabilistic membership.
pub(crate) struct EntityPostings(Vec<EntitySegment>);
#[derive(Default)]
struct EntitySegment {
    bytes: Vec<u8>,
    ends: Vec<u32>,
}
impl EntitySegment {
    fn insert(&mut self, key: &[u8]) -> Result<(), Error> {
        let end = self.bytes.len().checked_add(key.len()).ok_or(Error::Size)?;
        self.ends.push(u32::try_from(end).map_err(|_| Error::Size)?);
        self.bytes.extend_from_slice(key);
        Ok(())
    }

    fn contains(&self, key: &[u8]) -> bool {
        let (mut start, mut end) = (0, self.ends.len());
        while start < end {
            let mid = start + (end - start) / 2;
            let offset = if mid == 0 {
                0
            } else {
                self.ends[mid - 1] as usize
            };
            let item = &self.bytes[offset..self.ends[mid] as usize];
            match item.cmp(key) {
                std::cmp::Ordering::Less => start = mid + 1,
                std::cmp::Ordering::Greater => end = mid,
                std::cmp::Ordering::Equal => return true,
            }
        }
        false
    }
}
impl EntityPostings {
    pub(crate) fn open(searcher: &tantivy::Searcher) -> Result<Self, Error> {
        use tantivy::{DocSet, TERMINATED};

        let field = searcher
            .schema()
            .get_field("entity")
            .map_err(|_| Error::Schema)?;
        let segments = searcher
            .segment_readers()
            .iter()
            .map(|segment| {
                let reader = segment.inverted_index(field).map_err(|_| Error::Corrupt)?;
                let mut terms = reader.terms().stream().map_err(|_| Error::Corrupt)?;
                let mut live = EntitySegment::default();
                while let Some((key, info)) = terms.next() {
                    if info.doc_freq == 0 {
                        continue;
                    }
                    if let Some(alive) = segment.alive_bitset() {
                        let mut postings = reader
                            .read_postings_from_terminfo(info, IndexRecordOption::Basic)
                            .map_err(|_| Error::Corrupt)?;
                        while postings.doc() != TERMINATED && !alive.is_alive(postings.doc()) {
                            postings.advance();
                        }
                        if postings.doc() == TERMINATED {
                            continue;
                        }
                    }
                    live.insert(key)?;
                }
                Ok(live)
            })
            .collect::<Result<_, Error>>()?;
        Ok(Self(segments))
    }

    pub(crate) fn contains(&self, refs: &[Key]) -> bool {
        refs.iter().all(|key| {
            let term = pk(key, "");
            self.0
                .iter()
                .any(|segment| segment.contains(term.as_bytes()))
        })
    }
}

// Reverse terms let a delta load only the affected records and the context
// needed to reproduce full-build joins and unique alias binding.
fn owner_terms(row: &Doc) -> impl Iterator<Item = String> + '_ {
    std::iter::once(&row.name)
        .chain(&row.aliases)
        .map(|name| format!("{}:{}", kind(row.key.kind), normalized(name)))
}
pub(crate) struct Projection {
    pub rows: Vec<Doc>,
    pub remove: Vec<String>,
    pub context: Vec<Doc>,
    pub count: u64,
}
pub(crate) fn projection(idx: &Index, delta: &Delta) -> Result<Projection, Error> {
    use tantivy::{collector::DocSetCollector, query::TermSetQuery};
    let reader = idx.reader().map_err(|_| Error::Corrupt)?;
    let searcher = reader.searcher();
    let schema = idx.schema();
    let field = schema.get_field("record").map_err(|_| Error::Schema)?;
    let lookup = |name: &str, keys: Vec<String>| -> Result<Vec<Doc>, Error> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let f = schema.get_field(name).map_err(|_| Error::Schema)?;
        let q = TermSetQuery::new(keys.iter().map(|k| tantivy::Term::from_field_text(f, k)));
        let matches = searcher
            .search(&q, &DocSetCollector)
            .map_err(|_| Error::Corrupt)?;
        matches
            .into_iter()
            .map(|addr| {
                let row = searcher
                    .doc::<TantivyDocument>(addr)
                    .map_err(|_| Error::Corrupt)?;
                let bytes = row
                    .get_first(field)
                    .and_then(|v| v.as_bytes())
                    .ok_or(Error::Corrupt)?;
                #[derive(Deserialize)]
                struct Stored {
                    doc: Doc,
                }
                Ok(serde_json::from_slice::<Stored>(bytes)
                    .map_err(|_| Error::Corrupt)?
                    .doc)
            })
            .collect()
    };
    let mut latest = HashMap::new();
    for e in &delta.events {
        latest.insert(pk(&e.key, ""), e);
    }
    let touched = |d: &Doc| latest.contains_key(&pk(&d.key, ""));
    let key = |d: &Doc| pk(&d.key, &d.library);
    let old = lookup("entity", latest.keys().cloned().collect())?;
    let mut rows: Vec<_> = latest
        .values()
        .flat_map(|e| e.doc.iter().flatten().cloned())
        .collect();
    let count = searcher.num_docs() - old.len() as u64 + rows.len() as u64;
    let mut remove: HashSet<_> = old.iter().map(key).collect();
    let names = old.iter().chain(&rows).flat_map(owner_terms).collect();
    // A name collision can bind or unbind an alias on an otherwise untouched row.
    for row in lookup("owner_term", names)? {
        if !row.aliases.is_empty() && !touched(&row) && remove.insert(key(&row)) {
            rows.push(row)
        }
    }
    for row in lookup(
        "dependent",
        remove.iter().cloned().chain(rows.iter().map(key)).collect(),
    )? {
        if !touched(&row) && remove.insert(key(&row)) {
            rows.push(row)
        }
    }
    let targets = rows
        .iter()
        .flat_map(|d| d.edges.iter().map(|e| pk(&e.to, &d.library)))
        .collect();
    let mut context: HashMap<_, _> = lookup("pk", targets)?
        .into_iter()
        .filter(|d| !touched(d) && !remove.contains(&key(d)))
        .map(|d| (key(&d), d))
        .collect();
    let names = rows
        .iter()
        .chain(context.values())
        .filter(|d| !d.aliases.is_empty())
        .flat_map(owner_terms)
        .collect();
    for d in lookup("owner_term", names)? {
        if !touched(&d) && !remove.contains(&key(&d)) {
            context.insert(key(&d), d);
        }
    }
    Ok(Projection {
        rows,
        remove: remove.into_iter().collect(),
        context: context.into_values().collect(),
        count,
    })
}
