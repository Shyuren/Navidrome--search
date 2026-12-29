use super::*;
use std::fs::OpenOptions;

#[derive(Serialize, Deserialize)]
struct Head {
    identity: Identity,
    base: Identity,
    segments: Vec<(String, Identity)>,
}
pub(super) fn safe_name(name: &str) -> bool {
    !name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\\'])
}
pub(super) fn regular(path: &Path) -> Result<(), Error> {
    if !io(fs::symlink_metadata(path))?.file_type().is_file() {
        return Err(Error::Corrupt);
    }
    Ok(())
}
pub(super) fn sync_dir(path: &Path) -> Result<(), Error> {
    for entry in io(fs::read_dir(path))? {
        let entry = io(entry)?;
        if io(entry.file_type())?.is_file() {
            io(io(fs::File::open(entry.path()))?.sync_all())?;
        }
    }
    io(io(fs::File::open(path))?.sync_all())
}
fn head(path: &Path) -> Result<Head, Error> {
    regular(&path.join("head.json"))?;
    serde_json::from_slice(&io(fs::read(path.join("head.json")))?).map_err(|_| Error::Corrupt)
}
pub(super) fn open_head(
    path: &Path,
    expected: &Identity,
    prior: Option<&WorkKbHandle>,
) -> Result<WorkKbHandle, Error> {
    let h = head(path)?;
    if &h.identity != expected || h.segments.is_empty() || h.segments.len() > 32 {
        return Err(Error::Stale);
    }
    let mut readers = vec![];
    let mut previous = &h.base;
    let mut names = BTreeSet::new();
    for (name, id) in &h.segments {
        if !names.insert(name)
            || id.generation != previous.generation
            || id.instance != previous.instance
            || id.kb_version != previous.kb_version
            || id.dictionary_version != previous.dictionary_version
            || id.revision <= previous.revision
            || id.sequence <= previous.sequence
        {
            return Err(Error::Corrupt);
        }
        previous = id;
    }
    if previous != expected {
        return Err(Error::Corrupt);
    }
    for (name, identity) in h.segments.iter().rev() {
        if !safe_name(name)
            || io(fs::symlink_metadata(path.join(name)))?
                .file_type()
                .is_symlink()
        {
            return Err(Error::Corrupt);
        }
        readers.push(
            WorkKbHandle::open_leaf(&path.join(name), identity, prior)?
                .0
                .unwrap(),
        );
    }
    readers.push(WorkKbHandle::open_leaf(path, &h.base, prior)?.0.unwrap());
    let mut latest = Arc::try_unwrap(readers.remove(0)).map_err(|_| Error::Corrupt)?;
    if readers.iter().any(|reader| {
        reader.dictionary_hash != latest.dictionary_hash || reader.series != latest.series
    }) {
        return Err(Error::Corrupt);
    }
    latest.older = readers;
    if latest.identity != *expected {
        return Err(Error::Corrupt);
    }
    Ok(WorkKbHandle(Some(Arc::new(latest))))
}
/// Append a private immutable segment; the head rename is the commit point.
/// Every put (including an empty binding) supersedes all older bindings for that key.
/// At 32 segments the caller must compact before appending again.
pub fn append_delta(
    path: &Path,
    expected: &Identity,
    next: &Identity,
    puts: &[BindingRow],
    deletes: &[(Key, String)],
    aliases: &[Alias],
) -> Result<(), Error> {
    append_checked(path, expected, next, puts, deletes, aliases, None)
}
pub(crate) fn append_checked(
    path: &Path,
    expected: &Identity,
    next: &Identity,
    puts: &[BindingRow],
    deletes: &[(Key, String)],
    aliases: &[Alias],
    prior: Option<&WorkKbHandle>,
) -> Result<(), Error> {
    let _writer = WriterLock::acquire(path)?;
    let current = WorkKbHandle::reopen(path, expected, prior)?;
    let reader = current.0.as_ref().ok_or(Error::Invalid)?;
    if next.generation != expected.generation
        || reader.dictionary_hash != dictionary_hash(aliases)?
        || next.instance != expected.instance
        || next.kb_version != expected.kb_version
        || next.dictionary_version != expected.dictionary_version
        || next.revision <= expected.revision
        || next.sequence <= expected.sequence
    {
        return Err(Error::Stale);
    }
    let mut h = if path.join("head.json").exists() {
        head(path)?
    } else {
        Head {
            identity: expected.clone(),
            base: expected.clone(),
            segments: vec![],
        }
    };
    if h.segments.len() >= 32 {
        return Err(Error::Conflict);
    }
    let mut rows = puts.to_vec();
    for (key, library) in deletes {
        rows.push(BindingRow {
            recording_rid: None,
            key: key.clone(),
            library: library.clone(),
            instance: next.instance.clone(),
            edges: vec![],
        });
    }
    let name = format!("delta-{}-{}", next.revision, next.sequence);
    // An orphan from a failed publication is never reused or overwritten.
    build_segment(
        &path.join(&name),
        next,
        &rows,
        aliases,
        &reader.series,
        true,
    )?;
    h.segments.push((name, next.clone()));
    h.identity = next.clone();
    let tmp = path.join("head.pending");
    io(fs::write(
        &tmp,
        serde_json::to_vec(&h).map_err(|_| Error::Corrupt)?,
    ))?;
    io(io(fs::File::open(&tmp))?.sync_all())?;
    io(fs::rename(tmp, path.join("head.json")))?;
    io(io(fs::File::open(path))?.sync_all())
}
struct WriterLock(std::path::PathBuf);
impl WriterLock {
    fn acquire(path: &Path) -> Result<Self, Error> {
        let file = path.join("append.lock");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&file)
            .map_err(|_| Error::Conflict)?;
        Ok(Self(file))
    }
}
impl Drop for WriterLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
pub(super) fn candidate(reader: &Reader, p: usize) -> Result<Candidate, Error> {
    let ord = u32_at(&reader.edges, p)? as usize;
    let c = *reader.edges.get(p + 8).ok_or(Error::Corrupt)?;
    let confidence = u16::from_le_bytes(
        reader
            .edges
            .get(p + 10..p + 12)
            .ok_or(Error::Corrupt)?
            .try_into()
            .map_err(|_| Error::Corrupt)?,
    );
    if !matches!(c, 0..=5 | 16..=20)
        || reader.edges[p + 9] != 0
        || !(850..=1000).contains(&confidence)
    {
        return Err(Error::Corrupt);
    }
    let instance = reader.string(u32_at(&reader.keys, ord * 12 + 8)?)?;
    let id = reader.string(u32_at(&reader.keys, ord * 12)?)?;
    let library = reader.string(u32_at(&reader.keys, ord * 12 + 4)?)?;
    if !super::valid_instance(&reader.identity.instance, &library, &id, &instance) {
        return Err(Error::Corrupt);
    }
    let recording_rid = match &reader.rids {
        Some(table) => match u32_at(table, ord * 4)? {
            u32::MAX => None,
            offset => Some(reader.string(offset)?),
        },
        None => None,
    };
    Ok(Candidate {
        recording_rid,
        segment: 0,
        offset: p,
        key: Key {
            kind: Kind::Song,
            id,
        },
        library,
        instance,
        entity_id: reader.string(u32_at(&reader.edges, p + 4)?)?,
        code: c,
        confidence,
    })
}
pub(super) fn validate(reader: &Reader) -> Result<(), Error> {
    if !reader.keys.len().is_multiple_of(12)
        || !reader.edges.len().is_multiple_of(12)
        || !reader.ambiguity.len().is_multiple_of(4)
    {
        return Err(Error::Corrupt);
    }
    let offsets = crate::store::scratch()?;
    sql(offsets.execute_batch("CREATE TABLE offsets(pos INTEGER PRIMARY KEY)"))?;
    let mut insert = sql(offsets.prepare("INSERT INTO offsets VALUES(?)"))?;
    let mut select = sql(offsets.prepare("SELECT 1 FROM offsets WHERE pos=?"))?;
    let mut valid = |offset: u32| sql(select.exists([offset]));
    let mut p = 0;
    while p < reader.strings.len() {
        let header = u32_at(&reader.strings, p)?;
        if p >= PREFIX_REF as usize
            || header == 0
            || (header & PREFIX_REF != 0 && !valid(header & !PREFIX_REF)?)
        {
            return Err(Error::Corrupt);
        }
        sql(insert.execute([p as u32]))?;
        let (_, tail) = reader.string_parts(p)?;
        p += 4 + tail.len();
    }
    if let Some(table) = &reader.rids {
        if table.len() != reader.keys.len() / 3 {
            return Err(Error::Corrupt);
        }
        for p in (0..table.len()).step_by(4) {
            let offset = u32_at(table, p)?;
            if offset != u32::MAX && (!valid(offset)? || !valid_recording(&reader.string(offset)?))
            {
                return Err(Error::Corrupt);
            }
        }
    }
    for p in (0..reader.keys.len()).step_by(4) {
        if !valid(u32_at(&reader.keys, p)?)? {
            return Err(Error::Corrupt);
        }
    }
    for p in (0..reader.keys.len()).step_by(12) {
        let key = Key {
            kind: Kind::Song,
            id: reader.string(u32_at(&reader.keys, p)?)?,
        };
        let library = reader.string(u32_at(&reader.keys, p + 4)?)?;
        if io(reader.touched.get(crate::index::pk(&key, &library)))?.is_none() {
            return Err(Error::Corrupt);
        }
    }
    for p in (0..reader.edges.len()).step_by(12) {
        if !valid(u32_at(&reader.edges, p + 4)?)? {
            return Err(Error::Corrupt);
        }
        candidate(reader, p)?;
    }
    for p in (0..reader.ambiguity.len()).step_by(4) {
        let id = u32_at(&reader.ambiguity, p)?;
        if id < CONTEXT_ONLY && !valid(id)? {
            return Err(Error::Corrupt);
        }
    }
    let mut stream = io(reader.aliases.stream())?;
    while stream.advance() {
        let range = &stream.value().postings_range;
        if range.start % 4 != 0
            || range.end % 4 != 0
            || range.is_empty()
            || range.end > reader.ambiguity.len()
            || (u32_at(&reader.ambiguity, range.start)? == CONTEXT_ONLY && range.len() < 8)
        {
            return Err(Error::Corrupt);
        }
    }
    let mut stream = io(reader.groups.stream())?;
    let mut through = 0;
    while stream.advance() {
        let range = &stream.value().postings_range;
        if range.start != through
            || range.end % 12 != 0
            || range.is_empty()
            || range.end > reader.edges.len()
        {
            return Err(Error::Corrupt);
        }
        let key = std::str::from_utf8(stream.key()).map_err(|_| Error::Corrupt)?;
        let mut previous: Option<Candidate> = None;
        for p in (range.start..range.end).step_by(12) {
            let c = candidate(reader, p)?;
            if key
                != format!(
                    "{}:{:02}",
                    term(u32_at(&reader.edges, p + 4)?, &c.library),
                    c.code
                )
                || previous.as_ref().is_some_and(|v| v.order() > c.order())
            {
                return Err(Error::Corrupt);
            }
            previous = Some(c);
        }
        through = range.end;
    }
    if through != reader.edges.len() {
        return Err(Error::Corrupt);
    }
    Ok(())
}
/// Offline compaction creates a new directory and never mutates a pinned reader.
pub fn compact(
    path: &Path,
    output: &Path,
    expected: &Identity,
    aliases: &[Alias],
) -> Result<(), Error> {
    let kb = WorkKbHandle::open_readonly(path, expected)?;
    let latest = kb.0.as_ref().ok_or(Error::Invalid)?;
    if latest.dictionary_hash != dictionary_hash(aliases)? {
        return Err(Error::Stale);
    }
    let segments: Vec<_> = std::iter::once(latest.as_ref())
        .chain(latest.older.iter().map(AsRef::as_ref))
        .collect();
    let mut rows: BTreeMap<(String, String), BindingRow> = BTreeMap::new();
    for (i, reader) in segments.iter().enumerate() {
        for p in (0..reader.edges.len()).step_by(12) {
            let c = candidate(reader, p)?;
            let pk = crate::index::pk(&c.key, &c.library);
            let mut replaced = false;
            for newer in &segments[..i] {
                if io(newer.touched.get(&pk))?.is_some() {
                    replaced = true;
                    break;
                }
            }
            if replaced {
                continue;
            }
            let row = rows
                .entry((c.key.id.clone(), c.library.clone()))
                .or_insert_with(|| BindingRow {
                    recording_rid: c.recording_rid.clone(),
                    key: c.key.clone(),
                    library: c.library.clone(),
                    instance: c.instance.clone(),
                    edges: vec![],
                });
            let role = match c.code {
                16 => Some(CreditRole::Composer),
                17 => Some(CreditRole::Lyricist),
                18 => Some(CreditRole::Arranger),
                19 => Some(CreditRole::Conductor),
                20 => Some(CreditRole::Other),
                _ => None,
            };
            let relation = match c.code {
                0 => Some(WorkRelation::Op),
                1 => Some(WorkRelation::Ed),
                2 => Some(WorkRelation::Ost),
                3 => Some(WorkRelation::Insert),
                4 => Some(WorkRelation::Theme),
                5 => Some(WorkRelation::Other),
                _ => None,
            };
            row.edges.push(BindingEdge {
                entity_id: c.entity_id,
                role,
                relation,
                confidence: c.confidence,
            });
        }
    }
    build_with_series(
        output,
        expected,
        &rows.into_values().collect::<Vec<_>>(),
        aliases,
        &latest.series,
    )
}
