//! The online mount keeps only hashes of unambiguous binding proofs.
//! SQLite sorts on disk in Alias::Ord order for the canonical JSON digest.
//! Only writers need the complete vector for FST construction.
use super::*;
use rusqlite::Connection;

const SORTED: &str = "SELECT form,norm,kind,entity_id,priority,locale,raw,ambiguous
    FROM alias WHERE kind IN ('person','work')
    ORDER BY form COLLATE BINARY,norm COLLATE BINARY,kind COLLATE BINARY,
    entity_id COLLATE BINARY,priority,locale COLLATE BINARY,raw COLLATE BINARY,ambiguous";

fn alias(row: &rusqlite::Row<'_>) -> rusqlite::Result<Alias> {
    Ok(Alias {
        form: row.get(0)?,
        norm: row.get(1)?,
        kind: row.get(2)?,
        entity_id: row.get(3)?,
        priority: row.get(4)?,
        locale: row.get(5)?,
        raw: row.get(6)?,
        ambiguous: row.get(7)?,
    })
}
pub(super) fn series(db: &Connection) -> R<Vec<SeriesEdge>> {
    let series = db
        .prepare(
            "SELECT parent_wid,wid FROM work WHERE parent_wid IS NOT NULL ORDER BY parent_wid,wid",
        )
        .map_err(bad)?
        .query_map([], |row| {
            Ok(SeriesEdge {
                parent: row.get(0)?,
                child: row.get(1)?,
            })
        })
        .map_err(bad)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(bad)?;

    Ok(series)
}
pub(super) fn proof(kind: &str, name: &str, id: &str) -> [u8; 32] {
    let mut digest = Sha256::new();
    for part in [kind, name, id] {
        digest.update((part.len() as u64).to_le_bytes());
        digest.update(part.as_bytes());
    }
    digest.finalize().into()
}
type Owners = HashMap<(String, String), Option<Option<String>>>;
fn needed(private: &Connection, identity: &KbIdentity) -> R<Owners> {
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Refs {
        works: Vec<WorkRef>,
        credits: Vec<CreditRef>,
    }
    let mut query = private
        .prepare("SELECT refs FROM binding WHERE instance=? AND kb_version=?")
        .map_err(bad)?;
    let mut rows = query
        .query([&identity.source_instance, &identity.version])
        .map_err(bad)?;
    let mut wanted = Owners::new();
    let mut add = |kind: &str, primary: String, aliases: Vec<String>| {
        for name in std::iter::once(primary).chain(aliases) {
            wanted.insert((kind.into(), work_kb::normalize(&name)), None);
        }
    };
    while let Some(row) = rows.next().map_err(bad)? {
        let refs: Refs =
            serde_json::from_str(&row.get::<_, String>(0).map_err(bad)?).map_err(bad)?;
        for w in refs.works {
            add("work", w.title, w.aliases)
        }
        for c in refs.credits {
            add("person", c.name, c.aliases)
        }
    }
    Ok(wanted)
}
type Proofs = Box<[[u8; 32]]>;
pub(super) fn verify(
    db: &Connection,
    private: &Connection,
    identity: &KbIdentity,
) -> R<(String, Proofs)> {
    let mut names = needed(private, identity)?;
    let mut stmt = db.prepare(SORTED).map_err(bad)?;
    let mut digest = Sha256::new();
    digest.update(b"[");
    let mut has_norm = false;
    for (i, row) in stmt.query_map([], alias).map_err(bad)?.enumerate() {
        let alias = row.map_err(bad)?;
        if i != 0 {
            digest.update(b",")
        }
        serde_json::to_writer(&mut digest, &alias).map_err(bad)?;
        require(
            !alias.entity_id.is_empty()
                && !alias.norm.is_empty()
                && alias.ambiguous <= 1
                && matches!(
                    alias.form.as_str(),
                    "norm" | "hans" | "hant" | "pinyin" | "hepburn"
                )
                && (alias.form != "pinyin"
                    || alias
                        .locale
                        .split('-')
                        .next()
                        .is_some_and(|lang| lang.eq_ignore_ascii_case("zh"))),
        )?;
        if alias.form == "norm" {
            let name = work_kb::normalize(&alias.raw);
            require(!name.is_empty() && name == work_kb::normalize(&alias.norm))?;

            has_norm = true;
            if let Some(slot) = names.get_mut(&(alias.kind, name)) {
                let id = (alias.ambiguous == 0).then_some(alias.entity_id);
                match slot {
                    None => *slot = Some(id),
                    Some(previous) if *previous != id => *previous = None,
                    _ => (),
                }
            }
        }
    }
    require(has_norm)?;
    digest.update(b"]");
    let mut proofs: Vec<_> = names
        .into_iter()
        .filter_map(|((kind, name), owner)| Some(proof(&kind, &name, &owner??)))
        .collect();
    proofs.sort_unstable();
    Ok((
        format!("{:x}", digest.finalize()),
        proofs.into_boxed_slice(),
    ))
}
impl WorkKbSnapshot {
    pub fn preflight(&self) -> R<()> {
        let (aliases, series) = self.dictionary()?;
        work_kb::validate_dictionary(&aliases, &series).map_err(bad)
    }
    pub(super) fn dictionary(&self) -> R<(Vec<Alias>, Vec<SeriesEdge>)> {
        node(&self.public, false)?;
        require(file_hash(&self.public)? == self.checksum)?;
        let db = work_kb::compatibility::open_sealed(&self.public).map_err(bad)?;
        db.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; BEGIN")
            .map_err(bad)?;
        let aliases = db
            .prepare(SORTED)
            .map_err(bad)?
            .query_map([], alias)
            .map_err(bad)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(bad)?;
        let series = series(&db)?;
        require(
            json_hash(&aliases)? == self.dictionary_hash && json_hash(&series)? == self.series_hash,
        )?;
        Ok((aliases, series))
    }
}

#[test]
fn streaming_digest_matches_writer_without_retaining_unbound_names() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE alias(form,norm,kind,entity_id,priority,locale,raw,ambiguous);
        WITH RECURSIVE ids(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n<1000)
        INSERT INTO alias SELECT 'norm','work'||n,'work','w'||n,0,'en','Work'||n,0 FROM ids;
        INSERT INTO alias VALUES ('norm','work1','work','second',1,'en','Work1',0);
        CREATE TABLE binding(instance,kb_version,refs);
        INSERT INTO binding VALUES('source','version','{\"credits\":[{\"role\":\"composer\",\"name\":\"Composer\",\"aliases\":[]}]}');
        INSERT INTO alias VALUES ('norm','composer','person','p',1,'en','Composer',0);").unwrap();
    let identity = KbIdentity {
        version: "version".into(),
        source_instance: "source".into(),
        bindings_digest: String::new(),
        dictionary_digest: String::new(),
        format: 1,
    };
    let (digest, proofs) = verify(&db, &db, &identity).unwrap();
    let mut rows = db
        .prepare(SORTED)
        .unwrap()
        .query_map([], alias)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    rows.sort_unstable();
    assert_eq!(digest, json_hash(&rows).unwrap());
    assert_eq!(&*proofs, &[proof("person", "composer", "p")]);
    // Exhaustively match the online mount: no writer dictionary containers.
    let _fields = |WorkKbSnapshot {
                       root: _,
                       identity: _,
                       lookup: _,
                       public: _,
                       checksum: _,
                       series_hash: _,
                       proofs: _,
                       dictionary_hash: _,
                   }: WorkKbSnapshot| {};
}
