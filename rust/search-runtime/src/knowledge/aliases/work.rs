use super::{distinctive, key, short_names, sqlite::Connection};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{self, File},
    path::Path,
};
#[derive(serde::Deserialize)]
struct Pointer {
    sha256: String,
    kb_version: String,
}
#[derive(Default)]
pub struct WorkIndex {
    names: HashMap<String, String>,
    pub(super) digest: String,
}
type Owners = HashMap<String, Option<(String, String)>>;
impl WorkIndex {
    pub fn load(root: &Path, version: Option<&str>) -> Option<Self> {
        let Pointer { sha256, kb_version } =
            super::dictionary::object(&fs::read(root.join("CURRENT")).ok()?)?;
        if sha256.len() != 64
            || !sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            || version.is_some_and(|s| s != kb_version)
        {
            return None;
        }
        let path = root.join(&sha256).join("work_kb.db");
        let mut file = File::open(&path).ok()?;
        let before = super::identity(&file.metadata().ok()?);
        let mut digest = Sha256::new();
        std::io::copy(&mut file, &mut digest).ok()?;
        if format!("{:x}", digest.finalize()) != sha256 {
            return None;
        }
        let db = Connection::immutable(&path)?;
        let mut meta = HashMap::new();
        db.rows(c"SELECT * FROM meta", |[k, v]| {
            meta.insert(k, v);
        })?;
        let [schema, rules, norm]: [String; 3] =
            serde_json::from_str(include_str!("versions.json")).unwrap();
        for (k, expected) in [
            ("kb_version", kb_version),
            ("schema", schema),
            ("rules_version", rules),
            ("norm_version", norm),
        ] {
            if meta.get(k) != Some(&expected) {
                return None;
            }
        }
        let mut exact = Owners::new();
        let mut names = Owners::new();
        db.rows(c"SELECT wid,title,title FROM work UNION ALL SELECT wid,title,raw FROM work JOIN alias ON entity_id=wid WHERE kind='work' AND form='norm' AND raw<>title",
            |[wid,title,raw]|{
                let owner=(wid,title);
                let record=|map:&mut Owners,name:&str|{
                    let value=map.entry(key(name)).or_insert_with(||Some(owner.clone()));
                    if value.as_ref()!=Some(&owner){*value=None}
                };
                if distinctive(&raw){record(&mut exact,&raw)}
                for derived in short_names(&raw){record(&mut names,&derived)}
            })?;
        if before != super::identity(&fs::metadata(path).ok()?) {
            return None;
        }
        // Copy tombstones too. Ambiguous real names still mask derived names.
        names.extend(exact);
        Some(Self {
            names: names
                .into_iter()
                .filter_map(|(k, v)| Some((k, v?.1)))
                .collect(),
            digest: sha256,
        })
    }
    pub fn lookup(&self, s: &str) -> Option<&str> {
        self.names.get(&key(s)).map(String::as_str)
    }
}
