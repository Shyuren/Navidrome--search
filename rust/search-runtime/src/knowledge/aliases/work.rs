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
    pool: Box<str>,
    // Key start, title start, title end. The next key bounds this key.
    names: Box<[(u32, u32, u32)]>,
    key_end: u32,
    pub(super) works: usize,
    pub(super) aliases: usize,
    pub(super) digest: String,
}
type Owners = HashMap<String, (bool, Option<u32>)>;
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
        ] {
            if meta.get(k) != Some(&expected) {
                return None;
            }
        }
        if !super::supported_normalizer(meta.get("norm_version")?, &norm) {
            return None;
        }
        let mut names = Owners::new();
        let mut owners = HashMap::new();
        let mut titles = Vec::new();
        let mut aliases = 0;
        // Real names take precedence over derived names, including tombstones.

        let mut overflow = false;
        db.rows(c"SELECT wid,title,title FROM work UNION ALL SELECT wid,title,raw FROM work JOIN alias ON entity_id=wid WHERE kind='work' AND form='norm' AND raw<>title",
            |[wid,title,raw]|{
                if raw!=title { aliases+=1 }
                let owner=*owners.entry(wid).or_insert_with(||{
                    let Ok(i)=u32::try_from(titles.len()) else {overflow=true;return 0};
                    titles.push(title);
                    i
                });
                let mut record=|name:&str,real:bool|{
                    let k=key(name);
                    let (priority,v)=names.entry(k).or_insert((real,Some(owner)));
                    if real && !*priority { *priority=true;*v=Some(owner) }
                    else if real==*priority && *v!=Some(owner){*v=None}
                };
                if distinctive(&raw){record(&raw,true)}
                for derived in short_names(&raw){record(&derived,false)}
            })?;
        if overflow || before != super::identity(&fs::metadata(path).ok()?) {
            return None;
        }
        drop(owners);

        let works = titles.len();
        let mut sorted: Vec<_> = names
            .into_iter()
            .filter_map(|(k, (_, v))| Some((k, v?)))
            .collect();
        sorted.sort_unstable();
        let mut pool = String::new();
        let mut names = Vec::with_capacity(sorted.len());
        let mut offsets = vec![None; titles.len()];
        for (k, owner) in sorted {
            let start = u32::try_from(pool.len()).ok()?;
            pool.push_str(&k);
            let stop = u32::try_from(pool.len()).ok()?;
            if titles[owner as usize] == k {
                offsets[owner as usize] = Some((start, stop))
            }
            names.push((start, owner, 0));
        }
        let key_end = u32::try_from(pool.len()).ok()?;
        for (_, id, stop) in &mut names {
            let i = *id as usize;
            let range = if let Some(range) = offsets[i] {
                range
            } else {
                let start = u32::try_from(pool.len()).ok()?;
                pool.push_str(&titles[i]);
                let range = (start, u32::try_from(pool.len()).ok()?);
                offsets[i] = Some(range);
                range
            };
            (*id, *stop) = range;
        }
        Some(Self {
            pool: pool.into_boxed_str(),
            names: names.into_boxed_slice(),
            key_end,
            works,
            aliases,
            digest: sha256,
        })
    }
    pub fn lookup(&self, s: &str) -> Option<&str> {
        let k = key(s);
        let (mut lo, mut hi) = (0, self.names.len());
        while lo < hi {
            let i = lo + (hi - lo) / 2;
            let (start, title, end) = self.names[i];
            let stop = self.names.get(i + 1).map_or(self.key_end, |e| e.0);
            match self.pool[start as usize..stop as usize].cmp(&k) {
                std::cmp::Ordering::Less => lo = i + 1,
                std::cmp::Ordering::Greater => hi = i,
                std::cmp::Ordering::Equal => return Some(&self.pool[title as usize..end as usize]),
            }
        }
        None
    }
}
