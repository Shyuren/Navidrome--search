use super::*;
use crate::sync::SealedDb as Connection;
use serde_json::json;
use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    os::unix::fs::MetadataExt,
};
fn query<const WIDTH: usize>(
    db: &Connection,
    sql: &str,
    args: &[&str],
) -> Result<Vec<[String; WIDTH]>> {
    checked(db.query(sql, args))?
        .into_iter()
        .map(|row| checked(row.try_into()))
        .collect()
}
fn scalar(db: &Connection, sql: &str, args: &[&str]) -> Result<String> {
    let rows = query::<1>(db, sql, args)?;
    let [[value]] = rows.as_slice() else {
        return Err(Invalid);
    };
    Ok(value.clone())
}
fn number(raw: &str) -> Result<u64> {
    checked(raw.parse())
}
#[derive(Default, Serialize)]
struct Refs {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    works: Vec<wire::WorkRef>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    credits: Vec<wire::CreditRef>,
}
#[derive(Default)]
struct Projection {
    refs: Refs,
    slots: Vec<(String, String, u64)>,
    truncated: usize,
}
fn display(
    db: &Connection,
    id: &str,
    name: &str,
    limit: usize,
    cut: &mut usize,
) -> Result<Vec<String>> {
    let mut seen = HashSet::new();
    let mut names = Vec::new();
    let statement="SELECT raw FROM alias WHERE entity_id=? AND form='norm' AND raw<>? ORDER BY priority,locale,raw";
    for [alias] in query(db, statement, &[id, name])? {
        if seen.insert(alias.clone()) {
            if names.len() < limit {
                names.push(alias);
            } else {
                *cut += 1;
            }
        }
    }
    Ok(names)
}
const RELATIONS: [&str; 6] = ["op", "ed", "theme", "insert", "ost", "other"];
const ROLES: [&str; 5] = ["composer", "lyricist", "arranger", "conductor", "other"];
impl Projection {
    fn work(
        &mut self,
        db: &Connection,
        id: &str,
        relation: &str,
        confidence: u64,
        source: &str,
    ) -> Result<()> {
        let values = query::<2>(db, "SELECT title,media_type FROM work WHERE wid=?", &[id])?;
        let [[title, media]] = values.as_slice() else {
            return Err(Invalid);
        };
        let aliases = display(db, id, title, 16, &mut self.truncated)?;
        self.refs.works.push(wire::WorkRef {
            work_id: id.into(),
            title: title.clone(),
            aliases,
            media_type: serde_json::from_value(json!(media))?,
            relation: serde_json::from_value(json!(relation))?,
            source: serde_json::from_value(json!(source))?,
            confidence,
        });
        Ok(())
    }
    fn recording(&mut self, db: &Connection, rid: &str, confidence: u64) -> Result<()> {
        ensure(
            !rid.is_empty()
                && confidence <= 1000
                && scalar(db, "SELECT rid FROM recording WHERE rid=?", &[rid])? == rid,
        )?;
        let rules = query::<3>(
            db,
            "SELECT target,relation,action FROM override_rule WHERE selector=?",
            &[rid],
        )?;
        for (works, statement, order) in [
            (
                true,
                "SELECT wid,relation,confidence FROM work_recording",
                RELATIONS.as_slice(),
            ),
            (
                false,
                "SELECT pid,role,confidence FROM credit",
                ROLES.as_slice(),
            ),
        ] {
            let mut ranked = Vec::new();
            let mut counts = HashMap::new();
            for [id, role, edge] in query(db, &format!("{statement} WHERE rid=?"), &[rid])? {
                let action = |name: &str| {
                    rules
                        .iter()
                        .any(|[target, rel, rule]| *target == id && *rel == role && rule == name)
                };
                if action("deny") {
                    continue;
                }
                let pin = action("pin");
                let score = if pin {
                    1000
                } else {
                    number(&edge)?.min(confidence)
                };
                if score >= 850 {
                    let rank = order.iter().position(|item| *item == role).ok_or(Invalid)?;
                    *counts.entry(id.clone()).or_insert(0) += 1;
                    ranked.push((Reverse(score), rank, id, pin));
                }
            }
            ranked.retain(|(_, _, id, pin)| !works || *pin || counts[id] == 1);
            ranked.sort();
            ranked.dedup();
            self.truncated += ranked.len().saturating_sub(32);
            for (Reverse(score), rank, id, pin) in ranked.into_iter().take(32) {
                let role = order[rank];
                if works {
                    self.work(db, &id, role, score, if pin { "curated" } else { "kb" })?;
                } else {
                    let name = scalar(db, "SELECT name FROM person WHERE pid=?", &[&id])?;
                    let aliases = display(db, &id, &name, 8, &mut self.truncated)?;
                    self.refs.credits.push(serde_json::from_value(
                        json!({"name":name,"role":role,"aliases":aliases}),
                    )?);
                    self.slots.push((id, role.into(), score));
                }
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(super) struct Files {
    bindings: PathBuf,
    marks: Vec<(u64, u64, u64, i64, i64)>,
}
fn mark(path: &Path) -> Result<(u64, u64, u64, i64, i64)> {
    ensure(path.canonicalize()? == path)?;
    let info = fs::symlink_metadata(path)?;
    ensure(info.is_file())?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut file = path.as_os_str().to_owned();
        file.push(suffix);
        ensure(
            matches!(fs::symlink_metadata(file),Err(error) if error.kind()==std::io::ErrorKind::NotFound),
        )?;
    }
    Ok((
        info.dev(),
        info.ino(),
        info.len(),
        info.mtime(),
        info.mtime_nsec(),
    ))
}
fn checksum(path: &Path) -> Result<String> {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    std::io::copy(&mut File::open(path)?, &mut digest)?;
    Ok(format!("{:x}", digest.finalize()))
}
#[derive(Clone)]
pub struct SealedBindings(Bundle);
impl SealedBindings {
    pub(crate) fn matches(&self, saved: Option<&Bundle>) -> bool {
        saved.is_some_and(|saved| {
            saved.sealed == self.0.sealed
                && saved.path == self.0.path
                && saved.identity() == self.0.identity()
                && saved.manifest.kb_sha256 == self.0.manifest.kb_sha256
                && saved.manifest.rules_version == self.0.manifest.rules_version
        })
    }
    pub fn open(
        snapshot: &Path,
        bindings: &Path,
        instance: String,
        version: String,
    ) -> Result<Self> {
        let path = snapshot.canonicalize()?;
        let bindings = std::path::absolute(bindings)?;
        let current = path.join("CURRENT");
        let pointer: serde_json::Value = serde_json::from_slice(&fs::read(&current)?)?;
        let sha = pointer["sha256"].as_str().ok_or(Invalid)?;
        ensure(
            sha.len() == 64
                && sha.bytes().all(|byte| byte.is_ascii_hexdigit())
                && pointer["kb_version"] == version
                && !instance.trim().is_empty(),
        )?;
        let public = path.join(sha).join("work_kb.db");
        let marks = vec![mark(&public)?, mark(&bindings)?, mark(&current)?];
        let kb = checked(Connection::sealed(&public))?;
        let meta = |key: &str| scalar(&kb, "SELECT value FROM meta WHERE key=?", &[key]);
        let [schema, rules, normalizer]: [String; 3] =
            serde_json::from_str(include_str!("../knowledge/aliases/versions.json"))?;
        ensure(
            meta("kb_version")? == version
                && meta("schema")? == schema
                && crate::knowledge::aliases::supported_normalizer(
                    &meta("norm_version")?,
                    &normalizer,
                )
                && meta("rules_version")? == rules,
        )?;
        let private = checked(Connection::sealed(&bindings))?;
        ensure(
            scalar(
                &private,
                "SELECT EXISTS(SELECT 1 FROM binding WHERE kb_version=? AND instance=?)",
                &[&version, &instance],
            )? == "1",
        )?;
        checked(private.query(
            "SELECT wid,relation,confidence FROM album_work LIMIT 0",
            &[],
        ))?;
        let digest = checksum(&bindings)?;
        let manifest = SnapshotBundle {
            schema: BundleSchema::V1,
            source_instance: instance,
            owner_fingerprint: String::new(),
            kb_version: version,
            kb_sha256: sha.into(),
            bindings_sha256: digest,
            rules_version: meta("rules_version")?,
            norm_version: meta("norm_version")?,
            alias_version: sha.into(),
            base_generation: String::new(),
            base_visible_seq: VisibleSeq(0),
            policy_version: String::new(),
            task_digest: String::new(),
        };
        let bundle = Bundle {
            path,
            manifest,
            shared: false,
            sealed: Some(Files { bindings, marks }),
        };
        bundle.recheck()?;
        checked(bundle.identity().validate())?;
        Ok(Self(bundle))
    }
}
impl PublishAuthority {
    pub fn configured(&self, configured: &SealedBindings) -> Result<bool> {
        configured.0.recheck()?;
        let Some(active) = self.active()? else {
            return Ok(false);
        };
        let saved = private(&self.root, &active)?.bundle;
        Ok(configured.matches(saved.as_ref()))
    }
    pub fn publish_sealed(
        &mut self,
        candidate: Candidate,
        configured: &SealedBindings,
    ) -> Result<Receipt> {
        self.reset_diagnostic();
        self.trace.phase("bindings.open", "identity");
        hit(Cut::Bundle);
        let mut bundle = configured.0.clone();
        let manifest = &mut bundle.manifest;
        manifest.owner_fingerprint = self.binding()?.owner_fingerprint;
        manifest.policy_version = candidate.cp.policy_version.clone();
        if let Some(base) = &candidate.base {
            manifest.base_generation.clone_from(&base.stamp.generation);
            manifest.base_visible_seq = base.stamp.visible_seq;
        }
        manifest.task_digest = digest(&(
            &candidate.sealed,
            &manifest.bindings_sha256,
            &manifest.kb_sha256,
            &manifest.source_instance,
        ))?;
        self.trace.phase("bindings.open", "marks");
        bundle.recheck()?;
        hit(Cut::Checked);
        let mounted = bundle.mount(&self.root)?;
        if candidate.local.is_some() {
            checked(mounted.work_snapshot().ok_or(Invalid)?.preflight())?;
        }
        self.full_mounted(candidate, Some(bundle), Some(mounted), || {
            configured.0.recheck()
        })
    }
}
impl Bundle {
    pub(super) fn hot_verifier(&self) -> Result<super::hot::Dictionary> {
        self.recheck()?;
        Ok(super::hot::Dictionary(checked(Connection::sealed(
            &self.public(),
        ))?))
    }
    pub(super) fn recheck(&self) -> Result<()> {
        if let Some(files) = &self.sealed {
            ensure(
                files.marks
                    == [
                        mark(&self.public())?,
                        mark(&files.bindings)?,
                        mark(&self.path.join("CURRENT"))?,
                    ],
            )?;
        }
        Ok(())
    }
    pub(super) fn public(&self) -> PathBuf {
        self.snapshot_root()
            .join(&self.manifest.kb_sha256)
            .join("work_kb.db")
    }
    pub(super) fn bindings(&self) -> PathBuf {
        self.sealed.as_ref().map_or_else(
            || self.path.join("bindings.db"),
            |files| files.bindings.clone(),
        )
    }
    pub(super) fn verifier(&self) -> Result<Option<Verifier>> {
        self.recheck()?;
        if self.sealed.is_none() {
            return Ok(None);
        }
        Ok(Some(Verifier {
            kb: checked(Connection::sealed(&self.public()))?,
            db: checked(Connection::sealed(&self.bindings()))?,
            identity: self.identity(),
        }))
    }
}
pub(super) fn explicit_projection(
    db: &Connection,
    entry: &super::hot::Entry,
) -> Result<search_sidecar::store::BindingProjection> {
    if entry.remove {
        ensure(
            entry.works.is_empty()
                && entry.relations.is_empty()
                && entry.credits.is_empty()
                && entry.rid.is_none(),
        )?;
        return Ok(Default::default());
    }
    ensure(
        entry.works.len().saturating_add(entry.relations.len()) <= 32 && entry.credits.len() <= 32,
    )?;
    let mut projected = Projection::default();
    if let Some(rid) = &entry.rid {
        ensure(
            !rid.is_empty() && scalar(db, "SELECT rid FROM recording WHERE rid=?", &[rid])? == *rid,
        )?;
    }
    let mut seen = BTreeSet::new();
    for edge in entry.works.iter().chain(&entry.relations) {
        ensure(
            RELATIONS.contains(&edge.relation.as_str())
                && (850..=1000).contains(&edge.confidence)
                && seen.insert((&edge.work_id, &edge.relation)),
        )?;
        projected.work(
            db,
            &edge.work_id,
            &edge.relation,
            edge.confidence,
            "curated",
        )?;
        let work = projected.refs.works.last().ok_or(Invalid)?;
        verify_alias_owner(db, "work", &work.work_id, &work.title, &work.aliases)?;
    }
    let mut seen = BTreeSet::new();
    let mut slots = Vec::new();
    for edge in &entry.credits {
        ensure(
            ROLES.contains(&edge.role.as_str())
                && (850..=1000).contains(&edge.confidence)
                && seen.insert((&edge.person_id, &edge.role)),
        )?;
        let name = scalar(
            db,
            "SELECT name FROM person WHERE pid=?",
            &[&edge.person_id],
        )?;
        let aliases = display(db, &edge.person_id, &name, 8, &mut projected.truncated)?;
        verify_alias_owner(db, "person", &edge.person_id, &name, &aliases)?;
        let credit: wire::CreditRef =
            serde_json::from_value(json!({"name":name,"role":edge.role,"aliases":aliases}))?;
        slots.push((edge.person_id.clone(), credit.role, edge.confidence));
        projected.refs.credits.push(credit);
    }
    let projection = search_sidecar::store::BindingProjection {
        recording_rid: None,
        works: projected.refs.works,
        credits: projected.refs.credits,
        slots,
    };
    checked(projection.validate())?;
    Ok(projection)
}
fn verify_alias_owner(
    db: &Connection,
    kind: &str,
    id: &str,
    primary: &str,
    aliases: &[String],
) -> Result<()> {
    for name in std::iter::once(primary).chain(aliases.iter().map(String::as_str)) {
        let norm = search_sidecar::work_kb::normalize(name);
        let owners = query::<2>(
            db,
            "SELECT entity_id,ambiguous FROM alias WHERE form='norm' AND norm=? AND kind=?",
            &[&norm, kind],
        )?;
        ensure(
            !owners.is_empty()
                && owners
                    .iter()
                    .all(|[owner, ambiguous]| owner == id && ambiguous == "0"),
        )?;
    }
    Ok(())
}
pub(super) struct Verifier {
    kb: Connection,
    db: Connection,
    identity: KbIdentity,
}
impl Verifier {
    pub(super) fn verify(
        &self,
        doc: &Doc,
        actual: &search_sidecar::store::BindingProjection,
    ) -> Result<()> {
        let key = projection_key(&self.identity.source_instance, doc, &self.identity.version)
            .map_err(|_| Invalid)?;
        let args = [
            key.instance.as_str(),
            &key.library,
            &key.song,
            &key.projection,
            &key.kb_version,
        ];
        let rows=query::<5>(&self.db,"SELECT refs,slots,coalesce(rid,''),confidence,truncated FROM binding WHERE instance=? AND library=? AND song=? AND projection=? AND kb_version=?",&args)?;
        if rows.is_empty() {
            return ensure(actual == &Default::default());
        }
        let [[refs, slots, rid, confidence, truncated]] = rows.as_slice() else {
            return Err(Invalid);
        };
        let mut expected = Projection::default();
        if !rid.is_empty() {
            ensure(actual.recording_rid.as_ref() == Some(rid))?;
            expected.recording(&self.kb, rid, number(confidence)?)?;
        }
        let albums=query::<3>(&self.db,"SELECT wid,relation,confidence FROM album_work WHERE instance=? AND library=? AND song=? AND projection=? AND kb_version=? ORDER BY wid,relation",&args)?;
        for [wid, relation, score] in albums {
            let score = number(&score)?;
            ensure(
                expected.refs.works.is_empty()
                    && relation == "ost"
                    && (900..=1000).contains(&score),
            )?;
            expected.work(&self.kb, &wid, &relation, score, "kb")?;
        }
        ensure(
            serde_json::to_string(&expected.refs)? == *refs
                && serde_json::from_str::<Vec<(String, String, u64)>>(slots)? == expected.slots
                && number(truncated)? == expected.truncated as u64
                && actual.works == expected.refs.works
                && actual.credits == expected.refs.credits
                && serde_json::to_vec(&actual.slots)? == serde_json::to_vec(&expected.slots)?,
        )
    }
}
