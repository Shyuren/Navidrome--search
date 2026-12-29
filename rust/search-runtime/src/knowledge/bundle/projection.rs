use super::sqlite::Connection;
use super::*;
use serde_json::json;
use std::{cmp::Reverse, collections::HashMap, ffi::CString};

fn sql(text: &str) -> Result<CString> {
    CString::new(text).map_err(|_| Error::Database)
}
fn query<const WIDTH: usize>(
    db: &Connection,
    statement: &str,
    params: &[&str],
) -> Result<Vec<[String; WIDTH]>> {
    let mut values = Vec::new();
    db.query(&sql(statement)?, params, |row| values.push(row))
        .ok_or(Error::Database)?;
    Ok(values)
}
pub(super) fn scalar(db: &Connection, statement: &str, params: &[&str]) -> Result<String> {
    let mut values = query::<1>(db, statement, params)?.into_iter();
    let [value] = values.next().ok_or(Error::Database)?;
    require(values.next().is_none())?;
    Ok(value)
}
fn one(db: &Connection, statement: &str) -> Result<String> {
    scalar(db, statement, &[])
}
fn number(value: &str) -> Result<u64> {
    value.parse().map_err(|_| Error::Database)
}
pub(super) fn public(db: &Connection, manifest: &BundleManifest) -> Result<()> {
    require(
        one(db, "PRAGMA integrity_check")? == "ok"
            && one(db, "SELECT count(*) FROM pragma_foreign_key_check")? == "0",
    )?;
    for (key, expected) in [
        ("schema", PUBLIC_SCHEMA),
        ("rules_version", &manifest.rules_version),
        ("norm_version", &manifest.norm_version),
        ("kb_version", &manifest.kb_version),
    ] {
        require(scalar(db, "SELECT value FROM meta WHERE key=?", &[key])? == expected)?;
    }
    require(one(db,"SELECT count(*) FROM work_recording LEFT JOIN proof USING(proof_id) WHERE proof.proof_id IS NULL")? == "0")?;
    let parents: HashMap<_, _> = query(db, "SELECT wid,coalesce(parent_wid,'') FROM work", &[])?
        .into_iter()
        .map(|[id, parent]| (id, parent))
        .collect();
    let mut sizes = HashMap::new();
    for id in parents.keys() {
        let mut current = id;
        while !current.is_empty() {
            let count = sizes.entry(current).or_insert(0);
            *count += 1;
            require(*count <= 24)?;
            current = parents.get(current).ok_or(Error::Invalid)?;
        }
    }
    Ok(())
}

const KEY: &str = "instance,library,song,projection,kb_version";
const BINDING: &str = "rid,scores,reason,refs,slots,truncated,confidence,locale,missing,sample";
type Pair = (String, String);
#[derive(Default)]
struct Private {
    bindings: HashMap<Pair, Value>,
    albums: HashMap<Pair, Value>,
    unchanged: Sha256,
    has_rows: bool,
}
fn scan(
    db: &Connection,
    identity: &Identity,
    selected: &HashSet<Pair>,
    base: bool,
) -> Result<Private> {
    require(one(db, "PRAGMA quick_check")? == "ok")?;
    require(
        one(
            db,
            "SELECT count(*) FROM sqlite_master WHERE type IN ('trigger','view')",
        )? == "0",
    )?;
    let mut data = Private::default();
    for (table, tail, extra, target) in [
        ("binding", BINDING, "", &mut data.bindings),
        (
            "album_work",
            "wid,relation,confidence",
            ",wid,relation",
            &mut data.albums,
        ),
    ] {
        let exists = one(
            db,
            &format!("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='{table}'"),
        )?;
        if base && table == "album_work" && exists == "0" {
            continue;
        }
        require(exists == "1")?;
        let columns = format!("{KEY},{tail}");
        let primary = format!("{KEY}{extra}");
        let info = query::<2>(
            db,
            "SELECT name,pk FROM pragma_table_xinfo(?) ORDER BY cid",
            &[table],
        )?;
        require(info.len() == columns.split(',').count())?;
        for (index, ([name, pk], expected)) in info.iter().zip(columns.split(',')).enumerate() {
            require(
                name == expected
                    && number(pk)?
                        == if index < primary.split(',').count() {
                            index as u64 + 1
                        } else {
                            0
                        },
            )?;
        }
        let query = sql(&format!(
            "SELECT instance,library,song,kb_version,json_array({columns})
             FROM {table} ORDER BY {primary}"
        ))?;
        let mut valid = true;
        db.rows(&query, |[instance, library, song, version, raw]| {
            data.has_rows = true;
            valid &= instance == identity.source_instance && version == identity.kb_version;
            let key = (library, song);
            if !selected.contains(&key) {
                data.unchanged.update(table);
                data.unchanged.update(raw);
                data.unchanged.update(b"\n");
            } else if !base {
                match serde_json::from_str(&raw) {
                    Ok(row) => valid &= target.insert(key, row).is_none(),
                    Err(_) => valid = false,
                }
            }
        })
        .ok_or(Error::Database)?;
        require(valid)?;
    }
    Ok(data)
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
            return Err(Error::Invalid);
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
    fn recording(
        &mut self,
        db: &Connection,
        rid: &str,
        confidence: u64,
        member: &Member,
    ) -> Result<()> {
        require(
            !rid.is_empty()
                && (850..=1000).contains(&confidence)
                && scalar(db, "SELECT rid FROM recording WHERE rid=?", &[rid])? == rid,
        )?;
        if !member.song.recording_id.is_empty() {
            require(
                scalar(
                    db,
                    "SELECT id FROM identity WHERE public_id=?",
                    &[&member.song.recording_id],
                )? == rid,
            )?;
        }
        if !member.song.artist_id.is_empty() {
            let artists="SELECT count(*) FROM performer JOIN identity ON pid=id WHERE rid=? AND public_id=?";
            require(scalar(db, artists, &[rid, &member.song.artist_id])? == "1")?;
        }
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
                    let rank = order
                        .iter()
                        .position(|item| *item == role)
                        .ok_or(Error::Invalid)?;
                    *counts.entry(id.clone()).or_insert(0) += 1;
                    ranked.push((Reverse(score), rank, id, pin));
                }
            }
            ranked.retain(|(_, _, id, pin)| !works || *pin || counts[id] == 1);
            ranked.sort();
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
        require(!self.refs.works.is_empty() || !self.refs.credits.is_empty())
    }
    fn check(self, member: &Member, row: &Value) -> Result<()> {
        let slots: Vec<(String, String, u64)> =
            serde_json::from_str(row[9].as_str().ok_or(Error::Invalid)?)?;
        require(
            slots == self.slots
                && row[10] == self.truncated
                && row[8] == serde_json::to_string(&self.refs)?,
        )?;
        let mut doc = member.doc.clone();
        doc.works = self.refs.works;
        doc.credits = self.refs.credits;
        wire::canonical(std::slice::from_ref(&doc)).map_err(|_| Error::Invalid)?;
        require(
            search_sidecar::ingest::projection_digest(&doc).map_err(|_| Error::Invalid)? == row[3],
        )
    }
}

fn check_key(row: &Value, identity: &Identity, member: &Member) -> Result<()> {
    let key = projection_key(&identity.source_instance, &member.doc, &identity.kb_version)
        .map_err(|_| Error::Invalid)?;
    require(
        row[0] == key.instance
            && row[1] == key.library
            && row[2] == key.song
            && row[3] == key.projection
            && row[4] == key.kb_version,
    )
}
fn check_row(
    verifier: &CandidateVerifier<'_>,
    db: &Connection,
    task: &Task,
    member: &Member,
    row: &Value,
    album: &Value,
) -> Result<Status> {
    let mut projected = Projection::default();
    let reason = row[7].as_str().ok_or(Error::Invalid)?;
    require(row[12] == member.song.locale)?;
    if let Some(rid) = row[5].as_str() {
        projected.recording(db, rid, row[11].as_u64().ok_or(Error::Invalid)?, member)?;
    } else {
        require(row[5].is_null() && row[11] == 0)?;
    }
    let status = if !album.is_null() {
        let Task::Album(album_task) = task else {
            return Err(Error::Invalid);
        };
        let proof = (verifier.album_proof)(album_task, member).ok_or(Error::Invalid)?;
        require(
            proof.qualifies()
                && album[5] == proof.wid
                && album[6] == "ost"
                && album[7] == proof.score
                && reason == "album-bind"
                && projected.refs.works.is_empty()
                && matches!(member.song.version, Version::Studio | Version::Unknown),
        )?;
        if let Some(rid) = row[5].as_str() {
            let works = "SELECT count(*) FROM work_recording WHERE rid=?";
            let veto = "SELECT count(*) FROM override_rule WHERE selector=?
                      AND (action='pin' OR (action='deny' AND target=?))";
            require(
                scalar(db, works, &[rid])? == "0" && scalar(db, veto, &[rid, &proof.wid])? == "0",
            )?;
        }
        projected.work(db, &proof.wid, "ost", proof.score, "kb")?;
        Status::Matched
    } else if !row[5].is_null() {
        require(reason == "accepted")?;
        Status::Matched
    } else if matches!(reason, "missing" | "unconfirmed") {
        Status::EvaluatedEmpty
    } else {
        require(
            !reason.is_empty()
                && reason.split(',').all(|part| {
                    matches!(
                        part,
                        "version"
                            | "duration"
                            | "title"
                            | "artist_id"
                            | "artist"
                            | "catalog"
                            | "recording-rule"
                            | "review"
                            | "public_id"
                            | "overflow"
                    )
                }),
        )?;
        Status::Rejected
    };
    projected.check(member, row)?;
    Ok(status)
}
pub(super) fn verify(
    verifier: &CandidateVerifier<'_>,
    kb: &Connection,
    db: &Connection,
    previous: &Connection,
    shard: &Shard,
    receipt: &BindingReceipt,
) -> Result<bool> {
    let identity = &shard.envelope.identity;
    let selected = shard
        .tasks
        .iter()
        .flat_map(Task::members)
        .map(|member| (member.library.clone(), member.song_id.clone()))
        .collect();
    let base = scan(previous, identity, &selected, true)?;
    let data = scan(db, identity, &selected, false)?;
    require(base.unchanged.finalize() == data.unchanged.finalize())?;
    let results: HashMap<_, _> = receipt
        .results
        .iter()
        .map(|entry| (entry.task_id.as_str(), entry))
        .collect();
    require(results.len() == shard.tasks.len())?;
    for task in &shard.tasks {
        let entry = results.get(task.id()).ok_or(Error::Invalid)?;
        match task {
            Task::Binding(binding) => require(
                entry.base_digest == binding.base_digest
                    && entry.member_digest == binding.member_digest,
            )?,
            Task::Album(album) => require(
                entry.base_digest == album.member_digest
                    && entry.member_digest.as_ref() == Some(&album.member_digest),
            )?,
        }
        let mut values = Vec::new();
        let mut status = Status::EvaluatedEmpty;
        for member in task.members() {
            let key = (member.library.clone(), member.song_id.clone());
            let row = data.bindings.get(&key).ok_or(Error::Invalid)?;
            let album = data.albums.get(&key).unwrap_or(&Value::Null);
            check_key(row, identity, member)?;
            if !album.is_null() {
                check_key(album, identity, member)?;
            }
            let outcome = check_row(verifier, kb, task, member, row, album)?;
            if status != Status::Matched && outcome != Status::EvaluatedEmpty {
                status = outcome;
            }
            values.push((row, album));
        }
        require(entry.status == status && entry.result_digest == digest(values)?)?;
    }
    Ok(base.has_rows)
}

#[cfg(test)]
pub(super) fn project_fixture(db: &Connection, member: &Member) -> Result<(usize, usize, usize)> {
    let mut projection = Projection::default();
    projection.recording(db, "recording", 950, member)?;
    require(projection.slots.len() == projection.refs.credits.len())?;
    Ok((
        projection.refs.works.len(),
        projection.refs.credits.len(),
        projection.truncated,
    ))
}
