use super::*;
use rusqlite::{params, Connection};
use search_runtime::{
    chain_digest,
    control::Observation,
    journal::{hash, Body, Evidence, Manifest, PublishIntent, Source},
    AuthEpoch, DeletionEpoch, LogicalRevision, PhysicalRevision, VisibleSeq,
};
use search_sidecar::{
    ingest::{projection_digest, WorkKbConfig},
    store::{KbIdentity, KbSnapshot, WorkKbSnapshot},
    wire::*,
    Store,
};
use std::path::Path;

fn silence(samples: u32) -> Vec<u8> {
    let mut bytes = b"RIFF".to_vec();
    bytes.extend((36 + samples).to_le_bytes());
    bytes.extend(b"WAVEfmt ");
    bytes.extend(16_u32.to_le_bytes());
    bytes.extend([1, 0, 1, 0]);
    bytes.extend(8000_u32.to_le_bytes());
    bytes.extend(8000_u32.to_le_bytes());
    bytes.extend([1, 0, 8, 0]);
    bytes.extend(b"data");
    bytes.extend(samples.to_le_bytes());
    bytes.resize(44 + samples as usize, 128);
    bytes
}

pub fn build(root: &Path, url: &str) -> Authority {
    let state = root.join("state");
    let index = root.join("index");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&index).unwrap();
    let control = CoordinatorControl::open(
        &state,
        Source {
            key: "test",
            url,
            user: "reader",
            index: index.to_str().unwrap(),
        },
        true,
    )
    .unwrap();
    let binding = control.binding().unwrap();
    let version = "a".repeat(64);
    let versions: [String; 3] = serde_json::from_str(include_str!(
        "../../../search-runtime/src/knowledge/aliases/versions.json"
    ))
    .unwrap();
    let public = root.join("work_kb.db");
    let db = Connection::open(&public).unwrap();
    db.execute_batch(
        "CREATE TABLE meta(key PRIMARY KEY,value);
        CREATE TABLE alias(form,norm,kind,entity_id,priority,locale,raw,ambiguous);
        INSERT INTO alias VALUES('norm','高达seed','work','seed',0,'zh','高达SEED',0);
        CREATE TABLE work(wid PRIMARY KEY,title,parent_wid);
        INSERT INTO work VALUES('seed','高达SEED',NULL);",
    )
    .unwrap();
    db.execute("INSERT INTO meta VALUES('kb_version',?1),('schema',?2),('rules_version',?3),('norm_version',?4)",params![version,versions[0],versions[1],versions[2]]).unwrap();
    drop(db);
    let sha = hash(&fs::read(&public).unwrap());
    fs::create_dir(root.join(&sha)).unwrap();
    fs::rename(public, root.join(&sha).join("work_kb.db")).unwrap();
    fs::write(
        root.join("CURRENT"),
        json!({"sha256":sha,"kb_version":version}).to_string(),
    )
    .unwrap();
    std::env::set_var("WORK_KB_SNAPSHOT_DIR", root);
    let bindings = root.join("bindings.db");
    let db = Connection::open(&bindings).unwrap();
    db.execute_batch("CREATE TABLE binding(instance,library,song,projection,kb_version,refs,slots,rid,PRIMARY KEY(instance,library,song,projection,kb_version)); BEGIN").unwrap();
    let mut rows = Vec::new();
    let tracks = root.join("tracks");
    fs::create_dir(&tracks).unwrap();
    let doc = |kind: &str, id: &str, name: &str| -> Doc {
        Doc {
            key: EntityRef {
                kind: match kind {
                    "song" => Kind::Song,
                    "artist" => Kind::Artist,
                    "album" => Kind::Album,
                    _ => unreachable!(),
                },
                id: id.into(),
            },
            library: "1".into(),
            instance: id.into(),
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
        }
    };
    for (song, count) in [7, 3, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]
        .into_iter()
        .enumerate()
    {
        let title = match song {
            0 => "FIND THE WAY",
            1 => "Believe",
            16 => "焰之扉",
            17 => "Meteor",
            18 => "水の証",
            19 => "望郷",
            _ => "theme",
        };
        let relation = if song >= 16 {
            "insert"
        } else if song % 2 == 0 {
            "ed"
        } else {
            "op"
        };
        let audio = silence(8000 + song as u32 * 2);
        for copy in 0..count {
            let id = format!("s{song:02}-{copy}");
            let file = tracks.join(format!("{id}.wav"));
            fs::write(&file, &audio).unwrap();
            let row = doc("song", &id, title);
            let refs = json!({"works":[{"work_id":"seed","title":"高达SEED","aliases":[],"media_type":"anime","relation":relation,"source":"kb","confidence":1000}]});
            db.execute(
                "INSERT INTO binding VALUES(?1,'1',?2,?3,?4,?5,'[]',?6)",
                params![
                    binding.source_instance,
                    id,
                    projection_digest(&row).unwrap(),
                    version,
                    refs.to_string(),
                    format!("private:recording:{}", hash(&fs::read(file).unwrap()))
                ],
            )
            .unwrap();
            rows.push(row);
        }
    }
    assert_eq!(rows.len(), 35);
    db.execute_batch("COMMIT").unwrap();
    drop(db);
    for kind in ["album", "artist"] {
        for suffix in ["a", "b"] {
            rows.push(doc(kind, &format!("{kind}-{suffix}"), "nimbus"));
        }
    }
    let private_source = fs::read(&bindings).unwrap();
    let identity = KbIdentity {
        source_instance: binding.source_instance.clone(),
        version: version.clone(),
        bindings_digest: hash(&private_source),
        dictionary_digest: versions[2].clone(),
        format: 1,
    };
    let config = WorkKbConfig {
        identity: identity.clone(),
        bindings,
        base_socket: Default::default(),
        enhanced_socket: Default::default(),
    };
    let snapshot = WorkKbSnapshot::open(&index, &config).unwrap();
    for row in &mut rows {
        snapshot.lookup(row).unwrap().apply(row);
    }
    drop(snapshot);
    let open = || {
        Catalog::open_with_kb(
            &index,
            &binding.owner_fingerprint,
            &"b".repeat(64),
            Some(Arc::new(WorkKbSnapshot::open(&index, &config).unwrap())),
        )
        .unwrap()
    };
    let catalog = open();
    let rid = "0".repeat(32);
    let tx = catalog
        .begin(Begin {
            v: 1,
            rid: rid.clone(),
            budget_ms: 5000,
            gen: "g".into(),
            parent: None,
            base_seq: 0,
            schema: "b".repeat(64),
            owner: binding.owner_fingerprint.clone(),
        })
        .unwrap()
        .tx;
    let parts = vec![batch_hash(&rows).unwrap()];
    catalog
        .batch(Batch {
            v: 1,
            rid: rid.clone(),
            budget_ms: 5000,
            tx: tx.clone(),
            part: 0,
            sha256: hex(&parts[0]),
            rows,
        })
        .unwrap();
    let counts = vec![35, 2, 2];
    let digest = chain_digest(&parts);
    catalog
        .publish(Publish {
            v: 1,
            rid,
            budget_ms: 5000,
            tx: tx.clone(),
            parent: None,
            through: 0,
            counts: counts.clone(),
            digest: digest.clone(),
        })
        .unwrap();
    drop(catalog);
    let catalog = Arc::new(open());
    let rows = catalog.documents().unwrap();
    let shadow = canonical(&rows).unwrap();
    let (generation, seq) = catalog.current().unwrap();
    let stamp = ReadStamp {
        source_key: binding.source_key,
        source_instance: binding.source_instance,
        owner_fingerprint: binding.owner_fingerprint,
        generation,
        logical_revision: LogicalRevision(0),
        physical_revision: PhysicalRevision(1),
        visible_seq: VisibleSeq(seq),
        authorization_epoch: AuthEpoch(0),
        deletion_epoch: DeletionEpoch(0),
        policy_version: "adr09".into(),
        kb_version: version,
        bindings_digest: identity.bindings_digest,
        alias_version: "initial".into(),
    };
    let active = Manifest {
        stamp: stamp.clone(),
        source_digest: hash(&private_source),
        chain_digest: digest.clone(),
        shadow_digest: hash(&shadow),
    };
    let evidence = Evidence {
        active: active.clone(),
        latest: active.clone(),
        reader: stamp,
        private_source,
        parts,
        shadow,
    };
    control
        .prepare(PublishIntent {
            target: active,
            forward: None,
            body: Body::Publish {
                tx,
                parent: None,
                through: 0,
                counts,
                digest,
            },
            fences: vec![],
        })
        .unwrap();
    control
        .publish(|intent| Observation::Applied(Box::new(evidence.clone()), intent.receipt()))
        .unwrap();
    Authority {
        control,
        catalog,
        rows,
        evidence,
    }
}
