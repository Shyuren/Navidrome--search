use super::*;
use rusqlite::{params, Connection};
use search_runtime::{
    isolation::{Policy, Record},
    journal::{hash, Source},
    knowledge::bundle as kb,
    projection_sha256,
    publish::PublishAuthority,
    sync::{self, Counts, Scan, Scope},
    AuthEpoch, BundleSchema, Kind, SnapshotBundle,
};
use std::path::Path;
struct Songs(Scope, Vec<Record>);
impl sync::Source for Songs {
    fn scan(&mut self, _: Option<i64>) -> sync::Result<Scan> {
        Ok(Scan {
            before: self.0.clone(),
            after: self.0.clone(),
            rows: self.1.clone(),
            complete: true,
            stable: true,
            scan: "songs".into(),
            authoritative_counts: Counts {
                song: 35,
                ..Default::default()
            },
        })
    }
}
fn publish(root: &Path, url: &str, rows: &[Doc]) -> PathBuf {
    let state = root.join("production");
    fs::create_dir(&state).unwrap();
    let mut writer = PublishAuthority::open(
        &state,
        Source {
            key: "navidrome",
            url,
            user: "local",
            index: state.join("index").to_str().unwrap(),
        },
        &hash(b"navidrome-v3"),
        true,
        |_| true,
    )
    .unwrap();
    let binding = writer.binding().unwrap();
    let scope = Scope {
        source_kind: sync::SourceKind::Api,
        source_key: binding.source_key.clone(),
        source_instance: binding.source_instance.clone(),
        owner_fingerprint: binding.owner_fingerprint.clone(),
        instance_uuid: "fixture".into(),
        canonical_url: Some(url.into()),
        db_file: None,
        db_identity: None,
        libraries: ["1".into()].into(),
        observed_libraries: ["1".into()].into(),
        schema: "v3".into(),
        id_generation: "1".into(),
        normalizer: "v3".into(),
        capabilities: ["song".into()].into(),
        authorization_epoch: AuthEpoch(0),
    };
    let records = rows
        .iter()
        .filter(|doc| doc.key.kind == Kind::Song)
        .map(|doc| Record {
            doc: search_sidecar::store::base_doc(doc),
            updated_at: 1,
            copies: vec![],
        })
        .collect();
    let policy = Policy {
        version: "v3".into(),
        ..Default::default()
    };
    let pair = sync::InventoryPair::read(&mut Songs(scope, records), &policy).unwrap();
    let base = writer.stage("base".into(), &pair, &policy, 1).unwrap();
    writer.publish_full(base, None).unwrap();
    let base = writer.active().unwrap().unwrap().stamp;
    let candidate = writer.stage("seed".into(), &pair, &policy, 2).unwrap();
    let versions: [String; 3] = serde_json::from_str(include_str!(
        "../../../search-runtime/src/knowledge/aliases/versions.json"
    ))
    .unwrap();
    let public = root.join("public.db");
    let database = Connection::open(&public).unwrap();
    database.execute_batch("CREATE TABLE meta(key PRIMARY KEY,value);CREATE TABLE work(wid PRIMARY KEY,title,media_type,parent_wid);INSERT INTO work VALUES('seed','高达SEED','anime',NULL);CREATE TABLE proof(proof_id PRIMARY KEY);INSERT INTO proof VALUES('proof');CREATE TABLE work_recording(wid,rid PRIMARY KEY,relation,proof_id,confidence);CREATE TABLE recording(rid PRIMARY KEY);CREATE TABLE credit(rid,pid,role,confidence);CREATE TABLE override_rule(selector,target,relation,action);CREATE TABLE alias(form,norm,kind,entity_id,priority,locale,raw,ambiguous);INSERT INTO alias VALUES('norm','高达seed','work','seed',0,'zh','高达SEED',0);").unwrap();
    let version = hash(b"seed");
    database.execute("INSERT INTO meta VALUES('kb_version',?1),('schema',?2),('rules_version',?3),('norm_version',?4)",params![version,kb::PUBLIC_SCHEMA,versions[1],versions[2]]).unwrap();
    let original = root.join("empty.db");
    let private = root.join("candidate.db");
    Connection::open(&original).unwrap().execute_batch("CREATE TABLE binding(instance,library,song,projection,kb_version,rid,scores,reason,refs,slots,truncated,confidence,locale,missing,sample,PRIMARY KEY(instance,library,song,projection,kb_version));CREATE TABLE album_work(instance,library,song,projection,kb_version,wid,relation,confidence,PRIMARY KEY(instance,library,song,projection,kb_version,wid,relation));").unwrap();
    fs::copy(&original, &private).unwrap();
    let bindings = Connection::open(&private).unwrap();
    let mut tasks = vec![];
    let mut results = std::collections::HashMap::new();
    for doc in pair.passes().0.public() {
        let song = &doc.key.id;
        let rid = format!(
            "private:recording:{}",
            hash(&fs::read(root.join("tracks").join(format!("{song}.wav"))).unwrap())
        );
        let number=song[1..3].parse::<usize>().unwrap();
        let relation=json!(if number>=16{"insert"}else if number.is_multiple_of(2){"ed"}else{"op"});
        let works:Vec<search_sidecar::wire::WorkRef>=serde_json::from_value(json!([{"work_id":"seed","title":"高达SEED","aliases":[],"media_type":"anime","relation":relation,"source":"kb","confidence":1000}])).unwrap();
        database
            .execute("INSERT OR IGNORE INTO recording VALUES(?)", [&rid])
            .unwrap();
        database
            .execute(
                "INSERT OR IGNORE INTO work_recording VALUES('seed',?,?,'proof',1000)",
                params![rid, relation.as_str().unwrap()],
            )
            .unwrap();
        let key = projection_sha256(&doc).unwrap();
        let refs = format!("{{\"works\":{}}}", serde_json::to_string(&works).unwrap());
        let row = json!([
            binding.source_instance,
            "1",
            song,
            key,
            version,
            rid,
            "[]",
            "accepted",
            refs,
            "[]",
            0,
            1000,
            "ja",
            "",
            null
        ]);
        bindings.execute("INSERT INTO binding VALUES(?, '1', ?, ?, ?, ?, '[]','accepted',?,'[]',0,1000,'ja','',NULL)",params![binding.source_instance,song,key,version,rid,refs]).unwrap();
        results.insert(
            song.clone(),
            hash(&serde_json::to_vec(&json!([[row, null]])).unwrap()),
        );
        tasks.push(kb::Task::Binding(Box::new(kb::BindingTask{task_id:String::new(),entity_instance:doc.instance.clone(),base_digest:key,authorized:true,deleted:false,isolation_state:"V".into(),album_id:None,member_digest:None,member:kb::Member{song_id:song.clone(),library:"1".into(),song:serde_json::from_value(json!({"title":doc.name,"artist":"","album":"","recording_id":"","artist_id":"","catalog":"","disc":0,"track":0,"year":null,"duration_ms":null,"version":"unknown","authorized":true,"deleted":false,"locale":"ja","sample_correct":null})).unwrap(),doc}})));
    }
    drop(database);
    drop(bindings);
    let file_hash = |path: &Path| hash(&fs::read(path).unwrap());
    let identity = kb::Identity {
        source_key: base.source_key,
        source_instance: base.source_instance,
        owner_fingerprint: base.owner_fingerprint,
        base_generation: base.generation,
        base_logical_revision: base.logical_revision,
        base_physical_revision: base.physical_revision,
        base_visible_seq: base.visible_seq,
        authorization_epoch: base.authorization_epoch,
        deletion_epoch: base.deletion_epoch,
        policy_version: base.policy_version,
        kb_version: version,
        kb_sha256: file_hash(&public),
        rules_version: versions[1].clone(),
        norm_version: versions[2].clone(),
        alias_version: hash(b"alias"),
        base_bindings_sha256: file_hash(&original),
    };
    let queue = kb::TaskQueue::open(&root.join("queue")).unwrap();
    let shard = queue.enqueue(identity.clone(), tasks).unwrap();
    let task_digest = shard.envelope.task_digest.clone();
    let folder = root.join(&task_digest);
    let sealed = folder.join(&identity.kb_sha256);
    fs::create_dir_all(&sealed).unwrap();
    fs::rename(public, sealed.join("work_kb.db")).unwrap();
    fs::rename(private, folder.join("bindings.db")).unwrap();
    let manifest = SnapshotBundle {
        schema: BundleSchema::V1,
        source_instance: identity.source_instance,
        owner_fingerprint: identity.owner_fingerprint,
        kb_version: identity.kb_version,
        kb_sha256: identity.kb_sha256,
        bindings_sha256: file_hash(&folder.join("bindings.db")),
        rules_version: identity.rules_version,
        norm_version: identity.norm_version,
        alias_version: identity.alias_version,
        base_generation: identity.base_generation,
        base_visible_seq: identity.base_visible_seq,
        policy_version: identity.policy_version,
        task_digest,
    };
    fs::write(
        folder.join("CURRENT"),
        json!({"kb_version":manifest.kb_version,"sha256":manifest.kb_sha256}).to_string(),
    )
    .unwrap();
    let bytes = serde_json::to_vec(&manifest).unwrap();
    fs::write(folder.join("bundle.json"), &bytes).unwrap();
    let entries:Vec<_>=shard.tasks.iter().map(|task|{let member=&task.members()[0];json!({"task_id":task.id(),"base_digest":projection_sha256(&member.doc).unwrap(),"member_digest":null,"status":"matched","result_digest":results[&member.song_id]})}).collect();
    fs::write(folder.join("receipt.json"),json!({"schema":"nd-search-binding-receipt/v1","task_digest":manifest.task_digest,"bundle_sha256":hash(&bytes),"bindings_sha256":manifest.bindings_sha256,"results":entries}).to_string()).unwrap();
    let verifier = kb::CandidateVerifier {
        root,
        queue: &queue,
        base_bindings: &original,
        rules_version: &manifest.rules_version,
        norm_version: &manifest.norm_version,
        album_proof: &|_, _| None,
    };
    writer
        .publish_full(candidate, Some((&verifier, &shard)))
        .unwrap();
    folder
}
pub async fn check(root: &Path, url: &str, rows: &[Doc], sub: &str, native: &str) {
    let folder = publish(root, url, rows);
    let mut config = RuntimeConfig {
        state: Some(root.join("production")),
        libraries: [1].into(),
        stock_version: Some("test".into()),
        ..Default::default()
    };
    config.http.upstream = url.parse().unwrap();
    config.aliases.work_root = Some(folder.clone());
    let edge = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = edge.local_addr().unwrap();
    let (stop, signal) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(serve(
        edge,
        config,
        None,
        async move { signal.await.unwrap() },
    ));
    assert!(send(addr, "/readyz", None).await.0.contains("200"));
    for path in [sub, native] {
        let (head, body) = send(addr, path, None).await;
        assert!(head.contains("200"), "{head} {body}");
        let data: Value = serde_json::from_str(&body).unwrap();
        verify(
            if path == sub {
                &data["subsonic-response"]["searchResult3"]["song"]
            } else {
                &data
            },
            root,
        );
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert!(inspect(&root.join("production")));
    for path in fs::read_dir(folder)
        .unwrap()
        .flatten()
        .map(|item| item.path())
        .filter(|path| path.is_dir())
    {
        assert_eq!(fs::read_dir(path).unwrap().count(), 1);
    }
}

#[path = "wan.rs"]
pub mod wan;
