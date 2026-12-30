//! Real disk readers, 135 distinct recordings and a 129-hit overflow prefix.
//! The custom alias forces extension-only hydration through the same fences.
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
                song: self.1.len(),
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
    database.execute_batch("CREATE TABLE meta(key PRIMARY KEY,value);CREATE TABLE work(wid PRIMARY KEY,title,media_type,parent_wid);INSERT INTO work VALUES('seed','高达00','anime',NULL);CREATE TABLE proof(proof_id PRIMARY KEY);INSERT INTO proof VALUES('proof');CREATE TABLE work_recording(wid,rid PRIMARY KEY,relation,proof_id,confidence);CREATE TABLE recording(rid PRIMARY KEY);CREATE TABLE credit(rid,pid,role,confidence);CREATE TABLE override_rule(selector,target,relation,action);CREATE TABLE alias(form,norm,kind,entity_id,priority,locale,raw,ambiguous);INSERT INTO alias VALUES('norm','高达00','work','seed',0,'zh','高达00',0);").unwrap();
    database
        .execute(
            "INSERT INTO alias VALUES('norm','扩展作品','work','seed',0,'zh','扩展作品',0)",
            [],
        )
        .unwrap();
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
        let number = song[1..3].parse::<usize>().unwrap();
        let relation = json!(if number >= 16 {
            "insert"
        } else if number.is_multiple_of(2) {
            "ed"
        } else {
            "op"
        });
        let works:Vec<search_sidecar::wire::WorkRef>=serde_json::from_value(json!([{"work_id":"seed","title":"高达00","aliases":["扩展作品"],"media_type":"anime","relation":relation,"source":"kb","confidence":1000}])).unwrap();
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
pub async fn check(parent: &Path, templates: &[Doc]) {
    let root = parent.join("overflow");
    fs::create_dir_all(root.join("tracks")).unwrap();
    let template = templates.iter().find(|d| d.key.kind == Kind::Song).unwrap();
    let rows: Vec<_> = (0..135)
        .map(|i| {
            let mut doc = template.clone();
            doc.key.id = format!("s00-{i:03}");
            doc.instance.clone_from(&doc.key.id);
            doc.name = format!("Theme {i}");
            fs::write(
                root.join("tracks").join(format!("{}.wav", doc.key.id)),
                i.to_string(),
            )
            .unwrap();
            doc
        })
        .collect();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", upstream.local_addr().unwrap());
    let folder = publish(&root, &url, &rows);
    let router = Router::new().fallback(move |r: Request| {
        let rows = rows.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            let query = r.uri().query().unwrap_or_default();
            let folders = r.uri().path() == "/rest/getMusicFolders.view";
            let selected: Vec<_> = query.split('&').filter_map(|p| p.strip_prefix("id=")).map(|id| {
                let doc = rows.iter().find(|d| d.key.id == id).unwrap();
                json!({"id":doc.key.id,"instance":doc.instance,"musicFolderId":1,"title":doc.name})
            }).collect();
            if r.uri().path() == "/api/song" {
                assert!(!selected.is_empty(), "unexpected Native fallback");
                return json!(selected).to_string();
            }
            assert!(
                folders || r.uri().path() == "/rest/getSong.view",
                "unexpected Subsonic fallback"
            );
            if query.contains("f=xml") {
                let node = if folders {
                    "<musicFolders><musicFolder id=\"1\"/></musicFolders>".into()
                } else {
                    format!(r#"<song id={} instance={} title={} musicFolderId="1"/>"#,
                        selected[0]["id"], selected[0]["instance"], selected[0]["title"])
                };
                return format!(r#"<subsonic-response xmlns="http://subsonic.org/restapi" status="ok" serverVersion="test">{node}</subsonic-response>"#);
            }
            let mut frame = json!({"status":"ok","serverVersion":"test"});
            if folders {
                frame["musicFolders"] = json!({"musicFolder":[{"id":1}]});
            } else {
                frame["song"] = selected[0].clone();
            }
            json!({"subsonic-response":frame}).to_string()
        }
    });
    let server = tokio::spawn(async move { axum::serve(upstream, router).await.unwrap() });
    let mut config = RuntimeConfig {
        state: Some(root.join("production")),
        wan: true,
        libraries: [1].into(),
        stock_version: Some("test".into()),
        ..Default::default()
    };
    config.http.upstream = url.parse().unwrap();
    config.aliases.work_root = Some(folder);
    let aliases = root.join("aliases.json");
    fs::write(
        &aliases,
        r#"{"song_queries":{"OverflowTrigger":["高达00","扩展作品"]}}"#,
    )
    .unwrap();
    config.aliases.custom = Some(aliases);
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
    let mut previous_extensions = 0;
    let mut previous_work_candidates = 0;
    for query in ["%E9%AB%98%E8%BE%BE00", "OverflowTrigger"] {
        for count in [64, 128, 129, 200] {
            for format in ["json", "xml", "native"] {
                let path = if format == "native" {
                    format!("/api/song?q={query}&_end={count}")
                } else {
                    format!("/rest/search3.view?query={query}&songCount={count}&albumCount=0&artistCount=0&f={format}")
                };
                let (head, body) = send(addr, &path, None).await;
                let (_, status) = send(addr, "/statusz", None).await;
                assert!(
                    head.starts_with("http/1.1 200 "),
                    "{path} {head} {body} {status}"
                );
                let list: Value = if format == "native" {
                    serde_json::from_str(&body).unwrap()
                } else if format == "json" {
                    serde_json::from_str::<Value>(&body).unwrap()["subsonic-response"]
                        ["searchResult3"]["song"]
                        .clone()
                } else {
                    Value::Array(body.split("<song ").skip(1).map(|s| json!({"id":s.split_once("id=\"").unwrap().1.split_once('"').unwrap().0})).collect())
                };
                let list = list.as_array().unwrap();
                assert_eq!(list.len(), count.min(128), "{path}");
                assert_eq!(
                    list.iter()
                        .map(|row| row["id"].as_str().unwrap())
                        .collect::<HashSet<_>>()
                        .len(),
                    list.len()
                );
                let counts = &serde_json::from_str::<Value>(&status).unwrap()["search_counts"];
                assert_eq!(counts["subsonic_503_commit"], 0);
                assert_eq!(counts["native_503_commit"], 0);
                assert_eq!(counts["subsonic_fallback"], 0);
                assert_eq!(counts["native_fallback"], 0);
                assert!(
                    counts["work_candidates"].as_u64().unwrap() >= 129,
                    "{path} {status}"
                );
                if query == "OverflowTrigger" {
                    assert_eq!(
                        counts["work_candidates"].as_u64().unwrap() - previous_work_candidates,
                        258,
                        "{status}"
                    );
                    assert_eq!(
                        counts["extensions_merged"].as_u64().unwrap() - previous_extensions,
                        129,
                        "{status}"
                    );
                }
                previous_extensions = counts["extensions_merged"].as_u64().unwrap();
                previous_work_candidates = counts["work_candidates"].as_u64().unwrap();
            }
        }
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    server.abort();
}
