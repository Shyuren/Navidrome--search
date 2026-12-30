use super::*;
use rusqlite::{params, Connection};
use search_runtime::publish::SealedBindings;
use std::{
    path::Path,
    process::{Command, Stdio},
};

fn listing(root: &Path) -> HashSet<PathBuf> {
    let mut files = HashSet::new();
    for item in fs::read_dir(root).unwrap() {
        let path = item.unwrap().path();
        if path.is_dir() {
            files.extend(listing(&path));
        }
        files.insert(path);
    }
    files
}

fn verify_keys(state: &Path, bindings: &Path, version: &str) {
    let private = Connection::open_with_flags(bindings, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let expected: usize = private.query_row("SELECT count(*) FROM binding", [], |row| row.get(0)).unwrap();
    let mut verified = 0;
    for entry in fs::read_dir(state).unwrap() {
        let entry = entry.unwrap();
        if !entry.file_type().unwrap().is_file() {
            continue;
        }
        let Ok(cp) = serde_json::from_slice::<search_runtime::sync::Checkpoint>(&fs::read(entry.path()).unwrap()) else {
            continue;
        };
        for mut doc in cp.rows.into_iter().filter_map(|row| row.public) {
            doc.instance.clone_from(&doc.key.id);
            let key = search_runtime::projection_key("fixture", &doc, version).unwrap();
            let hash: String = private.query_row("SELECT projection FROM binding WHERE instance=? AND library=? AND song=? AND kb_version=?", params![key.instance, key.library, key.song, key.kb_version], |row| row.get(0)).unwrap();
            assert_eq!(hash, key.projection);
            verified += 1;
        }
    }
    assert_eq!(verified, expected);
}

pub async fn check(root: &Path, url: &str, rows: &[Doc], sub: &str, mock: &Mock) {
    let mut rows = rows.to_vec();
    let template = rows
        .iter()
        .find(|doc| doc.key.kind == search_runtime::Kind::Song)
        .unwrap()
        .clone();
    for id in ["pin-zero", "pin-absent", "album-null-rid", "album-empty-rid"] {
        let mut doc = template.clone();
        doc.key.id = id.into();
        doc.instance = id.into();
        doc.name = id.into();
        rows.push(doc);
    }
    let rows = rows.as_slice();
    let snapshot = root.join("sealed");
    fs::create_dir(&snapshot).unwrap();
    let mut oracle = Command::new("python3")
        .args(["-B", "tests/disk/sealed.py"])
        .arg(&snapshot)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    serde_json::to_writer(oracle.stdin.take().unwrap(), rows).unwrap();
    assert!(oracle.wait().unwrap().success());
    let version = "a".repeat(64);
    let bindings = snapshot.join("bindings.db");
    let before = listing(&snapshot);
    for file in before
        .iter()
        .filter(|file| file.extension().is_some_and(|ext| ext == "db"))
    {
        for suffix in ["-wal", "-shm", "-journal"] {
            let mut companion = file.as_os_str().to_owned();
            companion.push(suffix);
            fs::write(&companion, []).unwrap();
            assert!(
                SealedBindings::open(&snapshot, &bindings, "fixture".into(), version.clone())
                    .is_err()
            );
            fs::remove_file(&companion).unwrap();
        }
    }
    let path = root.join("wal.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch("PRAGMA journal_mode=WAL;CREATE TABLE property(key,value);INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1');CREATE TABLE library(id INTEGER PRIMARY KEY);INSERT INTO library VALUES(1);CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at,genre,year,duration_ms,recording_mbid,isrc,missing);CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at);CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at);").unwrap();
    for row in rows
        .iter()
        .filter(|row| row.key.kind == search_runtime::Kind::Song)
    {
        db.execute("INSERT INTO media_file VALUES(?,?,1,'2026-12-27T10:00:00Z','Anime',2002,123456,'mb','isrc',0)",params![row.key.id,row.name]).unwrap();
    }
    std::env::set_var("WORK_KB_SOURCE_INSTANCE", "fixture");
    let state = root.join("sealed-state");
    mock.mode.store(4, SeqCst);
    for restart in [false, true] {
        let mut config = RuntimeConfig {
            state: Some(state.clone()),
            libraries: [1].into(),
            stock_version: Some("test".into()),
            bindings: Some(bindings.clone()),
            ..Default::default()
        };
        config.aliases.work_root = Some(snapshot.clone());
        config.aliases.kb_version = Some(version.clone());
        config.sync.mode = "db";
        config.sync.db = Some(path.clone());
        config.sync.interval = Some(Duration::from_secs(1));
        config.http.upstream = url.parse().unwrap();
        let edge = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = edge.local_addr().unwrap();
        let (stop, signal) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(serve(
            edge,
            config,
            None,
            async move { signal.await.unwrap() },
        ));
        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                let (_, body) = send(addr, "/statusz", None).await;
                let status: Value = serde_json::from_str(&body).unwrap();
                assert_eq!(status["errors"], 0, "{body}");
                if status["ready"] == true {
                    assert_eq!(status["kb_version"], version);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap();
        if !restart {
            verify_keys(&state, &bindings, &version);
        }
        assert!(inspect(&state));

        let (head, body) = send(addr, sub, None).await;
        assert!(head.contains("200"), "{head} {body}");
        verify(
            &serde_json::from_str::<Value>(&body).unwrap()["subsonic-response"]["searchResult3"]
                ["song"],
            root,
        );
        if !restart {
            for (mode, status) in [(4, "200"), (5, "502"), (6, "502")] {
                mock.mode.store(mode, SeqCst);
                for format in ["json", "xml"] {
                    let (head, body) = send(
                        addr,
                        &format!("/rest/search3.view?query=Meteor&songCount=1&f={format}"),
                        None,
                    )
                    .await;
                    assert!(head.contains(status), "{head} {body}");
                    if mode == 4 {
                        assert!(body.contains("Meteor"));
                    }
                }
            }
            mock.mode.store(4, SeqCst);
            db.execute("UPDATE media_file SET updated_at='2026-12-27T10:00:01Z',title='Different' WHERE id='s00-0'",[]).unwrap();
            tokio::time::timeout(Duration::from_secs(8), async {
                loop {
                    let (_, body) = send(addr, "/statusz", None).await;
                    let state: Value = serde_json::from_str(&body).unwrap();
                    assert_eq!(state["errors"], 0, "{body}");
                    if state["seq"] == 1 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .unwrap();
        }
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
        assert_eq!(listing(&snapshot), before);
    }
    mock.mode.store(0, SeqCst);
}

async fn status(addr: SocketAddr) -> Value {
    let (_, body) = send(addr, "/statusz", None).await;
    serde_json::from_str(&body).unwrap()
}

async fn wait_status(addr: SocketAddr, predicate: impl Fn(&Value) -> bool) -> Value {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let value = status(addr).await;
            assert_eq!(value["errors"], 0, "{value}");
            if value["ready"] == true && predicate(&value) {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap()
}

fn snapshot(root: &Path, rows: &[Doc], version: Option<&str>) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    fs::create_dir(root).unwrap();
    let mut oracle = Command::new("python3").args(["-B", "tests/disk/sealed.py"])
        .arg(root).stdin(Stdio::piped()).spawn().unwrap();
    serde_json::to_writer(oracle.stdin.take().unwrap(), rows).unwrap();
    assert!(oracle.wait().unwrap().success());
    let bindings = root.join("bindings.db");
    if let Some(version) = version {
        let current: Value = serde_json::from_slice(&fs::read(root.join("CURRENT")).unwrap()).unwrap();
        let db = root.join(current["sha256"].as_str().unwrap()).join("work_kb.db");
        for path in [&db, &bindings] {
            fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();
        }
        let connection = Connection::open(&db).unwrap();
        connection.execute("UPDATE meta SET value=? WHERE key='kb_version'", [version]).unwrap();
        connection.execute_batch("INSERT INTO entity VALUES('delta-work','work'); INSERT INTO work VALUES('delta-work','Delta Fixture','anime',NULL,NULL); INSERT INTO alias VALUES('work','delta-work','en','Delta Fixture','delta fixture','norm',0,0);").unwrap();
        drop(connection);
        let connection = Connection::open(&bindings).unwrap();
        connection.execute("UPDATE binding SET kb_version=?", [version]).unwrap();
        connection.execute("UPDATE album_work SET kb_version=?", [version]).unwrap();
        drop(connection);
        for path in [&db, &bindings] {
            fs::set_permissions(path, fs::Permissions::from_mode(0o444)).unwrap();
        }
        let sha = search_runtime::journal::hash(&fs::read(&db).unwrap());
        fs::create_dir(root.join(&sha)).unwrap();
        fs::rename(db, root.join(&sha).join("work_kb.db")).unwrap();
        fs::write(root.join("CURRENT"), json!({"sha256":sha,"kb_version":version}).to_string()).unwrap();
    } else {
        fs::set_permissions(&bindings, fs::Permissions::from_mode(0o644)).unwrap();
        let connection = Connection::open(&bindings).unwrap();
        connection.execute("DELETE FROM binding WHERE song IN ('s18-0','s19-0')", []).unwrap();
        drop(connection);
        fs::set_permissions(&bindings, fs::Permissions::from_mode(0o444)).unwrap();
    }
    bindings
}

pub(super) mod api_reprojection;

async fn start_delta(config: RuntimeConfig) -> (SocketAddr, tokio::sync::oneshot::Sender<()>, tokio::task::JoinHandle<std::io::Result<()>>) {
    let edge = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = edge.local_addr().unwrap();
    let (stop, signal) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let result = serve(edge, config, None, async move { let _ = signal.await; }).await;
        if let Err(error) = &result { eprintln!("fixture runtime: {error}"); }
        result
    });
    (addr, stop, task)
}

pub async fn transitions(root: &Path, url: &str, source: &[Doc], mock: &Mock) {
    fs::create_dir(root).unwrap();
    let mut docs = source.to_vec();
    let template = source.iter().find(|doc| doc.key.kind == search_runtime::Kind::Song).unwrap();
    for id in ["pin-zero", "pin-absent", "album-null-rid", "album-empty-rid"] {
        let mut doc = template.clone();
        doc.key.id = id.into();
        doc.instance = id.into();
        doc.name = id.into();
        docs.push(doc);
    }
    let old = root.join("old");
    let new = root.join("new");
    let new_version = "b".repeat(64);
    let old_bindings = snapshot(&old, &docs, None);
    let new_bindings = snapshot(&new, &docs, Some(&new_version));
    let db_path = root.join("navidrome.db");
    let db = Connection::open(&db_path).unwrap();
    db.execute_batch("PRAGMA journal_mode=WAL;CREATE TABLE property(key,value);INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1');CREATE TABLE library(id INTEGER PRIMARY KEY);INSERT INTO library VALUES(1);CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at,genre,year,duration_ms,recording_mbid,isrc,missing);CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at);CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at);").unwrap();
    for row in docs.iter().filter(|doc| doc.key.kind == search_runtime::Kind::Song) {
        db.execute("INSERT INTO media_file VALUES(?,?,1,'2026-12-27T10:00:00Z','Anime',2002,123456,'mb','isrc',0)",params![row.key.id,row.name]).unwrap();
    }
    let state = root.join("state");
    let dropbox = root.join("rebind").join("delta");
    fs::create_dir_all(&dropbox).unwrap();
    let config = |snapshot: &Path, bindings: &Path, version: &str| {
        let mut config = RuntimeConfig {
            state: Some(state.clone()), libraries: [1].into(), stock_version: Some("test".into()),
            bindings: Some(bindings.to_owned()), rebind: dropbox.parent().map(Path::to_owned), ..Default::default()
        };
        config.aliases.work_root = Some(snapshot.to_owned());
        config.aliases.kb_version = Some(version.into());
        config.sync.mode = "db";
        config.sync.db = Some(db_path.clone());
        config.sync.interval = Some(Duration::from_secs(1));
        config.http.upstream = url.parse().unwrap();
        config
    };
    mock.mode.store(4, SeqCst);
    let (addr, stop, task) = start_delta(config(&old, &old_bindings, &"a".repeat(64))).await;
    let initial = wait_status(addr, |_| true).await;
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    mock.scans.store(0, SeqCst);
    fs::remove_dir_all(&old).unwrap();
    let (addr, stop, task) = start_delta(config(&new, &new_bindings, &new_version)).await;
    let projected = wait_status(addr, |status| status["last_poll"] == "ok").await;
    assert_ne!(projected["generation"], initial["generation"]);
    assert_eq!(projected["last_publish"], "local_reprojection", "{projected}");
    assert_eq!(projected["kb_version"], new_version);
    assert_eq!(mock.scans.load(SeqCst), 0);

    let lookup = "/rest/search3.view?query=Delta%20Fixture&songCount=20&f=json";
    let results = |body: &str| -> Vec<String> {
        serde_json::from_str::<Value>(body).unwrap()["subsonic-response"]["searchResult3"]["song"]
            .as_array().unwrap().iter().map(|entry| entry["id"].as_str().unwrap().to_owned()).collect()
    };
    let restored = "/rest/search3.view?query=%E9%AB%98%E8%BE%BESEED&songCount=20&f=json";
    let check_hits = |body: String| {
        let ids = results(&body);
        for id in ["s18-0", "s19-0"] { assert!(ids.iter().any(|found| found == id), "{body}"); }
    };
    check_hits(send(addr, restored, None).await.1);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (addr, stop, task) = start_delta(config(&new, &new_bindings, &new_version)).await;
    let cold = wait_status(addr, |status| status["last_poll"] == "ok").await;
    assert_eq!(cold["generation"], projected["generation"]);
    assert_eq!(cold["seq"], projected["seq"]);
    assert_eq!(cold["last_publish"], "recovered");
    check_hits(send(addr, restored, None).await.1);

    let db = Connection::open_with_flags(&new_bindings, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let entries = [("s18-0", "recording:19"), ("s19-0", "recording:20")].into_iter().map(|(id, rid)| {
        let projection: String = db.query_row("SELECT projection FROM binding WHERE song=?", [id], |row| row.get(0)).unwrap();
        json!({"song_id":id,"projection":projection,"works":[{"work_id":"delta-work","relation":"op","confidence":999}],"rid":rid})
    }).collect::<Vec<_>>();
    let packet = json!({"schema":"nd-search-delta-rebind/v1","bundle_id":"valid","kb_version":new_version,"source_instance":"fixture","library":"1","base_generation":projected["generation"],"base_visible_seq":projected["seq"],"entries":entries});
    let send_packet = |file: &str, mut body: Value, tamper: bool| {
        body.sort_all_objects();
        body["bindings_sha256"] = search_runtime::journal::hash(&serde_json::to_vec(&body).unwrap()).into();
        if tamper {
            body["bindings_sha256"] = "0".repeat(64).into();
        }
        let temp = dropbox.join("incoming.part");
        fs::write(&temp, serde_json::to_vec(&body).unwrap()).unwrap();
        fs::rename(temp, dropbox.join(file)).unwrap();
    };
    for (file, mut bad, tamper) in [("digest.json", packet.clone(), true), ("generation.json", packet.clone(), false), ("projection.json", packet.clone(), false)] {
        bad["bundle_id"] = file.trim_end_matches(".json").into();
        if file == "generation.json" { bad["base_generation"] = "wrong".into(); }
        if file == "projection.json" { bad["entries"][1]["projection"] = "0".repeat(64).into(); }
        send_packet(file, bad, tamper);
    }
    let check_ready = || async {
        let (head, body) = send(addr, "/readyz", None).await;
        assert!(head.contains("200"), "{head} {body}");
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while fs::read_dir(&dropbox).unwrap().any(|file| file.unwrap().path().extension().is_some_and(|ext| ext == "json")) {
            check_ready().await;
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }).await.unwrap();
    assert_eq!(fs::read_dir(dropbox.join("rejected")).unwrap().count(), 3);
    assert_eq!(status(addr).await["seq"], projected["seq"]);
    send_packet("valid.json", packet, false);
    let applied = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            check_ready().await;
            let value = status(addr).await;
            assert_eq!(value["errors"], 0, "{value}");
            if value["last_publish"] == "delta_rebind" { break value; }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }).await.unwrap();
    assert_eq!(applied["generation"], projected["generation"]);
    assert_eq!(applied["seq"].as_u64().unwrap(), projected["seq"].as_u64().unwrap()+2);
    check_hits(send(addr, lookup, None).await.1);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (addr, stop, task) = start_delta(config(&new, &new_bindings, &new_version)).await;
    let recovered = wait_status(addr, |status| status["last_poll"] == "ok").await;
    assert_eq!(recovered["last_publish"], "recovered");
    assert_eq!(recovered["seq"], applied["seq"]);
    assert_eq!(recovered["generation"], applied["generation"]);
    check_hits(send(addr, lookup, None).await.1);
    assert_eq!(mock.scans.load(SeqCst), 0);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let shard = listing(&state).into_iter().find(|path| {
        path.file_name().is_some_and(|name| name == "0.json")
            && path.parent().and_then(Path::file_name).is_some_and(|name| {
                name.to_str() == projected["generation"].as_str()
            })
    }).unwrap();
    let mut bytes = fs::read(&shard).unwrap();
    bytes[0] ^= 1;
    fs::write(&shard, bytes).unwrap();
    let third = root.join("third");
    let third_version = "c".repeat(64);
    let third_bindings = snapshot(&third, &docs, Some(&third_version));
    let (_, _stop, task) = start_delta(config(&third, &third_bindings, &third_version)).await;
    assert!(tokio::time::timeout(Duration::from_secs(12), task).await.unwrap().unwrap().is_err());
    assert_eq!(mock.scans.load(SeqCst), 0);
    mock.mode.store(0, SeqCst);
}
