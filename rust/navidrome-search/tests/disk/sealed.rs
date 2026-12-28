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
