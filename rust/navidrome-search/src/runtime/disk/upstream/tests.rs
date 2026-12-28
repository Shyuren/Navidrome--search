use super::*;
use axum::{response::IntoResponse, Router};
use rusqlite::Connection;
use search_runtime::{isolation::Policy, DeletionEpoch, LogicalRevision, PhysicalRevision};
use std::{
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "search-missing-row-{:016x}",
            getrandom::u64().unwrap()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn upstream(config: SyncConfig, url: String) -> (Upstream, watch::Sender<sync::Cancellation>) {
    let (stop, watch) = watch::channel(sync::Cancellation::default());
    let pool = Pool::new(crate::config::Config {
        upstream: url.parse().unwrap(),
        ..Default::default()
    })
    .unwrap();
    (
        Upstream::new(
            config,
            Binding {
                source_key: "source".into(),
                source_instance: "instance".into(),
                owner_fingerprint: "owner".into(),
                index_identity: "index".into(),
            },
            pool,
            url,
            watch,
        ),
        stop,
    )
}

fn reject_deletion(root: &Temp, source: &mut impl Source) {
    let policy = Policy {
        version: "v3".into(),
        ..Default::default()
    };
    let baseline = sync::InventoryPair::read(source, &policy).unwrap();
    let public = baseline.passes().0.public();
    assert_eq!(public.len(), 2);
    let removed = public.iter().find(|row| row.key.id == "gone").unwrap();
    let checkpoint = sync::Checkpoint::baseline(
        &baseline,
        &policy,
        sync::Position {
            generation: "generation".into(),
            logical_rev: LogicalRevision(0),
            physical_rev: PhysicalRevision(0),
            seq: -1,
        },
        sync::Binding {
            kb_version: "none".into(),
            bindings_digest: hash(&[]),
            alias_version: "none".into(),
        },
        DeletionEpoch(0),
        0,
    )
    .unwrap();
    let outbox = sync::Outbox::open(&root.0.join("outbox.db"), &checkpoint).unwrap();
    assert_eq!(
        outbox.inventory(
            &checkpoint,
            source,
            &policy,
            1,
            [search_runtime::isolation::Identity::of(removed)].into(),
        ),
        Err(Error::Drift)
    );
    assert_eq!(outbox.current().unwrap(), checkpoint);
    assert!(outbox.pending().unwrap().is_none());
    assert!(outbox.fences().unwrap().is_empty());

    let stable = sync::InventoryPair::read(source, &policy).unwrap();
    let public = stable.passes().0.public();
    assert_eq!(public.len(), 1);
    assert_eq!(public[0].key.id, "live");
}

#[tokio::test]
async fn api_inventory_rejects_missing_song_library_drift() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let passes = Arc::new(AtomicUsize::new(0));
    let app = Router::new().fallback(move |request: Request| {
        let pass = if request.uri().path() == "/api/song" {
            passes.fetch_add(1, Ordering::SeqCst)
        } else {
            0
        };
        async move {
            match request.uri().path() {
                "/auth/login" => json!({"token":"test", "instanceUuid":"fixture", "idGeneration":1}).to_string().into_response(),
                "/rest/getMusicFolders.view" => json!({"subsonic-response":{"status":"ok","musicFolders":{"musicFolder":[{"id":1},{"id":2}]}}}).to_string().into_response(),
                "/api/song" => {
                    let stamp = "2026-12-27T10:00:00Z";
                    let rows = json!([
                        {"id":"gone","title":"Missing Track","libraryId":if pass < 3 {1} else {2},"missing":pass >= 2,"updatedAt":stamp},
                        {"id":"live","title":"Available Track","libraryId":1,"missing":false,"updatedAt":stamp}
                    ]);
                    ([("x-total-count", "2")], rows.to_string()).into_response()
                }
                "/api/album" | "/api/artist" => ([("x-total-count", "0")], "[]").into_response(),
                _ => panic!("unexpected request {}", request.uri()),
            }
        }
    });
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (mut source, _stop) = upstream(
        SyncConfig {
            user: Some("reader".into()),
            password: Some("fixture".into()),
            ..Default::default()
        },
        url,
    );
    tokio::task::spawn_blocking(move || reject_deletion(&Temp::new(), &mut source))
        .await
        .unwrap();
    server.abort();
}

struct ChangingWal {
    upstream: Upstream,
    db: Connection,
    passes: usize,
    change: &'static str,
}

impl Source for ChangingWal {
    fn scan(&mut self, lower: Option<i64>) -> Result<Scan> {
        match self.passes {
            2 => assert_eq!(
                self.db
                    .execute("UPDATE media_file SET missing=1 WHERE id='gone'", [])
                    .unwrap(),
                1
            ),
            3 => assert_eq!(self.db.execute(self.change, []).unwrap(), 1),
            _ => (),
        }
        self.passes += 1;
        self.upstream.scan(lower)
    }

    fn take_missing_rows(&mut self) -> sync::MissingRows {
        self.upstream.take_missing_rows()
    }
}

#[test]
fn wal_inventory_rejects_missing_song_library_and_raw_attribute_drift() {
    for change in [
        "UPDATE media_file SET library_id=2 WHERE id='gone'",
        "UPDATE media_file SET comment='changed' WHERE id='gone'",
    ] {
        let root = Temp::new();
        let path = root.0.join("media.db");
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE library(id INTEGER PRIMARY KEY);
             INSERT INTO library VALUES(1),(2);
             CREATE TABLE property(key,value);
             INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1');
             CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at,missing,comment);
             INSERT INTO media_file VALUES
                ('gone','Missing Track',1,'2026-12-27T10:00:00Z',0,'old'),
                ('live','Available Track',1,'2026-12-27T10:00:00Z',0,'old');
             CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at);
             CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at);",
        )
        .unwrap();
        let (upstream, _stop) = upstream(
            SyncConfig {
                mode: "db",
                db: Some(path),
                ..Default::default()
            },
            "http://127.0.0.1:1".into(),
        );
        reject_deletion(
            &root,
            &mut ChangingWal {
                upstream,
                db,
                passes: 0,
                change,
            },
        );
    }
}
