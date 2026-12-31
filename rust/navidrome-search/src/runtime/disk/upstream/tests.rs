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

fn upstream(
    root: &Temp,
    config: SyncConfig,
    url: String,
) -> (Upstream, watch::Sender<sync::Cancellation>) {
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
            &root.0,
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

#[test]
fn full_counts_stay_pinned_across_pages_and_comparison() {
    let root = Temp::new();
    let (mut source, _stop) = upstream(&root, SyncConfig::default(), "http://localhost".into());
    (&mut source).begin_scan(true);
    source.pin_total(Kind::Song, 458033).unwrap();
    source.pin_total(Kind::Album, 20).unwrap();
    (&mut source).begin_scan(true);
    source.pin_total(Kind::Song, 458033).unwrap();
    for total in [458115, 458032] {
        assert_eq!(source.pin_total(Kind::Song, total), Err(Error::Drift));
    }
    (&mut source).begin_scan(false);
    source.pin_total(Kind::Song, 458115).unwrap();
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
    let root = Temp::new();
    let (mut source, _stop) = upstream(
        &root,
        SyncConfig {
            user: Some("reader".into()),
            password: Some("fixture".into()),
            ..Default::default()
        },
        url,
    );
    tokio::task::spawn_blocking(move || reject_deletion(&root, &mut source))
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

fn two_library_wal(root: &Temp) -> (Connection, SyncConfig) {
    let path = root.0.join("media.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE library(id INTEGER PRIMARY KEY);
         INSERT INTO library VALUES(1),(2);
         CREATE TABLE property(key,value);
         INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1');
         CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at);
         INSERT INTO artist VALUES('local','Local',1,'2026-12-27T10:00:00Z'),
                                  ('other','Other',2,'2026-12-27T10:00:00Z');
         CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at);
         CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at,artist_id);
         INSERT INTO media_file VALUES('s','Track',1,'2026-12-27T10:00:00Z','local');",
    )
    .unwrap();
    let config = SyncConfig {
        mode: "db",
        db: Some(path),
        interval: Some(Duration::from_millis(100)),
        ..Default::default()
    };
    (db, config)
}

#[tokio::test]
async fn cross_library_reference_withdraws_the_installed_view() {
    let root = Temp::new();
    let (db, sync) = two_library_wal(&root);
    let mut config = crate::config::RuntimeConfig {
        sync,
        state: Some(root.0.join("state")),
        ..Default::default()
    };
    let pool = Pool::new(config.http.clone()).unwrap();
    let (stop, watch) = watch::channel(sync::Cancellation::default());
    let (disk, task) = super::super::start(&mut config, pool, watch, Default::default()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while disk.activity().1 != "ok" {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(disk.probe(&disk.control().snapshot()));
        assert_eq!(disk.diagnostic()["view_installed"], true);
        db.execute(
            "UPDATE media_file SET artist_id='other',updated_at='2026-12-27T10:00:01Z'",
            [],
        )
        .unwrap();
        while disk.diagnostic()["last_error_subcode"] != "closure.cross_library" {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!disk.probe(&disk.control().snapshot()));
        assert_eq!(disk.diagnostic()["view_installed"], false);
        assert_eq!(disk.activity().2, "unavailable");
    })
    .await
    .unwrap();
    drop(stop);
    task.await.unwrap();
}

#[test]
fn wal_scope_mismatch_precedes_drift_for_probe_and_scan() {
    let root = Temp::new();
    let (db, config) = two_library_wal(&root);
    let path = config.db.as_ref().unwrap().canonicalize().unwrap();
    let (mut source, _stop) = upstream(&root, config, "http://127.0.0.1:1".into());
    let expected = source.read_database(None, None, true).unwrap().before;
    let mark = wal::marker(&path).unwrap();
    db.execute("INSERT INTO library VALUES(3)", []).unwrap();
    assert_ne!(wal::marker(&path).unwrap(), mark);
    for probe in [true, false] {
        source.expected = None;
        assert!(matches!(
            source.read_marked_database(&path, &mark, None, None, probe),
            Err(Error::Drift)
        ));
        source.expected = Some(expected.clone());
        assert!(matches!(
            source.read_marked_database(&path, &mark, None, None, probe),
            Err(Error::Scope)
        ));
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
            &root,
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

#[test]
fn m6_exact_shape_and_fixed_diagnostics() {
    use super::super::quarantine::Gate;
    let source = hash(b"api");
    for (title, artist, valid) in [
        ("Example secret:abcdef", " ", true),
        ("Example secret:abcdef", "\x1c", true),
        ("ExampleXsecret:abcdef", " ", false),
        ("Example secret:;bcdef", " ", false),
        ("Example secret:abcd\nf", " ", false),
        ("Example secret:abcdef", "  ", false),
        ("Example secret:abcdef", "x", false),
        ("Example secret:abcde", " ", false),
    ] {
        let entry = |kind: &str, id: &str, raw: &str| {
            let k = format!("{source}|1|{kind}|{id}");
            json!({"id_digest":hash(k.as_bytes()),"full_digest":hash(format!("{k}|{raw}").as_bytes())})
        };
        let raw=json!({"decision":"A_modified_offline_only","source_key":source,"library_id":1,
 "songs":[entry("song","track",title),entry("song","other","Example secret:ghijkl")],
 "artists":[entry("artist","performer",artist)],"expected_physical":{"song":2,"artist":1,"album":0}}).to_string();
        assert!(Gate::parse(raw.as_bytes(), "wrong").is_none());
        let p = Gate::parse(raw.as_bytes(), &hash(raw.as_bytes()))
            .unwrap()
            .policy;
        let check = p
            .manual(&source, Kind::Song, "track", "1", title, false)
            .and_then(|_| p.manual(&source, Kind::Artist, "performer", "1", artist, false));
        if valid {
            assert_eq!(check, Ok(true))
        } else {
            assert!(matches!(check, Err(Error::Isolation("binding.shape", _))))
        }
        for (lib, name, missing, code) in [
            ("1", "drift", false, "binding.digest"),
            ("1", title, true, "binding.missing"),
            ("2", title, false, "binding.identity"),
        ] {
            let mut diag = Diagnostic {
                pass: 2,
                ..Default::default()
            };
            diag.error(
                &p.manual(&source, Kind::Song, "track", lib, name, missing)
                    .unwrap_err(),
            );
            let v = diag.fields();
            assert_eq!(v["last_error_subcode"], code);
            assert_eq!(v["last_error_entity"], "song");
            assert_eq!(v["last_error_conversion_pass"], 2);
            for private in ["track", title, &source] {
                assert!(!v.to_string().contains(private))
            }
        }
    }
}

#[test]
fn wal_missing_blank_artist_is_rejected_before_filtering() {
    let root = Temp::new();
    let path = root.0.join("media.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE library(id INTEGER PRIMARY KEY);
         INSERT INTO library VALUES(1);
         CREATE TABLE property(key,value);
         INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1');
         CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at);
         CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at);
         CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at,missing);
         INSERT INTO artist VALUES('unbound',' ',1,'2026-12-27T10:00:00Z',1);",
    )
    .unwrap();
    let (mut source, _stop) = upstream(
        &root,
        SyncConfig {
            mode: "db",
            db: Some(path),
            ..Default::default()
        },
        "http://127.0.0.1:1".into(),
    );
    assert!(matches!(
        source.scan(None),
        Err(Error::Isolation("member.blank", "artist"))
    ));
}

#[test]
fn wal_missing_album_and_artist_are_pruned_at_exact_budget() {
    let root = Temp::new();
    let path = root.0.join("media.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE library(id INTEGER PRIMARY KEY);
         INSERT INTO library VALUES(1);
         CREATE TABLE property(key,value);
         INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1');
         CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at,artist_id,album_id);
         CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at,missing);
         CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at,missing);
         INSERT INTO artist VALUES('ar','Artist',1,'2026-12-27T10:00:00Z',0),('gone-ar','Retired',1,'2026-12-27T10:00:00Z',1);
         INSERT INTO album VALUES('al','Album',1,'2026-12-27T10:00:00Z',0),('gone-al','Removed',1,'2026-12-27T10:00:00Z',1);
         WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<200)
         INSERT INTO media_file SELECT 's'||n,'Song',1,'2026-12-27T10:00:00Z',
         CASE WHEN n=1 THEN 'gone-ar' ELSE 'ar' END, CASE WHEN n=1 THEN 'gone-al' ELSE 'al' END FROM seq;"
    ).unwrap();
    let (mut source, _stop) = upstream(
        &root,
        SyncConfig {
            mode: "db",
            db: Some(path),
            ..Default::default()
        },
        "http://127.0.0.1:1".into(),
    );
    let policy = Policy {
        version: "v3".into(),
        ..Default::default()
    };
    let pair = sync::InventoryPair::read(&mut source, &policy).unwrap();
    let docs = pair.passes().0.public();
    assert_eq!(docs.len(), 202);
    assert!(docs
        .iter()
        .find(|doc| doc.key.id == "s1")
        .unwrap()
        .edges
        .is_empty());
    assert_eq!(docs.iter().map(|doc| doc.edges.len()).sum::<usize>(), 398);
    db.execute("DELETE FROM media_file WHERE id='s2'", [])
        .unwrap();
    assert!(matches!(
        sync::InventoryPair::read(&mut source, &policy),
        Err(Error::Closure)
    ));
}

#[test]
fn api_participants_are_not_role_edges_and_wal_allows_scalar_lists() {
    let mut data = json!({"participants":{"artist":[{"id":"unknown"}]},"artistId":"ar","albumArtistId":"ar","albumId":"al","writerIds":["ar","ar"]});
    let projected = record(Kind::Song, "song", "Song", "1", 0, &data, SourceKind::Api).unwrap();
    assert_eq!(projected.doc.edges.len(), 4);
    assert!(projected
        .doc
        .edges
        .iter()
        .all(|e| e.to.id == "al" || e.to.id == "ar"));
    data["writerIds"] = json!("ar");
    assert!(matches!(
        record(Kind::Song, "song", "Song", "1", 0, &data, SourceKind::Api),
        Err(Error::Invalid)
    ));
    assert_eq!(
        record(Kind::Song, "song", "Song", "1", 0, &data, SourceKind::Db)
            .unwrap()
            .doc
            .edges,
        projected.doc.edges
    );
}

#[test]
fn closure_diagnostics_have_fixed_subcodes() {
    for (error, code) in [
        (Error::Closure, "closure.song.album.missing_target"),
        (
            Error::MissingSongArtist,
            "closure.song.artist.missing_target",
        ),
        (
            Error::MissingAlbumArtist,
            "closure.album.artist.missing_target",
        ),
        (Error::CrossLibrary, "closure.cross_library"),
    ] {
        let mut diag = Diagnostic::default();
        diag.stage("inventory");
        diag.error(&error);
        let fields = diag.fields();
        assert_eq!(fields["last_error_kind"], "closure");
        assert_eq!(fields["last_error_subcode"], code);
        assert!(fields["last_error_entity"].is_null());
    }
}

#[tokio::test]
async fn transport_honors_retry_after_and_retries_service_unavailable() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let times = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = times.clone();
    let app = Router::new().fallback(move || {
        let mut starts = observed.lock().unwrap();
        starts.push(Instant::now());
        let call = starts.len();
        async move {
            match call {
                1 => (
                    axum::http::StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "1")],
                )
                    .into_response(),
                2 => axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response(),
                _ => "[]".into_response(),
            }
        }
    });
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let root = Temp::new();
    let (mut source, _stop) = upstream(&root, SyncConfig::default(), url);
    tokio::task::spawn_blocking(move || {
        source
            .fetch(
                Request::get("/api/song").body(Body::empty()).unwrap(),
                Instant::now() + Duration::from_secs(10),
            )
            .unwrap();
    })
    .await
    .unwrap();
    server.abort();
    let starts = times.lock().unwrap();
    assert_eq!(starts.len(), 3);
    assert!(starts[1] - starts[0] >= Duration::from_secs(1));
    assert!(starts[2] - starts[1] >= Duration::from_millis(40));
}

const PHYSICAL: [usize; 3] = [458105, 72993, 89817];
const PRESENT: [usize; 3] = [458039, 72974, 89816];
const LEGACY: [usize; 3] = [458099, 72992, 89816];
const ACTUAL: [usize; 3] = [458033, 72973, 89815];

fn python_totals() -> VisibleTotals {
    VisibleTotals {
        manual: [2, 0, 1],
        native_d: [4, 1, 0],
        actual: ACTUAL,
    }
}

#[test]
fn current_visible_with_and_without_missing() {
    let mut diag = Diagnostic::default();
    assert!(diag.validate_visible(
        PHYSICAL,
        PHYSICAL,
        Some(LEGACY),
        VisibleTotals {
            actual: LEGACY,
            ..python_totals()
        }
    ));
    assert!(diag.validate_visible(PHYSICAL, PRESENT, Some(ACTUAL), python_totals()));
}

#[test]
fn python_legacy_visible_whole_tuple() {
    assert!(Diagnostic::default().validate_visible(
        PHYSICAL,
        PRESENT,
        Some(LEGACY),
        python_totals()
    ));
}

#[test]
fn mixed_visible_status_fields() {
    let mut diag = Diagnostic::default();
    let mixed = [ACTUAL[0], LEGACY[1], ACTUAL[2]];
    assert!(!diag.validate_visible(PHYSICAL, PRESENT, Some(mixed), python_totals()));
    let fields = diag.fields();
    assert_eq!(fields["last_error_subcode"], "binding.visible");
    assert_eq!(fields["expected_visible"], json!(mixed));
    assert_eq!(fields["actual_visible"], json!(ACTUAL));
    assert_eq!(fields["native_missing_by_kind"], json!([66, 19, 1]));
    assert_eq!(fields["visible_delta"], json!([0, 19, 0]));
}

#[test]
fn visible_off_by_one() {
    let mut expected = ACTUAL;
    expected[0] -= 1;
    let mut diag = Diagnostic::default();
    assert!(!diag.validate_visible(PHYSICAL, PRESENT, Some(expected), python_totals()));
    assert_eq!(diag.fields()["visible_delta"], json!([-1, 0, 0]));
}

#[test]
fn visible_requires_consistent_exclusions_even_without_pin() {
    let mut diag = Diagnostic::default();
    for totals in [
        VisibleTotals {
            manual: [1, 1, 1],
            ..python_totals()
        },
        VisibleTotals {
            native_d: [3, 2, 0],
            ..python_totals()
        },
        VisibleTotals {
            native_d: [5, 1, 0],
            actual: [458032, 72973, 89815],
            ..python_totals()
        },
    ] {
        assert!(!diag.validate_visible(PHYSICAL, PRESENT, None, totals));
    }
    assert!(!diag.validate_visible(PRESENT, PHYSICAL, None, python_totals()));
    assert!(diag.fields()["native_missing_by_kind"].is_null());
}

#[test]
fn wal_never_builds_or_recovers_directory_candidates() {
    use search_runtime::{journal::Manifest, ReadStamp, VisibleSeq};

    let root = Temp::new();
    let path = root.0.join("media.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE library(id INTEGER PRIMARY KEY);
         INSERT INTO library VALUES(1);
         CREATE TABLE property(key,value);
         INSERT INTO property VALUES('InstanceUUID','fixture'),('IDGeneration','1');
         CREATE TABLE artist(id TEXT PRIMARY KEY,name,library_id,updated_at);
         INSERT INTO artist VALUES('ar','Justice',1,'2026-12-27T10:00:00Z');
         CREATE TABLE album(id TEXT PRIMARY KEY,name,library_id,updated_at,artist_id,year,image_hash);
         INSERT INTO album VALUES('a','Hyperdrama',1,'2026-12-27T10:00:00Z','ar',2025,'cover'),
                                 ('b','Generator',1,'2026-12-27T10:00:00Z','ar',2025,'cover');
         CREATE TABLE media_file(id TEXT PRIMARY KEY,title,library_id,updated_at,artist_id,album_id,
                                 path,folder_id,track_number,disc_number,image_hash);
         WITH tracks(n) AS (VALUES(1),(2),(3),(4),(5))
         INSERT INTO media_file SELECT 's'||n,'Song',1,'2026-12-27T10:00:00Z','ar',
         CASE WHEN n=5 THEN 'b' ELSE 'a' END,'Justice/Hyperdrama/'||n||'.flac','folder',n,1,'cover'
         FROM tracks;",
    )
    .unwrap();
    let open = || {
        upstream(
            &root,
            SyncConfig {
                mode: "db",
                db: Some(path.clone()),
                ..Default::default()
            },
            "http://127.0.0.1:1".into(),
        )
    };
    let manifest = Manifest {
        stamp: ReadStamp {
            source_key: "source".into(),
            source_instance: "instance".into(),
            owner_fingerprint: "owner".into(),
            generation: "generation".into(),
            logical_revision: LogicalRevision(0),
            physical_revision: PhysicalRevision(0),
            visible_seq: VisibleSeq(0),
            authorization_epoch: AuthEpoch(0),
            deletion_epoch: DeletionEpoch(0),
            policy_version: "v3".into(),
            kb_version: "none".into(),
            bindings_digest: String::new(),
            alias_version: String::new(),
        },
        source_digest: String::new(),
        chain_digest: String::new(),
        shadow_digest: String::new(),
    };
    let (mut source, _stop) = open();
    let policy = Policy {
        version: "v3".into(),
        ..Default::default()
    };
    let pair = sync::InventoryPair::read(&mut source, &policy).unwrap();
    let rows = &pair.passes().0.rows;
    assert_eq!(rows.len(), 8);
    assert!(source.directories.install(&manifest, rows).is_empty());
    let cache = root.0.join("album-directories-v1.sqlite");
    assert!(!cache.exists());
    drop(source);

    // A matching legacy cache must not restore proposals on DB restart.
    drop(crate::album_merge::directory::Store::new(&root.0));
    let legacy = Connection::open(cache).unwrap();
    legacy
        .execute(
            "INSERT INTO binding VALUES(1,?)",
            [hash(&serde_json::to_vec(&manifest).unwrap())],
        )
        .unwrap();
    legacy
        .execute("INSERT INTO proposals VALUES(1,?)", [r#"["a","b"]"#])
        .unwrap();
    drop(legacy);
    let (mut restarted, _stop) = open();
    restarted.directories.recover(&manifest);
    assert!(restarted.directories.install(&manifest, rows).is_empty());
}
