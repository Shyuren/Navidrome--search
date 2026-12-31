use super::*;
use crate::work_kb::*;
use serde_json::json;
use std::cell::Cell;
#[path = "test_dir.rs"]
mod test_dir;

fn request() -> Search {
    serde_json::from_value(json!({"v":1,"rid":"0".repeat(32),"gen":"g","lease":"l",
        "budget_ms":150,"libraries":["one","two"],"kinds":["song"],"q":"author composer","min_seq":0,
        "filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":300})).unwrap()
}

fn base(id: &str, name: &str) -> Doc {
    serde_json::from_value(
        json!({"key":{"kind":"song","id":id},"library":"one","instance":"i",
        "name":name,"aliases":[],"genres":["folk"],"year":2000,"duration_ms":null,
        "version":"unknown","mbid":null,"isrc":null,"edges":[]}),
    )
    .unwrap()
}

fn fixture(records: Vec<Doc>, bound: usize) -> (test_dir::TestDir, Engine) {
    let temp = test_dir::TestDir::new();
    let identity = Identity {
        generation: "g".into(),
        revision: 0,
        sequence: 0,
        instance: "i".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    };
    let rows = records
        .iter()
        .take(bound)
        .map(|record| BindingRow {
            recording_rid: None,
            key: record.key.clone(),
            library: record.library.clone(),
            instance: record.instance.clone(),
            edges: vec![BindingEdge {
                entity_id: "person:1".into(),
                role: Some(CreditRole::Composer),
                relation: None,
                confidence: match (record.library.as_str(), record.key.id.as_str()) {
                    ("two", _) => 850,
                    (_, "other") => 910,
                    _ => 1000,
                },
            }],
        })
        .collect::<Vec<_>>();
    let aliases = ["author", "晴天", "qing tian"].map(|name| Alias {
        form: "norm".into(),
        norm: name.into(),
        kind: "person".into(),
        entity_id: "person:1".into(),
        priority: 0,
        locale: "zh".into(),
        raw: name.into(),
        ambiguous: 0,
    });
    build(&temp.index(), &identity, &rows, &aliases).unwrap();
    let handle = WorkKbHandle::open_readonly(&temp.index(), &identity).unwrap();
    let engine = Engine::memory(records)
        .unwrap()
        .attach_work_kb(handle)
        .unwrap();
    (temp, engine)
}

fn search(engine: &Engine, query: Search) -> Vec<Hit> {
    let now = Instant::now();
    engine
        .search_at(query, &AtomicBool::new(false), &|| now)
        .unwrap()
        .hits
}

fn authorize(hits: &[Hit]) -> Rank {
    Rank {
        v: 1,
        rid: "0".repeat(32),
        budget_ms: 20,
        lease: "l".into(),
        accepted: hits
            .iter()
            .enumerate()
            .map(|(pos, hit)| Accepted {
                hit: pos as u64,
                proof: (0..hit.evidence.len() as u64).collect(),
                primary_complete: false,
            })
            .collect(),
    }
}

#[test]
fn projection_instance_is_pinned_independently_of_source() {
    let mut record = base("track-id", "melody");
    record.instance = record.key.id.clone();
    let (_temp, engine) = fixture(vec![record.clone()], 1);
    let hits = search(&engine, request());
    assert_eq!(hits.len(), 1);
    assert_eq!(engine.rank(authorize(&hits)).unwrap().order, [0]);
    record.instance = "i".into();
    let other = Engine::memory(vec![record])
        .unwrap()
        .attach_work_kb(engine.work_kb.clone())
        .unwrap();
    let now = Instant::now();
    assert_eq!(
        other.search_at(request(), &AtomicBool::new(false), &|| now),
        Err(Error::Stale)
    );
}

#[test]
fn authorization_rechecks_exact_private_edge_and_deduplicates_only_after_scoring() {
    let mut second = base("same", "melody");
    second.library = "two".into();
    let (_temp, engine) = fixture(
        vec![second, base("same", "melody"), base("other", "harmony")],
        3,
    );
    let hits = search(&engine, request());
    assert_eq!(
        hits.iter()
            .map(|hit| (hit.key.id.as_str(), hit.library.as_str()))
            .collect::<Vec<_>>(),
        [("same", "one"), ("other", "one"), ("same", "two")]
    );
    assert_eq!(engine.rank(authorize(&hits)).unwrap().order, [0, 1]);
    for removed in [0, 2] {
        let hits = search(&engine, request());
        let mut rank = authorize(&hits);
        rank.accepted[removed].proof.clear();
        assert_eq!(
            engine.rank(rank).unwrap().order,
            if removed == 0 { [1, 2] } else { [0, 1] }
        );
    }
    for field in ["role", "person", "confidence"] {
        let hits = search(&engine, request());
        {
            let mut leases = engine.contexts.lock().unwrap();
            let Some(Slot::Ready(context)) = leases.get_mut("l") else {
                panic!()
            };
            let edge = context.rows[0].kb.as_mut().unwrap();
            match field {
                "role" => edge.code = 17,
                "person" => edge.entity_id = "person:2".into(),
                _ => edge.confidence = 999,
            }
        }
        assert_eq!(engine.rank(authorize(&hits)), Err(Error::Corrupt));
    }
}

#[test]
fn active_lane_preserves_exact_slots_and_precedes_weak_matches() {
    for last_kind in [Kind::Artist, Kind::Album] {
        let mut records = vec![
            base("bound", "melody"),
            base("exact", "晴天"),
            base("weak", "昨日晴天"),
        ];
        for (id, kind) in [
            ("artist", Kind::Artist),
            ("album", Kind::Album),
            ("artist2", Kind::Artist),
            ("third", last_kind),
        ] {
            let mut record = base(id, "晴天");
            record.key.kind = kind;
            records.push(record);
        }
        let off = Engine::memory(records.clone()).unwrap();
        let (_temp, on) = fixture(records, 2);
        for limit in [1, 3, 5, 7, 30] {
            let mut query = request();
            query.q = "晴天".into();
            query.kinds = vec![Kind::Artist, Kind::Album, Kind::Song];
            query.limit = limit;
            let original = search(&off, query.clone());
            let enhanced = search(&on, query);
            let slots = |hits: &[Hit]| {
                hits.iter()
                    .enumerate()
                    .filter(|(_, hit)| hit.mask & 1 != 0)
                    .map(|(pos, hit)| (pos, hit.key.clone(), hit.score))
                    .collect::<Vec<_>>()
            };
            assert_eq!(slots(&original), slots(&enhanced));
            assert!(enhanced.len() <= limit as usize);
            let order = |engine: &Engine, hits: &[Hit]| {
                engine
                    .rank(authorize(hits))
                    .unwrap()
                    .order
                    .iter()
                    .map(|&pos| hits[pos as usize].key.id.clone())
                    .collect::<Vec<_>>()
            };
            let before = order(&off, &original);
            let after = order(&on, &enhanced);
            let exact = slots(&original).len();
            assert_eq!(before[..exact], after[..exact]);
            if limit >= 7 {
                assert_eq!(exact, 5);
                assert!(enhanced
                    .iter()
                    .any(|hit| hit.key.id == "exact" && hit.mask & 33 == 33));
                let end = slots(&original).last().unwrap().0 + 1;
                assert_eq!(enhanced[end].key.id, "bound");
                if last_kind == Kind::Album {
                    assert_eq!(enhanced[5].key.id, "bound");
                }
                assert_eq!(after[5..], ["bound", "weak"]);
            }
        }
    }
}

#[test]
fn explicit_credit_excludes_performer_only_and_filters_before_top_k() {
    let mut artist = base("artist", "author");
    artist.key.kind = Kind::Artist;
    let mut performer = base("voice-only", "melody");
    performer.edges.push(Edge {
        to: artist.key.clone(),
        role: EdgeRole::Primary,
        relation: "main".into(),
    });
    let mut records: Vec<_> = (0..35)
        .map(|num| base(&format!("bound-{num:02}"), "melody"))
        .collect();
    records[0].year = None;
    records[1].year = Some(1999);
    records[2].year = Some(2001);
    records[3].genres = vec!["jazz".into()];
    records[4].genres.clear();
    records.extend([artist, performer]);
    let legacy = Engine::memory(records.clone()).unwrap();
    let (_temp, engine) = fixture(records, 35);
    let mut bare = request();
    bare.q = "author".into();
    for source in [&legacy, &engine] {
        let hits = search(source, bare.clone());
        let voice = hits.iter().find(|hit| hit.key.id == "voice-only").unwrap();
        assert!(voice
            .evidence
            .iter()
            .any(|proof| proof.lane == Lane::Combination
                && proof.role == Role::Main
                && proof.related.as_ref().unwrap().id == "artist"));
        assert_eq!(voice.mask & 32, 0);
        assert!(voice
            .evidence
            .iter()
            .all(|proof| proof.lane != Lane::WorkKb));
        source.release("l");
    }
    assert!(search(&legacy, request()).is_empty());
    let hits = search(&engine, request());
    assert_eq!(hits.len(), 35);
    assert!(hits
        .iter()
        .all(|hit| hit.mask == 32 && hit.key.id.starts_with("bound-")));
    engine.release("l");
    let mut constrained = request();
    constrained.filters.year_min = Some(2000);
    constrained.filters.year_max = Some(2000);
    constrained.filters.genres = vec!["folk".into()];
    let filtered = search(&engine, constrained);
    assert_eq!(filtered.len(), 30);
    assert_eq!(filtered[0].key.id, "bound-05");
    assert_eq!(filtered[29].key.id, "bound-34");
    engine.release("l");
    let mut query = request();
    query.filters.ids = vec!["bound-34".into()];
    query.filters.year_min = Some(2000);
    query.filters.genres = vec!["folk".into()];
    assert_eq!(search(&engine, query.clone())[0].key.id, "bound-34");
    for rejection in ["year", "genre", "library", "role"] {
        engine.release("l");
        let mut denied = query.clone();
        match rejection {
            "year" => denied.filters.year_min = Some(2001),
            "genre" => denied.filters.genres = vec!["rock".into()],
            "library" => denied.libraries = vec!["two".into()],
            _ => denied.q = "author lyricist".into(),
        }
        assert!(search(&engine, denied).is_empty());
    }
}

#[test]
fn same_clock_bounds_lookup_integration_soft_hard_and_cancellation() {
    let mut records: Vec<_> = (0..45)
        .map(|num| base(&format!("bound-{num:02}"), "melody"))
        .collect();
    records.push(base("exact", "author composer"));
    let (_temp, engine) = fixture(records, 45);
    let origin = Instant::now();
    let calls = Cell::new(0);
    let run = |at: usize, elapsed: u64, budget: u64, cancel_at: bool| {
        engine.release("l");
        calls.set(0);
        let cancel = AtomicBool::new(false);
        let mut query = request();
        query.budget_ms = budget;
        engine.search_at(query, &cancel, &|| {
            calls.set(calls.get() + 1);
            if calls.get() >= at {
                cancel.store(cancel_at, Ordering::Relaxed);
                origin + Duration::from_millis(elapsed)
            } else {
                origin
            }
        })
    };
    let full = run(usize::MAX, 0, 150, false).unwrap();
    let last = calls.get();
    assert_eq!(full.hits.len(), 46);
    assert_eq!(full.hits[0].key.id, "exact");
    assert_eq!(full.hits[45].key.id, "bound-44");
    for (elapsed, budget) in [(100, 150), (17, 17)] {
        let hard = run(last, elapsed, budget, false).unwrap();
        assert!(hard.cut.contains(&Cut::Hard));
        assert_eq!(hard.hits.len(), 1);
        assert_eq!(hard.hits[0].key.id, "exact");
    }
    let soft = run(2, 60, 150, false).unwrap();
    assert!(soft.cut.contains(&Cut::Soft));
    assert_eq!(soft.hits.len(), 1);
    let mut during_lookup = None;
    let mut during_integration = None;
    for tick in 2..last {
        let result = run(tick, 4, 150, false).unwrap();
        if result.hits.len() == 1 {
            during_lookup.get_or_insert(tick);
        }
        if result.hits.len() == 2 {
            during_integration = Some(tick);
            break;
        }
    }
    for tick in [during_lookup.unwrap(), during_integration.unwrap()] {
        assert_eq!(run(tick, 3, 150, false).unwrap().hits.len(), 46);
        assert_eq!(run(tick, 0, 150, true), Err(Error::Deadline));
        assert!(engine.contexts.lock().unwrap().is_empty());
    }
}

#[test]
fn gundam_seed_recording_rounds_survive_rank_and_legacy_reopen() {
    use crate::ingest::{projection_digest, BindingLookup};
    use rusqlite::{params, Connection};
    use std::fs;
    let temp = test_dir::TestDir::new();
    let path = temp.index();
    let identity = Identity {
        generation: "g".into(),
        revision: 0,
        sequence: 0,
        instance: "i".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    };
    let alias = Alias {
        form: "norm".into(),
        norm: "高达SEED".into(),
        raw: "高达SEED".into(),
        kind: "work".into(),
        entity_id: "seed".into(),
        priority: 0,
        locale: "zh".into(),
        ambiguous: 0,
    };
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE binding(instance,library,song,projection,kb_version,refs,slots,rid)",
    )
    .unwrap();
    let mut docs = vec![];
    let mut expected = vec![];
    let counts = [7, 3, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1];
    for (song, n) in counts.into_iter().enumerate() {
        let name = match song {
            0 => "FIND THE WAY",
            1 => "Believe",
            16 => "Honoo no Tobira",
            17 => "Meteor",
            18 => "Mizu no Akashi",
            19 => "Boukyou",
            _ => "theme",
        };
        let relation = if song >= 16 {
            "insert"
        } else if song % 2 == 0 {
            "ed"
        } else {
            "op"
        };
        let refs=json!({"works":[{"work_id":"seed","title":"高达SEED","aliases":[],"media_type":"anime","relation":relation,"source":"kb","confidence":1000}]}).to_string();
        for copy in 0..n {
            let mut doc = base(&format!("s{song:02}-{copy}"), name);
            doc.instance = doc.key.id.clone();
            db.execute(
                "INSERT INTO binding VALUES('i','one',?1,?2,?3,?4,'[]',?5)",
                params![
                    doc.key.id,
                    projection_digest(&doc).unwrap(),
                    identity.kb_version,
                    refs,
                    format!("private:recording:{}", song + 1)
                ],
            )
            .unwrap();
            docs.push(doc);
        }
    }
    for pass in 0..7 {
        for (song, n) in counts.iter().enumerate().take(16) {
            if pass < *n {
                expected.push(format!("s{song:02}-{pass}"));
            }
            if pass == 0 && song < 4 {
                expected.push(format!("s{}-0", song + 16));
            }
        }
    }
    assert_eq!(expected.len(), 35);
    let lookup = BindingLookup::from_connections(
        db,
        Connection::open_in_memory().unwrap(),
        crate::store::KbIdentity {
            source_instance: "i".into(),
            version: identity.kb_version.clone(),
            dictionary_digest: identity.dictionary_version.clone(),
            bindings_digest: "c".repeat(64),
            format: 1,
        },
    )
    .unwrap();
    let rows: Vec<_> = docs
        .iter()
        .map(|doc| {
            let projection = lookup.lookup(doc).unwrap();
            assert!(!serde_json::to_string(&projection)
                .unwrap()
                .contains("private:"));
            projection.into_binding(doc).unwrap()
        })
        .collect();
    drop(lookup);
    let aliases = [alias];
    build(&path, &identity, &rows, &aliases).unwrap();
    let open = || {
        Engine::memory(docs.clone())
            .unwrap()
            .attach_work_kb(WorkKbHandle::open_readonly(&path, &identity).unwrap())
            .unwrap()
    };
    let run = |engine: &Engine, limit| {
        let mut req = request();
        req.q = "高达SEED".into();
        req.limit = limit;
        let now = Instant::now();
        let reply = engine
            .search_at(req, &AtomicBool::new(false), &|| now)
            .unwrap();
        assert!(!serde_json::to_string(&reply).unwrap().contains("private:"));
        assert_eq!(reply.cut.contains(&Cut::Quota), limit < 35);
        let mut accepted = authorize(&reply.hits);
        accepted.accepted.reverse();
        let ranked = engine.rank(accepted).unwrap();
        assert_eq!(
            ranked.order,
            (0..reply.hits.len() as u64).collect::<Vec<_>>()
        );
        reply.hits.into_iter().map(|h| h.key.id).collect::<Vec<_>>()
    };
    let engine = open();
    assert_eq!(run(&engine, 20), expected[..20]);
    assert_eq!(run(&engine, 60), expected);
    drop(engine);
    let next = Identity {
        revision: 1,
        sequence: 1,
        ..identity.clone()
    };
    append_delta(&path, &identity, &next, &rows[1..2], &[], &aliases).unwrap();
    let output = path.with_file_name("compacted");
    crate::work_kb::compact(&path, &output, &next, &aliases).unwrap();
    for dir in [&path, &output] {
        let handle = WorkKbHandle::open_readonly(dir, &next).unwrap();
        let hits = handle
            .lookup(
                "高达SEED",
                &["one".into()],
                &AtomicBool::new(false),
                || Ok(()),
            )
            .unwrap();
        assert_eq!(
            hits.iter().map(|h| &h.key.id).collect::<Vec<_>>(),
            expected.iter().collect::<Vec<_>>()
        );
    }
    // Restore the original leaf as an independent snapshot without diversity metadata.
    fs::remove_file(path.join("head.json")).unwrap();
    fs::remove_file(path.join("rids.bin")).unwrap();
    assert!(WorkKbHandle::open_readonly(&path, &identity).is_err());
    let manifest = path.join("work-kb.json");
    let mut m: serde_json::Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    m["files"]
        .as_object_mut()
        .unwrap()
        .remove("rids.bin")
        .unwrap();
    fs::write(manifest, m.to_string()).unwrap();
    let legacy = run(&open(), 60);
    assert_eq!(legacy.len(), 35);
    assert_eq!(&legacy[..3], ["s00-0", "s16-0", "s00-1"]);
}

#[test]
fn work_kb_quota_caps_only_after_eligibility() {
    let records = (0..205)
        .map(|n| base(&format!("bound-{n:03}"), "melody"))
        .collect();
    let (_dir, engine) = fixture(records, 205);
    let now = Instant::now();
    for limit in [1, 30, 31, 199, 200, 201, 300] {
        let mut req = request();
        req.limit = limit;
        let reply = engine
            .search_at(req, &AtomicBool::new(false), &|| now)
            .unwrap();
        assert_eq!(reply.hits.len(), limit.min(200) as usize);
        assert!(reply.cut.contains(&Cut::Quota));
        engine.release("l");
    }
}

#[test]
fn ordinary_fixed_clock_control_parity() {
    struct Local;
    impl crate::QueryControl for Local {
        fn cancelled(&self) -> bool {
            false
        }
    }
    let engine = Engine::memory(vec![base("a", "melody"), base("b", "harmony")]).unwrap();
    let now = Instant::now();
    let run = |req: Search, control: &dyn crate::QueryControl| {
        let reply = engine.search_at(req, control, &|| now).unwrap();
        let rank = engine.rank_cancel(authorize(&reply.hits), control).unwrap();
        (reply, rank)
    };
    let socket = AtomicBool::new(false);
    let queries = ["melody", "harmony", "unknown", "melodx", "旋律"];
    let requests = queries.map(|q| Search {
        q: q.into(),
        ..request()
    });
    let expected = requests.clone().map(|req| run(req, &socket));
    for i in (0..10_000).map(|i| i % queries.len()) {
        assert_eq!(run(requests[i].clone(), &Local), expected[i]);
    }
    assert_eq!(engine.active_contexts().unwrap(), 0);
}

#[test]
fn invalid_recordings_stay_independent_in_first_pass() {
    let temp = test_dir::TestDir::new();
    let identity = Identity {
        generation: "g".into(),
        revision: 0,
        sequence: 0,
        instance: "i".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    };

    let ani = "anisongdb:recording:5414";
    let mb = "mb:recording:f3f2c5ae-10de-4c6f-b56d-0e4c716ec014";
    let mut ids = vec![Some(ani), Some(ani), Some(mb), Some(mb), None, None];
    for invalid in ["0", "bad id", "a::b", "", "\0", " "] {
        ids.extend([Some(invalid); 2]);
    }
    let rows = ids
        .iter()
        .enumerate()
        .map(|(i, id)| BindingRow {
            recording_rid: id.map(str::to_owned),
            key: Key {
                kind: Kind::Song,
                id: format!("{i:02}"),
            },
            library: "one".into(),
            instance: "i".into(),
            edges: vec![BindingEdge {
                entity_id: "person:1".into(),
                role: Some(CreditRole::Composer),
                relation: None,
                confidence: 1000,
            }],
        })
        .collect::<Vec<_>>();
    let aliases = ["author"].map(|name| Alias {
        form: "norm".into(),
        norm: name.into(),
        kind: "person".into(),
        entity_id: "person:1".into(),
        priority: 0,
        locale: "zh".into(),
        raw: name.into(),
        ambiguous: 0,
    });
    build(&temp.index(), &identity, &rows, &aliases).unwrap();
    let handle = WorkKbHandle::open_readonly(&temp.index(), &identity).unwrap();

    let hits = handle
        .lookup(
            "author composer",
            &["one".into()],
            &std::sync::atomic::AtomicBool::new(false),
            || Ok(()),
        )
        .unwrap();
    let expected = [0, 2]
        .into_iter()
        .chain(4..rows.len())
        .chain([1, 3])
        .map(|i| &rows[i].key)
        .collect::<Vec<_>>();
    assert_eq!(hits.iter().map(|h| &h.key).collect::<Vec<_>>(), expected);
}

#[test]
fn online_reader_keeps_work_prefix_after_four_ms() {
    let records = (0..20)
        .map(|i| base(&format!("track-{i}"), "melody"))
        .collect();
    let (_temp, engine) = fixture(records, 20);
    let engine = engine.online_work_window();
    let origin = Instant::now();
    let position = Cell::new(0);
    let run = |at: usize| {
        engine.release("l");
        position.set(0);
        engine
            .search_at(request(), &AtomicBool::new(false), &|| {
                position.set(position.get() + 1);
                if position.get() >= at {
                    origin + Duration::from_millis(12)
                } else {
                    origin
                }
            })
            .unwrap()
    };
    assert_eq!(run(usize::MAX).hits.len(), 20);
    let last = position.get();
    for tick in 2..last {
        assert_eq!(run(tick).hits.len(), 20);
    }
}
