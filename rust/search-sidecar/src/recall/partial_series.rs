use super::*;
use crate::work_kb::*;
use serde_json::json;
use std::cell::Cell;

#[test]
fn partial_series_reports_local_deadline_and_keeps_valid_prefix() {
    let root = std::env::temp_dir().join(format!("partial-series-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let index = root.join("index");
    let identity = Identity {
        generation: "g".into(),
        revision: 0,
        sequence: 0,
        instance: "i".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    };
    let doc = |id: String, name: &str| -> Doc {
        serde_json::from_value(json!({"key":{"kind":"song","id":id},"library":"one",
            "instance":"i","name":name,"aliases":[],"genres":[],"year":null,
            "duration_ms":null,"version":"unknown","mbid":null,"isrc":null,"edges":[]}))
        .unwrap()
    };
    let mut docs: Vec<_> = (0..30).map(|i| doc(format!("s{i:02}"), "melody")).collect();
    let rows: Vec<_> = docs
        .iter()
        .enumerate()
        .map(|(i, d)| BindingRow {
            recording_rid: None,
            key: d.key.clone(),
            library: d.library.clone(),
            instance: d.instance.clone(),
            edges: vec![BindingEdge {
                entity_id: if i % 2 == 0 { "root" } else { "child" }.into(),
                role: None,
                relation: Some(WorkRelation::Op),
                confidence: 1000,
            }],
        })
        .collect();
    let aliases =
        [("nimbus", "root"), ("clouds", "root"), ("skyline", "child")].map(|(name, id)| Alias {
            form: "norm".into(),
            norm: name.into(),
            raw: name.into(),
            kind: "work".into(),
            entity_id: id.into(),
            priority: 0,
            locale: "zh".into(),
            ambiguous: 0,
        });
    build_with_series(
        &index,
        &identity,
        &rows,
        &aliases,
        &[SeriesEdge {
            parent: "root".into(),
            child: "child".into(),
        }],
    )
    .unwrap();
    docs.push(doc("first".into(), "nimbus"));
    docs.push(doc("second".into(), "nimbus"));
    let engine = Engine::memory(docs)
        .unwrap()
        .attach_work_kb(WorkKbHandle::open_readonly(&index, &identity).unwrap())
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
    let origin = Instant::now();
    let calls = Cell::new(0);
    let run = |q: &str, at: usize, ms: u64| {
        engine.release("l");
        calls.set(0);
        let req = serde_json::from_value(json!({"v":1,"rid":"0".repeat(32),"gen":"g","lease":"l",
            "budget_ms":150,"libraries":["one"],"kinds":["song"],"q":q,"min_seq":0,
            "filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":300}))
        .unwrap();
        engine
            .search_at(req, &AtomicBool::new(false), &|| {
                calls.set(calls.get() + 1);
                if calls.get() >= at {
                    origin + Duration::from_millis(ms)
                } else {
                    origin
                }
            })
            .unwrap()
    };
    let kb_ids = |reply: &SearchReply| {
        reply
            .hits
            .iter()
            .filter(|h| h.mask & 32 != 0)
            .map(|h| h.key.id.clone())
            .collect::<Vec<_>>()
    };
    let full = run("nimbus", usize::MAX, 0);
    let ticks = calls.get();
    let expected = kb_ids(&full);
    assert_eq!(expected.len(), 30);
    assert_eq!(full.hits.len(), 32);
    assert!(full.cut.is_empty());
    assert_eq!(kb_ids(&run("clouds", usize::MAX, 0)), expected);
    assert_eq!(kb_ids(&run("skyline", usize::MAX, 0)).len(), 15);
    let plain = run("melody", usize::MAX, 0);
    assert!(kb_ids(&plain).is_empty() && plain.cut.is_empty());
    // Sweep checkpoints instead of assuming a fixed number of segment reads.
    let mut observed = HashSet::new();
    let mut silent = HashSet::new();
    for at in 2..=ticks {
        let result = run("nimbus", at, 4);
        let ids = kb_ids(&result);
        if ids.len() == 30 {
            continue;
        }
        assert_eq!(ids, expected[..ids.len()]);
        assert_eq!(result.hits.len(), ids.len() + 2);
        if result.cut != [Cut::Soft] {
            silent.insert(ids.len());
        }
        if observed.insert(ids.len()) {
            assert_eq!(run("nimbus", at, 3).hits, full.hits);
        }
    }
    assert_eq!(observed, (0..30).collect());
    assert!(silent.is_empty(), "unmarked KB prefixes: {silent:?}");
}
