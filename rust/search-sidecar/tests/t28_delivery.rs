#[path = "../src/work_kb/test_dir.rs"]
mod test_dir;
use search_sidecar::{wire::*, work_kb::*};
use std::sync::atomic::AtomicBool;
fn identity() -> Identity {
    Identity {
        generation: "g".into(),
        revision: 0,
        sequence: 0,
        instance: "i".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    }
}
fn alias(name: &str, id: &str, person: bool) -> Alias {
    Alias {
        form: "norm".into(),
        norm: name.into(),
        kind: if person { "person" } else { "work" }.into(),
        entity_id: id.into(),
        priority: 0,
        locale: "zh".into(),
        raw: name.into(),
        ambiguous: 0,
    }
}
fn row(id: &str, entity: &str, role: Option<CreditRole>, confidence: u16) -> BindingRow {
    BindingRow {
        key: Key {
            kind: Kind::Song,
            id: id.into(),
        },
        library: "one".into(),
        instance: "i".into(),
        edges: vec![BindingEdge {
            entity_id: entity.into(),
            role,
            relation: if role.is_none() {
                Some(WorkRelation::Op)
            } else {
                None
            },
            confidence,
        }],
    }
}
#[test]
fn reviewed_root_shares_equal_grade_only() {
    let temp = test_dir::TestDir::new();
    let p = temp.index();
    let mut rows: Vec<_> = (0..36)
        .map(|i| row(&format!("a{i:02}"), "root", None, 950))
        .collect();
    rows.push(row("z", "child", None, 950));
    rows.push(row("b", "weak", None, 900));
    let aliases = [
        alias("Nimbus", "root", false),
        alias("Skyline", "child", false),
        alias("Drizzle", "weak", false),
    ];
    let edges = ["child", "weak"].map(|child| SeriesEdge {
        parent: "root".into(),
        child: child.into(),
    });
    build_with_series(&p, &identity(), &rows, &aliases, &edges).unwrap();
    let kb = WorkKbHandle::open_readonly(&p, &identity()).unwrap();
    let query = |q| {
        kb.lookup(q, &["one".into()], &AtomicBool::new(false), || Ok(()))
            .unwrap()
    };
    let hits = query("Nimbus");
    assert_eq!(hits.len(), 30);
    assert!(hits.iter().all(|h| h.confidence == 950));
    assert_eq!(hits[29].key.id, "z");
    assert_eq!(query("Skyline").len(), 1);
    assert_eq!(query("Skyline")[0].key.id, "z");
    assert_eq!(hits, query("Nimbus"));
}

#[test]
fn represented_works_keep_original_order_and_raw_confidence() {
    let temp = test_dir::TestDir::new();
    let path = temp.index();
    let mut rows: Vec<_> = (0..60)
        .map(|i| row(&format!("a{i:02}"), "root", None, 930))
        .collect();
    rows.push(row("z", "child", None, 940));
    rows.extend((0..60).map(|i| row(&format!("b{i:02}"), "child", None, 900)));
    let aliases = [
        alias("Nimbus", "root", false),
        alias("Skyline", "child", false),
    ];
    let edge = SeriesEdge {
        parent: "root".into(),
        child: "child".into(),
    };
    build_with_series(&path, &identity(), &rows, &aliases, &[edge]).unwrap();
    let kb = WorkKbHandle::open_readonly(&path, &identity()).unwrap();
    let hits = kb
        .lookup(
            "Nimbus",
            &["one".into()],
            &AtomicBool::new(false),
            || Ok(()),
        )
        .unwrap();
    assert_eq!(hits.len(), 30);
    assert_eq!(hits[0].key.id, "z");
    assert_eq!(hits[29].key.id, "a28");
    assert!(hits
        .windows(2)
        .all(|pair| pair[0].order() < pair[1].order()));
}

#[test]
fn authorized_exact_top_ten_survives_series_selection() {
    use search_sidecar::{recall::Engine, Retrieval};
    use serde_json::json;

    let temp = test_dir::TestDir::new();
    let path = temp.index();
    let rows: Vec<_> = (0..60)
        .map(|i| {
            if i < 30 {
                row(&format!("a{i:02}"), "root", None, 930)
            } else {
                row(&format!("b{i:02}"), "child", None, 900)
            }
        })
        .collect();
    let aliases = [
        alias("Nimbus", "root", false),
        alias("Skyline", "child", false),
    ];
    let edge = SeriesEdge {
        parent: "root".into(),
        child: "child".into(),
    };
    build_with_series(&path, &identity(), &rows, &aliases, &[edge]).unwrap();
    let docs: Vec<Doc> = rows
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let title = if i < 10 { "Nimbus" } else { "Instrumental" };
            serde_json::from_value(json!({
                "key":r.key,"library":"one","instance":"i","name":title,"aliases":[],
                "genres":[],"year":null,"duration_ms":null,"version":"unknown",
                "mbid":null,"isrc":null,"edges":[]
            }))
            .unwrap()
        })
        .collect();
    let run = |engine: Engine| {
        let req = serde_json::from_value(json!({
            "v":1,"rid":"a".repeat(32),"gen":"g","lease":"l","budget_ms":100,
            "libraries":["one"],"kinds":["song"],"q":"Nimbus","min_seq":0,
            "filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":30
        }))
        .unwrap();
        let hits = engine.search(req).unwrap().hits;
        let ranked = engine
            .rank(Rank {
                v: 1,
                rid: "b".repeat(32),
                budget_ms: 20,
                lease: "l".into(),
                accepted: hits
                    .iter()
                    .enumerate()
                    .map(|(i, h)| Accepted {
                        hit: i as u64,
                        proof: (0..h.evidence.len() as u64).collect(),
                        primary_complete: false,
                    })
                    .collect(),
            })
            .unwrap();
        ranked
            .order
            .iter()
            .map(|&i| hits[i as usize].key.id.clone())
            .collect::<Vec<_>>()
    };
    let original = run(Engine::memory(docs.clone()).unwrap());
    let handle = WorkKbHandle::open_readonly(&path, &identity()).unwrap();
    let enhanced = run(Engine::memory(docs)
        .unwrap()
        .attach_work_kb(handle)
        .unwrap());
    assert_eq!(original.len(), 10);
    assert_eq!(original, enhanced[..10]);
    assert_eq!(enhanced.len(), 30);
    assert!(enhanced[10..20].iter().any(|id| id.starts_with('b')));
    assert!(enhanced.windows(2).all(|pair| pair[0] < pair[1]));
}
