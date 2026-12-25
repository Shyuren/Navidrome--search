#[path = "../src/work_kb/test_dir.rs"]
mod test_dir;

use search_sidecar::{recall::Engine, wire::*, work_kb::*, Retrieval};
use serde_json::json;

#[test]
fn filtered_bindings_read_full_records_and_keep_library_scope() {
    let temp = test_dir::TestDir::new();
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
        norm: "Aurora".into(),
        raw: "Aurora".into(),
        kind: "work".into(),
        entity_id: "w".into(),
        priority: 0,
        locale: "zh".into(),
        ambiguous: 0,
    };
    let mut docs = Vec::new();
    let mut rows = Vec::new();
    for i in 0..18 {
        let library = if i == 0 { "other" } else { "allowed" };
        let key = Key {
            kind: Kind::Song,
            id: format!("song-{i:02}"),
        };
        docs.push(
            serde_json::from_value(json!({
                "key":key,"library":library,"instance":"i",
                "name":format!("Instrumental suite movement number {i}"),"aliases":[],
                "genres":[],"year":if i == 1 { 1999 } else { 2020 },
                "duration_ms":null,"version":"unknown","mbid":null,"isrc":null,"edges":[]
            }))
            .unwrap(),
        );
        rows.push(BindingRow {
            key,
            library: library.into(),
            instance: "i".into(),
            edges: vec![BindingEdge {
                entity_id: "w".into(),
                role: None,
                relation: Some(WorkRelation::Op),
                confidence: 950,
            }],
        });
    }
    build(&temp.index(), &identity, &rows, &[alias]).unwrap();
    let kb = WorkKbHandle::open_readonly(&temp.index(), &identity).unwrap();
    let engine = Engine::memory(docs).unwrap().attach_work_kb(kb).unwrap();
    let request = serde_json::from_value(json!({
        "v":1,"rid":"a".repeat(32),"gen":"g","lease":"l","budget_ms":100,
        "libraries":["allowed"],"kinds":["song"],"q":"Aurora","min_seq":0,
        "filters":{"ids":[],"genres":[],"year_min":2000,"year_max":null},"limit":30
    }))
    .unwrap();
    let hits = engine.search(request).unwrap().hits;
    assert_eq!(hits.len(), 16);
    for (i, hit) in hits.iter().enumerate() {
        assert_eq!(hit.library, "allowed");
        assert_eq!(hit.key.id, format!("song-{:02}", i + 2));
    }
}
