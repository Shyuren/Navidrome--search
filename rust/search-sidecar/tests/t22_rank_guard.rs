#[path = "../src/work_kb/test_dir.rs"]
mod test_dir;
use search_sidecar::{recall::Engine, wire::*, work_kb::*, Retrieval};
use serde_json::json;

fn doc(id: &str, name: &str) -> Doc {
    serde_json::from_value(json!({"key":{"kind":"song","id":id},"library":"one","instance":"i","name":name,"aliases":[],"genres":[],"year":null,"duration_ms":null,"version":"unknown","mbid":null,"isrc":null,"edges":[]})).unwrap()
}
fn request(q: &str) -> Search {
    serde_json::from_value(json!({"v":1,"rid":"a".repeat(32),"gen":"g","lease":"l","budget_ms":100,"libraries":["one"],"kinds":["song"],"q":q,"min_seq":0,"filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":30})).unwrap()
}
fn run(engine: &Engine, q: &str, kb_proof: bool) -> Vec<String> {
    let hits = engine.search(request(q)).unwrap().hits;
    let rank = engine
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
                    proof: h
                        .evidence
                        .iter()
                        .enumerate()
                        .filter_map(|(j, e)| {
                            (kb_proof || e.lane != Lane::WorkKb).then_some(j as u64)
                        })
                        .collect(),
                    primary_complete: false,
                })
                .collect(),
        })
        .unwrap();
    rank.order
        .iter()
        .map(|&i| hits[i as usize].key.id.clone())
        .collect()
}
#[test]
fn mixed_kb_evidence_cannot_reorder_exact_titles_or_change_authorized_points() {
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
    let rows = ["b", "a"]
        .iter()
        .enumerate()
        .map(|(i, id)| BindingRow {
            key: Key {
                kind: Kind::Song,
                id: (*id).into(),
            },
            library: "one".into(),
            instance: "i".into(),
            edges: vec![BindingEdge {
                entity_id: "work:x".into(),
                role: None,
                relation: Some(WorkRelation::Op),
                confidence: 1000 - i as u16 * 100,
            }],
        })
        .collect::<Vec<_>>();
    let aliases = vec![Alias {
        form: "norm".into(),
        norm: "晴天".into(),
        kind: "work".into(),
        entity_id: "work:x".into(),
        priority: 0,
        locale: "zh".into(),
        raw: "晴天".into(),
        ambiguous: 0,
    }];
    build(&path, &identity, &rows, &aliases).unwrap();
    let docs = vec![doc("a", "晴天"), doc("b", "晴天")];
    let off = Engine::memory(docs.clone()).unwrap();
    let on = Engine::memory(docs)
        .unwrap()
        .attach_work_kb(WorkKbHandle::open_readonly(&path, &identity).unwrap())
        .unwrap();
    assert_eq!(run(&off, "晴天", true), ["a", "b"]);
    assert_eq!(run(&on, "晴天", true), ["a", "b"]);
    assert_eq!(run(&on, "晴天", false), ["a", "b"]);
    let mut first = request("晴天");
    first.limit = 1;
    assert_eq!(on.search(first).unwrap().hits[0].key.id, "a");
}

#[test]
fn role_intent_quota_spans_revocation_and_library_isolation() {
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
    let mut docs = vec![];
    let mut rows = vec![];
    for i in 0..45 {
        let id = format!("bound-{i:02}");
        docs.push(doc(&id, "unrelated"));
        rows.push(BindingRow {
            key: docs.last().unwrap().key.clone(),
            library: "one".into(),
            instance: "i".into(),
            edges: vec![BindingEdge {
                entity_id: "person:x".into(),
                role: Some(CreditRole::Composer),
                relation: None,
                confidence: 950,
            }],
        });
    }
    let mut singer = doc("singer", "演唱");
    singer.credits.push(CreditRef {
        role: CreditRole::Lyricist,
        name: "作者".into(),
        aliases: vec![],
    });
    docs.push(singer);
    let aliases = vec![Alias {
        form: "norm".into(),
        norm: "作者".into(),
        kind: "person".into(),
        entity_id: "person:x".into(),
        priority: 0,
        locale: "zh".into(),
        raw: "作者".into(),
        ambiguous: 0,
    }];
    build(&path, &identity, &rows, &aliases).unwrap();
    let kb = WorkKbHandle::open_readonly(&path, &identity).unwrap();
    assert_eq!(
        kb.lookup(
            "作者 作曲",
            &["one".into()],
            &std::sync::atomic::AtomicBool::new(false),
            || Ok(())
        )
        .unwrap()
        .len(),
        30
    );
    let engine = Engine::memory(docs).unwrap().attach_work_kb(kb).unwrap();
    let hits = engine.search(request("作者 作曲")).unwrap().hits;
    assert!(!hits.is_empty());
    assert!(hits.len() <= 30);
    for h in &hits {
        assert_ne!(h.key.id, "singer");
        assert_eq!(h.library, "one");
        assert_eq!(h.mask, 32);
        assert_eq!(h.evidence.len(), 1);
        let e = &h.evidence[0];
        assert_eq!(
            (e.lane, e.role, e.start, e.end, e.confidence),
            (Lane::WorkKb, Role::Writer, 0, 5, 3)
        );
        assert!(e.related.is_none() && e.relation.is_none());
    }
    engine.release("l");
    assert!(run(&engine, "作者 作曲", false).is_empty());
    assert!(run(&engine, "作者 作词", true).is_empty());
    let mut other = request("作者 作曲");
    other.libraries = vec!["two".into()];
    assert!(engine.search(other).unwrap().hits.is_empty());
    engine.release("l");
    let mut small = request("作者 作曲");
    small.limit = 3;
    assert!(engine.search(small).unwrap().hits.len() <= 3);
    engine.release("l");
    assert_eq!(
        engine.search_cancel(
            request("作者 作曲"),
            &std::sync::atomic::AtomicBool::new(true)
        ),
        Err(Error::Deadline)
    );
    let mut zero = request("作者 作曲");
    zero.budget_ms = 0;
    assert_eq!(engine.search(zero), Err(Error::Deadline));
}
