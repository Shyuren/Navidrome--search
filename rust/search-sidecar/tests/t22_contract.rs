#[path = "../src/work_kb/test_dir.rs"]
mod test_dir;
use search_sidecar::{wire::*, work_kb::*};
use serde_json::Value;
use std::sync::atomic::AtomicBool;

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../../tests/m5/t21/v1.json")).unwrap()
}
fn identity() -> Identity {
    Identity {
        generation: "g".into(),
        revision: 1,
        sequence: 0,
        instance: "i".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    }
}
fn doc() -> Doc {
    serde_json::from_value(serde_json::json!({"key":{"kind":"song","id":"song"},"library":"one","instance":"i","name":"music","aliases":[],"genres":[],"year":null,"duration_ms":null,"version":"unknown","mbid":null,"isrc":null,"edges":[]})).unwrap()
}
#[test]
fn t21_slots_are_identity_not_display_names() {
    let f = fixture();
    let mut d = doc();
    d.works = serde_json::from_value(f["wire"]["works"].clone()).unwrap();
    d.credits = serde_json::from_value(f["wire"]["credits"].clone()).unwrap();
    let slots: Vec<CreditSlot> = serde_json::from_value(f["slots"].clone()).unwrap();
    let row = BindingRow::from_projection(&d, &slots).unwrap();
    let aliases: Vec<Alias> = serde_json::from_value(f["aliases"].clone()).unwrap();
    assert!(BindingRow::from_projection_checked(&d, &slots, &aliases).is_ok());
    let mut forged = d.clone();
    forged.works[0].aliases.push("作者".into());
    assert!(BindingRow::from_projection_checked(&forged, &slots, &aliases).is_err());
    forged = d.clone();
    forged.credits[0].aliases.push("作品".into());
    assert!(BindingRow::from_projection_checked(&forged, &slots, &aliases).is_err());
    forged = d.clone();
    forged.credits[0].name = "zuozhe".into();
    assert!(BindingRow::from_projection_checked(&forged, &slots, &aliases).is_err());
    forged = d.clone();
    forged.works[0].title = "作频".into();
    assert!(BindingRow::from_projection_checked(&forged, &slots, &aliases).is_err());
    assert_eq!(row.edges.len(), 2);
    assert_eq!(row.edges[1].entity_id, "vgmdb:artist:1");
    assert!(BindingRow::from_projection(&d, &[]).is_err());
}
#[test]
fn readonly_generation_dictionary_and_role_filter() {
    let temp = test_dir::TestDir::new();
    let path = temp.index();
    let f = fixture();
    let mut d = doc();
    d.works = serde_json::from_value(f["wire"]["works"].clone()).unwrap();
    d.credits = serde_json::from_value(f["wire"]["credits"].clone()).unwrap();
    let slots: Vec<CreditSlot> = serde_json::from_value(f["slots"].clone()).unwrap();
    let aliases: Vec<Alias> = serde_json::from_value(f["aliases"].clone()).unwrap();
    build(
        &path,
        &identity(),
        &[BindingRow::from_projection(&d, &slots).unwrap()],
        &aliases,
    )
    .unwrap();
    let kb = WorkKbHandle::open_readonly(&path, &identity()).unwrap();
    use search_sidecar::{recall::Engine, Retrieval};
    let mut base = d.clone();
    base.works.clear();
    base.credits.clear();
    let request: Search = serde_json::from_value(serde_json::json!({"v":1,"rid":"a".repeat(32),"budget_ms":100,"gen":"g","lease":"l","min_seq":0,"libraries":["one"],"kinds":["song"],"q":"作者 作曲","filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":30})).unwrap();
    let engine = Engine::memory(vec![base]).unwrap();
    assert!(engine.search(request.clone()).unwrap().hits.is_empty());
    engine.release("l");
    assert!(engine.attach_work_kb(kb.clone()).is_err());
    let index = tantivy::Index::create_in_ram(search_sidecar::index::schema());
    search_sidecar::index::build(
        &index,
        vec![{
            let mut d = d.clone();
            d.works.clear();
            d.credits.clear();
            d
        }],
    )
    .unwrap();
    let engine = Engine::open(&index, "g".into(), 1, 0)
        .unwrap()
        .attach_work_kb(kb.clone())
        .unwrap();
    let hits = engine.search(request.clone()).unwrap().hits;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].mask, 32);
    assert_eq!(hits[0].evidence[0].lane, Lane::WorkKb);
    assert_eq!(hits[0].evidence[0].role, Role::Writer);
    assert_eq!(hits[0].evidence[0].confidence, 2);
    assert!(hits[0].evidence[0].related.is_none() && hits[0].evidence[0].relation.is_none());
    let rank = |proof| Rank {
        v: 1,
        rid: "a".repeat(32),
        budget_ms: 20,
        lease: "l".into(),
        accepted: vec![Accepted {
            hit: 0,
            proof,
            primary_complete: false,
        }],
    };
    assert_eq!(engine.rank(rank(vec![0])).unwrap().order, vec![0]);
    engine.search(request).unwrap();
    assert!(engine.rank(rank(vec![])).unwrap().order.is_empty());
    let stop = AtomicBool::new(false);
    let query = |q: &str, lib: &str| kb.lookup(q, &[lib.into()], &stop, || Ok(()));
    assert_eq!(query("作品 OP", "one").unwrap().len(), 1);
    assert_eq!(query("zuopin", "one").unwrap().len(), 1);
    assert_eq!(query("作者 作曲", "one").unwrap().len(), 1);
    assert!(query("作者 作词", "one").unwrap().is_empty());
    assert!(query("作品", "two").unwrap().is_empty());
    assert!(kb
        .lookup("作品", &["one".into()], &AtomicBool::new(true), || Ok(()))
        .is_err());
    assert!(kb
        .lookup("作品", &["one".into()], &stop, || Err(Error::Deadline))
        .is_err());
    for q in ["作", "Series extra", "zp", "seriez"] {
        assert!(query(q, "one").unwrap().is_empty(), "{q}");
    }
    let mut wrong = identity();
    wrong.revision += 1;
    assert!(WorkKbHandle::open_readonly(&path, &wrong).is_err());
    assert!(WorkKbHandle::disabled()
        .lookup("作品", &["one".into()], &stop, || Ok(()))
        .unwrap()
        .is_empty());
}
