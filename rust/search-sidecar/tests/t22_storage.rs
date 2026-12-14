use search_sidecar::{wire::*, work_kb::*};
use std::sync::atomic::AtomicBool;
fn identity() -> Identity {
    Identity {
        generation: "storage".into(),
        revision: 1,
        sequence: 0,
        instance: "i".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    }
}
fn alias() -> Alias {
    Alias {
        form: "norm".into(),
        norm: "author".into(),
        kind: "person".into(),
        entity_id: "person:1".into(),
        priority: 0,
        locale: "en".into(),
        raw: "author".into(),
        ambiguous: 0,
    }
}
fn row(id: &str, library: &str, confidence: u16) -> BindingRow {
    BindingRow {
        key: Key {
            kind: Kind::Song,
            id: id.into(),
        },
        library: library.into(),
        instance: "i".into(),
        edges: vec![BindingEdge {
            entity_id: "person:1".into(),
            role: Some(CreditRole::Composer),
            relation: None,
            confidence,
        }],
    }
}
fn lookup(kb: &WorkKbHandle) -> Vec<Candidate> {
    kb.lookup(
        "author",
        &["a".into(), "z".into()],
        &AtomicBool::new(false),
        || Ok(()),
    )
    .unwrap()
}
#[test]
fn append_delete_restart_put_clear_compact_and_old_reader() {
    let p = std::env::temp_dir().join(format!("t22-storage-{}", std::process::id()));
    let compacted = p.with_extension("compact");
    let _ = std::fs::remove_dir_all(&p);
    let _ = std::fs::remove_dir_all(&compacted);
    let id = identity();
    build(&p, &id, &[row("song", "a", 950)], &[alias()]).unwrap();
    let old = WorkKbHandle::open_readonly(&p, &id).unwrap();
    let mut next = id.clone();
    next.revision += 1;
    next.sequence += 1;
    append_delta(
        &p,
        &id,
        &next,
        &[],
        &[(row("song", "a", 950).key, "a".into())],
        &[alias()],
    )
    .unwrap();
    assert!(lookup(&WorkKbHandle::open_readonly(&p, &next).unwrap()).is_empty());
    assert_eq!(lookup(&old).len(), 1);
    assert!(WorkKbHandle::open_readonly(&p, &id).is_err());
    let mut final_id = next.clone();
    final_id.revision += 1;
    final_id.sequence += 1;
    append_delta(
        &p,
        &next,
        &final_id,
        &[row("song", "a", 1000)],
        &[],
        &[alias()],
    )
    .unwrap();
    let latest = WorkKbHandle::open_readonly(&p, &final_id).unwrap();
    assert_eq!(lookup(&latest)[0].confidence, 1000);
    let mut empty_id = final_id.clone();
    empty_id.revision += 1;
    empty_id.sequence += 1;
    let mut empty = row("song", "a", 950);
    empty.edges.clear();
    append_delta(&p, &final_id, &empty_id, &[empty], &[], &[alias()]).unwrap();
    assert!(lookup(&WorkKbHandle::open_readonly(&p, &empty_id).unwrap()).is_empty());
    // A pinned pre-clear reader continues to expose its own immutable tuple.
    assert_eq!(lookup(&latest)[0].confidence, 1000);
    let mut final_id = empty_id.clone();
    final_id.revision += 1;
    final_id.sequence += 1;
    append_delta(
        &p,
        &empty_id,
        &final_id,
        &[row("song", "a", 1000)],
        &[],
        &[alias()],
    )
    .unwrap();
    compact(&p, &compacted, &final_id, &[alias()]).unwrap();
    assert_eq!(
        lookup(&WorkKbHandle::open_readonly(&compacted, &final_id).unwrap())[0].confidence,
        1000
    );
    std::fs::remove_dir_all(p).unwrap();
    std::fs::remove_dir_all(compacted).unwrap();
}
#[test]
fn later_library_quality_and_nonadjacent_dedup() {
    let p = std::env::temp_dir().join(format!("t22-storage-quality-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    let mut rows: Vec<_> = (0..80).map(|i| row(&format!("{i:03}"), "a", 850)).collect();
    rows.push(row("best", "z", 1000));
    build(&p, &identity(), &rows, &[alias()]).unwrap();
    let kb = WorkKbHandle::open_readonly(&p, &identity()).unwrap();
    assert_eq!(lookup(&kb)[0].key.id, "best");
    std::fs::remove_dir_all(p).unwrap();
}
#[test]
fn stable_codes_integrity_and_shared_clock() {
    let p = std::env::temp_dir().join(format!("t22-storage-integrity-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    let mut r = row("song", "a", 950);
    r.edges.push(BindingEdge {
        entity_id: "person:1".into(),
        role: Some(CreditRole::Lyricist),
        relation: None,
        confidence: 1000,
    });
    build(&p, &identity(), &[r], &[alias()]).unwrap();
    let kb = WorkKbHandle::open_readonly(&p, &identity()).unwrap();
    assert_eq!(lookup(&kb).len(), 1);
    assert_eq!(lookup(&kb)[0].code, 16);
    let stop = AtomicBool::new(false);
    // A caller clock permits a deliberately slow query; there is no private Instant.
    let result = kb
        .lookup("author composer", &["a".into()], &stop, || {
            std::thread::sleep(std::time::Duration::from_millis(2));
            Ok(())
        })
        .unwrap();
    assert_eq!(result.len(), 1);
    assert!(kb
        .lookup("author", &["a".into()], &stop, || Err(Error::Deadline))
        .is_err());
    let manifest_path = p.join("work-kb.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    manifest["files"]
        .as_object_mut()
        .unwrap()
        .remove("edges.bin");
    std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    assert!(WorkKbHandle::open_readonly(&p, &identity()).is_err());
    std::fs::remove_dir_all(p).unwrap();
}
#[test]
fn dictionary_kind_and_projection_slot_are_checked() {
    let mut person = alias();
    person.kind = "work".into();
    let p = std::env::temp_dir().join(format!("t22-storage-kind-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    assert!(build(&p, &identity(), &[row("song", "a", 950)], &[person]).is_err());
    std::fs::remove_dir_all(&p).unwrap();
    let mut doc: Doc=serde_json::from_value(serde_json::json!({"key":{"kind":"song","id":"song"},"library":"a","instance":"i","name":"song","aliases":[],"genres":[],"edges":[],"year":null,"duration_ms":null,"version":"unknown","mbid":null,"isrc":null,"credits":[{"role":"composer","name":"author","aliases":[]}]})).unwrap();
    let slots = vec![("person:1".into(), CreditRole::Composer, 950)];
    assert!(BindingRow::from_projection_checked(&doc, &slots, &[alias()]).is_ok());
    doc.credits[0].name = "someone else".into();
    assert!(BindingRow::from_projection_checked(&doc, &slots, &[alias()]).is_err());
    let mut person = alias();
    person.raw = "周杰伦".into();
    person.norm = person.raw.clone();
    person.locale = "zh".into();
    doc.credits[0].name = "周结伦".into();
    let checked =
        |doc: &Doc, aliases: &[Alias]| BindingRow::from_projection_checked(doc, &slots, aliases);
    assert!(checked(&doc, &[person.clone()]).is_err());
    doc.credits[0].name = person.raw.clone();
    doc.credits[0].aliases.push("author".into());
    assert!(checked(&doc, &[person.clone(), alias()]).is_ok());
    let mut other = alias();
    other.entity_id = "person:2".into();
    assert!(checked(&doc, &[person.clone(), alias(), other]).is_err());
    person.ambiguous = 1;
    assert!(checked(&doc, &[person, alias()]).is_err());
}
#[test]
fn reviewed_series_expands_only_without_explicit_season() {
    let p = std::env::temp_dir().join(format!("t22-storage-series-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    let mut a = alias();
    a.kind = "work".into();
    a.entity_id = "series".into();
    a.norm = "Titan".into();
    let mut b = a.clone();
    b.entity_id = "season2".into();
    b.norm = "Titan season 2".into();
    let aliases = [a.clone(), b.clone()];
    let work = |id: &str, entity: &str| {
        let mut r = row(id, "a", 950);
        r.edges[0].entity_id = entity.into();
        r.edges[0].role = None;
        r.edges[0].relation = Some(WorkRelation::Op);
        r
    };
    build_with_series(
        &p,
        &identity(),
        &[work("one", "series"), work("two", "season2")],
        &aliases,
        &[SeriesEdge {
            parent: "series".into(),
            child: "season2".into(),
        }],
    )
    .unwrap();
    let kb = WorkKbHandle::open_readonly(&p, &identity()).unwrap();
    let query = |q| {
        kb.lookup(q, &["a".into()], &AtomicBool::new(false), || Ok(()))
            .unwrap()
    };
    assert_eq!(query("Titan").len(), 2);
    assert_eq!(query("Titan season 2")[0].key.id, "two");
    assert!(query("Titan season 3").is_empty());
    let mut next = identity();
    next.sequence += 1;
    next.revision += 1;
    let put = [work("three", "season2")];
    assert_eq!(
        append_delta(&p, &identity(), &next, &put, &[], &aliases[..1]),
        Err(Error::Stale)
    );
    append_delta(&p, &identity(), &next, &put, &[], &aliases).unwrap();
    let out = p.join("compacted");
    assert_eq!(compact(&p, &out, &next, &aliases[..1]), Err(Error::Stale));
    compact(&p, &out, &next, &aliases).unwrap();
    for path in [&p, &out] {
        let current = WorkKbHandle::open_readonly(path, &next).unwrap();
        let hits = current
            .lookup("Titan", &["a".into()], &AtomicBool::new(false), || Ok(()))
            .unwrap();
        assert_eq!(hits.len(), 3);
    }
    assert_eq!(query("Titan").len(), 2);
    let mut third = a.clone();
    third.entity_id = "unrelated".into();
    let collision = p.join("collision");
    build_with_series(
        &collision,
        &identity(),
        &[
            work("one", "series"),
            work("two", "season2"),
            work("three", "unrelated"),
        ],
        &[a, b, third],
        &[SeriesEdge {
            parent: "series".into(),
            child: "season2".into(),
        }],
    )
    .unwrap();
    let current = WorkKbHandle::open_readonly(&collision, &identity()).unwrap();
    assert!(current
        .lookup("Titan", &["a".into()], &AtomicBool::new(false), || Ok(()))
        .unwrap()
        .is_empty());
    std::fs::remove_dir_all(p).unwrap();
}

#[test]
fn empty_bindings_only_leave_delta_tombstones() {
    let path = std::env::temp_dir().join(format!("t22-storage-empty-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let counts = |dir: &std::path::Path, expected: u64| {
        let keys = std::fs::metadata(dir.join("keys.bin")).unwrap();
        assert_eq!(keys.len(), expected * 12);
        let index = tantivy::Index::open_in_dir(dir).unwrap();
        assert_eq!(index.reader().unwrap().searcher().num_docs(), expected);
    };
    let mut empty = row("empty", "a", 950);
    empty.edges.clear();
    let rows = [empty.clone(), row("bound", "a", 950)];
    build(&path, &identity(), &rows, &[alias()]).unwrap();
    counts(&path, 1);
    let pinned = WorkKbHandle::open_readonly(&path, &identity()).unwrap();
    assert_eq!(lookup(&pinned)[0].key.id, "bound");

    let mut next = identity();
    next.sequence += 1;
    next.revision += 1;
    empty.key = rows[1].key.clone();
    append_delta(&path, &identity(), &next, &[empty], &[], &[alias()]).unwrap();
    counts(&path.join("delta-2-1"), 0);
    assert!(lookup(&WorkKbHandle::open_readonly(&path, &next).unwrap()).is_empty());
    let out = path.join("compact");
    compact(&path, &out, &next, &[alias()]).unwrap();
    counts(&out, 0);
    assert!(lookup(&WorkKbHandle::open_readonly(&out, &next).unwrap()).is_empty());
    assert_eq!(lookup(&pinned).len(), 1);
    std::fs::remove_dir_all(path).unwrap();
}
