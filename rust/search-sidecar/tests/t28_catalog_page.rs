//! Candidate selection precedes caller proof validation. An equally strong
//! late title must not disappear solely because the page is shorter.
use search_sidecar::{recall::Engine, wire::*, Retrieval};
use serde_json::json;

fn page(engine: &Engine, offset: usize, count: usize, libraries: &[&str]) -> Vec<String> {
    let request = serde_json::from_value(json!({
        "v":1,"rid":"a".repeat(32),"gen":"g","lease":"page","budget_ms":100,
        "libraries":libraries,"kinds":["song"],"q":"晴天","min_seq":0,
        "filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":300
    }))
    .unwrap();
    let hits = engine.search(request).unwrap().hits;
    assert_eq!(hits.len(), 38);
    assert!(hits.iter().all(|h| h.library == "one"));
    let rank = engine
        .rank(Rank {
            v: 1,
            rid: "b".repeat(32),
            budget_ms: 20,
            lease: "page".into(),
            accepted: hits
                .iter()
                .take(offset + count + 2)
                .enumerate()
                .map(|(i, hit)| Accepted {
                    hit: i as u64,
                    proof: (0..hit.evidence.len() as u64).collect(),
                    primary_complete: false,
                })
                .collect(),
        })
        .unwrap();
    rank.order
        .iter()
        .skip(offset)
        .take(count)
        .map(|&i| hits[i as usize].key.id.clone())
        .collect()
}

#[test]
fn version_preference_survives_page_boundaries_and_library_filter() {
    let docs = (0..39)
        .map(|i| {
            let version = if (23..36).contains(&i) {
                "live"
            } else {
                "studio"
            };
            let library = if i == 38 { "private" } else { "one" };
            serde_json::from_value(json!({
                "key":{"kind":"song","id":format!("s{i:02}")},"library":library,
                "instance":"test","name":"晴天","aliases":[],"genres":[],"year":null,
                "duration_ms":null,"version":version,"mbid":null,"isrc":null,"edges":[]
            }))
            .unwrap()
        })
        .collect();
    let engine = Engine::memory(docs).unwrap();
    let full = page(&engine, 0, 50, &["one", "absent"]);
    assert_eq!(&full[23..25], &["s36", "s37"]);
    assert_eq!(page(&engine, 0, 25, &["one"]), full[..25]);
    let mut joined = page(&engine, 0, 24, &["one"]);
    joined.extend(page(&engine, 24, 1, &["one"]));
    joined.extend(page(&engine, 25, 13, &["one"]));
    assert_eq!(joined, full);
}
