use super::*;
use serde_json::json;
use std::cell::Cell;

// Count work on a broad posting without depending on the host's wall clock.
#[derive(Eq, PartialEq)]
struct Score<'a>(u32, &'a Cell<usize>);

impl Ord for Score<'_> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.1.set(self.1.get() + 1);
        self.0.cmp(&other.0)
    }
}

impl PartialOrd for Score<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[test]
fn broad_posting_rejects_losers_at_the_heap_boundary() {
    let comparisons = Cell::new(0);
    let cap = quota(3, true).0 * 2;
    let mut heap = BinaryHeap::with_capacity(cap);
    let mut offer = |segment, doc, score| {
        let addr = DocAddress::new(segment, doc);
        keep_best(&mut heap, cap, (Score(score, &comparisons), Reverse(addr)));
    };
    for doc in 0..cap as u32 {
        offer(0, doc, 10);
    }
    // Neither lower scores nor equal scores at later addresses can enter.
    comparisons.set(0);
    let tail = 4096;
    for doc in 0..tail {
        offer(1, doc, 9 + doc % 2);
    }
    let rejected_cost = comparisons.get();
    // A late winner must still displace the last address of the tied group.
    offer(2, 0, 11);
    let actual: Vec<_> = heap
        .into_sorted_vec()
        .into_iter()
        .map(|Reverse((_, Reverse(addr)))| addr)
        .collect();
    let expected: Vec<_> = std::iter::once(DocAddress::new(2, 0))
        .chain((0..cap as u32 - 1).map(|doc| DocAddress::new(0, doc)))
        .collect();
    assert_eq!(actual, expected);
    assert!(
        rejected_cost <= tail as usize,
        "{rejected_cost} comparisons for {tail} rejects"
    );
}

#[test]
fn sparse_alias_is_complete_only_before_the_soft_deadline() {
    let song = |id, name, aliases: &[&str]| -> Doc {
        serde_json::from_value(json!({
            "key":{"kind":"song","id":id},"library":"1","instance":"i",
            "name":name,"aliases":aliases,"genres":[],"year":null,"duration_ms":null,
            "version":"unknown","mbid":null,"isrc":null,"edges":[]
        }))
        .unwrap()
    };
    let engine = Engine::memory(vec![
        song("first", "Drizzle rain", &[]),
        song("last", "Harbor", &["Drizzle"]),
    ])
    .unwrap();
    let request: Search = serde_json::from_value(json!({
        "v":1,"rid":"a".repeat(32),"gen":"g","lease":"l","budget_ms":100,
        "libraries":["1"],"kinds":["song"],"q":"drizzle","min_seq":0,"limit":65,
        "filters":{"ids":[],"genres":[],"year_min":null,"year_max":null}
    }))
    .unwrap();
    let start = Instant::now();
    let ticks = Cell::new(0);
    let run = |at, ms| {
        engine.release("l");
        ticks.set(0);
        engine
            .search_at(request.clone(), &AtomicBool::new(false), &|| {
                ticks.set(ticks.get() + 1);
                if ticks.get() >= at {
                    start + Duration::from_millis(ms)
                } else {
                    start
                }
            })
            .unwrap()
    };
    let full = run(usize::MAX, 0);
    assert!(full.cut.is_empty());
    assert_eq!(full.hits.len(), 2);
    assert_eq!(full.hits[0].key.id, "first");
    assert_eq!(full.hits[1].key.id, "last");
    assert_eq!(full.hits[1].mask, 16);
    // Find the last checkpoint before the alias lands, independent of segment layout.
    for at in (2..=ticks.get()).rev() {
        let partial = run(at, 60);
        if partial.hits == full.hits[..1] {
            assert_eq!(partial.cut, [Cut::Soft]);
            assert_eq!(run(at, 59), full);
            return;
        }
    }
    panic!("missing soft boundary before the longtail hit");
}
