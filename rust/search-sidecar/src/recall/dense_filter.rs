use super::*;

struct Dense {
    doc: u32,
    seeks: usize,
}
impl DocSet for Dense {
    fn advance(&mut self) -> u32 {
        self.doc += 1;
        self.doc
    }
    fn seek(&mut self, target: u32) -> u32 {
        self.seeks += 1;
        self.doc = target;
        target
    }
    fn doc(&self) -> u32 {
        self.doc
    }
    fn size_hint(&self) -> u32 {
        10000
    }
}

#[test]
fn dense_filter_avoids_repeated_block_searches() {
    let mut posting = Dense { doc: 0, seeks: 0 };
    for i in 1..4096 {
        assert_eq!(align_filter(&mut posting, i * 2), i * 2);
    }
    assert_eq!(align_filter(&mut posting, 9900), 9900);
    assert_eq!(posting.seeks, 1);
}

#[test]
fn dense_filter_matches_tantivy_scores_and_stops_on_deadline() {
    let index = Index::create_in_ram(index::schema());
    let s = index.schema();
    let field = |name| s.get_field(name).unwrap();
    let mut writer = index
        .writer_with_num_threads::<TantivyDocument>(1, 20_000_000)
        .unwrap();
    for i in 0..6000 {
        let mut doc = TantivyDocument::new();
        doc.add_text(field("kind"), if i % 5 == 0 { "album" } else { "song" });
        doc.add_text(
            field("library"),
            if i % 13 == 0 { "other" } else { "allowed" },
        );
        for (period, token) in [(2, "a"), (3, "b"), (7, "c")] {
            if i % period == 0 {
                doc.add_text(field("short"), token);
            }
        }
        writer.add_document(doc).unwrap();
    }
    writer.commit().unwrap();
    let e = Engine::open(&index, "g".into(), 0, 0).unwrap();
    let seg = &e.searcher.segment_readers()[0];
    let kind = Term::from_field_text(field("kind"), "song");
    let library = Term::from_field_text(field("library"), "allowed");
    let scoring = EnableScoring::enabled_from_searcher(&e.searcher);
    let term = |t| Box::new(TermQuery::new(t, IndexRecordOption::WithFreqs)) as BoxQuery;
    let union = || {
        BooleanQuery::union(
            ["a", "b", "c"]
                .map(|v| term(Term::from_field_text(field("short"), v)))
                .into(),
        )
    };
    let mut reference = BooleanQuery::intersection(vec![
        term(kind.clone()),
        Box::new(ConstScoreQuery::new(term(library.clone()), 1.)),
        Box::new(union()),
    ])
    .weight(scoring)
    .unwrap()
    .scorer(seg, 1.)
    .unwrap();
    let mut expected = vec![];
    while reference.doc() != TERMINATED {
        expected.push((reference.doc(), reference.score().to_bits()));
        reference.advance();
    }
    let bm25 =
        tantivy::query::Bm25Weight::for_terms(&e.searcher, std::slice::from_ref(&kind)).unwrap();
    let start = Instant::now();
    let end = start + Duration::from_millis(60);
    let full = Clock {
        now: &|| start,
        cancel: &AtomicBool::new(false),
        end,
        soft: end,
    };
    let mut actual = vec![];
    let probes = || union().weight(scoring).unwrap().scorer(seg, 1.).unwrap();
    assert!(scan_dense(
        seg,
        probes().as_mut(),
        &kind,
        &library,
        &bm25,
        &full,
        |id, score| {
            actual.push((id, score.to_bits()));
            Ok(())
        }
    )
    .unwrap());
    assert!(actual.len() > 2000);
    assert_eq!(actual, expected);

    let r: Search = serde_json::from_value(serde_json::json!({
        "v":1,"rid":"a".repeat(32),"gen":"g","lease":"l","budget_ms":100,
        "libraries":["allowed"],"kinds":["song"],"q":"abc","min_seq":0,"limit":65,
        "filters":{"ids":[],"genres":[],"year_min":null,"year_max":null}
    }))
    .unwrap();
    let ticks = std::cell::Cell::new(0);
    let clock = Clock {
        now: &|| {
            ticks.set(ticks.get() + 1);
            if ticks.get() > 128 {
                end
            } else {
                start
            }
        },
        ..full
    };
    let terms = ["a", "b", "c"].map(|v| ("short", v.to_string()));
    assert_eq!(
        e.candidates(&r, Kind::Song, &terms, 50, &clock),
        Err(Error::Deadline)
    );
    expected.sort_by_key(|&(id, score)| (Reverse(score), id));
    let top: Vec<_> = expected
        .iter()
        .take(50)
        .map(|&(id, _)| DocAddress::new(0, id))
        .collect();
    assert_eq!(
        e.candidates(&r, Kind::Song, &terms, 50, &full).unwrap(),
        top
    );
}
