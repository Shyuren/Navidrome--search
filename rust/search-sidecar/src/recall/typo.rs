use super::*;

// The immutable index stores one STRING kind per document, not a fast field.
// Invert the three disjoint postings once for this exact Searcher snapshot.
pub(super) struct Kinds {
    by_segment: Vec<Vec<u8>>,
    scores: [f32; 3],
}

impl Kinds {
    pub(super) fn load(searcher: &Searcher) -> Result<Self, Error> {
        let field = searcher
            .schema()
            .get_field("kind")
            .map_err(|_| Error::Schema)?;
        let mut by_segment: Vec<_> = searcher
            .segment_readers()
            .iter()
            .map(|seg| vec![u8::MAX; seg.max_doc() as usize])
            .collect();
        let mut scores = [0.; 3];
        for (slot, kind) in KINDS.into_iter().enumerate() {
            let term = Term::from_field_text(field, index::kind(kind));
            let weight =
                tantivy::query::Bm25Weight::for_terms(searcher, std::slice::from_ref(&term))
                    .map_err(|_| Error::Corrupt)?;
            // A single untokenized value has both field length and frequency 1.
            scores[slot] = weight.score(tantivy::fieldnorm::FieldNormReader::fieldnorm_to_id(1), 1);
            for (seg, kinds) in searcher.segment_readers().iter().zip(&mut by_segment) {
                let Some(mut docs) = seg
                    .inverted_index(field)
                    .map_err(|_| Error::Corrupt)?
                    .read_postings(&term, IndexRecordOption::Basic)
                    .map_err(|_| Error::Corrupt)?
                else {
                    continue;
                };
                while docs.doc() != TERMINATED {
                    let entry = &mut kinds[docs.doc() as usize];
                    if *entry != u8::MAX {
                        return Err(Error::Corrupt);
                    }
                    *entry = slot as u8;
                    docs.advance();
                }
            }
        }
        Ok(Self { by_segment, scores })
    }
}

impl Engine {
    pub(super) fn typo_candidates(
        &self,
        r: &Search,
        probes: &[(&str, String)],
        cap: usize,
        clock: &Clock,
    ) -> Result<Vec<std::vec::IntoIter<DocAddress>>, Error> {
        let (mut filters, union) = self.probe_query(r, probes);
        let scoring = EnableScoring::enabled_from_searcher(&self.searcher);
        // Only omit a filter when its single posting covers every segment doc.
        let library = (filters.len() == 1 && r.libraries.len() == 1).then(|| {
            Term::from_field_text(
                self.searcher.schema().get_field("library").unwrap(),
                &r.libraries[0],
            )
        });
        let bare = library
            .as_ref()
            .map(|_| union.weight(scoring))
            .transpose()
            .map_err(|_| Error::Corrupt)?;
        filters.push(Box::new(union));
        let filtered = BooleanQuery::intersection(filters)
            .weight(scoring)
            .map_err(|_| Error::Corrupt)?;
        let requested = KINDS.map(|k| r.kinds.contains(&k));
        let mut heaps = requested.map(|_| BinaryHeap::with_capacity(cap));
        for (ord, seg) in self.searcher.segment_readers().iter().enumerate() {
            clock.check()?;
            let all = if let Some(term) = &library {
                seg.inverted_index(term.field())
                    .map_err(|_| Error::Corrupt)?
                    .doc_freq(term)
                    .map_err(|_| Error::Corrupt)?
                    == seg.max_doc()
            } else {
                false
            };
            let weight = if all {
                bare.as_ref().unwrap()
            } else {
                &filtered
            };
            let mut scorer = weight.scorer(seg, 1.).map_err(|_| Error::Corrupt)?;
            let kinds = &self.kinds.by_segment[ord];
            let mut steps = 0u32;
            while scorer.doc() != TERMINATED {
                if steps.is_multiple_of(16) {
                    clock.check()?;
                } else if clock.cancel.load(Ordering::Relaxed) {
                    return Err(Error::Deadline);
                }
                steps += 1;
                let id = scorer.doc();
                let slot = kinds[id as usize] as usize;
                if slot < KINDS.len() && requested[slot] && !seg.is_deleted(id) {
                    let score = scorer.score() + self.kinds.scores[slot];
                    let score = if all { score + 1. } else { score };
                    keep_best(
                        &mut heaps[slot],
                        cap,
                        (score.to_bits(), Reverse(DocAddress::new(ord as u32, id))),
                    );
                }
                scorer.advance();
            }
            clock.check()?;
        }
        Ok(heaps
            .into_iter()
            .zip(requested)
            .filter(|(_, enabled)| *enabled)
            .map(|(heap, _)| ordered(heap).into_iter())
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unified_heaps_match_independent_kind_intersections() {
        let index = Index::create_in_ram(index::schema());
        let schema = index.schema();
        let field = |name| schema.get_field(name).unwrap();
        let mut writer = index
            .writer_with_num_threads::<TantivyDocument>(1, 20_000_000)
            .unwrap();
        writer.set_merge_policy(Box::new(tantivy::merge_policy::NoMergePolicy));
        for i in 0..1200 {
            let mut doc = TantivyDocument::new();
            doc.add_text(field("kind"), index::kind(KINDS[i % 3]));
            doc.add_text(
                field("library"),
                if i < 600 || i % 5 != 0 {
                    "one"
                } else {
                    "other"
                },
            );
            doc.add_text(field("id"), i.to_string());
            for (token, period) in [("a", 1), ("b", 2), ("c", 7), ("d", 11)] {
                if i % period == 0 {
                    doc.add_text(field("short"), token);
                }
            }
            writer.add_document(doc).unwrap();
            if i == 599 {
                writer.commit().unwrap();
            }
        }
        writer.delete_term(Term::from_field_text(field("id"), "0"));
        writer.commit().unwrap();
        let engine = Engine::open(&index, "g".into(), 0, 0).unwrap();
        assert_eq!(engine.searcher.segment_readers().len(), 2);
        let mut request: Search = serde_json::from_value(serde_json::json!({
            "v":1,"rid":"0".repeat(32),"gen":"g","lease":"l","budget_ms":99,
            "libraries":["one"],"kinds":["song","artist","album"],"q":"abcd","min_seq":0,"limit":300,
            "filters":{"ids":[],"genres":[],"year_min":null,"year_max":null}
        })).unwrap();
        let probes = Plan::new(&request.q).unwrap().probes(Lane::Typo);
        let start = Instant::now();
        let end = start + Duration::from_millis(60);
        let clock = Clock {
            now: &|| start,
            cancel: &AtomicBool::new(false),
            end,
            soft: end,
        };
        for (case, kinds) in [
            KINDS.to_vec(),
            vec![Kind::Song, Kind::Album],
            vec![Kind::Artist],
            KINDS.to_vec(),
        ]
        .into_iter()
        .enumerate()
        {
            if case == 3 {
                request.libraries.push("other".into());
                request.filters.ids = ["0", "1", "2", "3", "605", "610", "615"]
                    .map(String::from)
                    .to_vec();
            }
            request.kinds = kinds;
            for cap in [1, 50, 80, 1200] {
                let expected: Vec<_> = KINDS
                    .into_iter()
                    .filter(|k| request.kinds.contains(k))
                    .map(|k| {
                        engine
                            .candidates(&request, k, &probes, cap, &clock)
                            .unwrap()
                    })
                    .collect();
                let actual: Vec<_> = engine
                    .typo_candidates(&request, &probes, cap, &clock)
                    .unwrap()
                    .into_iter()
                    .map(|list| list.collect::<Vec<_>>())
                    .collect();
                assert_eq!(actual, expected);
            }
        }
    }
}
