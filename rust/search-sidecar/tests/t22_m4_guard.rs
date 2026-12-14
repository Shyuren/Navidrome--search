#[path = "../src/work_kb/test_dir.rs"]
mod test_dir;
// Run the original frozen assertions unchanged.
mod original {
    include!("quality.rs");
    #[test]
    fn paired_fixed_replay() {
        let mut jay = doc(Kind::Artist, "jay", "周杰伦");
        jay.aliases.push("Jay Chou".into());
        let mut t = doc(Kind::Artist, "taylor", "Taylor Swift");
        t.aliases.push("泰勒斯威夫特".into());
        let mut docs = vec![
            jay,
            t,
            doc(Kind::Artist, "u", "宇多田光"),
            song("first-love", "First Love", "u"),
            doc(Kind::Album, "chopin", "十一月的萧邦"),
            doc(Kind::Artist, "Michael Jay", "Michael Jay"),
            song("qt-other", "晴天", "u"),
            song("24hr Supermarket", "24hr Supermarket", "u"),
        ];
        for (id, v) in [
            ("qt", Version::Studio),
            ("qt-reissue", Version::Studio),
            ("qt-live", Version::Live),
            ("qt-inst", Version::Instrumental),
            ("qt-cover", Version::Cover),
            ("yq", Version::Studio),
            ("yq-live", Version::Live),
        ] {
            let mut d = song(
                id,
                if id.starts_with('y') {
                    "夜曲"
                } else {
                    "晴天"
                },
                "jay",
            );
            d.version = v;
            if id.starts_with('y') {
                album(&mut d)
            }
            docs.push(d);
        }
        let off = Engine::memory(docs.clone()).unwrap();
        let identity = search_sidecar::work_kb::Identity {
            generation: "g".into(),
            revision: 0,
            sequence: 0,
            instance: "i".into(),
            kb_version: "a".repeat(64),
            dictionary_version: "b".repeat(64),
        };
        let temp = super::test_dir::TestDir::new();
        let path = temp.index();
        let bindings = vec![search_sidecar::work_kb::BindingRow {
            key: docs.last().unwrap().key.clone(),
            library: "1".into(),
            instance: "i".into(),
            edges: vec![search_sidecar::work_kb::BindingEdge {
                entity_id: "work:guard".into(),
                role: None,
                relation: Some(WorkRelation::Op),
                confidence: 990,
            }],
        }];
        let aliases = vec![search_sidecar::work_kb::Alias {
            form: "norm".into(),
            norm: "guard unrelated work".into(),
            kind: "work".into(),
            entity_id: "work:guard".into(),
            priority: 0,
            locale: "en".into(),
            raw: "guard unrelated work".into(),
            ambiguous: 0,
        }];
        search_sidecar::work_kb::build(&path, &identity, &bindings, &aliases).unwrap();
        let e = Engine::memory(docs)
            .unwrap()
            .attach_work_kb(
                search_sidecar::work_kb::WorkKbHandle::open_readonly(&path, &identity).unwrap(),
            )
            .unwrap();
        let mut queries = std::collections::HashSet::new();
        for c in gold()["fixed"].as_array().unwrap() {
            let q = c["query"].as_str().unwrap();
            queries.insert(q.to_string());
            let (ids, _, hits) = ranked(
                &e,
                q,
                serde_json::from_value(c["kind"].clone()).unwrap(),
                true,
            );
            let (old_ids, _, old_hits) = ranked(
                &off,
                q,
                serde_json::from_value(c["kind"].clone()).unwrap(),
                true,
            );
            assert_eq!(
                ids.iter().take(10).collect::<Vec<_>>(),
                old_ids.iter().take(10).collect::<Vec<_>>(),
                "{q}"
            );
            assert_eq!(hits, old_hits, "candidate slots and evidence: {q}");
            let a = &c["ordering_assertions"];
            let pos = |v: &Value| ids.iter().position(|i| v == i).unwrap_or(999);
            for id in a["top3"].as_array().into_iter().flatten() {
                assert!(pos(id) < 3, "{q}: {ids:?}");
            }
            for id in a["first_page"].as_array().into_iter().flatten() {
                assert!(pos(id) < 10, "{q}: {ids:?}");
            }
            for p in a["before"].as_array().into_iter().flatten() {
                assert!(pos(&p[0]) < pos(&p[1]), "{q}: {ids:?}");
            }
            for p in a["distinct"].as_array().into_iter().flatten() {
                assert!(pos(&p[0]) != pos(&p[1]) && pos(&p[1]) < 999);
            }
            for id in a["exclude_top3"].as_array().into_iter().flatten() {
                assert!(pos(id) >= 3);
            }
            for span in a["spans"].as_array().into_iter().flatten() {
                assert!(hits.iter().any(|h| h.key.id == "qt"
                    && h.evidence.iter().any(|x| span
                        == &q
                            .chars()
                            .skip(x.start as usize)
                            .take((x.end - x.start) as usize)
                            .collect::<String>())));
            }
            if a["main_artist"].is_string() {
                assert!(hits.iter().any(|h| h
                    .evidence
                    .iter()
                    .any(|p| p.role == Role::Main && p.related.as_ref().unwrap().id == "jay")));
            }
        }
        assert_eq!(queries.len(), 15);
    }
}
