use search_sidecar::{
    analysis::*,
    recall::{Engine, QUOTAS},
    wire::*,
    Retrieval,
};
use serde_json::{json, Value};
use std::sync::atomic::AtomicBool;

fn gold() -> Value {
    serde_json::from_str(include_str!("../../../tests/m4/vectors/gold.json")).unwrap()
}
#[test]
fn python_parity() {
    let g = gold();
    for row in g["forms"].as_array().unwrap() {
        let a = analyze(row["name"].as_str().unwrap());
        assert_eq!(json!(a.forms), row["forms"], "{}", row["name"]);
        assert_eq!(json!(a.syllables), row["syllables"]);
        assert_eq!(json!(a.tri), row["tri"]);
    }
    assert_eq!(json!(fuzzy("zhanglin")), g["fuzzy"]);
    assert_eq!(json!(QUOTAS), g["quotas"]);
    assert_eq!(
        json!(terms("  Straße  桜駅")
            .iter()
            .map(|t| t.span)
            .collect::<Vec<_>>()),
        g["spans"]
    );
    assert_eq!(terms("e\u{301}")[0].span, (0, 2));
    assert_eq!(terms("a b c d e f g h i").len(), 8);
    assert_eq!(terms(&"x".repeat(300))[0].span, (0, 256));
}
fn doc(kind: Kind, id: &str, name: &str) -> Doc {
    Doc {
        key: Key {
            kind,
            id: id.into(),
        },
        library: "1".into(),
        instance: "i".into(),
        name: name.into(),
        aliases: vec![],
        genres: vec![],
        year: None,
        duration_ms: Some(100000),
        version: Version::Studio,
        mbid: None,
        isrc: None,
        edges: vec![],
        works: vec![],
        credits: vec![],
        embedding_ref: None,
    }
}
fn song(id: &str, name: &str, artist: &str) -> Doc {
    let mut d = doc(Kind::Song, id, name);
    d.edges.push(Edge {
        to: Key {
            kind: Kind::Artist,
            id: artist.into(),
        },
        role: EdgeRole::Primary,
        relation: artist.into(),
    });
    d
}
fn request(q: &str, k: Kind) -> Search {
    Search {
        v: 1,
        rid: "a".repeat(32),
        budget_ms: 100,
        gen: "g".into(),
        lease: q.into(),
        min_seq: 0,
        libraries: vec!["1".into()],
        kinds: vec![k],
        q: q.into(),
        filters: Filter {
            ids: vec![],
            genres: vec![],
            year_min: None,
            year_max: None,
        },
        limit: 300,
        semantic_mode: Default::default(),
    }
}
fn ranked(e: &Engine, q: &str, k: Kind, complete: bool) -> (Vec<String>, RankReply, Vec<Hit>) {
    let hits = e.search(request(q, k)).unwrap().hits;
    let accepted = hits
        .iter()
        .enumerate()
        .rev()
        .map(|(i, h)| Accepted {
            hit: i as u64,
            proof: (0..h.evidence.len() as u64).collect(),
            primary_complete: complete,
        })
        .collect();
    let r = e
        .rank(Rank {
            v: 1,
            rid: "b".repeat(32),
            lease: q.into(),
            budget_ms: 20,
            accepted,
        })
        .unwrap();
    (
        r.order
            .iter()
            .map(|&i| hits[i as usize].key.id.clone())
            .collect(),
        r,
        hits,
    )
}
fn album(d: &mut Doc) {
    d.edges.push(Edge {
        role: EdgeRole::Album,
        to: Key {
            kind: Kind::Album,
            id: "chopin".into(),
        },
        relation: "release".into(),
    })
}
#[test]
fn fixed_replay() {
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
    let e = Engine::memory(docs).unwrap();
    for c in gold()["fixed"].as_array().unwrap() {
        let q = c["query"].as_str().unwrap();
        let (ids, _, hits) = ranked(
            &e,
            q,
            serde_json::from_value(c["kind"].clone()).unwrap(),
            true,
        );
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
}
#[test]
fn fold_requires_pairwise_proof() {
    for mode in [
        "chain",
        "unauthorized",
        "conflict",
        "album",
        "live",
        "weak",
        "bridge",
    ] {
        let mut docs = vec![
            doc(Kind::Artist, "jay", "周杰伦"),
            doc(Kind::Album, "chopin", "专辑"),
        ];
        for (i, id) in ["c", "b", "a"].into_iter().enumerate() {
            let mut d = song(id, "晴天", "jay");
            album(&mut d);
            if mode != "weak" {
                d.isrc = Some("USABC1234567".into());
            }
            if mode == "chain" {
                d.duration_ms = Some(100000 + i as u64 * 1900);
            }
            if mode == "conflict" || mode == "bridge" {
                d.mbid = Some(format!(
                    "12345678-1234-4123-a123-12345678901{}",
                    if mode == "bridge" { 1 } else { i }
                ));
            }
            if mode == "bridge" {
                if id == "a" {
                    d.mbid = None
                }
                if id == "c" {
                    d.isrc = None
                }
            }
            if mode == "live" {
                d.version = Version::Live
            }
            docs.push(d);
        }
        let e = Engine::memory(docs).unwrap();
        let q = match mode {
            "album" => "专辑 晴天",
            "live" => "晴天 现场",
            _ => "晴天",
        };
        let (ids, r, h) = ranked(&e, q, Kind::Song, mode != "unauthorized");
        if matches!(mode, "chain" | "bridge") {
            assert_eq!(json!(ids), gold()["order"]);
            assert_eq!(
                json!(r
                    .folded
                    .iter()
                    .map(|p| [&h[p.kept as usize].key.id, &h[p.dropped as usize].key.id])
                    .collect::<Vec<_>>()),
                gold()["folded"]
            );
        } else {
            assert_eq!(ids, ["a", "b", "c"], "{mode}");
        }
    }
}
#[test]
fn isolation_and_cancel() {
    let mut a = doc(Kind::Artist, "jay", "周杰伦");
    a.library = "2".into();
    let e = Engine::memory(vec![a, song("s", "晴天", "jay")]).unwrap();
    let r = request("周杰伦 晴天", Kind::Song);
    assert_eq!(
        e.search_cancel(r.clone(), &AtomicBool::new(true)),
        Err(Error::Deadline)
    );
    assert!(e
        .search(r)
        .unwrap()
        .hits
        .iter()
        .all(|h| h.evidence.iter().all(|x| x.related.is_none())));
}
#[test]
fn shared_quota() {
    let docs = [Kind::Song, Kind::Artist, Kind::Album]
        .into_iter()
        .flat_map(|k| (0..120).map(move |i| doc(k, &i.to_string(), "gold")))
        .collect();
    let e = Engine::memory(docs).unwrap();
    let mut r = request("gold", Kind::Song);
    r.kinds.extend([Kind::Artist, Kind::Album]);
    let hits = e.search(r).unwrap().hits;
    assert_eq!(hits.len(), 100);
    for k in [Kind::Song, Kind::Artist, Kind::Album] {
        assert!(hits.iter().filter(|h| h.key.kind == k).count() >= 30)
    }
}
