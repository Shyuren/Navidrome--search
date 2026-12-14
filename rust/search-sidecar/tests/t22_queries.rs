#[path = "../src/work_kb/test_dir.rs"]
mod test_dir;
use search_sidecar::{wire::*, work_kb::*};
use std::{path::Path, sync::atomic::AtomicBool};
fn identity() -> Identity {
    Identity {
        generation: "g".into(),
        revision: 0,
        sequence: 0,
        instance: "i".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    }
}
fn alias(name: &str, id: &str, person: bool) -> Alias {
    Alias {
        form: "norm".into(),
        norm: name.into(),
        kind: if person { "person" } else { "work" }.into(),
        entity_id: id.into(),
        priority: 0,
        locale: "zh".into(),
        raw: name.into(),
        ambiguous: 0,
    }
}
fn row(id: &str, entity: &str, role: Option<CreditRole>, confidence: u16) -> BindingRow {
    BindingRow {
        key: Key {
            kind: Kind::Song,
            id: id.into(),
        },
        library: "one".into(),
        instance: "i".into(),
        edges: vec![BindingEdge {
            entity_id: entity.into(),
            role,
            relation: if role.is_none() {
                Some(WorkRelation::Op)
            } else {
                None
            },
            confidence,
        }],
    }
}
#[test]
fn representative_complete_names_and_quality_not_physical_order() {
    let temp = test_dir::TestDir::new();
    let p = temp.index();
    let names = [
        "你的名字",
        "进击的巨人",
        "原神",
        "千与千寻",
        "鬼灭之刃",
        "泽野弘之",
        "久石让",
        "方文山",
        "周杰伦",
    ];
    let mut rows = vec![];
    let mut aliases = vec![];
    for (i, name) in names.iter().enumerate() {
        let id = format!("public:{i}");
        let role = if i == 7 {
            Some(CreditRole::Lyricist)
        } else if i >= 5 {
            Some(CreditRole::Composer)
        } else {
            None
        };
        aliases.push(alias(name, &id, i >= 5));
        rows.push(row(&format!("song-{i}"), &id, role, 950));
    }
    for i in 0..256 {
        rows.push(row(
            &format!("early-{i:04}"),
            "public:8",
            Some(CreditRole::Composer),
            850,
        ));
    }
    rows.push(row("zz-best", "public:8", Some(CreditRole::Composer), 1000));
    aliases.push(alias("Kimi no Na wa", "public:0", false));
    aliases.push(alias("shingeki no kyojin", "public:1", false));
    aliases.push(alias("方文山", "other:person", true));
    // A display alias colliding across identities must disable bare-name triggering.
    build(&p, &identity(), &rows, &aliases).unwrap();
    let kb = WorkKbHandle::open_readonly(&p, &identity()).unwrap();
    let stop = AtomicBool::new(false);
    let lookup = |q| kb.lookup(q, &["one".into()], &stop, || Ok(())).unwrap();
    for (i, q) in [
        "你的名字",
        "进击的巨人",
        "原神",
        "千与千寻",
        "鬼灭之刃",
        "泽野弘之",
        "久石让",
    ]
    .iter()
    .enumerate()
    {
        assert!(
            lookup(q).iter().any(|c| c.key.id == format!("song-{i}")),
            "{q}"
        );
    }
    assert!(lookup("方文山").is_empty());
    let hits = lookup("周杰伦 作曲");
    assert_eq!(hits.len(), 30);
    assert_eq!(hits[0].key.id, "zz-best");
    assert!(lookup("周杰伦 作词").is_empty());
    for q in [
        "你的名",
        "原神第二季",
        "周杰伦 演唱",
        "shingeki",
        "snk",
        "genshn",
    ] {
        assert!(lookup(q).is_empty(), "{q}");
    }
    assert_eq!(lookup("Ｋｉｍｉ no Na wa")[0].key.id, "song-0");
    assert_eq!(lookup("SHINGEKI NO KYOJIN")[0].key.id, "song-1");
    drop(kb);
}
fn disk(path: &Path) -> u64 {
    std::fs::read_dir(path)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            if e.file_type().unwrap().is_dir() {
                disk(&e.path())
            } else {
                e.metadata().unwrap().len()
            }
        })
        .sum()
}
fn rss() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find(|l| l.starts_with("VmRSS:"))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u64>()
        .unwrap()
        * 1024
}
#[test]
fn long_ids_four_edges_disk_and_online_rss_budget() {
    let temp = test_dir::TestDir::new();
    let p = temp.index();
    let mut rows = vec![];
    for i in 0..10_000 {
        let mut r = row(
            &format!("navidrome:recording:00000000-0000-4000-8000-{i:012}"),
            "public:work:00000000-0000-4000-8000-000000000001",
            None,
            950,
        );
        for j in 0..3 {
            r.edges.push(BindingEdge {
                entity_id: format!("public:person:00000000-0000-4000-8000-{j:012}"),
                role: Some(CreditRole::Composer),
                relation: None,
                confidence: 950,
            });
        }
        rows.push(r);
    }
    let aliases = vec![alias(
        "作品",
        "public:work:00000000-0000-4000-8000-000000000001",
        false,
    )];
    build(&p, &identity(), &rows, &aliases).unwrap();
    drop(rows);
    let disk = disk(&p);
    let before = rss();
    let kb = WorkKbHandle::open_readonly(&p, &identity()).unwrap();
    let after = rss();
    let added = after.saturating_sub(before);
    eprintln!("T22 sample=10000 edges=40000 disk={disk} disk_million={} online_rss_delta={added} online_rss_million={}",disk*100,added*100);
    assert!(
        disk * 100 < 200 * 1024 * 1024,
        "million-song disk extrapolation: {}",
        disk * 100
    );
    assert!(
        added * 100 < 200 * 1024 * 1024,
        "million-song RSS extrapolation: {}",
        added * 100
    );
    drop(kb);
}

#[test]
fn unique_initials_cannot_trigger_bare_lookup() {
    let temp = test_dir::TestDir::new();
    let path = temp.index();
    let mut tagged = alias("JCHOU", "person", true);
    tagged.form = "initials".into();
    let names = [
        alias("周杰伦", "person", true),
        alias("ZJL", "person", true),
        alias("A12", "person", true),
        alias("Z.J.L.", "person", true),
        tagged,
    ];
    let rows = [row("song", "person", Some(CreditRole::Composer), 950)];
    build(&path, &identity(), &rows, &names).unwrap();
    let kb = WorkKbHandle::open_readonly(&path, &identity()).unwrap();
    let stop = AtomicBool::new(false);
    let lookup = |query| kb.lookup(query, &["one".into()], &stop, || Ok(())).unwrap();
    for query in ["zjl", "ＺＪＬ", "Z.J.L.", "a12", "jchou", "zjl 作词"] {
        assert!(lookup(query).is_empty(), "{query}");
    }
    for query in ["周杰伦", "周杰伦 作曲", "zjl 作曲", "jchou composer"] {
        assert_eq!(lookup(query)[0].key.id, "song", "{query}");
    }
}
