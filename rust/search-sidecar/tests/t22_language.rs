// Exercise the exact private module without making a public normalization API.
mod analysis {
    pub const DATA: &str = include_str!("../src/analysis/tables.json");
}
#[path = "../src/work_kb/language.rs"]
mod language;

#[test]
fn normalization_preserves_complete_english_words() {
    let keys = language::keys("  Ｋｉｍｉ—NO　Na wa！  ");
    assert_eq!(keys[0], "kimi no na wa");
    assert!(!keys.iter().any(|key| key == "kiminonawa"));
    assert_eq!(language::keys("Straße Σς")[0], "strasse σσ");
}

#[test]
fn script_and_phonetic_keys_are_complete_and_conservative() {
    for (raw, expected) in [
        ("進擊的巨人", "进击的巨人"),
        ("千与千寻", "千與千尋"),
        ("原神", "yuanshen"),
        ("作品", "zuopin"),
        ("周杰倫", "zhoujielun"),
        ("シンゲキ", "shingeki"),
        ("ｷﾐﾉﾅﾊ", "kiminonaha"),
        ("きゃっち", "kyatchi"),
        ("スーパー", "suupaa"),
        ("ふぁん", "fan"),
        ("shin’yaku", "shinyaku"),
    ] {
        assert!(
            language::keys(raw).contains(&expected.into()),
            "{raw}: {expected}"
        );
    }
    for raw in ["進撃の巨人", "久石譲", "シンゲキの巨人"] {
        assert!(language::keys(raw).iter().all(|k| !k.is_ascii()), "{raw}");
    }
    for raw in ["Kimi no Na wa", "Shingeki no Kyojin", "Attack on Titan"] {
        let keys = language::keys(raw);
        assert_eq!(keys, vec![raw.to_lowercase()]);
    }
    assert_eq!(language::keys(" "), Vec::<String>::new());
    assert!(language::keys("C# & season 2").contains(&"c# & season 2".into()));
    assert!(language::keys(&"原神".repeat(40)).contains(&"yuanshen".repeat(40)));
}

use search_sidecar::{wire::*, work_kb::*};
use std::{path::PathBuf, sync::atomic::AtomicBool};

struct Fixture {
    path: PathBuf,
    kb: WorkKbHandle,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        // Never mask the original build/lookup assertion during unwinding.
        let _ = std::fs::remove_dir_all(&self.path);
    }
}
fn alias(raw: &str, entity: &str, person: bool, locale: &str) -> Alias {
    Alias {
        form: "norm".into(),
        norm: raw.into(),
        kind: if person { "person" } else { "work" }.into(),
        entity_id: entity.into(),
        priority: 0,
        locale: locale.into(),
        raw: raw.into(),
        ambiguous: 0,
    }
}
fn row(id: &str, entity: &str, role: Option<CreditRole>) -> BindingRow {
    BindingRow {
        key: Key {
            kind: Kind::Song,
            id: id.into(),
        },
        library: "visible".into(),
        instance: "instance".into(),
        edges: vec![BindingEdge {
            entity_id: entity.into(),
            role,
            relation: if role.is_none() {
                Some(WorkRelation::Op)
            } else {
                None
            },
            confidence: 950,
        }],
    }
}
fn fixture(label: &str) -> Fixture {
    let path = std::env::temp_dir().join(format!("t22-language-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    // Own cleanup before build/open too, including assertion or validation panic.
    let mut fixture = Fixture {
        path,
        kb: WorkKbHandle::disabled(),
    };
    let identity = Identity {
        generation: "language-generation".into(),
        revision: 0,
        sequence: 0,
        instance: "instance".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    };
    let mut aliases = vec![];
    let mut rows = vec![];
    for (name, entity, id, person) in [
        ("你的名字", "work:kimi", "kimi-op", false),
        ("进击的巨人", "work:titan", "titan-op", false),
        ("原神", "work:genshin", "genshin-op", false),
        ("千与千寻", "work:spirited", "spirited-op", false),
        ("鬼灭之刃", "work:demon", "demon-op", false),
        ("泽野弘之", "person:sawano", "sawano-composer", true),
        ("久石让", "person:hisaishi", "hisaishi-composer", true),
        ("方文山", "person:fang", "fang-composer", true),
        ("周杰伦", "person:jay", "jay-composer", true),
    ] {
        aliases.push(alias(name, entity, person, "zh"));
        rows.push(row(id, entity, person.then_some(CreditRole::Composer)));
    }
    for (raw, entity, person, locale) in [
        ("Kimi no Na wa", "work:kimi", false, "en"),
        ("Shingeki no Kyojin", "work:titan", false, "en"),
        ("しんげき", "work:titan", false, "ja"),
        ("Attack on Titan", "work:titan", false, "en"),
        ("Genshin Impact", "work:genshin", false, "en"),
        ("Spirited Away", "work:spirited", false, "en"),
        ("Demon Slayer", "work:demon", false, "en"),
        ("Hiroyuki Sawano", "person:sawano", true, "en"),
        ("Joe Hisaishi", "person:hisaishi", true, "en"),
        ("Vincent Fang", "person:fang", true, "en"),
        ("Jay Chou", "person:jay", true, "en"),
    ] {
        aliases.push(alias(raw, entity, person, locale));
    }
    rows.push(row(
        "fang-lyricist",
        "person:fang",
        Some(CreditRole::Lyricist),
    ));
    rows.push(row(
        "jay-lyricist",
        "person:jay",
        Some(CreditRole::Lyricist),
    ));
    rows.push(row(
        "jay-arranger",
        "person:jay",
        Some(CreditRole::Arranger),
    ));
    rows.push(row(
        "jay-conductor",
        "person:jay",
        Some(CreditRole::Conductor),
    ));
    // The public performer name alone supplies no allowed structured credit edge.
    rows.push(BindingRow {
        edges: vec![],
        ..row("jay-performer-only", "person:jay", None)
    });
    build(&fixture.path, &identity, &rows, &aliases).unwrap();
    fixture.kb = WorkKbHandle::open_readonly(&fixture.path, &identity).unwrap();
    fixture
}
fn ids(f: &Fixture, query: &str) -> Vec<String> {
    f.kb.lookup(query, &["visible".into()], &AtomicBool::new(false), || {
        Ok(())
    })
    .unwrap()
    .into_iter()
    .map(|c| c.key.id)
    .collect()
}

#[test]
fn nine_groups_real_lookup() {
    let f = fixture("nine");
    for (query, expected) in [
        ("你的名字", "kimi-op"),
        ("进击的巨人", "titan-op"),
        ("原神", "genshin-op"),
        ("千与千寻", "spirited-op"),
        ("鬼灭之刃", "demon-op"),
        ("泽野弘之", "sawano-composer"),
        ("久石让", "hisaishi-composer"),
        ("方文山 作词", "fang-lyricist"),
        ("周杰伦 作曲", "jay-composer"),
    ] {
        assert_eq!(ids(&f, query), vec![expected], "{query}");
    }
}

#[test]
fn locale_apostrophes_and_whole_alias_precede_role_parsing() {
    let mut fixture = fixture("whole");
    let identity = fixture.kb.identity().unwrap().clone();
    let path = fixture.path.join("extra");
    let aliases = [
        alias("東京", "city", false, "JA-JP"),
        alias("しんいち", "writer", true, "ja"),
        alias("Shin'ichi Composer", "title", false, "en"),
        alias("Tokyo Theme", "other", false, "en"),
        alias("Tokyo Theme", "title", false, "en"),
        alias("Tokyo", "city", false, "en"),
    ];
    let mut city = row("city-song", "city", None);
    city.edges[0].relation = Some(WorkRelation::Theme);
    let rows = [
        city,
        row("music", "writer", Some(CreditRole::Composer)),
        row("opening", "title", None),
    ];
    build(&path, &identity, &rows, &aliases).unwrap();
    fixture.kb = WorkKbHandle::open_readonly(&path, &identity).unwrap();
    assert_eq!(ids(&fixture, "東京"), ["city-song"]);
    assert!(ids(&fixture, "dongjing").is_empty());
    assert_eq!(normalize("SHIN’ICHI"), "shinichi");
    assert_eq!(ids(&fixture, "SHIN’ICHI"), ["music"]);
    assert_eq!(ids(&fixture, "shin'ichi 作曲"), ["music"]);
    assert_eq!(ids(&fixture, "shin’ichi composer"), ["opening"]);
    assert!(ids(&fixture, "Tokyo Theme").is_empty());
}

#[test]
fn real_lookup_cross_language_forms_and_complete_words() {
    let f = fixture("forms");
    for (query, expected) in [
        ("  ＫＩＭＩ—no　Na wa！", "kimi-op"),
        ("進擊的巨人", "titan-op"),
        ("千與千尋", "spirited-op"),
        ("鬼滅之刃", "demon-op"),
        ("澤野弘之", "sawano-composer"),
        ("久石讓", "hisaishi-composer"),
        ("yuanshen", "genshin-op"),
        ("qianyuqianxun", "spirited-op"),
        ("shingeki", "titan-op"),
        ("シンゲキ", "titan-op"),
        ("ｼﾝｹﾞｷ", "titan-op"),
        ("SHINGEKI NO KYOJIN", "titan-op"),
        ("Attack on Titan", "titan-op"),
        ("Genshin Impact", "genshin-op"),
        ("Spirited Away", "spirited-op"),
        ("Demon Slayer", "demon-op"),
        ("Hiroyuki Sawano", "sawano-composer"),
        ("Joe Hisaishi", "hisaishi-composer"),
        ("Vincent Fang 作詞", "fang-lyricist"),
        ("作曲 Jay Chou", "jay-composer"),
    ] {
        assert_eq!(ids(&f, query), vec![expected], "{query}");
    }
}

#[test]
fn explicit_roles_never_infer_performer_or_other_credits() {
    let f = fixture("roles");
    for (query, expected) in [
        ("方文山 作词", "fang-lyricist"),
        ("作詞 方文山", "fang-lyricist"),
        ("周杰伦 作曲", "jay-composer"),
        ("作曲 周杰倫", "jay-composer"),
        ("周杰伦 作词", "jay-lyricist"),
        ("周杰伦 編曲", "jay-arranger"),
        ("周杰伦 指揮", "jay-conductor"),
    ] {
        assert_eq!(ids(&f, query), vec![expected], "{query}");
    }
    for query in ["周杰伦 演唱", "演唱 周杰伦", "方文山 编曲", "方文山 指挥"] {
        assert!(ids(&f, query).is_empty(), "{query}");
    }
    let bare = ids(&f, "周杰伦");
    assert_eq!(bare.first().map(String::as_str), Some("jay-composer"));
    assert!(!bare.contains(&"jay-performer-only".into()));
}

#[test]
fn real_lookup_rejects_short_initial_substring_and_fuzzy_triggers() {
    let f = fixture("negative");
    for query in [
        "你的名",
        "巨人",
        "原",
        "鬼灭",
        "泽野",
        "久石",
        "方文",
        "周杰",
        "snk",
        "ys",
        "zjl",
        "fws",
        "jay",
        "genshn",
        "yuanshn",
        "周结伦",
        "Kiminonawa",
        "ShingekinoKyojin",
        "AttackonTitan",
        "Attack on",
        "Titan",
        "Impact",
        "Joe",
        "Hisaishi",
        "Vincent",
        "jaychou",
        "not Jay Chou",
        "Jay Chou extra",
        "x原神",
        "原神x",
        "進撃の巨人",
        "jinjinojuren",
    ] {
        assert!(ids(&f, query).is_empty(), "{query}");
    }
}

#[test]
fn t21_actual_export_is_consumed_without_adapting_its_fields() {
    let export: serde_json::Value =
        serde_json::from_str(include_str!("../../../tests/m5/t21/v1.json")).unwrap();
    let aliases: Vec<Alias> = serde_json::from_value(export["aliases"].clone()).unwrap();
    for a in aliases {
        assert!(
            language::keys(&a.raw).contains(&a.norm),
            "{} {}",
            a.form,
            a.norm
        );
    }
}
