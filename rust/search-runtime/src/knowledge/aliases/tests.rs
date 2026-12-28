use super::*;
#[test]
fn python_ordered_vectors() {
    let planner = QueryExpander::new(AliasConfig::default());
    let vectors: Vec<(String, Vec<Kind>, Vec<Candidate>)> =
        serde_json::from_str(include_str!("golden.json")).unwrap();
    assert!(vectors.len() >= 5000);
    for (q, kinds, expected) in vectors {
        let actual = planner.plan(&q, &kinds);
        assert_eq!(actual, expected, "{q}");
        assert!(actual.len() <= 4);
    }
}

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = env::temp_dir().join(format!(
            "aliases ?#%-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
    fn replace(&self, name: &str, data: &str) {
        let p = self.0.join("next");
        fs::write(&p, data).unwrap();
        fs::rename(p, self.0.join(name)).unwrap()
    }
    fn kb(&self, version: &str, sql: &str) -> String {
        let [schema, rules, norm]: [String; 3] =
            serde_json::from_str(include_str!("versions.json")).unwrap();
        let path = self.0.join("fixture.db");
        sqlite::Connection::fixture(&path,&format!("CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT);
            INSERT INTO meta VALUES('kb_version','{version}'),('schema','{schema}'),('rules_version','{rules}'),('norm_version','{norm}');
            CREATE TABLE work(wid TEXT PRIMARY KEY,title TEXT);
            CREATE TABLE alias(entity_id TEXT,kind TEXT,form TEXT,raw TEXT);
            {sql}"));
        let hash = format!("{:x}", Sha256::digest(fs::read(&path).unwrap()));
        let dir = self.0.join(&hash);
        fs::create_dir(&dir).unwrap();
        fs::rename(path, dir.join("work_kb.db")).unwrap();
        let pointer = serde_json::json!({"sha256":hash,"kb_version":version}).to_string();
        self.replace("CURRENT", &pointer);
        pointer
    }
    fn planner(&self) -> QueryExpander {
        QueryExpander::new(AliasConfig {
            work_root: Some(self.0.clone()),
            ..Default::default()
        })
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap()
    }
}
#[test]
fn w01_to_w05_exact_and_derived_owners() {
    let dir = Temp::new();
    dir.kb("A","INSERT INTO work VALUES ('1','Parent'),('2','Parent: Sequel'),('3','Shared: One'),('4','Shared: Two'),('5','Double'),('6','Double'),('7','Double: Sequel'),('8','Duplicate'),('9','Duplicate'),('10','高达SEED');
        INSERT INTO alias VALUES ('1','work','norm','Alias One'),('1','work','norm','Alias Two'),('1','work','norm','AliasOne'),('2','work','py','Alias One'),('2','artist','norm','Alias Two');");
    let p = dir.planner();
    let s = p.snapshot();
    for q in ["Alias One", "Alias Two", "parent"] {
        assert_eq!(s.index.lookup(q), Some("Parent"))
    }
    for q in ["Shared", "Double", "Duplicate"] {
        assert_eq!(s.index.lookup(q), None)
    }
    assert!(!p
        .plan("高达seed", &[Song])
        .iter()
        .any(|(n, _)| n == "INVOKE"));
    assert!(WorkIndex::load(&dir.0, Some("B")).is_none());
    for entry in fs::read_dir(&dir.0)
        .unwrap()
        .flatten()
        .filter(|v| v.path().is_dir())
    {
        assert_eq!(fs::read_dir(entry.path()).unwrap().count(), 1)
    }
}
#[test]
fn w06_to_w08_series_and_boundaries() {
    for n in [
        "高达",
        "高達",
        "ガンダム",
        "轨迹",
        "軌跡",
        "gundam",
        "final",
        "FF7",
        "P5",
    ] {
        assert!(!distinctive(n))
    }
    let v = short_names("FINAL FANTASY VII Original Soundtrack");
    assert!(v.contains(&"最终幻想7".to_owned()));
    assert!(v.contains(&"FINAL FANTASY 7".to_owned()));
    let v = short_names("英雄伝説 閃の軌跡");
    for n in ["閃の軌跡", "闪之轨迹", "英雄传说 闪之轨迹"] {
        assert!(v.contains(&n.to_owned()))
    }
    assert!(short_names("機動戦士ガンダム☆ＳＥＥＤ ～ Reload OST").contains(&"高达SEED".to_owned()));
    assert!(work_queries("高达SEED-FREEDOM").is_empty());
    assert_eq!(
        work_queries("高达seed freedom"),
        [
            "机动战士高达SEED FREEDOM",
            "機動戦士ガンダムSEED FREEDOM",
            "Gundam SEED FREEDOM"
        ]
    );
}
#[test]
fn w09_w10_digest_and_versions() {
    let d = Temp::new();
    let pointer = d.kb("X", "INSERT INTO work VALUES('1','Parent')");
    let p = d.planner();
    assert!(p.snapshot().index.lookup("parent").is_some());
    for bad in [
        pointer.replace('X', "Y"),
        pointer.to_uppercase(),
        "{}".into(),
    ] {
        d.replace("CURRENT", &bad);
        p.refresh();
        assert!(p.snapshot().index.lookup("parent").is_none())
    }
    let hash = serde_json::from_str::<serde_json::Value>(&pointer).unwrap()["sha256"]
        .as_str()
        .unwrap()
        .to_owned();
    let wrong = "0".repeat(64);
    fs::rename(d.0.join(&hash), d.0.join(&wrong)).unwrap();
    d.replace("CURRENT", &pointer.replace(&hash, &wrong));
    p.refresh();
    assert!(p.snapshot().index.lookup("parent").is_none());
    for field in ["schema", "rules_version", "norm_version"] {
        d.kb(
            "X",
            &format!("UPDATE meta SET value='bad' WHERE key='{field}'"),
        );
        assert!(WorkIndex::load(&d.0, None).is_none())
    }
}
#[test]
fn w11_w12_w13_w17_atomic_switch_during_load() {
    let d = Temp::new();
    let a = d.kb("A", "INSERT INTO work VALUES('1','Alpha')");
    let p = d.planner();
    let old = p.snapshot();
    let b = d.kb("B", "INSERT INTO work VALUES('2','Bravo')");
    assert_eq!(a.len(), b.len());
    p.refresh_with(|| {
        assert!(p.snapshot().index.lookup("Alpha").is_none());
        d.replace("CURRENT", &a)
    });
    assert!(p.snapshot().index.lookup("Bravo").is_none());
    p.refresh();
    assert_eq!(p.snapshot().index.lookup("Alpha"), Some("Alpha"));
    d.replace("CURRENT", &b);
    p.refresh();
    assert_eq!(p.snapshot().index.lookup("Bravo"), Some("Bravo"));
    assert!(!p.is_current(&old));
    assert_eq!(old.index.lookup("Alpha"), Some("Alpha"));
    fs::remove_file(d.0.join("CURRENT")).unwrap();
    p.refresh();
    assert!(p.snapshot().index.lookup("Bravo").is_none())
}
#[test]
fn w14_w16_foreign_repair_then_delete() {
    let d = Temp::new();
    let name = "foreign_aliases.json";
    let data = r#"{"artists":{"Eagles":["老鹰乐队"]},"ambiguous_songs":{"初恋":[{"title":"First Love","artist":"Singer","artist_aliases":[]}]}}"#;
    d.replace(name, data);
    let p = QueryExpander::new(AliasConfig {
        directory: Some(d.0.clone()),
        ..Default::default()
    });
    d.replace(name, "{");
    p.refresh();
    assert_eq!(p.plan("老鷹樂隊", &[Artist]), [("Eagles".into(), Artist)]);
    assert_eq!(p.plan("初恋", &[Song]), [("First Love".into(), Song)]);
    assert!(p.plan("laoyingyuedui", &[Artist]).is_empty());
    d.replace(name, &data.replace("Eagles", "Eagle2"));
    p.refresh();
    assert_eq!(p.plan("老鹰乐队", &[Artist]), [("Eagle2".into(), Artist)]);
    fs::remove_file(d.0.join(name)).unwrap();
    p.refresh();
    assert!(p.plan("初恋", &[Song]).is_empty());
    assert!(p.plan("老鹰乐队", &[Artist]).is_empty());
}
#[test]
fn w15_w17_w18_custom_ownership_and_one_way() {
    let d = Temp::new();
    let p = QueryExpander::new(AliasConfig {
        custom: Some(d.0.join("custom")),
        ..Default::default()
    });
    let pinned = p.snapshot();
    assert_eq!(pinned.plan("高达seed", &[Song])[0].0, "INVOKE");
    d.replace("custom", r#"{"song_queries":{"罪恶王冠":["Another"]}}"#);
    p.refresh();
    assert_eq!(p.plan("高达seed", &[Song])[0].0, "机动战士高达SEED");
    assert_eq!(p.plan("罪恶王冠", &[Song]), [("Another".into(), Song)]);
    assert!(p.plan("Another", &[Song]).is_empty());
    assert!(!p.is_current(&pinned));
    for bad in [
        "{",
        r#"{"song_queries":{"罪恶王冠":["1","2","3","4"]}}"#,
        r#"{"query_only":{}}"#,
    ] {
        d.replace("custom", bad);
        p.refresh();
        assert_eq!(p.plan("罪恶王冠", &[Song])[0].0, "Another");
    }
    fs::remove_file(d.0.join("custom")).unwrap();
    p.refresh();
    assert_eq!(p.plan("罪恶王冠", &[Song])[0].0, "Another");
    // Query-only data has no reverse entry, even with multiple matching recordings.
    let catalog = [("s1", "INVOKE"), ("s2", "INVOKE"), ("s3", "Realize")];
    assert_eq!(
        catalog
            .iter()
            .filter(|(_, n)| pinned
                .plan(n, &[Song])
                .iter()
                .any(|(v, _)| key(v) == "高达seed"))
            .count(),
        0
    );
}
#[test]
fn order_kind_and_safety() {
    let q=QueryAliases::load(br#"{"songs":{"Trigger":["Alpha","Beta","Gamma","Delta"]},"artists":{"Trigger":["Alpha"]}}"#,br#"{"song_queries":{}}"#,None).unwrap();
    let p = AliasSnapshot {
        aliases: Arc::new(q),
        ..Default::default()
    };
    assert_eq!(p.plan("trigger", &[Song]).len(), 4);
    assert_eq!(
        p.plan("Alpha", &[Song, Artist])[0],
        ("Trigger".to_owned(), Song)
    );
    assert_eq!(p.plan("Trigger", &[Artist]), [("Alpha".into(), Artist)]);
    for bad in [
        "",
        "  ",
        "a\x00b",
        "a\u{008d}b",
        "?token=value",
        "?%74oken=value",
        "Basic dTpw",
        "Bearer example",
        "enc:ff",
    ] {
        assert!(!safe(bad))
    }
    assert!(!safe(&"中".repeat(1366)));
    assert!(safe(&"a".repeat(4096)));
    assert_eq!(normalize(" Ｓtraße  ẞ "), "strasse ss");
    assert_eq!(strip_query_quotes(" \" A \" "), "A");
    assert_ne!(foreign_key("初恋-宇多田光"), foreign_key("初恋 宇多田光"));
}

#[test]
fn hot_poll_and_pinned_reader() {
    let d = Temp::new();
    let p = Arc::new(QueryExpander::new(AliasConfig {
        custom: Some(d.0.join("custom")),
        ..Default::default()
    }));
    let before = p.snapshot();
    let worker = p.start_polling();
    let start = std::time::Instant::now();
    d.replace(
        "custom",
        r#"{"song_queries":{"LiveTrigger":["Refreshed"]}}"#,
    );
    while p.is_current(&before) && start.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(start.elapsed() < Duration::from_secs(5));
    assert_eq!(
        p.plan("LiveTrigger", &[Song]),
        [("Refreshed".to_owned(), Song)]
    );
    assert!(before.plan("LiveTrigger", &[Song]).is_empty());
    drop(p);
    worker.join().unwrap();
}
#[test]
fn collision_order_and_deferred_translation() {
    let aliases=QueryAliases::load(r#"{"songs":{"初恋":["First Love","初戀","Other"]},"artists":{"初恋":["Other"]},"albums":{"初恋":["Album"]}}"#.as_bytes(),br#"{"song_queries":{}}"#,None).unwrap();
    let foreign = QueryExpander::new(AliasConfig::default())
        .snapshot()
        .foreign
        .clone();
    let p = AliasSnapshot {
        aliases: Arc::new(aliases),
        foreign,
        ..Default::default()
    };
    assert_eq!(
        p.plan("初恋", &[Song, Album, Artist]),
        [
            ("Other".into(), Song),
            ("Album".into(), Album),
            ("Other".into(), Artist),
            ("First Love".into(), Song)
        ]
    );
    assert!(ForeignAliases::load(b"[]").is_none());
    assert!(QueryAliases::load(b"{}", br#"{"song_queries":{}}"#, Some(b"[]")).is_none());
}

#[test]
fn r2_deleted_current_invalidates_new_requests_only() {
    let d = Temp::new();
    d.kb(
        "A",
        "INSERT INTO work VALUES('1','Canonical');
         INSERT INTO alias VALUES('1','work','norm','ExampleAlias');",
    );
    let planner = d.planner();
    let pinned = planner.snapshot();
    let expected = vec![("Canonical".to_owned(), Song)];
    assert_eq!(pinned.plan("ExampleAlias", &[Song]), expected);

    fs::remove_file(d.0.join("CURRENT")).unwrap();
    assert!(planner.plan("ExampleAlias", &[Song]).is_empty());
    assert!(!planner.is_current(&pinned));
    assert_eq!(planner.snapshot().index.lookup("ExampleAlias"), None);
    assert_eq!(pinned.plan("ExampleAlias", &[Song]), expected);
}

#[test]
fn r2_gundam_suffix_matches_python_isalnum() {
    assert_eq!(work_queries("高达AⅢ").len(), 3);
    assert_eq!(work_queries("高达A四").len(), 3);
    assert!(work_queries("高达A½").is_empty());
    for mark in ['\u{05b0}', '\u{093e}', '\u{20dd}'] {
        let query = format!("高达A{mark}");
        assert!(work_queries(&query).is_empty(), "{query:?}");
    }
}

#[test]
fn r2_replaced_current_triggers_refresh_without_polling() {
    let d = Temp::new();
    d.kb("A", "INSERT INTO work VALUES('1','Alpha')");
    let planner = d.planner();
    let pinned = planner.snapshot();
    d.kb("B", "INSERT INTO work VALUES('2','Bravo')");
    let pending = planner.snapshot();
    assert_eq!(pending.index.lookup("Alpha"), None);
    assert_eq!(pending.index.lookup("Bravo"), None);
    let start = std::time::Instant::now();
    while planner.current.load().index.lookup("Bravo").is_none() {
        assert!(start.elapsed() < Duration::from_secs(5));
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(pinned.index.lookup("Alpha"), Some("Alpha"));
    assert_eq!(pending.index.lookup("Bravo"), None);
    assert_eq!(planner.snapshot().index.lookup("Bravo"), Some("Bravo"));
}

#[test]
fn work_index_status_counts_and_failed_reload() {
    let root = Temp::new();
    root.kb("v","INSERT INTO work VALUES('1','Primary'),('2','Another');
        INSERT INTO alias VALUES('1','work','norm','Shared'),('2','work','norm','Shared'),('2','work','norm','Other');");
    let planner = root.planner();
    let snapshot = planner.snapshot();
    assert_eq!(snapshot.work_index_status(), ("loaded", 2, 3));
    assert_eq!(snapshot.index.lookup("Shared"), None);
    assert_eq!(snapshot.index.lookup("Other"), Some("Another"));
    root.replace("CURRENT", "{}");
    planner.refresh();
    assert_eq!(planner.snapshot().work_index_status(), ("failed", 0, 0));
}
