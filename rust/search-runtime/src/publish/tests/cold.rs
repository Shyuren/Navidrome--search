use super::*;

fn rejected(dir: &Temp) {
    for name in ["control", "index"] {
        File::open(dir.0.join(name)).unwrap().lock().unwrap();
    }
    assert!(PublishAuthority::open(
        &dir.0,
        journal::Source {
            key: "api",
            url: "local",
            user: "test",
            index: "disk"
        },
        &hash(b"schema"),
        false,
        |_| true
    )
    .is_err());
}

fn flip(path: &Path) -> Vec<u8> {
    let original = fs::read(path).unwrap();
    let mut changed = original.clone();
    changed[0] ^= 1;
    fs::write(path, changed).unwrap();
    original
}

#[test]
fn cold_rejects_changed_segments_shadow_and_replacements() {
    let dir = Temp::new(711201);
    let mut w = dir.open(true);
    let mut src = Source::new(&w, 1);
    src.full(&mut w, "cold");
    let shadow = dir.0.join(w.active().unwrap().unwrap().shadow_digest);
    drop(w);
    let generation = dir.0.join("index/generations/cold");
    let index = generation.join("tantivy");
    for ext in ["term", "idx", "store", "pos", "fast", "fieldnorm"] {
        let path = index
            .read_dir()
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|x| x == ext))
            .unwrap();
        let original = flip(&path);
        rejected(&dir);
        fs::write(&path, &original).unwrap();
        let saved = dir.0.join("saved");
        fs::rename(&path, &saved).unwrap();
        fs::write(&path, original).unwrap();
        rejected(&dir);
        fs::rename(&saved, &path).unwrap();
    }
    let original = flip(&shadow);
    rejected(&dir);
    fs::write(&shadow, original).unwrap();
    let saved = dir.0.join("old-generation");
    fs::rename(&generation, &saved).unwrap();
    fs::create_dir(&generation).unwrap();
    for file in saved.read_dir().unwrap().flatten() {
        fs::rename(file.path(), generation.join(file.file_name())).unwrap();
    }
    rejected(&dir);
    for file in generation.read_dir().unwrap().flatten() {
        fs::rename(file.path(), saved.join(file.file_name())).unwrap();
    }
    fs::rename(saved, generation).unwrap();
    let mut w = dir.open(false);
    verify(&w, "cold", 1, 0, 0, 0);
    let cp = w.checkpoint().unwrap();
    let mut cursor = w.poll_cursor(&cp, &policy(), &Default::default()).unwrap();
    let mut src = IncrementOnly(src, 0, None);
    src.0 .1[0].doc.name = "yesterday remastered".into();
    src.0 .1[0].updated_at += 1;
    assert!(w
        .poll_incremental(&mut cursor, &mut src, &policy(), 2)
        .unwrap()
        .is_some());
    drop(w);
    let w = dir.open(false);
    verify(&w, "cold", 2, 1, 1, 0);
    assert!(w
        .catalog
        .documents()
        .unwrap()
        .iter()
        .any(|d| d.name == "yesterday remastered"));
}

#[test]
fn cold_rejects_companion_byte_with_original_timestamp() {
    let dir = Temp::new(711202);
    let w = dir.open(true);
    let src = Source::new(&w, 13);
    bundle_trial(&dir, w, src, Cut::Receipt);
    let side = dir
        .0
        .join("index/generations/kb")
        .read_dir()
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_file() && p.file_name().unwrap() != "0.json")
        .unwrap();
    let modified = side.metadata().unwrap().modified().unwrap();
    let original = flip(&side);
    let restore_time = || {
        File::options()
            .write(true)
            .open(&side)
            .unwrap()
            .set_modified(modified)
            .unwrap()
    };
    restore_time();
    rejected(&dir);
    fs::write(&side, original).unwrap();
    restore_time();
    assert!(dir.open(false).acquire(true, &Budget::default()).is_ok());
}
