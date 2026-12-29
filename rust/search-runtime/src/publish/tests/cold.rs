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

#[cfg(target_os = "linux")]
#[test]
fn pending_delta_admits_only_the_pinned_reader() {
    use std::os::unix::fs::MetadataExt;
    for (seed, point) in [(711203, Boundary::Durable), (711204, Boundary::Updated)] {
        let dir = Temp::new(seed);
        let mut w = dir.open(true);
        let mut src = Source::new(&w, seed);
        src.full(&mut w, "pending");
        let owner = w.binding().unwrap().owner_fingerprint;
        disk(point, || src.delete(&mut w));
        drop(w);
        let root = dir.0.join("index");
        File::open(&root).unwrap().lock().unwrap();
        let idx = root
            .join("generations/pending/tantivy")
            .read_dir()
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|x| x == "idx"))
            .unwrap();
        let original = idx.metadata().unwrap();
        let saved = dir.0.join("saved.idx");
        if point == Boundary::Updated {
            fs::rename(&idx, &saved).unwrap();
            fs::copy(&saved, &idx).unwrap();
            assert!(
                Catalog::open_for_recovery(&root, &owner, &hash(b"schema"), None, Some(None),)
                    .is_err()
            );
            fs::rename(&saved, &idx).unwrap();
            File::open(&root).unwrap().lock().unwrap();
        }
        let (catalog, proof) =
            Catalog::open_for_recovery(&root, &owner, &hash(b"schema"), None, Some(None)).unwrap();
        let proof = proof.unwrap();
        let acquire = || {
            catalog.acquire(wire::Acquire {
                v: 1,
                rid: "0".repeat(32),
                budget_ms: 100,
                gen: "pending".into(),
            })
        };
        assert_eq!(acquire().unwrap_err(), wire::Error::Unready);
        fs::rename(&idx, &saved).unwrap();
        fs::copy(&saved, &idx).unwrap();
        assert!(catalog.admit_reader(&proof).is_err());
        assert_eq!(acquire().unwrap_err(), wire::Error::Unready);
        fs::rename(&saved, &idx).unwrap();
        drop(proof);
        let proof = catalog.readback().unwrap().unwrap();
        catalog.admit_reader(&proof).unwrap();
        drop(proof);
        assert_eq!(acquire().unwrap().seq, 1);
        // A path-only mmap does not retain an open fd. The admitted reader
        // must keep the checked inode pinned even after Readback is gone.
        assert!(fs::read_dir("/proc/self/fd").unwrap().flatten().any(|e| {
            fs::metadata(e.path())
                .is_ok_and(|m| (m.dev(), m.ino()) == (original.dev(), original.ino()))
        }));
        drop(catalog);
        verify(&dir.open(false), "pending", 2, 1, 1, 1);
    }
}

#[test]
fn pending_receipt_rehashes_companion_after_shadow_callback() {
    use std::os::unix::fs::FileExt;
    let dir = Temp::new(711205);
    let w = dir.open(true);
    let src = Source::new(&w, 13);
    bundle_trial(&dir, w, src, Cut::Receipt);
    // bundle_trial recovered the first receipt and removed "gone". Lose
    // another receipt on this KB generation so recovery must reconcile it.
    let mut w = dir.open(false);
    let mut src = Source::new(&w, 13);
    src.1.truncate(1);
    runtime(Cut::Receipt, || src.delete(&mut w));
    drop(w);
    for name in ["control", "index"] {
        File::open(dir.0.join(name)).unwrap().lock().unwrap();
    }
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.0.join("index/active.json")).unwrap()).unwrap();
    let name = manifest[1]["gens"]["kb"]["parts"][0]["companion"]["name"]
        .as_str()
        .unwrap();
    let side = dir.0.join("index/generations/kb").join(name);
    let file = File::options().write(true).open(&side).unwrap();
    let modified = file.metadata().unwrap().modified().unwrap();
    let first = fs::read(&side).unwrap()[0];
    let write_byte = |byte| {
        file.write_all_at(&[byte], 0).unwrap();
        file.set_modified(modified).unwrap();
        assert_eq!(file.metadata().unwrap().modified().unwrap(), modified);
    };
    let mut changed = false;
    let result = crate::recovery::RecoveryCoordinator::restore(
        &dir.0,
        journal::Source {
            key: "api",
            url: "local",
            user: "test",
            index: "disk",
        },
        &hash(b"schema"),
        false,
        |_| true,
        |phase, active| {
            if phase == "shadow" {
                assert!(active);
                write_byte(first ^ 1);
                changed = true;
            }
        },
    );
    assert!(changed && result.is_err());
    write_byte(first);
    let w = dir.open(false);
    assert!(w.control.pending().unwrap().is_none());
    assert_eq!(
        w.acquire(true, &Budget::default())
            .unwrap()
            .session()
            .stamp()
            .visible_seq
            .0,
        2
    );
}

#[test]
fn cold_rejects_footer_patch_byte() {
    use std::os::unix::fs::FileExt;
    let dir = Temp::new(711206);
    let mut w = dir.open(true);
    Source::new(&w, 1).full(&mut w, "footer");
    drop(w);
    let index = dir.0.join("index/generations/footer/tantivy");
    for ext in ["term", "idx", "store"] {
        let path = index
            .read_dir()
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|x| x == ext))
            .unwrap();
        let bytes = fs::read(&path).unwrap();
        let end = bytes.len() - 8;
        let len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
        let patch = br#""patch":0"#;
        let pos = bytes[end - len..end]
            .windows(patch.len())
            .position(|s| s == patch)
            .unwrap();
        let offset = (end - len + pos + patch.len() - 1) as u64;
        let file = File::options().write(true).open(&path).unwrap();
        file.write_all_at(b"1", offset).unwrap();
        rejected(&dir);
        file.write_all_at(b"0", offset).unwrap();
    }
    verify(&dir.open(false), "footer", 1, 0, 0, 0);
}

#[test]
fn pending_receipt_rejects_companion_write_after_part_recheck() {
    use std::{cell::Cell, os::unix::fs::FileExt, rc::Rc};

    let dir = Temp::new(711207);
    let w = dir.open(true);
    let src = Source::new(&w, 13);
    bundle_trial(&dir, w, src, Cut::Receipt);
    let mut w = dir.open(false);
    let mut src = Source::new(&w, 13);
    src.1.truncate(1);
    runtime(Cut::Receipt, || src.delete(&mut w));
    drop(w);

    let source = || journal::Source {
        key: "api",
        url: "local",
        user: "test",
        index: "disk",
    };
    for name in ["control", "index"] {
        File::open(dir.0.join(name)).unwrap().lock().unwrap();
    }
    let control_dir = dir.0.join("control");
    let control = CoordinatorControl::open(&control_dir, source(), false).unwrap();
    let pending = control.pending().unwrap().unwrap();
    drop(control);
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.0.join("index/active.json")).unwrap()).unwrap();
    let companion = manifest[1]["gens"]["kb"]["parts"][0]["companion"]["name"]
        .as_str()
        .unwrap();
    let file = File::options()
        .read(true)
        .write(true)
        .open(dir.0.join("index/generations/kb").join(companion))
        .unwrap();
    let modified = file.metadata().unwrap().modified().unwrap();
    let mut original = [0];
    file.read_exact_at(&mut original, 0).unwrap();
    let opened = file.try_clone().unwrap();
    let changed = Rc::new(Cell::new(false));
    let observed = changed.clone();
    search_sidecar::store::observe_after_part_recheck(move || {
        opened.write_all_at(&[original[0] ^ 1], 0).unwrap();
        opened.set_modified(modified).unwrap();
        assert_eq!(opened.metadata().unwrap().modified().unwrap(), modified);
        observed.set(true);
    });

    let result = PublishAuthority::open(&dir.0, source(), &hash(b"schema"), false, |_| true);
    assert!(changed.get(), "recovery did not reach the injection point");
    assert!(result.is_err(), "recovery admitted the changed companion");
    File::open(&control_dir).unwrap().lock().unwrap();
    let control = CoordinatorControl::open(&control_dir, source(), false).unwrap();
    assert_eq!(
        control
            .inspect(|log| log.receipt(&pending))
            .unwrap()
            .unwrap(),
        None,
        "recovery confirmed the receipt for the changed companion"
    );
    assert_eq!(control.pending().unwrap(), Some(pending.clone()));
    drop(control);

    file.write_all_at(&original, 0).unwrap();
    file.set_modified(modified).unwrap();
    let w = dir.open(false);
    assert!(w.control.pending().unwrap().is_none());
    assert_eq!(
        w.control
            .inspect(|log| log.receipt(&pending))
            .unwrap()
            .unwrap(),
        Some(pending.receipt())
    );
}
