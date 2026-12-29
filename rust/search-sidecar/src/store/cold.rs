use super::*;
use tantivy::TantivyDocument;

fn rss() -> (usize, usize) {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let kb = |key: &str| {
        status
            .lines()
            .find(|s| s.starts_with(key))
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<usize>()
            .unwrap()
    };
    (kb("RssFile:"), kb("VmRSS:"))
}

#[test]
fn cold_multisegment_residency() {
    // Isolate process counters from other concurrent unit tests.
    if std::env::var_os("ND_COLD_RSS_CHILD").is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "store::cold::cold_multisegment_residency",
                "--nocapture",
            ])
            .env("ND_COLD_RSS_CHILD", "1")
            .output()
            .unwrap();
        let log = String::from_utf8_lossy(&output.stderr);
        eprintln!("{log}");
        assert!(output.status.success() && log.contains("RssFile"));
        return;
    }
    let path = std::env::temp_dir().join(nonce().unwrap());
    fs::create_dir(&path).unwrap();
    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(path.clone());
    let schema = index::schema();
    let field = |name| schema.get_field(name).unwrap();
    let idx = Index::create_in_dir(&path, schema.clone()).unwrap();
    let mut writer = idx
        .writer_with_num_threads::<TantivyDocument>(1, 32_000_000)
        .unwrap();
    writer.set_merge_policy(Box::new(tantivy::merge_policy::NoMergePolicy));
    let bytes=serde_json::to_vec(&serde_json::json!({"doc":{"key":{"kind":"song","id":"live"},"library":"1","instance":"i","name":"yesterday","aliases":[],"genres":[],"version":"unknown","edges":[]}})).unwrap();
    for segment in 0..3 {
        for i in 0..2048 {
            let mut row = TantivyDocument::new();
            row.add_bytes(field("record"), &bytes);
            row.add_text(field("kind"), "song");
            // Large independent STRING terms make accidental prefaults measurable.
            let key = hash(format!("{segment}/{i}").as_bytes());
            row.add_text(field("id"), key.repeat(16));
            writer.add_document(row).unwrap();
        }
        writer.commit().unwrap();
    }
    writer.wait_merging_threads().unwrap();
    drop(idx);
    index::sync_index(&path).unwrap();
    let disk = Disk::capture(&path, nonce().unwrap()).unwrap();
    let files = index::VerifiedFiles::pin(&path, disk.inode, &disk.files).unwrap();
    files.cool();
    let start = Instant::now();
    let validation = files.open(&path).unwrap();
    let meta = validation.load_metas().unwrap();
    assert_eq!(meta.segments.len(), 3);
    files.check_crc(&validation, &meta).unwrap();
    let mut count = 0;
    index::visit_documents(&validation, |_| {
        count += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(count, 6144);
    drop(validation);
    files.cool();
    let online = files.open(&path).unwrap();
    let engine = Engine::open_recovered(&online, "g".into(), 1, 0).unwrap();
    let elapsed = start.elapsed();
    let cold = rss();
    // Reproduce the old shared-mapping checksum pass on this same online index.
    assert!(online.validate_checksum().unwrap().is_empty());
    let warm = rss();
    eprintln!(
        "3 segments, 6144 docs, {elapsed:?}, (RssFile, VmRSS) KiB cold={cold:?} warmed={warm:?}"
    );
    assert!(cold.1 <= 260 * 1024);
    assert!(warm.0 > cold.0 + 1024 && warm.1 > cold.1 + 1024);
    drop(engine);
}
