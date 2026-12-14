use search_sidecar::{wire::*, work_kb::*};
use std::{path::Path, sync::atomic::AtomicBool};
fn identity() -> Identity {
    Identity {
        generation: "budget".into(),
        revision: 1,
        sequence: 0,
        instance: "instance:long-id-library".into(),
        kb_version: "a".repeat(64),
        dictionary_version: "b".repeat(64),
    }
}
fn mapped(path: &str) -> (u64, u64) {
    let smaps = std::fs::read_to_string("/proc/self/smaps").unwrap();
    let (mut rss, mut pss, mut active) = (0, 0, false);
    for line in smaps.lines() {
        if line.as_bytes().first().is_some_and(u8::is_ascii_hexdigit)
            && line.contains('-')
            && !line.contains(':')
        {
            active = line.contains(path);
        }
        // Mapping headers contain a device colon, so detect them by their address token.
        if line
            .split_whitespace()
            .next()
            .is_some_and(|v| v.contains('-'))
        {
            active = line.contains(path);
        }
        if active && (line.starts_with("Rss:") || line.starts_with("Pss:")) {
            let n = line
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse::<u64>()
                .unwrap()
                * 1024;
            if line.starts_with("Rss:") {
                rss += n;
            } else {
                pss += n;
            }
        }
    }
    (rss, pss)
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
fn warm(kb: &WorkKbHandle) {
    for i in 0..2000 {
        assert!(!kb
            .lookup(
                &format!("work {i}"),
                &["library:00000000-0000-4000-8000-000000000001".into()],
                &AtomicBool::new(false),
                || Ok(())
            )
            .unwrap()
            .is_empty());
    }
}
#[test]
fn cold_child_touch_and_switch() {
    let Ok(path) = std::env::var("T22_STORAGE_BUDGET_PATH") else {
        return;
    };
    let p = Path::new(&path);
    let kb = WorkKbHandle::open_readonly(p, &identity()).unwrap();
    warm(&kb);
    let (rss, pss) = mapped(&path);
    assert!(rss > 0 && pss > 0, "zero mapped RSS/PSS is not evidence");
    let (other, opening) = std::thread::scope(|scope| {
        let worker =
            scope.spawn(|| WorkKbHandle::open_readonly(&p.join("next"), &identity()).unwrap());
        let mut peak = (0, 0);
        while !worker.is_finished() {
            let sample = mapped(&path);
            peak = (sample.0.max(peak.0), sample.1.max(peak.1));
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        (worker.join().unwrap(), peak)
    });
    warm(&other);
    let (switch_rss, switch_pss) = mapped(&path);
    assert!(switch_rss > rss && switch_pss > pss);
    let peak_rss = switch_rss.max(opening.0);
    let peak_pss = switch_pss.max(opening.1);
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let total_rss = status
        .lines()
        .find(|l| l.starts_with("VmHWM:"))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u64>()
        .unwrap()
        * 1024;
    // Keep the entire child process (code, allocator and language tables) as fixed
    // overhead, then scale its touched file working set to a million songs.
    let conservative_peak = total_rss + peak_rss * 49;
    eprintln!("T22 child_hwm={total_rss} conservative_million_peak={conservative_peak}");
    eprintln!("T22 cold sample=20000 edges=80000 rss={rss} pss={pss} switch_rss={switch_rss} switch_pss={switch_pss} peak_rss={peak_rss} peak_pss={peak_pss} million_rss={} million_switch_rss={} million_peak_rss={}", rss*50, switch_rss*50, peak_rss*50);
    assert!(rss * 50 < 200 * 1024 * 1024);
    assert!(switch_rss * 50 < 200 * 1024 * 1024);
    assert!(peak_rss * 50 < 200 * 1024 * 1024);
    assert!(conservative_peak < 200 * 1024 * 1024);
    drop((kb, other));
}
#[test]
fn long_ids_four_edges_fragmented_disk_and_cold_mapping_budget() {
    let p = std::env::temp_dir().join(format!("t22-storage-budget-{}", std::process::id()));
    let next = p.with_extension("next");
    let _ = std::fs::remove_dir_all(&p);
    let _ = std::fs::remove_dir_all(&next);
    let mut aliases = vec![];
    for i in 0..2000 {
        aliases.push(Alias {
            form: "norm".into(),
            norm: format!("work {i}"),
            kind: "work".into(),
            entity_id: format!("public:work:00000000-0000-4000-8000-{i:012}"),
            priority: 0,
            locale: "en".into(),
            raw: format!("work {i}"),
            ambiguous: 0,
        });
    }
    let rows: Vec<_> = (0..20000)
        .map(|i| BindingRow {
            key: Key {
                kind: Kind::Song,
                id: format!("navidrome:recording:00000000-0000-4000-8000-{i:012}"),
            },
            library: "library:00000000-0000-4000-8000-000000000001".into(),
            instance: identity().instance,
            edges: (0..4)
                .map(|j| BindingEdge {
                    entity_id: aliases[(i + j) % 2000].entity_id.clone(),
                    role: None,
                    relation: Some(WorkRelation::Op),
                    confidence: 950,
                })
                .collect(),
        })
        .collect();
    build(&p, &identity(), &rows, &aliases).unwrap();
    let mut id = identity();
    id.revision += 1;
    id.sequence += 1;
    append_delta(&p, &identity(), &id, &rows[..100], &[], &aliases).unwrap();
    compact(&p, &next, &id, &aliases).unwrap();
    // Child expects the compact identity; retain the original generation tuple for cold copies.
    let cold = p.with_extension("cold");
    let _ = std::fs::remove_dir_all(&cold);
    build(&cold, &identity(), &rows, &aliases).unwrap();
    let cold_next = cold.join("next");
    let _ = std::fs::remove_dir_all(&cold_next);
    build(&cold_next, &identity(), &rows, &aliases).unwrap();
    let bytes = disk(&p);
    eprintln!("T22 fragmented disk={bytes} million_disk={}", bytes * 50);
    assert!(bytes * 50 < 200 * 1024 * 1024);
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "cold_child_touch_and_switch", "--nocapture"])
        .env("T22_STORAGE_BUDGET_PATH", &cold)
        .output()
        .unwrap();
    eprintln!("{}", String::from_utf8_lossy(&output.stderr));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    for path in [p, next, cold] {
        std::fs::remove_dir_all(path).unwrap();
    }
}
