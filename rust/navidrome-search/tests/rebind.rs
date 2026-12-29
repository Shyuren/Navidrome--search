use std::process::Command;

fn run(scenario: &str) {
    assert!(Command::new("python3")
        .args([
            "-B",
            "tests/disk/rebind.py",
            env!("CARGO_BIN_EXE_sonara"),
            scenario
        ])
        .status()
        .unwrap()
        .success());
}

#[test]
fn pinned_current_and_recovered_binding_must_agree() {
    run("pin")
}

#[test]
fn first_shard_never_inherits_unverified_rows() {
    run("base")
}

#[test]
fn missing_norm_is_rejected_once_without_revoking_search() {
    run("aliases")
}

#[test]
fn four_shards_retire_old_snapshots_and_recover_search() {
    run("batches")
}

#[test]
#[ignore = "requires offline Python matching dependencies"]
fn python_worker_four_shards() {
    run("worker")
}
