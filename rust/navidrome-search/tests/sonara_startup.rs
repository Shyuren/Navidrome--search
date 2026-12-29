use std::{
    io::{BufRead, BufReader},
    process::{Command, Stdio},
};

#[test]
fn startup_and_invalid_configuration_logs_never_contain_credentials() {
    let mut run = Command::new(env!("CARGO_BIN_EXE_sonara"));
    run.env_clear()
        .env("SONARA_LISTEN_ADDR", "127.0.0.1:0")
        .env("SONARA_SYNC_USER", "fixture-private-user")
        .env("SONARA_SYNC_PASS", "fixture-private-password")
        .env("SONARA_URL", "http://127.0.0.1:1")
        .stderr(Stdio::piped());
    let mut child = run.spawn().unwrap();
    let mut startup = String::new();
    BufReader::new(child.stderr.take().unwrap())
        .read_line(&mut startup)
        .unwrap();
    let _ = child.kill();
    child.wait().unwrap();
    assert_eq!(
        startup.trim(),
        "binary=sonara source=api db_access=read-only sqlite_wal=required"
    );
    let invalid = run.env("SONARA_URL", "http://fixture-private-user:fixture-private-password@host/?token=fixture-private-token")
        .output().unwrap();
    assert_eq!(invalid.status.code(), Some(2));
    let stderr = String::from_utf8(invalid.stderr).unwrap();
    assert!(stderr.starts_with("Invalid configuration."));
    for secret in [
        "fixture-private-user",
        "fixture-private-password",
        "fixture-private-token",
        "Authorization",
    ] {
        assert!(!startup.contains(secret) && !stderr.contains(secret));
    }
}
