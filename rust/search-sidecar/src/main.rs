use search_sidecar::server;
use std::{collections::HashMap, env, process::ExitCode};

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    let mode = args.next().unwrap_or_default();
    let keys: &[&str] = match mode.as_str() {
        "serve" => &[
            "data-dir",
            "query-sock",
            "admin-sock",
            "owner",
            "schema",
            "query-uids",
            "admin-uids",
        ],
        "probe" => &["sock", "timeout-ms"],
        "--help" => {
            println!("search-sidecar serve --data-dir DIR --query-sock PATH --admin-sock PATH --owner HEX [--schema HEX] [--query-uids LIST] [--admin-uids LIST]\nsearch-sidecar probe --sock PATH [--timeout-ms 1000]\nEnvironment: SEARCH_SIDECAR_<UPPER_SNAKE_CASE_FLAG>");
            return ExitCode::SUCCESS;
        }
        _ => return ExitCode::from(2),
    };
    let mut options = HashMap::new();
    while let Some(flag) = args.next() {
        let (Some(key), Some(value)) = (flag.strip_prefix("--"), args.next()) else {
            return ExitCode::from(2);
        };
        if !keys.contains(&key) || options.insert(key.to_owned(), value).is_some() {
            return ExitCode::from(2);
        }
    }
    for key in keys {
        let name = key.to_ascii_uppercase().replace('-', "_");
        if let Ok(value) = env::var(format!("SEARCH_SIDECAR_{name}")).or_else(|_| env::var(&name)) {
            options.entry(key.to_string()).or_insert(value);
        }
    }
    if server::run(&mode, options).await.is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
