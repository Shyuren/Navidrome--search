use search_sidecar::{
    ingest::WorkKbConfig,
    server,
    store::{KbSnapshot, WorkKbSnapshot},
};
use std::{collections::HashMap, env, process::ExitCode, sync::Arc};

fn main() -> ExitCode {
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
            println!("Local KB adapter: WORK_KB_ENABLED, WORK_KB_SNAPSHOT_DIR, WORK_KB_BINDINGS_PATH (or WORK_KB_BINDINGS), WORK_KB_SOURCE_INSTANCE, WORK_KB_VERSION, WORK_KB_BASE_SOCKET, WORK_KB_ENHANCED_SOCKET. SIGUSR1 disables enhancement until restart.");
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
    let mut kb = None;
    if mode == "serve" {
        if env::var("WORK_KB_ENABLED")
            .is_ok_and(|flag| matches!(flag.trim().to_ascii_lowercase().as_str(), "1" | "true"))
        {
            if let Some(path) = env::var_os("WORK_KB_BINDINGS_PATH") {
                if env::var_os("WORK_KB_BINDINGS").is_some_and(|other| other != path) {
                    return ExitCode::FAILURE;
                }
                env::set_var("WORK_KB_BINDINGS", path);
            }
        }
        kb = match WorkKbConfig::from_env() {
            Ok(config) => config,
            Err(_) => return ExitCode::FAILURE,
        };
    }
    let hook = match kb
        .as_ref()
        .map(|config| {
            WorkKbSnapshot::open(
                options
                    .get("data-dir")
                    .ok_or(search_sidecar::wire::Error::Invalid)?
                    .as_ref(),
                config,
            )
        })
        .transpose()
    {
        Ok(snapshot) => snapshot.map(|adapter| Arc::new(adapter) as Arc<dyn KbSnapshot>),
        Err(_) => return ExitCode::FAILURE,
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    if runtime
        .block_on(server::run_configured(
            &mode,
            options,
            kb,
            hook,
            Arc::default(),
        ))
        .is_ok()
    {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
