use navidrome_search::{config::RuntimeConfig, http::healthy, runtime};
use std::{
    process::ExitCode,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::net::TcpListener;

const USAGE: &str = "Usage: navidrome-search [--version | --health | --help]
LISTEN_ADDR, NAVIDROME_URL (HTTP only), REQUEST_TIMEOUT_SECONDS, SEARCH_ENHANCEMENT_TIMEOUT_SECONDS
SHUTDOWN_TIMEOUT_MS (default 30000)
SUBSONIC_SEARCH_MODE, NATIVE_SEARCH_MODE (ids, legacy, passthrough)
SEARCH_LIBRARY_IDS (comma-separated), NAVIDROME_SERVER_VERSION, SEARCH_PROFILE (lan, wan), SEARCH_REQUIRE_ATOMIC_ACL
SEARCH_INDEX_DIR and SEARCH_STATE_DIR require a linked publication authority. Without it ids searches and /readyz return 503.
SEARCH_ALIASES_DIR, CUSTOM_ALIASES_PATH, WORK_KB_SNAPSHOT_DIR, WORK_KB_VERSION, WORK_KB_BINDINGS_PATH";

static STOP: AtomicBool = AtomicBool::new(false);
extern "C" fn stop(_: i32) {
    STOP.store(true, Ordering::Release);
}
fn signals() -> bool {
    unsafe extern "C" {
        fn signal(number: i32, handler: extern "C" fn(i32)) -> usize;
    }
    [2, 15]
        .into_iter()
        .all(|number| unsafe { signal(number, stop) } != usize::MAX)
}
async fn shutdown() {
    while !STOP.load(Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    let first = args.next();
    match (first.as_ref().and_then(|arg| arg.to_str()), args.next()) {
        (Some("--version" | "-V"), None) => {
            println!("navidrome-search {}", env!("CARGO_PKG_VERSION"))
        }
        (Some("--help" | "-h"), None) => println!("{USAGE}"),
        (None, None) if first.is_none() => {
            let Ok(config) = RuntimeConfig::from_env() else {
                eprintln!("Invalid configuration. NAVIDROME_URL requires HTTP without userinfo or query. See --help.");
                return ExitCode::from(2);
            };
            if !signals() {
                return ExitCode::FAILURE;
            }
            if config.index.is_some() {
                eprintln!("Publication authority unavailable. Indexed search is closed.");
            }
            let Ok(listener) = TcpListener::bind(config.http.listen).await else {
                eprintln!("Cannot bind listener");
                return ExitCode::FAILURE;
            };
            if runtime::serve(listener, config, None, shutdown())
                .await
                .is_err()
            {
                eprintln!("HTTP service failed");
                return ExitCode::FAILURE;
            }
        }
        (Some("--health"), None) => {
            let Ok(config) = RuntimeConfig::from_env() else {
                return ExitCode::from(2);
            };
            if !healthy(config.http.listen).await {
                return ExitCode::FAILURE;
            }
        }
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    }
    ExitCode::SUCCESS
}
