use navidrome_search::{config::RuntimeConfig, http::healthy, runtime};
use std::{
    process::ExitCode,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::net::TcpListener;

const BIN: &str = env!("CARGO_BIN_NAME");
const USAGE: &str = "[--version | --health | --help]
SONARA_LISTEN_ADDR, SONARA_URL (HTTP/HTTPS), SONARA_SYNC_MODE (auto/db/api/off)
SONARA_DB_PATH or SONARA_SYNC_USER and SONARA_SYNC_PASS
SONARA_STATE_DIR, SONARA_POLL_SECONDS, SONARA_ALIASES_DIR, SONARA_CUSTOM_ALIASES_PATH,
SONARA_WORK_KB_DIR, SONARA_LOG_LEVEL (info/error/off). See README for legacy names.";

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

fn main() -> ExitCode {
    if !signals() {
        return ExitCode::FAILURE;
    }
    let executor = tokio::runtime::Runtime::new().expect("start Tokio runtime");
    let status = executor.block_on(run());
    executor.shutdown_background();
    status
}

async fn run() -> ExitCode {
    let compatibility = BIN == "navidrome-search";
    let mut args = std::env::args_os().skip(1);
    let first = args.next();
    match (first.as_ref().and_then(|arg| arg.to_str()), args.next()) {
        (Some("--version" | "-V"), None) => {
            println!("{BIN} {}", env!("CARGO_PKG_VERSION"))
        }
        (Some("--help" | "-h"), None) => println!("Usage: {BIN} {USAGE}"),
        (None, None) if first.is_none() => {
            let Ok(config) = RuntimeConfig::for_binary(compatibility) else {
                eprintln!("Invalid configuration. Check the source, credentials, and HTTP(S) upstream URL. See --help.");
                return ExitCode::from(2);
            };
            if config.log_level == navidrome_search::config::LogLevel::Info {
                eprintln!(
                    "binary={BIN} source={} db_access=read-only sqlite_wal=required",
                    config.sync.mode
                );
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
            let Ok(listen) = RuntimeConfig::listen_for_binary(compatibility) else {
                return ExitCode::from(2);
            };
            if !healthy(listen).await {
                return ExitCode::FAILURE;
            }
        }
        _ => {
            eprintln!("Usage: {BIN} {USAGE}");
            return ExitCode::from(2);
        }
    }
    ExitCode::SUCCESS
}
