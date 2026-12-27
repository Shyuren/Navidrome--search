use navidrome_search::{
    config::Config,
    http::{healthy, router, Forward},
};
use std::process::ExitCode;
use tokio::net::TcpListener;

const USAGE: &str = "Usage: navidrome-search [--version | --health | --help]\nConfigure LISTEN_ADDR and NAVIDROME_URL (HTTP).";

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
            let Ok(config) = Config::from_env() else {
                eprintln!("Invalid configuration");
                return ExitCode::from(2);
            };
            let Ok(listener) = TcpListener::bind(config.listen).await else {
                eprintln!("Cannot bind listener");
                return ExitCode::FAILURE;
            };
            let Ok(app) = router(config, Forward) else {
                return ExitCode::from(2);
            };
            if axum::serve(listener, app).await.is_err() {
                eprintln!("HTTP service failed");
                return ExitCode::FAILURE;
            }
        }
        (Some("--health"), None) => {
            let Ok(config) = Config::from_env() else {
                return ExitCode::from(2);
            };
            if !healthy(config.listen).await {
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
