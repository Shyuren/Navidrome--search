mod config;
use config::Command;
use std::process::ExitCode;

const USAGE: &str = "Usage: navidrome-search [--version | --health | --help]";

fn main() -> ExitCode {
    match config::parse(std::env::args().skip(1)) {
        Some(Command::Version) => println!("navidrome-search {}", env!("CARGO_PKG_VERSION")),
        Some(Command::Help) => println!("{USAGE}"),
        Some(Command::Health) => {
            eprintln!("not ready: HTTP runtime unavailable");
            return ExitCode::FAILURE;
        }
        None => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    }
    ExitCode::SUCCESS
}
