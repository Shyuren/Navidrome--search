pub enum Command {
    Version,
    Health,
    Help,
}

pub fn parse(mut args: impl Iterator<Item = String>) -> Option<Command> {
    let first = args.next();
    if args.next().is_some() {
        return None;
    }
    match first.as_deref() {
        Some("--version" | "-V") => Some(Command::Version),
        Some("--health") => Some(Command::Health),
        None | Some("--help" | "-h") => Some(Command::Help),
        _ => None,
    }
}
