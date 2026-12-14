//! importer /absolute/navidrome.db TX INSTANCE [ROWS]
//! NDJSON Batch frames followed by a digest. Discard on any nonzero exit.
use search_sidecar::{
    ingest::{BindingLookup, Importer, WorkKbConfig},
    wire::{Error, Message},
};
use std::{io::Write, path::Path};
fn main() -> Result<(), Error> {
    let a: Vec<_> = std::env::args().collect();
    if !(4..=5).contains(&a.len()) || !Path::new(&a[1]).is_absolute() {
        return Err(Error::Invalid);
    }
    let n = a
        .get(4)
        .map(|x| x.parse().map_err(|_| Error::Invalid))
        .transpose()?
        .unwrap_or(512);
    let mut out = std::io::stdout().lock();
    let config = WorkKbConfig::from_env()?;
    let bindings = config
        .map(|c| BindingLookup::open(&c.bindings, c.identity))
        .transpose()?;
    let digest = Importer::open(Path::new(&a[1]))?.scan_with_bindings(
        &a[2],
        &a[3],
        n,
        bindings.as_ref(),
        |b| {
            let mut line = Message::Batch(b).encode()?;
            line.push(b'\n');
            out.write_all(&line).map_err(|_| Error::Unready)
        },
    )?;
    writeln!(out, "{{\"digest\":\"{digest}\"}}").map_err(|_| Error::Unready)
}
