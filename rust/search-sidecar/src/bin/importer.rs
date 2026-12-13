//! importer /absolute/navidrome.db TX INSTANCE [ROWS]
//! NDJSON Batch frames followed by a digest. Discard on any nonzero exit.
use search_sidecar::{
    ingest::Importer,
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
    let digest = Importer::open(Path::new(&a[1]))?.scan(&a[2], &a[3], n, |b| {
        let mut line = Message::Batch(b).encode()?;
        line.push(b'\n');
        out.write_all(&line).map_err(|_| Error::Unready)
    })?;
    writeln!(out, "{{\"digest\":\"{digest}\"}}").map_err(|_| Error::Unready)
}
