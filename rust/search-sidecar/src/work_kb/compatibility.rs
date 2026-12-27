//! Read-only admission of historical public databases. A missing norm_version
//! means the language tables cannot be identified. Never migrate in place.
use rusqlite::{Connection, OpenFlags};
use std::{fmt::Write, fs, io, path::Path};

/// Only for sealed snapshots. Immutable SQLite reads ignore pending journal data.
pub(crate) fn open_sealed(path: &Path) -> Result<Connection, RebuildSeparately> {
    use RebuildSeparately::Database;
    let path = path.canonicalize().map_err(|_| Database)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut companion = path.as_os_str().to_owned();
        companion.push(suffix);
        match fs::symlink_metadata(companion) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            _ => return Err(Database),
        }
    }
    let mut uri = String::from("file:");
    for &byte in path.as_os_str().as_encoded_bytes() {
        if byte.is_ascii_alphanumeric() || b"/-._~".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            write!(uri, "%{byte:02X}").unwrap();
        }
    }
    uri.push_str("?mode=ro&immutable=1");
    Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|_| Database)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RebuildSeparately {
    Database,
    LanguageTables,
    Rules,
}

pub fn check_versions(path: &Path, language: &str, rules: &str) -> Result<(), RebuildSeparately> {
    use RebuildSeparately::*;
    let db = open_sealed(path)?;
    db.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON; BEGIN")
        .map_err(|_| Database)?;
    for (key, expected, error) in [
        ("norm_version", language, LanguageTables),
        ("rules_version", rules, Rules),
    ] {
        let value: String = db
            .query_row(
                "SELECT min(value) FROM meta WHERE key=? HAVING count(*)=1",
                [key],
                |r| r.get(0),
            )
            .map_err(|_| error)?;
        if value != expected
            || expected.len() != 64
            || !expected.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(error);
        }
    }
    Ok(())
}
#[cfg(test)]
#[test]
fn legacy_matrix_preserves_database() {
    use RebuildSeparately::*;
    let path = std::env::temp_dir().join(format!("kb-compat-{}.db", std::process::id()));
    let db = Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT)")
        .unwrap();
    let lang = "a".repeat(64);
    let rules = "b".repeat(64);
    for (key, value, result) in [
        ("rules_version", &rules, Err(LanguageTables)),
        ("norm_version", &lang, Ok(())),
        ("norm_version", &rules, Err(LanguageTables)),
        ("norm_version", &lang, Ok(())),
        ("rules_version", &lang, Err(Rules)),
    ] {
        db.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", [key, value])
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        assert_eq!(check_versions(&path, &lang, &rules), result);
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
    drop(db);
    std::fs::remove_file(path).unwrap();
}

#[cfg(test)]
#[test]
fn closed_wal_snapshot_is_read_without_directory_changes() {
    let dir = std::env::temp_dir().join(format!("kb-wal-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let name = "旧 %23?#.db";
    let path = dir.join(name);
    let version = "a".repeat(64);
    {
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT)",
        )
        .unwrap();
        db.execute(
            "INSERT INTO meta VALUES('norm_version',?1),('rules_version',?1)",
            [&version],
        )
        .unwrap();
    }
    let inventory = || {
        fs::read_dir(&dir)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (entry.file_name(), fs::read(entry.path()).unwrap())
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let sealed = inventory();
    assert_eq!(sealed.len(), 1);
    assert_eq!(&fs::read(&path).unwrap()[18..20], &[2, 2]);
    assert_eq!(check_versions(&path, &version, &version), Ok(()));
    assert_eq!(inventory(), sealed);
    // Copy a live, uncheckpointed WAL into the otherwise sealed directory.
    let source = dir.with_file_name(format!("kb-source-{}.db", std::process::id()));
    fs::copy(&path, &source).unwrap();
    let writer = Connection::open(&source).unwrap();
    writer.execute("DELETE FROM meta", []).unwrap();
    let wal = fs::read(source.with_extension("db-wal")).unwrap();
    assert!(wal.len() > 32);
    drop(writer);
    fs::remove_file(source).unwrap();
    for suffix in ["-wal", "-shm", "-journal"] {
        let companion = dir.join(format!("{name}{suffix}"));
        fs::write(&companion, &wal).unwrap();
        let before = inventory();
        assert_eq!(
            check_versions(&path, &version, &version),
            Err(RebuildSeparately::Database)
        );
        assert_eq!(inventory(), before);
        fs::remove_file(companion).unwrap();
    }
    fs::remove_dir_all(dir).unwrap();
}
