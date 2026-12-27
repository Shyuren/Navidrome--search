//! Read-only admission of historical public databases. A missing norm_version
//! means the language tables cannot be identified. Never migrate in place.
use rusqlite::{Connection, OpenFlags};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RebuildSeparately {
    Database,
    LanguageTables,
    Rules,
}

pub fn check_versions(path: &Path, language: &str, rules: &str) -> Result<(), RebuildSeparately> {
    use RebuildSeparately::*;
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|_| Database)?;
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
