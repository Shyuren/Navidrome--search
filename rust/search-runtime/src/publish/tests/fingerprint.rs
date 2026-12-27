use super::*;
use std::cell::RefCell;

thread_local! {
    static ROOT: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
    static LAST: RefCell<Option<(String,String)>> = const { RefCell::new(None) };
}

fn canonical(name: &str) -> String {
    // Store nonces, content-addressed names and Tantivy segment UUIDs.
    for prefix in [".tmp-", "intent-", "batch-", "outbox-", ""] {
        if let Some(rest) = name.strip_prefix(prefix) {
            let id = rest.split('.').next().unwrap();
            if matches!(id.len(), 32 | 64) && id.bytes().all(|b| b.is_ascii_hexdigit()) {
                return format!("{prefix}#{}", &rest[id.len()..]);
            }
        }
    }
    name.into()
}

#[derive(Default)]
struct Snapshot {
    files: Vec<(String, usize, String)>,
    stable: Vec<String>,
}

impl Snapshot {
    fn visit(&mut self, dir: &Path, prefix: &str) {
        for entry in dir.read_dir().unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let relative = format!("{prefix}{}", canonical(entry.file_name().to_str().unwrap()));
            if entry.file_type().unwrap().is_dir() {
                self.visit(&path, &format!("{relative}/"));
                continue;
            }
            assert!(entry.file_type().unwrap().is_file());
            let bytes = fs::read(path).unwrap();
            self.files
                .push((relative.clone(), bytes.len(), hash(&bytes)));

            // A second, deliberately lossy witness. No hashes, sizes, fixture IDs,
            // timestamps, inode numbers, SQLite internals or segment churn can
            // distinguish two points here. Only stable paths and decoded facts.
            if relative == "index/active.json" {
                let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                let m = &value[1];
                self.stable.push(format!(
                    "active={} rev={} pending={}",
                    m["active"],
                    m["rev"],
                    !m["pending"].is_null()
                ));
                for (name, g) in m["gens"].as_object().unwrap() {
                    self.stable.push(format!(
                        "{name} {} {}",
                        g["state"],
                        g["parts"].as_array().unwrap().len()
                    ));
                }
            }
            if relative.starts_with("control/")
                || relative.ends_with("-journal")
                || (relative.starts_with("index/generations/")
                    && relative.matches('/').count() > 3
                    && !relative.ends_with("/meta.json"))
            {
                continue;
            }
            if relative == ".writing" || relative == "index/.tmp-#" {
                self.stable.push(format!(
                    "{relative} complete={}",
                    serde_json::from_slice::<serde_json::Value>(&bytes).is_ok()
                ));
            } else {
                self.stable.push(relative);
            }
        }
    }
}

pub(in crate::publish) fn capture() {
    ROOT.with_borrow(|root| {
        if let Some(root) = root {
            let mut snapshot = Snapshot::default();
            snapshot.visit(root, "");
            snapshot.files.sort();
            snapshot.stable.sort();
            LAST.replace(Some((
                digest(&snapshot.files).unwrap(),
                digest(&snapshot.stable).unwrap(),
            )));
        }
    });
}

pub(super) fn measure(run: impl FnOnce()) -> (String, String) {
    LAST.take();
    run();
    ROOT.take();
    LAST.take().expect("missing crash snapshot")
}

pub(super) fn watch(root: &Path) {
    ROOT.replace(Some(root.to_owned()));
}
