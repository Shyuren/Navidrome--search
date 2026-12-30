use super::{sync, Scope};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

// An observation of non-admin API access, scoped to a verified checkpoint.
// The state directory is trusted, as it is for the checkpoint itself. No
// upstream credential is stored here. Offline authorization lasts at most one
// default poll interval, even when online polling is configured less often.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Observation {
    observed_at: u64,
    scope: Scope,
}

pub(super) struct Lease(PathBuf);

impl Lease {
    const MAX_BYTES: u64 = 64 * 1024;

    pub(super) fn new(root: &Path) -> Self {
        Self(root.join("api-authorization.json"))
    }

    fn now() -> io::Result<u64> {
        Ok(SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_secs())
    }

    pub(super) fn verify(&self, expected: &Scope) -> io::Result<()> {
        let denied = |reason| io::Error::new(io::ErrorKind::PermissionDenied, reason);
        let entry = fs::symlink_metadata(&self.0)
            .map_err(|_| denied("local API authorization lease missing or unreadable"))?;
        if !entry.is_file() || entry.len() > Self::MAX_BYTES {
            return Err(denied("local API authorization lease invalid"));
        }
        let mut bytes = Vec::new();
        File::open(&self.0)
            .and_then(|file| file.take(Self::MAX_BYTES + 1).read_to_end(&mut bytes))
            .map_err(|_| denied("local API authorization lease unreadable"))?;
        let observation: Observation = serde_json::from_slice(&bytes)
            .ok()
            .filter(|_| bytes.len() as u64 <= Self::MAX_BYTES)
            .ok_or_else(|| denied("local API authorization lease invalid"))?;
        if observation.scope != *expected {
            return Err(denied("local API authorization lease scope mismatch"));
        }
        if Self::now()?
            .checked_sub(observation.observed_at)
            .is_none_or(|age| age >= sync::POLL_SECONDS as u64)
        {
            return Err(denied(
                "local API authorization lease expired or future-dated",
            ));
        }
        Ok(())
    }

    pub(super) fn record(&self, scope: &Scope) -> io::Result<()> {
        let parent = self.0.parent().unwrap();
        let bytes = serde_json::to_vec(&Observation {
            observed_at: Self::now()?,
            scope: scope.clone(),
        })?;
        if bytes.len() as u64 > Self::MAX_BYTES {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let nonce = getrandom::u64().map_err(|error| io::Error::other(error.to_string()))?;
        let temporary = parent.join(format!(".api-authorization-{nonce:016x}.tmp"));
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&temporary)?;
        let result = (|| {
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&temporary, &self.0)?;
            File::open(parent)?.sync_all()
        })();
        if result.is_err() {
            let _ = fs::remove_file(temporary);
        }
        result
    }

    pub(super) fn revoke(&self) -> io::Result<()> {
        match fs::remove_file(&self.0) {
            Ok(()) => File::open(self.0.parent().unwrap())?.sync_all(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }
}
