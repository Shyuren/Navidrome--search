//! The digest pin is supplied independently of the opaque Python binding.
use super::{hash, sync, Policy};
use search_runtime::isolation::M6;
use serde_json::Value;
use std::{collections::BTreeMap, env, io};

pub(super) struct Gate {
    pub source: String,
    pub policy: Policy,
    pub physical: sync::Counts,
    pub visible: Option<sync::Counts>,
}
fn digest(v: &Value) -> Option<String> {
    let s = v.as_str()?;
    (s.len() == 64
        && s.bytes()
            .all(|c| c.is_ascii_digit() || matches!(c, b'a'..=b'f')))
    .then(|| s.into())
}
fn counts(v: &Value) -> Option<sync::Counts> {
    if v.as_object()?.len() != 3 {
        return None;
    }
    serde_json::from_value(v.clone()).ok()
}
fn entries(v: &Value, n: usize) -> Option<BTreeMap<String, String>> {
    let rows = v.as_array()?;
    let mut result = BTreeMap::new();
    if rows.len() != n {
        return None;
    }
    for r in rows {
        if result
            .insert(digest(&r["id_digest"])?, digest(&r["full_digest"])?)
            .is_some()
        {
            return None;
        }
    }
    Some(result)
}
impl Gate {
    pub fn load(mode: &str) -> io::Result<Option<Self>> {
        let path = env::var_os("M6_QUARANTINE_BINDING");
        let pin = env::var_os("M6_QUARANTINE_SHA256");
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        let enabled = match env::var("M6_ENABLED") {
            Ok(v) if matches!(v.as_str(), "true" | "1") => true,
            Ok(v) if matches!(v.as_str(), "false" | "0") => false,
            Err(env::VarError::NotPresent) => false,
            _ => return Err(invalid()),
        };
        if path.is_none() && pin.is_none() && !enabled {
            return Ok(None);
        }
        if mode != "api" {
            return Err(invalid());
        }
        let raw = std::fs::read(path.ok_or_else(invalid)?).map_err(|_| invalid())?;
        let pin = pin.and_then(|s| s.into_string().ok()).ok_or_else(invalid)?;
        Self::parse(&raw, &pin).map(Some).ok_or_else(invalid)
    }
    pub fn parse(raw: &[u8], pin: &str) -> Option<Self> {
        if hash(raw) != pin {
            return None;
        }
        let data: Value = serde_json::from_slice(raw).ok()?;
        let decision = data["decision"].as_str()?;
        if data["library_id"].as_u64() != Some(1) || decision != "A_modified_offline_only" {
            return None;
        }
        let songs = entries(&data["songs"], 2)?;
        let artists = entries(&data["artists"], 1)?;
        if artists.keys().any(|k| songs.contains_key(k)) {
            return None;
        }
        Some(Self {
            source: digest(&data["source_key"])?,
            physical: counts(&data["expected_physical"])?,
            visible: if data["expected_visible"].is_null() {
                None
            } else {
                Some(counts(&data["expected_visible"])?)
            },
            policy: Policy {
                version: format!("m6-{pin}"),
                m6: Some(M6 {
                    decision: decision.into(),
                    songs,
                    artists,
                    native_d_keys: Default::default(),
                }),
                ..Default::default()
            },
        })
    }
}

// Match sync_sources.delta_identity including Python json.dumps separators.
pub(super) fn api_key(url: &str, user: &str, uuid: &str, generation: &str) -> String {
    let key = hash(format!("{url}\n{user}").as_bytes());
    let mut fields = vec![];
    if let Ok(id) = generation.parse::<u64>() {
        fields.push(format!(r#""id_generation": {id}"#));
    }
    if uuid.len() == 36 && uuid.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-') {
        fields.push(format!(
            r#""instance_uuid": "{}""#,
            uuid.to_ascii_lowercase()
        ));
    }
    if fields.is_empty() {
        key
    } else {
        hash(format!(r#"["{key}", {{{}}}]"#, fields.join(", ")).as_bytes())
    }
}

impl Gate {
    pub(super) fn validate_checkpoint(&self, cp: &sync::Checkpoint) -> io::Result<()> {
        let invalid = io::ErrorKind::InvalidData;
        let m = self.policy.m6.as_ref().ok_or(invalid)?;
        let mut songs = m.songs.clone();
        let mut artists = m.artists.clone();
        for r in &cp.rows {
            if r.identity.library != "1"
                || r.state == search_runtime::isolation::State::P
                || r.public.is_some() != r.state.public()
            {
                return Err(invalid.into());
            }
            if r.manual {
                let map = match r.identity.kind.as_str() {
                    "song" => &mut songs,
                    "artist" => &mut artists,
                    _ => return Err(invalid.into()),
                };
                let id = hash(
                    format!("{}|1|{}|{}", self.source, r.identity.kind, r.identity.id).as_bytes(),
                );
                if map.remove(&id).is_none() || r.state.public() {
                    return Err(invalid.into());
                }
            }
        }
        if !songs.is_empty()
            || !artists.is_empty()
            || super::hidden(&cp.rows).len() != 5
            || cp.proof.scope.source_key != self.source
        {
            return Err(invalid.into());
        }
        Ok(())
    }
}
