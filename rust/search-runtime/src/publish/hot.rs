use super::*;
use search_sidecar::{
    ingest::projection_digest,
    store::{HotBinding, HotBindings},
};
use std::collections::BTreeMap;
use unicode_normalization::UnicodeNormalization;

pub(super) struct Dictionary(pub sync::SealedDb);

/// Submit with an atomic rename into REBIND_DIR/delta/*.json. The seal is
/// lowercase SHA-256 of compact UTF-8 JSON with recursively sorted keys and
/// the top-level bindings_sha256 omitted, then NFC-normalized as a whole.
/// This is an integrity checksum, not a signature: directory access is trusted.
/// source_instance is the bundle's binding namespace; library and song_id,
/// the existing canonical base projection digest, and kb_version complete the
/// five-key identity. Each entry replaces the entire binding; works and
/// relations are additive lists of the same edge type. RID is optional and
/// independent of explicit edges; remove clears RID, works and credits.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Packet {
    schema: String,
    bundle_id: String,
    kb_version: String,
    source_instance: String,
    library: String,
    base_generation: Option<String>,
    base_visible_seq: Option<u64>,
    bindings_sha256: String,
    entries: Vec<Entry>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Entry {
    song_id: String,
    projection: String,
    #[serde(default)]
    pub works: Vec<WorkEdge>,
    #[serde(default)]
    pub relations: Vec<WorkEdge>,
    #[serde(default)]
    pub credits: Vec<CreditEdge>,
    pub rid: Option<String>,
    #[serde(default)]
    pub remove: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WorkEdge {
    pub work_id: String,
    pub relation: String,
    pub confidence: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CreditEdge {
    pub person_id: String,
    pub role: String,
    pub confidence: u64,
}

pub enum DeltaRebind {
    Applied(Box<VerifiedCheckpoint>),
    Handled,
    Rejected,
}

fn canonical_json(mut body: serde_json::Value) -> Result<String> {
    body.as_object_mut()
        .ok_or(Invalid)?
        .remove("bindings_sha256");
    body.sort_all_objects();
    Ok(serde_json::to_string(&body)?.nfc().collect())
}

impl Packet {
    fn read(raw: &[u8]) -> Result<Self> {
        ensure(raw.len() <= 1 << 20)?;
        let packet: Self = serde_json::from_slice(raw)?;
        ensure(
            packet.schema == "nd-search-delta-rebind/v1"
                && (1..=64).contains(&packet.bundle_id.len())
                && packet
                    .bundle_id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
                && (1..=sync::MAX_EVENTS).contains(&packet.entries.len()),
        )?;
        let canonical = canonical_json(serde_json::from_slice(raw)?)?;
        ensure(hash(canonical.as_bytes()) == packet.bindings_sha256)?;
        Ok(packet)
    }

    fn stage(self, cp: &Checkpoint, bundle: &Bundle) -> Result<StagedDelta> {
        ensure(
            self.kb_version == cp.binding.kb_version
                && self.source_instance == bundle.manifest.source_instance
                && cp.proof.scope.libraries.contains(&self.library)
                && self
                    .base_generation
                    .as_ref()
                    .is_none_or(|id| id == &cp.position.generation)
                && self
                    .base_visible_seq
                    .is_none_or(|seq| cp.position.wire().is_ok_and(|visible| visible.0 == seq)),
        )?;
        let dictionary = bundle.hot_verifier()?;
        let mut rows = BTreeMap::new();
        for entry in self.entries {
            let projection = sealed::explicit_projection(&dictionary.0, &entry)?;
            ensure(
                rows.insert(
                    entry.song_id,
                    HotBinding {
                        base_sha256: entry.projection,
                        projection,
                        rid: entry.rid,
                    },
                )
                .is_none(),
            )?;
        }
        let stage = checked(StagedDelta::rebind(
            cp,
            sync::RebindBatch {
                id: self.bundle_id,
                seal: self.bindings_sha256,
                hot: HotBindings {
                    library: self.library,
                    rows,
                },
            },
        ))?;
        let hot = &stage.rebind.as_ref().ok_or(Invalid)?.hot;
        let mut events = stage.events.clone();
        for event in &mut events {
            let mut matched = false;
            for doc in event
                .doc
                .iter_mut()
                .flatten()
                .filter(|doc| doc.library == hot.library)
            {
                if bundle.sealed.is_some() {
                    doc.instance.clone_from(&doc.key.id);
                }
                let row = hot.get(doc).ok_or(Invalid)?;
                ensure(row.base_sha256 == checked(projection_digest(doc))?)?;
                row.projection.apply(doc);
                matched = true;
            }
            ensure(matched)?;
        }
        checked(sync::delta_frame(&cp.position, &events, &stage.digest))?;
        Ok(stage)
    }
}

impl PublishAuthority {
    pub fn delta_rebind(&self, cursor: &PollCursor, raw: &[u8]) -> sync::Result<DeltaRebind> {
        let Ok(packet) = Packet::read(raw) else {
            return Ok(DeltaRebind::Rejected);
        };
        self.check_cursor(cursor)?;
        let manifest = self
            .active()
            .map_err(|_| sync::Error::Storage)?
            .ok_or(sync::Error::Conflict)?;
        let source = private(&self.root, &manifest).map_err(|_| sync::Error::Storage)?;
        let Some(bundle) = source.bundle else {
            return Ok(DeltaRebind::Rejected);
        };
        let cp = self.checkpoint().map_err(|_| sync::Error::Conflict)?;
        let out = self.outbox(&cp, false).map_err(|_| sync::Error::Storage)?;
        if let Some(seal) = out.processed_rebind(&packet.bundle_id)? {
            return Ok(if seal == packet.bindings_sha256 {
                DeltaRebind::Handled
            } else {
                DeltaRebind::Rejected
            });
        }
        let Ok(stage) = packet.stage(&cp, &bundle) else {
            return Ok(DeltaRebind::Rejected);
        };
        self.check_cursor(cursor)?;
        bundle.recheck().map_err(|_| sync::Error::Binding)?;
        out.record_stage(&stage)?;
        let cp = self.dispatch_checked(&out)?;
        self.verified(cp)
            .map(|verified| DeltaRebind::Applied(Box::new(verified)))
            .map_err(|_| sync::Error::Binding)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn python_canonical_json_nfc_golden() {
        let raw = r#"{
  "source_instance": "日本・中国・か\u3099",
  "schema": "nd-search-delta-rebind/v1",
  "library": "1",
  "kb_version": "版本",
  "entries": [
    { "song_id": "曲か\u3099", "rid": "記録e\u0301", "projection": "甲",
      "works": [{ "work_id": "作品は\u3099", "relation": "主題", "confidence": 999 }] },
    { "song_id": "上一首", "remove": true, "rid": null, "projection": "乙" }
  ],
  "base_visible_seq": 42,
  "bundle_id": "python-nfc",
  "bindings_sha256": "748c8404ca8b3cb7553a12dac34fbc4c313a68a47ab0d077a8a8cf525de7fd9f"
}"#;
        // Python oracle (after removing bindings_sha256):
        // normalize('NFC', json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False))
        let expected = r#"{"base_visible_seq":42,"bundle_id":"python-nfc","entries":[{"projection":"甲","rid":"記録é","song_id":"曲が","works":[{"confidence":999,"relation":"主題","work_id":"作品ば"}]},{"projection":"乙","remove":true,"rid":null,"song_id":"上一首"}],"kb_version":"版本","library":"1","schema":"nd-search-delta-rebind/v1","source_instance":"日本・中国・が"}"#;
        let canonical = canonical_json(serde_json::from_str(raw).unwrap()).unwrap();
        assert_eq!(canonical.as_bytes(), expected.as_bytes());
        assert_eq!(
            hash(canonical.as_bytes()),
            "748c8404ca8b3cb7553a12dac34fbc4c313a68a47ab0d077a8a8cf525de7fd9f"
        );
        let packet = Packet::read(raw.as_bytes()).unwrap();
        assert_eq!(packet.entries[0].song_id, "曲か\u{3099}");
        assert!(Packet::read(raw.replace("999", "998").as_bytes()).is_err());
    }
}
