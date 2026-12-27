use search_sidecar::wire::{self, Doc, Error, Kind};
use sha2::{Digest, Sha256};

pub use search_sidecar::wire::{batch_hash as part_sha256, digest as chain_digest};

/// Python docs.encode(base) hashes the object, not the enclosing batch.
/// Reject enrichment rather than silently hashing a different projection.
pub fn canonical_base(doc: &Doc) -> Result<Vec<u8>, Error> {
    if !doc.works.is_empty() || !doc.credits.is_empty() || doc.embedding_ref.is_some() {
        return Err(Error::Schema);
    }
    let mut bytes = wire::canonical(std::slice::from_ref(doc))?;
    bytes.pop();
    bytes.remove(0);
    Ok(bytes)
}

/// Byte comparison also rejects missing nullable fields, extra defaults,
/// reordered keys, positional arrays and noncanonical escaping.
pub fn verify_base(bytes: &[u8]) -> Result<Doc, Error> {
    let doc = serde_json::from_slice(bytes).map_err(|_| Error::Schema)?;
    if canonical_base(&doc)? != bytes {
        return Err(Error::Invalid);
    }
    Ok(doc)
}

pub fn projection_sha256(doc: &Doc) -> Result<String, Error> {
    Ok(wire::hex(&Sha256::digest(canonical_base(doc)?).into()))
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProjectionKey {
    pub instance: String,
    pub library: String,
    pub song: String,
    pub projection: String,
    pub kb_version: String,
}

pub fn projection_key(
    source_instance: &str,
    doc: &Doc,
    kb_version: &str,
) -> Result<ProjectionKey, Error> {
    if doc.key.kind != Kind::Song || kb_version.is_empty() {
        return Err(Error::Schema);
    }
    let projection = projection_sha256(doc)?;
    // Reuse v1's private Id validator for the independent source instance.
    let mut source = doc.clone();
    source.instance = source_instance.to_owned();
    wire::canonical(&[source])?;
    Ok(ProjectionKey {
        instance: source_instance.to_owned(),
        library: doc.library.clone(),
        song: doc.key.id.clone(),
        projection,
        kb_version: kb_version.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // app.m4_sync.docs.encode and app.m5_kb.bindings.projection_key
    const GOLDEN: &str = r#"{"key":{"kind":"song","id":"s1"},"library":"lib","instance":"track","name":"水の証 \"光\"\\🎵","aliases":["水之证"],"genres":[],"year":2003,"duration_ms":180000,"version":"studio","mbid":null,"isrc":null,"edges":[{"to":{"kind":"album","id":"a1"},"role":"album","relation":"album"}]}"#;

    #[test]
    fn python_bytes_and_digests() {
        let doc = verify_base(GOLDEN.as_bytes()).unwrap();
        assert_eq!(canonical_base(&doc).unwrap(), GOLDEN.as_bytes());
        assert_eq!(
            projection_key("src", &doc, "kb").unwrap(),
            ProjectionKey {
                instance: "src".into(),
                library: "lib".into(),
                song: "s1".into(),
                projection: "2319863fc10571ecc46150b0376e7221f915d3e912eb05f8da923852cd6e05c0"
                    .into(),
                kb_version: "kb".into(),
            }
        );
        assert_eq!(
            wire::hex(&part_sha256(&[doc]).unwrap()),
            "17fc0a6f2e1721b8131cb4b49e4569800d993477627db1861a42e8dee0803684"
        );
    }

    #[test]
    fn python_multiple_rows_and_chain() {
        let second = r#"{"key":{"kind":"song","id":"s2"},"library":"L","instance":"t","name":"A","aliases":[],"genres":[],"year":null,"duration_ms":null,"version":"unknown","mbid":null,"isrc":"X","edges":[]}"#;
        let rows = [
            verify_base(GOLDEN.as_bytes()).unwrap(),
            verify_base(second.as_bytes()).unwrap(),
        ];
        assert_eq!(
            projection_sha256(&rows[1]).unwrap(),
            "ae72f1332234514bf03d159ba0738a2d349e06bd8f77c6c9320c12b6499945fa"
        );
        assert_eq!(
            wire::canonical(&rows).unwrap(),
            format!("[{GOLDEN},{second}]").as_bytes()
        );
        let parts = [
            part_sha256(&rows[..1]).unwrap(),
            part_sha256(&rows).unwrap(),
        ];
        assert_eq!(
            wire::hex(&parts[1]),
            "a3d86fe0b0169aea0db29b8cf42dadb690927c199ab347e0f0e4a4710063af72"
        );
        assert_eq!(
            chain_digest(&parts),
            "c4dc958a8ad987c5e4c7c24ee14571ab461549301116c99fb04e8902cd2a6b16"
        );
    }

    #[test]
    fn reject_noncanonical_or_invalid_base() {
        assert!(verify_base(format!(" {GOLDEN}").as_bytes()).is_err());
        assert!(verify_base(GOLDEN.replace("\"mbid\":null,", "").as_bytes()).is_err());
        let mut doc = verify_base(GOLDEN.as_bytes()).unwrap();
        assert!(projection_key("", &doc, "kb").is_err());
        let old = projection_sha256(&doc).unwrap();
        doc.name.push('!');
        assert_ne!(old, projection_sha256(&doc).unwrap());
        doc.key.kind = Kind::Artist;
        assert!(projection_key("src", &doc, "kb").is_err());
    }
}
