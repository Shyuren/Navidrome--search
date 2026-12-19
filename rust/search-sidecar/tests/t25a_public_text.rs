use search_sidecar::wire::*;
use serde_json::json;
use sha2::{Digest, Sha256};

fn batch(name: &str, edges: serde_json::Value) -> Batch {
    let rows: Vec<Doc> = serde_json::from_value(json!([{
        "key":{"kind":"song","id":"song"}, "instance":"song", "library":"1",
        "name":name, "aliases":[], "genres":[], "version":"unknown", "edges":edges
    }]))
    .unwrap();
    Batch {
        v: 1,
        rid: "a".repeat(32),
        budget_ms: 5000,
        tx: "stage".into(),
        part: 0,
        sha256: hex(&Sha256::digest(serde_json::to_vec(&rows).unwrap()).into()),
        rows,
    }
}

#[test]
fn shared_public_text() {
    let cases: Vec<(String, bool)> =
        serde_json::from_str(include_str!("../../../tests/m4/sync/t25a_public_text.json")).unwrap();
    for (index, (text, allowed)) in cases.into_iter().enumerate() {
        let request = batch(&text, json!([]));
        let raw = serde_json::to_vec(&request).unwrap();
        let decoded = decode("Batch", &raw);
        assert_eq!(decoded.is_ok(), allowed, "case {index}");
        assert_eq!(Message::Batch(request).encode().is_ok(), allowed);
        if let Ok(message) = decoded {
            assert_eq!(message.encode().unwrap(), raw);
        }
    }
}

#[test]
fn store_rejects_dangling_target() {
    use search_sidecar::{store::Catalog, Store};
    use std::fs;
    let path = std::env::temp_dir().join(format!("t25a-{}", std::process::id()));
    fs::create_dir(&path).unwrap();
    let owner = "b".repeat(64);
    let catalog = Catalog::open(&path, &owner, &owner).unwrap();
    let request = batch(
        "song",
        json!([{"to":{"kind":"album","id":"lost"},"role":"album","relation":"lost"}]),
    );
    let digest = digest(&[batch_hash(&request.rows).unwrap()]);
    catalog
        .begin(Begin {
            v: 1,
            rid: request.rid.clone(),
            budget_ms: 5000,
            gen: request.tx.clone(),
            parent: None,
            schema: owner.clone(),
            owner,
            base_seq: 0,
        })
        .unwrap();
    catalog.batch(request).unwrap();
    let result = catalog.publish(Publish {
        v: 1,
        rid: "c".repeat(32),
        budget_ms: 5000,
        tx: "stage".into(),
        parent: None,
        through: 0,
        counts: vec![1, 0, 0],
        digest,
    });
    drop(catalog);
    fs::remove_dir_all(path).unwrap();
    assert_eq!(result.unwrap_err(), Error::Conflict);
}
