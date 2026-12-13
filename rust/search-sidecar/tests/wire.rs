use search_sidecar::wire::*;
use std::os::unix::net::UnixStream;

#[tokio::test]
async fn independent_peer_credentials() {
    let (a, b) = UnixStream::pair().unwrap();
    for stream in [a, b] {
        stream.set_nonblocking(true).unwrap();
        let stream = tokio::net::UnixStream::from_std(stream).unwrap();
        let uid = stream.peer_cred().unwrap().uid();
        for socket in [Socket::Query, Socket::Admin] {
            let mut acl = Access::default();
            assert_eq!(acl.authorize(socket, &stream).unwrap_err().status(), 403);
            let denied = acl.route(&stream, socket, "POST", "/unknown").unwrap_err();
            assert_eq!(
                denied.response(Some("bad")),
                (403, br#"{"v":1,"rid":null,"error":"denied"}"#.to_vec())
            );
            acl.allow(socket, uid);
            let path = if socket == Socket::Admin {
                "/v1/status"
            } else {
                "/v1/release"
            };
            acl.route(&stream, socket, "POST", path).unwrap();
            acl.authorize(socket, &stream).unwrap();
            assert_eq!(acl.authorize(socket.other(), &stream), Err(Error::Denied));
        }
    }
}

#[test]
fn shared_vectors() {
    let cases: Vec<(String, String, bool)> =
        serde_json::from_str(include_str!("../../../contracts/m4/golden.json")).unwrap();
    for (kind, raw, valid) in cases {
        let result = decode(&kind, raw.as_bytes());
        assert_eq!(
            result.is_ok(),
            valid,
            "{kind} {}",
            raw.chars().take(180).collect::<String>()
        );
        if let Ok(message) = result {
            assert_eq!(message.encode().unwrap(), raw.as_bytes());
        }
    }
}

#[test]
fn framing() {
    for (class, max) in [
        (Size::Request, 32768),
        (Size::Response, 524288),
        (Size::Write, 8388608),
    ] {
        let length = max.to_string();
        let cl = ("content-length", length.as_str());
        assert_eq!(class.length(&[cl]), Ok(max));
        assert_eq!(
            class.length(&[("Content-Length", &(max + 1).to_string())]),
            Err(Error::Size)
        );
        for headers in [
            vec![],
            vec![cl, cl],
            vec![cl, ("Transfer-Encoding", "chunked")],
            vec![("Content-Length", "3,3")],
            vec![("Content-Length", "+3")],
            vec![cl, ("Cookie", "private")],
        ] {
            assert_eq!(class.length(&headers), Err(Error::Invalid));
        }
    }
}

#[test]
fn canonical_hash_chain() {
    let (rows, hashes, expected): (Vec<String>, Vec<String>, String) =
        serde_json::from_str(include_str!("../../../contracts/m4/hashes.json")).unwrap();
    let mut parts = vec![];
    for (raw, hash) in rows.iter().zip(hashes) {
        let docs: Vec<Doc> = serde_json::from_str(raw).unwrap();
        assert_eq!(canonical(&docs).unwrap(), raw.as_bytes());
        let part = batch_hash(&docs).unwrap();
        assert_eq!(hex(&part), hash);
        parts.push(part);
    }
    assert_eq!(digest(&parts), expected);
}

#[test]
fn route_table_and_errors() {
    let schema: serde_json::Value =
        serde_json::from_str(include_str!("../../../contracts/m4/v1.schema.json")).unwrap();
    let table = schema["x-routes"].as_array().unwrap();
    assert_eq!(table.len(), 13);
    for row in table {
        let socket = if row[0] == "query" {
            Socket::Query
        } else {
            Socket::Admin
        };
        let method = row[1].as_str().unwrap();
        let path = row[2].as_str().unwrap();
        let route = Route::resolve(socket, method, path).unwrap();
        assert_eq!(route.request, row[3].as_str());
        assert_eq!(route.reply, row[4]);
        assert!(Route::resolve(socket.other(), method, path).is_err());
        assert!(Route::resolve(socket, method, &format!("{path}?q=x")).is_err());
        assert!(route.read(&[("Content-Length", "1")], b"").is_err());
    }
    for (name, status) in schema["x-errors"].as_object().unwrap() {
        let error: Error = serde_json::from_value(name.clone().into()).unwrap();
        assert_eq!(error.status(), status.as_u64().unwrap() as u16);
    }
}

#[test]
fn body_size_at_boundary() {
    let sizes: Vec<(String, usize)> =
        serde_json::from_str(include_str!("../../../contracts/m4/sizes.json")).unwrap();
    let cases: Vec<(String, String, bool)> =
        serde_json::from_str(include_str!("../../../contracts/m4/golden.json")).unwrap();
    for (kind, n) in sizes {
        let (_, raw, _) = cases
            .iter()
            .find(|(k, _, valid)| k == &kind && *valid)
            .unwrap();
        let mut body = raw.as_bytes().to_vec();
        body.resize(n, b' ');
        decode(&kind, &body).unwrap();
        body.push(b' ');
        assert_eq!(decode(&kind, &body).unwrap_err(), Error::Size);
    }
}

#[test]
fn baseline_public_records() {
    let baseline: serde_json::Value =
        serde_json::from_str(include_str!("../../../contracts/m4/baseline.json")).unwrap();
    for (name, pair) in baseline.as_object().unwrap() {
        let kind = match name.as_str() {
            "ArtistEdge" => "Edge",
            "MatchEvidence" => "Evidence",
            _ => "Doc",
        };
        let message = decode(kind, &serde_json::to_vec(&pair[1]).unwrap()).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&message.encode().unwrap()).unwrap(),
            pair[1]
        );
    }
}

#[test]
fn http_bodies() {
    let route = Route::resolve(Socket::Query, "GET", "/readyz").unwrap();
    assert!(route.read(&[], b"").unwrap().is_none());
    assert!(route
        .read(&[("Transfer-Encoding", "chunked")], b"")
        .is_err());
    let cases: Vec<(String, String, bool)> =
        serde_json::from_str(include_str!("../../../contracts/m4/golden.json")).unwrap();
    for (kind, raw, valid) in cases {
        if valid && kind == "Ready" {
            let reply = decode("Ready", raw.as_bytes()).unwrap();
            let (status, body) = route.respond(&reply).unwrap();
            assert_eq!(status, if raw.contains("false") { 503 } else { 200 });
            assert_eq!(body, raw.as_bytes());
        }
        if valid && kind == "Acquire" {
            let post = Route::resolve(Socket::Query, "POST", "/v1/acquire").unwrap();
            let len = raw.len().to_string();
            let headers = [
                ("Host", "localhost"),
                ("Content-Type", "application/json"),
                ("Content-Length", &len),
            ];
            assert_eq!(
                post.read(&headers, raw.as_bytes()).unwrap().unwrap().kind(),
                "Acquire"
            );
        }
    }
}

#[test]
fn extension_defaults_and_hash() {
    use serde_json::{json, Value};
    let cases: Vec<(String, String, bool)> =
        serde_json::from_str(include_str!("../../../contracts/m4/golden.json")).unwrap();
    let defaults = json!({"works":[],"credits":[],"embedding_ref":null});
    for (kind, fields) in [
        ("Doc", defaults.clone()),
        ("Ready", json!({"kb_version":null,"embedding_model":null})),
        ("Search", json!({"semantic_mode":"off"})),
    ] {
        let (_, raw, _) = cases
            .iter()
            .find(|(k, _, valid)| k == kind && *valid)
            .unwrap();
        let mut input: Value = serde_json::from_str(raw).unwrap();
        input
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        assert_eq!(
            decode(kind, input.to_string().as_bytes())
                .unwrap()
                .encode()
                .unwrap(),
            raw.as_bytes()
        );
    }

    let expected = "85786dd68704247c5a691f244d37a28a6ee3018c009b49b4936f56cf13c09222";
    let (_, raw, _) = cases
        .iter()
        .find(|(k, raw, valid)| k == "Batch" && *valid && raw.contains(expected))
        .unwrap();
    let mut input: Value = serde_json::from_str(raw).unwrap();
    input["rows"][0]
        .as_object_mut()
        .unwrap()
        .extend(defaults.as_object().unwrap().clone());
    let msg = decode("Batch", input.to_string().as_bytes()).unwrap();
    assert_eq!(msg.encode().unwrap(), raw.as_bytes());
    let Message::Batch(mut batch) = msg else {
        panic!()
    };
    assert_eq!(hex(&batch_hash(&batch.rows).unwrap()), expected);
    batch.rows[1].works[0].confidence = 1001;
    assert_eq!(canonical(&batch.rows), Err(Error::Schema));
    assert_eq!(
        Message::Doc(batch.rows.pop().unwrap()).encode(),
        Err(Error::Schema)
    );
}
