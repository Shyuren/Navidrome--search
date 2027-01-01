//! Exercise the production binary's environment opt-in and graceful drain over TCP.
use axum::{
    body::{to_bytes, Body},
    extract::Request,
    Router,
};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use std::{
    fs,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[tokio::test]
async fn binary_search_log_opt_in_environment_and_graceful_drain() {
    let directory = std::env::temp_dir().join(format!("sonara-log-env-{}", std::process::id()));
    fs::create_dir(&directory).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap();
    let origin = tokio::spawn(async move {
        axum::serve(listener, Router::new().fallback(|req: Request| async move {
            to_bytes(req.into_body(), 65536).await.unwrap();
            r#"{"subsonic-response":{"status":"ok","searchResult3":{"artist":[{}],"album":[{},{}],"song":[{},{},{}]}}}"#
        })).await.unwrap();
    });
    for setting in [None, Some(" \t "), Some("nested/search.jsonl")] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let mut command = Command::new(env!("CARGO_BIN_EXE_sonara"));
        command
            .env_clear()
            .current_dir(&directory)
            .stderr(Stdio::null())
            .env("SONARA_SYNC_MODE", "off")
            .env("SONARA_LOG_LEVEL", "off")
            .env("SONARA_URL", format!("http://{upstream}"))
            .env("SONARA_SUBSONIC_SEARCH_MODE", "passthrough")
            .env("SONARA_LISTEN_ADDR", address.to_string())
            .env("SONARA_SEARCH_LOG_MAX_BYTES", "1");
        if let Some(setting) = setting {
            command.env("SONARA_SEARCH_LOG_PATH", setting);
        }
        let mut child = Process(command.spawn().unwrap());
        timeout(Duration::from_secs(10), async {
            while !navidrome_search::http::healthy(address).await {
                assert!(child.0.try_wait().unwrap().is_none());
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let client: Client<HttpConnector, Body> =
            Client::builder(TokioExecutor::new()).build_http();
        let request = Request::post(format!("http://{address}/rest/search3.view"))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Body::from(
                "query=example&u=alice&c=Amperfy&p=password-sentinel",
            ))
            .unwrap();
        let response = client.request(request).await.unwrap();
        assert_eq!(response.status(), 200);
        to_bytes(Body::new(response.into_body()), 65536)
            .await
            .unwrap();
        let status = Command::new("kill")
            .args(["-TERM", &child.0.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
        timeout(Duration::from_secs(5), async {
            while child.0.try_wait().unwrap().is_none() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        if setting.is_some_and(|s| !s.trim().is_empty()) {
            let text = fs::read_to_string(directory.join("nested/search.jsonl")).unwrap();
            let row: serde_json::Value = serde_json::from_str(text.trim()).unwrap();
            assert_eq!(row["query"], "example");
            assert_eq!(row["songs"], 3);
            assert_eq!(row["enhanced"], false);
            assert!(!text.contains("password-sentinel"));
            assert!(
                !directory.join("nested/search.jsonl.1").exists(),
                "environment minimum is 64 KiB"
            );
        } else {
            assert_eq!(fs::read_dir(&directory).unwrap().count(), 0);
        }
    }
    origin.abort();
    fs::remove_dir_all(directory).unwrap();
}
