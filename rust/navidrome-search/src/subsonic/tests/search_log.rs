use super::*;
use crate::search_log::{Config as LogConfig, SearchLog};

#[tokio::test]
async fn real_enhanced_and_fallback_http_search_log() {
    for enhanced in [false, true] {
        for format in ["json", "xml"] {
            let path = std::env::temp_dir().join(format!(
                "sonara-hook-log-{}-{enhanced}-{format}.jsonl",
                std::process::id()
            ));
            let logger = SearchLog::start(Some(LogConfig {
                path: path.clone(),
                max_bytes: 65536,
            }));
            let (config, upstream) = serve(Router::new().fallback(|r: Request| async move {
                match r.uri().path() {
                    "/rest/getMusicFolders.view" => FOLDERS,
                    "/rest/getSong.view" => SONG,
                    _ => r#"{"subsonic-response":{"status":"ok","searchResult3":{"song":[{"id":"0","musicFolderId":1,"title":"ok"}]}}}"#,
                }
            })).await;
            let mut h = hook(Fixture {
                n: 1,
                order: vec![0],
                ..Default::default()
            });
            if !enhanced {
                h.config.stock_version = None;
            }
            let h = Hook::new(AlbumRuntime(h.runtime), h.expander, h.config);
            let app = crate::http::router(config, h).unwrap();
            let (edge, server) = serve(logger.layer(app)).await;
            let r = send(&Pool::new(edge).unwrap(), Method::GET, &format!("/rest/search3.view?query=test&f={format}&u=alice&c=Amperfy&p=credential-sentinel"), "").await;
            assert_eq!(r.status(), 200, "enhanced={enhanced} format={format}");
            let payload = body(r).await;
            assert!(decode(payload.as_bytes()).is_some());
            logger.shutdown().await;
            let text = std::fs::read_to_string(&path).unwrap();
            assert!(!text.contains("credential-sentinel"));
            let rows: Vec<serde_json::Value> = text
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["enhanced"], enhanced);
            assert_eq!(rows[0]["songs"], 1);
            assert_eq!(rows[0]["endpoint"], "search3");
            std::fs::remove_file(path).unwrap();
            server.abort();
            upstream.abort();
        }
    }
}
