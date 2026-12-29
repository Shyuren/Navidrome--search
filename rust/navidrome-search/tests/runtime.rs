use std::{
    fs,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    process::{Child, Command},
    time::{Duration, Instant},
};

#[test]
fn disk_http_acceptance() {
    // The in-process reader's 100 ms deadline includes both HTTP reads and
    // submission. Optimize the whole disk fixture dependency graph while
    // retaining dev assertions and the original deadlines.
    let build = Command::new(env!("CARGO"))
        .args([
            "build",
            "--locked",
            "--lib",
            "-p",
            "navidrome-search",
            "--config",
            "profile.dev.opt-level=1",
            "--message-format=json-render-diagnostics",
        ])
        .stderr(std::process::Stdio::inherit())
        .output()
        .unwrap();
    assert!(build.status.success());
    let artifacts: Vec<serde_json::Value> = build
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    let mut compiler = Command::new("rustc");
    compiler.args(["--edition=2021", "tests/disk/acceptance.rs"]);
    for name in [
        "navidrome_search",
        "tokio",
        "axum",
        "search_runtime",
        "search_sidecar",
        "rusqlite",
        "serde_json",
    ] {
        let mut libraries = artifacts
            .iter()
            .filter(|entry| {
                entry["reason"] == "compiler-artifact" && entry["target"]["name"] == name
            })
            .filter_map(|entry| entry["filenames"].as_array())
            .flatten()
            .filter_map(serde_json::Value::as_str)
            .filter(|path| path.ends_with(".rlib"));
        let path = libraries.next().unwrap_or_else(|| panic!("missing {name}"));
        assert!(libraries.next().is_none(), "ambiguous {name}");
        if name == "search_runtime" {
            let deps = std::path::Path::new(path).parent().unwrap();
            compiler
                .arg("-L")
                .arg(format!("dependency={}", deps.display()));
        }
        compiler.arg("--extern").arg(format!("{name}={path}"));
    }
    let directory = std::env::temp_dir().join(format!("nd-acceptance-{}", std::process::id()));
    fs::create_dir(&directory).unwrap();
    let binary = directory.join("disk-http");
    let compiled = compiler.arg("-o").arg(&binary).status().unwrap().success();
    let passed = compiled && Command::new(&binary).status().unwrap().success();
    fs::remove_dir_all(directory).unwrap();
    assert!(passed);
}
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn launch(upstream: SocketAddr) -> (Process, SocketAddr) {
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_navidrome-search"))
        .env_clear()
        .env("LISTEN_ADDR", addr.to_string())
        .env("NAVIDROME_URL", format!("http://{upstream}"))
        .spawn()
        .unwrap();
    let start = Instant::now();
    while TcpStream::connect(addr).is_err() {
        assert!(start.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(10));
    }
    (Process(child), addr)
}
fn request(addr: SocketAddr, path: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(stream,"GET {path} HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\nConnection: close\r\n\r\n").unwrap();
    stream
}
#[test]
fn cold_probes_and_signal_drain() {
    for invalid in [
        "ftp://invalid",
        "https://:443",
        "http:///invalid",
        "https://reader:secret-value@example.test",
    ] {
        let failure = Command::new(env!("CARGO_BIN_EXE_navidrome-search"))
            .env_clear()
            .env("NAVIDROME_URL", invalid)
            .output()
            .unwrap();
        assert_eq!(failure.status.code(), Some(2));
        assert!(!String::from_utf8_lossy(&failure.stderr).contains("secret-value"));
    }
    for signal in ["-TERM", "-INT"] {
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        let (mut child, addr) = launch(origin.local_addr().unwrap());
        for (path, expected) in [
            ("/healthz", "200 OK"),
            ("/readyz", "503 Service Unavailable"),
            ("/metrics", "navidrome_search_routing_epoch 0"),
            ("/api/song?q=hello", "503 Service Unavailable"),
        ] {
            let mut data = String::new();
            request(addr, path).read_to_string(&mut data).unwrap();
            assert!(data.contains(expected), "{data}");
        }
        let mut client = request(addr, "/api/song?_start=0&_end=10");
        let (mut origin_stream, _) = origin.accept().unwrap();
        let mut header = [0; 4096];
        let size = origin_stream.read(&mut header).unwrap();
        assert!(String::from_utf8_lossy(&header[..size])
            .to_lowercase()
            .contains("accept-encoding: gzip"));
        origin_stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nfirst")
            .unwrap();
        let mut response = Vec::new();
        while !response.ends_with(b"first") {
            let mut byte = [0];
            client.read_exact(&mut byte).unwrap();
            response.push(byte[0]);
        }
        assert!(Command::new("kill")
            .args([signal, &child.0.id().to_string()])
            .status()
            .unwrap()
            .success());
        std::thread::sleep(Duration::from_millis(120));
        assert!(TcpStream::connect(addr).is_err());
        assert!(child.0.try_wait().unwrap().is_none());
        origin_stream.write_all(b"last!").unwrap();
        let mut body = String::new();
        client.read_to_string(&mut body).unwrap();
        assert_eq!(body, "last!");
        assert!(child.0.wait().unwrap().success());
    }
}

#[test]
fn shutdown_cancels_stalled_passthrough_after_drain_timeout() {
    use navidrome_search::{config::RuntimeConfig, runtime::serve};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = RuntimeConfig::default();
    config.http.upstream = format!("http://{}", origin.local_addr().unwrap())
        .parse()
        .unwrap();
    let grace = Duration::from_millis(400);
    config.http.shutdown_timeout = grace;
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, signal) = tokio::sync::oneshot::channel();
    let server = runtime.spawn(serve(listener, config, None, async move {
        signal.await.unwrap();
    }));
    let mut client = request(addr, "/rest/stream.view?id=1");
    let (mut upstream, _) = origin.accept().unwrap();
    upstream
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        upstream.read_exact(&mut byte).unwrap();
        headers.push(byte[0]);
    }
    upstream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nfirst")
        .unwrap();
    let mut response = Vec::new();
    while !response.ends_with(b"first") {
        let mut byte = [0];
        client.read_exact(&mut byte).unwrap();
        response.push(byte[0]);
    }
    assert!(response.starts_with(b"HTTP/1.1 200 OK"));
    let start = Instant::now();
    stop.send(()).unwrap();
    let bound = Duration::from_millis(1500);
    runtime
        .block_on(async { tokio::time::timeout(bound, server).await })
        .expect("stalled stream blocked shutdown")
        .unwrap()
        .unwrap();
    assert!((grace..bound).contains(&start.elapsed()));
    assert_eq!(client.read(&mut [0]).unwrap(), 0);
    assert_eq!(upstream.read(&mut [0]).unwrap(), 0);
}
