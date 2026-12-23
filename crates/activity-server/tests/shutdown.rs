//! The built program itself: it stops when it is asked to (what `docker stop` and systemd do), also while requests wait.

use axum::{routing::get, Json, Router};
use serde_json::{json, Value};
use std::{
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

/// Kills the service this test started, however the test ends.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn sigterm_ends_the_service_cleanly_even_while_a_request_waits() {
    let navidrome = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let navidrome_url = format!("http://{}", navidrome.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(navidrome, Router::new().route("/rest/ping", get(|| async { Json(json!({"subsonic-response": {"status": "ok"}})) }))).await.unwrap() });

    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let data = std::env::temp_dir().join(format!("activity-shutdown-{}-{port}", std::process::id()));
    let child = Command::new(env!("CARGO_BIN_EXE_soundera-activity"))
        .env("NAVIDROME_URL", &navidrome_url)
        .env("BIND", format!("127.0.0.1:{port}"))
        .env("DATA_DIR", &data)
        .env("UPDATE_CHECK", "off")
        .env_remove("CLIENT_IP_HEADER")
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mut service = Running(child);
    let base = format!("http://127.0.0.1:{port}/activity/v1");
    let http = reqwest::Client::new();
    let started = Instant::now();
    while http.get(format!("{base}/health")).send().await.is_err() {
        assert!(started.elapsed() < Duration::from_secs(10), "the service did not start");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let login: Value = http.post(format!("{base}/login")).json(&json!({"user": "alice", "password": "x"})).send().await.unwrap().json().await.unwrap();
    let session = login["session"].as_str().unwrap().to_string();
    assert_eq!(http.put(format!("{base}/devices/desk-0001")).bearer_auth(&session).json(&json!({"kind": "computer"})).send().await.unwrap().status(), 204);
    let waiting = tokio::spawn(http.get(format!("{base}/devices/desk-0001/inbox?wait=25")).bearer_auth(&session).send());
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert!(Command::new("kill").args(["-TERM", &service.0.id().to_string()]).status().unwrap().success());
    let asked = Instant::now();
    let status = loop {
        if let Some(status) = service.0.try_wait().unwrap() {
            break status;
        }
        // `docker stop` kills after ten seconds.
        assert!(asked.elapsed() < Duration::from_secs(8), "still running 8 s after SIGTERM");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let _ = std::fs::remove_dir_all(&data);
    assert!(status.success(), "it must end by itself, not be killed by the signal: {status:?}");
    waiting.abort();
}
