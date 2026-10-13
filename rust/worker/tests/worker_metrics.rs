#![cfg(unix)]

use dispatch_worker::metrics::{MetricsListener, WorkerMetrics};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

fn client() -> reqwest::Client {
    let _ = rustls::crypto::ring::default_provider().install_default();
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(4))
        .build()
        .unwrap()
}

#[tokio::test]
async fn loopback_metrics_serve_fixed_private_series_and_close_on_cancellation() {
    let listener = MetricsListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(listener.serve(WorkerMetrics::default()));
    let client = client();
    let response = client
        .get(format!("http://{address}/metrics?private=secret"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert_eq!(response.headers()["x-content-type-options"], "nosniff");
    assert!(response.headers()["content-type"]
        .to_str()
        .unwrap()
        .starts_with("text/plain; version=0.0.4"));
    let body = response.text().await.unwrap();
    assert!(!body.contains("secret"));
    for operation in ["artifact_upload", "multipart_part", "dataset_download"] {
        assert!(body.contains(&format!(
            "dispatch_worker_transfer_payload_bytes_total{{operation=\"{operation}\"}} 0"
        )));
    }
    assert_eq!(
        client
            .get(format!("http://{address}/other"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        client
            .post(format!("http://{address}/metrics"))
            .send()
            .await
            .unwrap()
            .status(),
        405
    );
    assert_eq!(
        client
            .get(format!("http://{address}/metrics"))
            .body("untrusted")
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(client
        .get(format!("http://{address}/metrics"))
        .send()
        .await
        .is_err());
}

#[tokio::test]
async fn metrics_reject_public_binds_conflicts_and_bound_slow_headers() {
    for address in ["0.0.0.0:0", "[::]:0", "192.0.2.1:0"] {
        assert!(MetricsListener::bind(address.parse().unwrap())
            .await
            .is_err());
    }
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    assert!(MetricsListener::bind(occupied.local_addr().unwrap())
        .await
        .is_err());
    let listener = MetricsListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(listener.serve(WorkerMetrics::default()));
    let mut stalled = TcpStream::connect(address).await.unwrap();
    stalled
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: private\r\n")
        .await
        .unwrap();
    let client = client();
    assert_eq!(
        client
            .get(format!("http://{address}/metrics"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let mut byte = [0];
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), stalled.read(&mut byte))
            .await
            .unwrap(),
        Ok(0) | Err(_)
    ));
    let oversized = client
        .get(format!("http://{address}/metrics"))
        .header("x-private", "a".repeat(9000))
        .send()
        .await;
    if let Ok(response) = oversized {
        assert!(response.status().is_client_error());
    }
    let mut too_many = client.get(format!("http://{address}/metrics"));
    for number in 0..40 {
        too_many = too_many.header(format!("x-{number}"), "private");
    }
    if let Ok(response) = too_many.send().await {
        assert!(response.status().is_client_error());
    }
    assert_eq!(
        client
            .get(format!("http://{address}/metrics"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    task.abort();
    let _ = task.await;
}
