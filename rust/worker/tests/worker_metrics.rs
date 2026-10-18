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

fn sample(body: &str, name: &str) -> f64 {
    body.lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .unwrap_or_else(|| panic!("missing {name}"))
        .parse()
        .unwrap()
}

#[tokio::test]
async fn host_scrapes_distinguish_linux_usage_from_unsupported_native_hosts() {
    let listener = MetricsListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let url = format!("http://{}/metrics", listener.local_addr().unwrap());
    let task = tokio::spawn(listener.serve(WorkerMetrics::default()));
    let client = client();
    let body = client
        .get(&url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    #[cfg(target_os = "linux")]
    {
        assert_eq!(sample(&body, "dispatch_worker_host_metrics_supported"), 1.0);
        assert!(sample(&body, "dispatch_worker_host_logical_cpus") >= 1.0);
        let total = sample(&body, "dispatch_worker_host_memory_bytes{kind=\"total\"}");
        let available = sample(
            &body,
            "dispatch_worker_host_memory_bytes{kind=\"available\"}",
        );
        let kernel_total: u64 = std::fs::read_to_string("/proc/meminfo")
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("MemTotal:"))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(total, (kernel_total * 1024) as f64);
        assert!(available >= 0.0 && available <= total);
        let cpu_before = sample(&body, "dispatch_worker_host_cpu_busy_seconds_total");
        let timestamp = sample(&body, "dispatch_worker_host_snapshot_timestamp_seconds");
        assert!(timestamp > 0.0);
        // A bounded real CPU workload verifies counter movement without a flaky
        // utilization threshold on the shared Docker/Linux test host.
        tokio::task::spawn_blocking(|| {
            let start = std::time::Instant::now();
            while start.elapsed() < Duration::from_millis(200) {
                std::hint::black_box((0_u64..1000).sum::<u64>());
            }
        })
        .await
        .unwrap();
        let later = client
            .get(&url)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(sample(&later, "dispatch_worker_host_cpu_busy_seconds_total") > cpu_before);
        assert!(sample(&later, "dispatch_worker_host_snapshot_timestamp_seconds") >= timestamp);
    }
    #[cfg(not(target_os = "linux"))]
    {
        assert_eq!(sample(&body, "dispatch_worker_host_metrics_supported"), 0.0);
        assert!(!body.contains("dispatch_worker_host_cpu_busy_seconds_total"));
        assert!(!body.contains("dispatch_worker_host_memory_bytes"));
        assert!(!body.contains("dispatch_worker_host_snapshot_timestamp_seconds"));
    }
    task.abort();
    let _ = task.await;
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
