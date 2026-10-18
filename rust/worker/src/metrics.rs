//! Process-local observations, separate from execution and storage authority.
use std::{
    fmt::Write,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{SystemTime, UNIX_EPOCH},
};

#[cfg(any(target_os = "linux", test))]
mod host;
mod listener;
pub use listener::MetricsListener;

#[derive(Clone, Copy)]
pub(crate) enum TransferOperation {
    ArtifactUpload,
    MultipartPart,
    DatasetDownload,
}

struct State {
    started: f64,
    payload_bytes: [AtomicU64; 3],
    #[cfg(target_os = "linux")]
    host_read: Arc<tokio::sync::Semaphore>,
}

#[derive(Clone)]
pub struct WorkerMetrics(Arc<State>);

impl Default for WorkerMetrics {
    fn default() -> Self {
        Self(Arc::new(State {
            started: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0.0, |d| d.as_secs_f64()),
            payload_bytes: std::array::from_fn(|_| AtomicU64::new(0)),
            #[cfg(target_os = "linux")]
            host_read: Arc::new(tokio::sync::Semaphore::new(1)),
        }))
    }
}

impl WorkerMetrics {
    pub(crate) async fn scrape(&self) -> Result<String, ()> {
        #[cfg(target_os = "linux")]
        let snapshot = host::collect(self.0.host_read.clone(), host::read_live).await?;
        let mut body = self.render();
        body.push_str("# HELP dispatch_worker_host_metrics_supported Whether this OS supports Linux host usage collection.\n# TYPE dispatch_worker_host_metrics_supported gauge\n");
        #[cfg(target_os = "linux")]
        {
            body.push_str("dispatch_worker_host_metrics_supported 1\n");
            snapshot.append(&mut body)?;
        }
        #[cfg(not(target_os = "linux"))]
        body.push_str("dispatch_worker_host_metrics_supported 0\n");
        Ok(body)
    }

    pub(crate) fn record(&self, operation: TransferOperation, bytes: u64) {
        // Independent atomics keep observation off the transfer/lease lock paths.
        // Saturation preserves monotonic counters even at the u64 boundary.
        let _ = self.0.payload_bytes[operation as usize].fetch_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |value| Some(value.saturating_add(bytes)),
        );
    }

    pub fn render(&self) -> String {
        let mut body = format!("# HELP dispatch_worker_start_time_seconds Unix timestamp when this worker metrics epoch started.\n# TYPE dispatch_worker_start_time_seconds gauge\ndispatch_worker_start_time_seconds {}\n# HELP dispatch_worker_transfer_payload_bytes_total Upload payload yielded to HTTP or dataset payload read from HTTP, including repeated attempts; not peer acceptance or wire traffic.\n# TYPE dispatch_worker_transfer_payload_bytes_total counter\n", self.0.started);
        // Operation names are fixed; capabilities and workload identities never
        // become labels. Emit zeros before the first transfer in each process.
        for (operation, name) in [
            (TransferOperation::ArtifactUpload, "artifact_upload"),
            (TransferOperation::MultipartPart, "multipart_part"),
            (TransferOperation::DatasetDownload, "dataset_download"),
        ] {
            let _ = writeln!(
                body,
                "dispatch_worker_transfer_payload_bytes_total{{operation=\"{name}\"}} {}",
                self.0.payload_bytes[operation as usize].load(Ordering::Relaxed)
            );
        }
        body
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn failed_host_scrapes_return_no_partial_metrics_and_recover() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let metrics = WorkerMetrics::default();
        let permit = metrics.0.host_read.clone().acquire_owned().await.unwrap();
        let listener = MetricsListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(listener.serve(metrics));
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(3))
            .build()
            .unwrap();
        let response = client
            .get(format!("{base}/metrics?secret=private"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 500);
        assert_eq!(
            response.text().await.unwrap(),
            "worker metrics unavailable\n"
        );
        assert_eq!(
            client
                .get(format!("{base}/other"))
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
        drop(permit);
        let response = client.get(format!("{base}/metrics")).send().await.unwrap();
        assert_eq!(response.status(), 200);
        let body = response.text().await.unwrap();
        assert!(body.contains("dispatch_worker_host_metrics_supported 1"));
        assert!(body.contains("dispatch_worker_transfer_payload_bytes_total"));
        task.abort();
        let _ = task.await;
    }

    #[test]
    fn concurrent_observations_share_one_epoch_and_saturate_without_wrapping() {
        let metrics = WorkerMetrics::default();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let metrics = metrics.clone();
                scope.spawn(move || {
                    for _ in 0..1000 {
                        metrics.record(TransferOperation::ArtifactUpload, 3);
                    }
                });
            }
        });
        assert!(metrics
            .render()
            .contains("{operation=\"artifact_upload\"} 24000"));
        metrics.record(TransferOperation::DatasetDownload, u64::MAX);
        metrics.record(TransferOperation::DatasetDownload, 1);
        assert!(metrics
            .render()
            .contains(&format!("{{operation=\"dataset_download\"}} {}", u64::MAX)));
        for operation in ["artifact_upload", "multipart_part", "dataset_download"] {
            assert!(WorkerMetrics::default()
                .render()
                .contains(&format!("{{operation=\"{operation}\"}} 0")));
        }
    }
}
