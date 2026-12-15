#![cfg(unix)]
use dispatch_worker::agent::AgentConfig;

fn config() -> serde_json::Value {
    serde_json::json!({
        "worker_id":"00000000-0000-0000-0000-000000000001",
        "server_url":"https://localhost:8444", "ca_cert":"/worker/ca.pem",
        "client_cert":"/worker/client.pem", "client_key":"/worker/key.pem",
        "journal_dir":"/worker/state", "workspace_root":"/worker/work",
        "docker_socket":"/var/run/docker.sock", "cpu_millis":2000,
        "memory_mib":512, "scratch_mib":1024, "execution_slots":2,
        "labels":{"os":"linux","architecture":"arm64"}
    })
}

#[test]
fn worker_configuration_is_bounded_strict_and_has_explicit_local_paths() {
    assert!(AgentConfig::decode(&serde_json::to_vec(&config()).unwrap()).is_ok());
    let mut cache = config();
    cache["dataset_cache_high_mib"] = serde_json::json!(256);
    cache["dataset_cache_low_mib"] = serde_json::json!(192);
    assert!(AgentConfig::decode(&serde_json::to_vec(&cache).unwrap()).is_ok());
    cache["dataset_cache_low_mib"] = serde_json::json!(256);
    assert!(AgentConfig::decode(&serde_json::to_vec(&cache).unwrap()).is_err());
    for (key, value) in [
        ("worker_id", serde_json::json!("bad")),
        ("server_url", serde_json::json!("http://localhost:8444")),
        ("cpu_millis", serde_json::json!(0)),
        ("memory_mib", serde_json::json!(u64::MAX)),
        ("execution_slots", serde_json::json!(1001)),
        ("client_key", serde_json::json!("relative.pem")),
        ("extra", serde_json::json!(true)),
        ("dataset_cache_high_mib", serde_json::json!(63)),
        ("dataset_cache_low_mib", serde_json::json!(0)),
    ] {
        let mut bad = config();
        bad[key] = value;
        assert!(
            AgentConfig::decode(&serde_json::to_vec(&bad).unwrap()).is_err(),
            "{key}"
        );
    }
    assert!(AgentConfig::decode(&vec![b' '; 65537]).is_err());
    let duplicate =
        serde_json::to_string(&config())
            .unwrap()
            .replacen("{", "{\"worker_id\":\"duplicate\",", 1);
    assert!(AgentConfig::decode(duplicate.as_bytes()).is_err());
    let duplicate_label = serde_json::to_string(&config())
        .unwrap()
        .replace("\"os\":\"linux\"", "\"os\":\"linux\",\"os\":\"linux\"");
    assert!(AgentConfig::decode(duplicate_label.as_bytes()).is_err());
}

#[test]
fn worker_defaults_to_strict_scratch_and_exposes_explicit_initialization() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_dispatch-worker"))
        .args(["run", "--config", "/missing.json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("file unavailable"));
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_dispatch-worker"))
        .args(["init-scratch", "--config", "/missing.json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
}

#[test]
fn worker_multipart_configuration_bounds_threshold_and_part_size() {
    let mut value = config();
    value["multipart_threshold_mib"] = serde_json::json!(16);
    value["multipart_part_mib"] = serde_json::json!(8);
    assert!(AgentConfig::decode(&serde_json::to_vec(&value).unwrap()).is_ok());
    for (threshold, part) in [(0, 8), (16, 4), (16, 17), (65, 8)] {
        value["multipart_threshold_mib"] = serde_json::json!(threshold);
        value["multipart_part_mib"] = serde_json::json!(part);
        assert!(AgentConfig::decode(&serde_json::to_vec(&value).unwrap()).is_err());
    }
}

#[test]
fn worker_metrics_configuration_accepts_only_literal_loopback_addresses() {
    for address in ["127.0.0.1:9091", "[::1]:9091", "127.0.0.1:0"] {
        let mut value = config();
        value["metrics_listen"] = serde_json::json!(address);
        assert!(AgentConfig::decode(&serde_json::to_vec(&value).unwrap()).is_ok());
    }
    for address in [
        "0.0.0.0:9091",
        "[::]:9091",
        "192.0.2.1:9091",
        "localhost:9091",
        "",
        "127.0.0.1:65536",
    ] {
        let mut value = config();
        value["metrics_listen"] = serde_json::json!(address);
        assert!(AgentConfig::decode(&serde_json::to_vec(&value).unwrap()).is_err());
    }
}

#[tokio::test]
async fn metrics_bind_failure_precedes_worker_state_and_runtime_access() {
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut value = config();
    value["metrics_listen"] = serde_json::json!(occupied.local_addr().unwrap().to_string());
    let config = AgentConfig::decode(&serde_json::to_vec(&value).unwrap()).unwrap();
    let error = dispatch_worker::agent::run_development(config)
        .await
        .unwrap_err();
    assert!(matches!(error, dispatch_worker::agent::AgentError::Metrics));
    assert_eq!(error.to_string(), "worker metrics listener unavailable");
}

#[tokio::test]
async fn failed_worker_startup_closes_its_metrics_listener() {
    let reserved = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reserved.local_addr().unwrap();
    drop(reserved);
    let mut value = config();
    value["metrics_listen"] = serde_json::json!(address.to_string());
    let config = AgentConfig::decode(&serde_json::to_vec(&value).unwrap()).unwrap();
    assert!(matches!(
        dispatch_worker::agent::run_development(config).await,
        Err(dispatch_worker::agent::AgentError::File)
    ));
    // Rebind instead of connecting: a connect also succeeds when a parallel test
    // in this binary happens to listen on the recycled ephemeral port, which made
    // this check flaky on CI. A successful exclusive bind proves our listener closed.
    assert!(tokio::net::TcpListener::bind(address).await.is_ok());
}

#[tokio::test]
async fn agent_metrics_remain_available_during_stalled_runtime_startup_and_close_on_cancel() {
    use std::{
        fs,
        os::unix::fs::{DirBuilderExt, PermissionsExt},
        path::PathBuf,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };
    struct Fixture(PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let path = PathBuf::from("/tmp").join(format!(
        "dm-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
    let root = Fixture(path.canonicalize().unwrap());
    let mut value = config();
    for field in ["journal_dir", "workspace_root"] {
        let path = root.0.join(field);
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        value[field] = serde_json::json!(path);
    }
    for field in ["ca_cert", "client_cert", "client_key"] {
        let path = root.0.join(field);
        fs::write(&path, b"fixture only; no control connection is made").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        value[field] = serde_json::json!(path);
    }
    let runtime_path = root.0.join("docker.sock");
    let runtime = tokio::net::UnixListener::bind(&runtime_path).unwrap();
    value["docker_socket"] = serde_json::json!(runtime_path);
    let reserved = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reserved.local_addr().unwrap();
    drop(reserved);
    value["metrics_listen"] = serde_json::json!(address.to_string());
    let config = AgentConfig::decode(&serde_json::to_vec(&value).unwrap()).unwrap();
    let agent = tokio::spawn(dispatch_worker::agent::run_development(config));
    // Accept without replying to Docker's version request. This proves the real
    // agent startup branch keeps monitoring independent of runtime availability.
    let (pending, _) = tokio::time::timeout(Duration::from_secs(3), runtime.accept())
        .await
        .unwrap()
        .unwrap();
    let _ = rustls::crypto::ring::default_provider().install_default();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let response = client
        .get(format!("http://{address}/metrics"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert!(response
        .text()
        .await
        .unwrap()
        .contains("{operation=\"dataset_download\"} 0"));
    agent.abort();
    assert!(agent.await.unwrap_err().is_cancelled());
    assert!(client
        .get(format!("http://{address}/metrics"))
        .send()
        .await
        .is_err());
    drop(pending);
}
