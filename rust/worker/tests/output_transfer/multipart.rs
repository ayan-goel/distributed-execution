use super::*;
use dispatch_protocol::v1::{GrantUploadPartRequest, UploadPart};

fn hash(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn declaration() -> CreateUploadRequest {
    let mut r = request();
    r.size_bytes = (5 << 20) + 3;
    r.part_count = 2;
    r.part_size_bytes = 5 << 20;
    r
}

fn initialized() -> CreateUploadResponse {
    let mut g = grant("http://127.0.0.1:1");
    g.upload_url.clear();
    g.required_headers.clear();
    g.expires_unix_ms = 0;
    g.part_count = 2;
    g.part_size_bytes = 5 << 20;
    g
}

fn part_request(number: u32, bytes: &[u8]) -> GrantUploadPartRequest {
    GrantUploadPartRequest {
        authority: declaration().authority,
        upload_id: initialized().upload_id,
        number,
        sha256: hash(bytes),
    }
}

#[test]
fn multipart_policy_selects_only_above_a_bounded_threshold() {
    let client = TransferClient::with_multipart(true, 16 << 20, 8 << 20).unwrap();
    assert_eq!(client.part_size_for(0), 0);
    assert_eq!(client.part_size_for(16 << 20), 0);
    assert_eq!(client.part_size_for((16 << 20) + 1), 8 << 20);
    for (threshold, part) in [
        (0, 8 << 20),
        (16 << 20, 4 << 20),
        (16 << 20, 17 << 20),
        (65 << 20, 8 << 20),
    ] {
        assert!(TransferClient::with_multipart(true, threshold, part).is_err());
    }
}

#[tokio::test]
async fn multipart_streams_exact_ranges_and_returns_checksum_bound_etags() {
    let mut bytes = vec![b'a'; 5 << 20];
    bytes.extend_from_slice(b"end");
    let metrics = WorkerMetrics::default();
    let client = TransferClient::new(true)
        .unwrap()
        .with_metrics(metrics.clone());
    let mut sent = 0;
    for number in 1..=2 {
        let offset = (number - 1) as usize * (5 << 20);
        let part = bytes[offset..(offset + (5 << 20)).min(bytes.len())].to_vec();
        let part_len = part.len();
        assert_eq!(
            client
                .hash_part(&declaration(), number, file(&bytes))
                .await
                .unwrap(),
            hash(&part)
        );
        assert!(metrics
            .render()
            .contains(&format!("{{operation=\"multipart_part\"}} {sent}")));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let initial = initialized();
        let request = part_request(number, &part);
        let g = UploadPart {
            number,
            url: format!(
                "http://{}/bucket/{}?uploadId=backend&partNumber={number}",
                listener.local_addr().unwrap(),
                initial.object_key
            ),
            required_headers: [("Content-Length".into(), part.len().to_string())].into(),
            expires_unix_ms: grant("http://127.0.0.1").expires_unix_ms,
        };
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(stream.read_u8().await.unwrap());
                assert!(headers.len() < 8192);
            }
            let headers = String::from_utf8_lossy(&headers).to_lowercase();
            assert!(headers.contains(&format!("content-length: {}", part.len())));
            assert!(!headers.contains("authorization:"));
            let mut received = vec![0; part.len()];
            stream.read_exact(&mut received).await.unwrap();
            assert_eq!(received, part);
            stream.write_all(b"HTTP/1.1 200 OK\r\nETag: \"stored-part\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
        });
        let completed = client
            .put_part(&declaration(), &initial, &request, &g, file(&bytes))
            .await
            .unwrap();
        assert_eq!(completed.number, number);
        assert_eq!(completed.sha256, request.sha256);
        assert_eq!(completed.etag, "\"stored-part\"");
        server.await.unwrap();
        sent += part_len;
        assert!(metrics
            .render()
            .contains(&format!("{{operation=\"multipart_part\"}} {sent}")));
        assert!(metrics
            .render()
            .contains("{operation=\"artifact_upload\"} 0"));
    }
}

#[tokio::test]
async fn multipart_rejects_foreign_parts_invalid_ranges_and_missing_etags() {
    let client = TransferClient::new(true).unwrap();
    for number in [0, 3] {
        assert!(matches!(
            client.hash_part(&declaration(), number, file(b"end")).await,
            Err(TransferError::Configuration)
        ));
    }
    let initial = initialized();
    let mut request = part_request(2, b"end");
    let mut g = UploadPart {
        number: 2,
        url: format!("http://127.0.0.1:1/bucket/{}", initial.object_key),
        required_headers: [("Content-Length".into(), "3".into())].into(),
        expires_unix_ms: grant("http://127.0.0.1").expires_unix_ms,
    };
    request.upload_id = "00000000-0000-0000-0000-000000000009".into();
    assert!(matches!(
        client
            .put_part(&declaration(), &initial, &request, &g, file(b"end"))
            .await,
        Err(TransferError::Grant)
    ));
    request = part_request(2, b"end");
    g.number = 1;
    assert!(matches!(
        client
            .put_part(&declaration(), &initial, &request, &g, file(b"end"))
            .await,
        Err(TransferError::Grant)
    ));

    for header in ["", "ETag: a\r\nETag: b\r\n"] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        g.number = 2;
        g.url = format!(
            "http://{}/bucket/{}",
            listener.local_addr().unwrap(),
            initial.object_key
        );
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(stream.read_u8().await.unwrap());
            }
            let mut body = [0; 3];
            stream.read_exact(&mut body).await.unwrap();
            stream
                .write_all(
                    format!("HTTP/1.1 200 OK\r\n{header}Content-Length: 0\r\n\r\n").as_bytes(),
                )
                .await
                .unwrap();
        });
        let mut bytes = vec![b'a'; 5 << 20];
        bytes.extend_from_slice(b"end");
        assert!(matches!(
            client
                .put_part(&declaration(), &initial, &request, &g, file(&bytes))
                .await,
            Err(TransferError::ETag)
        ));
        server.await.unwrap();
    }
}

#[tokio::test]
async fn multipart_mutated_sources_and_expired_capabilities_never_return_evidence() {
    let client = TransferClient::new(true).unwrap();
    let initial = initialized();
    let request = part_request(2, b"end");
    for tail in [b"bad".as_slice(), b"en", b"end!"] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grant = UploadPart {
            number: 2,
            url: format!(
                "http://{}/bucket/{}",
                listener.local_addr().unwrap(),
                initial.object_key
            ),
            required_headers: [("Content-Length".into(), "3".into())].into(),
            expires_unix_ms: super::grant("http://127.0.0.1").expires_unix_ms,
        };
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = [0; 4096];
            let _ = stream.read(&mut bytes).await;
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nETag: forged\r\nContent-Length: 0\r\n\r\n")
                .await;
        });
        let mut bytes = vec![b'a'; 5 << 20];
        bytes.extend_from_slice(tail);
        assert!(matches!(
            client
                .put_part(&declaration(), &initial, &request, &grant, file(&bytes))
                .await,
            Err(TransferError::Integrity | TransferError::Transport)
        ));
        server.abort();
        let _ = server.await;
    }
    let expired = UploadPart {
        number: 2,
        url: format!("http://127.0.0.1:1/bucket/{}", initial.object_key),
        required_headers: [("Content-Length".into(), "3".into())].into(),
        expires_unix_ms: 1,
    };
    assert!(matches!(
        client
            .put_part(&declaration(), &initial, &request, &expired, file(b"end"))
            .await,
        Err(TransferError::Expired)
    ));
}
