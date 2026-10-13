use super::*;
use crate::control::{valid_etag, validate_part_grant, validate_part_request};
use dispatch_protocol::v1::{CompletedPart, GrantUploadPartRequest, UploadPart};
use std::io::SeekFrom;

fn range(declaration: &CreateUploadRequest, number: u32) -> Result<(u64, u64), TransferError> {
    validate_create(declaration).map_err(|_| TransferError::Configuration)?;
    if declaration.part_count < 2 || number == 0 || number > declaration.part_count {
        return Err(TransferError::Configuration);
    }
    let offset = u64::from(number - 1) * declaration.part_size_bytes;
    Ok((
        offset,
        declaration
            .part_size_bytes
            .min(declaration.size_bytes - offset),
    ))
}

async fn source(file: File, size: u64, offset: u64) -> Result<tokio::fs::File, TransferError> {
    let mut file = tokio::fs::File::from_std(file);
    let metadata = file
        .metadata()
        .await
        .map_err(|_| TransferError::Integrity)?;
    if !metadata.is_file() || metadata.len() != size {
        return Err(TransferError::Integrity);
    }
    file.seek(SeekFrom::Start(offset))
        .await
        .map_err(|_| TransferError::Integrity)?;
    Ok(file)
}

impl TransferClient {
    pub async fn hash_part(
        &self,
        declaration: &CreateUploadRequest,
        number: u32,
        file: File,
    ) -> Result<String, TransferError> {
        let (offset, mut remaining) = range(declaration, number)?;
        tokio::time::timeout(Duration::from_secs(30), async {
            let _permit = self
                .permits
                .acquire()
                .await
                .map_err(|_| TransferError::Configuration)?;
            let mut file = source(file, declaration.size_bytes, offset).await?;
            let mut hash = Context::new(&SHA256);
            let mut bytes = vec![0; 64 << 10];
            while remaining > 0 {
                let count = remaining.min(bytes.len() as u64) as usize;
                file.read_exact(&mut bytes[..count])
                    .await
                    .map_err(|_| TransferError::Integrity)?;
                hash.update(&bytes[..count]);
                remaining -= count as u64;
            }
            if file
                .metadata()
                .await
                .map_err(|_| TransferError::Integrity)?
                .len()
                != declaration.size_bytes
            {
                return Err(TransferError::Integrity);
            }
            Ok(hash
                .finish()
                .as_ref()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect())
        })
        .await
        .map_err(|_| TransferError::Deadline)?
    }

    pub async fn put_part(
        &self,
        declaration: &CreateUploadRequest,
        initialized: &CreateUploadResponse,
        request: &GrantUploadPartRequest,
        grant: &UploadPart,
        file: File,
    ) -> Result<CompletedPart, TransferError> {
        let (offset, size) = range(declaration, request.number)?;
        validate_grant(declaration, initialized).map_err(|_| TransferError::Grant)?;
        validate_part_request(request).map_err(|_| TransferError::Grant)?;
        validate_part_grant(request, grant).map_err(|_| TransferError::Grant)?;
        if request.upload_id != initialized.upload_id || request.authority != declaration.authority
        {
            return Err(TransferError::Grant);
        }
        let (url, headers) = self.destination(
            &initialized.object_key,
            size,
            &grant.url,
            &grant.required_headers,
        )?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| TransferError::Expired)?
            .as_millis();
        let remaining = (grant.expires_unix_ms as u128)
            .checked_sub(now)
            .filter(|n| *n > 0)
            .ok_or(TransferError::Expired)?;
        tokio::time::timeout(Duration::from_millis(remaining.min(30_000) as u64), async {
            let _permit = self
                .permits
                .acquire()
                .await
                .map_err(|_| TransferError::Configuration)?;
            let file = source(file, declaration.size_bytes, offset).await?;
            let verified = Arc::new(AtomicBool::new(false));
            let state = BodyState {
                file,
                remaining: size,
                hash: Context::new(&SHA256),
                expected: request.sha256.clone(),
                verified: verified.clone(),
                done: false,
                file_size: declaration.size_bytes,
                check_eof: request.number == declaration.part_count,
                metrics: self.metrics.clone(),
                operation: TransferOperation::MultipartPart,
            };
            // Hash the range again during PUT. Mutations after preparation must
            // never turn a saved part identity into different uploaded bytes.
            let body =
                reqwest::Body::wrap_stream(futures_util::stream::try_unfold(state, next_chunk));
            let response = self
                .client
                .put(url)
                .headers(headers)
                .body(body)
                .send()
                .await
                .map_err(|e| {
                    if e.is_timeout() {
                        TransferError::Deadline
                    } else {
                        TransferError::Transport
                    }
                })?;
            if !response.status().is_success() {
                return Err(TransferError::Status(response.status().as_u16()));
            }
            if !verified.load(Ordering::Acquire) {
                return Err(TransferError::Integrity);
            }
            let etags: Vec<_> = response.headers().get_all("etag").iter().collect();
            let etag = if etags.len() == 1 {
                etags[0].to_str().ok()
            } else {
                None
            }
            .filter(|value| valid_etag(value))
            .ok_or(TransferError::ETag)?;
            // Only bounded ETag evidence crosses into the journal. Response bodies
            // and headers containing capabilities are never retained or logged.
            Ok(CompletedPart {
                number: request.number,
                etag: etag.into(),
                sha256: request.sha256.clone(),
            })
        })
        .await
        .map_err(|_| TransferError::Deadline)?
    }
}
