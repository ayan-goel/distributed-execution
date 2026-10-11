use super::*;
use crate::journal::OutputUpload;
use dispatch_protocol::v1::FinalizeUploadRequest;

pub(super) async fn deliver_parts(
    journal: &AsyncJournal,
    client: &mut ControlClient,
    transfers: &TransferClient,
    attempt_id: &str,
    upload: &OutputUpload,
    source: Option<File>,
) -> Result<FinalizeUploadRequest, UploadError> {
    let declaration = upload.declaration();
    let complete = upload.parts().len() == declaration.part_count as usize
        && upload.parts().iter().all(|part| !part.etag.is_empty());
    if !complete {
        let source = source.ok_or(UploadError::MissingSource)?;
        let initialized = client.create_upload(declaration).await?;
        journal
            .record_output_grant(declaration.clone(), initialized.clone())
            .await?;
        // Parts are sequential, with the shared transfer permits bounding work
        // across outputs. Cloned descriptors share a cursor and are never read
        // concurrently; cancellation drops the current hash, grant, or PUT future.
        for number in 1..=declaration.part_count {
            if upload
                .parts()
                .iter()
                .any(|part| part.number == number && !part.etag.is_empty())
            {
                continue;
            }
            let clone_source = || source.try_clone().map_err(|_| TransferError::Integrity);
            let sha256 = transfers
                .hash_part(declaration, number, clone_source()?)
                .await?;
            let request = journal
                .prepare_output_part(
                    attempt_id.to_owned(),
                    declaration.request_id.clone(),
                    number,
                    sha256,
                )
                .await?;
            let grant = client.grant_upload_part(&request).await?;
            let completed = transfers
                .put_part(declaration, &initialized, &request, &grant, clone_source()?)
                .await?;
            journal.record_output_part(request, completed.etag).await?;
        }
    }
    // After all ETags are durable, completion needs no local bytes. A lost reply
    // retries only this sealed request and the coordinator's exact version.
    Ok(journal
        .prepare_multipart_finalization(attempt_id.to_owned(), declaration.request_id.clone())
        .await?)
}
