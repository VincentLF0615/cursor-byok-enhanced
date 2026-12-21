//! Resolves and persists images and blobs referenced by Cursor inputs.
//!
//! Every lookup in the prepare path writes structured diagnostics (message id,
//! image index, reference kind, lookup result, timeout) without logging image
//! bytes, so a missing client payload can be told apart from a bridge lookup
//! that failed after the client supplied a Blob reference.
use crate::{
    cursor::{protocol::proto::agent::v1 as pb, services::blob_sync::BlobSynchronizer},
    model::ContentPart,
    store::BlobId,
    Error, Result,
};

pub async fn parts(
    message: &pb::UserMessage,
    text: String,
    blobs: &BlobSynchronizer,
) -> Result<Vec<ContentPart>> {
    let mut parts = vec![ContentPart::Text { text }];
    let message_id = message.message_id.as_str();
    if let Some(context) = &message.selected_context {
        for (index, image) in context.selected_images.iter().enumerate() {
            let image_index = index + 1;
            let mime_type = image_mime_type(message_id, image_index, image)?;
            let data = image_data(message_id, image_index, &mime_type, image, blobs).await?;
            parts.push(ContentPart::Image { mime_type, data });
        }
    }
    Ok(parts)
}

fn image_mime_type(
    message_id: &str,
    image_index: usize,
    image: &pb::SelectedImage,
) -> Result<String> {
    let mime_type = image.mime_type.trim();
    if !mime_type.starts_with("image/") || mime_type.len() == "image/".len() {
        tracing::error!(
            message_id,
            image_index,
            image_reference = "invalid_mime",
            lookup_result = "invalid_mime",
            mime_type = %image.mime_type,
            "Cursor selected image has an invalid MIME type"
        );
        return Err(Error::Protocol(format!(
            "Cursor selected image #{image_index} in message {message_id} has invalid MIME type: {}",
            image.mime_type
        )));
    }
    Ok(mime_type.into())
}

async fn image_data(
    message_id: &str,
    image_index: usize,
    mime_type: &str,
    image: &pb::SelectedImage,
    blobs: &BlobSynchronizer,
) -> Result<Vec<u8>> {
    use pb::selected_image::DataOrBlobId;

    let (reference, data) = match image.data_or_blob_id.as_ref() {
        Some(DataOrBlobId::Data(data)) => ("data", data.clone()),
        Some(DataOrBlobId::BlobId(raw_id)) => {
            let id = blob_id(message_id, image_index, "blob_id", raw_id)?;
            let data = resolve_blob(message_id, image_index, "blob_id", &id, blobs).await?;
            ("blob_id", data)
        }
        Some(DataOrBlobId::BlobIdWithData(value)) => {
            let id = blob_id(message_id, image_index, "blob_id_with_data", &value.blob_id)?;
            if value.data.is_empty() {
                let data =
                    resolve_blob(message_id, image_index, "blob_id_with_data", &id, blobs).await?;
                ("blob_id_with_data", data)
            } else {
                blobs
                    .cache_received(&id, &value.data)
                    .await
                    .map_err(|error| {
                        tracing::error!(
                            message_id,
                            image_index,
                            image_reference = "blob_id_with_data",
                            lookup_result = "decode_failed",
                            mime_type,
                            blob_id = %id.to_base64(),
                            %error,
                            "Cursor selected image Blob failed to cache"
                        );
                        error
                    })?;
                ("blob_id_with_data", value.data.clone())
            }
        }
        None => {
            tracing::error!(
                message_id,
                image_index,
                image_reference = "missing",
                lookup_result = "client_omitted",
                mime_type,
                "Cursor selected image has no payload"
            );
            return Err(Error::Protocol(format!(
                "Cursor selected image #{image_index} in message {message_id} has no image payload (data_or_blob_id is missing): the client did not provide the image. Re-attach or remove the image and retry."
            )));
        }
    };
    if data.is_empty() {
        tracing::error!(
            message_id,
            image_index,
            image_reference = reference,
            lookup_result = "empty",
            mime_type,
            "Cursor selected image payload is empty"
        );
        return Err(Error::Protocol(format!(
            "Cursor selected image #{image_index} in message {message_id} has empty image data."
        )));
    }
    Ok(data)
}

fn blob_id(
    message_id: &str,
    image_index: usize,
    reference: &'static str,
    raw_id: &[u8],
) -> Result<BlobId> {
    BlobId::from_bytes(raw_id).map_err(|error| {
        tracing::error!(
            message_id,
            image_index,
            image_reference = reference,
            lookup_result = "decode_failed",
            %error,
            "Cursor selected image has an invalid Blob reference"
        );
        error
    })
}

async fn resolve_blob(
    message_id: &str,
    image_index: usize,
    reference: &'static str,
    id: &BlobId,
    blobs: &BlobSynchronizer,
) -> Result<Vec<u8>> {
    match blobs.get_with_retry(id).await {
        Ok(Some(data)) => {
            tracing::debug!(
                message_id,
                image_index,
                image_reference = reference,
                lookup_result = "found",
                blob_id = %id.to_base64(),
                "resolved Cursor selected image Blob"
            );
            Ok(data)
        }
        Ok(None) => {
            tracing::error!(
                message_id,
                image_index,
                image_reference = reference,
                lookup_result = "client_missing",
                blob_id = %id.to_base64(),
                "Cursor selected image Blob is missing"
            );
            Err(Error::Protocol(format!(
                "Cursor selected image #{image_index} in message {message_id} (Blob {}) is unavailable: Cursor returned no data after repeated lookups. Re-attach or remove the image and retry.",
                id.to_base64()
            )))
        }
        Err(error) => {
            match &error {
                Error::BlobTimeout { timeout_ms, .. } => {
                    tracing::error!(
                        message_id,
                        image_index,
                        image_reference = reference,
                        lookup_result = "timeout",
                        timeout_ms,
                        blob_id = %id.to_base64(),
                        %error,
                        "Cursor selected image Blob lookup timed out"
                    );
                }
                _ => {
                    tracing::error!(
                        message_id,
                        image_index,
                        image_reference = reference,
                        lookup_result = "client_error",
                        blob_id = %id.to_base64(),
                        %error,
                        "Cursor selected image Blob lookup failed"
                    );
                }
            }
            Err(error)
        }
    }
}
