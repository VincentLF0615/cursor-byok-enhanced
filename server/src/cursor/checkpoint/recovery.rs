//! Restores Conversation Messages and pending Tool state from a checkpoint.
use crate::{
    cursor::{checkpoint::messages, protocol::proto::agent::v1 as pb},
    model::{CanonicalMessage, ContentPart, MessageContent},
    store::BlobId,
    Error, Result,
};

use super::CheckpointBuilder;

impl CheckpointBuilder {
    pub async fn import_prefetched(&self, blobs: &[pb::PreFetchedBlob]) -> Result<()> {
        for blob in blobs {
            let expected = BlobId::from_bytes(&blob.id)?;
            let actual = self.store.put_blob(&blob.value, &[]).await?;
            if expected != actual {
                return Err(Error::Protocol(format!(
                    "prefetched Blob hash mismatch: {}",
                    expected.to_base64()
                )));
            }
        }
        Ok(())
    }

    pub async fn hydrate_messages(
        &self,
        state: Option<&pb::ConversationStateStructure>,
    ) -> Result<Vec<CanonicalMessage>> {
        let mut messages = Vec::new();
        let Some(state) = state else {
            return Ok(messages);
        };
        let mut image_count = 0usize;
        for (ordinal, raw_id) in state.root_prompt_messages_json.iter().enumerate() {
            // 1-based for logs/errors; the blob's internal message id keeps the 0-based ordinal.
            let message_number = ordinal + 1;
            let id = BlobId::from_bytes(raw_id)?;
            let data = match self.sync.get_with_retry(&id).await {
                Ok(Some(data)) => data,
                Ok(None) => {
                    tracing::error!(
                        root_message_index = message_number,
                        blob_id = %id.to_base64(),
                        lookup_result = "client_missing",
                        "Cursor historical root message Blob is unavailable"
                    );
                    return Err(Error::Attachment {
                        message: format!(
                            "Cursor historical root message #{message_number} (Blob {}) is unavailable: Cursor returned no data after repeated lookups. Reopen or re-sync the conversation, or remove the affected attachment.",
                            id.to_base64()
                        ),
                        part_index: None,
                        image_encoding: None,
                    });
                }
                Err(error) => {
                    match &error {
                        Error::BlobTimeout { timeout_ms, .. } => {
                            tracing::error!(
                                root_message_index = message_number,
                                blob_id = %id.to_base64(),
                                lookup_result = "timeout",
                                timeout_ms,
                                %error,
                                "Cursor historical root message Blob lookup timed out"
                            );
                        }
                        Error::Cancelled => {
                            tracing::warn!(
                                root_message_index = message_number,
                                blob_id = %id.to_base64(),
                                lookup_result = "cancelled",
                                "Cursor historical root message Blob lookup cancelled"
                            );
                        }
                        _ => {
                            tracing::error!(
                                root_message_index = message_number,
                                blob_id = %id.to_base64(),
                                lookup_result = "client_error",
                                %error,
                                "Cursor historical root message Blob lookup failed"
                            );
                        }
                    }
                    return Err(error);
                }
            };
            let decoded = messages::decode(&data, format!("cursor-root:{}:{ordinal}", id.to_base64()))
                .map_err(|error| {
                    match error {
                        Error::Attachment {
                            message,
                            part_index,
                            image_encoding,
                        } => {
                            tracing::error!(
                                root_message_index = message_number,
                                blob_id = %id.to_base64(),
                                part_index = part_index.unwrap_or_default(),
                                image_encoding = image_encoding.unwrap_or(""),
                                lookup_result = "decode_failed",
                                error = %message,
                                "failed to decode Cursor historical root message image"
                            );
                            Error::Attachment {
                                message: format!(
                                    "Cursor historical root message #{message_number} (Blob {}): {message}. Edit or remove the affected attachment in the conversation and retry.",
                                    id.to_base64()
                                ),
                                part_index,
                                image_encoding,
                            }
                        }
                        Error::Protocol(message) => {
                            tracing::error!(
                                root_message_index = message_number,
                                blob_id = %id.to_base64(),
                                lookup_result = "decode_failed",
                                error = %message,
                                "failed to decode Cursor historical root message"
                            );
                            Error::Protocol(format!(
                                "Cursor root message #{message_number} (Blob {}): {message}",
                                id.to_base64()
                            ))
                        }
                        other => other,
                    }
                })?;
            image_count += message_image_count(&decoded);
            messages.push(decoded);
        }
        if image_count > 0 {
            tracing::info!(
                root_messages = messages.len(),
                image_parts = image_count,
                "hydrated Cursor historical root messages with images"
            );
        }
        Ok(messages)
    }
}

fn message_image_count(message: &CanonicalMessage) -> usize {
    match &message.content {
        MessageContent::Parts { parts } => parts
            .iter()
            .filter(|part| matches!(part, ContentPart::Image { .. }))
            .count(),
        MessageContent::ToolResult(result) => result
            .provider_parts
            .iter()
            .filter(|part| matches!(part, ContentPart::Image { .. }))
            .count(),
        MessageContent::Assistant { .. } => 0,
    }
}
