//! Decodes Cursor checkpoint message data into canonical Messages.
use base64::{
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD},
    Engine,
};
use serde_json::{Map, Value};

use crate::{
    model::{
        CanonicalMessage, ContentPart, MessageContent, Origin, RecoveredToolRound, Role, ToolCall,
        ToolCallContent, ToolResultContent, ToolRoundAssistant, ToolRoundId,
    },
    store::BlobId,
    Error, Result,
};

use super::REPLAY_ENVELOPE_PREFIX;

pub fn decode(data: &[u8], internal_id: String) -> Result<CanonicalMessage> {
    let value: Value = serde_json::from_slice(data)?;
    let role = match required_string(&value, "role")? {
        "system" => Role::System,
        "user" => Role::User,
        "assistant" => Role::Assistant,
        "tool" => Role::Tool,
        role => {
            return Err(Error::Protocol(format!(
                "unknown Cursor message role: {role}"
            )))
        }
    };
    let wire_id = value
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let is_request_context = role == Role::User && wire_id.starts_with("request-context:");
    let is_prompt_context =
        is_request_context || role == Role::User && wire_id.starts_with("selected-context:");
    let origin = match role {
        Role::System => Origin::Prompt,
        Role::Assistant => Origin::Assistant,
        Role::Tool => Origin::Tool,
        Role::User if wire_id.starts_with("runtime:") => Origin::Runtime,
        Role::User if is_prompt_context => Origin::Prompt,
        Role::User => Origin::User,
    };
    let runtime_event_id = wire_id.strip_prefix("runtime:").map(str::to_string);
    let content = match role {
        Role::Assistant => decode_assistant(&value, &internal_id)?,
        Role::Tool => MessageContent::ToolResult(decode_tool_result(&value)?),
        _ => decode_text(&value)?,
    };
    let message_id = if runtime_event_id.is_some() || is_request_context {
        wire_id
    } else {
        internal_id
    };
    Ok(CanonicalMessage {
        message_id,
        role,
        origin,
        content,
        runtime_event_id,
    })
}

pub fn decode_pending(value: &str) -> Result<RecoveredToolRound> {
    let wire: Value = serde_json::from_str(value)?;
    let started_at_ms = wire
        .pointer("/providerOptions/cursor/pendingToolCallStartedAtMs")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            Error::Protocol("Cursor pending assistant is missing pendingToolCallStartedAtMs".into())
        })?;
    let internal_id = format!(
        "cursor-pending:{}",
        BlobId::digest(value.as_bytes()).to_base64()
    );
    let message = decode(value.as_bytes(), internal_id.clone())?;
    let MessageContent::Assistant {
        text,
        thinking,
        tool_round_id: _,
        replay_state,
        tool_calls,
    } = message.content
    else {
        return Err(Error::Protocol(
            "Cursor pending message is not an assistant message".into(),
        ));
    };
    if tool_calls.is_empty() {
        return Err(Error::Protocol(
            "Cursor resume contains a pending assistant without tool calls".into(),
        ));
    }
    let model_call_id = wire
        .pointer("/providerOptions/cursor/modelProviderMessageId")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or(&internal_id)
        .to_string();
    let calls = tool_calls
        .into_iter()
        .enumerate()
        .map(|(index, call)| {
            let argument_error = wire
                .pointer("/providerOptions/cursor/pendingToolExecutionContracts")
                .and_then(|contracts| contracts.get(&call.call_id))
                .and_then(|contract| contract.get("argumentError"))
                .and_then(Value::as_str)
                .map(str::to_string);
            Ok(ToolCall {
                index,
                call_id: call.call_id,
                model_call_id: model_call_id.clone(),
                name: call.name,
                arguments_text: serde_json::to_string(&call.arguments)?,
                arguments: call.arguments,
                argument_error,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecoveredToolRound {
        assistant: ToolRoundAssistant {
            text,
            thinking,
            model_call_id,
            replay_state,
        },
        calls,
        started_at_ms,
    })
}

fn decode_text(value: &Value) -> Result<MessageContent> {
    let content = value.get("content").unwrap_or(&Value::Null);
    if let Some(text) = content.as_str() {
        return Ok(MessageContent::Parts {
            parts: vec![ContentPart::Text { text: text.into() }],
        });
    }
    let parts = content
        .as_array()
        .ok_or_else(|| Error::Protocol("Cursor message content is not an array".into()))?
        .iter()
        .enumerate()
        .map(
            |(index, part)| match part.get("type").and_then(Value::as_str) {
                Some("text") => Ok(ContentPart::Text {
                    text: required_string(part, "text")?.into(),
                }),
                Some("image") => decode_image_part(part, index + 1),
                Some(kind) => Err(Error::Protocol(format!(
                    "unsupported Cursor message content part: {kind}"
                ))),
                None => Err(Error::Protocol(
                    "Cursor message content part is missing type".into(),
                )),
            },
        )
        .collect::<Result<Vec<_>>>()?;
    Ok(MessageContent::Parts { parts })
}

fn decode_assistant(value: &Value, internal_id: &str) -> Result<MessageContent> {
    let mut text = String::new();
    let mut thinking = String::new();
    let mut calls = Vec::new();
    let mut replay_state: Option<crate::model::ProviderReplayState> = None;
    for part in value
        .get("content")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        match part.get("type").and_then(Value::as_str) {
            Some("text") => {
                text.push_str(part.get("text").and_then(Value::as_str).unwrap_or_default())
            }
            Some("reasoning") => {
                thinking.push_str(part.get("text").and_then(Value::as_str).unwrap_or_default());
                if let Some(signature) = part.get("signature").and_then(Value::as_str) {
                    // Long or resumed conversations can hold several signed reasoning
                    // blocks in one assistant message. Keep one structured provider
                    // envelope (which holds the full replay items/blocks); plain
                    // cursor_opaque signatures are never replayed by providers, so
                    // any later signature must not displace an envelope.
                    let candidate = decode_replay_state(signature)?;
                    let keep_existing = match &replay_state {
                        None => false,
                        Some(state) => {
                            state.provider_kind != "cursor_opaque"
                                || candidate.provider_kind == "cursor_opaque"
                        }
                    };
                    if !keep_existing {
                        replay_state = Some(candidate);
                    }
                }
            }
            Some("tool-call") => calls.push(ToolCallContent {
                index: calls.len(),
                call_id: required_string(part, "toolCallId")?.into(),
                name: required_string(part, "toolName")?.into(),
                arguments: part.get("args").cloned().unwrap_or(Value::Null),
            }),
            _ => {}
        }
    }
    Ok(MessageContent::Assistant {
        text,
        thinking,
        tool_round_id: (!calls.is_empty())
            .then(|| ToolRoundId::new(format!("{internal_id}:tool-round"))),
        replay_state,
        tool_calls: calls,
    })
}

fn decode_replay_state(signature: &str) -> Result<crate::model::ProviderReplayState> {
    let Some(encoded) = signature.strip_prefix(REPLAY_ENVELOPE_PREFIX) else {
        return Ok(crate::model::ProviderReplayState {
            provider_kind: "cursor_opaque".into(),
            value: Value::String(signature.into()),
        });
    };
    let bytes = STANDARD.decode(encoded).map_err(|error| {
        Error::Protocol(format!(
            "invalid Cursor BYOK replay envelope base64: {error}"
        ))
    })?;
    serde_json::from_slice(&bytes)
        .map_err(|error| Error::Protocol(format!("invalid Cursor BYOK replay envelope: {error}")))
}

fn decode_tool_result(value: &Value) -> Result<ToolResultContent> {
    let part = value
        .get("content")
        .and_then(Value::as_array)
        .and_then(|parts| parts.first())
        .ok_or_else(|| Error::Protocol("Cursor tool message has no result part".into()))?;
    let mut provider_parts = Vec::new();
    let mut has_image = false;
    if let Some(items) = part.get("experimental_content").and_then(Value::as_array) {
        for (index, item) in items.iter().enumerate() {
            match item.get("type").and_then(Value::as_str) {
                Some("text") => provider_parts.push(ContentPart::Text {
                    text: item
                        .get("text")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .into(),
                }),
                Some("image") => {
                    provider_parts.push(decode_image_part(item, index + 1)?);
                    has_image = true;
                }
                _ => {}
            }
        }
    }
    if !has_image {
        // Text-only experimental_content carries nothing beyond `result`;
        // keeping provider_parts empty avoids changing existing tool messages.
        provider_parts.clear();
    }
    Ok(ToolResultContent {
        call_id: required_string(part, "toolCallId")?.into(),
        name: required_string(part, "toolName")?.into(),
        content: part
            .get("result")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .into(),
        is_error: part
            .get("isError")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        image: None,
        provider_parts,
    })
}

fn required_string<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    value
        .get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Protocol(format!("Cursor message is missing {name}")))
}

/// Inline image bytes as stored in a Cursor checkpoint message part.
struct RawImage {
    encoding: &'static str,
    data: Vec<u8>,
    mime_type: Option<String>,
}

/// Decodes an image content part in any of the shapes Cursor has written:
///
/// - `image` (or `data`) as `{"__type":"Uint8Array","hex":"..."}` (the
///   Cursor client's JSON serialization of an AI-SDK image part);
/// - a base64 data URL (`data:image/jpeg;base64,...`);
/// - a plain base64 string (the format this engine writes itself);
/// - a byte array (`{"__type":"Buffer","data":[...]}` or a bare number array).
///
/// Failure is reported as [`Error::Attachment`] with the part number and
/// encoding kind so prepare can log it without exposing image bytes.
fn decode_image_part(part: &Value, part_number: usize) -> Result<ContentPart> {
    let payload = match part.get("image") {
        Some(value) if !value.is_null() => value,
        _ => match part.get("data") {
            Some(value) if !value.is_null() => value,
            _ => {
                return Err(image_attachment_error(
                    part_number,
                    "missing",
                    format!("image payload is missing (fields: {})", field_names(part)),
                ))
            }
        },
    };
    let raw = match payload {
        Value::String(text) => decode_image_string(text, part_number)?,
        Value::Object(object) => decode_image_object(object, part_number)?,
        Value::Array(items) => RawImage {
            encoding: "byte_array",
            data: decode_byte_array(items).ok_or_else(|| {
                image_attachment_error(
                    part_number,
                    "byte_array",
                    "byte array contains a value outside 0-255",
                )
            })?,
            mime_type: None,
        },
        Value::Null => {
            return Err(image_attachment_error(
                part_number,
                "null_value",
                "image payload is null",
            ))
        }
        _ => {
            return Err(image_attachment_error(
                part_number,
                "unsupported_value",
                format!(
                    "image payload has unsupported JSON type (fields: {})",
                    field_names(part)
                ),
            ))
        }
    };
    let mime_type = resolve_image_mime(part, raw.mime_type, part_number, raw.encoding)?;
    if raw.data.is_empty() {
        return Err(image_attachment_error(
            part_number,
            raw.encoding,
            "image payload is empty",
        ));
    }
    Ok(ContentPart::Image {
        mime_type,
        data: raw.data,
    })
}

fn decode_image_string(text: &str, part_number: usize) -> Result<RawImage> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(image_attachment_error(
            part_number,
            "empty_string",
            "image payload is empty",
        ));
    }
    if let Some(data_url) = trimmed
        .get(..5)
        .filter(|prefix| prefix.eq_ignore_ascii_case("data:"))
        .map(|_| &trimmed[5..])
    {
        let (meta, encoded) = data_url.split_once(',').ok_or_else(|| {
            image_attachment_error(part_number, "data_url", "data URL has no comma separator")
        })?;
        let mut tokens = meta.split(';');
        let mime = tokens.next().unwrap_or_default().trim();
        let is_base64 = tokens.any(|token| token.trim().eq_ignore_ascii_case("base64"));
        if !is_base64 {
            return Err(image_attachment_error(
                part_number,
                "data_url",
                "data URL is not base64-encoded",
            ));
        }
        let data = decode_base64_lenient(encoded).ok_or_else(|| {
            image_attachment_error(part_number, "data_url", "invalid base64 in image data URL")
        })?;
        return Ok(RawImage {
            encoding: "data_url",
            data,
            mime_type: (!mime.is_empty()).then(|| mime.to_owned()),
        });
    }
    let data = decode_base64_lenient(trimmed).ok_or_else(|| {
        image_attachment_error(part_number, "base64_string", "invalid base64 image payload")
    })?;
    Ok(RawImage {
        encoding: "base64_string",
        data,
        mime_type: None,
    })
}

fn decode_image_object(object: &Map<String, Value>, part_number: usize) -> Result<RawImage> {
    if let Some(hex) = object.get("hex").and_then(Value::as_str) {
        let data = decode_hex(hex).ok_or_else(|| {
            image_attachment_error(
                part_number,
                "uint8array_hex",
                "invalid hexadecimal image payload",
            )
        })?;
        return Ok(RawImage {
            encoding: "uint8array_hex",
            data,
            mime_type: None,
        });
    }
    if let Some(value) = object.get("data") {
        match value {
            Value::Array(items) => {
                let data = decode_byte_array(items).ok_or_else(|| {
                    image_attachment_error(
                        part_number,
                        "byte_array",
                        "byte array contains a value outside 0-255",
                    )
                })?;
                return Ok(RawImage {
                    encoding: "byte_array",
                    data,
                    mime_type: None,
                });
            }
            Value::String(text) => return decode_image_string(text, part_number),
            _ => {}
        }
    }
    if let Some(text) = object.get("base64").and_then(Value::as_str) {
        let data = decode_base64_lenient(text).ok_or_else(|| {
            image_attachment_error(part_number, "base64_string", "invalid base64 image payload")
        })?;
        return Ok(RawImage {
            encoding: "base64_string",
            data,
            mime_type: None,
        });
    }
    Err(image_attachment_error(
        part_number,
        "object_unknown",
        format!(
            "unsupported image object fields: {}",
            field_names_of(object)
        ),
    ))
}

fn resolve_image_mime(
    part: &Value,
    payload_mime: Option<String>,
    part_number: usize,
    encoding: &'static str,
) -> Result<String> {
    let explicit = part
        .get("mimeType")
        .or_else(|| part.get("mediaType"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let mime_type = explicit.or(payload_mime).ok_or_else(|| {
        image_attachment_error(
            part_number,
            encoding,
            format!("image MIME type is missing (fields: {})", field_names(part)),
        )
    })?;
    if !mime_type
        .get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("image/"))
        || mime_type.len() == "image/".len()
    {
        return Err(image_attachment_error(
            part_number,
            encoding,
            format!("invalid image MIME type: {mime_type}"),
        ));
    }
    Ok(mime_type)
}

fn decode_base64_lenient(value: &str) -> Option<Vec<u8>> {
    let compact: String = value
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect();
    if compact.is_empty() {
        return None;
    }
    [STANDARD, URL_SAFE, STANDARD_NO_PAD, URL_SAFE_NO_PAD]
        .iter()
        .find_map(|engine| engine.decode(compact.as_bytes()).ok())
}

fn decode_hex(value: &str) -> Option<Vec<u8>> {
    let compact: String = value
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect();
    if !compact.len().is_multiple_of(2) {
        return None;
    }
    let mut bytes = Vec::with_capacity(compact.len() / 2);
    let raw = compact.as_bytes();
    for pair in raw.as_chunks::<2>().0 {
        let high = hex_digit(pair[0])?;
        let low = hex_digit(pair[1])?;
        bytes.push((high << 4) | low);
    }
    Some(bytes)
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn decode_byte_array(items: &[Value]) -> Option<Vec<u8>> {
    items
        .iter()
        .map(|item| item.as_u64().and_then(|value| u8::try_from(value).ok()))
        .collect()
}

fn field_names(value: &Value) -> String {
    match value.as_object() {
        Some(object) => field_names_of(object),
        None => "none".into(),
    }
}

fn field_names_of(object: &Map<String, Value>) -> String {
    object.keys().cloned().collect::<Vec<_>>().join(",")
}

fn image_attachment_error(
    part_number: usize,
    encoding: &'static str,
    detail: impl Into<String>,
) -> Error {
    Error::Attachment {
        message: format!(
            "image part #{part_number} ({encoding}) cannot be decoded: {}",
            detail.into()
        ),
        part_index: Some(part_number),
        image_encoding: Some(encoding),
    }
}

#[cfg(test)]
mod reasoning_signature_tests {
    use super::*;
    use serde_json::json;

    fn envelope_signature(provider_kind: &str) -> String {
        let envelope = json!({
            "provider_kind": provider_kind,
            "value": {"items": [{"type": "reasoning", "id": "rs_1"}]}
        });
        format!(
            "{}{}",
            REPLAY_ENVELOPE_PREFIX,
            STANDARD.encode(serde_json::to_vec(&envelope).unwrap())
        )
    }

    fn decode_parts(content: Value) -> MessageContent {
        let value = json!({"content": content});
        decode_assistant(&value, "internal").expect("multiple signatures are accepted")
    }

    #[test]
    fn multiple_opaque_signatures_are_accepted() {
        let decoded = decode_parts(json!([
            {"type": "reasoning", "text": "first", "signature": "opaque-1"},
            {"type": "reasoning", "text": "second", "signature": "opaque-2"},
            {"type": "text", "text": "done"}
        ]));
        if let MessageContent::Assistant {
            thinking,
            replay_state,
            ..
        } = decoded
        {
            assert_eq!(thinking, "firstsecond");
            let state = replay_state.expect("one opaque state is kept");
            assert_eq!(state.provider_kind, "cursor_opaque");
            assert_eq!(state.value, Value::String("opaque-1".into()));
        } else {
            panic!("assistant content expected");
        }
    }

    #[test]
    fn structured_envelope_is_not_replaced_by_later_opaque_signature() {
        let signature = envelope_signature("openai_responses");
        let decoded = decode_parts(json!([
            {"type": "reasoning", "text": "one", "signature": signature},
            {"type": "reasoning", "text": "two", "signature": "opaque-2"}
        ]));
        if let MessageContent::Assistant { replay_state, .. } = decoded {
            let state = replay_state.expect("envelope retained");
            assert_eq!(state.provider_kind, "openai_responses");
            assert!(state.value.get("items").is_some());
        } else {
            panic!("assistant content expected");
        }
    }

    #[test]
    fn structured_envelope_replaces_earlier_opaque_signature() {
        let signature = envelope_signature("anthropic");
        let decoded = decode_parts(json!([
            {"type": "reasoning", "text": "one", "signature": "opaque-1"},
            {"type": "reasoning", "text": "two", "signature": signature}
        ]));
        if let MessageContent::Assistant { replay_state, .. } = decoded {
            assert_eq!(
                replay_state.expect("envelope kept").provider_kind,
                "anthropic"
            );
        } else {
            panic!("assistant content expected");
        }
    }
}
