//! Verifies stable checkpoint Message encoding and recovery behavior.
use std::collections::HashSet;

use serde_json::{json, Value};

use crate::model::{
    project_messages, CanonicalMessage, ContentPart, MessageContent, ProjectedContent,
    ProjectedMessage, ProviderReplayState, Role, ToolCall, ToolResultContent, ToolRoundAssistant,
};

use super::{
    decode, decode_pending,
    encode::{stable_messages, wire_message},
    staged_tool_round,
};

#[test]
fn pending_tool_round_is_one_complete_assistant_message_and_round_trips() {
    let replay_state = ProviderReplayState {
        provider_kind: "anthropic".into(),
        value: json!({"blocks":[{"type":"thinking","thinking":"why","signature":"sig"}]}),
    };
    let assistant = ToolRoundAssistant {
        text: "before tools".into(),
        thinking: "why".into(),
        model_call_id: "model-call".into(),
        replay_state: Some(replay_state.clone()),
    };
    let calls = vec![
        ToolCall {
            index: 0,
            call_id: "a".into(),
            model_call_id: "model-call".into(),
            name: "Read".into(),
            arguments_text: r#"{"path":"/a"}"#.into(),
            arguments: json!({"path":"/a"}),
            argument_error: Some("Read arguments are not valid JSON".into()),
        },
        ToolCall {
            index: 1,
            call_id: "b".into(),
            model_call_id: "model-call".into(),
            name: "Grep".into(),
            arguments_text: r#"{"pattern":"x"}"#.into(),
            arguments: json!({"pattern":"x"}),
            argument_error: None,
        },
    ];
    let pending = staged_tool_round(
        &assistant,
        &calls,
        "claude",
        &["Read".into(), "Grep".into()],
        &HashSet::new(),
        42,
    )
    .unwrap();
    let wire: Value = serde_json::from_str(&pending).unwrap();
    assert_eq!(wire["id"], "1");
    assert_eq!(
        wire["providerOptions"]["cursor"]["pendingToolExecutionContracts"]["a"]["toolIdentifier"],
        "READ"
    );
    assert_eq!(
        wire["providerOptions"]["cursor"]["pendingToolExecutionContracts"]["a"]["argumentError"],
        "Read arguments are not valid JSON"
    );
    assert_eq!(wire["role"], "assistant");
    assert_eq!(
        wire["providerOptions"]["cursor"]["pendingToolExecutionContracts"]
            .as_object()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        wire["content"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|part| part["type"] == "tool-call")
            .count(),
        2
    );

    let recovered = decode_pending(&pending).unwrap();
    assert_eq!(recovered.assistant.replay_state, Some(replay_state));
    assert_eq!(recovered.calls.len(), 2);
    assert_eq!(recovered.calls[0].call_id, "a");
    assert_eq!(
        recovered.calls[0].argument_error.as_deref(),
        Some("Read arguments are not valid JSON")
    );
    assert_eq!(recovered.calls[1].call_id, "b");
}

#[test]
fn cursor_wire_ids_are_projection_metadata_not_internal_message_ids() {
    let assistant = ProjectedMessage {
        message_id: "internal-assistant-id".into(),
        role: Role::Assistant,
        content: ProjectedContent::Assistant {
            text: "done".into(),
            thinking: String::new(),
            replay_state: None,
            calls: Vec::new(),
        },
    };
    let result = ProjectedMessage {
        message_id: "internal-result-id".into(),
        role: Role::Tool,
        content: ProjectedContent::ToolResult(ToolResultContent {
            call_id: "call-1".into(),
            name: "Read".into(),
            content: "ok".into(),
            is_error: false,
            image: None,
            provider_parts: Vec::new(),
        }),
    };

    assert_eq!(wire_message(&assistant, "model", None).unwrap()["id"], "1");
    assert_eq!(
        wire_message(&result, "model", None).unwrap()["id"],
        "call-1"
    );
}

#[test]
fn runtime_wire_identity_survives_checkpoint_hydration() {
    let wire = json!({
        "role": "user",
        "id": "runtime:subagent-completed:child-id",
        "content": "child completed",
    });
    let message = decode(
        serde_json::to_vec(&wire).unwrap().as_slice(),
        "cursor-root:blob-id:19".into(),
    )
    .unwrap();

    assert_eq!(message.message_id, "runtime:subagent-completed:child-id");
    assert_eq!(
        message.runtime_event_id.as_deref(),
        Some("subagent-completed:child-id")
    );
}

#[test]
fn request_context_identity_survives_checkpoint_hydration() {
    let wire = json!({
        "role": "user",
        "id": "request-context:digest",
        "content": "<rules>current rules</rules>",
    });
    let message = decode(
        serde_json::to_vec(&wire).unwrap().as_slice(),
        "cursor-root:blob-id:20".into(),
    )
    .unwrap();

    assert_eq!(message.message_id, "request-context:digest");
    assert_eq!(message.origin, crate::model::Origin::Prompt);
}

#[test]
fn cursor_user_image_uses_image_field() {
    let wire = json!({
        "role": "user",
        "id": "user-image",
        "content": [
            {"type":"text", "text":"look"},
            {"type":"image", "image":"AQID", "mimeType":"image/png"},
        ],
    });
    let message = decode(
        serde_json::to_vec(&wire).unwrap().as_slice(),
        "cursor-root:user-image".into(),
    )
    .unwrap();
    assert!(matches!(
        &message.content,
        MessageContent::Parts { parts }
            if parts[1] == ContentPart::Image {
                mime_type: "image/png".into(),
                data: vec![1, 2, 3],
            }
    ));

    let projected = project_messages(&[message]).unwrap();
    let encoded = wire_message(&projected[0], "model", None).unwrap();
    assert_eq!(encoded["content"][1]["image"], "AQID");
    assert!(encoded["content"][1].get("data").is_none());
}

#[test]
fn repeated_cursor_wire_ids_do_not_merge_distinct_tool_rounds() {
    fn assistant(call_id: &str, internal_id: &str) -> CanonicalMessage {
        let wire = json!({
            "role": "assistant",
            "id": "1",
            "content": [{
                "type": "tool-call",
                "toolCallId": call_id,
                "toolName": "Read",
                "args": {"path": format!("/{call_id}")},
            }],
        });
        decode(
            serde_json::to_vec(&wire).unwrap().as_slice(),
            internal_id.into(),
        )
        .unwrap()
    }
    fn result(call_id: &str, internal_id: &str) -> CanonicalMessage {
        let wire = json!({
            "role": "tool",
            "id": call_id,
            "content": [{
                "type": "tool-result",
                "toolCallId": call_id,
                "toolName": "Read",
                "result": "ok",
            }],
        });
        decode(
            serde_json::to_vec(&wire).unwrap().as_slice(),
            internal_id.into(),
        )
        .unwrap()
    }

    let messages = vec![
        assistant("a", "cursor-root:a"),
        result("a", "cursor-root:a-result"),
        assistant("b", "cursor-root:b"),
        result("b", "cursor-root:b-result"),
    ];
    assert_ne!(messages[0].message_id, messages[2].message_id);
    let projected = project_messages(&messages).unwrap();
    assert_eq!(projected.len(), 4);
    assert!(matches!(
        &projected[0].content,
        ProjectedContent::Assistant { calls, .. } if calls[0].call_id == "a"
    ));
    assert!(matches!(
        &projected[2].content,
        ProjectedContent::Assistant { calls, .. } if calls[0].call_id == "b"
    ));
}

#[test]
fn opaque_cursor_reasoning_signature_round_trips_without_decoding() {
    let signature = "opaque-url-safe_signature-value";
    let wire = json!({
        "role": "assistant",
        "id": "1",
        "content": [{"type":"reasoning", "text":"", "signature":signature}],
    });
    let message = decode(
        serde_json::to_vec(&wire).unwrap().as_slice(),
        "cursor-root:opaque".into(),
    )
    .unwrap();
    let MessageContent::Assistant { replay_state, .. } = &message.content else {
        panic!("expected assistant");
    };
    assert_eq!(
        replay_state.as_ref().unwrap().provider_kind,
        "cursor_opaque"
    );
    let projected = project_messages(&[message]).unwrap();
    let encoded = wire_message(&projected[0], "model", None).unwrap();
    assert_eq!(encoded["content"][0]["signature"], signature);
}

#[test]
fn system_root_encodes_content_as_string_and_round_trips() {
    let wire = stable_messages("You are a coding assistant.", &[], "model").unwrap();
    assert_eq!(wire.len(), 1);
    let encoded: Value = serde_json::from_slice(&wire[0]).unwrap();
    assert_eq!(encoded["role"], "system");
    assert_eq!(encoded["id"], "system");
    assert_eq!(
        encoded["content"],
        Value::String("You are a coding assistant.".into())
    );
    assert!(encoded["content"].is_string());

    let decoded = decode(&wire[0], "cursor-root:system".into()).unwrap();
    assert_eq!(decoded.role, Role::System);
    let MessageContent::Parts { parts } = &decoded.content else {
        panic!("expected system message parts");
    };
    assert_eq!(
        parts,
        &vec![ContentPart::Text {
            text: "You are a coding assistant.".into(),
        }]
    );
}

#[test]
fn legacy_array_system_root_still_decodes() {
    let wire = json!({
        "role": "system",
        "id": "system",
        "content": [{"type": "text", "text": "legacy instructions"}],
    });
    let decoded = decode(
        serde_json::to_vec(&wire).unwrap().as_slice(),
        "cursor-root:legacy-system".into(),
    )
    .unwrap();
    assert_eq!(decoded.role, Role::System);
    assert!(matches!(
        &decoded.content,
        MessageContent::Parts { parts }
            if parts == &vec![ContentPart::Text {
                text: "legacy instructions".into(),
            }]
    ));
}

#[test]
fn system_message_rejects_non_text_content() {
    let message = ProjectedMessage {
        message_id: "system".into(),
        role: Role::System,
        content: ProjectedContent::Parts(vec![ContentPart::Image {
            mime_type: "image/png".into(),
            data: vec![1, 2, 3],
        }]),
    };
    let error = wire_message(&message, "model", None).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Cursor system message must be one text part"),
        "unexpected error: {error}"
    );
}

fn decoded_parts(wire: Value) -> Vec<ContentPart> {
    let message = decode(
        serde_json::to_vec(&wire).unwrap().as_slice(),
        "cursor-root:image-test".into(),
    )
    .unwrap();
    let MessageContent::Parts { parts } = message.content else {
        panic!("expected textual parts");
    };
    parts
}

#[test]
fn cursor_user_image_accepts_uint8array_hex_object() {
    // Cursor desktop serializes AI-SDK image bytes as a JSON Uint8Array
    // (issue #48: `image` object made the decoder report "missing image").
    let parts = decoded_parts(json!({
        "role": "user",
        "id": "user-image",
        "content": [
            {"type":"image", "image":{"__type":"Uint8Array","hex":"010203"}, "mimeType":"image/jpeg"},
            {"type":"text", "text":"look"},
        ],
    }));
    assert_eq!(
        parts,
        vec![
            ContentPart::Image {
                mime_type: "image/jpeg".into(),
                data: vec![1, 2, 3],
            },
            ContentPart::Text {
                text: "look".into(),
            },
        ]
    );

    // Bare `hex` objects and uppercase hex are accepted as well.
    let parts = decoded_parts(json!({
        "role": "user",
        "id": "user-image-2",
        "content": [{"type":"image", "image":{"hex":"0A0b"}, "mediaType":"image/webp"}],
    }));
    assert_eq!(
        parts,
        vec![ContentPart::Image {
            mime_type: "image/webp".into(),
            data: vec![10, 11],
        }]
    );
}

#[test]
fn cursor_user_image_accepts_data_url_legacy_base64_and_data_field() {
    let parts = decoded_parts(json!({
        "role": "user",
        "id": "data-url",
        "content": [{"type":"image", "image":"data:image/png;base64,AQID"}],
    }));
    assert_eq!(
        parts,
        vec![ContentPart::Image {
            mime_type: "image/png".into(),
            data: vec![1, 2, 3],
        }]
    );

    let parts = decoded_parts(json!({
        "role": "user",
        "id": "legacy-base64",
        "content": [{"type":"image", "image":"AQID", "mimeType":"image/gif"}],
    }));
    assert_eq!(
        parts,
        vec![ContentPart::Image {
            mime_type: "image/gif".into(),
            data: vec![1, 2, 3],
        }]
    );

    let parts = decoded_parts(json!({
        "role": "user",
        "id": "data-field",
        "content": [{"type":"image", "data":"AQID", "mimeType":"image/webp"}],
    }));
    assert_eq!(
        parts,
        vec![ContentPart::Image {
            mime_type: "image/webp".into(),
            data: vec![1, 2, 3],
        }]
    );

    let parts = decoded_parts(json!({
        "role": "user",
        "id": "data-field-bytes",
        "content": [{"type":"image", "data":{"__type":"Uint8Array","hex":"0405"}, "mimeType":"image/bmp"}],
    }));
    assert_eq!(
        parts,
        vec![ContentPart::Image {
            mime_type: "image/bmp".into(),
            data: vec![4, 5],
        }]
    );
}

#[test]
fn cursor_user_image_failure_reports_part_and_encoding_without_payload() {
    let wire = json!({
        "role": "user",
        "id": "bad-image",
        "content": [
            {"type":"text", "text":"secret prompt text"},
            {"type":"image", "mimeType":"image/png"},
        ],
    });
    let error = decode(
        serde_json::to_vec(&wire).unwrap().as_slice(),
        "cursor-root:bad".into(),
    )
    .unwrap_err();
    let crate::Error::Attachment {
        message,
        part_index,
        image_encoding,
    } = error
    else {
        panic!("expected Attachment error, got {error}");
    };
    assert_eq!(part_index, Some(2));
    assert_eq!(image_encoding, Some("missing"));
    assert!(message.contains("part #2"), "{message}");
    assert!(!message.contains("secret prompt text"), "{message}");

    let wire = json!({
        "role": "user",
        "id": "bad-hex",
        "content": [{"type":"image", "image":{"__type":"Uint8Array","hex":"not-hex"}, "mimeType":"image/png"}],
    });
    let error = decode(
        serde_json::to_vec(&wire).unwrap().as_slice(),
        "cursor-root:bad-hex".into(),
    )
    .unwrap_err();
    let crate::Error::Attachment {
        message,
        image_encoding,
        ..
    } = error
    else {
        panic!("expected Attachment error, got {error}");
    };
    assert_eq!(image_encoding, Some("uint8array_hex"));
    assert!(message.contains("invalid hexadecimal"), "{message}");
}

#[test]
fn cursor_tool_result_images_round_trip_through_wire_content() {
    let wire = json!({
        "role": "tool",
        "id": "call-1",
        "content": [{
            "type": "tool-result",
            "toolCallId": "call-1",
            "toolName": "Read",
            "result": "see image",
            "experimental_content": [
                {"type": "text", "text": "see image"},
                {"type": "image", "data": "AQID", "mimeType": "image/png"},
            ],
            "isError": false,
        }],
    });
    let message = decode(
        serde_json::to_vec(&wire).unwrap().as_slice(),
        "cursor-root:tool".into(),
    )
    .unwrap();
    let MessageContent::ToolResult(result) = &message.content else {
        panic!("expected tool result");
    };
    assert_eq!(result.content, "see image");
    assert_eq!(
        result.provider_parts,
        vec![
            ContentPart::Text {
                text: "see image".into(),
            },
            ContentPart::Image {
                mime_type: "image/png".into(),
                data: vec![1, 2, 3],
            },
        ]
    );

    // provider_parts survive message persistence so the model call still sees
    // the historical image after the store round trip.
    let stored = serde_json::to_string(&message).unwrap();
    let reloaded: CanonicalMessage = serde_json::from_str(&stored).unwrap();
    assert_eq!(reloaded, message);

    let projected = project_messages(std::slice::from_ref(&reloaded)).unwrap();
    let encoded = wire_message(&projected[0], "model", None).unwrap();
    let experimental = &encoded["content"][0]["experimental_content"];
    assert_eq!(experimental[0], json!({"type":"text", "text":"see image"}));
    assert_eq!(
        experimental[1],
        json!({"type":"image", "data":"AQID", "mimeType":"image/png"})
    );

    let decoded_again = decode(
        serde_json::to_vec(&encoded).unwrap().as_slice(),
        "cursor-root:tool-2".into(),
    )
    .unwrap();
    let MessageContent::ToolResult(second) = &decoded_again.content else {
        panic!("expected tool result");
    };
    assert_eq!(second.provider_parts, result.provider_parts);
}

#[test]
fn cursor_tool_result_without_images_keeps_empty_provider_parts() {
    let wire = json!({
        "role": "tool",
        "id": "call-2",
        "content": [{
            "type": "tool-result",
            "toolCallId": "call-2",
            "toolName": "Read",
            "result": "plain result",
            "experimental_content": [{"type": "text", "text": "plain result"}],
            "isError": false,
        }],
    });
    let message = decode(
        serde_json::to_vec(&wire).unwrap().as_slice(),
        "cursor-root:tool-plain".into(),
    )
    .unwrap();
    let MessageContent::ToolResult(result) = &message.content else {
        panic!("expected tool result");
    };
    assert!(result.provider_parts.is_empty());
    // The field is omitted from persisted JSON while empty.
    let stored = serde_json::to_string(&message).unwrap();
    assert!(!stored.contains("provider_parts"), "{stored}");
}

#[test]
fn cursor_tool_result_image_failures_use_attachment_errors() {
    let wire = json!({
        "role": "tool",
        "id": "call-3",
        "content": [{
            "type": "tool-result",
            "toolCallId": "call-3",
            "toolName": "Read",
            "result": "broken",
            "experimental_content": [
                {"type": "image", "mimeType": "image/png"},
            ],
        }],
    });
    let error = decode(
        serde_json::to_vec(&wire).unwrap().as_slice(),
        "cursor-root:tool-broken".into(),
    )
    .unwrap_err();
    let crate::Error::Attachment {
        part_index,
        image_encoding,
        ..
    } = error
    else {
        panic!("expected Attachment error, got {error}");
    };
    assert_eq!(part_index, Some(1));
    assert_eq!(image_encoding, Some("missing"));
}
