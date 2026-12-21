//! Regression coverage for issue #48: Cursor-user image history shapes,
//! missing-root recovery, selected image Blob retries, and tool-result images.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::{collections::HashMap, sync::Arc, time::Duration};

use cursor_server::{
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        protocol::{connect, proto::agent::v1 as pb},
        TransportCommand, TransportHandle, TransportRegistry,
    },
    model::{
        CanonicalMessage, ContentPart, ConversationId, MessageContent, Origin, ProjectedContent,
        Role, ToolResultContent,
    },
    provider::{FinishReason, ModelEvent},
    store::{BlobId, Store},
};
use prost::Message;
use serde_json::{json, Value};
use tokio::sync::mpsc::UnboundedReceiver;

fn finished_events() -> Vec<ModelEvent> {
    vec![
        ModelEvent::Start {
            model_call_id: "model-call".into(),
        },
        ModelEvent::TextStart,
        ModelEvent::TextDelta("done".into()),
        ModelEvent::TextEnd,
        ModelEvent::Done(FinishReason::Stop),
    ]
}

async fn setup() -> (
    tempfile::TempDir,
    Store,
    fake_provider::FakeProvider,
    TransportRegistry,
) {
    let (directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store.clone(),
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );
    (directory, store, provider, registry)
}

fn client_run(
    message_id: &str,
    selected_images: Vec<pb::SelectedImage>,
    state: Option<pb::ConversationStateStructure>,
    prefetched: Vec<pb::PreFetchedBlob>,
) -> pb::AgentClientMessage {
    let selected_context = (!selected_images.is_empty()).then(|| pb::SelectedContext {
        selected_images,
        ..Default::default()
    });
    let user_message = pb::UserMessage {
        text: "follow up".into(),
        message_id: message_id.into(),
        selected_context,
        mode: pb::AgentMode::Agent as i32,
        ..Default::default()
    };
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                action: Some(pb::ConversationAction {
                    action: Some(pb::conversation_action::Action::UserMessageAction(
                        pb::UserMessageAction {
                            user_message: Some(user_message),
                            request_context: Some(pb::RequestContext::default()),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }),
                conversation_state: state,
                pre_fetched_blobs: prefetched,
                conversation_id: Some("image-history-conversation".into()),
                run_id: Some("image-history-run".into()),
                requested_model: Some(pb::RequestedModel {
                    model_id: "test-model".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    }
}

fn prefetched_blobs(entries: &[(&BlobId, &[u8])]) -> Vec<pb::PreFetchedBlob> {
    entries
        .iter()
        .map(|(id, value)| pb::PreFetchedBlob {
            id: id.as_bytes().to_vec(),
            value: value.to_vec(),
        })
        .collect()
}

fn kv_client(id: u32, message: pb::kv_client_message::Message) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::KvClientMessage(
            pb::KvClientMessage {
                id,
                message: Some(message),
            },
        )),
    }
}

fn set_blob_ack(kv: &pb::KvServerMessage) -> Option<pb::AgentClientMessage> {
    matches!(
        kv.message,
        Some(pb::kv_server_message::Message::SetBlobArgs(_))
    )
    .then(|| {
        kv_client(
            kv.id,
            pb::kv_client_message::Message::SetBlobResult(pb::SetBlobResult { error: None }),
        )
    })
}

fn get_blob_reply(
    kv: &pb::KvServerMessage,
    data: Option<Vec<u8>>,
) -> Option<pb::AgentClientMessage> {
    matches!(
        kv.message,
        Some(pb::kv_server_message::Message::GetBlobArgs(_))
    )
    .then(|| {
        kv_client(
            kv.id,
            pb::kv_client_message::Message::GetBlobResult(pb::GetBlobResult {
                blob_data: data,
                error: None,
            }),
        )
    })
}

/// Drives one Run stream to its terminal EndStream frame, acknowledging KV
/// messages through `respond`.
async fn drive<F>(
    handle: &TransportHandle,
    output: &mut UnboundedReceiver<bytes::Bytes>,
    mut respond: F,
) -> (Value, Vec<pb::KvServerMessage>)
where
    F: FnMut(&pb::KvServerMessage) -> Option<pb::AgentClientMessage>,
{
    let mut seqno = 1;
    let mut kv_messages = Vec::new();
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), output.recv())
            .await
            .unwrap()
            .expect("Run stream closed before terminal frame");
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            return (serde_json::from_slice(&payload).unwrap(), kv_messages);
        }
        let server = pb::AgentServerMessage::decode(payload).unwrap();
        let Some(pb::agent_server_message::Message::KvServerMessage(kv)) = server.message else {
            continue;
        };
        kv_messages.push(kv.clone());
        if let Some(reply) = respond(&kv) {
            handle
                .command(TransportCommand::Append {
                    seqno,
                    message: Box::new(reply),
                })
                .await
                .unwrap();
            seqno += 1;
        }
    }
}

async fn start(handle: &TransportHandle, message: pb::AgentClientMessage) {
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(message),
        })
        .await
        .unwrap();
}

fn has_history_image(history: &[cursor_server::model::ProjectedMessage]) -> bool {
    history.iter().any(|message| match &message.content {
        ProjectedContent::Parts(parts) => parts.iter().any(|part| {
            matches!(part, ContentPart::Image { mime_type, data }
                if mime_type == "image/png" && data == &vec![1, 2, 3])
        }),
        ProjectedContent::ToolResult(result) => result.provider_parts.iter().any(|part| {
            matches!(part, ContentPart::Image { mime_type, data }
                if mime_type == "image/png" && data == &vec![1, 2, 3])
        }),
        ProjectedContent::Assistant { .. } => false,
    })
}

fn state_for(ids: &[&BlobId]) -> pb::ConversationStateStructure {
    pb::ConversationStateStructure {
        root_prompt_messages_json: ids.iter().map(|id| id.as_bytes().to_vec()).collect(),
        mode: Some(pb::AgentMode::Agent as i32),
        ..Default::default()
    }
}

#[tokio::test]
async fn forked_history_with_cursor_uint8array_image_root_reaches_the_model() {
    let (_directory, _store, provider, registry) = setup().await;
    provider.push(finished_events());
    let system = serde_json::to_vec(&json!({
        "role": "system",
        "id": "system",
        "content": "system prompt",
    }))
    .unwrap();
    // Shape written by the Cursor client for a historical screenshot.
    let image_root = serde_json::to_vec(&json!({
        "role": "user",
        "id": "user-image",
        "content": [
            {"type":"image", "image":{"__type":"Uint8Array","hex":"010203"}, "mimeType":"image/png"},
            {"type":"text", "text":"look at this"},
        ],
    }))
    .unwrap();
    let system_id = BlobId::digest(&system);
    let image_id = BlobId::digest(&image_root);
    let handle = registry.get_or_create("image-fork-request").await.unwrap();
    let mut output = handle.subscribe();
    start(
        &handle,
        client_run(
            "follow-up-1",
            Vec::new(),
            Some(state_for(&[&system_id, &image_id])),
            prefetched_blobs(&[(&system_id, &system), (&image_id, &image_root)]),
        ),
    )
    .await;

    let (terminal, kv_messages) = drive(&handle, &mut output, set_blob_ack).await;

    assert!(terminal.get("error").is_none(), "{terminal}");
    assert!(
        !kv_messages.iter().any(|kv| matches!(
            kv.message,
            Some(pb::kv_server_message::Message::GetBlobArgs(_))
        )),
        "prefetched root Blobs must not trigger KV GET"
    );
    let requests = provider.requests();
    assert_eq!(requests.len(), 1);
    assert!(has_history_image(&requests[0].history));
    let history = serde_json::to_string(&requests[0].history).unwrap();
    assert!(history.contains("look at this"));
}

fn malformed_image_state() -> (Vec<pb::PreFetchedBlob>, pb::ConversationStateStructure) {
    let system = serde_json::to_vec(&json!({
        "role": "system",
        "id": "system",
        "content": "system prompt",
    }))
    .unwrap();
    let bad_root = serde_json::to_vec(&json!({
        "role": "user",
        "id": "user-image",
        "content": [
            {"type":"text", "text":"sensitive prompt text"},
            {"type":"image", "mimeType":"image/png"},
        ],
    }))
    .unwrap();
    let system_id = BlobId::digest(&system);
    let bad_id = BlobId::digest(&bad_root);
    (
        prefetched_blobs(&[(&system_id, &system), (&bad_id, &bad_root)]),
        state_for(&[&system_id, &bad_id]),
    )
}

#[tokio::test]
async fn malformed_historical_image_fails_with_failed_precondition_and_part_context() {
    let (_directory, _store, provider, registry) = setup().await;
    provider.push(finished_events());
    let (blobs, state) = malformed_image_state();
    let handle = registry.get_or_create("bad-image-request").await.unwrap();
    let mut output = handle.subscribe();
    start(
        &handle,
        client_run("follow-up-2", Vec::new(), Some(state), blobs),
    )
    .await;

    let (terminal, _kv) = drive(&handle, &mut output, set_blob_ack).await;

    let error = &terminal["error"];
    assert_eq!(error["code"], "failed_precondition", "{terminal}");
    let message = error["message"].as_str().unwrap();
    assert!(message.contains("root message #2"), "{message}");
    assert!(message.contains("image part #2"), "{message}");
    assert!(message.contains("missing"), "{message}");
    assert!(
        message.contains("Edit or remove the affected attachment"),
        "{message}"
    );
    assert!(!message.contains("sensitive prompt text"), "{message}");
    assert!(provider.requests().is_empty());
}

#[tokio::test]
async fn missing_historical_root_blob_retries_once_then_fails_with_failed_precondition() {
    let (_directory, _store, provider, registry) = setup().await;
    provider.push(finished_events());
    let system = serde_json::to_vec(&json!({
        "role": "system",
        "id": "system",
        "content": "system prompt",
    }))
    .unwrap();
    let system_id = BlobId::digest(&system);
    let missing_id = BlobId::digest(b"root blob only on the client");
    let state = pb::ConversationStateStructure {
        root_prompt_messages_json: vec![
            system_id.as_bytes().to_vec(),
            missing_id.as_bytes().to_vec(),
        ],
        mode: Some(pb::AgentMode::Agent as i32),
        ..Default::default()
    };
    let handle = registry
        .get_or_create("missing-root-request")
        .await
        .unwrap();
    let mut output = handle.subscribe();
    start(
        &handle,
        client_run(
            "follow-up-3",
            Vec::new(),
            Some(state),
            prefetched_blobs(&[(&system_id, &system)]),
        ),
    )
    .await;

    let mut get_counts: HashMap<Vec<u8>, usize> = HashMap::new();
    let (terminal, _kv) = drive(&handle, &mut output, |kv| {
        if let Some(pb::kv_server_message::Message::GetBlobArgs(args)) = &kv.message {
            *get_counts.entry(args.blob_id.clone()).or_default() += 1;
        }
        if kv.message.as_ref().is_some_and(|message| {
            matches!(message, pb::kv_server_message::Message::SetBlobArgs(_))
        }) {
            return set_blob_ack(kv);
        }
        get_blob_reply(kv, None)
    })
    .await;

    assert_eq!(
        get_counts.get(missing_id.as_bytes().as_slice()).copied(),
        Some(2),
        "a missing root Blob must be looked up twice (initial + one retry)"
    );
    let error = &terminal["error"];
    assert_eq!(error["code"], "failed_precondition", "{terminal}");
    let message = error["message"].as_str().unwrap();
    assert!(message.contains("root message #2"), "{message}");
    assert!(message.contains(&missing_id.to_base64()), "{message}");
    assert!(message.contains("unavailable"), "{message}");
    assert!(provider.requests().is_empty());
}

fn selected_image_blob() -> (pb::SelectedImage, BlobId) {
    let id = BlobId::digest(&[1, 2, 3]);
    (
        pb::SelectedImage {
            uuid: "img-1".into(),
            path: "/tmp/screenshot.png".into(),
            mime_type: "image/png".into(),
            data_or_blob_id: Some(pb::selected_image::DataOrBlobId::BlobId(
                id.as_bytes().to_vec(),
            )),
            ..Default::default()
        },
        id,
    )
}

#[tokio::test]
async fn selected_image_blob_missing_then_found_on_retry_continues_the_run() {
    let (_directory, _store, provider, registry) = setup().await;
    provider.push(finished_events());
    let (image, blob_id) = selected_image_blob();
    let handle = registry.get_or_create("image-retry-request").await.unwrap();
    let mut output = handle.subscribe();
    start(&handle, client_run("user-1", vec![image], None, Vec::new())).await;

    let mut get_counts: HashMap<Vec<u8>, usize> = HashMap::new();
    let (terminal, _kv) = drive(&handle, &mut output, |kv| {
        if let Some(pb::kv_server_message::Message::GetBlobArgs(args)) = &kv.message {
            let attempt = get_counts.entry(args.blob_id.clone()).or_default();
            *attempt += 1;
            let data = (*attempt >= 2).then(|| vec![1, 2, 3]);
            return get_blob_reply(kv, data);
        }
        set_blob_ack(kv)
    })
    .await;

    assert!(terminal.get("error").is_none(), "{terminal}");
    assert_eq!(
        get_counts.get(blob_id.as_bytes().as_slice()).copied(),
        Some(2)
    );
    let requests = provider.requests();
    assert_eq!(requests.len(), 1);
    assert!(has_history_image(&requests[0].history));
}

#[tokio::test]
async fn selected_image_blob_missing_after_retry_stays_invalid_argument_with_context() {
    let (_directory, _store, provider, registry) = setup().await;
    provider.push(finished_events());
    let (image, blob_id) = selected_image_blob();
    let handle = registry
        .get_or_create("image-missing-request")
        .await
        .unwrap();
    let mut output = handle.subscribe();
    start(&handle, client_run("user-1", vec![image], None, Vec::new())).await;

    let mut get_counts: HashMap<Vec<u8>, usize> = HashMap::new();
    let (terminal, _kv) = drive(&handle, &mut output, |kv| {
        if let Some(pb::kv_server_message::Message::GetBlobArgs(args)) = &kv.message {
            *get_counts.entry(args.blob_id.clone()).or_default() += 1;
            return get_blob_reply(kv, None);
        }
        set_blob_ack(kv)
    })
    .await;

    assert_eq!(
        get_counts.get(blob_id.as_bytes().as_slice()).copied(),
        Some(2)
    );
    let error = &terminal["error"];
    assert_eq!(error["code"], "invalid_argument", "{terminal}");
    let message = error["message"].as_str().unwrap();
    assert!(message.contains("selected image #1"), "{message}");
    assert!(message.contains("user-1"), "{message}");
    assert!(message.contains(&blob_id.to_base64()), "{message}");
    assert!(message.contains("unavailable"), "{message}");
    assert!(provider.requests().is_empty());
}

#[tokio::test]
async fn selected_image_without_payload_reports_client_omission() {
    let (_directory, _store, provider, registry) = setup().await;
    provider.push(finished_events());
    let image = pb::SelectedImage {
        uuid: "img-missing".into(),
        path: "/tmp/missing.png".into(),
        mime_type: "image/png".into(),
        data_or_blob_id: None,
        ..Default::default()
    };
    let handle = registry
        .get_or_create("image-no-payload-request")
        .await
        .unwrap();
    let mut output = handle.subscribe();
    start(&handle, client_run("user-1", vec![image], None, Vec::new())).await;

    let (terminal, kv_messages) = drive(&handle, &mut output, set_blob_ack).await;

    assert!(
        !kv_messages.iter().any(|kv| matches!(
            kv.message,
            Some(pb::kv_server_message::Message::GetBlobArgs(_))
        )),
        "an omitted payload must not trigger a Blob lookup"
    );
    let error = &terminal["error"];
    assert_eq!(error["code"], "invalid_argument", "{terminal}");
    let message = error["message"].as_str().unwrap();
    assert!(message.contains("selected image #1"), "{message}");
    assert!(message.contains("user-1"), "{message}");
    assert!(
        message.contains("client did not provide the image"),
        "{message}"
    );
    assert!(provider.requests().is_empty());
}

#[tokio::test]
async fn historical_tool_result_images_survive_prepare_into_the_model_request() {
    let (_directory, _store, provider, registry) = setup().await;
    provider.push(finished_events());
    let system = serde_json::to_vec(&json!({
        "role": "system",
        "id": "system",
        "content": "system prompt",
    }))
    .unwrap();
    let user = serde_json::to_vec(&json!({
        "role": "user",
        "id": "user-0",
        "content": "read the screenshot",
    }))
    .unwrap();
    let assistant = serde_json::to_vec(&json!({
        "role": "assistant",
        "id": "1",
        "content": [{
            "type": "tool-call",
            "toolCallId": "call-1",
            "toolName": "Read",
            "args": {"path": "/tmp/screenshot.png"},
        }],
    }))
    .unwrap();
    let tool = serde_json::to_vec(&json!({
        "role": "tool",
        "id": "call-1",
        "content": [{
            "type": "tool-result",
            "toolCallId": "call-1",
            "toolName": "Read",
            "result": "screenshot contents",
            "experimental_content": [
                {"type": "text", "text": "screenshot contents"},
                {"type": "image", "data": "AQID", "mimeType": "image/png"},
            ],
            "isError": false,
        }],
    }))
    .unwrap();
    let roots = [
        (system.as_slice(), BlobId::digest(&system)),
        (user.as_slice(), BlobId::digest(&user)),
        (assistant.as_slice(), BlobId::digest(&assistant)),
        (tool.as_slice(), BlobId::digest(&tool)),
    ];
    let state = state_for(&roots.iter().map(|(_, id)| id).collect::<Vec<_>>());
    let blobs = prefetched_blobs(
        &roots
            .iter()
            .map(|(value, id)| (id, *value))
            .collect::<Vec<_>>(),
    );
    let handle = registry
        .get_or_create("tool-image-history-request")
        .await
        .unwrap();
    let mut output = handle.subscribe();
    start(
        &handle,
        client_run("follow-up-4", Vec::new(), Some(state), blobs),
    )
    .await;

    let (terminal, _kv) = drive(&handle, &mut output, |kv| {
        if let Some(pb::kv_server_message::Message::GetBlobArgs(args)) = &kv.message {
            // Everything is prefetched; a GET here would be a regression.
            panic!("unexpected KV GET for {:?}", args.blob_id);
        }
        set_blob_ack(kv)
    })
    .await;

    assert!(terminal.get("error").is_none(), "{terminal}");
    let requests = provider.requests();
    assert_eq!(requests.len(), 1);
    assert!(
        has_history_image(&requests[0].history),
        "historical tool-result image must reach provider_parts"
    );
}

#[tokio::test]
async fn legacy_tool_message_without_provider_parts_is_enriched_instead_of_rejected() {
    let (_directory, store) = fixtures::temp_store().await;
    let conversation_id = ConversationId::new("legacy-tool-images");
    let base = CanonicalMessage {
        message_id: "cursor-root:legacy-tool:0".into(),
        role: Role::Tool,
        origin: Origin::Tool,
        content: MessageContent::ToolResult(ToolResultContent {
            call_id: "call-1".into(),
            name: "Read".into(),
            content: "see image".into(),
            is_error: false,
            image: None,
            provider_parts: Vec::new(),
        }),
        runtime_event_id: None,
    };
    store
        .import_checkpoint(&conversation_id, std::slice::from_ref(&base))
        .await
        .unwrap();

    let mut enriched = base.clone();
    let MessageContent::ToolResult(result) = &mut enriched.content else {
        unreachable!();
    };
    result.provider_parts = vec![
        ContentPart::Text {
            text: "see image".into(),
        },
        ContentPart::Image {
            mime_type: "image/png".into(),
            data: vec![1, 2, 3],
        },
    ];
    let checkpoint = store
        .import_checkpoint(&conversation_id, std::slice::from_ref(&enriched))
        .await
        .unwrap();
    assert_eq!(
        store.load_checkpoint_messages(checkpoint).await.unwrap(),
        vec![enriched.clone()]
    );

    // A genuine content change must still be rejected.
    let mut conflicting = base.clone();
    let MessageContent::ToolResult(result) = &mut conflicting.content else {
        unreachable!();
    };
    result.content = "different".into();
    assert!(store
        .import_checkpoint(&conversation_id, std::slice::from_ref(&conflicting))
        .await
        .is_err());
}
