//! Reproduces issue #28: the Read-tool image Blob must be synchronized to
//! Cursor and linked from the Step; a rejected sync must degrade to inline data
//! instead of failing the Run.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::{collections::HashSet, sync::Arc};

use cursor_server::{
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        protocol::{connect, proto::agent::v1 as pb},
        TransportCommand, TransportRegistry,
    },
    model::{ContentPart, ProjectedContent},
    provider::{FinishReason, ModelEvent},
    store::{BlobId, Store},
};
use image::{codecs::png::PngEncoder, ExtendedColorType, ImageEncoder};
use prost::Message;

fn png_pixels() -> Vec<u8> {
    let mut png = Vec::new();
    PngEncoder::new(&mut png)
        .write_image(
            &[255, 0, 0, 255, 0, 255, 0, 255],
            2,
            1,
            ExtendedColorType::Rgba8,
        )
        .unwrap();
    png
}

fn start_request() -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                action: Some(pb::ConversationAction {
                    action: Some(pb::conversation_action::Action::UserMessageAction(
                        pb::UserMessageAction {
                            user_message: Some(pb::UserMessage {
                                text: "read the image".into(),
                                message_id: "user-1".into(),
                                mode: pb::AgentMode::Agent as i32,
                                ..Default::default()
                            }),
                            request_context: Some(pb::RequestContext::default()),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }),
                conversation_id: Some("conversation".into()),
                run_id: Some("first-run".into()),
                requested_model: Some(pb::RequestedModel {
                    model_id: "test-model".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    }
}

fn read_image_result(id: u32, data: Vec<u8>) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::ExecClientMessage(
            pb::ExecClientMessage {
                id,
                message: Some(pb::exec_client_message::Message::ReadResult(
                    pb::ReadResult {
                        result: Some(pb::read_result::Result::Success(pb::ReadSuccess {
                            path: "/tmp/a.png".into(),
                            output: Some(pb::read_success::Output::Data(data)),
                            ..Default::default()
                        })),
                    },
                )),
                ..Default::default()
            },
        )),
    }
}

fn read_events_with(model_call_id: &str, call_id: &str, path: &str) -> Vec<ModelEvent> {
    vec![
        ModelEvent::Start {
            model_call_id: model_call_id.into(),
        },
        ModelEvent::ToolCallStart {
            index: 0,
            call_id: call_id.into(),
            name: "Read".into(),
        },
        ModelEvent::ToolCallArgumentsDelta {
            index: 0,
            delta: format!("{{\"path\":\"{path}\"}}"),
        },
        ModelEvent::ToolCallEnd { index: 0 },
        ModelEvent::Done(FinishReason::ToolUse),
    ]
}

fn read_events() -> Vec<ModelEvent> {
    read_events_with("model-1", "read-1", "/tmp/a.png")
}

fn finish_events() -> Vec<ModelEvent> {
    vec![
        ModelEvent::Start {
            model_call_id: "model-2".into(),
        },
        ModelEvent::TextStart,
        ModelEvent::TextDelta("done".into()),
        ModelEvent::TextEnd,
        ModelEvent::Done(FinishReason::Stop),
    ]
}

async fn next_message(
    output: &mut tokio::sync::mpsc::UnboundedReceiver<bytes::Bytes>,
) -> Option<pb::AgentServerMessage> {
    let frame = tokio::time::timeout(std::time::Duration::from_secs(5), output.recv())
        .await
        .unwrap()?;
    let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
    if flags & connect::END_STREAM_FLAG != 0 {
        return None;
    }
    Some(pb::AgentServerMessage::decode(payload).unwrap())
}

async fn respond(
    handle: &cursor_server::cursor::TransportHandle,
    seqno: &mut i64,
    id: u32,
    error: Option<&str>,
) {
    handle
        .command(TransportCommand::Append {
            seqno: *seqno,
            message: Box::new(pb::AgentClientMessage {
                message: Some(pb::agent_client_message::Message::KvClientMessage(
                    pb::KvClientMessage {
                        id,
                        message: Some(pb::kv_client_message::Message::SetBlobResult(
                            pb::SetBlobResult {
                                error: error.map(|message| pb::Error {
                                    message: message.into(),
                                }),
                            },
                        )),
                    },
                )),
            }),
        })
        .await
        .unwrap();
    *seqno += 1;
}

struct DriveResult {
    sent_blob_ids: HashSet<Vec<u8>>,
    checkpoints: Vec<pb::ConversationStateStructure>,
}

/// Drives one Run through a `Read` tool call. When `reject_image_blob` is set,
/// the client refuses the SetBlob request for the Read-tool image.
async fn drive_read_image(
    handle: &cursor_server::cursor::TransportHandle,
    image: &[u8],
    reject_image_blob: bool,
) -> DriveResult {
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(start_request()),
        })
        .await
        .unwrap();
    let expected_image_blob = BlobId::digest(image);
    let mut seqno = 1;
    let mut sent_blob_ids = HashSet::new();
    let mut checkpoints = Vec::new();
    let mut read_exec_id = None;
    loop {
        let Some(server) = next_message(&mut output).await else {
            break;
        };
        match server.message {
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                let mut rejection = None;
                if let Some(pb::kv_server_message::Message::SetBlobArgs(args)) = &kv.message {
                    sent_blob_ids.insert(args.blob_id.clone());
                    if reject_image_blob && args.blob_id == expected_image_blob.as_bytes().to_vec()
                    {
                        rejection = Some("client rejected the Read-tool image Blob");
                    }
                }
                respond(handle, &mut seqno, kv.id, rejection).await;
            }
            Some(pb::agent_server_message::Message::ConversationCheckpointUpdate(state)) => {
                checkpoints.push(state);
            }
            Some(pb::agent_server_message::Message::ExecServerMessage(exec)) => {
                if matches!(
                    exec.message,
                    Some(pb::exec_server_message::Message::ReadArgs(_))
                ) {
                    read_exec_id = Some(exec.id);
                }
            }
            _ => {}
        }
        if let Some(exec_id) = read_exec_id {
            handle
                .command(TransportCommand::Append {
                    seqno,
                    message: Box::new(read_image_result(exec_id, image.to_vec())),
                })
                .await
                .unwrap();
            seqno += 1;
            read_exec_id = None;
        }
    }
    DriveResult {
        sent_blob_ids,
        checkpoints,
    }
}

/// Returns the settled Read step BlobID and its wire output.
async fn settled_read_step(
    store: &Store,
    checkpoints: &[pb::ConversationStateStructure],
) -> (BlobId, pb::read_tool_success::Output) {
    for state in checkpoints {
        let Some(turn_id) = state.turns.last() else {
            continue;
        };
        let turn = pb::ConversationTurnStructure::decode(
            store
                .get_blob(&BlobId::from_bytes(turn_id).unwrap())
                .await
                .unwrap()
                .unwrap()
                .as_slice(),
        )
        .unwrap();
        let pb::conversation_turn_structure::Turn::AgentConversationTurn(turn) = turn.turn.unwrap()
        else {
            panic!("expected agent turn");
        };
        for step_id in &turn.steps {
            let step_blob_id = BlobId::from_bytes(step_id).unwrap();
            let step = pb::ConversationStep::decode(
                store
                    .get_blob(&step_blob_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .as_slice(),
            )
            .unwrap();
            let Some(pb::conversation_step::Message::ToolCall(call)) = step.message else {
                continue;
            };
            if call.tool_call_id.as_deref() != Some("read-1") {
                continue;
            }
            let Some(pb::tool_call::Tool::ReadToolCall(read)) = call.tool else {
                continue;
            };
            let Some(pb::read_tool_result::Result::Success(success)) =
                read.result.and_then(|result| result.result)
            else {
                continue;
            };
            let Some(output) = success.output else {
                continue;
            };
            return (step_blob_id, output);
        }
    }
    panic!("settled Turn must carry the completed Read step");
}

/// Returns every distinct settled Read step BlobID with its wire output.
async fn read_steps(
    store: &Store,
    checkpoints: &[pb::ConversationStateStructure],
) -> Vec<(BlobId, pb::read_tool_success::Output)> {
    let mut steps = Vec::new();
    let mut seen = HashSet::new();
    for state in checkpoints {
        let Some(turn_id) = state.turns.last() else {
            continue;
        };
        let turn = pb::ConversationTurnStructure::decode(
            store
                .get_blob(&BlobId::from_bytes(turn_id).unwrap())
                .await
                .unwrap()
                .unwrap()
                .as_slice(),
        )
        .unwrap();
        let pb::conversation_turn_structure::Turn::AgentConversationTurn(turn) = turn.turn.unwrap()
        else {
            panic!("expected agent turn");
        };
        for step_id in &turn.steps {
            let step_blob_id = BlobId::from_bytes(step_id).unwrap();
            if !seen.insert(step_blob_id.clone()) {
                continue;
            }
            let step = pb::ConversationStep::decode(
                store
                    .get_blob(&step_blob_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .as_slice(),
            )
            .unwrap();
            let Some(pb::conversation_step::Message::ToolCall(call)) = step.message else {
                continue;
            };
            if !call
                .tool_call_id
                .as_deref()
                .unwrap_or_default()
                .starts_with("read-")
            {
                continue;
            }
            let Some(pb::tool_call::Tool::ReadToolCall(read)) = call.tool else {
                continue;
            };
            let Some(pb::read_tool_result::Result::Success(success)) =
                read.result.and_then(|result| result.result)
            else {
                continue;
            };
            let Some(output) = success.output else {
                continue;
            };
            steps.push((step_blob_id, output));
        }
    }
    steps
}

fn run_registry(store: &Store, provider: &fake_provider::FakeProvider) -> TransportRegistry {
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    TransportRegistry::new(
        store.clone(),
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    )
}

#[tokio::test]
async fn read_tool_image_blob_is_synchronized_and_linked_from_the_step() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(read_events());
    provider.push(finish_events());
    let registry = run_registry(&store, &provider);
    let handle = registry.get_or_create("first-run").await.unwrap();
    let image = png_pixels();
    let expected_image_blob = BlobId::digest(&image);
    let driven = drive_read_image(&handle, &image, false).await;
    let (step_blob_id, output) = settled_read_step(&store, &driven.checkpoints).await;

    match output {
        pb::read_tool_success::Output::DataBlobId(blob_id) => assert_eq!(
            blob_id,
            expected_image_blob.as_bytes().to_vec(),
            "Read step must reference the Read-tool image Blob"
        ),
        other => panic!("Read step must reference the image as a Blob, got {other:?}"),
    }
    assert!(
        driven
            .sent_blob_ids
            .contains(expected_image_blob.as_bytes().as_slice()),
        "Read-tool image Blob must be synchronized to Cursor via SetBlobArgs; \
         stored locally only is what renders the tool card as a broken image"
    );
    let closure = store.blob_closure(&[step_blob_id]).await.unwrap();
    assert!(
        closure.contains(&expected_image_blob),
        "the Read Step must keep a BlobEdge to the image so cleanup cannot prune it"
    );
}

#[tokio::test]
async fn rejected_image_blob_sync_keeps_inline_data_and_completes_the_run() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(read_events());
    provider.push(finish_events());
    let registry = run_registry(&store, &provider);
    let handle = registry.get_or_create("first-run").await.unwrap();
    let image = png_pixels();
    let driven = drive_read_image(&handle, &image, true).await;
    let (_, output) = settled_read_step(&store, &driven.checkpoints).await;

    match output {
        pb::read_tool_success::Output::Data(inline) => assert_eq!(
            inline, image,
            "a rejected Blob sync must keep the original inline image bytes"
        ),
        other => panic!(
            "a rejected Blob sync must fall back to inline data so the client can render, got {other:?}"
        ),
    }
    let requests = provider.requests();
    assert!(
        requests.len() >= 2,
        "the Run must continue after a rejected Blob sync"
    );
    let model_saw_image = requests.iter().skip(1).any(|request| {
        request.history.iter().any(|message| {
            matches!(
                &message.content,
                ProjectedContent::ToolResult(result)
                    if result.provider_parts.iter().any(|part| matches!(
                        part,
                        ContentPart::Image { data, .. } if data == &image
                    ))
            )
        })
    });
    assert!(
        model_saw_image,
        "the model must still receive the Read-tool image after the fallback"
    );
}

#[tokio::test]
async fn repeated_read_of_the_same_image_syncs_the_blob_once_and_stays_reachable() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(read_events_with("model-1", "read-1", "/tmp/a.png"));
    provider.push(read_events_with("model-2", "read-2", "/tmp/a.png"));
    provider.push(finish_events());
    let registry = run_registry(&store, &provider);
    let handle = registry.get_or_create("first-run").await.unwrap();
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(start_request()),
        })
        .await
        .unwrap();
    let image = png_pixels();
    let expected_image_blob = BlobId::digest(&image);
    let mut seqno = 1;
    let mut image_sync_count = 0;
    let mut checkpoints = Vec::new();
    loop {
        let Some(server) = next_message(&mut output).await else {
            break;
        };
        match server.message {
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                if let Some(pb::kv_server_message::Message::SetBlobArgs(args)) = &kv.message {
                    if args.blob_id == expected_image_blob.as_bytes().as_slice() {
                        image_sync_count += 1;
                    }
                }
                respond(&handle, &mut seqno, kv.id, None).await;
            }
            Some(pb::agent_server_message::Message::ConversationCheckpointUpdate(state)) => {
                checkpoints.push(state);
            }
            Some(pb::agent_server_message::Message::ExecServerMessage(exec)) => {
                if matches!(
                    exec.message,
                    Some(pb::exec_server_message::Message::ReadArgs(_))
                ) {
                    handle
                        .command(TransportCommand::Append {
                            seqno,
                            message: Box::new(read_image_result(exec.id, image.clone())),
                        })
                        .await
                        .unwrap();
                    seqno += 1;
                }
            }
            _ => {}
        }
    }
    let steps = read_steps(&store, &checkpoints).await;
    assert_eq!(
        steps.len(),
        2,
        "the settled Turn must carry both completed Read steps"
    );
    for (_, output) in &steps {
        match output {
            pb::read_tool_success::Output::DataBlobId(blob_id) => assert_eq!(
                blob_id,
                &expected_image_blob.as_bytes().to_vec(),
                "both Read steps must reference the same image Blob"
            ),
            other => panic!("every Read step must reference the image as a Blob, got {other:?}"),
        }
    }
    assert_eq!(
        image_sync_count, 1,
        "an acknowledged Blob must not be sent again; the retained reference stays reachable"
    );
}
