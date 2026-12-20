//! Verifies multi-call tool rounds settle when results commit back-to-back.
//!
//! A round with two tool calls commits result A with no barrier and result B
//! with the settling barrier. When the output session processes event A after
//! commit B already marked the round settled in the store, deriving the
//! transition from the shared snapshot rejected event A with
//! "settled tool round has no completion barrier" and dropped the run stream.
//! The lite in-memory store serialises the output read behind commit B, so it
//! reproduced the race deterministically.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::{sync::Arc, time::Duration};

use cursor_server::{
    cursor::prompting::{PromptAssets, PromptCompiler},
    cursor::{
        protocol::{connect, proto::agent::v1 as pb},
        TransportCommand, TransportRegistry,
    },
    provider::{FinishReason, ModelEvent},
    store::Store,
};
use prost::Message;

fn client_run(round: usize) -> pb::AgentClientMessage {
    let user = pb::UserMessage {
        text: "read both".into(),
        message_id: "user".into(),
        mode: pb::AgentMode::Agent as i32,
        ..Default::default()
    };
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                action: Some(pb::ConversationAction {
                    action: Some(pb::conversation_action::Action::UserMessageAction(
                        pb::UserMessageAction {
                            user_message: Some(user),
                            request_context: Some(pb::RequestContext::default()),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }),
                conversation_id: Some(format!("tool-conversation-{round}")),
                run_id: Some(format!("tool-request-{round}")),
                requested_model: Some(pb::RequestedModel {
                    model_id: "test-model".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    }
}

fn kv_ack(id: u32) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::KvClientMessage(
            pb::KvClientMessage {
                id,
                message: Some(pb::kv_client_message::Message::SetBlobResult(
                    pb::SetBlobResult { error: None },
                )),
            },
        )),
    }
}

fn read_result(exec_id: u32, path: &str) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::ExecClientMessage(
            pb::ExecClientMessage {
                id: exec_id,
                exec_id: String::new(),
                message: Some(pb::exec_client_message::Message::ReadResult(
                    pb::ReadResult {
                        result: Some(pb::read_result::Result::Success(pb::ReadSuccess {
                            path: path.into(),
                            total_lines: 1,
                            file_size: 1,
                            output: Some(pb::read_success::Output::Content("x".into())),
                            ..Default::default()
                        })),
                    },
                )),
                ..Default::default()
            },
        )),
    }
}

fn stream_close(exec_id: u32) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::ExecClientControlMessage(
            pb::ExecClientControlMessage {
                message: Some(pb::exec_client_control_message::Message::StreamClose(
                    pb::ExecClientStreamClose { id: exec_id },
                )),
            },
        )),
    }
}

async fn run_round(store: Store, round: usize) {
    let provider = fake_provider::FakeProvider::default();
    provider.push(vec![
        ModelEvent::Start {
            model_call_id: "ignored".into(),
        },
        ModelEvent::ToolCallStart {
            index: 0,
            call_id: "call-1".into(),
            name: "Read".into(),
        },
        ModelEvent::ToolCallArgumentsDelta {
            index: 0,
            delta: "{\"path\":\"/tmp/a\"}".into(),
        },
        ModelEvent::ToolCallEnd { index: 0 },
        ModelEvent::ToolCallStart {
            index: 1,
            call_id: "call-2".into(),
            name: "Read".into(),
        },
        ModelEvent::ToolCallArgumentsDelta {
            index: 1,
            delta: "{\"path\":\"/tmp/b\"}".into(),
        },
        ModelEvent::ToolCallEnd { index: 1 },
        ModelEvent::Done(FinishReason::ToolUse),
    ]);
    provider.push(vec![
        ModelEvent::Start {
            model_call_id: "ignored".into(),
        },
        ModelEvent::TextStart,
        ModelEvent::TextDelta("done".into()),
        ModelEvent::TextEnd,
        ModelEvent::Done(FinishReason::Stop),
    ]);
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );
    let handle = registry
        .get_or_create(&format!("tool-request-{round}"))
        .await
        .unwrap();
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(client_run(round)),
        })
        .await
        .unwrap();
    let mut seqno = 1;
    let mut execs = Vec::new();
    let mut results_sent = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let frame = tokio::time::timeout_at(deadline, output.recv())
            .await
            .expect("round {round} output timed out")
            .unwrap();
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            let text = String::from_utf8_lossy(&payload);
            assert_eq!(text.trim(), "{}", "round {round} failed: {text}");
            break;
        }
        let server = pb::AgentServerMessage::decode(payload).unwrap();
        match server.message {
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                handle
                    .command(TransportCommand::Append {
                        seqno,
                        message: Box::new(kv_ack(kv.id)),
                    })
                    .await
                    .unwrap();
                seqno += 1;
            }
            Some(pb::agent_server_message::Message::ExecServerMessage(exec)) => {
                execs.push(exec.id);
                if execs.len() == 2 && !results_sent {
                    results_sent = true;
                    // Send both results back-to-back before reading more output,
                    // so the second commit can settle the round first.
                    for (exec_id, path) in [(execs[0], "/tmp/a"), (execs[1], "/tmp/b")] {
                        handle
                            .command(TransportCommand::Append {
                                seqno,
                                message: Box::new(read_result(exec_id, path)),
                            })
                            .await
                            .unwrap();
                        seqno += 1;
                        handle
                            .command(TransportCommand::Append {
                                seqno,
                                message: Box::new(stream_close(exec_id)),
                            })
                            .await
                            .unwrap();
                        seqno += 1;
                    }
                }
            }
            _ => {}
        }
    }
    assert_eq!(execs.len(), 2);
    assert_eq!(provider.requests().len(), 2);
}

#[tokio::test]
async fn lite_parallel_tool_results_settle_without_protocol_error() {
    let store = Store::connect_lite().await.unwrap();
    for round in 0..3 {
        run_round(store.clone(), round).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_parallel_tool_results_settle_without_protocol_error() {
    let (directory, store) = fixtures::temp_store().await;
    for round in 0..3 {
        run_round(store.clone(), round).await;
    }
    drop(directory);
}
