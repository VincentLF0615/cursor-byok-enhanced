//! Verifies the resumed tool-round watchdog: a replayed tool round whose
//! client never answers is settled as interrupted after the timeout so the
//! run continues instead of hanging forever.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use cursor_server::{
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        protocol::{connect, proto::agent::v1 as pb},
        TransportCommand, TransportHandle, TransportRegistry,
    },
    model::ConversationId,
    provider::{FinishReason, ModelEvent},
    store::Store,
};
use prost::Message;
use tokio::sync::mpsc;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

enum Frame {
    Message(Box<pb::AgentServerMessage>),
    End(String),
}

struct Session {
    handle: TransportHandle,
    output: mpsc::UnboundedReceiver<Bytes>,
    seqno: i64,
}

impl Session {
    async fn open(registry: &TransportRegistry, request_id: &str) -> Self {
        let handle = registry.get_or_create(request_id).await.unwrap();
        let output = handle.subscribe();
        Self {
            handle,
            output,
            seqno: 0,
        }
    }

    async fn send(&mut self, message: pb::AgentClientMessage) {
        self.handle
            .command(TransportCommand::Append {
                seqno: self.seqno,
                message: Box::new(message),
            })
            .await
            .unwrap();
        self.seqno += 1;
    }

    async fn send_message(&mut self, message: pb::agent_client_message::Message) {
        self.send(pb::AgentClientMessage {
            message: Some(message),
        })
        .await;
    }

    async fn try_next(&mut self, wait: Duration) -> Option<Frame> {
        let frame = match tokio::time::timeout(wait, self.output.recv()).await {
            Ok(Some(frame)) => frame,
            _ => return None,
        };
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            return Some(Frame::End(String::from_utf8_lossy(&payload).to_string()));
        }
        let server = pb::AgentServerMessage::decode(payload).unwrap();
        if let Some(pb::agent_server_message::Message::KvServerMessage(kv)) = &server.message {
            let reply = match &kv.message {
                Some(pb::kv_server_message::Message::GetBlobArgs(_)) => pb::KvClientMessage {
                    id: kv.id,
                    message: Some(pb::kv_client_message::Message::GetBlobResult(
                        pb::GetBlobResult {
                            blob_data: Some(Vec::new()),
                            error: None,
                        },
                    )),
                },
                _ => pb::KvClientMessage {
                    id: kv.id,
                    message: Some(pb::kv_client_message::Message::SetBlobResult(
                        pb::SetBlobResult { error: None },
                    )),
                },
            };
            self.send_message(pb::agent_client_message::Message::KvClientMessage(reply))
                .await;
        }
        Some(Frame::Message(Box::new(server)))
    }

    async fn next_message(&mut self) -> pb::AgentServerMessage {
        match self.try_next(REQUEST_TIMEOUT).await {
            Some(Frame::Message(message)) => *message,
            Some(Frame::End(payload)) => panic!("unexpected EndStream: {payload}"),
            None => panic!("stream closed before a message arrived"),
        }
    }

    async fn next_end(&mut self) -> String {
        loop {
            match self.try_next(REQUEST_TIMEOUT).await {
                Some(Frame::End(payload)) => return payload,
                Some(Frame::Message(_)) | None => {}
            }
        }
    }
}

fn prompt_registry(store: Store, provider: fake_provider::FakeProvider) -> TransportRegistry {
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    TransportRegistry::new(store, Arc::new(provider), PromptCompiler::new(assets))
}

fn pending_state_single(
    tool_name: &str,
    args: serde_json::Value,
) -> pb::ConversationStateStructure {
    let pending = serde_json::json!({
        "role": "assistant",
        "id": "1",
        "content": [
            {"type": "text", "text": "staged"},
            {
                "type": "tool-call",
                "toolCallId": "call-1",
                "toolName": tool_name,
                "args": args
            }
        ],
        "providerOptions": {"cursor": {
            "pendingToolCallStartedAtMs": 12345,
            "pendingToolExecutionContracts": {
                "call-1": {
                    "toolCallId": "call-1",
                    "outerToolName": tool_name,
                    "toolIdentifier": "TEST",
                    "isDynamic": false,
                    "allowedToolNames": []
                }
            }
        }}
    })
    .to_string();
    pb::ConversationStateStructure {
        pending_tool_calls: vec![pending],
        mode: Some(pb::AgentMode::Agent as i32),
        ..Default::default()
    }
}

fn stop_response(model_call_id: &str, text: &str) -> Vec<ModelEvent> {
    vec![
        ModelEvent::Start {
            model_call_id: model_call_id.into(),
        },
        ModelEvent::TextStart,
        ModelEvent::TextDelta(text.into()),
        ModelEvent::TextEnd,
        ModelEvent::Done(FinishReason::Stop),
    ]
}

fn history_text(provider: &fake_provider::FakeProvider, index: usize) -> String {
    serde_json::to_string(&provider.requests()[index].history).unwrap()
}

async fn pump_until<F>(
    session: &mut Session,
    store: &Store,
    mut condition: F,
    collect: &mut Vec<pb::AgentServerMessage>,
) where
    F: FnMut(&Store) -> bool,
{
    let deadline = tokio::time::Instant::now() + REQUEST_TIMEOUT;
    loop {
        if condition(store) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition not met in time; messages={collect:?}"
        );
        if let Some(Frame::Message(message)) = session.try_next(Duration::from_millis(30)).await {
            collect.push(*message);
        }
    }
}

#[tokio::test]
async fn resumed_tool_round_times_out_and_discards_late_results() {
    cursor_server::run::set_resume_tool_timeout(Duration::from_millis(200));
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    let gate = provider.push_gated(stop_response("call-2", "continued after timeout"));
    let registry = prompt_registry(store.clone(), provider.clone());

    let mut resumed = Session::open(&registry, "resume-timeout").await;
    resumed
        .send(pb::AgentClientMessage {
            message: Some(pb::agent_client_message::Message::RunRequest(
                pb::AgentRunRequest {
                    action: Some(pb::ConversationAction {
                        action: Some(pb::conversation_action::Action::ResumeAction(
                            pb::ResumeAction::default(),
                        )),
                        ..Default::default()
                    }),
                    conversation_state: Some(pending_state_single(
                        "Read",
                        serde_json::json!({"path": "/tmp/a"}),
                    )),
                    conversation_id: Some("conversation-timeout".into()),
                    run_id: Some("old-timeout-run".into()),
                    requested_model: Some(pb::RequestedModel {
                        model_id: "test-model".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )),
        })
        .await;

    // The read-only pending call is replayed once.
    let exec_id = loop {
        if let Some(pb::agent_server_message::Message::ExecServerMessage(exec)) =
            resumed.next_message().await.message
        {
            break exec.id;
        }
    };

    // The client never answers; after 200 ms the round is settled and the
    // model continues with the interrupted result.
    let mut collected = Vec::new();
    pump_until(
        &mut resumed,
        &store,
        |_| provider.requests().len() == 1,
        &mut collected,
    )
    .await;
    let history = history_text(&provider, 0);
    assert!(
        history.contains("resumed run received no result"),
        "timeout must be recorded as an interrupted tool result: {history}"
    );
    let records = store
        .pending_call_records(
            &ConversationId::new("conversation-timeout"),
            &["call-1".to_string()],
        )
        .await
        .unwrap();
    assert!(records[0].completed, "timed-out tool call must settle");

    // A late result for the timed-out call is discarded instead of failing
    // the still-running model cycle.
    resumed
        .send_message(pb::agent_client_message::Message::ExecClientMessage(
            pb::ExecClientMessage {
                id: exec_id,
                message: Some(pb::exec_client_message::Message::ReadResult(
                    pb::ReadResult {
                        result: Some(pb::read_result::Result::Success(pb::ReadSuccess {
                            path: "/tmp/a".into(),
                            output: Some(pb::read_success::Output::Content("late".into())),
                            ..Default::default()
                        })),
                    },
                )),
                ..Default::default()
            },
        ))
        .await;
    gate.notify_one();
    let end = resumed.next_end().await;
    let end: serde_json::Value = serde_json::from_str(&end).unwrap();
    assert_eq!(end, serde_json::json!({}));
    assert_eq!(provider.requests().len(), 1);
}
