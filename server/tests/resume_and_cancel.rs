//! Verifies RunRequest action dispatch, pending tool-round resume safety, and
//! cancellation routing across transports.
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

fn pending_tool_round_json() -> String {
    serde_json::json!({
        "role": "assistant",
        "id": "1",
        "content": [
            {"type": "text", "text": "staged"},
            {
                "type": "tool-call",
                "toolCallId": "call-1",
                "toolName": "Read",
                "args": {"path": "/tmp/a"}
            },
            {
                "type": "tool-call",
                "toolCallId": "call-2",
                "toolName": "Grep",
                "args": {"pattern": "x"}
            }
        ],
        "providerOptions": {"cursor": {
            "pendingToolCallStartedAtMs": 12345,
            "pendingToolExecutionContracts": {
                "call-1": {
                    "toolCallId": "call-1",
                    "outerToolName": "Read",
                    "toolIdentifier": "READ",
                    "isDynamic": false,
                    "allowedToolNames": []
                },
                "call-2": {
                    "toolCallId": "call-2",
                    "outerToolName": "Grep",
                    "toolIdentifier": "GREP",
                    "isDynamic": false,
                    "allowedToolNames": []
                }
            }
        }}
    })
    .to_string()
}

fn pending_state() -> pb::ConversationStateStructure {
    pb::ConversationStateStructure {
        pending_tool_calls: vec![pending_tool_round_json()],
        mode: Some(pb::AgentMode::Agent as i32),
        ..Default::default()
    }
}

fn model() -> Option<pb::RequestedModel> {
    Some(pb::RequestedModel {
        model_id: "test-model".into(),
        ..Default::default()
    })
}

fn run_request(
    conversation_id: &str,
    run_id: &str,
    action: pb::conversation_action::Action,
    state: Option<pb::ConversationStateStructure>,
) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                action: Some(pb::ConversationAction {
                    action: Some(action),
                    ..Default::default()
                }),
                conversation_state: state,
                conversation_id: Some(conversation_id.into()),
                run_id: Some(run_id.into()),
                requested_model: model(),
                ..Default::default()
            },
        )),
    }
}

fn user_message_action(text: &str, message_id: &str) -> pb::conversation_action::Action {
    pb::conversation_action::Action::UserMessageAction(pb::UserMessageAction {
        user_message: Some(pb::UserMessage {
            text: text.into(),
            message_id: message_id.into(),
            mode: pb::AgentMode::Agent as i32,
            ..Default::default()
        }),
        request_context: Some(pb::RequestContext::default()),
        ..Default::default()
    })
}

fn inject_context_action(
    injection_id: &str,
    expected_run_id: &str,
    text: &str,
    message_id: &str,
) -> pb::conversation_action::Action {
    pb::conversation_action::Action::InjectContextAction(pb::InjectContextAction {
        injection_id: injection_id.into(),
        expected_run_id: expected_run_id.into(),
        payload: Some(pb::inject_context_action::Payload::UserContext(
            pb::UserContextInjection {
                user_message: Some(pb::UserMessage {
                    text: text.into(),
                    message_id: message_id.into(),
                    mode: pb::AgentMode::Agent as i32,
                    ..Default::default()
                }),
                request_context: Some(pb::RequestContext::default()),
            },
        )),
    })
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

async fn run_status(store: &Store, cursor_request_id: &str) -> Option<String> {
    sqlx::query_scalar(
        "SELECT status FROM runs WHERE cursor_request_id = ? ORDER BY created_at_ms DESC LIMIT 1",
    )
    .bind(cursor_request_id)
    .fetch_optional(store.pool())
    .await
    .unwrap()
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

fn exec_count(messages: &[pb::AgentServerMessage]) -> usize {
    messages
        .iter()
        .filter(|message| {
            matches!(
                message.message,
                Some(pb::agent_server_message::Message::ExecServerMessage(_))
            )
        })
        .count()
}

#[tokio::test]
async fn inject_context_run_request_starts_a_turn_instead_of_resuming_pending_tools() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(stop_response("call-1", "answered follow up"));
    let registry = prompt_registry(store.clone(), provider.clone());
    let mut session = Session::open(&registry, "inject-run").await;
    session
        .send(run_request(
            "conversation",
            "old-run",
            inject_context_action("inject-1", "old-run", "follow up", "inject-msg-1"),
            Some(pending_state()),
        ))
        .await;

    let mut collected = Vec::new();
    pump_until(
        &mut session,
        &store,
        |_| provider.requests().len() == 1,
        &mut collected,
    )
    .await;
    assert_eq!(provider.requests().len(), 1);
    assert_eq!(
        exec_count(&collected),
        0,
        "pending tools must not be replayed for an InjectContext turn"
    );
    let history = history_text(&provider, 0);
    assert!(
        history.contains("follow up"),
        "injected user message must reach the model context: {history}"
    );
    assert!(
        !history.contains("call-1"),
        "pending tools must stay ignored: {history}"
    );
    let messages = store
        .load_current_messages(&ConversationId::new("conversation"))
        .await
        .unwrap();
    assert!(messages.iter().any(|message| {
        message.runtime_event_id.as_deref() == Some("inject-context:inject-1")
            && serde_json::to_string(&message.content)
                .unwrap()
                .contains("follow up")
    }));
}

#[tokio::test]
async fn start_plan_run_request_starts_a_turn_with_its_user_message() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(stop_response("call-1", "plan accepted"));
    let registry = prompt_registry(store.clone(), provider.clone());
    let mut session = Session::open(&registry, "plan-run").await;
    session
        .send(run_request(
            "conversation",
            "old-run",
            pb::conversation_action::Action::StartPlanAction(pb::StartPlanAction {
                user_message: Some(pb::UserMessage {
                    text: "plan this task".into(),
                    message_id: "plan-msg-1".into(),
                    mode: pb::AgentMode::Plan as i32,
                    ..Default::default()
                }),
                request_context: Some(pb::RequestContext::default()),
                is_spec: false,
            }),
            Some(pending_state()),
        ))
        .await;

    let mut collected = Vec::new();
    pump_until(
        &mut session,
        &store,
        |_| provider.requests().len() == 1,
        &mut collected,
    )
    .await;
    assert_eq!(exec_count(&collected), 0);
    let history = history_text(&provider, 0);
    assert!(history.contains("plan this task"), "{history}");
    assert!(!history.contains("call-1"), "{history}");
}

#[tokio::test]
async fn unsupported_run_request_action_is_rejected_without_replaying_pending_tools() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    let registry = prompt_registry(store.clone(), provider.clone());
    let mut session = Session::open(&registry, "shell-run").await;
    session
        .send(run_request(
            "conversation",
            "old-run",
            pb::conversation_action::Action::ShellCommandAction(pb::ShellCommandAction::default()),
            Some(pending_state()),
        ))
        .await;

    let mut collected = Vec::new();
    let terminal = loop {
        match session.try_next(REQUEST_TIMEOUT).await {
            Some(Frame::End(payload)) => break payload,
            Some(Frame::Message(message)) => collected.push(*message),
            None => panic!("no terminal frame"),
        }
    };
    let terminal: serde_json::Value = serde_json::from_str(&terminal).unwrap();
    assert_eq!(terminal["error"]["code"], "invalid_argument");
    assert!(terminal["error"]["message"]
        .as_str()
        .unwrap()
        .contains("unsupported Cursor RunRequest action: ShellCommandAction"));
    assert_eq!(exec_count(&collected), 0);
    assert!(provider.requests().is_empty());
}

#[tokio::test]
async fn run_request_with_cancel_action_cancels_the_active_run() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push_pending();
    let registry = prompt_registry(store.clone(), provider.clone());

    let mut active = Session::open(&registry, "active-run").await;
    active
        .send(run_request(
            "conversation-cancel",
            "client-run-1",
            user_message_action("long task", "user-1"),
            None,
        ))
        .await;
    let mut collected = Vec::new();
    pump_until(
        &mut active,
        &store,
        |_| provider.requests().len() == 1,
        &mut collected,
    )
    .await;

    let mut cancel = Session::open(&registry, "cancel-request").await;
    cancel
        .send(run_request(
            "conversation-cancel",
            "client-run-1",
            pb::conversation_action::Action::CancelAction(pb::CancelAction::default()),
            None,
        ))
        .await;
    let cancel_end = cancel.next_end().await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&cancel_end).unwrap(),
        serde_json::json!({})
    );

    let active_end = active.next_end().await;
    let active_end: serde_json::Value = serde_json::from_str(&active_end).unwrap();
    assert_eq!(active_end["error"]["code"], "canceled");

    let deadline = tokio::time::Instant::now() + REQUEST_TIMEOUT;
    while run_status(&store, "active-run").await.as_deref() != Some("cancelled") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "active run did not finish as cancelled"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(provider.requests().len(), 1);
}

#[tokio::test]
async fn cancel_on_request_alias_transport_stops_resumed_tool_round_and_ignores_late_result() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    let registry = prompt_registry(store.clone(), provider.clone());

    let mut resumed = Session::open(&registry, "resume-request").await;
    resumed
        .send(run_request(
            "conversation-resume",
            "old-client-run",
            pb::conversation_action::Action::ResumeAction(pb::ResumeAction::default()),
            Some(pending_state()),
        ))
        .await;
    let exec_id = loop {
        if let Some(pb::agent_server_message::Message::ExecServerMessage(exec)) =
            resumed.next_message().await.message
        {
            break exec.id;
        }
    };
    assert_eq!(provider.requests().len(), 0);

    // A cancel stream that reuses the old client run id (alias) and carries no
    // conversation id must still reach the resuming transport.
    let mut cancel = Session::open(&registry, "old-client-run").await;
    cancel
        .send_message(pb::agent_client_message::Message::ConversationAction(
            pb::ConversationAction {
                action: Some(pb::conversation_action::Action::CancelAction(
                    pb::CancelAction::default(),
                )),
                ..Default::default()
            },
        ))
        .await;

    let resumed_end = resumed.next_end().await;
    let resumed_end: serde_json::Value = serde_json::from_str(&resumed_end).unwrap();
    assert_eq!(resumed_end["error"]["code"], "canceled");
    let deadline = tokio::time::Instant::now() + REQUEST_TIMEOUT;
    while run_status(&store, "resume-request").await.as_deref() != Some("cancelled") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "resumed tool round did not finish as cancelled"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // A late tool result from the cancelled tool round must not restart the run.
    // The transport may already be closing; either the append is rejected or
    // the late result is ignored without starting a model call.
    let late = resumed
        .handle
        .command(TransportCommand::Append {
            seqno: resumed.seqno,
            message: Box::new(pb::AgentClientMessage {
                message: Some(pb::agent_client_message::Message::ExecClientMessage(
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
                )),
            }),
        })
        .await;
    assert!(
        late.is_err(),
        "late tool results must not be accepted after the cancelled transport closed"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(provider.requests().is_empty());
    assert_eq!(
        run_status(&store, "resume-request").await.as_deref(),
        Some("cancelled")
    );
}

#[tokio::test]
async fn cancel_action_without_conversation_binding_does_not_cancel_other_runs() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push_pending();
    let registry = prompt_registry(store.clone(), provider.clone());

    let mut active = Session::open(&registry, "bound-run").await;
    active
        .send(run_request(
            "conversation-bound",
            "run-bound",
            user_message_action("task", "user-bound"),
            None,
        ))
        .await;
    let mut collected = Vec::new();
    pump_until(
        &mut active,
        &store,
        |_| provider.requests().len() == 1,
        &mut collected,
    )
    .await;

    let mut stranger = Session::open(&registry, "unknown-request").await;
    stranger
        .send_message(pb::agent_client_message::Message::ConversationAction(
            pb::ConversationAction {
                action: Some(pb::conversation_action::Action::CancelAction(
                    pb::CancelAction::default(),
                )),
                ..Default::default()
            },
        ))
        .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        run_status(&store, "bound-run").await.as_deref(),
        Some("running")
    );
    assert!(active.try_next(Duration::from_millis(50)).await.is_none());
}

#[tokio::test]
async fn injection_from_another_transport_breaks_an_active_resumed_tool_round() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(stop_response("call-1", "answered after follow up"));
    let registry = prompt_registry(store.clone(), provider.clone());

    let mut resumed = Session::open(&registry, "resume-followup").await;
    resumed
        .send(run_request(
            "conversation-followup",
            "old-followup-run",
            pb::conversation_action::Action::ResumeAction(pb::ResumeAction::default()),
            Some(pending_state()),
        ))
        .await;
    let exec_count = loop {
        if let Some(pb::agent_server_message::Message::ExecServerMessage(_)) =
            resumed.next_message().await.message
        {
            break 1;
        }
    };
    assert_eq!(exec_count, 1);
    assert_eq!(provider.requests().len(), 0);

    let mut follower = Session::open(&registry, "followup-request").await;
    follower
        .send_message(pb::agent_client_message::Message::ConversationAction(
            pb::ConversationAction {
                action: Some(inject_context_action(
                    "follow-up-inject",
                    "old-followup-run",
                    "new user question",
                    "followup-msg",
                )),
                ..Default::default()
            },
        ))
        .await;

    let mut follower_events = Vec::new();
    let deadline = tokio::time::Instant::now() + REQUEST_TIMEOUT;
    while provider.requests().is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "follow-up injection did not restart the model cycle"
        );
        if let Some(Frame::Message(message)) = follower.try_next(Duration::from_millis(30)).await {
            follower_events.push(*message);
        }
        let _ = resumed.try_next(Duration::from_millis(10)).await;
    }
    let history = history_text(&provider, 0);
    assert!(
        history.contains("new user question"),
        "follow-up must be in the model context: {history}"
    );
    let queued = follower_events.iter().any(|message| {
        matches!(
            message.message,
            Some(pb::agent_server_message::Message::InteractionUpdate(
                pb::InteractionUpdate {
                    message: Some(pb::interaction_update::Message::ContextInjectionState(
                        pb::ContextInjectionStateUpdate { .. }
                    )),
                }
            ))
        )
    });
    assert!(queued, "origin stream must see queued/delivered state");
    assert_eq!(
        run_status(&store, "resume-followup").await.as_deref(),
        Some("running")
    );
}
