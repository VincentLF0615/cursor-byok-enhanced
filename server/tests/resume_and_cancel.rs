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
        // A request without an inline RequestContext asks the client over the
        // exec protocol (id 0). Answer like the real client does.
        if let Some(pb::agent_server_message::Message::ExecServerMessage(exec)) = &server.message {
            if exec.id == 0
                && matches!(
                    exec.message,
                    Some(pb::exec_server_message::Message::RequestContextArgs(_))
                )
            {
                self.send_message(pb::agent_client_message::Message::ExecClientControlMessage(
                    pb::ExecClientControlMessage {
                        message: Some(pb::exec_client_control_message::Message::StreamClose(
                            pb::ExecClientStreamClose { id: 0 },
                        )),
                    },
                ))
                .await;
                self.send_message(pb::agent_client_message::Message::ExecClientMessage(
                    pb::ExecClientMessage {
                        id: 0,
                        message: Some(pb::exec_client_message::Message::RequestContextResult(
                            pb::RequestContextResult {
                                result: Some(pb::request_context_result::Result::Success(
                                    pb::RequestContextSuccess {
                                        request_context: Some(pb::RequestContext::default()),
                                        ..Default::default()
                                    },
                                )),
                            },
                        )),
                        ..Default::default()
                    },
                ))
                .await;
            }
        }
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
        .filter(|message| match &message.message {
            Some(pb::agent_server_message::Message::ExecServerMessage(exec)) => !matches!(
                exec.message,
                Some(pb::exec_server_message::Message::RequestContextArgs(_))
            ),
            _ => false,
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
        history.contains("interrupted before it returned a result"),
        "pending tool calls must be recorded as interrupted instead of replayed or dropped: {history}"
    );
    assert!(
        history.contains("call-1") && history.contains("call-2"),
        "pending tool call ids must stay in history as interrupted tool results: {history}"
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
    assert!(
        history.contains("interrupted before it returned a result"),
        "pending tool calls must be settled as interrupted for a new turn: {history}"
    );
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

fn pending_single_call_json(tool_name: &str, args: serde_json::Value) -> String {
    serde_json::json!({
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
    .to_string()
}

fn pending_state_single(
    tool_name: &str,
    args: serde_json::Value,
) -> pb::ConversationStateStructure {
    pb::ConversationStateStructure {
        pending_tool_calls: vec![pending_single_call_json(tool_name, args)],
        mode: Some(pb::AgentMode::Agent as i32),
        ..Default::default()
    }
}

fn pending_state_single_call(
    call_id: &str,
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
                "toolCallId": call_id,
                "toolName": tool_name,
                "args": args
            }
        ],
        "providerOptions": {"cursor": {
            "pendingToolCallStartedAtMs": 12345,
            "pendingToolExecutionContracts": {
                call_id: {
                    "toolCallId": call_id,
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

fn tool_call_response(
    model_call_id: &str,
    call_id: &str,
    name: &str,
    arguments: serde_json::Value,
) -> Vec<ModelEvent> {
    vec![
        ModelEvent::Start {
            model_call_id: model_call_id.into(),
        },
        ModelEvent::ToolCallStart {
            index: 0,
            call_id: call_id.into(),
            name: name.into(),
        },
        ModelEvent::ToolCallArgumentsDelta {
            index: 0,
            delta: arguments.to_string(),
        },
        ModelEvent::ToolCallEnd { index: 0 },
        ModelEvent::Done(FinishReason::ToolUse),
    ]
}

async fn wait_for_run_status(store: &Store, request_id: &str, expected: &str) {
    let deadline = tokio::time::Instant::now() + REQUEST_TIMEOUT;
    while run_status(store, request_id).await.as_deref() != Some(expected) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "run {request_id} did not reach status {expected}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn cancel_settles_pending_round_and_stale_resume_skips_replay() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(tool_call_response(
        "model-call-1",
        "call-1",
        "Shell",
        serde_json::json!({"command": "sleep 5", "block_until_ms": 90000}),
    ));
    provider.push(stop_response("call-2", "resumed after cancel"));
    let registry = prompt_registry(store.clone(), provider.clone());

    let mut active = Session::open(&registry, "active-cancel").await;
    active
        .send(run_request(
            "conversation-cancel",
            "client-run-1",
            user_message_action("run a tool", "user-1"),
            None,
        ))
        .await;
    loop {
        if let Some(pb::agent_server_message::Message::ExecServerMessage(_)) =
            active.next_message().await.message
        {
            break;
        }
    }
    let records = store
        .pending_call_records(
            &ConversationId::new("conversation-cancel"),
            &["call-1".to_string()],
        )
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert!(!records[0].completed);

    // Stop arrives on a stream that only knows the old client run id alias.
    let mut cancel = Session::open(&registry, "client-run-1").await;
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
    let end = active.next_end().await;
    let end: serde_json::Value = serde_json::from_str(&end).unwrap();
    assert_eq!(end["error"]["code"], "canceled");
    wait_for_run_status(&store, "active-cancel", "cancelled").await;

    let records = store
        .pending_call_records(
            &ConversationId::new("conversation-cancel"),
            &["call-1".to_string()],
        )
        .await
        .unwrap();
    assert!(
        records[0].completed,
        "cancel must settle the pending tool call"
    );
    assert!(
        records[0]
            .result_content
            .as_deref()
            .is_some_and(|content| content.contains("cancelled before it completed")),
        "unexpected settled result: {:?}",
        records[0].result_content
    );

    // The client still carries the stale pending assistant; resuming must not
    // re-dispatch the call nor hang.
    let mut resumed = Session::open(&registry, "resume-after-cancel").await;
    resumed
        .send(run_request(
            "conversation-cancel",
            "old-client-run",
            pb::conversation_action::Action::ResumeAction(pb::ResumeAction::default()),
            Some(pending_state_single(
                "Shell",
                serde_json::json!({"command": "sleep 5", "block_until_ms": 90000}),
            )),
        ))
        .await;
    let mut collected = Vec::new();
    pump_until(
        &mut resumed,
        &store,
        |_| provider.requests().len() == 2,
        &mut collected,
    )
    .await;
    assert_eq!(
        exec_count(&collected),
        0,
        "stale side-effecting pending tool call must not be replayed"
    );
    let history = history_text(&provider, 1);
    assert!(
        history.contains("cancelled before it completed"),
        "model context must keep the settled interrupted result: {history}"
    );
    let end = resumed.next_end().await;
    let end: serde_json::Value = serde_json::from_str(&end).unwrap();
    assert_eq!(end, serde_json::json!({}));
    wait_for_run_status(&store, "resume-after-cancel", "completed").await;
}

#[tokio::test]
async fn cancel_with_client_shell_resolution_records_that_result() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(tool_call_response(
        "model-shell",
        "call-1",
        "Shell",
        serde_json::json!({"command": "git commit -m test", "block_until_ms": 90000}),
    ));
    provider.push(stop_response("call-2", "commit result acknowledged"));
    let registry = prompt_registry(store.clone(), provider.clone());

    let mut active = Session::open(&registry, "active-shell").await;
    active
        .send(run_request(
            "conversation-shell",
            "client-shell-run",
            user_message_action("commit", "user-shell-1"),
            None,
        ))
        .await;
    loop {
        if let Some(pb::agent_server_message::Message::ExecServerMessage(_)) =
            active.next_message().await.message
        {
            break;
        }
    }
    let mut cancel = Session::open(&registry, "client-shell-run").await;
    cancel
        .send_message(pb::agent_client_message::Message::ConversationAction(
            pb::ConversationAction {
                action: Some(pb::conversation_action::Action::CancelAction(pb::CancelAction {
                    reason: "user stop".into(),
                    interrupted_pending_tool_call_resolutions: Some(
                        pb::InterruptedPendingToolCallResolutions {
                            resolutions: vec![pb::InterruptedPendingToolCallResolution {
                                tool_call_id: "call-1".into(),
                                resolution: Some(
                                    pb::interrupted_pending_tool_call_resolution::Resolution::ShellResult(
                                        pb::ShellResult {
                                            result: Some(pb::shell_result::Result::Success(
                                                pb::ShellSuccess {
                                                    stdout: "partial commit output".into(),
                                                    stderr: String::new(),
                                                    ..Default::default()
                                                },
                                            )),
                                            ..Default::default()
                                        },
                                    ),
                                ),
                            }],
                        },
                    ),
                })),
                ..Default::default()
            },
        ))
        .await;
    let end = active.next_end().await;
    let end: serde_json::Value = serde_json::from_str(&end).unwrap();
    assert_eq!(end["error"]["code"], "canceled");
    wait_for_run_status(&store, "active-shell", "cancelled").await;

    let records = store
        .pending_call_records(
            &ConversationId::new("conversation-shell"),
            &["call-1".to_string()],
        )
        .await
        .unwrap();
    assert!(records[0].completed);
    assert_eq!(
        records[0].result_content.as_deref(),
        Some("partial commit output"),
        "client-provided interrupted resolution must be the committed result"
    );
    assert!(!records[0].result_is_error);

    // Resuming with the old pending state replays nothing and keeps the
    // client-provided result in the model context.
    let mut resumed = Session::open(&registry, "resume-shell").await;
    resumed
        .send(run_request(
            "conversation-shell",
            "old-shell-run",
            pb::conversation_action::Action::ResumeAction(pb::ResumeAction::default()),
            Some(pending_state_single(
                "Shell",
                serde_json::json!({"command": "git commit -m test", "block_until_ms": 90000}),
            )),
        ))
        .await;
    let mut collected = Vec::new();
    pump_until(
        &mut resumed,
        &store,
        |_| provider.requests().len() == 2,
        &mut collected,
    )
    .await;
    assert_eq!(
        exec_count(&collected),
        0,
        "side-effecting shell must not be replayed on resume"
    );
    let history = history_text(&provider, 1);
    assert!(
        history.contains("partial commit output"),
        "client-provided result must reach the model context: {history}"
    );
    let _ = resumed.next_end().await;
}

#[tokio::test]
async fn resume_does_not_replay_side_effecting_pending_call_without_store_history() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(stop_response("call-1", "did not rerun shell"));
    let registry = prompt_registry(store.clone(), provider.clone());
    let mut resumed = Session::open(&registry, "resume-fresh-shell").await;
    resumed
        .send(run_request(
            "conversation-fresh-shell",
            "old-fresh-run",
            pb::conversation_action::Action::ResumeAction(pb::ResumeAction::default()),
            Some(pending_state_single(
                "Shell",
                serde_json::json!({"command": "git commit -m test", "block_until_ms": 90000}),
            )),
        ))
        .await;
    let mut collected = Vec::new();
    pump_until(
        &mut resumed,
        &store,
        |_| provider.requests().len() == 1,
        &mut collected,
    )
    .await;
    assert_eq!(exec_count(&collected), 0);
    let history = history_text(&provider, 0);
    assert!(
        history.contains("interrupted before it returned a result"),
        "{history}"
    );
    let _ = resumed.next_end().await;
}

#[tokio::test]
async fn resume_replays_read_only_pending_call_and_commits_its_result() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(stop_response("call-2", "read completed after resume"));
    let registry = prompt_registry(store.clone(), provider.clone());
    let mut resumed = Session::open(&registry, "resume-fresh-read").await;
    resumed
        .send(run_request(
            "conversation-fresh-read",
            "old-fresh-read-run",
            pb::conversation_action::Action::ResumeAction(pb::ResumeAction::default()),
            Some(pending_state_single(
                "Read",
                serde_json::json!({"path": "/tmp/a"}),
            )),
        ))
        .await;
    let exec_id = loop {
        if let Some(pb::agent_server_message::Message::ExecServerMessage(exec)) =
            resumed.next_message().await.message
        {
            break exec.id;
        }
    };
    resumed
        .send_message(pb::agent_client_message::Message::ExecClientMessage(
            pb::ExecClientMessage {
                id: exec_id,
                message: Some(pb::exec_client_message::Message::ReadResult(
                    pb::ReadResult {
                        result: Some(pb::read_result::Result::Success(pb::ReadSuccess {
                            path: "/tmp/a".into(),
                            output: Some(pb::read_success::Output::Content("file body".into())),
                            ..Default::default()
                        })),
                    },
                )),
                ..Default::default()
            },
        ))
        .await;
    let mut collected = Vec::new();
    pump_until(
        &mut resumed,
        &store,
        |_| provider.requests().len() == 1,
        &mut collected,
    )
    .await;
    let history = history_text(&provider, 0);
    assert!(history.contains("file body"), "{history}");
    let _ = resumed.next_end().await;
}

#[tokio::test]
async fn context_injection_after_turn_ended_starts_a_new_generation() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(stop_response("call-1", "first answer"));
    provider.push(stop_response("call-2", "second answer"));
    let registry = prompt_registry(store.clone(), provider.clone());
    let mut session = Session::open(&registry, "inject-after-end").await;
    session
        .send(run_request(
            "conversation-after-end",
            "client-after-run",
            user_message_action("first question", "user-after-1"),
            None,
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
    // Keep acknowledging checkpoint Blob frames (Session::try_next does that)
    // until the run finishes, then give the output loop a moment to drop its
    // runtime-action receiver so the injection takes the queued-follow-up path.
    let deadline = tokio::time::Instant::now() + REQUEST_TIMEOUT;
    while run_status(&store, "inject-after-end").await.as_deref() != Some("completed") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "first turn did not complete"
        );
        let _ = session.try_next(Duration::from_millis(30)).await;
    }
    tokio::time::sleep(Duration::from_millis(80)).await;

    session
        .send_message(pb::agent_client_message::Message::ConversationAction(
            pb::ConversationAction {
                action: Some(pb::conversation_action::Action::InjectContextAction(
                    pb::InjectContextAction {
                        injection_id: "after-end-inject".into(),
                        expected_run_id: "inject-after-end".into(),
                        payload: Some(pb::inject_context_action::Payload::UserContext(
                            pb::UserContextInjection {
                                user_message: Some(pb::UserMessage {
                                    text: "follow up after completion".into(),
                                    message_id: "user-after-2".into(),
                                    mode: pb::AgentMode::Agent as i32,
                                    ..Default::default()
                                }),
                                request_context: Some(pb::RequestContext::default()),
                            },
                        )),
                    },
                )),
                ..Default::default()
            },
        ))
        .await;
    let mut followup = Vec::new();
    pump_until(
        &mut session,
        &store,
        |_| provider.requests().len() == 2,
        &mut followup,
    )
    .await;
    let history = history_text(&provider, 1);
    assert!(
        history.contains("follow up after completion"),
        "queued follow-up injection must reach the model context: {history}"
    );
}

#[tokio::test]
async fn background_completion_turn_accepts_cross_transport_follow_up_injection() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    // 1: the old turn dispatches a pending Shell tool call.
    provider.push(tool_call_response(
        "call-model-1",
        "call-1",
        "Shell",
        serde_json::json!({"command": "sleep 30", "block_until_ms": 90000}),
    ));
    // 2: the background completion turn runs a model cycle that stays open so
    // the follow-up has to break it.
    provider.push_pending();
    // 3: cycle after the follow-up injection.
    provider.push(stop_response("call-model-3", "switched to markdown"));
    let registry = prompt_registry(store.clone(), provider.clone());

    let mut old = Session::open(&registry, "run-a").await;
    old.send(run_request(
        "conversation-a",
        "client-a",
        user_message_action("check config", "user-a"),
        None,
    ))
    .await;
    loop {
        if let Some(pb::agent_server_message::Message::ExecServerMessage(_)) =
            old.next_message().await.message
        {
            break;
        }
    }
    let mut stop = Session::open(&registry, "client-a").await;
    stop.send_message(pb::agent_client_message::Message::ConversationAction(
        pb::ConversationAction {
            action: Some(pb::conversation_action::Action::CancelAction(
                pb::CancelAction::default(),
            )),
            ..Default::default()
        },
    ))
    .await;
    let end = old.next_end().await;
    let end: serde_json::Value = serde_json::from_str(&end).unwrap();
    assert_eq!(end["error"]["code"], "canceled");

    // The client dispatches a background completion on its own transport,
    // still carrying the cancelled turn's pending tool call in its state.
    let mut background = Session::open(&registry, "run-b").await;
    background
        .send(run_request(
            "conversation-a",
            "client-b",
            pb::conversation_action::Action::BackgroundTaskCompletionAction(
                pb::BackgroundTaskCompletionAction {
                    completions: vec![pb::BackgroundTaskCompletion {
                        task_id: "task-1".into(),
                        kind: pb::BackgroundTaskKind::Shell as i32,
                        status: pb::BackgroundTaskStatus::Success as i32,
                        title: "terminal".into(),
                        reason: pb::BackgroundTaskCompletionReason::TaskFinished as i32,
                        tool_call_id: Some("call-bg".into()),
                        ..Default::default()
                    }],
                },
            ),
            Some(pending_state_single_call(
                "call-pending-b",
                "Shell",
                serde_json::json!({"command": "sleep 5", "block_until_ms": 90000}),
            )),
        ))
        .await;
    let mut background_frames = Vec::new();
    pump_until(
        &mut background,
        &store,
        |_| provider.requests().len() == 2,
        &mut background_frames,
    )
    .await;
    let background_history = history_text(&provider, 1);
    assert!(
        background_history.contains("interrupted before it returned a result"),
        "the stale pending call must be settled, not replayed or dropped: {background_history}"
    );
    assert_eq!(
        exec_count(&background_frames),
        0,
        "a new turn must not replay the cancelled tool round"
    );

    // The user's follow-up arrives on its own stream, targeted at the old
    // run alias. It must be retargeted to the active background run, break
    // its model cycle and reach the model context exactly once.
    let mut follower = Session::open(&registry, "follow-up-c").await;
    follower
        .send_message(pb::agent_client_message::Message::ConversationAction(
            pb::ConversationAction {
                action: Some(pb::conversation_action::Action::InjectContextAction(
                    pb::InjectContextAction {
                        injection_id: "injection-a".into(),
                        expected_run_id: "client-a".into(),
                        payload: Some(pb::inject_context_action::Payload::UserContext(
                            pb::UserContextInjection {
                                user_message: Some(pb::UserMessage {
                                    text: "switch to direct markdown output".into(),
                                    message_id: "follow-up-msg".into(),
                                    mode: pb::AgentMode::Agent as i32,
                                    ..Default::default()
                                }),
                                request_context: Some(pb::RequestContext::default()),
                            },
                        )),
                    },
                )),
                ..Default::default()
            },
        ))
        .await;
    let mut follower_frames = Vec::new();
    let deadline = tokio::time::Instant::now() + REQUEST_TIMEOUT;
    while provider.requests().len() < 3 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "follow-up injection did not break the background model cycle"
        );
        if let Some(Frame::Message(message)) = background.try_next(Duration::from_millis(20)).await
        {
            background_frames.push(*message);
        }
        if let Some(Frame::Message(message)) = follower.try_next(Duration::from_millis(20)).await {
            follower_frames.push(*message);
        }
    }
    let history = history_text(&provider, 2);
    assert!(
        history.contains("switch to direct markdown output"),
        "follow-up must reach the model context: {history}"
    );
    assert!(
        follower_frames.iter().any(|message| matches!(
            message.message,
            Some(pb::agent_server_message::Message::InteractionUpdate(
                pb::InteractionUpdate {
                    message: Some(pb::interaction_update::Message::ContextInjectionState(
                        pb::ContextInjectionStateUpdate { .. }
                    )),
                }
            ))
        )),
        "origin stream must see the injection delivery state"
    );
    let messages = store
        .load_current_messages(&ConversationId::new("conversation-a"))
        .await
        .unwrap();
    let injected = messages
        .iter()
        .filter(|message| message.runtime_event_id.as_deref() == Some("inject-context:injection-a"))
        .count();
    assert_eq!(injected, 1, "follow-up must be committed exactly once");

    // Let the background turn finish and acknowledge its checkpoint Blobs.
    let deadline = tokio::time::Instant::now() + REQUEST_TIMEOUT;
    loop {
        match background.try_next(Duration::from_millis(30)).await {
            Some(Frame::End(payload)) => {
                let end: serde_json::Value = serde_json::from_str(&payload).unwrap();
                assert_eq!(end, serde_json::json!({}));
                break;
            }
            Some(Frame::Message(_)) | None => {}
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "background turn did not finish after the follow-up"
        );
    }
}

async fn seed_tool_call_for_run(store: &Store, conversation_id: &str, run_id: &str, call_id: &str) {
    let checkpoint = store
        .ensure_conversation(&ConversationId::new(conversation_id))
        .await
        .unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let round_id = format!("{run_id}:round:1");
    sqlx::query(
        "INSERT INTO tool_rounds
         (round_id, run_id, base_checkpoint_id, assistant_json, status, version,
          next_completion_seq, created_at_ms, updated_at_ms)
         VALUES (?, ?, ?, '{}', 'pending', 0, 0, ?, ?)",
    )
    .bind(&round_id)
    .bind(run_id)
    .bind(checkpoint.0)
    .bind(now)
    .bind(now)
    .execute(store.pool())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO tool_round_calls
         (round_id, call_index, call_id, model_call_id, name, arguments_json, status)
         VALUES (?, 0, ?, 'model-call-1', 'Shell', '{}', 'pending')",
    )
    .bind(&round_id)
    .bind(call_id)
    .execute(store.pool())
    .await
    .unwrap();
}

async fn seed_tool_call_origin(
    store: &Store,
    conversation_id: &str,
    run_id: &str,
    status: &str,
    call_id: &str,
) {
    let checkpoint = store
        .ensure_conversation(&ConversationId::new(conversation_id))
        .await
        .unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    sqlx::query(
        "INSERT INTO runs
         (run_id, cursor_request_id, conversation_id, base_checkpoint_id, head_checkpoint_id,
          parent_run_id, parent_tool_call_id, run_kind, subagent_kind, status,
          created_at_ms, updated_at_ms)
         VALUES (?, NULL, ?, ?, ?, NULL, NULL, 'root', NULL, ?, ?, ?)",
    )
    .bind(run_id)
    .bind(conversation_id)
    .bind(checkpoint.0)
    .bind(checkpoint.0)
    .bind(status)
    .bind(now)
    .bind(now)
    .execute(store.pool())
    .await
    .unwrap();
    seed_tool_call_for_run(store, conversation_id, run_id, call_id).await;
}

fn background_shell_completion_request(
    conversation_id: &str,
    run_id: &str,
    tool_call_id: &str,
) -> pb::AgentClientMessage {
    run_request(
        conversation_id,
        run_id,
        pb::conversation_action::Action::BackgroundTaskCompletionAction(
            pb::BackgroundTaskCompletionAction {
                completions: vec![pb::BackgroundTaskCompletion {
                    task_id: "bg-task-1".into(),
                    kind: pb::BackgroundTaskKind::Shell as i32,
                    status: pb::BackgroundTaskStatus::Success as i32,
                    title: "sleep".into(),
                    reason: pb::BackgroundTaskCompletionReason::TaskFinished as i32,
                    tool_call_id: Some(tool_call_id.into()),
                    ..Default::default()
                }],
            },
        ),
        Some(pb::ConversationStateStructure {
            mode: Some(pb::AgentMode::Agent as i32),
            ..Default::default()
        }),
    )
}

async fn collect_until_end(session: &mut Session) -> (String, bool, bool) {
    let mut turn_ended = false;
    let mut exec_seen = false;
    let deadline = tokio::time::Instant::now() + REQUEST_TIMEOUT;
    loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "stream did not end in time"
        );
        match session.try_next(Duration::from_millis(50)).await {
            Some(Frame::End(payload)) => return (payload, turn_ended, exec_seen),
            Some(Frame::Message(message)) => match &message.message {
                Some(pb::agent_server_message::Message::InteractionUpdate(update))
                    if matches!(
                        update.message,
                        Some(pb::interaction_update::Message::TurnEnded(_))
                    ) =>
                {
                    turn_ended = true;
                }
                Some(pb::agent_server_message::Message::ExecServerMessage(exec))
                    if !matches!(
                        exec.message,
                        Some(pb::exec_server_message::Message::RequestContextArgs(_))
                    ) =>
                {
                    exec_seen = true;
                }
                _ => {}
            },
            None => {}
        }
    }
}

#[tokio::test]
async fn stale_background_completion_from_cancelled_generation_is_consumed_without_model_turn() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push_pending();
    let registry = prompt_registry(store.clone(), provider.clone());

    let mut active = Session::open(&registry, "active-run").await;
    active
        .send(run_request(
            "conversation-gate",
            "client-run-a",
            user_message_action("build the thing", "user-a"),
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
    let run_id: String = sqlx::query_scalar(
        "SELECT run_id FROM runs
         WHERE cursor_request_id = 'active-run' AND conversation_id = 'conversation-gate'
         ORDER BY created_at_ms DESC LIMIT 1",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    seed_tool_call_for_run(&store, "conversation-gate", &run_id, "shell-bg-stale").await;

    let mut cancel = Session::open(&registry, "cancel-request").await;
    cancel
        .send(run_request(
            "conversation-gate",
            "client-run-a",
            pb::conversation_action::Action::CancelAction(pb::CancelAction::default()),
            None,
        ))
        .await;
    let cancel_end = cancel.next_end().await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&cancel_end).unwrap(),
        serde_json::json!({})
    );
    wait_for_run_status(&store, "active-run", "cancelled").await;
    let active_end = active.next_end().await;
    let active_end: serde_json::Value = serde_json::from_str(&active_end).unwrap();
    assert_eq!(active_end["error"]["code"], "canceled");
    assert_eq!(provider.requests().len(), 1);

    let invalidated: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM invalidated_generations WHERE run_id = ?)")
            .bind(&run_id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert!(
        invalidated,
        "cancel must persist the invalidated generation marker"
    );

    let mut stale = Session::open(&registry, "stale-completion-b").await;
    stale
        .send(background_shell_completion_request(
            "conversation-gate",
            "client-completion-b",
            "shell-bg-stale",
        ))
        .await;
    let (payload, turn_ended, exec_seen) = collect_until_end(&mut stale).await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&payload).unwrap(),
        serde_json::json!({})
    );
    assert!(
        turn_ended,
        "stale completion must end with an empty turn end"
    );
    assert!(!exec_seen, "stale completion must not dispatch any tool");

    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        provider.requests().len(),
        1,
        "stale completion must not start a model turn"
    );
    let completion_runs: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM runs WHERE cursor_request_id = 'stale-completion-b'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(completion_runs, 0, "stale completion must not claim a run");
    let messages = store
        .load_current_messages(&ConversationId::new("conversation-gate"))
        .await
        .unwrap();
    assert!(
        messages
            .iter()
            .all(|message| message.runtime_event_id.as_deref()
                != Some(
                    "background-completed:BACKGROUND_TASK_KIND_SHELL:bg-task-1:shell-bg-stale"
                )),
        "stale completion must not enter conversation history"
    );

    // A resend of the consumed notification is acknowledged as a duplicate
    // without another model call or tool dispatch.
    let mut resend = Session::open(&registry, "stale-completion-b2").await;
    resend
        .send(background_shell_completion_request(
            "conversation-gate",
            "client-completion-b2",
            "shell-bg-stale",
        ))
        .await;
    let (payload, _turn_ended, exec_seen) = collect_until_end(&mut resend).await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&payload).unwrap(),
        serde_json::json!({})
    );
    assert!(!exec_seen);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(provider.requests().len(), 1);
}

#[tokio::test]
async fn progress_only_background_completion_is_acknowledged_without_model_turn() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    let registry = prompt_registry(store.clone(), provider.clone());

    let mut progress = Session::open(&registry, "progress-completion").await;
    progress
        .send(run_request(
            "conversation-progress",
            "client-progress",
            pb::conversation_action::Action::BackgroundTaskCompletionAction(
                pb::BackgroundTaskCompletionAction {
                    completions: vec![pb::BackgroundTaskCompletion {
                        task_id: "progress-task".into(),
                        kind: pb::BackgroundTaskKind::Shell as i32,
                        status: pb::BackgroundTaskStatus::Success as i32,
                        title: "working".into(),
                        reason: pb::BackgroundTaskCompletionReason::TaskProgress as i32,
                        tool_call_id: Some("progress-call".into()),
                        ..Default::default()
                    }],
                },
            ),
            Some(pb::ConversationStateStructure {
                mode: Some(pb::AgentMode::Agent as i32),
                ..Default::default()
            }),
        ))
        .await;
    let (payload, turn_ended, exec_seen) = collect_until_end(&mut progress).await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&payload).unwrap(),
        serde_json::json!({})
    );
    assert!(turn_ended);
    assert!(!exec_seen);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        provider.requests().is_empty(),
        "progress-only completion must not start a model turn"
    );
    let runs: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM runs WHERE cursor_request_id = 'progress-completion'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(runs, 0);
}

#[tokio::test]
async fn background_completion_from_completed_generation_still_wakes_the_model() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(stop_response("valid-wake", "noted"));
    let registry = prompt_registry(store.clone(), provider.clone());
    seed_tool_call_origin(
        &store,
        "conversation-valid",
        "completed-run-1",
        "completed",
        "shell-valid",
    )
    .await;

    let mut completion = Session::open(&registry, "valid-completion").await;
    completion
        .send(background_shell_completion_request(
            "conversation-valid",
            "client-completion-valid",
            "shell-valid",
        ))
        .await;
    let mut collected = Vec::new();
    pump_until(
        &mut completion,
        &store,
        |_| provider.requests().len() == 1,
        &mut collected,
    )
    .await;
    let deadline = tokio::time::Instant::now() + REQUEST_TIMEOUT;
    while run_status(&store, "valid-completion").await.as_deref() != Some("completed") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "valid completion run did not complete"
        );
        if let Some(Frame::Message(message)) = completion.try_next(Duration::from_millis(30)).await
        {
            collected.push(*message);
        }
    }
    assert_eq!(provider.requests().len(), 1);
    let history = history_text(&provider, 0);
    assert!(
        history.contains("system_notification") && history.contains("kind: shell"),
        "valid background completion must wake the model with the notification: {history}"
    );
}
