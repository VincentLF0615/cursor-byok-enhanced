//! Accepts ordered Cursor Bidi append requests and routes them by request_id.
use prost::Message;

use crate::{
    cursor::{
        compile::action_type_name,
        conversation::TransportCommand,
        protocol::{
            events,
            proto::{agent::v1 as agent, aiserver::v1 as ai},
        },
        transport::{TransportParent, TransportRegistry},
    },
    Error, Result,
};

pub struct DecodedAppend {
    pub request_id: String,
    pub seqno: i64,
    pub message: agent::AgentClientMessage,
}

/// Marks a frame whose sequence number is allocated by the transport when the
/// append is routed (HTTP/2 streams restart their per-stream frame counter).
pub(crate) const AUTO_SEQNO: i64 = i64::MIN;

/// The model an `AgentClientMessage` asks for, if it is a RunRequest. Both
/// requested_model and model_details carry the id across Grok Build versions.
pub fn model_id_of(message: &agent::AgentClientMessage) -> Option<&str> {
    let agent::agent_client_message::Message::RunRequest(request) = message.message.as_ref()?
    else {
        return None;
    };
    request
        .requested_model
        .as_ref()
        .map(|model| model.model_id.as_str())
        .filter(|model| !model.is_empty())
        .or_else(|| {
            request
                .model_details
                .as_ref()
                .map(|model| model.model_id.as_str())
                .filter(|model| !model.is_empty())
        })
}

impl DecodedAppend {
    pub fn model_id(&self) -> Option<&str> {
        model_id_of(&self.message)
    }

    pub fn conversation_id(&self) -> Option<&str> {
        let agent::agent_client_message::Message::RunRequest(request) =
            self.message.message.as_ref()?
        else {
            return None;
        };
        request.conversation_id.as_deref()
    }

    pub fn is_background_task_completion(&self) -> bool {
        self.background_completion_action().is_some()
    }

    pub fn background_completion_action(&self) -> Option<&agent::BackgroundTaskCompletionAction> {
        let agent::agent_client_message::Message::RunRequest(request) =
            self.message.message.as_ref()?
        else {
            return None;
        };
        let agent::conversation_action::Action::BackgroundTaskCompletionAction(action) = request
            .action
            .as_ref()
            .and_then(|action| action.action.as_ref())?
        else {
            return None;
        };
        Some(action)
    }

    pub fn trace_metadata(&self) -> serde_json::Value {
        let seqno = if self.seqno == AUTO_SEQNO {
            serde_json::Value::Null
        } else {
            serde_json::json!(self.seqno)
        };
        let Some(message) = self.message.message.as_ref() else {
            return serde_json::json!({
                "append_seqno": seqno,
                "message_type": "empty",
            });
        };
        let agent::agent_client_message::Message::RunRequest(request) = message else {
            let mut metadata = serde_json::json!({
                "append_seqno": seqno,
                "message_type": client_message_type(message),
            });
            if let agent::agent_client_message::Message::ConversationAction(action) = message {
                let (action_type, injection_id, expected_run_id, user_message_id) =
                    conversation_action_trace(action);
                let (interrupted_resolutions, resolution_tool_call_ids) = action
                    .action
                    .as_ref()
                    .map(interrupted_resolution_summary)
                    .unwrap_or((0, String::new()));
                if let Some(object) = metadata.as_object_mut() {
                    object.insert("action_type".into(), action_type.into());
                    object.insert("injection_id".into(), injection_id.into());
                    object.insert("expected_run_id".into(), expected_run_id.into());
                    object.insert("user_message_id".into(), user_message_id.into());
                    object.insert(
                        "interrupted_resolutions".into(),
                        interrupted_resolutions.into(),
                    );
                    object.insert(
                        "resolution_tool_call_ids".into(),
                        resolution_tool_call_ids.into(),
                    );
                }
            }
            return metadata;
        };
        let (action_type, history_messages, history_images) = request
            .action
            .as_ref()
            .and_then(|action| action.action.as_ref())
            .map(|action| {
                let action_type = action_type_name(action);
                match action {
                    agent::conversation_action::Action::UserMessageAction(user_message) => {
                        let history = user_message.conversation_history.as_ref();
                        (
                            action_type,
                            history.map_or(0, |history| history.messages.len()),
                            history.map_or(0, history_image_count),
                        )
                    }
                    _ => (action_type, 0, 0),
                }
            })
            .unwrap_or(("none", 0, 0));
        let (_, injection_id, expected_run_id, user_message_id) = request
            .action
            .as_ref()
            .and_then(|action| action.action.as_ref())
            .map(conversation_action_ids)
            .unwrap_or(("none", "", "", ""));
        let (interrupted_resolutions, resolution_tool_call_ids) = request
            .action
            .as_ref()
            .and_then(|action| action.action.as_ref())
            .map(interrupted_resolution_summary)
            .unwrap_or((0, String::new()));
        let state = request.conversation_state.as_ref();
        serde_json::json!({
            "append_seqno": seqno,
            "message_type": "run_request",
            "conversation_id": request.conversation_id,
            "model_id": self.model_id(),
            "action_type": action_type,
            "request_run_id": request.run_id.as_deref().unwrap_or(""),
            "injection_id": injection_id,
            "expected_run_id": expected_run_id,
            "user_message_id": user_message_id,
            "interrupted_resolutions": interrupted_resolutions,
            "resolution_tool_call_ids": resolution_tool_call_ids,
            "conversation_history_messages": history_messages,
            "conversation_history_images": history_images,
            "root_message_count": state.map_or(0, |state| state.root_prompt_messages_json.len()),
            "turn_count": state.map_or(0, |state| state.turns.len()),
            "pending_tool_calls": state.map_or(0, |state| state.pending_tool_calls.len()),
            "prefetched_blob_count": request.pre_fetched_blobs.len(),
        })
    }
}

/// Number and tool call ids of client-resolved interrupted pending calls on a
/// `CancelAction` / `UserMessageAction` (ids only, never result bodies).
fn interrupted_resolution_summary(action: &agent::conversation_action::Action) -> (usize, String) {
    use agent::conversation_action::Action;
    let resolutions = match action {
        Action::CancelAction(action) => action.interrupted_pending_tool_call_resolutions.as_ref(),
        Action::UserMessageAction(action) => {
            action.interrupted_pending_tool_call_resolutions.as_ref()
        }
        _ => None,
    };
    let Some(resolutions) = resolutions else {
        return (0, String::new());
    };
    (
        resolutions.resolutions.len(),
        resolutions
            .resolutions
            .iter()
            .map(|resolution| resolution.tool_call_id.as_str())
            .collect::<Vec<_>>()
            .join(","),
    )
}

fn conversation_action_trace(
    action: &agent::ConversationAction,
) -> (&'static str, &str, &str, &str) {
    match action.action.as_ref() {
        Some(action) => conversation_action_ids(action),
        None => ("none", "", "", ""),
    }
}

fn conversation_action_ids(
    action: &agent::conversation_action::Action,
) -> (&'static str, &str, &str, &str) {
    use agent::conversation_action::Action;
    let action_type = action_type_name(action);
    let (injection_id, expected_run_id, user_message_id) = match action {
        Action::UserMessageAction(action) => (
            "",
            "",
            action
                .user_message
                .as_ref()
                .map(|message| message.message_id.as_str())
                .unwrap_or(""),
        ),
        Action::InjectContextAction(action) => {
            let user_message_id = match action.payload.as_ref() {
                Some(agent::inject_context_action::Payload::UserContext(context)) => context
                    .user_message
                    .as_ref()
                    .map(|message| message.message_id.as_str())
                    .unwrap_or(""),
                _ => "",
            };
            (
                action.injection_id.as_str(),
                action.expected_run_id.as_str(),
                user_message_id,
            )
        }
        Action::StartPlanAction(action) => (
            "",
            "",
            action
                .user_message
                .as_ref()
                .map(|message| message.message_id.as_str())
                .unwrap_or(""),
        ),
        Action::SubscriptionNotificationAction(action) => (
            "",
            "",
            action
                .notifications
                .first()
                .map(|message| message.message_id.as_str())
                .unwrap_or(""),
        ),
        _ => ("", "", ""),
    };
    (action_type, injection_id, expected_run_id, user_message_id)
}

fn client_message_type(message: &agent::agent_client_message::Message) -> &'static str {
    use agent::agent_client_message::Message;
    match message {
        Message::RunRequest(_) => "run_request",
        Message::ExecClientMessage(_) => "exec_client_message",
        Message::ExecClientControlMessage(_) => "exec_client_control_message",
        Message::KvClientMessage(_) => "kv_client_message",
        Message::ConversationAction(_) => "conversation_action",
        Message::InteractionResponse(_) => "interaction_response",
        Message::ClientHeartbeat(_) => "client_heartbeat",
        Message::PrewarmRequest(_) => "prewarm_request",
    }
}

fn history_image_count(history: &agent::ConversationHistory) -> usize {
    use agent::{
        conversation_history_message::Message,
        conversation_history_tool_result_content::Content as ToolContent,
        conversation_history_user_content::Content as UserContent,
    };
    history
        .messages
        .iter()
        .map(|message| match message.message.as_ref() {
            Some(Message::User(user)) => user
                .content
                .iter()
                .filter(|content| matches!(content.content, Some(UserContent::Image(_))))
                .count(),
            Some(Message::Tool(tool)) => tool
                .content
                .iter()
                .filter(|content| matches!(content.content, Some(ToolContent::Image(_))))
                .count(),
            _ => 0,
        })
        .sum()
}

/// Extracts the append payload in either wire encoding: raw protobuf bytes in
/// `data_binary` (Cursor 3.29+), or hex in `data` (3.28 and earlier).
pub fn payload(request: &ai::BidiAppendRequest) -> Result<Vec<u8>> {
    if !request.data_binary.is_empty() {
        Ok(request.data_binary.clone())
    } else if !request.data.is_empty() {
        hex::decode(&request.data)
            .map_err(|error| Error::Protocol(format!("invalid BidiAppend hex: {error}")))
    } else {
        Err(Error::Protocol(
            "BidiAppend contains no AgentClientMessage".into(),
        ))
    }
}

/// Whether the append carries a payload that is not an AgentClientMessage.
/// Cursor's Agent Review (bugbot) opens its session this way; those appends
/// belong to the upstream. Empty or malformed appends are client errors and
/// must stay local.
pub fn carries_foreign_payload(request: &ai::BidiAppendRequest) -> bool {
    payload(request)
        .is_ok_and(|payload| agent::AgentClientMessage::decode(payload.as_slice()).is_err())
}

pub fn decode(request: &ai::BidiAppendRequest) -> Result<DecodedAppend> {
    let request_id = request
        .request_id
        .as_ref()
        .map(|id| id.request_id.as_str())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| Error::Protocol("BidiAppend request_id is required".into()))?;
    let payload = payload(request)?;
    let message = match agent::AgentClientMessage::decode(payload.as_slice()) {
        Ok(message) => message,
        Err(error) => {
            // 诊断用：解码失败时把原始报文落盘，便于对齐协议；轻量模式不落盘。
            if !crate::config::lite_mode() {
                let _ = std::fs::write(
                    std::env::temp_dir().join(format!("bidi-dump-{}.bin", request.append_seqno)),
                    &payload,
                );
            }
            return Err(error.into());
        }
    };
    Ok(DecodedAppend {
        request_id: request_id.into(),
        seqno: request.append_seqno,
        message,
    })
}

pub async fn append(
    registry: &TransportRegistry,
    headers: &axum::http::HeaderMap,
    request: DecodedAppend,
    parent: Option<TransportParent>,
) -> Result<ai::BidiAppendResponse> {
    let replace_closing = request.model_id().is_some();
    let handle = registry
        .get_or_create_for_append(&request.request_id, replace_closing)
        .await?;
    handle.set_request_headers(
        crate::cursor::services::auto_review::capture_request_headers(headers),
    );
    let _admission = handle.admit()?;
    if let Some(conversation_id) = request.conversation_id() {
        handle.set_conversation_id(conversation_id)?;
    }
    if let Some(parent) = parent {
        handle.set_parent(parent)?;
    }
    if matches!(
        request.message.message.as_ref(),
        Some(agent::agent_client_message::Message::ClientHeartbeat(_))
    ) {
        handle.emit(&events::heartbeat())?;
    }
    let seqno = if request.seqno == AUTO_SEQNO {
        handle.allocate_append_seqno()
    } else {
        request.seqno
    };
    handle
        .command(TransportCommand::Append {
            seqno,
            message: Box::new(request.message),
        })
        .await?;
    Ok(ai::BidiAppendResponse {})
}
