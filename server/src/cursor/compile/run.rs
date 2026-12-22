//! Compiles an AgentRunRequest into a PreparedRun.
use std::collections::{BTreeMap, HashMap};

use uuid::Uuid;

use crate::{
    cursor::prompting::{Mode, PromptCompiler},
    cursor::{
        checkpoint::messages,
        checkpoint::CheckpointBuilder,
        protocol::proto::agent::v1 as pb,
        services::blob_sync::BlobSynchronizer,
        services::context_sync::RequestContextSynchronizer,
        tools::runtime::{ExecContext, SubagentModel},
    },
    model::{
        CanonicalMessage, CheckpointId, ContentPart, ConversationId, MessageContent, ModelLatency,
        ModelSpec, Origin, PreparedRun, PromptSpec, RecoveredToolRound, Role, RunAction, RunId,
        RunKind, ToolCallContent, ToolResultContent,
    },
    store::{BlobId, Store},
    Error, Result,
};

use super::{
    action_type_name, break_messages, context, insert_messages, interrupted_tool_results, model,
    runtime_action_name, INTERRUPTED_TOOL_RESULT,
};

struct ActionProjection {
    mode: i32,
    turn_user: Option<pb::UserMessage>,
    action_context: String,
    event_id: Option<String>,
    input_id: Option<String>,
    starts_turn: bool,
    compacting: bool,
    background_completion: bool,
    /// Precompiled runtime message for actions that do not carry a user turn
    /// template (system context injection).
    precompiled: Option<CanonicalMessage>,
    /// Additional runtime user messages for subscription notifications.
    extra_turn_users: Vec<pb::UserMessage>,
}

impl ActionProjection {
    fn resume(mode: i32) -> Self {
        Self {
            mode,
            turn_user: None,
            action_context: String::new(),
            event_id: None,
            input_id: None,
            starts_turn: false,
            compacting: false,
            background_completion: false,
            precompiled: None,
            extra_turn_users: Vec::new(),
        }
    }
}

pub struct CursorRunContext {
    pub request_id: String,
    pub mode: i32,
    pub turn_user: Option<pb::UserMessage>,
    pub exec: ExecContext,
    pub dynamic_tools: BTreeMap<String, pb::McpToolDefinition>,
    pub checkpoint_prompt: PromptSpec,
    pub compacting: bool,
    pub background_completion: bool,
    /// Cursor's Task/subagent model overrides for this request, kept so the
    /// registry can hand them to subagent runs that use a different model.
    pub subagent_overrides: Vec<(
        crate::model::SubagentKind,
        crate::model::SubagentModelOverride,
    )>,
    /// Kept so a completion notification arriving on an active stream can be
    /// compiled into the same context the initial Run used.
    pub request_context: pb::RequestContext,
}

pub(crate) struct PrepareDependencies<'a> {
    pub compiler: &'a PromptCompiler,
    pub store: &'a Store,
    pub checkpoint: &'a CheckpointBuilder,
    pub blob_sync: &'a BlobSynchronizer,
    pub context_sync: &'a RequestContextSynchronizer,
    pub local_rules_dir: Option<&'a std::path::Path>,
    /// Parent Cursor request id from the `x-parent-request-id` header. Task
    /// subagent runs carry it while their own request omits the parent's
    /// selected model parameters.
    pub parent_request_id: Option<&'a str>,
    /// The model the parent request resolved to, when still known.
    pub parent_model: Option<&'a ModelSpec>,
    /// Cursor's Task/subagent model overrides from the parent request, kept
    /// for subagent runs that use a different model than the parent.
    pub parent_overrides: Option<
        &'a [(
            crate::model::SubagentKind,
            crate::model::SubagentModelOverride,
        )],
    >,
    /// Cursor auth/client headers from the transport that opened this Run; the
    /// official Auto-Review classifier reuses them for the user's account.
    pub request_headers: &'a [(String, String)],
}

pub(crate) async fn prepare(
    request_id: &str,
    request: &pb::AgentRunRequest,
    dependencies: PrepareDependencies<'_>,
) -> Result<(PreparedRun, CursorRunContext)> {
    let PrepareDependencies {
        compiler,
        store,
        checkpoint,
        blob_sync,
        context_sync,
        local_rules_dir,
        parent_request_id,
        parent_model,
        parent_overrides,
        request_headers,
    } = dependencies;
    checkpoint
        .import_prefetched(&request.pre_fetched_blobs)
        .await?;
    let conversation_id = ConversationId::new(
        request
            .conversation_id
            .clone()
            .unwrap_or_else(|| request_id.into()),
    );
    let run_id = execution_run_id(request_id);
    let mut base_messages = if request.conversation_state.is_some() {
        Some(
            checkpoint
                .hydrate_messages(request.conversation_state.as_ref())
                .await?,
        )
    } else {
        None
    };
    if let Some(trace) = blob_sync.trace() {
        let hydrated_messages = base_messages.as_deref().unwrap_or_default();
        let hydrated_images = hydrated_messages
            .iter()
            .map(|message| match &message.content {
                MessageContent::Parts { parts } => parts
                    .iter()
                    .filter(|part| matches!(part, ContentPart::Image { .. }))
                    .count(),
                _ => 0,
            })
            .sum::<usize>();
        let history = request
            .action
            .as_ref()
            .and_then(|action| action.action.as_ref())
            .and_then(|action| match action {
                pb::conversation_action::Action::UserMessageAction(action) => {
                    action.conversation_history.as_ref()
                }
                _ => None,
            });
        let summary = serde_json::json!({
            "checkpoint_root_count": request.conversation_state.as_ref().map_or(0, |state| state.root_prompt_messages_json.len()),
            "checkpoint_turn_count": request.conversation_state.as_ref().map_or(0, |state| state.turns.len()),
            "conversation_history_message_count": history.map_or(0, |history| history.messages.len()),
            "hydrated_message_count": hydrated_messages.len(),
            "hydrated_image_count": hydrated_images,
            "selected_source": "root_prompt_messages_json",
        });
        let encoded = serde_json::to_vec(&summary)?;
        trace.artifact("history_projection", "byok_server", &encoded, summary);
    }
    let mut request_context = context::hydrate(request, context_sync).await?;
    if let Some(rules_dir) = local_rules_dir {
        context::merge_local_rules(&mut request_context, rules_dir);
    }
    let request_context = request_context;
    if request_context
        .env
        .as_ref()
        .and_then(|env| env.smart_mode_classifier_auto_mode_enabled)
        == Some(true)
    {
        tracing::info!(
            conversation_id = %conversation_id,
            "Auto-Review enabled for Cursor run"
        );
    }
    let mcp_mode = context::mcp_catalog_mode(&request_context);
    // Compact rendering is a projection detail: the persisted request-context
    // message is never rewritten, only the model-facing copy is replaced.
    let request_context_override = (mcp_mode == context::McpCatalogMode::Compact)
        .then(|| break_messages::compile_request_context_text(&request_context, mcp_mode))
        .transpose()?;
    let ActionProjection {
        mode: mode_number,
        mut turn_user,
        action_context,
        mut event_id,
        input_id,
        starts_turn,
        compacting,
        background_completion,
        precompiled,
        extra_turn_users,
    } = action(request, |tool_call_id| {
        checkpoint.subagent_id_for_tool_call(tool_call_id)
    })?;
    let checkpoint_mode = if request.subagent_type_name.is_some() {
        Mode::Subagent
    } else {
        mode_from_proto(mode_number)?
    };
    let subagent_model_overrides = model::overrides(request)?;
    let mut model = model::requested_model(request)?;
    let requested_parameters = model.reasoning.effort.is_some();
    if let Some(configured_model) = store.model(&model.model_id).await? {
        configured_model.configure(&mut model);
    }
    let inherited = if requested_parameters {
        None
    } else {
        inherit_subagent_model_parameters(
            &mut model,
            &subagent_model_overrides,
            parent_overrides,
            parent_model,
        )
    };
    tracing::info!(
        model_id = %model.model_id,
        effort = model.reasoning.effort.as_deref().unwrap_or(""),
        fast = model.latency == ModelLatency::Fast,
        context = model.context_window_tokens.unwrap_or_default(),
        subagent = parent_request_id.is_some() || request.subagent_type_name.is_some(),
        inherited = inherited.unwrap_or(""),
        overrides = ?describe_overrides(&subagent_model_overrides),
        "resolved run model"
    );
    let dynamic = context::dynamic_mcp(request, &request_context)?;
    let subagents_disabled = subagent_model_overrides
        .first()
        .is_some_and(|(_, selection)| {
            matches!(selection, crate::model::SubagentModelOverride::Disabled)
        });
    let mut checkpoint_prompt = compiler.prompt_spec(
        checkpoint_mode,
        &model,
        &dynamic
            .values()
            .map(|(_, definition)| definition.clone())
            .collect::<Vec<_>>(),
        request.suppress_subagent_progress_update_tool == Some(true),
    )?;
    if subagents_disabled {
        checkpoint_prompt.tools.retain(|tool| tool.name != "Task");
    }
    // Compact catalogues tell the model to fetch schemas through `GetMcpTools`.
    // Modes whose manifest omits that tool (Ask/Plan/Debug/Multitask) receive
    // its built-in definition for this run so the guidance stays actionable.
    if mcp_mode == context::McpCatalogMode::Compact
        && !checkpoint_prompt
            .tools
            .iter()
            .any(|tool| tool.name == "GetMcpTools")
    {
        if let Some(tool) = compiler.builtin_tool("GetMcpTools") {
            checkpoint_prompt.tools.push(tool);
        }
    }
    let prompt = if compacting {
        compiler.prompt_spec(Mode::Compaction, &model, &[], false)?
    } else {
        checkpoint_prompt.clone()
    };
    let proposed_base_checkpoint_id = match base_messages.as_mut() {
        Some(messages) if !messages.is_empty() => {
            validate_prompt_root(messages)?;
            messages.retain(|message| {
                !(message.role == Role::System && message.origin == Origin::Prompt)
            });
            store.import_checkpoint(&conversation_id, messages).await?
        }
        Some(_) | None => store.ensure_conversation(&conversation_id).await?,
    };
    let mut base_checkpoint_id = match input_id.as_deref() {
        Some(input_id) => {
            store
                .anchor_input(&conversation_id, input_id, proposed_base_checkpoint_id)
                .await?
        }
        None => proposed_base_checkpoint_id,
    };
    let mut projected_user_context = if input_id.is_some() && !compacting && !background_completion
    {
        break_messages::compile_request_context(
            "identity",
            &request_context,
            base_messages.as_deref().unwrap_or_default(),
            mcp_mode,
        )?
    } else {
        None
    };
    if event_id.is_none() {
        if let (Some(input_id), Some(user)) = (input_id.as_deref(), turn_user.as_ref()) {
            event_id = Some(
                break_messages::user_event_id(
                    input_id,
                    checkpoint_mode,
                    user,
                    &request_context,
                    &action_context,
                    projected_user_context
                        .as_ref()
                        .map(|message| &message.content),
                    compiler,
                    blob_sync,
                )
                .await?,
            );
        }
    }
    let existing_runtime = match event_id.as_deref() {
        Some(event_id) => {
            store
                .message(&conversation_id, &format!("runtime:{event_id}"))
                .await?
        }
        _ => None,
    };
    let request_context_message = match event_id.as_deref() {
        Some(event_id) if !compacting && !background_completion => {
            let message_id = format!("request-context:{event_id}");
            match store.message(&conversation_id, &message_id).await? {
                Some(message) => Some(message),
                None if input_id.is_some() => projected_user_context.take().map(|mut message| {
                    message.message_id = message_id;
                    message
                }),
                None => break_messages::compile_request_context(
                    event_id,
                    &request_context,
                    base_messages.as_deref().unwrap_or_default(),
                    mcp_mode,
                )?,
            }
        }
        _ => None,
    };
    let mut initial_messages = if compacting {
        Vec::new()
    } else if let Some(message) = precompiled {
        let message = existing_runtime.unwrap_or(message);
        request_context_message
            .into_iter()
            .chain(std::iter::once(message))
            .collect()
    } else {
        match (turn_user.clone(), event_id) {
            (Some(mut user), Some(event_id)) if background_completion => {
                let (message, text) = match existing_runtime {
                    Some(message) => {
                        let text = runtime_message_text(&message)?;
                        (message, text)
                    }
                    None => {
                        break_messages::compile_background(
                            event_id,
                            &user,
                            &request_context,
                            &action_context,
                            blob_sync,
                        )
                        .await?
                    }
                };
                user.text = text;
                turn_user = Some(user);
                vec![message]
            }
            (Some(user), Some(event_id)) => {
                let runtime = match existing_runtime {
                    Some(message) => message,
                    None => {
                        break_messages::compile(
                            event_id,
                            checkpoint_mode,
                            &user,
                            &request_context,
                            &action_context,
                            compiler,
                            blob_sync,
                        )
                        .await?
                    }
                };
                let mut messages: Vec<CanonicalMessage> = request_context_message
                    .into_iter()
                    .chain(std::iter::once(runtime))
                    .collect();
                for extra in &extra_turn_users {
                    let extra_event = format!("subscription-notification:{}", extra.message_id);
                    messages.push(
                        break_messages::compile(
                            extra_event,
                            checkpoint_mode,
                            extra,
                            &request_context,
                            "",
                            compiler,
                            blob_sync,
                        )
                        .await?,
                    );
                }
                messages
            }
            (None, None) => Vec::new(),
            _ => {
                return Err(Error::Protocol(
                    "Cursor action has an incomplete runtime event".into(),
                ))
            }
        }
    };
    // ---- Pending tool round guard -----------------------------------------
    // The client's conversation_state may still carry a pending assistant from
    // a cancelled run. A tool call the engine already dispatched must never be
    // re-dispatched; it is settled from the store / client resolutions instead
    // (resume guard), and a new turn records it as interrupted rather than
    // dropping it from history.
    let pending = if compacting {
        None
    } else {
        decode_pending_round(request, !starts_turn)?
    };
    let mut pending_messages: Vec<CanonicalMessage> = Vec::new();
    let mut resume_pending_round: Option<RecoveredToolRound> = None;
    let mut resolved_base_override: Option<CheckpointId> = None;
    if let Some(pending) = pending {
        let call_ids: Vec<String> = pending
            .round
            .calls
            .iter()
            .map(|call| call.call_id.clone())
            .collect();
        let records = store
            .pending_call_records(&conversation_id, &call_ids)
            .await?;
        let mut results: HashMap<String, (String, bool)> = HashMap::new();
        for resolution in interrupted_tool_results(action_interrupted_resolutions(request)) {
            results.insert(
                resolution.call_id,
                (resolution.content, resolution.is_error),
            );
        }
        for record in &records {
            if record.completed {
                let (content, is_error) = match &record.result_content {
                    Some(content) => (content.clone(), record.result_is_error),
                    None => (INTERRUPTED_TOOL_RESULT.to_string(), true),
                };
                results
                    .entry(record.call_id.clone())
                    .or_insert((content, is_error));
            }
        }
        if starts_turn {
            // The engine head the client's state resolves to may already
            // contain the settled results (the client's state was empty or
            // matches a newer checkpoint). Never duplicate them in history.
            let base_messages_now = store.load_checkpoint_messages(base_checkpoint_id).await?;
            let already_settled = pending.round.calls.iter().any(|call| {
                base_messages_now.iter().any(|message| {
                    matches!(
                        &message.content,
                        MessageContent::ToolResult(result) if result.call_id == call.call_id
                    )
                })
            });
            if already_settled {
                tracing::info!(
                    conversation_id = %conversation_id,
                    request_id,
                    pending_tool_calls = call_ids.len(),
                    tool_call_ids = call_ids.join(","),
                    "pending tool calls from conversation state are already settled in the base checkpoint"
                );
            } else {
                pending_messages =
                    pending_round_messages(&pending, &results, INTERRUPTED_TOOL_RESULT);
                tracing::info!(
                    conversation_id = %conversation_id,
                    request_id,
                    pending_tool_calls = call_ids.len(),
                    tool_call_ids = call_ids.join(","),
                    resolved = results.len(),
                    stored_records = records.len(),
                    "settling pending tool calls from conversation state as interrupted for new turn"
                );
            }
        } else {
            // Read-only calls are idempotent: a checkpoint recovery may replay
            // them (the client answers them again, guarded by the resume
            // watchdog). Any side-effecting call blocks the whole replay: the
            // client may already have executed it before the run was
            // interrupted, so it is settled from the store / client
            // resolutions instead of being dispatched a second time.
            let replay_safe = pending
                .round
                .calls
                .iter()
                .all(|call| replay_safe_tool(&call.name));
            if replay_safe {
                tracing::info!(
                    conversation_id = %conversation_id,
                    request_id,
                    calls = call_ids.len(),
                    tool_call_ids = call_ids.join(","),
                    "replaying pending tool round from conversation state"
                );
                resume_pending_round = Some(pending.round.clone());
            } else {
                let blocked = pending
                    .round
                    .calls
                    .iter()
                    .filter(|call| !replay_safe_tool(&call.name))
                    .map(|call| call.name.as_str())
                    .collect::<Vec<_>>()
                    .join(",");
                if let Some(head) = settled_store_head(store, &records, &call_ids).await? {
                    resolved_base_override = Some(head);
                } else {
                    pending_messages =
                        pending_round_messages(&pending, &results, INTERRUPTED_TOOL_RESULT);
                }
                tracing::info!(
                    conversation_id = %conversation_id,
                    request_id,
                    calls = call_ids.len(),
                    tool_call_ids = call_ids.join(","),
                    stored_records = records.len(),
                    unsafe_tools = blocked.as_str(),
                    using_store_head = resolved_base_override.is_some(),
                    "skipping replay of pending tool round; settling as interrupted"
                );
            }
        }
    }
    if let Some(head) = resolved_base_override {
        base_checkpoint_id = head;
    }
    if !pending_messages.is_empty() {
        pending_messages.extend(initial_messages);
        initial_messages = pending_messages;
    }
    let (base_checkpoint_id, reused) = store
        .match_checkpoint_prefix(&conversation_id, base_checkpoint_id, &initial_messages)
        .await?;
    initial_messages.drain(..reused);
    let run_action = if compacting {
        RunAction::Compact
    } else if starts_turn {
        RunAction::Start
    } else {
        RunAction::Resume {
            pending_tool_round: resume_pending_round,
        }
    };
    let action_name = request
        .action
        .as_ref()
        .and_then(|action| action.action.as_ref())
        .map(action_type_name)
        .unwrap_or("none");
    let pending_tool_calls = request
        .conversation_state
        .as_ref()
        .map_or(0, |state| state.pending_tool_calls.len());
    tracing::info!(
        conversation_id = %conversation_id,
        request_id,
        action = action_name,
        starts_turn,
        compacting,
        background_completion,
        pending_tool_calls,
        resume_with_pending_tools = matches!(
            &run_action,
            RunAction::Resume {
                pending_tool_round: Some(_)
            }
        ),
        "classified Cursor RunRequest action"
    );
    if pending_tool_calls > 0 && compacting {
        tracing::info!(
            conversation_id = %conversation_id,
            request_id,
            action = action_name,
            pending_tool_calls,
            "ignoring pending tool calls from conversation state while compacting"
        );
    }
    let exec = exec_context(
        request,
        &request_context,
        &conversation_id,
        &model.model_id,
        subagents_disabled,
        &subagent_model_overrides,
        request_headers,
    );
    Ok((
        PreparedRun {
            run_id,
            cursor_request_id: Some(request_id.into()),
            conversation_id,
            kind: RunKind::Root,
            model,
            prompt,
            initial_messages,
            action: run_action,
            base_checkpoint_id,
            request_context_override,
        },
        CursorRunContext {
            request_id: request_id.into(),
            mode: mode_number,
            turn_user,
            exec,
            dynamic_tools: dynamic
                .into_iter()
                .map(|(name, (wire, _))| (name, wire))
                .collect(),
            checkpoint_prompt,
            compacting,
            background_completion,
            subagent_overrides: subagent_model_overrides.clone(),
            request_context,
        },
    ))
}

/// Decoded pending assistant round plus the raw JSON it came from (used for
/// deterministic message ids of settled results).
struct PendingRound {
    raw: String,
    round: RecoveredToolRound,
}

/// Decodes `conversation_state.pending_tool_calls` into a tool round.
/// `strict` keeps the resume contract (malformed / multiple pending assistants
/// are a protocol error); a new turn only logs and ignores them.
fn decode_pending_round(
    request: &pb::AgentRunRequest,
    strict: bool,
) -> Result<Option<PendingRound>> {
    let pending = request
        .conversation_state
        .as_ref()
        .map(|state| state.pending_tool_calls.as_slice())
        .unwrap_or_default();
    match pending {
        [] => Ok(None),
        [raw] => match messages::decode_pending(raw) {
            Ok(round) => Ok(Some(PendingRound {
                raw: raw.clone(),
                round,
            })),
            Err(error) if strict => Err(error),
            Err(error) => {
                tracing::warn!(
                    %error,
                    "cannot decode pending tool call from conversation state; ignoring it for this action"
                );
                Ok(None)
            }
        },
        many => {
            if strict {
                Err(Error::Protocol(format!(
                    "Cursor resume contains {} pending assistant messages",
                    many.len()
                )))
            } else {
                tracing::warn!(
                    pending_assistant_messages = many.len(),
                    "ignoring multiple pending assistant messages from conversation state for this action"
                );
                Ok(None)
            }
        }
    }
}

fn action_interrupted_resolutions(
    request: &pb::AgentRunRequest,
) -> Option<&pb::InterruptedPendingToolCallResolutions> {
    match request.action.as_ref()?.action.as_ref()? {
        pb::conversation_action::Action::UserMessageAction(action) => {
            action.interrupted_pending_tool_call_resolutions.as_ref()
        }
        _ => None,
    }
}

/// A pending call is only replayed on resume when re-dispatching it cannot
/// repeat a side effect (the client may have already executed it before the
/// run was interrupted).
fn replay_safe_tool(name: &str) -> bool {
    let normalized: String = name
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    matches!(
        normalized.as_str(),
        "read" | "grep" | "glob" | "readlints" | "websearch" | "webfetch"
    )
}

fn pending_round_messages(
    pending: &PendingRound,
    results: &HashMap<String, (String, bool)>,
    fallback: &str,
) -> Vec<CanonicalMessage> {
    let digest = BlobId::digest(pending.raw.as_bytes()).to_base64();
    let mut messages = vec![CanonicalMessage {
        message_id: format!("cursor-pending:{digest}:assistant"),
        role: Role::Assistant,
        origin: Origin::Assistant,
        content: MessageContent::Assistant {
            text: pending.round.assistant.text.clone(),
            thinking: pending.round.assistant.thinking.clone(),
            tool_round_id: Some(crate::model::ToolRoundId::new(format!(
                "cursor-pending:{digest}"
            ))),
            replay_state: pending.round.assistant.replay_state.clone(),
            tool_calls: pending
                .round
                .calls
                .iter()
                .map(|call| ToolCallContent {
                    index: call.index,
                    call_id: call.call_id.clone(),
                    name: call.name.clone(),
                    arguments: call.arguments.clone(),
                })
                .collect(),
        },
        runtime_event_id: None,
    }];
    for call in &pending.round.calls {
        let (content, is_error) = results
            .get(&call.call_id)
            .cloned()
            .unwrap_or_else(|| (fallback.to_string(), true));
        messages.push(CanonicalMessage {
            message_id: format!("cursor-pending:{digest}:{}:result", call.call_id),
            role: Role::Tool,
            origin: Origin::Tool,
            content: MessageContent::ToolResult(ToolResultContent {
                call_id: call.call_id.clone(),
                name: call.name.clone(),
                content,
                is_error,
                image: None,
                provider_parts: Vec::new(),
            }),
            runtime_event_id: None,
        });
    }
    messages
}

/// Returns the store checkpoint that already contains settled results for
/// every call of a pending round, so a stale client checkpoint does not rewind
/// them out of the model context.
async fn settled_store_head(
    store: &Store,
    records: &[crate::store::PendingCallRecord],
    call_ids: &[String],
) -> Result<Option<CheckpointId>> {
    for record in records.iter().filter(|record| record.completed) {
        let head = record.run_head_checkpoint_id;
        let messages = store.load_checkpoint_messages(head).await?;
        let every_call_present = call_ids.iter().all(|call_id| {
            messages.iter().any(|message| {
                matches!(
                    &message.content,
                    MessageContent::ToolResult(result) if result.call_id == *call_id
                )
            })
        });
        if every_call_present {
            return Ok(Some(head));
        }
    }
    Ok(None)
}

fn runtime_message_text(message: &CanonicalMessage) -> Result<String> {
    let MessageContent::Parts { parts } = &message.content else {
        return Err(Error::Protocol(
            "stored runtime message does not contain parts".into(),
        ));
    };
    let Some(ContentPart::Text { text }) = parts.first() else {
        return Err(Error::Protocol(
            "stored runtime message does not start with text".into(),
        ));
    };
    Ok(text.clone())
}

fn validate_prompt_root(messages: &[CanonicalMessage]) -> Result<()> {
    let prompts = messages
        .iter()
        .filter(|message| message.role == Role::System && message.origin == Origin::Prompt)
        .collect::<Vec<_>>();
    let [prompt] = prompts.as_slice() else {
        return Err(Error::Protocol(format!(
            "Cursor history contains {} system prompt roots",
            prompts.len()
        )));
    };
    let MessageContent::Parts { parts } = &prompt.content else {
        return Err(Error::Protocol(
            "Cursor system prompt root is not textual content".into(),
        ));
    };
    let [ContentPart::Text { .. }] = parts.as_slice() else {
        return Err(Error::Protocol(
            "Cursor system prompt root is not one text part".into(),
        ));
    };
    Ok(())
}

fn execution_run_id(request_id: &str) -> RunId {
    let execution_id = Uuid::new_v4().simple().to_string();
    RunId::new(format!("{request_id}:{}", &execution_id[..8]))
}

fn action(
    request: &pb::AgentRunRequest,
    resolve_subagent_id: impl Fn(&str) -> Option<String>,
) -> Result<ActionProjection> {
    let conversation_mode = request
        .conversation_state
        .as_ref()
        .and_then(|state| state.mode);
    let mode = conversation_mode.unwrap_or(pb::AgentMode::Agent as i32);
    let Some(action) = request
        .action
        .as_ref()
        .and_then(|action| action.action.as_ref())
    else {
        return Ok(ActionProjection::resume(mode));
    };
    match action {
        pb::conversation_action::Action::UserMessageAction(action) => {
            let mut user = action
                .user_message
                .as_ref()
                .ok_or_else(|| {
                    Error::Protocol("Cursor user message action has no UserMessage".into())
                })?
                .clone();
            let mode = if user.mode == pb::AgentMode::Unspecified as i32 {
                conversation_mode.unwrap_or(user.mode)
            } else {
                user.mode
            };
            if user.message_id.is_empty() {
                // Agent-host runs do not assign message ids. Derive one from the
                // text so a retried append stays idempotent instead of creating
                // a duplicate turn.
                user.message_id =
                    format!("local:{}", BlobId::digest(user.text.as_bytes()).to_base64());
            }
            if user.text.trim() == "/summarize" {
                return Ok(ActionProjection {
                    mode,
                    turn_user: Some(user),
                    action_context: String::new(),
                    event_id: None,
                    input_id: None,
                    starts_turn: false,
                    compacting: true,
                    background_completion: false,
                    precompiled: None,
                    extra_turn_users: Vec::new(),
                });
            }
            let mut context = action
                .prepend_user_messages
                .iter()
                .map(|message| message.text.trim())
                .filter(|text| !text.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>();
            context.extend(
                user.subagent_system_reminder
                    .iter()
                    .filter(|text| !text.is_empty())
                    .cloned(),
            );
            let input_id = format!("cursor:user:{}", user.message_id);
            Ok(ActionProjection {
                mode,
                turn_user: Some(user),
                action_context: context.join("\n\n"),
                event_id: None,
                input_id: Some(input_id),
                starts_turn: true,
                compacting: false,
                background_completion: false,
                precompiled: None,
                extra_turn_users: Vec::new(),
            })
        }
        pb::conversation_action::Action::StartPlanAction(action) => {
            let mut user = action.user_message.clone().ok_or_else(|| {
                Error::Protocol("Cursor start plan action has no UserMessage".into())
            })?;
            let mode = if user.mode == pb::AgentMode::Unspecified as i32 {
                conversation_mode.unwrap_or(user.mode)
            } else {
                user.mode
            };
            if user.message_id.is_empty() {
                user.message_id =
                    format!("local:{}", BlobId::digest(user.text.as_bytes()).to_base64());
            }
            let input_id = format!("cursor:user:{}", user.message_id);
            Ok(ActionProjection {
                mode,
                turn_user: Some(user),
                action_context: String::new(),
                event_id: None,
                input_id: Some(input_id),
                starts_turn: true,
                compacting: false,
                background_completion: false,
                precompiled: None,
                extra_turn_users: Vec::new(),
            })
        }
        pb::conversation_action::Action::InjectContextAction(action) => {
            if action.injection_id.is_empty() {
                return Err(Error::Protocol(
                    "InjectContextAction has no injection_id".into(),
                ));
            }
            let event_id = format!("inject-context:{}", action.injection_id);
            match action.payload.as_ref() {
                Some(pb::inject_context_action::Payload::UserContext(context)) => {
                    let user = context.user_message.clone().ok_or_else(|| {
                        Error::Protocol("InjectContextAction UserContext has no UserMessage".into())
                    })?;
                    if user.message_id.is_empty() {
                        return Err(Error::Protocol(
                            "InjectContextAction UserMessage has no message_id".into(),
                        ));
                    }
                    let mode = if user.mode == pb::AgentMode::Unspecified as i32 {
                        conversation_mode.unwrap_or(user.mode)
                    } else {
                        user.mode
                    };
                    Ok(ActionProjection {
                        mode,
                        turn_user: Some(user),
                        action_context: String::new(),
                        event_id: Some(event_id),
                        input_id: None,
                        starts_turn: true,
                        compacting: false,
                        background_completion: false,
                        precompiled: None,
                        extra_turn_users: Vec::new(),
                    })
                }
                Some(pb::inject_context_action::Payload::SystemContext(context)) => {
                    let message = CanonicalMessage {
                        message_id: format!("runtime:{event_id}"),
                        role: Role::User,
                        origin: Origin::Runtime,
                        content: MessageContent::Parts {
                            parts: vec![ContentPart::Text {
                                text: format!(
                                    "<system_context_injection>\n<producer>{}</producer>\n{}\n</system_context_injection>",
                                    context.producer, context.content
                                ),
                            }],
                        },
                        runtime_event_id: Some(event_id.clone()),
                    };
                    Ok(ActionProjection {
                        mode,
                        turn_user: None,
                        action_context: String::new(),
                        event_id: Some(event_id),
                        input_id: None,
                        starts_turn: true,
                        compacting: false,
                        background_completion: false,
                        precompiled: Some(message),
                        extra_turn_users: Vec::new(),
                    })
                }
                None => Err(Error::Protocol("InjectContextAction has no payload".into())),
            }
        }
        pb::conversation_action::Action::SubscriptionNotificationAction(action) => {
            if action.notifications.is_empty() {
                return Err(Error::Protocol(
                    "SubscriptionNotificationAction has no notifications".into(),
                ));
            }
            let mut users = action.notifications.clone();
            for user in &mut users {
                if user.message_id.is_empty() {
                    user.message_id =
                        format!("local:{}", BlobId::digest(user.text.as_bytes()).to_base64());
                }
            }
            let mut primary = users.remove(0);
            let mode = if primary.mode == pb::AgentMode::Unspecified as i32 {
                conversation_mode.unwrap_or(primary.mode)
            } else {
                primary.mode
            };
            primary.mode = mode;
            let input_id = format!("cursor:user:{}", primary.message_id);
            Ok(ActionProjection {
                mode,
                turn_user: Some(primary),
                action_context: String::new(),
                event_id: None,
                input_id: Some(input_id),
                starts_turn: true,
                compacting: false,
                background_completion: false,
                precompiled: None,
                extra_turn_users: users,
            })
        }
        pb::conversation_action::Action::BackgroundTaskCompletionAction(action) => {
            let projection = insert_messages::project(action, mode, resolve_subagent_id)?;
            let event_id = projection.turn_user.message_id.clone();
            Ok(ActionProjection {
                mode,
                action_context: projection.context,
                event_id: Some(event_id),
                input_id: None,
                turn_user: Some(projection.turn_user),
                starts_turn: true,
                compacting: false,
                background_completion: true,
                precompiled: None,
                extra_turn_users: Vec::new(),
            })
        }
        pb::conversation_action::Action::ExecutePlanAction(action) => execute_plan(action),
        pb::conversation_action::Action::SummarizeAction(_) => Ok(ActionProjection {
            mode,
            turn_user: None,
            action_context: String::new(),
            event_id: None,
            input_id: None,
            starts_turn: false,
            compacting: true,
            background_completion: false,
            precompiled: None,
            extra_turn_users: Vec::new(),
        }),
        pb::conversation_action::Action::ResumeAction(_)
        | pb::conversation_action::Action::GoalContinuationAction(_) => {
            Ok(ActionProjection::resume(mode))
        }
        pb::conversation_action::Action::CancelAction(_)
        | pb::conversation_action::Action::CancelSubagentAction(_) => {
            Err(Error::Protocol(format!(
                "Cursor RunRequest action {} must be handled as a runtime action",
                runtime_action_name(action)
            )))
        }
        pb::conversation_action::Action::ShellCommandAction(_)
        | pb::conversation_action::Action::BackgroundShellAction(_)
        | pb::conversation_action::Action::BackgroundSubagentAction(_)
        | pb::conversation_action::Action::AsyncAskQuestionCompletionAction(_) => {
            Err(Error::Protocol(format!(
                "unsupported Cursor RunRequest action: {}",
                runtime_action_name(action)
            )))
        }
    }
}

fn execute_plan(action: &pb::ExecutePlanAction) -> Result<ActionProjection> {
    let plan = action
        .plan_file_content
        .as_deref()
        .or_else(|| action.plan.as_ref().map(|plan| plan.plan.as_str()))
        .filter(|plan| !plan.trim().is_empty())
        .ok_or_else(|| Error::Protocol("ExecutePlan is missing plan content".into()))?;
    let source = action
        .plan_file_uri
        .as_deref()
        .or(action.plan_file_path.as_deref())
        .filter(|source| !source.is_empty());
    let action_context = match source {
        Some(source) => {
            format!("<approved_plan>\n<plan_file>{source}</plan_file>\n{plan}\n</approved_plan>")
        }
        None => format!("<approved_plan>\n{plan}\n</approved_plan>"),
    };
    let identity = BlobId::digest(
        format!(
            "{}\0{}\0{}\0{}\0{}",
            action.execution_mode,
            action.plan_id.as_deref().unwrap_or_default(),
            action.kickoff_message_id.as_deref().unwrap_or_default(),
            source.unwrap_or_default(),
            plan,
        )
        .as_bytes(),
    )
    .to_base64();
    let event_id = format!("execute-plan:{identity}");
    Ok(ActionProjection {
        mode: action.execution_mode,
        turn_user: Some(pb::UserMessage {
            text: "Execute the approved plan.".into(),
            message_id: event_id.clone(),
            mode: action.execution_mode,
            ..Default::default()
        }),
        action_context,
        event_id: Some(event_id),
        input_id: None,
        starts_turn: true,
        compacting: false,
        background_completion: false,
        precompiled: None,
        extra_turn_users: Vec::new(),
    })
}

pub(super) fn mode_from_proto(mode: i32) -> Result<Mode> {
    let mode = pb::AgentMode::try_from(mode)
        .map_err(|_| Error::Protocol(format!("unknown Cursor agent mode: {mode}")))?;
    match mode {
        pb::AgentMode::Agent => Ok(Mode::Agent),
        pb::AgentMode::Ask => Ok(Mode::Ask),
        pb::AgentMode::Plan => Ok(Mode::Plan),
        pb::AgentMode::Debug => Ok(Mode::Debug),
        pb::AgentMode::Multitask => Ok(Mode::Multitask),
        mode => Err(Error::Protocol(format!(
            "unsupported Cursor agent mode: {}",
            mode.as_str_name()
        ))),
    }
}

fn exec_context(
    request: &pb::AgentRunRequest,
    request_context: &pb::RequestContext,
    conversation_id: &ConversationId,
    model_id: &str,
    subagents_disabled: bool,
    overrides: &[(
        crate::model::SubagentKind,
        crate::model::SubagentModelOverride,
    )],
    request_headers: &[(String, String)],
) -> ExecContext {
    let subagent_model = overrides.first().map(|(_, value)| match value {
        crate::model::SubagentModelOverride::Explicit(model) => {
            SubagentModel::Model(model.model_id.clone())
        }
        crate::model::SubagentModelOverride::Inherit => SubagentModel::Model(model_id.into()),
        crate::model::SubagentModelOverride::Disabled => SubagentModel::Disabled,
    });
    ExecContext {
        conversation_id: conversation_id.to_string(),
        root_conversation_id: request
            .conversation_group_id
            .clone()
            .unwrap_or_else(|| conversation_id.to_string()),
        default_subagent_model: model_id.into(),
        subagent_model,
        allow_subagents: request.subagent_type_name.is_none() && !subagents_disabled,
        subagents_disabled,
        terminals_folder: request_context
            .env
            .as_ref()
            .map(|env| env.terminals_folder.clone())
            .unwrap_or_default(),
        admin_command_denylist: request_context.admin_command_denylist.clone(),
        mcp_routes: context::meta_mcp_routes(request_context),
        auto_review: crate::cursor::services::auto_review::context_from_request(
            request_context,
            request_headers,
        ),
    }
}

/// Cursor resolves the Task `model` argument to a bare model id before it
/// starts a subagent, so the subagent request loses the selected variant
/// parameters (`context`, `reasoning` effort, `fast`). Re-attach them from the
/// Task model override that matches the subagent's model; when the subagent
/// runs the parent's model, fall back to the parent's selection.
fn inherit_subagent_model_parameters(
    model: &mut ModelSpec,
    request_overrides: &[(
        crate::model::SubagentKind,
        crate::model::SubagentModelOverride,
    )],
    parent_overrides: Option<
        &[(
            crate::model::SubagentKind,
            crate::model::SubagentModelOverride,
        )],
    >,
    parent_model: Option<&ModelSpec>,
) -> Option<&'static str> {
    if let Some(settings) = matching_override(&model.model_id, request_overrides) {
        if apply_override_parameters(model, settings) {
            return Some("subagent_model");
        }
    }
    if let Some(settings) =
        parent_overrides.and_then(|overrides| matching_override(&model.model_id, overrides))
    {
        if apply_override_parameters(model, settings) {
            return Some("parent_subagent_model");
        }
    }
    if let Some(parent) = parent_model {
        if inherit_parent_model(model, parent) {
            return Some("parent");
        }
    }
    None
}

fn matching_override<'a>(
    model_id: &str,
    overrides: &'a [(
        crate::model::SubagentKind,
        crate::model::SubagentModelOverride,
    )],
) -> Option<&'a ModelSpec> {
    overrides.iter().find_map(|(_, value)| match value {
        crate::model::SubagentModelOverride::Explicit(settings)
            if settings.model_id == model_id =>
        {
            Some(settings)
        }
        _ => None,
    })
}

fn apply_override_parameters(model: &mut ModelSpec, settings: &ModelSpec) -> bool {
    let Some(effort) = settings.reasoning.effort.as_ref() else {
        return false;
    };
    model.reasoning.effort = Some(effort.clone());
    model.reasoning.enabled = true;
    model.latency = settings.latency.clone();
    if settings.context_window_tokens.is_some() {
        model.context_window_tokens = settings.context_window_tokens;
    }
    true
}

fn describe_overrides(
    overrides: &[(
        crate::model::SubagentKind,
        crate::model::SubagentModelOverride,
    )],
) -> Vec<String> {
    overrides
        .iter()
        .map(|(kind, value)| {
            let kind = match kind {
                crate::model::SubagentKind::GeneralPurpose => "generalPurpose",
                crate::model::SubagentKind::Named(name) => name,
            };
            match value {
                crate::model::SubagentModelOverride::Explicit(settings) => format!(
                    "{kind}:{}[{}|{}|{}]",
                    settings.model_id,
                    settings.context_window_tokens.unwrap_or_default(),
                    settings.reasoning.effort.as_deref().unwrap_or(""),
                    settings.latency == ModelLatency::Fast,
                ),
                crate::model::SubagentModelOverride::Inherit => format!("{kind}:inherit"),
                crate::model::SubagentModelOverride::Disabled => format!("{kind}:disabled"),
            }
        })
        .collect()
}

/// Cursor resolves the Task `model` argument to a bare model id before it
/// starts a subagent, so the subagent request loses the parent's selected
/// variant parameters (`reasoning` effort, `fast`, `context`). When the
/// subagent runs the same model and the request did not select its own
/// parameters, re-attach the parent's selection.
fn inherit_parent_model(model: &mut ModelSpec, parent: &ModelSpec) -> bool {
    if model.model_id != parent.model_id {
        return false;
    }
    model.reasoning.effort = parent.reasoning.effort.clone();
    model.reasoning.enabled |= parent.reasoning.enabled || model.reasoning.effort.is_some();
    model.latency = parent.latency.clone();
    model.context_window_tokens = parent.context_window_tokens;
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ReasoningSpec, SubagentKind, SubagentModelOverride};

    fn model_spec(
        model_id: &str,
        effort: Option<&str>,
        fast: bool,
        context: Option<u64>,
    ) -> ModelSpec {
        ModelSpec {
            model_id: model_id.into(),
            display_name: None,
            reasoning: ReasoningSpec {
                enabled: effort.is_some(),
                effort: effort.map(str::to_owned),
            },
            latency: if fast {
                ModelLatency::Fast
            } else {
                ModelLatency::Standard
            },
            max_output_tokens: None,
            context_window_tokens: context,
            supports_image_generation: false,
            extra_params: serde_json::json!({}),
        }
    }

    fn request() -> pb::AgentRunRequest {
        pb::AgentRunRequest {
            conversation_id: Some("conv".into()),
            ..Default::default()
        }
    }

    fn context_for(
        parent: &ModelSpec,
        overrides: &[(SubagentKind, SubagentModelOverride)],
    ) -> ExecContext {
        exec_context(
            &request(),
            &pb::RequestContext::default(),
            &ConversationId::new("conv"),
            &parent.model_id,
            false,
            overrides,
            &[],
        )
    }

    #[test]
    fn exec_context_injects_the_parent_model_id() {
        let parent = model_spec("c4ae851b83ea7bb7", Some("max"), true, Some(1_000_000));
        let context = context_for(&parent, &[]);
        assert_eq!(context.default_subagent_model, "c4ae851b83ea7bb7");
        assert!(context.subagent_model.is_none());
    }

    #[test]
    fn exec_context_inherit_override_tracks_the_parent_model() {
        let parent = model_spec("c4ae851b83ea7bb7", Some("max"), true, Some(1_000_000));
        let context = context_for(
            &parent,
            &[(SubagentKind::GeneralPurpose, SubagentModelOverride::Inherit)],
        );
        let Some(SubagentModel::Model(model)) = context.subagent_model else {
            panic!("inherit override must select a model");
        };
        assert_eq!(model, "c4ae851b83ea7bb7");
    }

    #[test]
    fn exec_context_explicit_override_uses_its_own_model() {
        let parent = model_spec("c4ae851b83ea7bb7", Some("max"), true, Some(1_000_000));
        let explicit = model_spec("another-hash", Some("high"), false, Some(200_000));
        let context = context_for(
            &parent,
            &[(
                SubagentKind::GeneralPurpose,
                SubagentModelOverride::Explicit(explicit),
            )],
        );
        let Some(SubagentModel::Model(model)) = context.subagent_model else {
            panic!("explicit override must select a model");
        };
        assert_eq!(model, "another-hash");
    }

    #[test]
    fn inherit_parent_model_copies_the_parent_selection() {
        let parent = model_spec("c4ae851b83ea7bb7", Some("max"), true, Some(1_000_000));
        let mut child = model_spec("c4ae851b83ea7bb7", None, false, Some(1_000_000));
        assert!(inherit_parent_model(&mut child, &parent));
        assert_eq!(child.reasoning.effort.as_deref(), Some("max"));
        assert!(child.reasoning.enabled);
        assert_eq!(child.latency, ModelLatency::Fast);
        assert_eq!(child.context_window_tokens, Some(1_000_000));
    }

    #[test]
    fn inherit_parent_model_ignores_another_model() {
        let parent = model_spec("c4ae851b83ea7bb7", Some("max"), true, Some(1_000_000));
        let mut child = model_spec("another-hash", None, false, Some(200_000));
        assert!(!inherit_parent_model(&mut child, &parent));
        assert_eq!(child.reasoning.effort, None);
        assert_eq!(child.latency, ModelLatency::Standard);
        assert_eq!(child.context_window_tokens, Some(200_000));
    }

    fn sonnet() -> ModelSpec {
        model_spec("sonnet-hash", Some("max"), true, Some(1_000_000))
    }

    #[test]
    fn a_subagent_override_fills_a_different_model() {
        let parent = model_spec("c4ae851b83ea7bb7", Some("max"), true, Some(1_000_000));
        let mut child = model_spec("sonnet-hash", None, false, Some(1_000_000));
        let overrides = [(
            SubagentKind::Named("explore".into()),
            SubagentModelOverride::Explicit(sonnet()),
        )];
        let source = inherit_subagent_model_parameters(&mut child, &overrides, None, Some(&parent));
        assert_eq!(source, Some("subagent_model"));
        assert_eq!(child.reasoning.effort.as_deref(), Some("max"));
        assert_eq!(child.latency, ModelLatency::Fast);
        assert_eq!(child.context_window_tokens, Some(1_000_000));
    }

    #[test]
    fn a_parent_subagent_override_fills_a_different_model() {
        let parent = model_spec("c4ae851b83ea7bb7", Some("max"), true, Some(1_000_000));
        let mut child = model_spec("sonnet-hash", None, false, Some(1_000_000));
        let overrides = [(
            SubagentKind::Named("explore".into()),
            SubagentModelOverride::Explicit(sonnet()),
        )];
        let source =
            inherit_subagent_model_parameters(&mut child, &[], Some(&overrides), Some(&parent));
        assert_eq!(source, Some("parent_subagent_model"));
        assert_eq!(child.reasoning.effort.as_deref(), Some("max"));
        assert_eq!(child.latency, ModelLatency::Fast);
    }

    #[test]
    fn a_subagent_without_matching_settings_inherits_the_parent() {
        let parent = model_spec("c4ae851b83ea7bb7", Some("max"), true, Some(1_000_000));
        let mut child = model_spec("c4ae851b83ea7bb7", None, false, Some(1_000_000));
        let source = inherit_subagent_model_parameters(&mut child, &[], None, Some(&parent));
        assert_eq!(source, Some("parent"));
        assert_eq!(child.reasoning.effort.as_deref(), Some("max"));
        assert_eq!(child.latency, ModelLatency::Fast);
    }

    #[test]
    fn an_override_without_effort_is_ignored() {
        let parent = model_spec("c4ae851b83ea7bb7", Some("max"), true, Some(1_000_000));
        let mut child = model_spec("sonnet-hash", None, false, Some(200_000));
        let overrides = [(
            SubagentKind::Named("explore".into()),
            SubagentModelOverride::Explicit(model_spec("sonnet-hash", None, false, Some(200_000))),
        )];
        let source = inherit_subagent_model_parameters(&mut child, &overrides, None, Some(&parent));
        assert_eq!(source, None);
        assert_eq!(child.reasoning.effort, None);
    }
}
