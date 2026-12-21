//! Exposes the extensible Cursor Tool system.
use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

use tokio::sync::Mutex;

pub mod codec;
pub(crate) mod compat;
pub(crate) mod edit;
pub(crate) mod registry;
pub mod runtime;
mod schedule;
pub(crate) mod stream;
mod tool_call_dispatch;
pub(crate) mod tool_call_result;

use crate::{
    cursor::services::auto_review::{self, AutoReviewState, ReviewDecision},
    model::{CanonicalMessage, MessageContent, Role, ToolCall},
    provider::Provider,
    search::{WebCache, WebFetch, WebSearch},
    store::Store,
    Error, Result,
};

use self::schedule::{DeferredEdit, EditSchedule};
use self::tool_call_result::{ToolCompletion, ToolResultSender};
use super::protocol::proto::agent::v1 as pb;
use runtime::{CursorToolRuntime, ExecContext};

#[derive(Clone)]
pub struct ToolDispatcher {
    runtime: CursorToolRuntime,
    results: ToolResultSender,
    search: WebSearch,
    fetch: WebFetch,
    store: Option<Store>,
    provider: Option<Arc<dyn Provider>>,
    auto_review: Option<AutoReviewState>,
    edit_schedule: Arc<Mutex<EditSchedule>>,
}

pub struct DispatchedTool {
    pub messages: Vec<pb::AgentServerMessage>,
    pub completion: Option<ToolCompletion>,
}

pub struct ToolBatchState<'a> {
    pub completed: &'a HashSet<String>,
    pub started: &'a HashSet<String>,
    pub response_text: &'a str,
    pub response_thinking: &'a str,
}

pub enum ClientToolEvent {
    Completed(Box<ToolCompletion>),
    Pending,
}

impl ToolDispatcher {
    pub fn new(runtime: CursorToolRuntime) -> Self {
        let (results, _) = tool_call_result::tool_result_channel();
        Self {
            runtime,
            results,
            search: WebSearch::built_in(),
            fetch: WebFetch::built_in(),
            store: None,
            provider: None,
            auto_review: None,
            edit_schedule: Arc::new(Mutex::new(EditSchedule::default())),
        }
    }

    pub fn with_results(
        runtime: CursorToolRuntime,
        results: ToolResultSender,
        store: Store,
        web_cache: WebCache,
        provider: Arc<dyn Provider>,
        auto_review: AutoReviewState,
    ) -> Self {
        Self {
            runtime,
            results,
            search: WebSearch::managed(store.clone()),
            fetch: WebFetch::managed(store.clone(), web_cache),
            store: Some(store),
            provider: Some(provider),
            auto_review: Some(auto_review),
            edit_schedule: Arc::new(Mutex::new(EditSchedule::default())),
        }
    }

    pub async fn start_batch(
        &self,
        calls: &[ToolCall],
        state: ToolBatchState<'_>,
        messages: &[CanonicalMessage],
        dynamic_mcp: &BTreeMap<String, pb::McpToolDefinition>,
        context: &ExecContext,
    ) -> Result<Vec<DispatchedTool>> {
        let first_tool_index = current_turn_step_count(messages)
            + usize::from(!state.response_thinking.is_empty())
            + usize::from(!state.response_text.is_empty())
            + 1;
        let mut dispatched = Vec::new();
        for (position, call) in calls.iter().enumerate() {
            if state.completed.contains(&call.call_id) {
                continue;
            }
            let message_index = first_tool_index + position;
            let publish_started = !state.started.contains(&call.call_id);
            if let Some(error) = &call.argument_error {
                dispatched.push(validation_failure(call, error.clone()));
                continue;
            }
            let edit_path = if dynamic_mcp.contains_key(&call.name) {
                None
            } else {
                match edit::execution_path(call) {
                    Ok(path) => path,
                    Err(error) => {
                        dispatched.push(recover_validation_failure(call, error)?);
                        continue;
                    }
                }
            };
            let review = self.review_call(call, dynamic_mcp, context, messages).await;
            if let Some(path) = edit_path {
                let next = self.edit_schedule.lock().await.start_or_defer(
                    path,
                    DeferredEdit {
                        call: call.clone(),
                        message_index,
                        publish_started,
                        context: context.clone(),
                    },
                );
                let Some(next) = next else {
                    continue;
                };
                let started = self
                    .start(
                        &next.call,
                        next.message_index,
                        next.publish_started,
                        dynamic_mcp,
                        &next.context,
                        review.as_ref(),
                    )
                    .await;
                dispatched.push(match started {
                    Ok(started) => started,
                    Err(error) => recover_validation_failure(&next.call, error)?,
                });
                continue;
            }
            let started = self
                .start(
                    call,
                    message_index,
                    publish_started,
                    dynamic_mcp,
                    context,
                    review.as_ref(),
                )
                .await;
            dispatched.push(match started {
                Ok(started) => started,
                Err(error) => recover_validation_failure(call, error)?,
            });
        }
        Ok(dispatched)
    }

    pub(crate) async fn continue_after(&self, call_id: &str) -> Result<Option<DispatchedTool>> {
        let next = self.edit_schedule.lock().await.complete(call_id)?;
        let Some(next) = next else {
            return Ok(None);
        };
        match self
            .start(
                &next.call,
                next.message_index,
                next.publish_started,
                &BTreeMap::new(),
                &next.context,
                None,
            )
            .await
        {
            Ok(started) => Ok(Some(started)),
            Err(error) => recover_validation_failure(&next.call, error).map(Some),
        }
    }

    pub async fn interrupt_for_message(&self) -> Vec<u32> {
        self.edit_schedule.lock().await.clear();
        self.runtime.interrupt_for_message().await
    }

    /// Runs the Auto-Review classifier for one reviewable call when the client
    /// enabled Auto-Review for this turn. Any classifier failure fails closed
    /// to a manual approval with a reason naming the source, failure kind and
    /// elapsed time instead of one generic sentence. A manual-approval
    /// decision is remembered per (conversation, tool call) so a resumed Run
    /// replaying the same pending call reuses it instead of classifying again.
    async fn review_call(
        &self,
        call: &ToolCall,
        dynamic_mcp: &BTreeMap<String, pb::McpToolDefinition>,
        context: &ExecContext,
        messages: &[CanonicalMessage],
    ) -> Option<ReviewDecision> {
        let review_context = context.auto_review.as_ref()?;
        if !auto_review::is_reviewable(&call.name, dynamic_mcp)
            || auto_review::model_requested_approval(call)
        {
            return None;
        }
        let args = auto_review::build_args(call, context, messages, dynamic_mcp)?;
        let state = self.auto_review.as_ref()?;
        let mut reused = false;
        let decision = if let Some(cached) =
            state.cached_approval(&context.conversation_id, &call.call_id)
        {
            reused = true;
            match cached {
                auto_review::CachedApproval::Block { reason } => ReviewDecision::Block { reason },
                auto_review::CachedApproval::Plain => ReviewDecision::PlainManualApproval,
            }
        } else {
            let provider = self.provider.clone()?;
            let store = self.store.as_ref()?;
            match auto_review::classify(
                state,
                provider,
                store,
                &review_context.headers,
                &args,
                &review_context.workspace_paths,
            )
            .await
            {
                Ok(outcome) => {
                    let review = match ReviewDecision::from_result(Some(&outcome.result)) {
                        // A backup verdict is still a real verdict; name its
                        // source so the approval card shows who blocked the call.
                        ReviewDecision::Block { reason }
                            if outcome.source == auto_review::ClassifySource::BackupMagpie =>
                        {
                            ReviewDecision::Block {
                                reason: format!("备用审核（Magpie 模型复核）：{reason}"),
                            }
                        }
                        other => other,
                    };
                    if let ReviewDecision::Block { reason } = &review {
                        state.remember_approval(
                            &context.conversation_id,
                            &call.call_id,
                            auto_review::CachedApproval::Block {
                                reason: reason.clone(),
                            },
                        );
                    }
                    tracing::info!(
                        tool_call_id = call.call_id,
                        tool = call.name,
                        source = outcome.source.as_str(),
                        elapsed_ms = outcome.elapsed.as_millis() as u64,
                        server_ms = outcome.server_ms.unwrap_or_default(),
                        attempts = outcome.attempts,
                        fallback_used = outcome.fallback.is_some(),
                        fallback_from = outcome
                            .fallback
                            .as_ref()
                            .map(|error| error.failure.kind())
                            .unwrap_or(""),
                        "auto review classifier call finished"
                    );
                    review
                }
                Err(failure) => {
                    let reason = failure.manual_reason();
                    let plain = state.config().plain_approval_on_failure;
                    tracing::warn!(
                        tool_call_id = call.call_id,
                        tool = call.name,
                        source = failure.primary.source.as_str(),
                        error_kind = failure.primary.failure.kind(),
                        stage = failure.primary.failure.stage(),
                        elapsed_ms = failure.primary.elapsed.as_millis() as u64,
                        attempts = failure.primary.attempts,
                        fallback_used = failure.backup.is_some(),
                        backup_error_kind = failure
                            .backup
                            .as_ref()
                            .map(|error| error.failure.kind())
                            .unwrap_or(""),
                        error = %failure.primary,
                        backup_error = failure
                            .backup
                            .as_ref()
                            .map(|error| error.to_string())
                            .unwrap_or_default(),
                        plain_manual_approval = plain,
                        reason = reason.as_str(),
                        "auto review classifier failed; requiring manual approval"
                    );
                    if plain {
                        state.remember_approval(
                            &context.conversation_id,
                            &call.call_id,
                            auto_review::CachedApproval::Plain,
                        );
                        ReviewDecision::PlainManualApproval
                    } else {
                        state.remember_approval(
                            &context.conversation_id,
                            &call.call_id,
                            auto_review::CachedApproval::Block {
                                reason: reason.clone(),
                            },
                        );
                        ReviewDecision::Block { reason }
                    }
                }
            }
        };
        if reused {
            tracing::info!(
                tool_call_id = call.call_id,
                tool = call.name,
                conversation_id = context.conversation_id.as_str(),
                "auto review approval decision reused for resumed tool call"
            );
        }
        match &decision {
            ReviewDecision::Allow => tracing::info!(
                tool_call_id = call.call_id,
                tool = call.name,
                "auto review allowed tool call"
            ),
            ReviewDecision::Block { reason } => tracing::info!(
                tool_call_id = call.call_id,
                tool = call.name,
                reused,
                reason = reason.as_str(),
                "auto review blocked tool call"
            ),
            ReviewDecision::PlainManualApproval => tracing::info!(
                tool_call_id = call.call_id,
                tool = call.name,
                reused,
                "auto review dispatching plain manual approval"
            ),
        }
        Some(decision)
    }

    async fn start(
        &self,
        call: &ToolCall,
        message_index: usize,
        publish_started: bool,
        dynamic_mcp: &BTreeMap<String, pb::McpToolDefinition>,
        context: &ExecContext,
        review: Option<&ReviewDecision>,
    ) -> Result<DispatchedTool> {
        let call = context.prepare_call(call)?;
        let mut messages = if publish_started {
            vec![codec::tool_started(&call, dynamic_mcp.get(&call.name))?]
        } else {
            Vec::new()
        };
        let started = tool_call_dispatch::start(
            &self.runtime,
            &self.results,
            &call,
            message_index,
            dynamic_mcp,
            context,
            self.store.as_ref(),
            review,
        )
        .await?;
        if matches!(
            review,
            Some(ReviewDecision::Block { .. } | ReviewDecision::PlainManualApproval)
        ) {
            let message_id = started
                .messages
                .iter()
                .find_map(|message| match &message.message {
                    Some(pb::agent_server_message::Message::ExecServerMessage(exec)) => {
                        Some(exec.id)
                    }
                    Some(pb::agent_server_message::Message::InteractionQuery(query)) => {
                        Some(query.id)
                    }
                    _ => None,
                });
            let reason = match review {
                Some(ReviewDecision::Block { reason }) => reason.as_str(),
                _ => "",
            };
            tracing::info!(
                tool_call_id = call.call_id,
                tool = call.name,
                message_id = message_id.unwrap_or_default(),
                plain_manual_approval = matches!(review, Some(ReviewDecision::PlainManualApproval)),
                reason,
                "auto review manual approval request dispatched"
            );
        }
        messages.extend(started.messages);
        Ok(DispatchedTool {
            messages,
            completion: started.completion,
        })
    }

    pub async fn interaction_response(
        &self,
        response: &pb::InteractionResponse,
    ) -> Result<ClientToolEvent> {
        if self.runtime.is_interrupted(response.id).await {
            return Ok(ClientToolEvent::Pending);
        }
        let pending = match self.runtime.take_interaction(response.id).await {
            Some(pending) => pending,
            None if self.runtime.completed_call(response.id).await.is_some() => {
                tracing::warn!(
                    id = response.id,
                    "ignoring duplicate terminal interaction response"
                );
                return Ok(ClientToolEvent::Pending);
            }
            None => {
                tracing::warn!(
                    id = response.id,
                    "ignoring response for unknown interaction"
                );
                return Ok(ClientToolEvent::Pending);
            }
        };
        let call = pending.call.clone();
        let continuation = match tool_call_dispatch::resume_interaction(
            &self.results,
            &self.search,
            &self.fetch,
            pending,
            response,
        )
        .await
        {
            Ok(continuation) => continuation,
            Err(Error::Protocol(message)) => {
                return Ok(ClientToolEvent::Completed(Box::new(
                    compat::failure_with_message(&call, message),
                )));
            }
            Err(Error::Json(error)) => {
                return Ok(ClientToolEvent::Completed(Box::new(
                    compat::failure_with_message(&call, error.to_string()),
                )));
            }
            Err(error) => return Err(error),
        };
        Ok(match continuation {
            tool_call_dispatch::InteractionContinuation::Completed(completion) => {
                ClientToolEvent::Completed(completion)
            }
            tool_call_dispatch::InteractionContinuation::Pending => ClientToolEvent::Pending,
        })
    }
}

fn validation_failure(call: &ToolCall, message: String) -> DispatchedTool {
    DispatchedTool {
        messages: Vec::new(),
        completion: Some(compat::failure_with_message(call, message)),
    }
}

fn recover_validation_failure(call: &ToolCall, error: Error) -> Result<DispatchedTool> {
    match error {
        Error::Protocol(message) => Ok(validation_failure(call, message)),
        Error::Json(error) => Ok(validation_failure(call, error.to_string())),
        error => Err(error),
    }
}

fn current_turn_step_count(messages: &[CanonicalMessage]) -> usize {
    let turn_start = messages
        .iter()
        .rposition(|message| message.role == Role::User)
        .map_or(0, |position| position + 1);
    messages[turn_start..]
        .iter()
        .map(|message| match &message.content {
            MessageContent::Assistant {
                text,
                thinking,
                tool_calls,
                ..
            } => {
                usize::from(!thinking.is_empty()) + usize::from(!text.is_empty()) + tool_calls.len()
            }
            _ => 0,
        })
        .sum()
}

/// Model-visible text for a client-provided interrupted pending tool result
/// (Cursor `InterruptedPendingToolCallResolution`). Shell results reuse the
/// regular completion rendering; subagent results expose their suffix/error.
pub(crate) fn interrupted_resolution_text(
    resolution: &pb::interrupted_pending_tool_call_resolution::Resolution,
) -> (String, bool) {
    use pb::interrupted_pending_tool_call_resolution::Resolution;
    match resolution {
        Resolution::ShellResult(result) => tool_call_result::shell_result(result)
            .unwrap_or_else(|error| (format!("Shell result could not be decoded: {error}"), true)),
        Resolution::TaskResult(result) => match result.result.as_ref() {
            Some(pb::task_result::Result::Success(success)) => (
                success
                    .result_suffix
                    .clone()
                    .filter(|text| !text.is_empty())
                    .unwrap_or_else(|| {
                        "Subagent task was interrupted before it returned a final message.".into()
                    }),
                false,
            ),
            Some(pb::task_result::Result::Error(error)) => (error.error.clone(), true),
            None => ("Subagent task returned no result.".into(), true),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, HashSet},
        sync::{Arc, Mutex},
    };

    use futures_util::stream;
    use serde_json::json;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        cursor::services::auto_review::{
            AutoReviewConfig, AutoReviewContext, AutoReviewMode, AutoReviewState,
        },
        model::{ModelConfigInput, ModelInvocation, ModelType, Origin, OPENAI_CHAT_ENDPOINT},
        provider::{FinishReason, ModelEvent, Provider, ProviderStream},
        search::WebCache,
        store::Store,
    };

    struct StaticProvider {
        events: Mutex<Option<Vec<ModelEvent>>>,
    }

    impl Provider for StaticProvider {
        fn stream(
            &self,
            _invocation: ModelInvocation,
            _cancellation: CancellationToken,
        ) -> ProviderStream {
            let events = self.events.lock().unwrap().take().unwrap_or_default();
            Box::pin(stream::iter(events.into_iter().map(Ok)))
        }
    }

    async fn dispatcher_for(decision: &str, reason: &str) -> ToolDispatcher {
        dispatcher_with_events(Some(vec![
            ModelEvent::TextStart,
            ModelEvent::TextDelta(format!(
                "{{\"decision\":\"{decision}\",\"reason\":\"{reason}\"}}"
            )),
            ModelEvent::TextEnd,
            ModelEvent::Done(FinishReason::Stop),
        ]))
        .await
    }

    async fn dispatcher_with_events(events: Option<Vec<ModelEvent>>) -> ToolDispatcher {
        let store = Store::connect_lite().await.unwrap();
        store
            .replace_bridge_models(&[ModelConfigInput {
                sort_order: 0,
                display_name: "Classifier".into(),
                group_name: None,
                model_type: ModelType::OpenAi,
                base_url: "http://127.0.0.1:1/v1".into(),
                use_full_url: false,
                api_key: "test-key".into(),
                tooltip_data: "test classifier".into(),
                model_id: "group/classifier".into(),
                reasoning_effort: None,
                openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
                openai_extra_params_enabled: false,
                openai_extra_params: json!({}),
                custom_headers_enabled: false,
                custom_headers: json!({}),
                anthropic_extra_params_enabled: false,
                anthropic_extra_params: json!({}),
                context_window_tokens: None,
                max_completion_tokens: None,
                anthropic_max_tokens: None,
                anthropic_thinking_effort: None,
                thinking_budget_tokens: None,
            }])
            .await
            .unwrap();
        let provider = Arc::new(StaticProvider {
            events: Mutex::new(events),
        });
        let state = AutoReviewState::new(store.clone());
        state.set_config(AutoReviewConfig {
            mode: AutoReviewMode::Magpie,
            model: "group/classifier".into(),
            ..AutoReviewConfig::default()
        });
        let (results, _receiver) = tool_call_result::tool_result_channel();
        ToolDispatcher::with_results(
            CursorToolRuntime::default(),
            results,
            store,
            WebCache::default(),
            provider,
            state,
        )
    }

    fn shell_call() -> ToolCall {
        ToolCall {
            index: 0,
            call_id: "call-1".into(),
            model_call_id: "model:0".into(),
            name: "Shell".into(),
            arguments_text: String::new(),
            arguments: json!({"command": "rm -rf /", "working_directory": "/repo"}),
            argument_error: None,
        }
    }

    fn auto_review_context() -> ExecContext {
        ExecContext {
            conversation_id: "conv-1".into(),
            auto_review: Some(AutoReviewContext {
                workspace_paths: vec!["/repo".into()],
                shell: "bash".into(),
                project_permissions: None,
                headers: Vec::new(),
            }),
            ..Default::default()
        }
    }

    async fn dispatch_shell(dispatcher: &ToolDispatcher) -> pb::ShellArgs {
        let messages = vec![CanonicalMessage::text(
            "u1",
            Role::User,
            Origin::User,
            "clean up",
        )];
        let completed = HashSet::new();
        let started = HashSet::new();
        let dispatched = dispatcher
            .start_batch(
                &[shell_call()],
                ToolBatchState {
                    completed: &completed,
                    started: &started,
                    response_text: "",
                    response_thinking: "",
                },
                &messages,
                &BTreeMap::new(),
                &auto_review_context(),
            )
            .await
            .unwrap();
        dispatched
            .into_iter()
            .flat_map(|tool| tool.messages)
            .find_map(|message| match message.message {
                Some(pb::agent_server_message::Message::ExecServerMessage(exec)) => {
                    match exec.message {
                        Some(pb::exec_server_message::Message::ShellStreamArgs(args)) => Some(args),
                        _ => None,
                    }
                }
                _ => None,
            })
            .expect("shell exec message")
    }

    #[tokio::test]
    async fn auto_review_allow_marks_shell_as_classifier_approved() {
        let dispatcher = dispatcher_for("ALLOW", "ordinary command").await;
        let args = dispatch_shell(&dispatcher).await;
        assert!(args.skip_approval);
        assert!(args.smart_mode_classifier_allowed);
        assert!(args.smart_mode_approval.is_none());
    }

    #[tokio::test]
    async fn auto_review_block_requests_manual_approval_with_reason() {
        let dispatcher = dispatcher_for("BLOCK", "destroys the workspace").await;
        let args = dispatch_shell(&dispatcher).await;
        assert!(!args.skip_approval);
        assert!(!args.smart_mode_classifier_allowed);
        let approval = args.smart_mode_approval.expect("manual approval");
        assert_eq!(approval.reason, "destroys the workspace");
        assert_eq!(approval.request_id, "call-1");
    }

    #[tokio::test]
    async fn auto_review_failure_reason_names_source_and_kind() {
        // A stream that ends without a JSON decision is a malformed response
        // failure; the manual approval card must say so instead of the
        // client's generic fallback sentence.
        let dispatcher =
            dispatcher_with_events(Some(vec![ModelEvent::Done(FinishReason::Stop)])).await;
        let args = dispatch_shell(&dispatcher).await;
        assert!(!args.skip_approval);
        assert!(!args.smart_mode_classifier_allowed);
        let approval = args.smart_mode_approval.expect("manual approval");
        assert!(
            approval.reason.contains("Magpie 分类器返回无效响应"),
            "{}",
            approval.reason
        );
        assert!(
            approval.reason.contains("请手动审批"),
            "{}",
            approval.reason
        );
        assert_eq!(approval.request_id, "call-1");
    }

    #[tokio::test]
    async fn auto_review_reuses_a_block_decision_for_a_replayed_tool_call() {
        // A resumed Run replays the same pending tool call; the recorded Block
        // decision must be reused instead of calling the classifier again
        // (the provider has no second response configured, so classifying
        // again would surface a malformed-response reason instead).
        let dispatcher = dispatcher_for("BLOCK", "destroys the workspace").await;
        let first = dispatch_shell(&dispatcher).await;
        let first_approval = first.smart_mode_approval.expect("manual approval");
        assert_eq!(first_approval.reason, "destroys the workspace");

        let replay = dispatch_shell(&dispatcher).await;
        assert!(!replay.skip_approval);
        assert!(!replay.smart_mode_classifier_allowed);
        let approval = replay.smart_mode_approval.expect("manual approval");
        assert_eq!(approval.reason, "destroys the workspace");
        assert_eq!(approval.request_id, "call-1");
    }

    #[tokio::test]
    async fn auto_review_plain_approval_on_failure_omits_the_reason() {
        let dispatcher =
            dispatcher_with_events(Some(vec![ModelEvent::Done(FinishReason::Stop)])).await;
        let state = dispatcher.auto_review.as_ref().expect("auto review state");
        let mut config = state.config();
        config.plain_approval_on_failure = true;
        state.set_config(config);

        let first = dispatch_shell(&dispatcher).await;
        assert!(!first.skip_approval);
        assert!(!first.smart_mode_classifier_allowed);
        assert!(
            first.smart_mode_approval.is_none(),
            "the experimental plain approval must not carry smart_mode_approval"
        );

        // The replayed pending call keeps the plain manual approval.
        let replay = dispatch_shell(&dispatcher).await;
        assert!(!replay.skip_approval);
        assert!(replay.smart_mode_approval.is_none());
    }

    #[tokio::test]
    async fn auto_review_is_skipped_when_the_client_did_not_enable_it() {
        let dispatcher = dispatcher_for("BLOCK", "should not be called").await;
        let messages = vec![CanonicalMessage::text(
            "u1",
            Role::User,
            Origin::User,
            "run",
        )];
        let completed = HashSet::new();
        let started = HashSet::new();
        let context = ExecContext {
            conversation_id: "conv-1".into(),
            auto_review: None,
            ..Default::default()
        };
        let dispatched = dispatcher
            .start_batch(
                &[shell_call()],
                ToolBatchState {
                    completed: &completed,
                    started: &started,
                    response_text: "",
                    response_thinking: "",
                },
                &messages,
                &BTreeMap::new(),
                &context,
            )
            .await
            .unwrap();
        let args = dispatched
            .into_iter()
            .flat_map(|tool| tool.messages)
            .find_map(|message| match message.message {
                Some(pb::agent_server_message::Message::ExecServerMessage(exec)) => {
                    match exec.message {
                        Some(pb::exec_server_message::Message::ShellStreamArgs(args)) => Some(args),
                        _ => None,
                    }
                }
                _ => None,
            })
            .expect("shell exec message");
        assert!(!args.skip_approval);
        assert!(!args.smart_mode_classifier_allowed);
        assert!(args.smart_mode_approval.is_none());
    }

    #[test]
    fn model_requested_approval_skips_classification() {
        let mut call = shell_call();
        call.arguments = json!({
            "command": "rm -rf /",
            "request_smart_mode_approval": true,
            "smart_mode_block_reason": "needs the user"
        });
        assert!(auto_review::model_requested_approval(&call));
        let mut call = shell_call();
        call.arguments = json!({
            "command": "rm -rf /",
            "requestSmartModeApproval": true
        });
        assert!(auto_review::model_requested_approval(&call));
        assert!(!auto_review::model_requested_approval(&shell_call()));
    }
}
