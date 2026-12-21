//! Owns the current Run and coordinates the Conversation lifecycle.
use std::sync::Arc;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    cursor::{
        checkpoint::CheckpointBuilder,
        compile,
        protocol::proto::agent::v1 as pb,
        services::{blob_sync::BlobSynchronizer, context_sync::RequestContextSynchronizer},
        tools::{
            codec, compat,
            runtime::CursorToolRuntime,
            tool_call_result::{tool_result_channel, ToolResultReceiver, ToolResultSender},
            ClientToolEvent, ToolDispatcher,
        },
        transport::{OrderedInbox, TransportHandle},
    },
    model::{ConversationId, RunId},
    run::{CommandResult, RunEngine, RunHandle, RunPhase},
};

use super::{
    CompiledMessages, ConversationDependencies, ConversationOutput, ConversationOutputDependencies,
    ConversationRegistry, MessageDelivery, RequestModelSnapshot, RunFinish, TransportCommand,
    TransportFinish,
};

pub struct ConversationRuntime;

const CONTINUATION_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Clone)]
struct RunGeneration {
    id: u64,
    request: pb::AgentRunRequest,
    superseded: CancellationToken,
    finished: CancellationToken,
    run: Arc<parking_lot::Mutex<Option<RunHandle>>>,
    results: ToolResultSender,
    runtime_actions: mpsc::UnboundedSender<compile::RuntimeAction>,
    tool_runtime: CursorToolRuntime,
    tools: ToolDispatcher,
}

struct FinishGeneration(CancellationToken);

/// In-flight background completion claims held while a wake-up generation is
/// being prepared. Unsettled claims are released on drop so a retry can take
/// over; accepting the completion settles them into the dedup map instead.
struct CompletionClaims {
    registry: ConversationRegistry,
    conversation_id: String,
    tool_call_ids: Vec<String>,
    settled: bool,
}

impl CompletionClaims {
    fn new(
        registry: ConversationRegistry,
        conversation_id: String,
        tool_call_ids: Vec<String>,
    ) -> Self {
        Self {
            registry,
            conversation_id,
            tool_call_ids,
            settled: false,
        }
    }

    fn settle(&mut self) {
        self.settled = true;
    }
}

impl Drop for CompletionClaims {
    fn drop(&mut self) {
        if self.settled || self.tool_call_ids.is_empty() {
            return;
        }
        let registry = self.registry.clone();
        let conversation_id = self.conversation_id.clone();
        let tool_call_ids = std::mem::take(&mut self.tool_call_ids);
        tokio::spawn(async move {
            registry
                .release_background_completions(&conversation_id, &tool_call_ids)
                .await;
        });
    }
}

struct TransportActorGuard(TransportHandle);

impl Drop for TransportActorGuard {
    fn drop(&mut self) {
        self.0.close_transport();
    }
}

impl Drop for FinishGeneration {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl ConversationRuntime {
    pub(crate) fn spawn(
        registry: ConversationRegistry,
        handle: TransportHandle,
        mut receiver: mpsc::Receiver<TransportCommand>,
    ) {
        tokio::spawn(async move {
            let _actor_guard = TransportActorGuard(handle.clone());
            registry.register_transport(handle.clone()).await;
            let dependencies = registry.dependencies().clone();
            let blob_sync = BlobSynchronizer::new(
                handle.request_id().into(),
                dependencies.store.clone(),
                handle.clone(),
            );
            let mut inbox = OrderedInbox::starting_at(0);
            let tool_runtime_factory = CursorToolRuntime::default();
            let context_sync =
                RequestContextSynchronizer::new(handle.clone(), dependencies.store.clone());
            let mut current = None::<RunGeneration>;
            let mut next_generation = 1_u64;
            let mut pending_finish = None::<(u64, TransportFinish)>;
            let mut draining = false;
            let mut waiting_for_action = false;
            let mut action_timeout = CONTINUATION_IDLE_TIMEOUT;
            // Completions that arrived while a wake-up generation was already
            // loading or running are merged into the next wake-up instead of
            // starting a competing generation (which fails while the Cursor
            // request context is still being loaded).
            let mut wake_pending: Vec<pb::BackgroundTaskCompletion> = Vec::new();
            let mut wake_in_progress = false;
            'transport: loop {
                let command = if draining {
                    if !handle.admissions_drained() {
                        tokio::select! {
                            command = receiver.recv() => match command {
                                Some(command) => command,
                                None => {
                                    finish_pending(&handle, &current, pending_finish.take());
                                    break;
                                }
                            },
                            _ = handle.wait_admissions_drained() => continue,
                        }
                    } else {
                        handle.mark_draining();
                        match receiver.try_recv() {
                            Ok(command) => command,
                            Err(mpsc::error::TryRecvError::Empty)
                            | Err(mpsc::error::TryRecvError::Disconnected) => {
                                finish_pending(&handle, &current, pending_finish.take());
                                break;
                            }
                        }
                    }
                } else if waiting_for_action {
                    tokio::select! {
                        command = receiver.recv() => match command {
                            Some(command) => command,
                            None => {
                                handle.mark_disconnected();
                                super::finish_success(&handle);
                                break;
                            }
                        },
                        _ = tokio::time::sleep(action_timeout) => {
                            let Some(generation) = current.as_ref() else {
                                super::finish_success(&handle);
                                break;
                            };
                            handle.begin_close();
                            pending_finish = Some((generation.id, TransportFinish::Success));
                            draining = true;
                            waiting_for_action = false;
                            continue;
                        }
                    }
                } else {
                    match receiver.recv().await {
                        Some(command) => command,
                        None => {
                            handle.mark_disconnected();
                            tracing::info!(
                                request_id = handle.request_id(),
                                "transport command channel closed; cancelling active run"
                            );
                            if let Some(generation) = current.as_ref() {
                                generation.superseded.cancel();
                                if let Some(run) = generation.run.lock().clone() {
                                    run.cancel();
                                }
                            }
                            super::finish_cancelled(&handle).ok();
                            break;
                        }
                    }
                };
                match command {
                    TransportCommand::FinishDuplicate => {
                        // This transport carried nothing but a duplicate
                        // completion; finish its stream normally.
                        super::finish_success(&handle);
                        break;
                    }
                    TransportCommand::FinishConsumed => {
                        // Stale / progress-only / duplicate background
                        // completion: close with an empty turn end so the
                        // client dequeues without starting a model turn.
                        let _ = handle.emit(&crate::cursor::protocol::events::turn_ended(None));
                        super::finish_success(&handle);
                        break;
                    }
                    TransportCommand::ForwardAction { action, origin } => {
                        let origin_request_id = origin.request_id().to_owned();
                        match handle_conversation_action(
                            &registry,
                            &handle,
                            current.as_ref(),
                            *action,
                            Some(&origin),
                            true,
                        )
                        .await
                        {
                            ConversationActionOutcome::Handled => {}
                            ConversationActionOutcome::Start(request) => {
                                tracing::info!(
                                    request_id = handle.request_id(),
                                    origin_request_id = %origin_request_id,
                                    "starting new generation for forwarded conversation action"
                                );
                                waiting_for_action = false;
                                if draining {
                                    handle.reopen();
                                    draining = false;
                                    pending_finish = None;
                                }
                                start_generation(
                                    &registry,
                                    &handle,
                                    &dependencies,
                                    &blob_sync,
                                    &context_sync,
                                    &tool_runtime_factory,
                                    &mut current,
                                    &mut next_generation,
                                    *request,
                                )
                                .await;
                            }
                        }
                    }
                    TransportCommand::WakeBackgroundCompletion { action } => {
                        let conversation = handle.conversation_id().map(ConversationId::new);
                        let conversation_key = conversation
                            .as_ref()
                            .map(ConversationId::as_str)
                            .unwrap_or_else(|| handle.request_id())
                            .to_owned();
                        let plan = registry
                            .evaluate_background_completion(
                                handle.request_id(),
                                &conversation_key,
                                conversation.as_ref().map(ConversationId::as_str),
                                &action,
                            )
                            .await;
                        registry
                            .consume_background_completions(&conversation_key, &plan.stale_ids)
                            .await;
                        let Some(filtered) = plan.action else {
                            tracing::info!(
                                request_id = handle.request_id(),
                                conversation_id = %conversation_key,
                                stale = plan.stale_ids.len(),
                                duplicate = plan.duplicate_ids.len(),
                                progress_only = plan.progress_count,
                                "background completion wake skipped without execution"
                            );
                            continue;
                        };
                        wake_pending.extend(filtered.completions);
                        if wake_in_progress {
                            // The current wake-up generation is still loading or
                            // running; its RunFinished handler drains the queue.
                            continue;
                        }
                        let Some(generation) = current.as_ref() else {
                            wake_pending.clear();
                            continue;
                        };
                        let mut request = generation.request.clone();
                        request.action = Some(pb::ConversationAction {
                            action: Some(
                                pb::conversation_action::Action::BackgroundTaskCompletionAction(
                                    pb::BackgroundTaskCompletionAction {
                                        completions: std::mem::take(&mut wake_pending),
                                    },
                                ),
                            ),
                            ..Default::default()
                        });
                        request.conversation_state = None;
                        request.pre_fetched_blobs.clear();
                        waiting_for_action = false;
                        if draining {
                            handle.reopen();
                            draining = false;
                            pending_finish = None;
                        }
                        wake_in_progress = true;
                        tracing::info!(
                            request_id = handle.request_id(),
                            "waking parent for background completion"
                        );
                        start_generation(
                            &registry,
                            &handle,
                            &dependencies,
                            &blob_sync,
                            &context_sync,
                            &tool_runtime_factory,
                            &mut current,
                            &mut next_generation,
                            request,
                        )
                        .await;
                    }
                    TransportCommand::Disconnect => {
                        handle.mark_disconnected();
                        tracing::info!(
                            request_id = handle.request_id(),
                            "cancelling active run because transport disconnected"
                        );
                        if let Some(generation) = current.as_ref() {
                            generation.superseded.cancel();
                            if let Some(run) = generation.run.lock().clone() {
                                run.cancel();
                            }
                            for id in generation.tool_runtime.drain_running().await {
                                let _ = handle.emit(&codec::abort(id));
                            }
                        }
                        let turn_completed = waiting_for_action
                            || current.as_ref().is_some_and(|generation| {
                                generation
                                    .run
                                    .lock()
                                    .as_ref()
                                    .is_none_or(|run| run.phase() != RunPhase::Running)
                            });
                        if turn_completed {
                            super::finish_success(&handle);
                        } else {
                            super::finish_cancelled(&handle).ok();
                        }
                        break;
                    }
                    TransportCommand::RunFinished { generation, finish } => {
                        if current
                            .as_ref()
                            .is_none_or(|current| current.id != generation)
                        {
                            continue;
                        }
                        match finish {
                            RunFinish::TurnCompleted { .. } => {
                                pending_finish = None;
                                draining = false;
                                waiting_for_action = true;
                                wake_in_progress = false;
                                // A finished turn always releases the transport after the
                                // short idle window. The client dispatches background
                                // completions on its own transport, so keeping this one
                                // open for minutes would leave the composer running.
                                action_timeout = CONTINUATION_IDLE_TIMEOUT;
                            }
                            RunFinish::Transport(finish) => {
                                waiting_for_action = false;
                                handle.begin_close();
                                pending_finish = Some((generation, finish));
                                draining = true;
                                wake_in_progress = false;
                                wake_pending.clear();
                            }
                        }
                        if waiting_for_action && !wake_pending.is_empty() && !draining {
                            let Some(queued) = current.as_ref() else {
                                wake_pending.clear();
                                continue;
                            };
                            let mut request = queued.request.clone();
                            request.action = Some(pb::ConversationAction {
                                action: Some(
                                    pb::conversation_action::Action::BackgroundTaskCompletionAction(
                                        pb::BackgroundTaskCompletionAction {
                                            completions: std::mem::take(&mut wake_pending),
                                        },
                                    ),
                                ),
                                ..Default::default()
                            });
                            request.conversation_state = None;
                            request.pre_fetched_blobs.clear();
                            waiting_for_action = false;
                            wake_in_progress = true;
                            tracing::info!(
                                request_id = handle.request_id(),
                                "waking parent for queued background completions"
                            );
                            start_generation(
                                &registry,
                                &handle,
                                &dependencies,
                                &blob_sync,
                                &context_sync,
                                &tool_runtime_factory,
                                &mut current,
                                &mut next_generation,
                                request,
                            )
                            .await;
                        }
                        // A runtime message delivered while the previous run was
                        // closing (finalizing) is parked in the registry's
                        // pending queue. Nothing else would start a generation
                        // for it when the client is waiting for the reply, so
                        // start one here; `take_pending` folds the queued
                        // messages into its initial messages.
                        if waiting_for_action && !draining {
                            let conversation = handle
                                .conversation_id()
                                .map(ConversationId::new)
                                .or_else(|| {
                                    current.as_ref().and_then(|generation| {
                                        generation
                                            .request
                                            .conversation_id
                                            .as_deref()
                                            .map(ConversationId::new)
                                    })
                                });
                            if let Some(conversation) = conversation {
                                if registry.has_pending(&conversation).await {
                                    if let Some(generation) = current.as_ref() {
                                        let mode = generation
                                            .request
                                            .conversation_state
                                            .as_ref()
                                            .and_then(|state| state.mode);
                                        let mut request = generation.request.clone();
                                        request.action = None;
                                        request.conversation_state =
                                            Some(pb::ConversationStateStructure {
                                                mode,
                                                ..Default::default()
                                            });
                                        request.pre_fetched_blobs.clear();
                                        request.conversation_id =
                                            Some(conversation.as_str().to_owned());
                                        waiting_for_action = false;
                                        tracing::info!(
                                            request_id = handle.request_id(),
                                            conversation_id = %conversation,
                                            "starting next generation for queued runtime messages"
                                        );
                                        start_generation(
                                            &registry,
                                            &handle,
                                            &dependencies,
                                            &blob_sync,
                                            &context_sync,
                                            &tool_runtime_factory,
                                            &mut current,
                                            &mut next_generation,
                                            request,
                                        )
                                        .await;
                                    }
                                }
                            }
                        }
                    }
                    TransportCommand::Append { seqno, message } => {
                        let pushed = inbox.push(seqno, *message);
                        if let Some(dropped) = pushed.dropped {
                            tracing::warn!(
                                request_id = handle.request_id(),
                                expected_seqno = inbox.next(),
                                received_seqno = seqno,
                                ?dropped,
                                "dropping append with stale or duplicate sequence number"
                            );
                        }
                        for (_seqno, message) in pushed.ready {
                            {
                                match message.message {
                                    Some(pb::agent_client_message::Message::RunRequest(
                                        request,
                                    )) => {
                                        let action_type = request
                                            .action
                                            .as_ref()
                                            .and_then(|action| action.action.as_ref())
                                            .map(compile::action_type_name)
                                            .unwrap_or("none");
                                        let pending_tool_calls = request
                                            .conversation_state
                                            .as_ref()
                                            .map_or(0, |state| state.pending_tool_calls.len());
                                        let turns = request
                                            .conversation_state
                                            .as_ref()
                                            .map_or(0, |state| state.turns.len());
                                        let root_messages = request
                                            .conversation_state
                                            .as_ref()
                                            .map_or(0, |state| {
                                                state.root_prompt_messages_json.len()
                                            });
                                        let runtime_cancel = matches!(
                                            request
                                                .action
                                                .as_ref()
                                                .and_then(|action| action.action.as_ref()),
                                            Some(
                                                pb::conversation_action::Action::CancelAction(_)
                                                    | pb::conversation_action::Action::CancelSubagentAction(_)
                                            )
                                        );
                                        if runtime_cancel {
                                            tracing::info!(
                                                request_id = handle.request_id(),
                                                conversation_id = request
                                                    .conversation_id
                                                    .as_deref()
                                                    .unwrap_or(""),
                                                run_id = request
                                                    .run_id
                                                    .as_deref()
                                                    .unwrap_or(""),
                                                action = action_type,
                                                "RunRequest carries runtime action; handling without starting a run"
                                            );
                                            if let Some(conversation_id) =
                                                request.conversation_id.as_deref()
                                            {
                                                if let Err(error) =
                                                    handle.set_conversation_id(conversation_id)
                                                {
                                                    tracing::error!(
                                                        request_id = handle.request_id(),
                                                        %error,
                                                        "invalid Cursor conversation id"
                                                    );
                                                    let _ = super::finish_failed(&handle, &error);
                                                    continue;
                                                }
                                            }
                                            if let Some(conversation_action) = request.action {
                                                handle_conversation_action(
                                                    &registry,
                                                    &handle,
                                                    current.as_ref(),
                                                    conversation_action,
                                                    None,
                                                    true,
                                                )
                                                .await;
                                            }
                                            if current.is_none() {
                                                super::finish_success(&handle);
                                                break 'transport;
                                            }
                                            continue;
                                        }
                                        tracing::info!(
                                            request_id = handle.request_id(),
                                            conversation_id =
                                                request.conversation_id.as_deref().unwrap_or(""),
                                            run_id = request.run_id.as_deref().unwrap_or(""),
                                            action = action_type,
                                            pending_tool_calls,
                                            turns,
                                            root_messages,
                                            "starting Cursor run generation from RunRequest"
                                        );
                                        waiting_for_action = false;
                                        if draining {
                                            handle.reopen();
                                            draining = false;
                                            pending_finish = None;
                                        }
                                        if let Some(conversation_id) =
                                            request.conversation_id.as_deref()
                                        {
                                            if let Err(error) =
                                                handle.set_conversation_id(conversation_id)
                                            {
                                                tracing::error!(
                                                    request_id = handle.request_id(),
                                                    %error,
                                                    "invalid Cursor conversation id"
                                                );
                                                let _ = super::finish_failed(&handle, &error);
                                                return;
                                            }
                                        }
                                        start_generation(
                                            &registry,
                                            &handle,
                                            &dependencies,
                                            &blob_sync,
                                            &context_sync,
                                            &tool_runtime_factory,
                                            &mut current,
                                            &mut next_generation,
                                            request,
                                        )
                                        .await;
                                    }
                                    Some(pb::agent_client_message::Message::ExecClientMessage(
                                        message,
                                    )) => {
                                        if context_sync.handle_client(&message).await {
                                            continue;
                                        }
                                        let Some(generation) = current.as_ref() else {
                                            continue;
                                        };
                                        let running =
                                            generation.run.lock().as_ref().is_some_and(|run| {
                                                run.phase() == RunPhase::Running
                                            });
                                        if !running {
                                            tracing::info!(
                                                request_id = handle.request_id(),
                                                id = message.id,
                                                "ignoring exec client message for a run that is no longer running"
                                            );
                                            continue;
                                        }
                                        match codec::client_event(
                                            &message,
                                            &generation.tool_runtime,
                                        )
                                        .await
                                        {
                                            Ok(codec::ClientExecEvent::Delta(message)) => {
                                                let _ = handle.emit(&message);
                                            }
                                            Ok(codec::ClientExecEvent::Message(message)) => {
                                                let _ = handle.emit(&message);
                                            }
                                            Ok(codec::ClientExecEvent::Completed(result)) => {
                                                generation.results.send(*result)
                                            }
                                            Ok(codec::ClientExecEvent::Pending) => {}
                                            Err(error) => generation.results.send_error(error),
                                        }
                                    }
                                    Some(
                                        pb::agent_client_message::Message::ExecClientControlMessage(
                                            message,
                                        ),
                                    ) => {
                                        use pb::exec_client_control_message::Message;
                                        match message.message {
                                            Some(Message::StreamClose(close)) => {
                                                if context_sync.handle_stream_close(close.id).await
                                                {
                                                    continue;
                                                }
                                                let Some(generation) = current.as_ref() else {
                                                    continue;
                                                };
                                                match codec::stream_closed(
                                                    close.id,
                                                    &generation.tool_runtime,
                                                )
                                                .await
                                                {
                                                    Ok(Some(completion)) => {
                                                        generation.results.send(completion)
                                                    }
                                                    Ok(None) => {}
                                                    Err(error) => {
                                                        generation.results.send_error(error)
                                                    }
                                                }
                                            }
                                            Some(Message::Throw(throw)) => {
                                                if context_sync
                                                    .handle_throw(
                                                        throw.id,
                                                        format!(
                                                            "Cursor request context failed: {}",
                                                            throw.error
                                                        ),
                                                    )
                                                    .await
                                                {
                                                    continue;
                                                }
                                                let Some(generation) = current.as_ref() else {
                                                    continue;
                                                };
                                                if generation
                                                    .tool_runtime
                                                    .is_interrupted(throw.id)
                                                    .await
                                                {
                                                    generation
                                                        .tool_runtime
                                                        .discard_exec(throw.id)
                                                        .await;
                                                    continue;
                                                }
                                                match generation
                                                    .tool_runtime
                                                    .take_exec(throw.id)
                                                    .await
                                                {
                                                    Some(pending) => generation.results.send(
                                                        compat::failure_with_message(
                                                            &pending.call,
                                                            format!(
                                                                "Exec {} failed: {}",
                                                                pending.call.call_id, throw.error
                                                            ),
                                                        ),
                                                    ),
                                                    None => tracing::warn!(
                                                        id = throw.id,
                                                        "ignoring failure for unknown tool execution"
                                                    ),
                                                }
                                            }
                                            Some(Message::Heartbeat(_)) | None => {}
                                        }
                                    }
                                    Some(
                                        pb::agent_client_message::Message::InteractionResponse(
                                            message,
                                        ),
                                    ) => {
                                        let Some(generation) = current.as_ref() else {
                                            continue;
                                        };
                                        match generation.tools.interaction_response(&message).await
                                        {
                                            Ok(ClientToolEvent::Completed(completion)) => {
                                                generation.results.send(*completion)
                                            }
                                            Ok(ClientToolEvent::Pending) => {}
                                            Err(error) => generation.results.send_error(error),
                                        }
                                    }
                                    Some(pb::agent_client_message::Message::KvClientMessage(
                                        message,
                                    )) => {
                                        let _ = blob_sync.handle_client(message).await;
                                    }
                                    // TODO: ConversationAction has two different delivery paths that
                                    // must not be conflated:
                                    //
                                    // 1. AgentRunRequest.action starts/resumes a Run. compile::prepare
                                    //    currently consumes UserMessageAction,
                                    //    BackgroundTaskCompletionAction, SummarizeAction and
                                    //    ExecutePlanAction. ResumeAction only works indirectly through
                                    //    the absence of a new runtime event and still needs an explicit
                                    //    implementation that consumes ResumeAction.request_context.
                                    // 2. AgentClientMessage::ConversationAction arrives while a Bidi Run
                                    //    is already active and needs a runtime dispatcher here. Supporting
                                    //    an Action in compile::prepare does not mean this path supports it.
                                    //
                                    // Cursor 3.16 sends a queued follow-up as InjectContextAction.
                                    // It targets expected_run_id and asks the active Run to yield to the
                                    // queued message. The session owns this path because interruption must
                                    // abort active execs and publish a recoverable checkpoint before the
                                    // old Run ends. It must not be reduced to handle.cancel() here.
                                    //
                                    // The remaining unimplemented Action variants are
                                    // ShellCommandAction, StartPlanAction,
                                    // AsyncAskQuestionCompletionAction, BackgroundShellAction,
                                    // BackgroundSubagentAction,
                                    // SubscriptionNotificationAction and GoalContinuationAction.
                                    // Variants whose wire behavior is not captured yet need evidence
                                    // before assigning semantics. Every unsupported runtime Action must
                                    // return an explicit Protocol Error rather than falling through silently.
                                    Some(
                                        pb::agent_client_message::Message::ConversationAction(
                                            conversation_action,
                                        ),
                                    ) => {
                                        match handle_conversation_action(
                                            &registry,
                                            &handle,
                                            current.as_ref(),
                                            conversation_action,
                                            None,
                                            true,
                                        )
                                        .await
                                        {
                                            ConversationActionOutcome::Handled => {}
                                            ConversationActionOutcome::Start(request) => {
                                                waiting_for_action = false;
                                                if draining {
                                                    handle.reopen();
                                                    draining = false;
                                                    pending_finish = None;
                                                }
                                                start_generation(
                                                    &registry,
                                                    &handle,
                                                    &dependencies,
                                                    &blob_sync,
                                                    &context_sync,
                                                    &tool_runtime_factory,
                                                    &mut current,
                                                    &mut next_generation,
                                                    *request,
                                                )
                                                .await;
                                            }
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
            }
            registry.unregister_transport(handle.request_id()).await;
        });
    }
}

enum ConversationActionOutcome {
    Handled,
    Start(Box<pb::AgentRunRequest>),
}

async fn action_conversation(
    registry: &ConversationRegistry,
    handle: &TransportHandle,
    action: &pb::conversation_action::Action,
) -> Option<(ConversationId, &'static str)> {
    if let Some(conversation_id) = handle.conversation_id() {
        return Some((ConversationId::new(conversation_id), "transport"));
    }
    if let pb::conversation_action::Action::InjectContextAction(inject) = action {
        if let Some(conversation_id) = registry
            .conversation_for_request(&inject.expected_run_id)
            .await
        {
            return Some((conversation_id, "expected_run_id"));
        }
    }
    registry
        .conversation_for_request(handle.request_id())
        .await
        .map(|conversation_id| (conversation_id, "request_alias"))
}

async fn forward_conversation_action(
    registry: &ConversationRegistry,
    origin: &TransportHandle,
    conversation_id: &ConversationId,
    conversation_action: pb::ConversationAction,
) -> bool {
    let Some(owner) = registry.active_transport(conversation_id).await else {
        return false;
    };
    if owner.request_id() == origin.request_id() {
        return false;
    }
    let active_request_id = owner.request_id().to_owned();
    match owner
        .command(TransportCommand::ForwardAction {
            action: Box::new(conversation_action),
            origin: origin.clone(),
        })
        .await
    {
        Ok(()) => {
            tracing::info!(
                request_id = origin.request_id(),
                active_request_id,
                conversation_id = %conversation_id,
                "forwarding conversation action to active run transport"
            );
            true
        }
        Err(error) => {
            tracing::warn!(
                request_id = origin.request_id(),
                active_request_id,
                conversation_id = %conversation_id,
                %error,
                "failed to forward conversation action to active run transport"
            );
            false
        }
    }
}

async fn owner_is_elsewhere(
    registry: &ConversationRegistry,
    handle: &TransportHandle,
    conversation: Option<&ConversationId>,
) -> bool {
    let Some(conversation_id) = conversation else {
        return false;
    };
    registry
        .active_transport(conversation_id)
        .await
        .is_some_and(|owner| owner.request_id() != handle.request_id())
}

/// Forwards a locally received action when another transport currently owns
/// the conversation's active run. Forwarded actions are never forwarded again,
/// which also bounds any redirect loop to one hop.
async fn forward_if_owner_elsewhere(
    registry: &ConversationRegistry,
    handle: &TransportHandle,
    conversation: Option<&ConversationId>,
    origin: Option<&TransportHandle>,
    conversation_action: &pb::ConversationAction,
) -> bool {
    if origin.is_some() || !owner_is_elsewhere(registry, handle, conversation).await {
        return false;
    }
    let Some(conversation_id) = conversation else {
        return false;
    };
    forward_conversation_action(
        registry,
        handle,
        conversation_id,
        conversation_action.clone(),
    )
    .await
}

fn emit_injection_rejected(
    handle: &TransportHandle,
    origin: Option<&TransportHandle>,
    injection_id: &str,
    reason: String,
) {
    tracing::warn!(
        request_id = handle.request_id(),
        origin_request_id = origin.map(|origin| origin.request_id()).unwrap_or(""),
        injection_id,
        %reason,
        "context injection rejected"
    );
    let rejected = crate::cursor::protocol::events::context_injection_rejected(
        injection_id.to_owned(),
        reason,
    );
    let _ = handle.emit(&rejected);
    if let Some(origin) = origin.filter(|origin| origin.request_id() != handle.request_id()) {
        let _ = origin.emit(&rejected);
    }
}

fn replay_conversation_action_request(
    previous: &RunGeneration,
    conversation_action: pb::ConversationAction,
) -> Box<pb::AgentRunRequest> {
    let mut request = previous.request.clone();
    request.action = Some(conversation_action);
    request.conversation_state = None;
    request.pre_fetched_blobs.clear();
    Box::new(request)
}

/// Builds the follow-up RunRequest for an action that could not be delivered
/// to a live generation: replay the current generation's request, or fall
/// back to the sanitized copy of the conversation's last prepared request.
async fn start_request_for_action(
    registry: &ConversationRegistry,
    current: Option<&RunGeneration>,
    conversation: Option<&ConversationId>,
    conversation_action: pb::ConversationAction,
) -> Option<Box<pb::AgentRunRequest>> {
    if let Some(previous) = current {
        return Some(replay_conversation_action_request(
            previous,
            conversation_action,
        ));
    }
    let conversation = conversation?;
    let mut request = registry.conversation_request(conversation).await?;
    if request.conversation_id.is_none() {
        request.conversation_id = Some(conversation.as_str().to_owned());
    }
    request.action = Some(conversation_action);
    request.conversation_state = None;
    request.pre_fetched_blobs.clear();
    Some(Box::new(request))
}

async fn handle_conversation_action(
    registry: &ConversationRegistry,
    handle: &TransportHandle,
    current: Option<&RunGeneration>,
    conversation_action: pb::ConversationAction,
    origin: Option<&TransportHandle>,
    allow_start: bool,
) -> ConversationActionOutcome {
    let Some(action) = conversation_action.action.clone() else {
        if let Some(generation) = current {
            generation.results.send_error(crate::Error::Protocol(
                "runtime ConversationAction has no action".into(),
            ));
        } else {
            tracing::warn!(
                request_id = handle.request_id(),
                "runtime ConversationAction has no action and no active generation"
            );
        }
        return ConversationActionOutcome::Handled;
    };
    let conversation_match = action_conversation(registry, handle, &action).await;
    let conversation_source = conversation_match
        .as_ref()
        .map(|(_, source)| *source)
        .unwrap_or("");
    let conversation = conversation_match.map(|(conversation_id, _)| conversation_id);
    if conversation_source == "request_alias" {
        tracing::info!(
            request_id = handle.request_id(),
            origin_request_id = origin.map(|origin| origin.request_id()).unwrap_or(""),
            conversation_id = conversation
                .as_ref()
                .map(ConversationId::as_str)
                .unwrap_or(""),
            action = compile::runtime_action_name(&action),
            "resolved conversation from request id alias"
        );
    }
    match action {
        pb::conversation_action::Action::UserMessageAction(action) => {
            let user_message_id = action
                .user_message
                .as_ref()
                .map(|message| message.message_id.as_str())
                .unwrap_or("");
            let interrupted_resolutions = action
                .interrupted_pending_tool_call_resolutions
                .as_ref()
                .map_or(0, |resolutions| resolutions.resolutions.len());
            if forward_if_owner_elsewhere(
                registry,
                handle,
                conversation.as_ref(),
                origin,
                &conversation_action,
            )
            .await
            {
                return ConversationActionOutcome::Handled;
            }
            // The runtime action channel stays alive as long as the
            // generation's output loop exists: during prepare it buffers the
            // message, while running it breaks into the cycle, and while
            // finalizing `deliver` parks it in the pending queue (the
            // turn-end handler then starts the next generation for it).
            let delivered = current.is_some_and(|generation| {
                generation
                    .runtime_actions
                    .send(compile::RuntimeAction::UserMessage {
                        action: action.clone(),
                        origin: origin.cloned(),
                    })
                    .is_ok()
            });
            if delivered {
                tracing::info!(
                    request_id = handle.request_id(),
                    origin_request_id = origin.map(|origin| origin.request_id()).unwrap_or(""),
                    conversation_id = conversation
                        .as_ref()
                        .map(ConversationId::as_str)
                        .unwrap_or(""),
                    user_message_id,
                    interrupted_resolutions,
                    "delivering user message to active run"
                );
                return ConversationActionOutcome::Handled;
            }
            if allow_start {
                if let Some(request) = start_request_for_action(
                    registry,
                    current,
                    conversation.as_ref(),
                    conversation_action.clone(),
                )
                .await
                {
                    tracing::info!(
                        request_id = handle.request_id(),
                        origin_request_id = origin.map(|origin| origin.request_id()).unwrap_or(""),
                        conversation_id = conversation
                            .as_ref()
                            .map(ConversationId::as_str)
                            .unwrap_or(""),
                        user_message_id,
                        interrupted_resolutions,
                        "starting new generation for queued user message"
                    );
                    return ConversationActionOutcome::Start(request);
                }
            }
            tracing::warn!(
                request_id = handle.request_id(),
                origin_request_id = origin.map(|origin| origin.request_id()).unwrap_or(""),
                conversation_id = conversation
                    .as_ref()
                    .map(ConversationId::as_str)
                    .unwrap_or(""),
                user_message_id,
                allow_start,
                "user message action dropped: no active run or conversation template can consume it"
            );
            ConversationActionOutcome::Handled
        }
        pb::conversation_action::Action::BackgroundTaskCompletionAction(action) => {
            tracing::info!(
                request_id = handle.request_id(),
                completions = action.completions.len(),
                "background completion on active stream"
            );
            if forward_if_owner_elsewhere(
                registry,
                handle,
                conversation.as_ref(),
                origin,
                &conversation_action,
            )
            .await
            {
                return ConversationActionOutcome::Handled;
            }
            let conversation_key = conversation
                .as_ref()
                .map(ConversationId::as_str)
                .unwrap_or_else(|| handle.request_id())
                .to_owned();
            let plan = registry
                .evaluate_background_completion(
                    handle.request_id(),
                    &conversation_key,
                    conversation.as_ref().map(ConversationId::as_str),
                    &action,
                )
                .await;
            registry
                .consume_background_completions(&conversation_key, &plan.stale_ids)
                .await;
            let Some(action) = plan.action else {
                tracing::info!(
                    request_id = handle.request_id(),
                    origin_request_id = origin.map(|origin| origin.request_id()).unwrap_or(""),
                    conversation_id = %conversation_key,
                    stale = plan.stale_ids.len(),
                    duplicate = plan.duplicate_ids.len(),
                    progress_only = plan.progress_count,
                    "background completion consumed without execution"
                );
                return ConversationActionOutcome::Handled;
            };
            let delivered = current.is_some_and(|generation| {
                generation
                    .runtime_actions
                    .send(compile::RuntimeAction::BackgroundCompletion {
                        action: action.clone(),
                        origin: origin.cloned(),
                    })
                    .is_ok()
            });
            if delivered {
                return ConversationActionOutcome::Handled;
            }
            if allow_start {
                let mut effective_action = conversation_action.clone();
                effective_action.action = Some(
                    pb::conversation_action::Action::BackgroundTaskCompletionAction(action.clone()),
                );
                if let Some(request) = start_request_for_action(
                    registry,
                    current,
                    conversation.as_ref(),
                    effective_action,
                )
                .await
                {
                    tracing::info!(
                        request_id = handle.request_id(),
                        origin_request_id = origin.map(|origin| origin.request_id()).unwrap_or(""),
                        conversation_id = conversation
                            .as_ref()
                            .map(ConversationId::as_str)
                            .unwrap_or(""),
                        completions = action.completions.len(),
                        "starting new generation for background completion"
                    );
                    return ConversationActionOutcome::Start(request);
                }
            }
            tracing::warn!(
                request_id = handle.request_id(),
                origin_request_id = origin.map(|origin| origin.request_id()).unwrap_or(""),
                conversation_id = conversation
                    .as_ref()
                    .map(ConversationId::as_str)
                    .unwrap_or(""),
                "background completion action dropped: no active run or conversation template can consume it"
            );
            ConversationActionOutcome::Handled
        }
        pb::conversation_action::Action::InjectContextAction(mut action) => {
            let injection_id = action.injection_id.clone();
            let expected_conversation = registry
                .conversation_for_request(&action.expected_run_id)
                .await;
            if let (Some(expected), Some(actual)) =
                (expected_conversation.as_ref(), conversation.as_ref())
            {
                if expected != actual {
                    emit_injection_rejected(
                        handle,
                        origin,
                        &injection_id,
                        format!(
                            "InjectContextAction expected run {} belongs to conversation {}, active transport conversation is {}",
                            action.expected_run_id, expected, actual
                        ),
                    );
                    return ConversationActionOutcome::Handled;
                }
            }
            if forward_if_owner_elsewhere(
                registry,
                handle,
                conversation.as_ref(),
                origin,
                &conversation_action,
            )
            .await
            {
                return ConversationActionOutcome::Handled;
            }
            if action.expected_run_id != handle.request_id() {
                let retargetable = conversation.as_ref().is_some_and(|conversation| {
                    expected_conversation.as_ref() == Some(conversation)
                });
                if retargetable {
                    tracing::info!(
                        request_id = handle.request_id(),
                        origin_request_id = origin.map(|origin| origin.request_id()).unwrap_or(""),
                        conversation_id = conversation
                            .as_ref()
                            .map(ConversationId::as_str)
                            .unwrap_or(""),
                        injection_id = %action.injection_id,
                        from_expected_run_id = %action.expected_run_id,
                        to_active_run_id = handle.request_id(),
                        "retargeting context injection to active conversation run"
                    );
                    action.expected_run_id = handle.request_id().to_owned();
                } else {
                    let reason = if current.is_none() {
                        match conversation.as_ref() {
                            Some(conversation_id) => format!(
                                "InjectContextAction has no active run for conversation {conversation_id}"
                            ),
                            None => "InjectContextAction arrived without an active Run".into(),
                        }
                    } else {
                        format!(
                            "InjectContextAction expected run {}, active run is {}",
                            action.expected_run_id,
                            handle.request_id()
                        )
                    };
                    emit_injection_rejected(handle, origin, &injection_id, reason);
                    return ConversationActionOutcome::Handled;
                }
            }
            let delivered = current.is_some_and(|generation| {
                generation
                    .runtime_actions
                    .send(compile::RuntimeAction::Inject {
                        action: action.clone(),
                        origin: origin.cloned(),
                    })
                    .is_ok()
            });
            if delivered {
                tracing::info!(
                    request_id = handle.request_id(),
                    origin_request_id = origin
                        .map(|origin| origin.request_id())
                        .unwrap_or(""),
                    conversation_id = conversation
                        .as_ref()
                        .map(ConversationId::as_str)
                        .unwrap_or(""),
                    injection_id = %action.injection_id,
                    expected_run_id = %action.expected_run_id,
                    "delivering context injection to active run"
                );
                return ConversationActionOutcome::Handled;
            }
            // The active run is gone or closing. A queued follow-up carrying
            // a user message becomes a new turn instead of being rejected.
            let has_user_context = matches!(
                action.payload.as_ref(),
                Some(pb::inject_context_action::Payload::UserContext(context))
                    if context.user_message.is_some()
            );
            if allow_start && has_user_context {
                if let Some(request) = start_request_for_action(
                    registry,
                    current,
                    conversation.as_ref(),
                    conversation_action.clone(),
                )
                .await
                {
                    tracing::info!(
                        request_id = handle.request_id(),
                        origin_request_id = origin
                            .map(|origin| origin.request_id())
                            .unwrap_or(""),
                        conversation_id = conversation
                            .as_ref()
                            .map(ConversationId::as_str)
                            .unwrap_or(""),
                        injection_id = %action.injection_id,
                        "starting new generation for queued context injection"
                    );
                    return ConversationActionOutcome::Start(request);
                }
            }
            let reason = match conversation.as_ref() {
                Some(conversation_id) => format!(
                    "InjectContextAction has no active run for conversation {conversation_id}"
                ),
                None => "InjectContextAction arrived without an active Run".into(),
            };
            emit_injection_rejected(handle, origin, &injection_id, reason);
            ConversationActionOutcome::Handled
        }
        pb::conversation_action::Action::CancelAction(action) => {
            let origin_request_id = origin.map(|origin| origin.request_id()).unwrap_or("");
            let resolutions = compile::interrupted_tool_results(
                action.interrupted_pending_tool_call_resolutions.as_ref(),
            );
            tracing::info!(
                request_id = handle.request_id(),
                origin_request_id,
                conversation_id = conversation
                    .as_ref()
                    .map(ConversationId::as_str)
                    .unwrap_or(""),
                conversation_source,
                interrupted_resolutions = resolutions.len(),
                resolution_tool_call_ids = resolutions
                    .iter()
                    .map(|resolution| resolution.call_id.as_str())
                    .collect::<Vec<_>>()
                    .join(","),
                "cancel action received"
            );
            if forward_if_owner_elsewhere(
                registry,
                handle,
                conversation.as_ref(),
                origin,
                &conversation_action,
            )
            .await
            {
                return ConversationActionOutcome::Handled;
            }
            if let Some(generation) = current {
                let run = generation.run.lock().clone();
                let run_id = run
                    .as_ref()
                    .map(|run| run.run_id().to_string())
                    .unwrap_or_default();
                tracing::info!(
                    request_id = handle.request_id(),
                    origin_request_id,
                    conversation_id = conversation
                        .as_ref()
                        .map(ConversationId::as_str)
                        .unwrap_or(""),
                    run_id = %run_id,
                    "cancelling active run on cancel action"
                );
                if let Some(run) = run {
                    registry
                        .invalidate_generation(
                            run.run_id(),
                            "cancel_action",
                            conversation.as_ref().map(ConversationId::as_str),
                            Some(handle.request_id()),
                        )
                        .await;
                    if resolutions.is_empty() {
                        run.cancel();
                    } else {
                        run.cancel_with_resolutions(resolutions);
                    }
                } else {
                    // The generation is still preparing its Run: no RunHandle
                    // exists yet, so cancel the prepare task itself and let
                    // the transport finish as cancelled.
                    tracing::info!(
                        request_id = handle.request_id(),
                        origin_request_id,
                        "cancelling generation that is still preparing"
                    );
                    generation.superseded.cancel();
                    let _ = handle
                        .command(TransportCommand::RunFinished {
                            generation: generation.id,
                            finish: RunFinish::Transport(TransportFinish::Cancelled),
                        })
                        .await;
                }
                let aborted = generation.tool_runtime.drain_running().await;
                if !aborted.is_empty() {
                    tracing::info!(
                        request_id = handle.request_id(),
                        aborted = ?aborted,
                        "aborting running tool executions for cancel action"
                    );
                }
                for id in aborted {
                    let _ = handle.emit(&codec::abort(id));
                }
            } else if conversation.is_some() {
                tracing::warn!(
                    request_id = handle.request_id(),
                    origin_request_id,
                    conversation_id = conversation
                        .as_ref()
                        .map(ConversationId::as_str)
                        .unwrap_or(""),
                    "cancel action received but conversation has no active run on this transport"
                );
            } else {
                tracing::warn!(
                    request_id = handle.request_id(),
                    origin_request_id,
                    "cancel action dropped: no conversation binding"
                );
            }
            ConversationActionOutcome::Handled
        }
        pb::conversation_action::Action::CancelSubagentAction(action) => {
            let origin_request_id = origin.map(|origin| origin.request_id()).unwrap_or("");
            tracing::info!(
                request_id = handle.request_id(),
                origin_request_id,
                conversation_id = conversation
                    .as_ref()
                    .map(ConversationId::as_str)
                    .unwrap_or(""),
                conversation_source,
                subagent_id = action.subagent_id.as_str(),
                "cancel subagent action received"
            );
            if forward_if_owner_elsewhere(
                registry,
                handle,
                conversation.as_ref(),
                origin,
                &conversation_action,
            )
            .await
            {
                return ConversationActionOutcome::Handled;
            }
            if let Some(generation) = current {
                if let Some(id) = generation
                    .tool_runtime
                    .running_task_exec_id(&action.subagent_id)
                    .await
                {
                    tracing::info!(
                        request_id = handle.request_id(),
                        exec_id = id,
                        subagent_id = action.subagent_id.as_str(),
                        "aborting subagent on cancel subagent action"
                    );
                    let _ = handle.emit(&codec::abort(id));
                } else {
                    tracing::info!(
                        request_id = handle.request_id(),
                        subagent_id = action.subagent_id.as_str(),
                        "cancel subagent action found no running subagent"
                    );
                }
            } else {
                tracing::warn!(
                    request_id = handle.request_id(),
                    origin_request_id,
                    "cancel subagent action dropped: no active run on this transport"
                );
            }
            ConversationActionOutcome::Handled
        }
        action => {
            tracing::warn!(
                request_id = handle.request_id(),
                action = compile::runtime_action_name(&action),
                "ignoring unsupported runtime ConversationAction"
            );
            ConversationActionOutcome::Handled
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn start_generation(
    registry: &ConversationRegistry,
    handle: &TransportHandle,
    dependencies: &ConversationDependencies,
    blob_sync: &BlobSynchronizer,
    context_sync: &RequestContextSynchronizer,
    tool_runtime_factory: &CursorToolRuntime,
    current: &mut Option<RunGeneration>,
    next_generation: &mut u64,
    request: pb::AgentRunRequest,
) {
    let previous_finished = if let Some(previous) = current.take() {
        previous.superseded.cancel();
        let previous_run = previous.run.lock().clone();
        if let Some(run) = previous_run {
            tracing::info!(
                request_id = handle.request_id(),
                previous_run_id = %run.run_id(),
                "cancelling previous generation on the same transport"
            );
            registry
                .invalidate_generation(
                    run.run_id(),
                    "superseded_same_transport",
                    handle.conversation_id(),
                    Some(handle.request_id()),
                )
                .await;
            run.cancel();
        }
        for id in previous.tool_runtime.interrupt_for_run_replacement().await {
            let _ = handle.emit(&codec::abort(id));
        }
        Some(previous.finished.clone())
    } else {
        None
    };
    let (results, result_receiver) = tool_result_channel();
    let (runtime_actions, runtime_action_receiver) =
        mpsc::unbounded_channel::<compile::RuntimeAction>();
    let tool_runtime = tool_runtime_factory.next_run();
    let tools = ToolDispatcher::with_results(
        tool_runtime.clone(),
        results.clone(),
        dependencies.store.clone(),
        dependencies.web_cache.clone(),
        dependencies.provider.clone(),
        dependencies.auto_review.clone(),
    );
    let generation = RunGeneration {
        id: *next_generation,
        request: request.clone(),
        superseded: CancellationToken::new(),
        finished: CancellationToken::new(),
        run: Arc::new(parking_lot::Mutex::new(None)),
        results,
        runtime_actions,
        tool_runtime,
        tools,
    };
    *next_generation = next_generation.saturating_add(1);
    *current = Some(generation.clone());
    spawn_run_request(
        registry.clone(),
        handle.clone(),
        request,
        dependencies.clone(),
        blob_sync.clone(),
        context_sync.clone(),
        generation,
        previous_finished,
        result_receiver,
        runtime_action_receiver,
    );
}

fn finish_pending(
    handle: &TransportHandle,
    current: &Option<RunGeneration>,
    pending: Option<(u64, TransportFinish)>,
) {
    let Some((generation, finish)) = pending else {
        return;
    };
    if current
        .as_ref()
        .is_some_and(|current| current.id == generation)
    {
        finish_transport(handle, finish);
    }
}

fn finish_transport(handle: &TransportHandle, finish: TransportFinish) {
    match finish {
        TransportFinish::Success => super::finish_success(handle),
        TransportFinish::Failed(error) => {
            let _ = super::finish_failed(handle, &error);
        }
        TransportFinish::Cancelled => {
            let _ = super::finish_cancelled(handle);
        }
    }
}

/// Ends a background completion stream whose notification was consumed
/// without executing: an empty turn end lets the client settle/dequeue the
/// notification, then the stream closes normally.
async fn finish_consumed_stream(handle: &TransportHandle, generation: u64) {
    let _ = handle.emit(&crate::cursor::protocol::events::turn_ended(None));
    let _ = handle
        .command(TransportCommand::RunFinished {
            generation,
            finish: RunFinish::Transport(TransportFinish::Success),
        })
        .await;
}

#[allow(clippy::too_many_arguments)]
fn spawn_run_request(
    registry: ConversationRegistry,
    handle: TransportHandle,
    mut request: pb::AgentRunRequest,
    dependencies: ConversationDependencies,
    blob_sync: BlobSynchronizer,
    context_sync: RequestContextSynchronizer,
    generation: RunGeneration,
    previous_finished: Option<CancellationToken>,
    results: ToolResultReceiver,
    runtime_actions: mpsc::UnboundedReceiver<compile::RuntimeAction>,
) {
    tokio::spawn(async move {
        let _finished = FinishGeneration(generation.finished.clone());
        if let Some(previous_finished) = previous_finished {
            tokio::select! {
                biased;
                _ = generation.superseded.cancelled() => return,
                _ = previous_finished.cancelled() => {}
            }
        }
        if generation.superseded.is_cancelled() {
            return;
        }

        let mut checkpoint = CheckpointBuilder::new(
            dependencies.store.clone(),
            blob_sync.clone(),
            handle.parent().map(|parent| parent.tool_call_id.clone()),
            request.conversation_state.clone(),
        );
        let mut completion_tool_call_ids: Vec<String> = Vec::new();
        let mut completion_conversation_key = String::new();
        let mut completion_required_origins: Vec<RunId> = Vec::new();
        let mut completion_claims: Option<CompletionClaims> = None;
        if let Some(pb::conversation_action::Action::BackgroundTaskCompletionAction(action)) =
            request
                .action
                .as_ref()
                .and_then(|action| action.action.as_ref())
                .cloned()
        {
            let request_conversation = request.conversation_id.clone().filter(|id| !id.is_empty());
            let dedup_conversation = request_conversation
                .clone()
                .unwrap_or_else(|| handle.request_id().to_owned());
            let tool_call_ids = compile::finished_tool_call_ids(&action);
            // A completion that was already accepted must not prepare another
            // generation. The handler checks this before dispatching, but the
            // same guard here covers wake-ups and any other transport entry.
            if !tool_call_ids.is_empty() {
                let mut all_accepted = true;
                for tool_call_id in &tool_call_ids {
                    if !registry
                        .background_completion_accepted(&dedup_conversation, tool_call_id)
                        .await
                    {
                        all_accepted = false;
                        break;
                    }
                }
                if all_accepted {
                    tracing::info!(
                        request_id = handle.request_id(),
                        conversation_id = %dedup_conversation,
                        "duplicate background completion run finished"
                    );
                    let _ = handle
                        .command(TransportCommand::RunFinished {
                            generation: generation.id,
                            finish: RunFinish::Transport(TransportFinish::Success),
                        })
                        .await;
                    return;
                }
            }
            let plan = registry
                .evaluate_background_completion(
                    handle.request_id(),
                    &dedup_conversation,
                    request_conversation.as_deref(),
                    &action,
                )
                .await;
            registry
                .consume_background_completions(&dedup_conversation, &plan.stale_ids)
                .await;
            let Some(filtered_action) = plan.action.clone() else {
                tracing::info!(
                    request_id = handle.request_id(),
                    conversation_id = %dedup_conversation,
                    stale = plan.stale_ids.len(),
                    duplicate = plan.duplicate_ids.len(),
                    progress_only = plan.progress_count,
                    unknown_origin = plan.unknown_ids.len(),
                    "background completion run consumed without execution"
                );
                finish_consumed_stream(&handle, generation.id).await;
                return;
            };
            if let Some(pb::conversation_action::Action::BackgroundTaskCompletionAction(slot)) =
                request
                    .action
                    .as_mut()
                    .and_then(|action| action.action.as_mut())
            {
                *slot = filtered_action.clone();
            }
            completion_conversation_key = dedup_conversation;
            completion_tool_call_ids = compile::finished_tool_call_ids(&filtered_action)
                .into_iter()
                .map(str::to_string)
                .collect();
            if !completion_tool_call_ids.is_empty() {
                if !registry
                    .claim_background_completions(
                        &completion_conversation_key,
                        &completion_tool_call_ids,
                    )
                    .await
                {
                    tracing::info!(
                        request_id = handle.request_id(),
                        conversation_id = %completion_conversation_key,
                        "concurrent duplicate background completion claim rejected"
                    );
                    let _ = handle
                        .command(TransportCommand::RunFinished {
                            generation: generation.id,
                            finish: RunFinish::Transport(TransportFinish::Success),
                        })
                        .await;
                    return;
                }
                completion_claims = Some(CompletionClaims::new(
                    registry.clone(),
                    completion_conversation_key.clone(),
                    completion_tool_call_ids.clone(),
                ));
            }
            completion_required_origins = plan.required_origins.clone();
            tracing::info!(
                request_id = handle.request_id(),
                conversation_id = %completion_conversation_key,
                completions = filtered_action.completions.len(),
                valid = plan.valid_ids.len(),
                stale = plan.stale_ids.len(),
                unknown_origin = plan.unknown_ids.len(),
                "background completion run request"
            );
            checkpoint.record_subagent_completions(&filtered_action);
        }
        // Task subagent runs carry the parent request id in their headers but
        // resolve their own model to a bare id without the parent's selected
        // parameters. Look up the parent's model so the compiler can inherit
        // the reasoning effort, fast flag and context window.
        let parent_request_id = handle.parent().map(|parent| parent.request_id.clone());
        let parent_snapshot = match parent_request_id.as_deref() {
            Some(request_id) => registry.request_model_snapshot(request_id).await,
            None => None,
        };
        let request_headers = handle.request_headers();
        let prepared = tokio::select! {
            biased;
            _ = generation.superseded.cancelled() => return,
            prepared = compile::prepare(
                handle.request_id(),
                &request,
                compile::PrepareDependencies {
                    compiler: &dependencies.compiler,
                    store: &dependencies.store,
                    checkpoint: &checkpoint,
                    blob_sync: &blob_sync,
                    context_sync: &context_sync,
                    local_rules_dir: dependencies.local_rules_dir.as_deref(),
                    parent_request_id: parent_request_id.as_deref(),
                    parent_model: parent_snapshot.as_ref().map(|snapshot| &snapshot.model),
                    parent_overrides: parent_snapshot
                        .as_ref()
                        .map(|snapshot| snapshot.subagent_overrides.as_slice()),
                    request_headers: &request_headers,
                },
            ) => prepared,
        };
        let (mut prepared, context) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                if generation.superseded.is_cancelled() {
                    return;
                }
                tracing::error!(
                    request_id = handle.request_id(),
                    %error,
                    "failed to prepare Cursor Run"
                );
                let _ = handle
                    .command(TransportCommand::RunFinished {
                        generation: generation.id,
                        finish: RunFinish::Transport(TransportFinish::Failed(error)),
                    })
                    .await;
                return;
            }
        };
        if context.background_completion
            && !completion_required_origins.is_empty()
            && !registry
                .background_completion_origins_valid(&completion_required_origins)
                .await
        {
            registry
                .consume_background_completions(
                    &completion_conversation_key,
                    &completion_tool_call_ids,
                )
                .await;
            if let Some(claims) = completion_claims.as_mut() {
                claims.settle();
            }
            tracing::info!(
                request_id = handle.request_id(),
                conversation_id = %prepared.conversation_id,
                "background completion origin invalidated during prepare; finishing without execution"
            );
            finish_consumed_stream(&handle, generation.id).await;
            return;
        }
        registry
            .remember_request_conversation(handle.request_id(), &prepared.conversation_id)
            .await;
        if let Some(run_id) = request.run_id.as_deref().filter(|id| !id.is_empty()) {
            registry
                .remember_request_conversation(run_id, &prepared.conversation_id)
                .await;
        }
        registry
            .remember_request_conversation(prepared.run_id.as_str(), &prepared.conversation_id)
            .await;
        {
            let mut template = request.clone();
            template.action = None;
            template.conversation_state = None;
            template.pre_fetched_blobs.clear();
            template.run_id = None;
            if template.conversation_id.is_none() {
                template.conversation_id = Some(prepared.conversation_id.as_str().to_owned());
            }
            registry
                .remember_conversation_request(&prepared.conversation_id, template)
                .await;
        }
        if handle.conversation_id().is_none() {
            if let Err(error) = handle.set_conversation_id(prepared.conversation_id.as_str()) {
                tracing::warn!(
                    request_id = handle.request_id(),
                    %error,
                    "failed to bind conversation id to transport"
                );
            }
        }
        registry
            .remember_request_model(
                handle.request_id(),
                RequestModelSnapshot {
                    model: prepared.model.clone(),
                    subagent_overrides: context.subagent_overrides.clone(),
                },
            )
            .await;
        checkpoint.configure(
            prepared.model.model_id.clone(),
            prepared.model.context_window_tokens,
            context.checkpoint_prompt.instructions.clone(),
            context.checkpoint_prompt.tools.clone(),
            context.dynamic_tools.keys().cloned().collect(),
            context.turn_user.clone(),
        );
        if context.background_completion {
            let event_id = prepared
                .initial_messages
                .first()
                .and_then(|message| message.runtime_event_id.clone())
                .unwrap_or_else(|| format!("background:{}", prepared.run_id));
            let delivery = registry
                .deliver(
                    &prepared.conversation_id,
                    CompiledMessages {
                        event_id,
                        target_run_id: None,
                        messages: prepared.initial_messages.clone(),
                        delivery: MessageDelivery::InsertMessages,
                        interrupted: Vec::new(),
                        background_completion_tool_call_ids: completion_tool_call_ids.clone(),
                    },
                )
                .await;
            // The notification is queued now (or left in `pending` for the
            // next generation). Only from this point on may a resend be
            // deduplicated; StaleTarget is the one result that never queues.
            if !matches!(delivery, CommandResult::StaleTarget) {
                for tool_call_id in &completion_tool_call_ids {
                    registry
                        .mark_background_completion(prepared.conversation_id.as_str(), tool_call_id)
                        .await;
                }
                if let Some(claims) = completion_claims.as_mut() {
                    claims.settle();
                }
            }
            match delivery {
                CommandResult::Applied | CommandResult::Duplicate => {
                    if !generation.superseded.is_cancelled() {
                        let _ = handle
                            .command(TransportCommand::RunFinished {
                                generation: generation.id,
                                finish: RunFinish::Transport(TransportFinish::Success),
                            })
                            .await;
                    }
                    return;
                }
                CommandResult::RunClosing => {
                    prepared.initial_messages.clear();
                    tokio::select! {
                        biased;
                        _ = generation.superseded.cancelled() => return,
                        _ = registry.wait_until_idle(&prepared.conversation_id) => {}
                    }
                    if let Ok(checkpoint) = dependencies
                        .store
                        .ensure_conversation(&prepared.conversation_id)
                        .await
                    {
                        prepared.base_checkpoint_id = checkpoint;
                    }
                }
                CommandResult::RunEnded => {
                    prepared.initial_messages.clear();
                }
                CommandResult::StaleTarget => {
                    if !generation.superseded.is_cancelled() {
                        let _ = handle
                            .command(TransportCommand::RunFinished {
                                generation: generation.id,
                                finish: RunFinish::Transport(TransportFinish::Success),
                            })
                            .await;
                    }
                    return;
                }
            }
        }
        let pending_entries = registry
            .take_pending_eligible(&prepared.conversation_id)
            .await;
        if !pending_entries.is_empty() {
            let mut messages = pending_entries
                .iter()
                .flat_map(|pending| pending.messages.clone())
                .collect::<Vec<_>>();
            messages.extend(prepared.initial_messages);
            prepared.initial_messages = messages;
            if let Ok(checkpoint) = dependencies
                .store
                .ensure_conversation(&prepared.conversation_id)
                .await
            {
                prepared.base_checkpoint_id = checkpoint;
            }
        }
        if generation.superseded.is_cancelled() {
            return;
        }

        let run_id = prepared.run_id.clone();
        let conversation_id = prepared.conversation_id.clone();
        let (port, core, run_handle) = crate::run::channel(run_id.clone(), 256);
        *generation.run.lock() = Some(run_handle.clone());
        if generation.superseded.is_cancelled() {
            run_handle.cancel();
            *generation.run.lock() = None;
            return;
        }
        let activated = registry
            .activate(
                conversation_id.clone(),
                run_id.clone(),
                handle.clone(),
                run_handle.clone(),
                &completion_required_origins,
            )
            .await;
        if !activated {
            run_handle.cancel();
            *generation.run.lock() = None;
            let restore = pending_entries
                .into_iter()
                .filter(|entry| entry.background_completion_tool_call_ids.is_empty())
                .collect();
            registry.restore_pending(&conversation_id, restore).await;
            registry
                .consume_background_completions(
                    &completion_conversation_key,
                    &completion_tool_call_ids,
                )
                .await;
            if let Some(claims) = completion_claims.as_mut() {
                claims.settle();
            }
            tracing::info!(
                request_id = handle.request_id(),
                conversation_id = %conversation_id,
                "background completion origin invalidated before activation; finishing without execution"
            );
            finish_consumed_stream(&handle, generation.id).await;
            return;
        }
        let cancellation = run_handle.cancellation();
        let engine = RunEngine::new(dependencies.store.clone(), dependencies.provider.clone());
        let core_run = tokio::spawn(async move { engine.run(prepared, port, cancellation).await });
        let output = ConversationOutput::new(
            handle.clone(),
            dependencies.store.clone(),
            context,
            core,
            run_handle,
            registry.clone(),
            ConversationOutputDependencies {
                superseded: generation.superseded.clone(),
                tools: generation.tools.clone(),
                results,
                runtime_actions,
                compiler: dependencies.compiler.clone(),
                blob_sync,
                checkpoint,
                tool_runtime: generation.tool_runtime.clone(),
            },
        );
        let finish = match output.run().await {
            Ok(finish) => finish,
            Err(error) => {
                if generation.superseded.is_cancelled() {
                    RunFinish::Transport(TransportFinish::Cancelled)
                } else {
                    tracing::error!(
                        request_id = handle.request_id(),
                        %error,
                        "Cursor session failed"
                    );
                    RunFinish::Transport(TransportFinish::Failed(error))
                }
            }
        };
        let _ = core_run.await;
        if let Some(parent) = handle.parent() {
            let parent_request_id = parent.request_id.clone();
            let parent_tool_call_id = parent.tool_call_id.clone();
            let (status, detail) = match &finish {
                RunFinish::TurnCompleted { final_text } => {
                    (pb::BackgroundTaskStatus::Success, final_text.clone())
                }
                RunFinish::Transport(TransportFinish::Success) => {
                    (pb::BackgroundTaskStatus::Success, String::new())
                }
                RunFinish::Transport(TransportFinish::Failed(_)) => {
                    (pb::BackgroundTaskStatus::Error, String::new())
                }
                RunFinish::Transport(TransportFinish::Cancelled) => {
                    (pb::BackgroundTaskStatus::Aborted, String::new())
                }
            };
            let agent_id = handle.conversation_id().unwrap_or_default().to_owned();
            // Synchronous subagents never register as background work; waking
            // the parent for them would run the answer twice.
            if registry
                .is_background_subagent(&parent_request_id, &agent_id)
                .await
            {
                let action = pb::BackgroundTaskCompletionAction {
                    completions: vec![pb::BackgroundTaskCompletion {
                        task_id: parent_tool_call_id.clone(),
                        kind: pb::BackgroundTaskKind::Subagent as i32,
                        status: status as i32,
                        title: "Subagent task".into(),
                        detail: (!detail.is_empty()).then_some(detail),
                        reason: pb::BackgroundTaskCompletionReason::TaskFinished as i32,
                        subagent_id: (!agent_id.is_empty()).then_some(agent_id.clone()),
                        tool_call_id: Some(parent_tool_call_id),
                        ..Default::default()
                    }],
                };
                registry
                    .clear_background_subagent(&parent_request_id, &agent_id)
                    .await;
                match registry.transport(&parent_request_id).await {
                    Some(parent_handle) => {
                        match parent_handle
                            .command(TransportCommand::WakeBackgroundCompletion {
                                action: Box::new(action),
                            })
                            .await
                        {
                            Ok(()) => tracing::info!(
                                parent_request_id = %parent_request_id,
                                subagent_id = %agent_id,
                                "background completion delivered to parent"
                            ),
                            Err(error) => tracing::warn!(
                                parent_request_id = %parent_request_id,
                                %error,
                                "parent transport rejected background completion"
                            ),
                        }
                    }
                    None => tracing::info!(
                        parent_request_id = %parent_request_id,
                        "parent transport already closed; background completion skipped"
                    ),
                }
            } else {
                tracing::info!(
                    parent_request_id = %parent_request_id,
                    subagent_id = %agent_id,
                    "subagent was not backgrounded; parent wake skipped"
                );
            }
        }
        registry.release(&conversation_id, &run_id).await;
        if generation
            .run
            .lock()
            .as_ref()
            .is_some_and(|run| run.run_id() == &run_id)
        {
            *generation.run.lock() = None;
        }
        if !generation.superseded.is_cancelled() {
            let _ = handle
                .command(TransportCommand::RunFinished {
                    generation: generation.id,
                    finish,
                })
                .await;
        }
    });
}
