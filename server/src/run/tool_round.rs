//! Executes one logical round of Tool calls and results.
use std::{
    collections::HashSet,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use tokio_util::sync::CancellationToken;

use crate::{
    model::{CheckpointId, PreparedRun, ToolCall, ToolResult, ToolRoundAssistant, ToolRoundId},
    store::Store,
};

use super::{
    CommitBarrier, CommitCause, InterruptedToolResult, MessageBatch, MessagesCommitted, RunCommand,
    RunEvent, RunFailure, RunOutcome, RunPort,
};

/// Fallback text when a cancel settles a pending call the client did not
/// provide a resolution for.
const CANCELLED_TOOL_RESULT: &str = "Tool execution was cancelled before it completed.";
/// Fallback text when a newer user message interrupts a pending call.
const INTERRUPTED_BY_MESSAGE_RESULT: &str =
    "Tool execution was interrupted by a newer user message.";
/// Fallback text when a resumed tool round times out waiting for the client.
const RESUMED_TIMEOUT_RESULT: &str =
    "Tool execution was interrupted: the resumed run received no result from the client in time.";
/// How long a replayed (resumed) tool round waits for the client before it is
/// settled as interrupted. A resumed call was already dispatched once, so the
/// client may no longer answer it at all (scenario B: the run hung for 17
/// minutes with `provider_call_index=-1`).
const DEFAULT_RESUME_TOOL_TIMEOUT_MS: u64 = 120_000;
/// How often a tool round waiting for client results logs its progress.
const TOOL_WAIT_LOG_INTERVAL: Duration = Duration::from_secs(30);

/// Test / configuration override for [`resume_tool_timeout`]. Zero keeps the
/// environment/default behavior.
static RESUME_TOOL_TIMEOUT_MS: AtomicU64 = AtomicU64::new(0);

/// Overrides how long a resumed tool round waits for client results.
pub fn set_resume_tool_timeout(timeout: Duration) {
    let millis = timeout.as_millis().clamp(1, u64::MAX as u128) as u64;
    RESUME_TOOL_TIMEOUT_MS.store(millis, Ordering::Relaxed);
}

pub fn resume_tool_timeout() -> Duration {
    let configured = RESUME_TOOL_TIMEOUT_MS.load(Ordering::Relaxed);
    if configured > 0 {
        return Duration::from_millis(configured);
    }
    if let Ok(raw) = std::env::var("CURSOR_BRIDGE_RESUME_TOOL_TIMEOUT_MS") {
        if let Ok(millis) = raw.trim().parse::<u64>() {
            if millis > 0 {
                return Duration::from_millis(millis);
            }
        }
    }
    Duration::from_millis(DEFAULT_RESUME_TOOL_TIMEOUT_MS)
}

pub(super) struct ToolRound {
    pub id: ToolRoundId,
    pub assistant: ToolRoundAssistant,
    pub calls: Vec<ToolCall>,
    pub recovered_started_at_ms: Option<u64>,
}

pub(super) async fn execute(
    store: &Store,
    prepared: &PreparedRun,
    client: &mut RunPort,
    cancellation: &CancellationToken,
    mut checkpoint: CheckpointId,
    round: ToolRound,
    insertions: Vec<MessageBatch>,
) -> std::result::Result<CheckpointId, RunOutcome> {
    let ToolRound {
        id: round_id,
        assistant,
        calls,
        recovered_started_at_ms,
    } = round;
    if cancellation.is_cancelled() {
        return Err(RunOutcome::Cancelled);
    }
    let resumed = recovered_started_at_ms.is_some();
    store
        .create_tool_round(
            &round_id,
            &prepared.run_id,
            checkpoint,
            &assistant,
            &calls,
            recovered_started_at_ms,
        )
        .await
        .map_err(failed)?;
    tracing::info!(
        round_id = %round_id,
        checkpoint_id = checkpoint.0,
        calls = calls.len(),
        resumed,
        "tool round started"
    );
    if resumed {
        tracing::info!(
            round_id = %round_id,
            run_id = %prepared.run_id,
            timeout_ms = resume_tool_timeout().as_millis() as u64,
            "resumed tool round waits for client results under timeout"
        );
    }
    send(
        client,
        RunEvent::MessagesCommitted(MessagesCommitted {
            checkpoint_id: checkpoint,
            tool_round_version: 0,
            cause: CommitCause::ToolRoundStarted(round_id.clone()),
            barrier: CommitBarrier::None,
        }),
    )
    .await?;
    send(
        client,
        RunEvent::ExecuteToolRound {
            round_id: round_id.clone(),
            calls: calls.clone(),
        },
    )
    .await?;

    let mut remaining = calls.len();
    let mut completed_call_ids = HashSet::new();
    let mut pending_insertions = insertions;
    let started = tokio::time::Instant::now();
    let deadline = resumed.then(|| started + resume_tool_timeout());
    let mut wait_log = tokio::time::interval(TOOL_WAIT_LOG_INTERVAL);
    wait_log.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    wait_log.tick().await;
    while remaining > 0 {
        let command = tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                tracing::info!(
                    round_id = %round_id,
                    run_id = %prepared.run_id,
                    remaining,
                    completed = completed_call_ids.len(),
                    "tool round cancelled while waiting for tool results"
                );
                let resolutions = client.take_interrupt_resolutions();
                settle_unfinished(
                    store,
                    prepared,
                    client,
                    checkpoint,
                    &round_id,
                    &calls,
                    &completed_call_ids,
                    &resolutions,
                    CANCELLED_TOOL_RESULT,
                    true,
                    cancellation,
                )
                .await?;
                return Err(RunOutcome::Cancelled);
            }
            _ = wait_log.tick() => {
                tracing::info!(
                    round_id = %round_id,
                    run_id = %prepared.run_id,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    remaining,
                    completed = completed_call_ids.len(),
                    pending_call_ids = pending_call_ids(&calls, &completed_call_ids).join(","),
                    "tool round still waiting for client tool results"
                );
                continue;
            }
            _ = wait_for_deadline(deadline) => {
                let pending = pending_call_ids(&calls, &completed_call_ids);
                tracing::warn!(
                    round_id = %round_id,
                    run_id = %prepared.run_id,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    timeout_ms = resume_tool_timeout().as_millis() as u64,
                    remaining,
                    completed = completed_call_ids.len(),
                    tool_call_ids = pending.join(","),
                    "resumed tool round timed out waiting for client results; settling as interrupted"
                );
                let _ = client
                    .events
                    .send(RunEvent::ToolRoundTimedOut {
                        round_id: round_id.clone(),
                        tool_call_ids: pending,
                    })
                    .await;
                let resolutions = client.take_interrupt_resolutions();
                checkpoint = settle_unfinished(
                    store,
                    prepared,
                    client,
                    checkpoint,
                    &round_id,
                    &calls,
                    &completed_call_ids,
                    &resolutions,
                    RESUMED_TIMEOUT_RESULT,
                    false,
                    cancellation,
                )
                .await?;
                checkpoint = super::messages::append_batches(
                    store,
                    prepared,
                    client,
                    cancellation,
                    checkpoint,
                    pending_insertions,
                )
                .await?
                .0;
                return Ok(checkpoint);
            }
            command = client.commands.recv() => command,
        };
        match command {
            Some(RunCommand::ToolResult(result)) => {
                let call_id = result.call_id.clone();
                if completed_call_ids.contains(&call_id) {
                    continue;
                }
                let committed = store
                    .commit_tool_result(
                        &prepared.conversation_id,
                        &prepared.run_id,
                        &round_id,
                        &result,
                    )
                    .await
                    .map_err(failed)?;
                checkpoint = committed.checkpoint_id;
                completed_call_ids.insert(call_id.clone());
                tracing::info!(
                    round_id = %round_id,
                    call_id,
                    checkpoint_id = checkpoint.0,
                    tool_round_version = committed.tool_round_version,
                    completion_seq = committed.completion_seq,
                    settled = committed.settled,
                    "tool result committed"
                );
                remaining -= 1;
                let (barrier, ready) = if committed.settled {
                    let (barrier, ready) = CommitBarrier::before_continue();
                    (barrier, Some(ready))
                } else {
                    (CommitBarrier::None, None)
                };
                send(
                    client,
                    RunEvent::MessagesCommitted(MessagesCommitted {
                        checkpoint_id: checkpoint,
                        tool_round_version: committed.tool_round_version,
                        cause: CommitCause::ToolResult {
                            call_id,
                            interrupted: false,
                        },
                        barrier,
                    }),
                )
                .await?;
                if let Some(ready) = ready {
                    super::engine::wait_for_state_ready(ready, cancellation).await?;
                }
            }
            Some(RunCommand::BreakMessages(messages)) => {
                tracing::info!(
                    round_id = %round_id,
                    run_id = %prepared.run_id,
                    event_id = %messages.event_id,
                    messages = messages.messages.len(),
                    interrupted = messages.interrupted.len(),
                    remaining,
                    completed = completed_call_ids.len(),
                    "breaking tool round for newer user message"
                );
                checkpoint = settle_unfinished(
                    store,
                    prepared,
                    client,
                    checkpoint,
                    &round_id,
                    &calls,
                    &completed_call_ids,
                    &messages.interrupted,
                    INTERRUPTED_BY_MESSAGE_RESULT,
                    false,
                    cancellation,
                )
                .await?;
                checkpoint = super::messages::append_batches(
                    store,
                    prepared,
                    client,
                    cancellation,
                    checkpoint,
                    pending_insertions,
                )
                .await?
                .0;
                checkpoint = super::messages::append_batches(
                    store,
                    prepared,
                    client,
                    cancellation,
                    checkpoint,
                    vec![messages],
                )
                .await?
                .0;
                return Ok(checkpoint);
            }
            Some(RunCommand::InsertMessages(insertion)) => pending_insertions.push(insertion),
            Some(RunCommand::Cancel) => {
                tracing::info!(
                    round_id = %round_id,
                    run_id = %prepared.run_id,
                    remaining,
                    "tool round cancelled by run command"
                );
                let resolutions = client.take_interrupt_resolutions();
                settle_unfinished(
                    store,
                    prepared,
                    client,
                    checkpoint,
                    &round_id,
                    &calls,
                    &completed_call_ids,
                    &resolutions,
                    CANCELLED_TOOL_RESULT,
                    true,
                    cancellation,
                )
                .await?;
                return Err(RunOutcome::Cancelled);
            }
            None => return Err(client_failure()),
        }
    }
    checkpoint = super::messages::append_batches(
        store,
        prepared,
        client,
        cancellation,
        checkpoint,
        pending_insertions,
    )
    .await?
    .0;
    Ok(checkpoint)
}

fn pending_call_ids(calls: &[ToolCall], completed: &HashSet<String>) -> Vec<String> {
    calls
        .iter()
        .filter(|call| !completed.contains(&call.call_id))
        .map(|call| call.call_id.clone())
        .collect()
}

/// Commits an interrupted (or client-resolved) result for every call of the
/// round that has not produced a result yet, settling the round so the
/// conversation checkpoint no longer carries `pending_tool_calls`.
///
/// `ignore_errors` is used by cancellation: a superseding run may have claimed
/// the conversation (or the transport may be gone), and a settle that loses
/// ownership must not turn a cancelled run into a failed one — resume guards
/// on the store cover whatever could not be committed here.
#[allow(clippy::too_many_arguments)]
async fn settle_unfinished(
    store: &Store,
    prepared: &PreparedRun,
    client: &RunPort,
    mut checkpoint: CheckpointId,
    round_id: &ToolRoundId,
    calls: &[ToolCall],
    completed_call_ids: &HashSet<String>,
    resolutions: &[InterruptedToolResult],
    fallback: &str,
    ignore_errors: bool,
    cancellation: &CancellationToken,
) -> std::result::Result<CheckpointId, RunOutcome> {
    for call in calls
        .iter()
        .filter(|call| !completed_call_ids.contains(&call.call_id))
    {
        let result = match resolutions
            .iter()
            .find(|resolution| resolution.call_id == call.call_id)
        {
            Some(resolution) => ToolResult {
                call_id: call.call_id.clone(),
                content: resolution.content.clone(),
                is_error: resolution.is_error,
                image: None,
            },
            None => ToolResult {
                call_id: call.call_id.clone(),
                content: fallback.into(),
                is_error: true,
                image: None,
            },
        };
        let resolved_by_client = resolutions
            .iter()
            .any(|resolution| resolution.call_id == call.call_id);
        let committed = match store
            .commit_tool_result(
                &prepared.conversation_id,
                &prepared.run_id,
                round_id,
                &result,
            )
            .await
        {
            Ok(committed) => committed,
            Err(error) if ignore_errors => {
                tracing::warn!(
                    round_id = %round_id,
                    run_id = %prepared.run_id,
                    call_id = call.call_id,
                    %error,
                    "failed to settle pending tool call during cancellation"
                );
                continue;
            }
            Err(error) => return Err(failed(error)),
        };
        checkpoint = committed.checkpoint_id;
        tracing::info!(
            round_id = %round_id,
            call_id = call.call_id,
            resolved_by_client,
            checkpoint_id = checkpoint.0,
            tool_round_version = committed.tool_round_version,
            completion_seq = committed.completion_seq,
            settled = committed.settled,
            "pending tool call settled as interrupted"
        );
        let (barrier, ready) = if committed.settled && !ignore_errors {
            let (barrier, ready) = CommitBarrier::before_continue();
            (barrier, Some(ready))
        } else {
            // Cancellation settles the store without waiting for the client
            // to acknowledge checkpoint Blobs: a client that stopped reading
            // (or a transport being torn down) must not delay or block the
            // cancelled end-of-stream.
            (CommitBarrier::None, None)
        };
        if client
            .events
            .send(RunEvent::MessagesCommitted(MessagesCommitted {
                checkpoint_id: checkpoint,
                tool_round_version: committed.tool_round_version,
                cause: CommitCause::ToolResult {
                    call_id: call.call_id.clone(),
                    interrupted: true,
                },
                barrier,
            }))
            .await
            .is_err()
            && !ignore_errors
        {
            return Err(client_failure());
        }
        // A cancelled run must not block here: `wait_for_state_ready` returns
        // cancelled immediately on a cancelled token, and the output task
        // still publishes the settled checkpoint before the stream ends.
        if let Some(ready) = ready {
            if !ignore_errors {
                super::engine::wait_for_state_ready(ready, cancellation).await?;
            }
        }
    }
    Ok(checkpoint)
}

async fn wait_for_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn send(client: &RunPort, event: RunEvent) -> std::result::Result<(), RunOutcome> {
    client
        .events
        .send(event)
        .await
        .map_err(|_| client_failure())
}

fn failed(error: crate::Error) -> RunOutcome {
    RunOutcome::Failed(error.into())
}

fn client_failure() -> RunOutcome {
    RunOutcome::Failed(RunFailure::Client("client event channel closed".into()))
}
