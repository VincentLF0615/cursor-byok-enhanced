//! Classifies Cursor actions and selects their message delivery behavior.

use crate::{
    cursor::protocol::proto::agent::v1 as pb,
    model::{CanonicalMessage, RunId},
    run::InterruptedToolResult,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageDelivery {
    Ignore,
    InsertMessages,
    BreakMessages,
}

#[derive(Clone, Debug)]
pub struct CompiledMessages {
    pub event_id: String,
    pub target_run_id: Option<RunId>,
    pub messages: Vec<CanonicalMessage>,
    pub delivery: MessageDelivery,
    /// Client-provided results for pending tool calls interrupted by this
    /// message (see [`InterruptedToolResult`]).
    pub interrupted: Vec<InterruptedToolResult>,
    /// Finished background tool call ids carried by this message batch. Used
    /// to drop queued background-completion notifications whose originating
    /// generation was invalidated after they were queued.
    pub background_completion_tool_call_ids: Vec<String>,
}

impl CompiledMessages {
    pub fn ignored(event_id: impl Into<String>) -> Self {
        Self {
            event_id: event_id.into(),
            target_run_id: None,
            messages: Vec::new(),
            delivery: MessageDelivery::Ignore,
            interrupted: Vec::new(),
            background_completion_tool_call_ids: Vec::new(),
        }
    }
}

/// Fallback text for a pending tool call whose client-provided interrupted
/// resolution is missing.
pub(crate) const INTERRUPTED_TOOL_RESULT: &str =
    "Tool execution was interrupted before it returned a result.";

/// Converts the client-provided `interrupted_pending_tool_call_resolutions`
/// attached to a `CancelAction` / `UserMessageAction` into run-layer results.
pub(crate) fn interrupted_tool_results(
    resolutions: Option<&pb::InterruptedPendingToolCallResolutions>,
) -> Vec<InterruptedToolResult> {
    let Some(resolutions) = resolutions else {
        return Vec::new();
    };
    resolutions
        .resolutions
        .iter()
        .filter(|resolution| !resolution.tool_call_id.is_empty())
        .map(|resolution| {
            let (content, is_error) = match resolution.resolution.as_ref() {
                Some(resolution) => crate::cursor::tools::interrupted_resolution_text(resolution),
                None => (INTERRUPTED_TOOL_RESULT.into(), true),
            };
            InterruptedToolResult {
                call_id: resolution.tool_call_id.clone(),
                content,
                is_error,
            }
        })
        .collect()
}

pub fn delivery(action: &pb::conversation_action::Action) -> MessageDelivery {
    use pb::conversation_action::Action;
    match action {
        Action::BackgroundTaskCompletionAction(_)
        | Action::BackgroundShellAction(_)
        | Action::BackgroundSubagentAction(_)
        | Action::AsyncAskQuestionCompletionAction(_)
        | Action::SubscriptionNotificationAction(_)
        | Action::GoalContinuationAction(_) => MessageDelivery::InsertMessages,
        Action::UserMessageAction(_) | Action::InjectContextAction(_) => {
            MessageDelivery::BreakMessages
        }
        Action::CancelAction(_)
        | Action::CancelSubagentAction(_)
        | Action::ResumeAction(_)
        | Action::SummarizeAction(_)
        | Action::ShellCommandAction(_)
        | Action::StartPlanAction(_)
        | Action::ExecutePlanAction(_) => MessageDelivery::Ignore,
    }
}

/// Proto variant name used in diagnostics and protocol errors.
pub fn runtime_action_name(action: &pb::conversation_action::Action) -> &'static str {
    use pb::conversation_action::Action;

    match action {
        Action::UserMessageAction(_) => "UserMessageAction",
        Action::ResumeAction(_) => "ResumeAction",
        Action::CancelAction(_) => "CancelAction",
        Action::SummarizeAction(_) => "SummarizeAction",
        Action::ShellCommandAction(_) => "ShellCommandAction",
        Action::StartPlanAction(_) => "StartPlanAction",
        Action::ExecutePlanAction(_) => "ExecutePlanAction",
        Action::AsyncAskQuestionCompletionAction(_) => "AsyncAskQuestionCompletionAction",
        Action::CancelSubagentAction(_) => "CancelSubagentAction",
        Action::BackgroundTaskCompletionAction(_) => "BackgroundTaskCompletionAction",
        Action::BackgroundShellAction(_) => "BackgroundShellAction",
        Action::BackgroundSubagentAction(_) => "BackgroundSubagentAction",
        Action::SubscriptionNotificationAction(_) => "SubscriptionNotificationAction",
        Action::GoalContinuationAction(_) => "GoalContinuationAction",
        Action::InjectContextAction(_) => "InjectContextAction",
    }
}

/// Snake-case variant name for structured logs and trace metadata.
pub fn action_type_name(action: &pb::conversation_action::Action) -> &'static str {
    use pb::conversation_action::Action;

    match action {
        Action::UserMessageAction(_) => "user_message",
        Action::ResumeAction(_) => "resume",
        Action::CancelAction(_) => "cancel",
        Action::SummarizeAction(_) => "summarize",
        Action::ShellCommandAction(_) => "shell_command",
        Action::StartPlanAction(_) => "start_plan",
        Action::ExecutePlanAction(_) => "execute_plan",
        Action::AsyncAskQuestionCompletionAction(_) => "async_ask_question_completion",
        Action::CancelSubagentAction(_) => "cancel_subagent",
        Action::BackgroundTaskCompletionAction(_) => "background_task_completion",
        Action::BackgroundShellAction(_) => "background_shell",
        Action::BackgroundSubagentAction(_) => "background_subagent",
        Action::SubscriptionNotificationAction(_) => "subscription_notification",
        Action::GoalContinuationAction(_) => "goal_continuation",
        Action::InjectContextAction(_) => "inject_context",
    }
}
