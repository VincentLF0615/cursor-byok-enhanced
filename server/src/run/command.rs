//! Defines Run commands and their explicit delivery results.

use tokio::sync::oneshot;

use crate::model::{CanonicalMessage, ToolResult};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandResult {
    Applied,
    Duplicate,
    RunClosing,
    RunEnded,
    StaleTarget,
}

/// A result the client already produced for a pending tool call that it
/// interrupted (Cursor `interrupted_pending_tool_call_resolutions` on
/// `CancelAction` / `UserMessageAction`). Resuming or cancelling a tool round
/// commits these instead of inventing a generic interrupted result, and a
/// replayed round never re-dispatches a call that carries one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InterruptedToolResult {
    pub call_id: String,
    pub content: String,
    pub is_error: bool,
}

#[derive(Debug)]
pub struct MessageBatch {
    pub event_id: String,
    pub messages: Vec<CanonicalMessage>,
    pub result: oneshot::Sender<CommandResult>,
    /// Client-provided results for pending tool calls interrupted by this
    /// message. Empty for ordinary insertions.
    pub interrupted: Vec<InterruptedToolResult>,
}

impl MessageBatch {
    pub fn complete(self, result: CommandResult) {
        let _ = self.result.send(result);
    }
}

#[derive(Debug)]
pub enum RunCommand {
    ToolResult(ToolResult),
    InsertMessages(MessageBatch),
    BreakMessages(MessageBatch),
    Cancel,
}
