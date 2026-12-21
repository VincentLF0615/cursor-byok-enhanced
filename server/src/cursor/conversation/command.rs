//! Defines commands accepted by a Conversation runtime.

use crate::{
    cursor::{protocol::proto::agent::v1 as pb, transport::TransportHandle},
    Error,
};

#[derive(Debug)]
pub enum RunFinish {
    /// The model turn ended and the transport waits for the next client
    /// action. `final_text` carries the assistant's last answer so a finished
    /// background subagent can hand its result to the parent conversation.
    TurnCompleted {
        final_text: String,
    },
    Transport(TransportFinish),
}

#[derive(Debug)]
pub enum TransportFinish {
    Success,
    Failed(Error),
    Cancelled,
}

#[derive(Debug)]
pub enum TransportCommand {
    Append {
        seqno: i64,
        message: Box<pb::AgentClientMessage>,
    },
    RunFinished {
        generation: u64,
        finish: RunFinish,
    },
    /// A finished background subagent hands its result back to the parent
    /// conversation. The client does not always dispatch this completion on
    /// its own, so the bridge drives the wake-up itself.
    WakeBackgroundCompletion {
        action: Box<pb::BackgroundTaskCompletionAction>,
    },
    /// A resend of a completion that was already accepted. The transport that
    /// carried the resend ends normally without touching the original run.
    FinishDuplicate,
    /// A background completion consumed without executing (stale origin,
    /// duplicate, or progress-only). Ends the stream with an empty turn end
    /// so the client can dequeue it.
    FinishConsumed,
    /// A ConversationAction that arrived on a transport which no longer owns
    /// the conversation's active run. The owning transport applies it to its
    /// active generation and sends delivery state back to `origin`.
    ForwardAction {
        action: Box<pb::ConversationAction>,
        origin: TransportHandle,
    },
    Disconnect,
}
