//! Compiles Cursor requests and actions into provider-independent Run inputs.

mod action;
mod break_messages;
mod context;
mod images;
mod insert_messages;
mod model;
mod run;

pub use action::*;
pub(crate) use action::{interrupted_tool_results, INTERRUPTED_TOOL_RESULT};
pub(crate) use break_messages::{compile_injection, compile_user_message_action, RuntimeAction};
pub(crate) use insert_messages::{
    compile_background_completion, finished_tool_call_ids, validate_background_completion_structure,
};
pub use run::*;
