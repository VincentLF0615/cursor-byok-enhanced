//! Wires the Cursor-facing API routes.

pub mod auto_review;
pub mod bidi;
pub mod bugbot;
pub(crate) mod handlers;
pub mod proxy;
mod run_poll;
mod run_sse;

pub use handlers::{router, router_with_agent_review, router_with_upstream};
