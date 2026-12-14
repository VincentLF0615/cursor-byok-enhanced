//! Wires the Cursor-facing API routes.

pub mod bidi;
pub mod bugbot;
mod handlers;
pub mod proxy;
mod run_sse;

pub use handlers::{router, router_with_agent_review, router_with_upstream};
