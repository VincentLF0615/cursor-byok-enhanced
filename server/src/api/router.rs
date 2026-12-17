//! Builds the top-level server router.

use crate::{
    cursor::{
        services::{auto_review::AutoReviewConfig, bugbot::AgentReviewConfig},
        transport::TransportRegistry,
    },
    network::NetworkClients,
    Result,
};

pub fn router(registry: TransportRegistry, clients: NetworkClients) -> Result<axum::Router> {
    super::cursor::router(registry, clients)
}

pub fn router_with_agent_review(
    registry: TransportRegistry,
    clients: NetworkClients,
    agent_review: AgentReviewConfig,
    auto_review: AutoReviewConfig,
    upstream: Option<String>,
) -> Result<axum::Router> {
    super::cursor::router_with_agent_review(registry, clients, agent_review, auto_review, upstream)
}
