//! Serves Auto-Review classification requests locally when the console selects
//! the Magpie classifier.
//!
//! Clients (managed-local / private-inference loops) call
//! `aiserver.v1.AiService/ClassifyAgentAutoReview` through the bridge proxy.
//! Official mode forwards the call upstream untouched; Magpie mode answers it
//! here with the configured Magpie model.
use std::time::Instant;

use axum::{
    body::{to_bytes, Body},
    extract::{Extension, State},
    http::{header, HeaderValue, Request, Response, StatusCode},
};
use prost::Message;

use crate::{
    api::cursor::proxy::{self, CursorProxy},
    cursor::{
        protocol::{connect, proto::aiserver::v1 as ai},
        services::auto_review,
        transport::TransportRegistry,
    },
    Result,
};

pub async fn classify_agent_auto_review(
    State(registry): State<TransportRegistry>,
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let state = registry.auto_review();
    let config = state.config();
    if !config.local() {
        return proxy::forward(Extension(proxy), request).await;
    }
    let (_, body) = request.into_parts();
    let body = to_bytes(body, usize::MAX)
        .await
        .map_err(|error| crate::Error::Protocol(format!("cannot read request body: {error}")))?;
    let request: ai::ClassifyAgentAutoReviewRequest = connect::decode_unary(&body)?;
    let started = Instant::now();
    let result = match request.args.as_ref() {
        Some(args) => {
            match auto_review::classify_magpie(
                registry.provider(),
                registry.store(),
                config.model.trim(),
                args,
                &request.workspace_paths,
                config.magpie_timeout(),
            )
            .await
            {
                Ok(reply) => {
                    tracing::info!(
                        source = "magpie",
                        tool_call_id = args.tool_call_id.as_str(),
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "auto review classifier call finished"
                    );
                    reply.result
                }
                Err(error) => {
                    tracing::warn!(
                        %error,
                        tool_call_id = args.tool_call_id.as_str(),
                        error_kind = error.kind(),
                        stage = error.stage(),
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "auto review local classifier failed"
                    );
                    auto_review::error_result(&error.to_string())
                }
            }
        }
        None => auto_review::error_result("missing classifier args"),
    };
    let payload = ai::ClassifyAgentAutoReviewResponse {
        result: Some(result),
        server_duration_ms: Some(u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX)),
    }
    .encode_to_vec();
    let mut response = Response::new(Body::from(payload));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    Ok(response)
}
