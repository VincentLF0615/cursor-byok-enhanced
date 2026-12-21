//! Implements Cursor HTTP endpoints outside the Agent Run stream.
use axum::{
    body::{to_bytes, Body, Bytes},
    extract::{DefaultBodyLimit, Extension, State},
    http::{header, HeaderMap, HeaderValue, Request, Response, StatusCode},
    routing::{get, post},
    Router,
};
use prost::Message;
use tower_http::decompression::RequestDecompressionLayer;

use crate::{
    api::cursor::{
        auto_review as auto_review_api, bidi,
        bugbot::{self, BugbotRegistry},
        proxy::{self, CursorProxy},
        run_poll, run_sse,
    },
    cursor::{
        conversation::TransportCommand,
        protocol::{
            connect,
            proto::{agent::v1 as agent, aiserver::v1 as ai},
        },
        services::{
            account, analytics, auto_review::AutoReviewConfig, bugbot::AgentReviewConfig,
            commit_message, compatibility, entitlement::FreeEntitlementCache, knowledge,
            model_catalog, server_config, tab,
        },
        transport::{TransportParent, TransportRegistry},
    },
    Result,
};

pub fn router(
    registry: TransportRegistry,
    clients: crate::network::NetworkClients,
) -> Result<Router> {
    router_with_agent_review(
        registry,
        clients,
        AgentReviewConfig::default(),
        AutoReviewConfig::default(),
        None,
    )
}

/// Builds the Cursor router with the Agent Review and Auto-Review classifier
/// modes selected in the bridge console. Official mode keeps both traffic kinds
/// on the Cursor upstream.
pub fn router_with_agent_review(
    registry: TransportRegistry,
    clients: crate::network::NetworkClients,
    agent_review: AgentReviewConfig,
    auto_review: AutoReviewConfig,
    upstream: Option<String>,
) -> Result<Router> {
    registry.set_auto_review(auto_review);
    registry.set_agent_review(agent_review);
    // The official classifier shares the Cursor upstream base so integration
    // tests can point both forwarding and classification at a local fake.
    if let Some(upstream) = upstream.as_deref() {
        registry.auto_review().set_official_base(upstream);
    }
    let proxy = match upstream {
        Some(upstream) => CursorProxy::with_upstream(clients, upstream),
        None => CursorProxy::cursor(clients),
    };
    let knowledge = knowledge::KnowledgeService::managed()?;
    let bugbot = BugbotRegistry::with_state(registry.agent_review_state());
    Ok(router_with_proxy(registry, proxy, knowledge, bugbot))
}

/// Builds the Cursor router, optionally forwarding unrecognized traffic to an
/// explicit upstream base URL. `None` keeps the production Cursor upstream; the
/// override exists for integration tests with a local fake upstream.
#[doc(hidden)]
pub fn router_with_upstream(
    registry: TransportRegistry,
    clients: crate::network::NetworkClients,
    upstream: Option<String>,
) -> Result<Router> {
    router_with_agent_review(
        registry,
        clients,
        AgentReviewConfig::default(),
        AutoReviewConfig::default(),
        upstream,
    )
}

fn router_with_proxy(
    registry: TransportRegistry,
    proxy: CursorProxy,
    knowledge_service: knowledge::KnowledgeService,
    bugbot: BugbotRegistry,
) -> Router {
    let web_cache = registry.web_cache().router();
    let free_entitlements = FreeEntitlementCache::default();
    Router::new()
        .route("/__byok-api__/healthz", get(health))
        .route("/agent.v1.AgentService/RunSSE", post(run_sse_handler))
        .route("/agent.v1.AgentService/RunPoll", post(run_poll_handler))
        .route("/aiserver.v1.BidiService/BidiAppend", post(bidi_handler))
        .route(
            crate::cursor::services::auto_review::CLASSIFY_AUTO_REVIEW_PATH,
            post(auto_review_api::classify_agent_auto_review),
        )
        .route(
            "/aiserver.v1.AiService/StreamBugBotAgentic",
            post(bugbot::bidi_handler),
        )
        .route(
            "/aiserver.v1.AiService/StreamBugBotAgenticSSE",
            post(bugbot::sse_handler),
        )
        .route(
            "/aiserver.v1.AiService/StreamBugBotAgenticPoll",
            post(bugbot::poll_handler),
        )
        .route(
            "/aiserver.v1.AiService/AvailableDocs",
            post(compatibility::available_docs),
        )
        .route(
            "/aiserver.v1.DashboardService/GetEffectiveUserPlugins",
            post(compatibility::effective_user_plugins),
        )
        .route(
            "/aiserver.v1.DashboardService/GetUserPrivacyMode",
            post(compatibility::user_privacy_mode),
        )
        .route(
            "/agent.v1.AgentService/UpdateConversationMetadata",
            post(compatibility::update_conversation_metadata),
        )
        .route(
            "/aiserver.v1.AiService/GetServerConfig",
            post(server_config::get),
        )
        .route(
            "/aiserver.v1.ServerConfigService/GetServerConfig",
            post(server_config::get),
        )
        .route(
            "/aiserver.v1.AiService/AvailableModels",
            post(model_catalog::available_models),
        )
        .route(
            "/agent.v1.AgentService/GetUsableModels",
            post(model_catalog::usable_models),
        )
        .route(
            "/aiserver.v1.AiService/GetUsableModels",
            post(model_catalog::usable_models),
        )
        .route(
            "/aiserver.v1.AiService/WriteGitCommitMessage",
            post(commit_message::write_git_commit_message),
        )
        .route(
            "/aiserver.v1.NetworkService/IsConnected",
            post(is_connected),
        )
        .route(
            "/agent.v1.AgentService/GetDefaultModelForCli",
            post(model_catalog::default_model_for_cli),
        )
        .route(
            "/aiserver.v1.AiService/GetDefaultModelForCli",
            post(model_catalog::default_model_for_cli),
        )
        .route(
            "/aiserver.v1.AiService/GetDefaultModel",
            post(model_catalog::default_model),
        )
        .route(
            "/aiserver.v1.AiService/GetDefaultModelNudgeData",
            post(model_catalog::default_model_nudge),
        )
        .route(
            "/aiserver.v1.AuthService/GetEmail",
            post(account::get_email),
        )
        .route(
            "/aiserver.v1.AuthService/GetUserMeta",
            post(account::get_user_meta),
        )
        .route("/aiserver.v1.DashboardService/GetMe", post(account::get_me))
        .route(
            "/aiserver.v1.DashboardService/GetTeams",
            post(account::get_teams),
        )
        .route(
            "/aiserver.v1.DashboardService/GetUserProfile",
            post(account::get_user_profile),
        )
        .route(
            "/aiserver.v1.DashboardService/GetCurrentPeriodUsage",
            post(account::current_period_usage),
        )
        .route(
            "/aiserver.v1.DashboardService/GetUsageLimitStatusAndActiveGrants",
            post(account::usage_limit_status),
        )
        .route(
            "/aiserver.v1.AiService/KnowledgeBaseAdd",
            post(knowledge::add),
        )
        .route(
            "/aiserver.v1.AiService/KnowledgeBaseList",
            post(knowledge::list),
        )
        .route(
            "/aiserver.v1.AiService/KnowledgeBaseUpdate",
            post(knowledge::update),
        )
        .route(
            "/aiserver.v1.AiService/KnowledgeBaseRemove",
            post(knowledge::remove),
        )
        .route(
            analytics::BOOTSTRAP_STATSIG_PATH,
            post(analytics::bootstrap_statsig),
        )
        .route("/auth/full_stripe_profile", get(account::stripe_profile))
        .route("/auth/stripe_profile", get(account::stripe_profile))
        .merge(tab::router())
        .route_layer(DefaultBodyLimit::disable())
        .route_layer(RequestDecompressionLayer::new())
        .fallback(proxy::forward)
        .method_not_allowed_fallback(proxy::forward)
        .layer(Extension(proxy))
        .layer(Extension(knowledge_service))
        .layer(Extension(free_entitlements))
        .layer(Extension(bugbot))
        .with_state(registry)
        .merge(web_cache)
}

async fn health() -> StatusCode {
    StatusCode::NO_CONTENT
}

/// `NetworkService/IsConnected` probe. Cursor's always-local extension checks
/// connectivity roughly 10s after any slow request starts; a 404/error here is
/// treated as "network disconnected" and aborts in-flight work (e.g. commit
/// message generation) even while the model is still streaming. Always answer
/// connected with an empty `IsConnectedResponse` so local BYOK generation is
/// never cancelled by this probe.
async fn is_connected() -> Result<Response<Body>> {
    let payload = connect::encode_message(&ai::IsConnectedResponse {})?;
    let mut response = Response::new(Body::from(payload));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    Ok(response)
}

/// Ends a RunSSE/RunPoll request that never got a route within the wait
/// window. The Connect error end-stream is the same terminal frame a failed
/// local run emits, so the client stops waiting (and can surface the
/// interrupted state) instead of reconnecting forever.
fn route_unavailable_response(content_type: &'static str) -> Response<Body> {
    use crate::cursor::protocol::connect::{ConnectCode, ConnectStreamError};
    let error = ConnectStreamError {
        code: ConnectCode::NotFound,
        message: "run request is no longer available; the bridge engine may have restarted".into(),
        details: Vec::new(),
    };
    let frame =
        connect::encode_error_end_stream(&error).unwrap_or_else(|_| connect::encode_end_stream());
    let mut response = Response::new(Body::from(frame));
    *response.status_mut() = StatusCode::OK;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response
        .headers_mut()
        .insert("connect-protocol-version", HeaderValue::from_static("1"));
    response
}

async fn run_sse_handler(
    State(registry): State<TransportRegistry>,
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let (parts, body) = buffered(request).await?;
    let request: agent::BidiRequestId = connect::decode_unary(&body)?;
    let trace = registry.trace(&request.request_id);
    trace.resume();
    trace.request(
        "run_sse_request",
        body.clone(),
        serde_json::json!({"request_id": request.request_id}),
    );
    let Some(route) = registry.wait_route(&request.request_id).await else {
        tracing::warn!(
            request_id = %request.request_id,
            timeout_ms = registry.route_wait_timeout().as_millis() as u64,
            "no append registered a route before the wait timeout; ending RunSSE with not_found"
        );
        trace.response_started(StatusCode::OK.as_u16());
        trace.finish(Some("route wait timed out"));
        return Ok(route_unavailable_response("text/event-stream"));
    };
    match route {
        crate::cursor::transport::TransportRoute::Local => {
            run_sse::stream(&registry, &request.request_id).await
        }
        crate::cursor::transport::TransportRoute::Upstream(generation) => {
            let response = proxy::forward(
                Extension(proxy),
                Request::from_parts(parts, Body::from(body)),
            )
            .await?;
            Ok(run_sse::upstream(
                registry,
                request.request_id,
                generation,
                response,
                Some(trace),
            )
            .await)
        }
    }
}

async fn run_poll_handler(
    State(registry): State<TransportRegistry>,
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let (parts, body) = buffered(request).await?;
    let request: ai::BidiPollRequest = connect::decode_unary(&body)?;
    let request_id = request
        .request_id
        .as_ref()
        .map(|id| id.request_id.as_str())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| crate::Error::Protocol("RunPoll request_id is required".into()))?
        .to_owned();
    let trace = registry.trace(&request_id);
    trace.resume();
    trace.request(
        "run_poll_request",
        body.clone(),
        serde_json::json!({"request_id": request_id}),
    );
    let Some(route) = registry.wait_route(&request_id).await else {
        tracing::warn!(
            request_id = %request_id,
            timeout_ms = registry.route_wait_timeout().as_millis() as u64,
            "no append registered a route before the wait timeout; ending RunPoll with not_found"
        );
        trace.response_started(StatusCode::OK.as_u16());
        trace.finish(Some("route wait timed out"));
        return Ok(route_unavailable_response("application/connect+proto"));
    };
    match route {
        crate::cursor::transport::TransportRoute::Local => {
            run_poll::stream(&registry, &request_id).await
        }
        crate::cursor::transport::TransportRoute::Upstream(generation) => {
            let response = proxy::forward(
                Extension(proxy),
                Request::from_parts(parts, Body::from(body)),
            )
            .await?;
            Ok(run_poll::upstream(registry, request_id, generation, response, Some(trace)).await)
        }
    }
}

async fn bidi_handler(
    State(registry): State<TransportRegistry>,
    Extension(proxy): Extension<CursorProxy>,
    Extension(bugbot): Extension<BugbotRegistry>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let (parts, body) = buffered(request).await?;
    let request: ai::BidiAppendRequest = connect::decode_unary(&body)?;
    let decoded = match bidi::decode(&request) {
        Ok(decoded) => decoded,
        Err(error) => {
            // Agent Review (bugbot) opens its session with a BidiAppend whose
            // payload is a StreamBugBotAgenticClientMessage, not the
            // AgentClientMessage this server decodes for Run sessions. In
            // Magpie mode the matching local session takes it; otherwise the
            // append is forwarded untouched to the Cursor upstream, because a
            // local rejection leaves the paired SSE stream waiting forever
            // (issue #26).
            let request_id = request
                .request_id
                .as_ref()
                .map(|id| id.request_id.as_str())
                .unwrap_or("");
            if request_id.is_empty() {
                return Err(error);
            }
            if bugbot.local() {
                if let Ok(payload) = bidi::payload(&request) {
                    if let Ok(message) =
                        ai::StreamBugBotAgenticClientMessage::decode(payload.as_slice())
                    {
                        let kind = match message.message.as_ref() {
                            Some(
                                ai::stream_bug_bot_agentic_client_message::Message::Start(_),
                            ) => "start",
                            Some(
                                ai::stream_bug_bot_agentic_client_message::Message::ExecClientMessage(
                                    _,
                                ),
                            ) => "exec",
                            Some(
                                ai::stream_bug_bot_agentic_client_message::Message::ExecClientControlMessage(
                                    control,
                                ),
                            ) => match control.message.as_ref() {
                                Some(
                                    agent::exec_client_control_message::Message::Heartbeat(
                                        heartbeat,
                                    ),
                                ) => {
                                    tracing::info!(
                                        request_id,
                                        id = heartbeat.id,
                                        "bugbot exec heartbeat"
                                    );
                                    "exec_heartbeat"
                                }
                                Some(agent::exec_client_control_message::Message::Throw(error)) => {
                                    tracing::warn!(
                                        request_id,
                                        error = %error.error,
                                        code = error.error_code.as_deref().unwrap_or(""),
                                        "bugbot exec threw"
                                    );
                                    "exec_throw"
                                }
                                Some(
                                    agent::exec_client_control_message::Message::StreamClose(_),
                                ) => "exec_close",
                                None => "exec_control_empty",
                            },
                            None => "empty",
                        };
                        if bugbot.deliver(request_id, message) {
                            tracing::info!(
                                request_id,
                                kind,
                                "bidi append routed to local Agent Review session"
                            );
                            return Ok(accepted_response());
                        }
                    }
                }
            }
            if !bidi::carries_foreign_payload(&request) {
                // Empty or malformed appends stay local client errors; only a
                // payload that belongs to another protocol is forwarded.
                return Err(error);
            }
            tracing::info!(
                %error,
                request_id,
                "unrecognized bidi append; forwarding to Cursor upstream"
            );
            // Keep the rest of this session on the upstream route. Later
            // appends (exec results, KV updates) can decode as a model-less
            // AgentClientMessage and would otherwise be mistaken for a local
            // Run and swallowed here, leaving the upstream stream incomplete.
            registry.mark_upstream(request_id).await;
            return proxy::forward(
                Extension(proxy),
                Request::from_parts(parts, Body::from(body)),
            )
            .await;
        }
    };
    let first_model = decoded.model_id().map(str::to_owned);
    let conversation_id = decoded.conversation_id().map(str::to_owned);
    let trace = registry.trace(&decoded.request_id);
    let trace_metadata = if trace.is_disabled() && !tracing::enabled!(tracing::Level::INFO) {
        serde_json::Value::Null
    } else {
        decoded.trace_metadata()
    };
    tracing::info!(
        request_id = %decoded.request_id,
        conversation_id = conversation_id.as_deref().unwrap_or(""),
        action = trace_metadata
            .get("action_type")
            .and_then(|value| value.as_str())
            .unwrap_or("none"),
        request_run_id = trace_metadata
            .get("request_run_id")
            .and_then(|value| value.as_str())
            .unwrap_or(""),
        injection_id = trace_metadata
            .get("injection_id")
            .and_then(|value| value.as_str())
            .unwrap_or(""),
        expected_run_id = trace_metadata
            .get("expected_run_id")
            .and_then(|value| value.as_str())
            .unwrap_or(""),
        user_message_id = trace_metadata
            .get("user_message_id")
            .and_then(|value| value.as_str())
            .unwrap_or(""),
        interrupted_resolutions = trace_metadata
            .get("interrupted_resolutions")
            .and_then(|value| value.as_u64())
            .unwrap_or(0),
        resolution_tool_call_ids = trace_metadata
            .get("resolution_tool_call_ids")
            .and_then(|value| value.as_str())
            .unwrap_or(""),
        pending_tool_calls = trace_metadata
            .get("pending_tool_calls")
            .and_then(|value| value.as_u64())
            .unwrap_or(0),
        turns = trace_metadata
            .get("turn_count")
            .and_then(|value| value.as_u64())
            .unwrap_or(0),
        root_messages = trace_metadata
            .get("root_message_count")
            .and_then(|value| value.as_u64())
            .unwrap_or(0),
        "bidi append received"
    );
    let local = if let Some(model_id) = decoded.model_id() {
        // 插件模型 ID 只在本地有意义,永远不转发到 Cursor 官方上游。
        if is_local_model(&registry, model_id).await? {
            tracing::info!(
                request_id = decoded.request_id,
                model_id,
                "routing Cursor Run to BYOK provider"
            );
            true
        } else {
            tracing::info!(
                request_id = decoded.request_id,
                model_id,
                "routing Cursor Run to Cursor upstream"
            );
            false
        }
    } else if registry.local(&decoded.request_id).await.is_some() {
        true
    } else if registry.upstream(&decoded.request_id).await {
        false
    } else {
        // Agent-host transports can open a stream with server-bound traffic
        // (heartbeats, exec results) before any model-bearing RunRequest, and
        // retries reuse a fresh request id after a failed append. Upstream
        // streams always identify their model on the first append, so an
        // unknown model-less stream is treated as local instead of rejected.
        tracing::info!(
            request_id = decoded.request_id,
            "routing model-less append to BYOK provider"
        );
        true
    };
    if first_model.is_some() {
        trace.begin(
            conversation_id.as_deref(),
            if local {
                "local_byok"
            } else {
                "cursor_official"
            },
            first_model.as_deref(),
        );
    } else {
        trace.resume();
    }
    if !local {
        if first_model.is_some() {
            registry.mark_upstream(&decoded.request_id).await;
        }
        trace.request(
            "bidi_request",
            body.clone(),
            trace_outcome(trace_metadata, true, "upstream", None),
        );
        return proxy::forward(
            Extension(proxy),
            Request::from_parts(parts, Body::from(body)),
        )
        .await;
    }
    route_local_append(
        &registry,
        &parts.headers,
        decoded,
        &trace,
        &body,
        &trace_metadata,
    )
    .await?;
    let mut response = Response::new(axum::body::Body::empty());
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    Ok(response)
}

/// The empty protobuf acknowledgement BidiAppend returns on success.
fn accepted_response() -> Response<Body> {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    response
}

/// Whether a model id belongs to the bridge catalogue (or a local plugin
/// adapter), i.e. the request must be served locally instead of forwarded to
/// the Cursor upstream.
pub(crate) async fn is_local_model(registry: &TransportRegistry, model_id: &str) -> Result<bool> {
    if model_id.starts_with(crate::plugin::ADAPTER_ID_PREFIX) {
        return Ok(true);
    }
    Ok(registry.store().model(model_id).await?.is_some())
}

/// Whether a locally routed append was queued or resolved as an idempotent
/// duplicate of an already accepted background completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LocalAppendOutcome {
    Accepted,
    Duplicate,
}

/// Routes one already-decoded client message into the local transport,
/// including parent/background-completion validation and idempotent completion
/// retries. Shared by `BidiAppend` (HTTP/1.1 modes) and the proxied HTTP/2
/// `AgentService/Run` stream.
pub(crate) async fn route_local_append(
    registry: &TransportRegistry,
    headers: &HeaderMap,
    mut decoded: bidi::DecodedAppend,
    trace: &crate::cursor::services::observability::CursorTraceRecorder,
    trace_body: &Bytes,
    trace_metadata: &serde_json::Value,
) -> Result<LocalAppendOutcome> {
    let conversation_id = decoded.conversation_id().map(str::to_owned);
    // A transport that already carries its parent does not need the parent
    // headers repeated: Grok Build sends the follow-up appends of a completion
    // stream (heartbeats, exec results) without them, and rejecting those would
    // fail the whole wake-up run.
    let parent_known = registry
        .local(&decoded.request_id)
        .await
        .map(|handle| handle.parent().is_some())
        .unwrap_or(false);
    // Grok Build 3.33 sends a background completion with only the parent
    // request headers; the parent tool call id travels in the completion body.
    // Use it as the fallback so the completion reaches the parent transport
    // instead of being rejected.
    let completion_tool_call_id = background_completion_tool_call_id(&decoded);
    let parent = if parent_known {
        None
    } else {
        match parent_headers(headers, completion_tool_call_id) {
            Ok(parent) => {
                if completion_tool_call_id.is_some()
                    && !headers.contains_key("x-parent-agent-tool-call-id")
                {
                    tracing::info!(
                        request_id = %decoded.request_id,
                        conversation_id = conversation_id.as_deref().unwrap_or(""),
                        completion_tool_call_id = completion_tool_call_id.unwrap_or(""),
                        "parent tool call id supplied by background completion body"
                    );
                }
                parent
            }
            Err(error) => {
                if decoded.is_background_task_completion() {
                    // Grok Build dispatches a finished background task as its own
                    // Run without any parent headers; the completion body carries
                    // the tool call id. There is no parent transport to wake, so
                    // run it on this transport instead of silently acknowledging
                    // it: the client reads the follow-up from a fresh RunSSE and
                    // otherwise retries the same completion for minutes.
                    tracing::info!(
                        request_id = %decoded.request_id,
                        conversation_id = conversation_id.as_deref().unwrap_or(""),
                        has_parent_request_id = headers.contains_key("x-parent-request-id"),
                        has_parent_tool_call_id = headers.contains_key("x-parent-agent-tool-call-id"),
                        has_root_parent_request_id = headers.contains_key("x-root-parent-request-id"),
                        completion_tool_call_id = completion_tool_call_id.unwrap_or(""),
                        "client-dispatched background completion has no parent headers; running on its own transport"
                    );
                    None
                } else {
                    tracing::warn!(
                        request_id = %decoded.request_id,
                        conversation_id = conversation_id.as_deref().unwrap_or(""),
                        action = trace_metadata
                            .get("action_type")
                            .and_then(|value| value.as_str())
                            .unwrap_or("none"),
                        has_parent_request_id = headers.contains_key("x-parent-request-id"),
                        has_parent_tool_call_id = headers.contains_key("x-parent-agent-tool-call-id"),
                        has_root_parent_request_id = headers.contains_key("x-root-parent-request-id"),
                        direct_meta_parent_child_subagent = headers
                            .contains_key("x-direct-meta-parent-child-subagent"),
                        completion_tool_call_id = completion_tool_call_id.unwrap_or(""),
                        "rejecting bidi append with incomplete parent headers"
                    );
                    trace.request(
                        "bidi_request",
                        trace_body.clone(),
                        trace_outcome(
                            trace_metadata.clone(),
                            false,
                            "invalid_parent",
                            Some(error.to_string()),
                        ),
                    );
                    return Err(error);
                }
            }
        }
    };
    // Validate the whole batch before touching any deduplication state: a
    // batch rejected here must not consume the slot its corrected retry needs.
    if let Some(action) = decoded.background_completion_action() {
        if let Err(error) = crate::cursor::compile::validate_background_completion_structure(action)
        {
            trace.request(
                "bidi_request",
                trace_body.clone(),
                trace_outcome(
                    trace_metadata.clone(),
                    false,
                    "invalid_completion",
                    Some(error.to_string()),
                ),
            );
            return Err(error);
        }
    }
    // Evaluate every background completion item against its originating
    // generation before any transport/generation is created: notifications
    // from a cancelled or superseded generation are consumed and acknowledged
    // without starting a model turn (issue #45).
    let mut consumed_completion_ack = None;
    if let Some(action) = decoded.background_completion_action().cloned() {
        let request_conversation = conversation_id.clone().filter(|id| !id.is_empty());
        let dedup_conversation = request_conversation
            .clone()
            .unwrap_or_else(|| decoded.request_id.clone());
        let plan = registry
            .conversations()
            .evaluate_background_completion(
                &decoded.request_id,
                &dedup_conversation,
                request_conversation.as_deref(),
                &action,
            )
            .await;
        registry
            .conversations()
            .consume_background_completions(&dedup_conversation, &plan.stale_ids)
            .await;
        match plan.action.clone() {
            None => {
                tracing::info!(
                    request_id = %decoded.request_id,
                    conversation_id = %dedup_conversation,
                    stale = plan.stale_ids.len(),
                    duplicate = plan.duplicate_ids.len(),
                    progress_only = plan.progress_count,
                    unknown_origin = plan.unknown_ids.len(),
                    "background completion consumed without execution"
                );
                let only_duplicate = plan.stale_ids.is_empty()
                    && plan.progress_count == 0
                    && plan.unknown_ids.is_empty()
                    && !plan.duplicate_ids.is_empty();
                consumed_completion_ack = Some((dedup_conversation, only_duplicate));
            }
            Some(filtered) => {
                if filtered.completions.len() != action.completions.len() {
                    if let Some(
                        crate::cursor::protocol::proto::agent::v1::agent_client_message::Message::RunRequest(request),
                    ) = decoded.message.message.as_mut()
                    {
                        if let Some(
                            crate::cursor::protocol::proto::agent::v1::conversation_action::Action::BackgroundTaskCompletionAction(slot),
                        ) = request
                            .action
                            .as_mut()
                            .and_then(|action| action.action.as_mut())
                        {
                            *slot = filtered.clone();
                        }
                    }
                    tracing::info!(
                        request_id = %decoded.request_id,
                        conversation_id = %dedup_conversation,
                        stale = plan.stale_ids.len(),
                        duplicate = plan.duplicate_ids.len(),
                        kept = filtered.completions.len(),
                        "background completion batch filtered to executable items"
                    );
                }
            }
        }
    }
    if let Some((conversation_id, only_duplicate)) = consumed_completion_ack {
        if registry.local(&decoded.request_id).await.is_some() {
            // The resend shares the original transport; closing it here would
            // truncate the request that is still running.
            trace.request(
                "bidi_request",
                trace_body.clone(),
                trace_outcome(
                    trace_metadata.clone(),
                    true,
                    if only_duplicate {
                        "duplicate_completion"
                    } else {
                        "consumed_completion"
                    },
                    None,
                ),
            );
            return Ok(LocalAppendOutcome::Duplicate);
        }
        let handle = registry
            .get_or_create_for_append(&decoded.request_id, decoded.model_id().is_some())
            .await?;
        handle
            .command(if only_duplicate {
                TransportCommand::FinishDuplicate
            } else {
                TransportCommand::FinishConsumed
            })
            .await?;
        tracing::info!(
            request_id = %decoded.request_id,
            conversation_id,
            only_duplicate,
            "background completion consumed; finishing stream without execution"
        );
        trace.request(
            "bidi_request",
            trace_body.clone(),
            trace_outcome(
                trace_metadata.clone(),
                true,
                if only_duplicate {
                    "duplicate_completion"
                } else {
                    "consumed_completion"
                },
                None,
            ),
        );
        return Ok(LocalAppendOutcome::Duplicate);
    }
    // Grok Build resends the same completion while it has not received the run
    // stream yet. A batch that was already accepted is a duplicate: finish the
    // resend's own stream normally instead of swallowing it without a reply,
    // which left its RunSSE waiting forever.
    if let (Some(action), Some(conversation_id)) = (
        decoded.background_completion_action(),
        conversation_id.as_deref().filter(|id| !id.is_empty()),
    ) {
        let tool_call_ids = crate::cursor::compile::finished_tool_call_ids(action);
        let mut all_accepted = true;
        let mut any = false;
        for tool_call_id in tool_call_ids {
            any = true;
            if !registry
                .background_completion_accepted(conversation_id, tool_call_id)
                .await
            {
                all_accepted = false;
                break;
            }
        }
        if any && all_accepted {
            if registry.local(&decoded.request_id).await.is_some() {
                // The resend shares the original transport; closing it here
                // would truncate the request that is still running.
                trace.request(
                    "bidi_request",
                    trace_body.clone(),
                    trace_outcome(trace_metadata.clone(), true, "duplicate_completion", None),
                );
                return Ok(LocalAppendOutcome::Duplicate);
            }
            let handle = registry
                .get_or_create_for_append(&decoded.request_id, decoded.model_id().is_some())
                .await?;
            handle.command(TransportCommand::FinishDuplicate).await?;
            tracing::info!(
                request_id = %decoded.request_id,
                conversation_id,
                "duplicate background completion finished on its own stream"
            );
            trace.request(
                "bidi_request",
                trace_body.clone(),
                trace_outcome(trace_metadata.clone(), true, "duplicate_completion", None),
            );
            return Ok(LocalAppendOutcome::Duplicate);
        }
    }
    match bidi::append(registry, headers, decoded, parent).await {
        Ok(_) => {
            trace.request(
                "bidi_request",
                trace_body.clone(),
                trace_outcome(trace_metadata.clone(), true, "local", None),
            );
            Ok(LocalAppendOutcome::Accepted)
        }
        Err(error) => {
            trace.request(
                "bidi_request",
                trace_body.clone(),
                trace_outcome(
                    trace_metadata.clone(),
                    false,
                    "command_rejected",
                    Some(error.to_string()),
                ),
            );
            Err(error)
        }
    }
}

fn trace_outcome(
    mut metadata: serde_json::Value,
    accepted: bool,
    route_outcome: &str,
    error: Option<String>,
) -> serde_json::Value {
    if let Some(metadata) = metadata.as_object_mut() {
        metadata.insert("accepted".into(), accepted.into());
        metadata.insert("route_outcome".into(), route_outcome.into());
        if let Some(error) = error {
            metadata.insert("error".into(), error.into());
        }
    }
    metadata
}

async fn buffered(request: Request<Body>) -> Result<(axum::http::request::Parts, Bytes)> {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, usize::MAX)
        .await
        .map_err(|error| crate::Error::Protocol(format!("cannot read request body: {error}")))?;
    Ok((parts, body))
}

fn parent_headers(
    headers: &HeaderMap,
    fallback_tool_call_id: Option<&str>,
) -> Result<Option<TransportParent>> {
    let request_id = header_text(headers, "x-parent-request-id")?.filter(|id| !id.is_empty());
    // Grok Build only sends the parent request headers with a background
    // completion; the tool call id is part of the completion body.
    let tool_call_id = header_text(headers, "x-parent-agent-tool-call-id")?
        .filter(|id| !id.is_empty())
        .or(fallback_tool_call_id.filter(|id| !id.is_empty()));
    match (request_id, tool_call_id) {
        (None, None) => Ok(None),
        (Some(request_id), Some(tool_call_id)) => Ok(Some(TransportParent {
            request_id: request_id.into(),
            tool_call_id: tool_call_id.into(),
        })),
        _ => Err(crate::Error::Protocol(
            "Cursor subagent request must include both parent headers".into(),
        )),
    }
}

/// The first tool call id carried by a background task completion. Grok Build
/// sends the completion body with the parent request header; the tool call id
/// may arrive only here, never as `x-parent-agent-tool-call-id`.
fn background_completion_tool_call_id(decoded: &bidi::DecodedAppend) -> Option<&str> {
    let agent::agent_client_message::Message::RunRequest(request) =
        decoded.message.message.as_ref()?
    else {
        return None;
    };
    let agent::conversation_action::Action::BackgroundTaskCompletionAction(action) = request
        .action
        .as_ref()
        .and_then(|action| action.action.as_ref())?
    else {
        return None;
    };
    action
        .completions
        .first()
        .and_then(|completion| completion.tool_call_id.as_deref())
}

fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>> {
    headers
        .get(name)
        .map(|value| value.to_str())
        .transpose()
        .map_err(|error| crate::Error::Protocol(format!("invalid {name} header: {error}")))
}
