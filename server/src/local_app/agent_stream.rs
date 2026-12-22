//! Serves the HTTP/2 bidi `AgentService/Run` stream from the local proxy.
//!
//! HTTP/1.1 modes split one agent turn into `BidiAppend` (upstream) and
//! `RunSSE`/`RunPoll` (downstream). HTTP/2 collapses both into one Connect bidi
//! stream: request frames are AgentClientMessages and response frames are the
//! same Connect envelopes the transport output hub already emits. The first
//! RunRequest tells whether the run belongs to a Magpie model (handled here)
//! or to the Cursor upstream (rebuilt and handed back to hudsucker).
use std::{
    sync::Mutex as StdMutex,
    task::{Context, Poll},
};

use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use http_body_util::BodyExt;
use hudsucker::{
    hyper::{Request, Response, Uri},
    Body, RequestOrResponse,
};
use prost::Message;

use crate::{
    api::cursor::{
        bidi::{self, DecodedAppend},
        handlers::{is_local_model, route_local_append},
        proxy::{self, CursorProxy},
    },
    cursor::{
        protocol::{
            connect::{self, END_STREAM_FLAG},
            proto::agent::v1 as agent,
        },
        services::observability::CursorTraceRecorder,
        transport::{TransportHandle, TransportRegistry},
    },
};

pub const RUN_PATH: &str = "/agent.v1.AgentService/Run";

/// Handles one `/agent.v1.AgentService/Run` request received through the MITM
/// proxy. Returns a local streaming response for Magpie models, or forwards
/// official model runs through the engine's own HTTP client (native TLS and
/// system proxy) instead of hudsucker's webpki-only direct connector.
pub async fn handle(
    registry: TransportRegistry,
    proxy: CursorProxy,
    request: Request<Body>,
    original: Uri,
) -> RequestOrResponse {
    let (parts, mut body) = request.into_parts();
    let headers = parts.headers.clone();
    let request_id = header_text(&headers, "x-request-id")
        .or_else(|| header_text(&headers, "x-original-request-id"))
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    // Connect streaming clients gzip individual messages above their threshold
    // and announce the codec in Connect-Content-Encoding.
    let compression = header_text(&headers, "connect-content-encoding")
        .or_else(|| header_text(&headers, "content-encoding"));
    tracing::info!(
        request_id,
        conversation_hint = header_text(&headers, "x-conversation-id")
            .as_deref()
            .unwrap_or(""),
        has_parent_request_id = headers.contains_key("x-parent-request-id"),
        has_parent_tool_call_id = headers.contains_key("x-parent-agent-tool-call-id"),
        has_root_parent_request_id = headers.contains_key("x-root-parent-request-id"),
        "agent run stream opened"
    );
    // Every byte read from the body so far, plus a parse buffer with the same
    // bytes. The raw prefix is needed to rebuild an upstream request; the parse
    // buffer yields complete Connect envelopes without blocking on short reads.
    let mut prefix = BytesMut::new();
    let mut pending = BytesMut::new();
    let mut messages: Vec<Bytes> = Vec::new();
    let mut seen_model: Option<String> = None;
    let mut input_done = false;
    let mut model_less = false;
    let peek_timeout = registry.model_peek_timeout();
    let mut peek_deadline: Option<tokio::time::Instant> = None;
    while seen_model.is_none() && !input_done && !model_less {
        while let Some((flags, payload)) = connect::take_frame(&mut pending) {
            if flags & END_STREAM_FLAG != 0 {
                input_done = true;
                continue;
            }
            let payload = match connect::unpack_payload(flags, payload, compression.as_deref()) {
                Ok(payload) => payload,
                Err(error) => {
                    tracing::warn!(%error, request_id, "agent run stream frame could not be unpacked");
                    continue;
                }
            };
            if seen_model.is_none() {
                if let Ok(message) = agent::AgentClientMessage::decode(payload.as_ref()) {
                    if let Some(model) = bidi::model_id_of(&message) {
                        seen_model = Some(model.to_string());
                    }
                }
            }
            messages.push(payload);
        }
        if seen_model.is_some() || input_done || model_less {
            break;
        }
        if peek_deadline.is_none() && !messages.is_empty() {
            peek_deadline = Some(tokio::time::Instant::now() + peek_timeout);
        }
        let frame = if let Some(deadline) = peek_deadline {
            match tokio::time::timeout_at(deadline, body.frame()).await {
                Ok(frame) => frame,
                Err(_) => {
                    // A bidi stream whose first frames carry no model (for
                    // example a ConversationAction follow-up) used to wait
                    // here forever: no transport, no response headers, no log.
                    model_less = true;
                    break;
                }
            }
        } else {
            body.frame().await
        };
        match frame {
            Some(Ok(frame)) => {
                if let Some(data) = frame.data_ref() {
                    prefix.extend_from_slice(data);
                    pending.extend_from_slice(data);
                }
            }
            Some(Err(error)) => {
                tracing::warn!(%error, request_id, "agent run request body failed while peeking the model");
                input_done = true;
            }
            None => input_done = true,
        }
    }
    let local = match seen_model.as_deref() {
        Some(model_id) => matches!(is_local_model(&registry, model_id).await, Ok(true)),
        // Mirror BidiAppend: a model-less stream is treated as local unless it
        // was already marked upstream (HTTP/2 streams never are).
        None => true,
    };
    if !local {
        if let Some(model_id) = seen_model.as_deref() {
            tracing::info!(
                request_id,
                model_id,
                "forwarding HTTP/2 Cursor Run to Cursor upstream"
            );
        }
        return forward_upstream(
            proxy,
            parts,
            original,
            prefix.freeze(),
            body,
            &request_id,
            seen_model.as_deref(),
        )
        .await;
    }
    if let Some(model_id) = seen_model.as_deref() {
        tracing::info!(
            request_id,
            model_id,
            "routing HTTP/2 Cursor Run to BYOK provider"
        );
    } else {
        tracing::info!(
            request_id,
            model_less,
            frames = messages.len(),
            peek_timeout_ms = peek_timeout.as_millis() as u64,
            "routing model-less HTTP/2 Cursor Run to BYOK provider"
        );
    }
    let trace = registry.trace(&request_id);
    trace.resume();
    let initial_frames = messages.len();
    let mut keep_reading = true;
    for payload in messages {
        if !keep_reading {
            break;
        }
        keep_reading = feed_local(&registry, &headers, &request_id, payload, &trace).await;
    }
    if !keep_reading {
        tracing::info!(
            request_id,
            reason = "feed_stopped",
            frames = initial_frames,
            "agent run stream closed"
        );
    }
    if keep_reading {
        let registry_task = registry.clone();
        let headers_task = headers.clone();
        let request_id_task = request_id.clone();
        let compression_task = compression.clone();
        tokio::spawn(async move {
            let mut body = body;
            let mut pending = pending;
            let mut frames = initial_frames;
            loop {
                while let Some((flags, payload)) = connect::take_frame(&mut pending) {
                    if flags & END_STREAM_FLAG != 0 {
                        tracing::info!(
                            request_id = %request_id_task,
                            reason = "end_stream",
                            frames,
                            "agent run stream closed"
                        );
                        return;
                    }
                    let payload = match connect::unpack_payload(
                        flags,
                        payload,
                        compression_task.as_deref(),
                    ) {
                        Ok(payload) => payload,
                        Err(error) => {
                            tracing::warn!(
                                %error,
                                request_id = %request_id_task,
                                "agent run stream frame could not be unpacked"
                            );
                            continue;
                        }
                    };
                    let trace = registry_task.trace(&request_id_task);
                    if !feed_local(
                        &registry_task,
                        &headers_task,
                        &request_id_task,
                        payload,
                        &trace,
                    )
                    .await
                    {
                        tracing::info!(
                            request_id = %request_id_task,
                            reason = "feed_stopped",
                            frames,
                            "agent run stream closed"
                        );
                        return;
                    }
                    frames += 1;
                }
                match body.frame().await {
                    Some(Ok(frame)) => {
                        if let Some(data) = frame.data_ref() {
                            pending.extend_from_slice(data);
                        }
                    }
                    Some(Err(error)) => {
                        tracing::warn!(%error, request_id = %request_id_task, "agent run request body failed");
                        tracing::info!(
                            request_id = %request_id_task,
                            reason = "body_error",
                            frames,
                            "agent run stream closed"
                        );
                        return;
                    }
                    None => {
                        tracing::info!(
                            request_id = %request_id_task,
                            reason = "body_end",
                            frames,
                            "agent run stream closed"
                        );
                        return;
                    }
                }
            }
        });
    }
    let Some(handle) = registry.local(&request_id).await else {
        // No client message reached the local transport (empty or undecodable
        // stream). Answer with an empty Connect stream instead of leaving the
        // client waiting.
        let stream = futures_util::stream::once(async {
            Ok::<Bytes, hudsucker::Error>(connect::encode_end_stream())
        });
        return RequestOrResponse::Response(connect_response(Body::from_stream(stream)));
    };
    let receiver = handle.subscribe();
    let stream = response_stream(receiver, handle);
    RequestOrResponse::Response(connect_response(Body::from_stream(stream)))
}

/// Forwards an official-model HTTP/2 bidi Run through the engine's reqwest
/// client. That client uses native TLS (the Windows/macOS system trust store)
/// and the system proxy, matching HTTP/1.1 forwarding; hudsucker's built-in
/// connector trusts only webpki roots and ignores system proxies, which broke
/// official models on Windows with a system proxy or enterprise TLS root
/// (issue #52). The request and response bodies stay streaming, so the bidi
/// Connect session is preserved end to end.
async fn forward_upstream(
    proxy: CursorProxy,
    parts: axum::http::request::Parts,
    original: Uri,
    prefix: Bytes,
    body: Body,
    request_id: &str,
    model_id: Option<&str>,
) -> RequestOrResponse {
    let started = std::time::Instant::now();
    let url = match proxy.resolve_upstream_url(&original) {
        Ok(url) => url,
        Err(error) => {
            tracing::error!(%error, request_id, "HTTP/2 Cursor Run upstream URL rejected");
            return error_response(StatusCode::BAD_GATEWAY);
        }
    };
    let upstream_host = url.host_str().unwrap_or_default().to_owned();
    let mut headers = parts.headers;
    headers.remove(header::HOST);
    headers.remove(proxy::UPSTREAM_URL_HEADER);
    proxy::remove_hop_by_hop_headers(&mut headers);
    let body_stream =
        futures_util::stream::once(async move { Ok::<Bytes, std::io::Error>(prefix) }).chain(
            body.into_data_stream()
                .map(|item| item.map_err(std::io::Error::other)),
        );
    let client = match proxy.client().await {
        Ok(client) => client,
        Err(error) => {
            tracing::error!(%error, request_id, "HTTP/2 Cursor Run upstream client unavailable");
            return error_response(StatusCode::BAD_GATEWAY);
        }
    };
    let upstream = match client
        .request(parts.method, url)
        .headers(headers)
        .body(reqwest::Body::wrap_stream(body_stream))
        .send()
        .await
    {
        Ok(response) => response,
        Err(error) => {
            tracing::error!(
                %error,
                request_id,
                model_id = model_id.unwrap_or(""),
                upstream_host = %upstream_host,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "Cursor upstream HTTP/2 Run failed"
            );
            return error_response(StatusCode::BAD_GATEWAY);
        }
    };
    let status = upstream.status();
    let mut response_headers = upstream.headers().clone();
    proxy::remove_hop_by_hop_headers(&mut response_headers);
    let response_stream = upstream
        .bytes_stream()
        .map(|item| item.map_err(|error| hudsucker::Error::Io(std::io::Error::other(error))));
    let mut response = Response::new(Body::from_stream(response_stream));
    *response.status_mut() = status;
    *response.headers_mut() = response_headers;
    tracing::info!(
        request_id,
        model_id = model_id.unwrap_or(""),
        upstream_host = %upstream_host,
        %status,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "forwarded HTTP/2 Cursor Run to Cursor upstream"
    );
    RequestOrResponse::Response(response)
}

fn error_response(status: StatusCode) -> RequestOrResponse {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    RequestOrResponse::Response(response)
}

fn header_text(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn connect_response(body: Body) -> Response<Body> {
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/connect+proto"),
    );
    response
        .headers_mut()
        .insert("connect-protocol-version", HeaderValue::from_static("1"));
    response
}

async fn feed_local(
    registry: &TransportRegistry,
    headers: &HeaderMap,
    request_id: &str,
    payload: Bytes,
    trace: &CursorTraceRecorder,
) -> bool {
    let message = match agent::AgentClientMessage::decode(payload.as_ref()) {
        Ok(message) => message,
        Err(error) => {
            tracing::warn!(
                %error,
                %request_id,
                "agent run stream frame did not decode as AgentClientMessage"
            );
            return true;
        }
    };
    let decoded = DecodedAppend {
        request_id: request_id.to_string(),
        seqno: bidi::AUTO_SEQNO,
        message,
    };
    if let Some(model_id) = decoded.model_id() {
        trace.begin(decoded.conversation_id(), "local_byok", Some(model_id));
    } else {
        trace.resume();
    }
    let metadata = if trace.is_disabled() && !tracing::enabled!(tracing::Level::INFO) {
        serde_json::Value::Null
    } else {
        decoded.trace_metadata()
    };
    let message_type = metadata
        .get("message_type")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("unknown");
    if matches!(message_type, "run_request" | "conversation_action") {
        tracing::info!(
            %request_id,
            message_type,
            action = metadata
                .get("action_type")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("none"),
            conversation_id = metadata
                .get("conversation_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(""),
            injection_id = metadata
                .get("injection_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(""),
            expected_run_id = metadata
                .get("expected_run_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(""),
            user_message_id = metadata
                .get("user_message_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(""),
            interrupted_resolutions = metadata
                .get("interrupted_resolutions")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0),
            resolution_tool_call_ids = metadata
                .get("resolution_tool_call_ids")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(""),
            request_run_id = metadata
                .get("request_run_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(""),
            pending_tool_calls = metadata
                .get("pending_tool_calls")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0),
            turns = metadata
                .get("turn_count")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0),
            root_messages = metadata
                .get("root_message_count")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0),
            "agent run stream message received"
        );
    } else if message_type != "exec_client_message" {
        tracing::info!(
            %request_id,
            message_type,
            "agent run stream frame received"
        );
    }
    match route_local_append(registry, headers, decoded, trace, &payload, &metadata).await {
        Ok(_) => true,
        Err(error) => {
            tracing::warn!(%error, %request_id, "agent run stream append rejected");
            false
        }
    }
}

struct StreamGuard {
    handle: TransportHandle,
    completed: bool,
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let handle = self.handle.clone();
        tokio::spawn(async move {
            handle.disconnect().await;
        });
    }
}

fn response_stream(
    receiver: tokio::sync::mpsc::UnboundedReceiver<Bytes>,
    handle: TransportHandle,
) -> impl futures_util::Stream<Item = Result<Bytes, hudsucker::Error>> + Send + Sync {
    let state = StdMutex::new((
        receiver,
        StreamGuard {
            handle,
            completed: false,
        },
    ));
    futures_util::stream::poll_fn(move |cx: &mut Context<'_>| {
        let mut state = state.lock().expect("agent run stream poisoned");
        match state.0.poll_recv(cx) {
            Poll::Ready(Some(chunk)) => {
                let terminal = chunk
                    .first()
                    .is_some_and(|flags| flags & END_STREAM_FLAG != 0);
                if terminal {
                    state.1.completed = true;
                }
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(None) => {
                state.1.completed = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    })
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use crate::cursor::{
        prompting::{PromptAssets, PromptCompiler},
        TransportCommand, TransportRegistry,
    };
    use crate::model::ModelInvocation;
    use crate::provider::{FinishReason, ModelEvent, Provider, ProviderStream};
    use crate::store::Store;
    use bytes::BufMut;
    use flate2::{write::GzEncoder, Compression};
    use futures_util::stream;
    use http_body_util::BodyExt;
    use prost::Message;
    use serde_json::json;
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex as StdMutex},
    };
    use tokio_util::sync::CancellationToken;

    use super::*;

    #[derive(Clone, Default)]
    struct TestProvider;

    impl Provider for TestProvider {
        fn stream(
            &self,
            _invocation: ModelInvocation,
            _cancellation: CancellationToken,
        ) -> ProviderStream {
            Box::pin(stream::iter(vec![
                Ok(ModelEvent::Start {
                    model_call_id: "h2-model-call".into(),
                }),
                Ok(ModelEvent::TextStart),
                Ok(ModelEvent::TextDelta("h2-ok".into())),
                Ok(ModelEvent::TextEnd),
                Ok(ModelEvent::Done(FinishReason::Stop)),
            ]))
        }
    }

    #[derive(Clone)]
    struct ScriptedProvider {
        responses: Arc<StdMutex<VecDeque<Vec<ModelEvent>>>>,
        requests: Arc<StdMutex<usize>>,
    }

    impl ScriptedProvider {
        fn new(responses: Vec<Vec<ModelEvent>>) -> Self {
            Self {
                responses: Arc::new(StdMutex::new(responses.into())),
                requests: Arc::new(StdMutex::new(0)),
            }
        }

        fn request_count(&self) -> usize {
            *self.requests.lock().expect("request count")
        }
    }

    impl Provider for ScriptedProvider {
        fn stream(
            &self,
            _invocation: ModelInvocation,
            _cancellation: CancellationToken,
        ) -> ProviderStream {
            *self.requests.lock().expect("request count") += 1;
            let events = self
                .responses
                .lock()
                .expect("scripted responses")
                .pop_front()
                .expect("scripted response");
            Box::pin(stream::iter(events.into_iter().map(Ok)))
        }
    }

    fn stop_events(text: &str) -> Vec<ModelEvent> {
        vec![
            ModelEvent::Start {
                model_call_id: format!("call-{text}"),
            },
            ModelEvent::TextStart,
            ModelEvent::TextDelta(text.into()),
            ModelEvent::TextEnd,
            ModelEvent::Done(FinishReason::Stop),
        ]
    }

    fn run_message(conversation: &str, run: &str, model_id: &str) -> agent::AgentClientMessage {
        run_message_with(conversation, run, model_id, "h2-user", "hello h2")
    }

    fn run_message_with(
        conversation: &str,
        run: &str,
        model_id: &str,
        user_message_id: &str,
        text: &str,
    ) -> agent::AgentClientMessage {
        agent::AgentClientMessage {
            message: Some(agent::agent_client_message::Message::RunRequest(
                agent::AgentRunRequest {
                    action: Some(agent::ConversationAction {
                        action: Some(agent::conversation_action::Action::UserMessageAction(
                            agent::UserMessageAction {
                                user_message: Some(agent::UserMessage {
                                    text: text.into(),
                                    message_id: user_message_id.into(),
                                    mode: agent::AgentMode::Agent as i32,
                                    ..Default::default()
                                }),
                                request_context: Some(agent::RequestContext::default()),
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    }),
                    conversation_id: Some(conversation.into()),
                    run_id: Some(run.into()),
                    requested_model: Some(agent::RequestedModel {
                        model_id: model_id.into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )),
        }
    }

    fn compressed_frame(message: &impl Message) -> Bytes {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&message.encode_to_vec()).unwrap();
        let compressed = encoder.finish().unwrap();
        let mut frame = BytesMut::with_capacity(5 + compressed.len());
        frame.put_u8(connect::COMPRESSED_FLAG);
        frame.put_u32(compressed.len() as u32);
        frame.extend_from_slice(&compressed);
        frame.freeze()
    }

    fn blob_ack(id: u32) -> agent::AgentClientMessage {
        agent::AgentClientMessage {
            message: Some(agent::agent_client_message::Message::KvClientMessage(
                agent::KvClientMessage {
                    id,
                    message: Some(agent::kv_client_message::Message::SetBlobResult(
                        agent::SetBlobResult { error: None },
                    )),
                },
            )),
        }
    }

    async fn registry_with_model() -> (tempfile::TempDir, TransportRegistry, String) {
        registry_with_provider(Arc::new(TestProvider)).await
    }

    async fn registry_with_provider(
        provider: Arc<dyn Provider>,
    ) -> (tempfile::TempDir, TransportRegistry, String) {
        let directory = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", directory.path().join("test.db").display());
        let store = Store::connect(&url).await.unwrap();
        let input = serde_json::from_value(json!({
            "sort_order": 0,
            "display_name": "Test Model",
            "group_name": "Test",
            "type": "openai",
            "base_url": "http://127.0.0.1:1/v1",
            "api_key": "test-key",
            "tooltip_data": "Test / model",
            "model_id": "h2-model",
            "custom_headers_enabled": false,
            "custom_headers": {}
        }))
        .unwrap();
        store.replace_bridge_models(&[input]).await.unwrap();
        let hash = store
            .model_by_id("h2-model")
            .await
            .unwrap()
            .unwrap()
            .model_hash;
        let assets = PromptAssets::load(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("prompt/cursor")
                .as_path(),
        )
        .unwrap();
        let registry = TransportRegistry::new(store, provider, PromptCompiler::new(assets));
        (directory, registry, hash)
    }

    fn proxy_for(registry: &TransportRegistry) -> CursorProxy {
        CursorProxy::cursor(crate::network::NetworkClients::new(
            registry.store().clone(),
        ))
    }

    fn run_request(request_id: &str, frame: Bytes, gzip: bool) -> (Request<Body>, Uri) {
        let uri = Uri::from_static("https://api2.cursor.sh/agent.v1.AgentService/Run");
        let mut builder = Request::builder()
            .method("POST")
            .version(hudsucker::hyper::Version::HTTP_2)
            .uri(uri.clone())
            .header("content-type", "application/connect+proto")
            .header("x-request-id", request_id);
        if gzip {
            builder = builder.header("connect-content-encoding", "gzip");
        }
        let body = Body::from_stream(stream::iter(vec![Ok::<Bytes, hudsucker::Error>(frame)]));
        (builder.body(body).unwrap(), uri)
    }

    /// Mimics an open HTTP/2 bidi stream: the request body stays pending after
    /// the initial frames so the server cannot wait for END_STREAM.
    fn open_run_request(request_id: &str, frames: Vec<Bytes>, gzip: bool) -> (Request<Body>, Uri) {
        let uri = Uri::from_static("https://api2.cursor.sh/agent.v1.AgentService/Run");
        let mut builder = Request::builder()
            .method("POST")
            .version(hudsucker::hyper::Version::HTTP_2)
            .uri(uri.clone())
            .header("content-type", "application/connect+proto")
            .header("x-request-id", request_id);
        if gzip {
            builder = builder.header("connect-content-encoding", "gzip");
        }
        let stream = stream::iter(frames.into_iter().map(Ok::<Bytes, hudsucker::Error>))
            .chain(stream::pending::<Result<Bytes, hudsucker::Error>>());
        (builder.body(Body::from_stream(stream)).unwrap(), uri)
    }

    #[tokio::test]
    async fn local_http2_run_stream_executes_and_returns_server_frames() {
        let (_directory, registry, hash) = registry_with_model().await;
        let frame = compressed_frame(&run_message("h2-conversation", "h2-run", &hash));
        let (request, uri) = run_request("h2-request", frame, true);
        let proxy = proxy_for(&registry);
        let response = match handle(registry.clone(), proxy, request, uri).await {
            RequestOrResponse::Response(response) => response,
            RequestOrResponse::Request(_) => panic!("bridge model must be served locally"),
        };
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("application/connect+proto")
        );

        let mut body = response.into_body();
        let mut text = String::new();
        let mut append_seqno = 1i64;
        loop {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
                .await
                .expect("h2 response frame in time")
                .expect("response stream stays open until end stream")
                .expect("valid response frame");
            let Some(data) = frame.data_ref() else {
                continue;
            };
            let frames = connect::decode_frames(data).unwrap();
            for (flags, payload) in frames {
                if flags & END_STREAM_FLAG != 0 {
                    let terminal: serde_json::Value = serde_json::from_slice(&payload).unwrap();
                    assert!(terminal.get("error").is_none(), "{terminal}");
                    assert!(
                        text.contains("h2-ok"),
                        "expected streamed text, got {text:?}"
                    );
                    return;
                }
                let server = agent::AgentServerMessage::decode(payload).unwrap();
                match server.message {
                    Some(agent::agent_server_message::Message::KvServerMessage(kv)) => {
                        let handle = registry.local("h2-request").await.unwrap();
                        handle
                            .command(TransportCommand::Append {
                                seqno: append_seqno,
                                message: Box::new(blob_ack(kv.id)),
                            })
                            .await
                            .unwrap();
                        append_seqno += 1;
                    }
                    Some(agent::agent_server_message::Message::InteractionUpdate(update)) => {
                        if let Some(agent::interaction_update::Message::TextDelta(delta)) =
                            update.message
                        {
                            text.push_str(&delta.text);
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    #[tokio::test]
    async fn official_model_run_stream_is_forwarded_through_reqwest_client() {
        let (_directory, registry, _hash) = registry_with_model().await;
        let frame = compressed_frame(&run_message(
            "official-conversation",
            "official-run",
            "c4ae851b83ea7bb7",
        ));
        let raw = frame.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (captured_tx, captured_rx) = tokio::sync::oneshot::channel();
        let captured = Arc::new(StdMutex::new(Some(captured_tx)));
        let captured_handler = captured.clone();
        let app = axum::Router::new().route(
            RUN_PATH,
            axum::routing::post(
                move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
                    let captured = captured_handler.clone();
                    async move {
                        if let Some(tx) = captured.lock().expect("capture lock").take() {
                            let _ = tx.send((
                                headers
                                    .get("x-request-id")
                                    .and_then(|value| value.to_str().ok())
                                    .unwrap_or_default()
                                    .to_owned(),
                                body.to_vec(),
                            ));
                        }
                        axum::http::Response::builder()
                            .header(header::CONTENT_TYPE, "application/connect+proto")
                            .body(axum::body::Body::from("upstream-reply"))
                            .unwrap()
                    }
                },
            ),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let proxy = CursorProxy::with_upstream(
            crate::network::NetworkClients::new(registry.store().clone()),
            format!("http://{address}"),
        );
        let (request, uri) = run_request("official-request", frame, true);
        let response = match handle(registry, proxy, request, uri).await {
            RequestOrResponse::Response(response) => response,
            RequestOrResponse::Request(_) => panic!("official model must be forwarded upstream"),
        };
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("application/connect+proto")
        );
        let body = response
            .into_body()
            .collect()
            .await
            .expect("collect forwarded response body")
            .to_bytes();
        assert_eq!(body.as_ref(), b"upstream-reply");
        let (request_id, received) = captured_rx.await.expect("upstream request captured");
        assert_eq!(request_id, "official-request");
        assert_eq!(received, raw.as_ref());
        server.abort();
    }

    #[tokio::test]
    async fn model_less_http2_stream_is_routed_local_within_the_peek_window() {
        let (_directory, registry, _hash) = registry_with_model().await;
        registry.set_model_peek_timeout(std::time::Duration::from_millis(30));
        let action = agent::AgentClientMessage {
            message: Some(agent::agent_client_message::Message::ConversationAction(
                agent::ConversationAction {
                    action: Some(agent::conversation_action::Action::InjectContextAction(
                        agent::InjectContextAction {
                            injection_id: "model-less-injection".into(),
                            expected_run_id: "unknown-run".into(),
                            payload: Some(agent::inject_context_action::Payload::UserContext(
                                agent::UserContextInjection {
                                    user_message: Some(agent::UserMessage {
                                        text: "queued".into(),
                                        message_id: "model-less-user".into(),
                                        ..Default::default()
                                    }),
                                    request_context: Some(agent::RequestContext::default()),
                                },
                            )),
                        },
                    )),
                    ..Default::default()
                },
            )),
        };
        let frame = compressed_frame(&action);
        let (request, uri) = open_run_request("model-less-stream", vec![frame], true);
        let proxy = proxy_for(&registry);
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            handle(registry.clone(), proxy, request, uri),
        )
        .await
        .expect("model-less HTTP/2 stream must not block waiting for a model");
        assert!(matches!(response, RequestOrResponse::Response(_)));
        assert!(registry.local("model-less-stream").await.is_some());
        // Keep the response alive until after the assertion so dropping it does
        // not disconnect the transport first.
        let _response = response;
    }

    #[tokio::test]
    async fn second_http2_stream_with_same_request_id_runs_again() {
        let provider =
            ScriptedProvider::new(vec![stop_events("first-turn"), stop_events("second-turn")]);
        let (_directory, registry, hash) = registry_with_provider(Arc::new(provider.clone())).await;
        let first = compressed_frame(&run_message_with(
            "h2-shared-conversation",
            "h2-run-1",
            &hash,
            "h2-user-1",
            "first turn",
        ));
        let (request, uri) = open_run_request("h2-shared-request", vec![first], true);
        let first_response =
            handle(registry.clone(), proxy_for(&registry), request, uri.clone()).await;
        let first_body = match first_response {
            RequestOrResponse::Response(response) => response.into_body(),
            RequestOrResponse::Request(_) => panic!("bridge model must be served locally"),
        };
        assert!(
            registry.local("h2-shared-request").await.is_some(),
            "local transport was not created for the first HTTP/2 stream"
        );
        let ack_registry = registry.clone();
        let _acker = tokio::spawn(async move {
            let mut body = first_body;
            loop {
                let Ok(Some(Ok(frame))) =
                    tokio::time::timeout(std::time::Duration::from_secs(5), body.frame()).await
                else {
                    return;
                };
                let Some(data) = frame.data_ref() else {
                    continue;
                };
                let Ok(frames) = connect::decode_frames(data) else {
                    continue;
                };
                for (flags, payload) in frames {
                    if flags & END_STREAM_FLAG != 0 {
                        return;
                    }
                    let Ok(server) = agent::AgentServerMessage::decode(payload) else {
                        continue;
                    };
                    if let Some(agent::agent_server_message::Message::KvServerMessage(kv)) =
                        server.message
                    {
                        let ack = blob_ack(kv.id);
                        let trace = ack_registry.trace("h2-shared-request");
                        feed_local(
                            &ack_registry,
                            &HeaderMap::new(),
                            "h2-shared-request",
                            Bytes::from(ack.encode_to_vec()),
                            &trace,
                        )
                        .await;
                    }
                }
            }
        });
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while provider.request_count() == 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "first run did not reach the provider"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        let second = compressed_frame(&run_message_with(
            "h2-shared-conversation",
            "h2-run-2",
            &hash,
            "h2-user-2",
            "second turn",
        ));
        let (request, uri) = open_run_request("h2-shared-request", vec![second], true);
        let second_response = handle(registry.clone(), proxy_for(&registry), request, uri).await;
        assert!(matches!(second_response, RequestOrResponse::Response(_)));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while provider.request_count() < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "second Run reusing the request id was dropped"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        drop(second_response);
    }
}
