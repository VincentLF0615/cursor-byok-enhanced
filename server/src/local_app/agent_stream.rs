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
/// proxy. Returns a local streaming response for Magpie models or the rebuilt
/// request for hudsucker to forward to the Cursor upstream.
pub async fn handle(
    registry: TransportRegistry,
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
    // Every byte read from the body so far, plus a parse buffer with the same
    // bytes. The raw prefix is needed to rebuild an upstream request; the parse
    // buffer yields complete Connect envelopes without blocking on short reads.
    let mut prefix = BytesMut::new();
    let mut pending = BytesMut::new();
    let mut messages: Vec<Bytes> = Vec::new();
    let mut seen_model: Option<String> = None;
    let mut input_done = false;
    while seen_model.is_none() && !input_done {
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
        if seen_model.is_some() || input_done {
            break;
        }
        match body.frame().await {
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
        let mut parts = parts;
        parts.uri = original;
        let prefix = prefix.freeze();
        let rest = body.into_data_stream();
        let rebuilt = Body::from_stream(
            futures_util::stream::once(async move { Ok::<Bytes, hudsucker::Error>(prefix) })
                .chain(rest),
        );
        return RequestOrResponse::Request(Request::from_parts(parts, rebuilt));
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
            "routing model-less HTTP/2 Cursor Run to BYOK provider"
        );
    }
    let trace = registry.trace(&request_id);
    trace.resume();
    let mut seqno = 0i64;
    let mut keep_reading = true;
    for payload in messages {
        if !keep_reading {
            break;
        }
        keep_reading = feed_local(&registry, &headers, &request_id, seqno, payload, &trace).await;
        seqno += 1;
    }
    if keep_reading {
        let registry_task = registry.clone();
        let headers_task = headers.clone();
        let request_id_task = request_id.clone();
        let compression_task = compression.clone();
        tokio::spawn(async move {
            let mut body = body;
            let mut pending = pending;
            let mut seqno = seqno;
            loop {
                while let Some((flags, payload)) = connect::take_frame(&mut pending) {
                    if flags & END_STREAM_FLAG != 0 {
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
                        seqno,
                        payload,
                        &trace,
                    )
                    .await
                    {
                        return;
                    }
                    seqno += 1;
                }
                match body.frame().await {
                    Some(Ok(frame)) => {
                        if let Some(data) = frame.data_ref() {
                            pending.extend_from_slice(data);
                        }
                    }
                    Some(Err(error)) => {
                        tracing::warn!(%error, request_id = %request_id_task, "agent run request body failed");
                        return;
                    }
                    None => return,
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
    seqno: i64,
    payload: Bytes,
    trace: &CursorTraceRecorder,
) -> bool {
    let message = match agent::AgentClientMessage::decode(payload.as_ref()) {
        Ok(message) => message,
        Err(error) => {
            tracing::warn!(
                %error,
                %request_id,
                seqno,
                "agent run stream frame did not decode as AgentClientMessage"
            );
            return true;
        }
    };
    let decoded = DecodedAppend {
        request_id: request_id.to_string(),
        seqno,
        message,
    };
    if let Some(model_id) = decoded.model_id() {
        trace.begin(decoded.conversation_id(), "local_byok", Some(model_id));
    } else {
        trace.resume();
    }
    let metadata = decoded.trace_metadata();
    match route_local_append(registry, headers, decoded, trace, &payload, &metadata).await {
        Ok(_) => true,
        Err(error) => {
            tracing::warn!(%error, %request_id, seqno, "agent run stream append rejected");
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

    fn run_message(conversation: &str, run: &str, model_id: &str) -> agent::AgentClientMessage {
        agent::AgentClientMessage {
            message: Some(agent::agent_client_message::Message::RunRequest(
                agent::AgentRunRequest {
                    action: Some(agent::ConversationAction {
                        action: Some(agent::conversation_action::Action::UserMessageAction(
                            agent::UserMessageAction {
                                user_message: Some(agent::UserMessage {
                                    text: "hello h2".into(),
                                    message_id: "h2-user".into(),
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
        let registry = TransportRegistry::new(
            store,
            std::sync::Arc::new(TestProvider),
            PromptCompiler::new(assets),
        );
        (directory, registry, hash)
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

    #[tokio::test]
    async fn local_http2_run_stream_executes_and_returns_server_frames() {
        let (_directory, registry, hash) = registry_with_model().await;
        let frame = compressed_frame(&run_message("h2-conversation", "h2-run", &hash));
        let (request, uri) = run_request("h2-request", frame, true);
        let response = match handle(registry.clone(), request, uri).await {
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
    async fn official_model_run_stream_is_rebuilt_for_upstream() {
        let (_directory, registry, _hash) = registry_with_model().await;
        let frame = compressed_frame(&run_message(
            "official-conversation",
            "official-run",
            "c4ae851b83ea7bb7",
        ));
        let raw = frame.clone();
        let (request, uri) = run_request("official-request", frame, true);
        let rebuilt = match handle(registry, request, uri.clone()).await {
            RequestOrResponse::Request(request) => request,
            RequestOrResponse::Response(_) => panic!("official model must be forwarded upstream"),
        };
        assert_eq!(rebuilt.uri(), &uri);
        assert_eq!(rebuilt.version(), hudsucker::hyper::Version::HTTP_2);
        let body = rebuilt
            .into_body()
            .collect()
            .await
            .expect("collect rebuilt request body")
            .to_bytes();
        assert_eq!(body.as_ref(), raw.as_ref());
    }
}
