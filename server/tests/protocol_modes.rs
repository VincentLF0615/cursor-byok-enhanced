//! End-to-end coverage for HTTP/1.0 compatibility-mode polling.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::{sync::Arc, time::Duration};

use axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    routing::post,
    Router,
};
use bytes::{Bytes, BytesMut};
use cursor_server::{
    api::cursor,
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        protocol::{
            connect,
            proto::{agent::v1 as agent, aiserver::v1 as ai},
        },
        transport::TransportRegistry,
    },
    network::NetworkClients,
    provider::{FinishReason, ModelEvent},
};
use http_body_util::BodyExt;
use prost::Message;
use serde_json::json;
use tower::ServiceExt;

fn run_message(model_id: &str) -> agent::AgentClientMessage {
    agent::AgentClientMessage {
        message: Some(agent::agent_client_message::Message::RunRequest(
            agent::AgentRunRequest {
                action: Some(agent::ConversationAction {
                    action: Some(agent::conversation_action::Action::UserMessageAction(
                        agent::UserMessageAction {
                            user_message: Some(agent::UserMessage {
                                text: "poll hello".into(),
                                message_id: "poll-user".into(),
                                mode: agent::AgentMode::Agent as i32,
                                ..Default::default()
                            }),
                            request_context: Some(agent::RequestContext::default()),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }),
                conversation_id: Some("poll-conversation".into()),
                run_id: Some("poll-run".into()),
                requested_model: Some(agent::RequestedModel {
                    model_id: model_id.into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    }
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

fn append_body(request_id: &str, seqno: i64, message: &agent::AgentClientMessage) -> Vec<u8> {
    connect::encode_message(&ai::BidiAppendRequest {
        request_id: Some(ai::BidiRequestId {
            request_id: request_id.into(),
        }),
        append_seqno: seqno,
        data_binary: message.encode_to_vec(),
        ..Default::default()
    })
    .unwrap()
    .to_vec()
}

fn poll_body(request_id: &str, start: bool) -> Vec<u8> {
    connect::encode_message(&ai::BidiPollRequest {
        request_id: Some(ai::BidiRequestId {
            request_id: request_id.into(),
        }),
        start_request: Some(start),
    })
    .unwrap()
    .to_vec()
}

async fn post_wire(app: Router, path: &str, wire: Vec<u8>) -> axum::response::Response {
    app.oneshot(
        Request::post(path)
            .header(header::CONTENT_TYPE, "application/proto")
            .body(Body::from(wire))
            .unwrap(),
    )
    .await
    .unwrap()
}

fn test_assets() -> PromptCompiler {
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    PromptCompiler::new(assets)
}

async fn registry_with_model() -> (tempfile::TempDir, TransportRegistry, NetworkClients, String) {
    let (directory, store) = fixtures::temp_store().await;
    let input = serde_json::from_value(json!({
        "sort_order": 0,
        "display_name": "Poll Model",
        "group_name": "Test",
        "type": "openai",
        "base_url": "http://127.0.0.1:1/v1",
        "api_key": "test-key",
        "tooltip_data": "Test / poll-model",
        "model_id": "poll-model",
        "custom_headers_enabled": false,
        "custom_headers": {}
    }))
    .unwrap();
    store.replace_bridge_models(&[input]).await.unwrap();
    let model_hash = store
        .model_by_id("poll-model")
        .await
        .unwrap()
        .unwrap()
        .model_hash;
    let provider = fake_provider::FakeProvider::default();
    provider.push(vec![
        ModelEvent::Start {
            model_call_id: "poll-model-call".into(),
        },
        ModelEvent::TextStart,
        ModelEvent::TextDelta("poll-ok".into()),
        ModelEvent::TextEnd,
        ModelEvent::Done(FinishReason::Stop),
    ]);
    let clients = NetworkClients::new(store.clone());
    let registry = TransportRegistry::new(store, Arc::new(provider), test_assets());
    (directory, registry, clients, model_hash)
}

#[tokio::test]
async fn run_poll_delivers_server_messages_with_contiguous_sequence_numbers() {
    let (_directory, registry, clients, model_hash) = registry_with_model().await;
    let app = cursor::router(registry.clone(), clients).unwrap();

    let poll_app = app.clone();
    let poll = tokio::spawn(async move {
        post_wire(
            poll_app,
            "/agent.v1.AgentService/RunPoll",
            poll_body("poll-request", true),
        )
        .await
    });
    // The first poll waits until the append identifies this run as local.
    let append = post_wire(
        app.clone(),
        "/aiserver.v1.BidiService/BidiAppend",
        append_body("poll-request", 0, &run_message(&model_hash)),
    )
    .await;
    assert_eq!(append.status(), StatusCode::OK);

    let response = tokio::time::timeout(Duration::from_secs(5), poll)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/connect+proto")
    );

    let mut body = response.into_body();
    let mut pending = BytesMut::new();
    let mut expected_seqno = 0i64;
    let mut text = String::new();
    let mut append_seqno = 1i64;
    let mut saw_eof = false;
    while !saw_eof {
        let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
            .await
            .expect("poll response arrives in time")
            .expect("poll stream stays open until run completion")
            .expect("valid poll response frame");
        let Some(data) = frame.data_ref() else {
            continue;
        };
        pending.extend_from_slice(data);
        while let Some((flags, payload)) = connect::take_frame(&mut pending) {
            if flags & connect::END_STREAM_FLAG != 0 {
                continue;
            }
            let poll_response = ai::BidiPollResponse::decode(payload).unwrap();
            if poll_response.eof == Some(true) {
                saw_eof = true;
                continue;
            }
            assert_eq!(poll_response.seqno, expected_seqno);
            expected_seqno += 1;
            let message = agent::AgentServerMessage::decode(
                hex::decode(&poll_response.data).unwrap().as_slice(),
            )
            .unwrap();
            match message.message {
                Some(agent::agent_server_message::Message::KvServerMessage(kv)) => {
                    let acknowledged = post_wire(
                        app.clone(),
                        "/aiserver.v1.BidiService/BidiAppend",
                        append_body("poll-request", append_seqno, &blob_ack(kv.id)),
                    )
                    .await;
                    assert_eq!(acknowledged.status(), StatusCode::OK);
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
    assert!(
        text.contains("poll-ok"),
        "expected streamed text, got {text:?}"
    );
    assert_eq!(expected_seqno, expected_seqno.max(1));
}

#[tokio::test]
async fn run_poll_forwards_upstream_runs_and_passes_the_response_through() {
    let (_directory, registry, clients, _model_hash) = registry_with_model().await;
    let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let recorder = seen.clone();
    let response_frame = connect::encode_message(&ai::BidiPollResponse {
        seqno: 0,
        data: String::new(),
        eof: Some(true),
    })
    .unwrap();
    let upstream_frame = response_frame.clone();
    let upstream = Router::new()
        .route(
            "/aiserver.v1.BidiService/BidiAppend",
            post(|| async { StatusCode::OK }),
        )
        .route(
            "/agent.v1.AgentService/RunPoll",
            post(move |request: Request<Body>| {
                let recorder = recorder.clone();
                async move {
                    recorder
                        .lock()
                        .unwrap()
                        .push(request.uri().path().to_owned());
                    let stream = futures_util::stream::iter(vec![Ok::<Bytes, std::io::Error>(
                        upstream_frame,
                    )]);
                    let mut response = axum::http::Response::new(Body::from_stream(stream));
                    response.headers_mut().insert(
                        header::CONTENT_TYPE,
                        header::HeaderValue::from_static("application/connect+proto"),
                    );
                    response
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });

    let app =
        cursor::router_with_upstream(registry, clients, Some(format!("http://{address}"))).unwrap();
    let append = post_wire(
        app.clone(),
        "/aiserver.v1.BidiService/BidiAppend",
        append_body("official-poll", 0, &run_message("official-model-hash")),
    )
    .await;
    assert_eq!(append.status(), StatusCode::OK);

    let response = post_wire(
        app,
        "/agent.v1.AgentService/RunPoll",
        poll_body("official-poll", true),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    assert_eq!(body.as_ref(), response_frame.as_ref());
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        ["/agent.v1.AgentService/RunPoll"]
    );
}

fn end_stream_error(body: &[u8]) -> serde_json::Value {
    let frames = connect::decode_frames(body).unwrap();
    let (flags, payload) = frames
        .last()
        .expect("response carries one end-stream frame");
    assert_ne!(flags & connect::END_STREAM_FLAG, 0);
    serde_json::from_slice(payload).unwrap()
}

#[tokio::test]
async fn run_sse_for_an_unknown_request_ends_with_not_found_after_route_timeout() {
    let (_directory, registry, clients, _model_hash) = registry_with_model().await;
    registry.set_route_wait_timeout(Duration::from_millis(50));
    let app = cursor::router(registry.clone(), clients).unwrap();
    let started = std::time::Instant::now();
    let response = post_wire(
        app,
        "/agent.v1.AgentService/RunSSE",
        connect::encode_message(&agent::BidiRequestId {
            request_id: "unknown-sse-request".into(),
        })
        .unwrap()
        .to_vec(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream")
    );
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    let error = end_stream_error(&body);
    assert_eq!(error["error"]["code"], "not_found");
    assert!(error["error"]["message"]
        .as_str()
        .unwrap()
        .contains("no longer available"));
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn run_poll_for_an_unknown_request_ends_with_not_found_after_route_timeout() {
    let (_directory, registry, clients, _model_hash) = registry_with_model().await;
    registry.set_route_wait_timeout(Duration::from_millis(50));
    let app = cursor::router(registry.clone(), clients).unwrap();
    let started = std::time::Instant::now();
    let response = post_wire(
        app,
        "/agent.v1.AgentService/RunPoll",
        poll_body("unknown-poll-request", true),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/connect+proto")
    );
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    let error = end_stream_error(&body);
    assert_eq!(error["error"]["code"], "not_found");
    assert!(error["error"]["message"]
        .as_str()
        .unwrap()
        .contains("no longer available"));
    assert!(started.elapsed() < Duration::from_secs(2));
}
