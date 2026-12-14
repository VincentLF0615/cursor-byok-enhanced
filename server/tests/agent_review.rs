//! Regression coverage for Agent Review (bugbot) appends (issue #26).
//!
//! Agent Review opens its session with a BidiAppend whose payload is a
//! StreamBugBotAgenticClientMessage. It cannot be decoded as the
//! AgentClientMessage this server uses for Run sessions, and it belongs to the
//! Cursor upstream. The handler must forward it instead of failing with a 400:
//! a local rejection leaves the paired SSE stream waiting forever.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::sync::{Arc, Mutex};

use axum::{
    body::Body,
    http::{header, Request, StatusCode},
    routing::post,
    Router,
};
use cursor_server::{
    api::cursor,
    cursor::prompting::{PromptAssets, PromptCompiler},
    cursor::protocol::proto::aiserver::v1 as ai,
    cursor::transport::TransportRegistry,
    network::NetworkClients,
};
use prost::Message;
use tower::ServiceExt;

/// Starts a local stand-in for the Cursor upstream and returns its base URL
/// together with the paths it has served.
async fn fake_upstream() -> (String, Arc<Mutex<Vec<String>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorder = seen.clone();
    let app = Router::new().route(
        "/aiserver.v1.BidiService/BidiAppend",
        post(move |request: Request<Body>| {
            let recorder = recorder.clone();
            async move {
                recorder
                    .lock()
                    .unwrap()
                    .push(request.uri().path().to_owned());
                StatusCode::ACCEPTED
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}"), seen)
}

async fn local_router() -> (TransportRegistry, NetworkClients) {
    let (_directory, store) = fixtures::temp_store().await;
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let clients = NetworkClients::new(store.clone());
    let registry = TransportRegistry::new(
        store,
        Arc::new(fake_provider::FakeProvider::default()),
        PromptCompiler::new(assets),
    );
    (registry, clients)
}

fn append_request(request_id: &str, payload: Vec<u8>) -> Vec<u8> {
    ai::BidiAppendRequest {
        request_id: Some(ai::BidiRequestId {
            request_id: request_id.into(),
        }),
        data_binary: payload,
        ..Default::default()
    }
    .encode_to_vec()
}

async fn post_append(app: Router, wire: Vec<u8>) -> axum::response::Response {
    app.oneshot(
        Request::post("/aiserver.v1.BidiService/BidiAppend")
            .header(header::CONTENT_TYPE, "application/proto")
            .body(Body::from(wire))
            .unwrap(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn bugbot_append_is_forwarded_upstream_instead_of_rejected() {
    let (registry, clients) = local_router().await;
    let (upstream, seen) = fake_upstream().await;

    // Field 1 carrying a non-UTF-8 string is what the captured
    // StreamBugBotAgenticClientMessage looks like to AgentClientMessage::decode:
    // "invalid string value: data is not UTF-8 encoded" (issue #26).
    let wire = append_request("bugbot-request", vec![0x0a, 0x03, 0xff, 0xfe, 0xfd]);

    let response = post_append(
        cursor::router_with_upstream(registry, clients, Some(upstream)).unwrap(),
        wire,
    )
    .await;

    assert_eq!(
        response.status(),
        StatusCode::ACCEPTED,
        "the append must be answered by the upstream, not a local 400"
    );
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        ["/aiserver.v1.BidiService/BidiAppend"],
        "the unrecognized append must reach the upstream exactly once"
    );
}

#[tokio::test]
async fn decodable_agent_append_is_not_forwarded() {
    let (registry, clients) = local_router().await;
    let (upstream, seen) = fake_upstream().await;

    // Captured KV acknowledgement: a real AgentClientMessage handled locally.
    let payload = hex::decode("1a0408011a00").unwrap();
    let wire = append_request("local-request", payload);

    let response = post_append(
        cursor::router_with_upstream(registry, clients, Some(upstream)).unwrap(),
        wire,
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        seen.lock().unwrap().is_empty(),
        "locally decodable appends must not leak to the upstream"
    );
}

#[test]
fn bugbot_payload_is_not_a_decodable_agent_message() {
    // The forwarding branch keys off this decode failure; keep it pinned.
    let wire = append_request("bugbot-request", vec![0x0a, 0x03, 0xff, 0xfe, 0xfd]);
    let request = ai::BidiAppendRequest::decode(wire.as_slice()).unwrap();
    assert!(
        cursor_server::api::cursor::bidi::decode(&request).is_err(),
        "a bugbot client message must not decode as AgentClientMessage"
    );
}
