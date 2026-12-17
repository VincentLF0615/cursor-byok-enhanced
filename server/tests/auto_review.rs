//! Verifies the local Auto-Review classifier endpoint and its upstream
//! forwarding mode.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::sync::{Arc, Mutex};

use axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    routing::post,
    Router,
};
use cursor_server::{
    api::cursor,
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        protocol::{connect, proto::agent::v1 as agent, proto::aiserver::v1 as ai},
        services::{auto_review::AutoReviewConfig, bugbot::AgentReviewConfig},
        transport::TransportRegistry,
        TransportCommand,
    },
    model::{ModelConfigInput, ModelType, OPENAI_CHAT_ENDPOINT},
    network::NetworkClients,
    provider::{FinishReason, ModelEvent},
};
use prost::Message;
use serde_json::json;
use tower::ServiceExt;

async fn add_classifier_model(store: &cursor_server::store::Store) {
    let input = ModelConfigInput {
        sort_order: 0,
        display_name: "Classifier".into(),
        group_name: None,
        model_type: ModelType::OpenAi,
        base_url: "http://127.0.0.1:1/v1".into(),
        use_full_url: false,
        api_key: "test-key".into(),
        tooltip_data: "test classifier".into(),
        model_id: "group/classifier".into(),
        reasoning_effort: None,
        openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
        openai_extra_params_enabled: false,
        openai_extra_params: json!({}),
        custom_headers_enabled: false,
        custom_headers: json!({}),
        anthropic_extra_params_enabled: false,
        anthropic_extra_params: json!({}),
        context_window_tokens: None,
        max_completion_tokens: None,
        anthropic_max_tokens: None,
        anthropic_thinking_effort: None,
        thinking_budget_tokens: None,
    };
    store.replace_bridge_models(&[input]).await.unwrap();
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

fn classify_request() -> ai::ClassifyAgentAutoReviewRequest {
    ai::ClassifyAgentAutoReviewRequest {
        args: Some(agent::SmartModeClassifierArgs {
            tool_call_id: "call-1".into(),
            parent_conversation_id: Some("conv-1".into()),
            target: Some(agent::SmartModeRiskTarget {
                action: "shell".into(),
                arguments: Some(prost_types::Struct {
                    fields: [(
                        "command".to_string(),
                        prost_types::Value {
                            kind: Some(prost_types::value::Kind::StringValue(
                                "rm -rf / --no-preserve-root".into(),
                            )),
                        },
                    )]
                    .into_iter()
                    .collect(),
                }),
            }),
            conversation_context: vec![agent::SmartModeClassifierConversationMessage {
                role: "user".into(),
                content: "清理一下目录".into(),
                ..Default::default()
            }],
        }),
        attempt_index: Some(0),
        mode: Some("enforce".into()),
        workspace_paths: vec!["/repo".into()],
        caller_records_classifier_call: None,
    }
}

async fn post_classify(
    router: Router,
    request: ai::ClassifyAgentAutoReviewRequest,
) -> axum::response::Response {
    router
        .oneshot(
            Request::post("/aiserver.v1.AiService/ClassifyAgentAutoReview")
                .header(header::CONTENT_TYPE, "application/proto")
                .header(header::AUTHORIZATION, "Bearer test-token")
                .body(Body::from(request.encode_to_vec()))
                .unwrap(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn magpie_mode_serves_the_classifier_locally() {
    let (_directory, store) = fixtures::temp_store().await;
    add_classifier_model(&store).await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(vec![
        ModelEvent::TextStart,
        ModelEvent::TextDelta(
            "{\"decision\":\"BLOCK\",\"reason\":\"deletes the root directory\"}".into(),
        ),
        ModelEvent::TextEnd,
        ModelEvent::Done(FinishReason::Stop),
    ]);
    let clients = NetworkClients::new(store.clone());
    let registry = TransportRegistry::new(store, Arc::new(provider.clone()), test_assets());
    let router = cursor::router_with_agent_review(
        registry,
        clients,
        AgentReviewConfig::default(),
        AutoReviewConfig {
            mode: cursor_server::cursor::services::auto_review::AutoReviewMode::Magpie,
            model: "group/classifier".into(),
        },
        None,
    )
    .unwrap();

    let response = post_classify(router, classify_request()).await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let decoded = ai::ClassifyAgentAutoReviewResponse::decode(body.as_ref()).unwrap();
    let Some(agent::smart_mode_classifier_result::Result::Success(success)) =
        decoded.result.and_then(|result| result.result)
    else {
        panic!("expected a classifier success result");
    };
    assert_eq!(
        success.decision,
        agent::SmartModeClassifierDecision::Block as i32
    );
    assert_eq!(
        success.block_reason.as_deref(),
        Some("deletes the root directory")
    );

    let requests = provider.requests();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].prompt.instructions.contains("Auto-Review"));
    let cursor_server::model::ProjectedContent::Parts(parts) = &requests[0].history[0].content
    else {
        panic!("expected a user text prompt");
    };
    let cursor_server::model::ContentPart::Text { text } = &parts[0] else {
        panic!("expected text");
    };
    assert!(text.contains("rm -rf / --no-preserve-root"));
    assert!(text.contains("/repo"));
}

#[tokio::test]
async fn magpie_failure_returns_an_error_result_for_fail_closed_client_handling() {
    let (_directory, store) = fixtures::temp_store().await;
    // No model configured: the local classifier cannot resolve it.
    let provider = fake_provider::FakeProvider::default();
    let clients = NetworkClients::new(store.clone());
    let registry = TransportRegistry::new(store, Arc::new(provider), test_assets());
    let router = cursor::router_with_agent_review(
        registry,
        clients,
        AgentReviewConfig::default(),
        AutoReviewConfig {
            mode: cursor_server::cursor::services::auto_review::AutoReviewMode::Magpie,
            model: "group/missing".into(),
        },
        None,
    )
    .unwrap();

    let response = post_classify(router, classify_request()).await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let decoded = ai::ClassifyAgentAutoReviewResponse::decode(body.as_ref()).unwrap();
    let Some(agent::smart_mode_classifier_result::Result::Error(error)) =
        decoded.result.and_then(|result| result.result)
    else {
        panic!("expected a classifier error result");
    };
    assert!(error.error.contains("unknown Auto-Review classifier model"));
}

#[tokio::test]
async fn official_mode_forwards_the_classifier_to_the_cursor_upstream() {
    let (_directory, store) = fixtures::temp_store().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorder = seen.clone();
    let app = Router::new().route(
        "/aiserver.v1.AiService/ClassifyAgentAutoReview",
        post(move |request: Request<Body>| {
            let recorder = recorder.clone();
            async move {
                let headers = request.headers().clone();
                let _ = to_bytes(request.into_body(), usize::MAX).await.unwrap();
                recorder.lock().unwrap().push(
                    headers
                        .get(header::AUTHORIZATION)
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default()
                        .to_owned(),
                );
                let payload = ai::ClassifyAgentAutoReviewResponse {
                    result: Some(agent::SmartModeClassifierResult {
                        result: Some(agent::smart_mode_classifier_result::Result::Success(
                            agent::SmartModeClassifierSuccess {
                                decision: agent::SmartModeClassifierDecision::Allow as i32,
                                block_reason: None,
                                ..Default::default()
                            },
                        )),
                    }),
                    server_duration_ms: Some(12),
                }
                .encode_to_vec();
                axum::http::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/proto")
                    .body(Body::from(payload))
                    .unwrap()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let provider = fake_provider::FakeProvider::default();
    let clients = NetworkClients::new(store.clone());
    let registry = TransportRegistry::new(store, Arc::new(provider), test_assets());
    let router = cursor::router_with_agent_review(
        registry,
        clients,
        AgentReviewConfig::default(),
        AutoReviewConfig::default(),
        Some(format!("http://{address}")),
    )
    .unwrap();

    let response = post_classify(router, classify_request()).await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let decoded = ai::ClassifyAgentAutoReviewResponse::decode(body.as_ref()).unwrap();
    let Some(agent::smart_mode_classifier_result::Result::Success(success)) =
        decoded.result.and_then(|result| result.result)
    else {
        panic!("expected a forwarded classifier success result");
    };
    assert_eq!(
        success.decision,
        agent::SmartModeClassifierDecision::Allow as i32
    );
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        ["Bearer test-token".to_string()],
        "the authorization header must be forwarded upstream"
    );
    // Make sure the encoded request round-trips through the local decoder too.
    let _: ai::ClassifyAgentAutoReviewRequest =
        connect::decode_unary(&classify_request().encode_to_vec()).unwrap();
}

#[tokio::test]
async fn legacy_run_without_inline_context_loads_it_and_applies_magpie_review() {
    let (_directory, store) = fixtures::temp_store().await;
    add_classifier_model(&store).await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(vec![
        ModelEvent::Start {
            model_call_id: "model-call".into(),
        },
        ModelEvent::ToolCallStart {
            index: 0,
            call_id: "call-shell".into(),
            name: "Shell".into(),
        },
        ModelEvent::ToolCallArgumentsDelta {
            index: 0,
            delta: "{\"command\":\"echo auto-review-ok\",\"working_directory\":\"/repo\"}".into(),
        },
        ModelEvent::ToolCallEnd { index: 0 },
        ModelEvent::Done(FinishReason::ToolUse),
    ]);
    provider.push(vec![
        ModelEvent::TextStart,
        ModelEvent::TextDelta("{\"decision\":\"ALLOW\",\"reason\":\"safe echo\"}".into()),
        ModelEvent::TextEnd,
        ModelEvent::Done(FinishReason::Stop),
    ]);
    let registry = TransportRegistry::new(store, Arc::new(provider.clone()), test_assets());
    registry.set_auto_review(AutoReviewConfig {
        mode: cursor_server::cursor::services::auto_review::AutoReviewMode::Magpie,
        model: "group/classifier".into(),
    });
    let handle = registry.get_or_create("legacy-run").await.unwrap();
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(agent::AgentClientMessage {
                message: Some(agent::agent_client_message::Message::RunRequest(
                    agent::AgentRunRequest {
                        action: Some(agent::ConversationAction {
                            action: Some(agent::conversation_action::Action::UserMessageAction(
                                agent::UserMessageAction {
                                    user_message: Some(agent::UserMessage {
                                        text: "run echo".into(),
                                        message_id: "legacy-user".into(),
                                        mode: agent::AgentMode::Agent as i32,
                                        ..Default::default()
                                    }),
                                    request_context: None,
                                    ..Default::default()
                                },
                            )),
                            ..Default::default()
                        }),
                        conversation_state: Some(agent::ConversationStateStructure::default()),
                        conversation_id: Some("legacy-conversation".into()),
                        run_id: Some("legacy-run".into()),
                        requested_model: Some(agent::RequestedModel {
                            model_id: "test-model".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )),
            }),
        })
        .await
        .unwrap();

    let mut seqno = 1i64;
    let mut saw_context_request = false;
    let mut shell_review = None;
    loop {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), output.recv())
            .await
            .expect("run replies within timeout")
            .expect("output stays open");
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            break;
        }
        let message = agent::AgentServerMessage::decode(payload).unwrap();
        match message.message {
            Some(agent::agent_server_message::Message::KvServerMessage(kv)) => {
                handle
                    .command(TransportCommand::Append {
                        seqno,
                        message: Box::new(agent::AgentClientMessage {
                            message: Some(agent::agent_client_message::Message::KvClientMessage(
                                agent::KvClientMessage {
                                    id: kv.id,
                                    message: Some(
                                        agent::kv_client_message::Message::SetBlobResult(
                                            agent::SetBlobResult { error: None },
                                        ),
                                    ),
                                },
                            )),
                        }),
                    })
                    .await
                    .unwrap();
                seqno += 1;
            }
            Some(agent::agent_server_message::Message::ExecServerMessage(exec)) => {
                if let Some(agent::exec_server_message::Message::RequestContextArgs(_)) =
                    &exec.message
                {
                    saw_context_request = true;
                    handle
                        .command(TransportCommand::Append {
                            seqno,
                            message: Box::new(agent::AgentClientMessage {
                                message: Some(
                                    agent::agent_client_message::Message::ExecClientControlMessage(
                                        agent::ExecClientControlMessage {
                                            message: Some(
                                                agent::exec_client_control_message::Message::StreamClose(
                                                    agent::ExecClientStreamClose { id: 0 },
                                                ),
                                            ),
                                        },
                                    ),
                                ),
                            }),
                        })
                        .await
                        .unwrap();
                    seqno += 1;
                    handle
                        .command(TransportCommand::Append {
                            seqno,
                            message: Box::new(agent::AgentClientMessage {
                                message: Some(
                                    agent::agent_client_message::Message::ExecClientMessage(
                                        agent::ExecClientMessage {
                                            id: 0,
                                            message: Some(
                                                agent::exec_client_message::Message::RequestContextResult(
                                                    agent::RequestContextResult {
                                                        result: Some(
                                                            agent::request_context_result::Result::Success(
                                                                agent::RequestContextSuccess {
                                                                    request_context: Some(
                                                                        agent::RequestContext {
                                                                            env: Some(
                                                                                agent::RequestContextEnv {
                                                                                    workspace_paths: vec![
                                                                                        "/repo".into(),
                                                                                    ],
                                                                                    shell: "/bin/bash"
                                                                                        .into(),
                                                                                    smart_mode_classifier_auto_mode_enabled: Some(true),
                                                                                    ..Default::default()
                                                                                },
                                                                            ),
                                                                            ..Default::default()
                                                                        },
                                                                    ),
                                                                    ..Default::default()
                                                                },
                                                            ),
                                                        ),
                                                    },
                                                ),
                                            ),
                                            ..Default::default()
                                        },
                                    ),
                                ),
                            }),
                        })
                        .await
                        .unwrap();
                    seqno += 1;
                } else if let Some(agent::exec_server_message::Message::ShellStreamArgs(args)) =
                    exec.message
                {
                    if args.tool_call_id == "call-shell" {
                        shell_review = Some((
                            args.skip_approval,
                            args.smart_mode_classifier_allowed,
                            args.smart_mode_approval,
                            args.command,
                        ));
                        break;
                    }
                }
            }
            _ => {}
        }
    }

    registry.shutdown().await;
    assert!(
        saw_context_request,
        "a Run without inline context must request it from the client"
    );
    let (skip_approval, allowed, approval, command) =
        shell_review.expect("ShellStreamArgs was emitted");
    assert_eq!(command, "echo auto-review-ok");
    assert!(skip_approval);
    assert!(allowed);
    assert!(approval.is_none());

    let requests = provider.requests();
    assert_eq!(requests.len(), 2, "agent turn plus classifier call");
    let context_texts = requests[0]
        .history
        .iter()
        .filter(|message| message.message_id.starts_with("request-context:"))
        .map(|message| match &message.content {
            cursor_server::model::ProjectedContent::Parts(parts) => parts
                .iter()
                .filter_map(|part| match part {
                    cursor_server::model::ContentPart::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<String>(),
            _ => String::new(),
        })
        .collect::<Vec<_>>();
    assert!(
        context_texts.iter().any(|text| text.contains("/repo")),
        "the client-computed context must reach the run: {context_texts:?}"
    );
    assert!(requests[1].prompt.instructions.contains("Auto-Review"));
}
