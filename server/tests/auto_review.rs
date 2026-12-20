//! Verifies the local Auto-Review classifier endpoint and its upstream
//! forwarding mode.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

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
        services::{
            auto_review::{
                self, AutoReviewBackupConfig, AutoReviewConfig, AutoReviewMode, AutoReviewState,
                ClassifyFailure, ClassifySource, ReviewDecision,
            },
            bugbot::AgentReviewConfig,
        },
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
            ..AutoReviewConfig::default()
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
            ..AutoReviewConfig::default()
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
        ..AutoReviewConfig::default()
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

fn official_payload(decision: agent::SmartModeClassifierDecision, reason: Option<&str>) -> Vec<u8> {
    ai::ClassifyAgentAutoReviewResponse {
        result: Some(agent::SmartModeClassifierResult {
            result: Some(agent::smart_mode_classifier_result::Result::Success(
                agent::SmartModeClassifierSuccess {
                    decision: decision as i32,
                    block_reason: reason.map(str::to_owned),
                    ..Default::default()
                },
            )),
        }),
        server_duration_ms: Some(5),
    }
    .encode_to_vec()
}

/// Spawns a local fake Cursor upstream for `ClassifyAgentAutoReview` and
/// records the `attempt_index` of every request it receives.
async fn spawn_official_upstream(
    reply: impl Fn(usize) -> (Duration, StatusCode, Vec<u8>) + Clone + Send + Sync + 'static,
) -> (String, Arc<Mutex<Vec<u32>>>) {
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let recorder = attempts.clone();
    let hits = Arc::new(AtomicUsize::new(0));
    let app = Router::new().route(
        "/aiserver.v1.AiService/ClassifyAgentAutoReview",
        post(move |request: Request<Body>| {
            let recorder = recorder.clone();
            let hits = hits.clone();
            let reply = reply.clone();
            async move {
                let body = to_bytes(request.into_body(), usize::MAX).await.unwrap();
                let decoded = ai::ClassifyAgentAutoReviewRequest::decode(body.as_ref()).unwrap();
                let hit = hits.fetch_add(1, Ordering::SeqCst);
                recorder
                    .lock()
                    .unwrap()
                    .push(decoded.attempt_index.unwrap_or(0));
                let (delay, status, payload) = reply(hit);
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                axum::http::Response::builder()
                    .status(status)
                    .header(header::CONTENT_TYPE, "application/proto")
                    .body(Body::from(payload))
                    .unwrap()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{address}"), attempts)
}

fn official_args() -> (
    agent::SmartModeClassifierArgs,
    Vec<String>,
    Vec<(String, String)>,
) {
    (
        classify_request().args.expect("classifier args"),
        vec!["/repo".to_string()],
        vec![("authorization".to_string(), "Bearer test-token".to_string())],
    )
}

fn classifier_allow_events() -> Vec<ModelEvent> {
    vec![
        ModelEvent::TextStart,
        ModelEvent::TextDelta("{\"decision\":\"ALLOW\",\"reason\":\"safe echo\"}".into()),
        ModelEvent::TextEnd,
        ModelEvent::Done(FinishReason::Stop),
    ]
}

#[tokio::test]
async fn official_timeout_uses_the_configured_deadline_and_reports_source_and_elapsed() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = Arc::new(fake_provider::FakeProvider::default());
    let payload = official_payload(agent::SmartModeClassifierDecision::Allow, None);
    let (base, attempts) = spawn_official_upstream(move |_| {
        (Duration::from_millis(1200), StatusCode::OK, payload.clone())
    })
    .await;
    let state = AutoReviewState::new(store.clone());
    state.set_official_base(&base);
    state.set_config(AutoReviewConfig {
        mode: AutoReviewMode::Official,
        official_timeout_seconds: 1,
        retry_once: false,
        ..AutoReviewConfig::default()
    });
    let (args, workspace_paths, headers) = official_args();

    let failure = auto_review::classify(
        &state,
        provider.clone(),
        &store,
        &headers,
        &args,
        &workspace_paths,
    )
    .await
    .expect_err("the 1s deadline must expire before the 1.2s reply");
    assert_eq!(failure.primary.source, ClassifySource::Official);
    assert_eq!(
        failure.primary.failure,
        ClassifyFailure::Timeout {
            stage: "request",
            limit_seconds: 1
        }
    );
    assert_eq!(failure.primary.attempts, 1);
    assert!(failure.backup.is_none());
    assert_eq!(*attempts.lock().unwrap(), vec![0]);
    assert_eq!(provider.requests().len(), 0);
    let reason = failure.manual_reason();
    assert!(reason.contains("Cursor 官方分类器超时"), "{reason}");
    assert!(reason.contains("上限 1 秒"), "{reason}");
    assert!(reason.contains("请手动审批"), "{reason}");

    // Raising the configured deadline lets the same delayed reply succeed.
    state.set_config(AutoReviewConfig {
        mode: AutoReviewMode::Official,
        official_timeout_seconds: 5,
        ..AutoReviewConfig::default()
    });
    let decision =
        auto_review::classify(&state, provider, &store, &headers, &args, &workspace_paths)
            .await
            .expect("a 5s deadline covers a 1.2s reply");
    assert_eq!(decision.source, ClassifySource::Official);
    assert_eq!(decision.attempts, 1);
    assert_eq!(
        ReviewDecision::from_result(Some(&decision.result)),
        ReviewDecision::Allow
    );
}

#[tokio::test]
async fn explicit_official_block_is_kept_and_never_sent_to_the_backup() {
    let (_directory, store) = fixtures::temp_store().await;
    add_classifier_model(&store).await;
    let provider = Arc::new(fake_provider::FakeProvider::default());
    let payload = official_payload(
        agent::SmartModeClassifierDecision::Block,
        Some("deletes the root directory"),
    );
    let (base, attempts) =
        spawn_official_upstream(move |_| (Duration::ZERO, StatusCode::OK, payload.clone())).await;
    let state = AutoReviewState::new(store.clone());
    state.set_official_base(&base);
    state.set_config(AutoReviewConfig {
        mode: AutoReviewMode::Official,
        backup: AutoReviewBackupConfig {
            enabled: true,
            model: "group/classifier".into(),
        },
        ..AutoReviewConfig::default()
    });
    let (args, workspace_paths, headers) = official_args();

    let decision = auto_review::classify(
        &state,
        provider.clone(),
        &store,
        &headers,
        &args,
        &workspace_paths,
    )
    .await
    .expect("an explicit block is a verdict, not a failure");
    assert_eq!(decision.source, ClassifySource::Official);
    assert_eq!(decision.attempts, 1);
    assert!(decision.fallback.is_none());
    assert_eq!(*attempts.lock().unwrap(), vec![0], "no retry on a verdict");
    assert_eq!(
        ReviewDecision::from_result(Some(&decision.result)),
        ReviewDecision::Block {
            reason: "deletes the root directory".into()
        }
    );
    assert_eq!(
        provider.requests().len(),
        0,
        "an explicit official block must never reach the backup classifier"
    );
}

#[tokio::test]
async fn official_timeout_retries_once_then_the_backup_reviews() {
    let (_directory, store) = fixtures::temp_store().await;
    add_classifier_model(&store).await;
    let provider = Arc::new(fake_provider::FakeProvider::default());
    provider.push(classifier_allow_events());
    let payload = official_payload(agent::SmartModeClassifierDecision::Allow, None);
    let (base, attempts) = spawn_official_upstream(move |_| {
        (Duration::from_millis(1200), StatusCode::OK, payload.clone())
    })
    .await;
    let state = AutoReviewState::new(store.clone());
    state.set_official_base(&base);
    state.set_config(AutoReviewConfig {
        mode: AutoReviewMode::Official,
        model: String::new(),
        official_timeout_seconds: 1,
        magpie_timeout_seconds: 5,
        retry_once: true,
        plain_approval_on_failure: false,
        backup: AutoReviewBackupConfig {
            enabled: true,
            model: "group/classifier".into(),
        },
    });
    let (args, workspace_paths, headers) = official_args();

    let decision = auto_review::classify(
        &state,
        provider.clone(),
        &store,
        &headers,
        &args,
        &workspace_paths,
    )
    .await
    .expect("the backup classifier rescues the timed-out official call");
    assert_eq!(decision.source, ClassifySource::BackupMagpie);
    assert_eq!(decision.attempts, 2);
    let fallback = decision.fallback.expect("primary failure recorded");
    assert_eq!(fallback.failure.kind(), "timeout");
    assert_eq!(fallback.attempts, 2);
    assert_eq!(
        *attempts.lock().unwrap(),
        vec![0, 1],
        "the retry carries attempt_index=1 and only the classify RPC is repeated"
    );
    assert_eq!(provider.requests().len(), 1, "backup model called once");
    assert_eq!(
        ReviewDecision::from_result(Some(&decision.result)),
        ReviewDecision::Allow
    );
}

#[tokio::test]
async fn backup_timeout_falls_back_to_manual_approval() {
    let (_directory, store) = fixtures::temp_store().await;
    add_classifier_model(&store).await;
    let provider = Arc::new(fake_provider::FakeProvider::default());
    provider.push_pending();
    let payload = official_payload(agent::SmartModeClassifierDecision::Allow, None);
    let (base, _) = spawn_official_upstream(move |_| {
        (Duration::from_millis(1200), StatusCode::OK, payload.clone())
    })
    .await;
    let state = AutoReviewState::new(store.clone());
    state.set_official_base(&base);
    state.set_config(AutoReviewConfig {
        mode: AutoReviewMode::Official,
        model: String::new(),
        official_timeout_seconds: 1,
        magpie_timeout_seconds: 1,
        retry_once: false,
        plain_approval_on_failure: false,
        backup: AutoReviewBackupConfig {
            enabled: true,
            model: "group/classifier".into(),
        },
    });
    let (args, workspace_paths, headers) = official_args();

    let failure =
        auto_review::classify(&state, provider, &store, &headers, &args, &workspace_paths)
            .await
            .expect_err("a timed-out backup still fails closed");
    assert_eq!(failure.primary.failure.kind(), "timeout");
    let backup = failure.backup.as_ref().expect("backup failure recorded");
    assert_eq!(backup.source, ClassifySource::BackupMagpie);
    assert_eq!(
        backup.failure,
        ClassifyFailure::Timeout {
            stage: "classifier",
            limit_seconds: 1
        }
    );
    let reason = failure.manual_reason();
    assert!(reason.contains("Cursor 官方分类器超时"), "{reason}");
    assert!(reason.contains("备用 Magpie 分类器超时"), "{reason}");
    assert!(reason.ends_with("请手动审批。"), "{reason}");
}

#[tokio::test]
async fn official_auth_failure_is_not_retried_and_skips_the_backup() {
    let (_directory, store) = fixtures::temp_store().await;
    add_classifier_model(&store).await;
    let provider = Arc::new(fake_provider::FakeProvider::default());
    let (base, attempts) = spawn_official_upstream(|_| {
        (
            Duration::ZERO,
            StatusCode::UNAUTHORIZED,
            b"unauthorized".to_vec(),
        )
    })
    .await;
    let state = AutoReviewState::new(store.clone());
    state.set_official_base(&base);
    state.set_config(AutoReviewConfig {
        mode: AutoReviewMode::Official,
        retry_once: true,
        backup: AutoReviewBackupConfig {
            enabled: true,
            model: "group/classifier".into(),
        },
        ..AutoReviewConfig::default()
    });
    let (args, workspace_paths, headers) = official_args();

    let failure = auto_review::classify(
        &state,
        provider.clone(),
        &store,
        &headers,
        &args,
        &workspace_paths,
    )
    .await
    .expect_err("401 is an authentication failure");
    assert_eq!(
        failure.primary.failure,
        ClassifyFailure::Auth { status: 401 }
    );
    assert_eq!(failure.primary.attempts, 1);
    assert!(failure.backup.is_none());
    assert_eq!(*attempts.lock().unwrap(), vec![0], "401 must not retry");
    assert_eq!(
        provider.requests().len(),
        0,
        "401 must not trigger the backup classifier"
    );
    let reason = failure.manual_reason();
    assert!(reason.contains("鉴权失败（HTTP 401"), "{reason}");
    assert!(reason.contains("切换为 Magpie 模型"), "{reason}");
}

#[tokio::test]
async fn transient_official_failures_retry_once_with_the_next_attempt_index() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = Arc::new(fake_provider::FakeProvider::default());
    let (base, attempts) = spawn_official_upstream(|_| {
        (
            Duration::ZERO,
            StatusCode::SERVICE_UNAVAILABLE,
            b"busy".to_vec(),
        )
    })
    .await;
    let state = AutoReviewState::new(store.clone());
    state.set_official_base(&base);
    state.set_config(AutoReviewConfig {
        mode: AutoReviewMode::Official,
        retry_once: true,
        ..AutoReviewConfig::default()
    });
    let (args, workspace_paths, headers) = official_args();

    let failure =
        auto_review::classify(&state, provider, &store, &headers, &args, &workspace_paths)
            .await
            .expect_err("503 persists past the single retry");
    assert_eq!(failure.primary.failure.kind(), "upstream_status");
    assert_eq!(failure.primary.attempts, 2);
    assert!(failure.backup.is_none());
    assert_eq!(
        *attempts.lock().unwrap(),
        vec![0, 1],
        "only one retry, carrying attempt_index=1"
    );
    let reason = failure.manual_reason();
    assert!(reason.contains("暂时不可用（HTTP 503"), "{reason}");
}

#[tokio::test]
async fn a_transient_official_failure_that_recovers_on_retry_yields_the_verdict() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = Arc::new(fake_provider::FakeProvider::default());
    let payload = official_payload(agent::SmartModeClassifierDecision::Allow, None);
    let (base, attempts) = spawn_official_upstream(move |hit| {
        if hit == 0 {
            (
                Duration::ZERO,
                StatusCode::BAD_GATEWAY,
                b"upstream hiccup".to_vec(),
            )
        } else {
            (Duration::ZERO, StatusCode::OK, payload.clone())
        }
    })
    .await;
    let state = AutoReviewState::new(store.clone());
    state.set_official_base(&base);
    state.set_config(AutoReviewConfig {
        mode: AutoReviewMode::Official,
        retry_once: true,
        ..AutoReviewConfig::default()
    });
    let (args, workspace_paths, headers) = official_args();

    let decision =
        auto_review::classify(&state, provider, &store, &headers, &args, &workspace_paths)
            .await
            .expect("the retry recovers the verdict");
    assert_eq!(decision.source, ClassifySource::Official);
    assert_eq!(decision.attempts, 2);
    assert!(decision.fallback.is_none());
    assert_eq!(*attempts.lock().unwrap(), vec![0, 1]);
    assert_eq!(
        ReviewDecision::from_result(Some(&decision.result)),
        ReviewDecision::Allow
    );
}
