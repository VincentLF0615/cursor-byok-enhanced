//! Verifies large root MCP catalogues render compactly and keep GetMcpTools
//! available, including modes whose static manifest omits that tool (issue #55).
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::sync::Arc;

use cursor_server::{
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        protocol::connect,
        protocol::proto::agent::v1 as pb,
        TransportCommand, TransportRegistry,
    },
    model::{ContentPart, ProjectedContent},
    provider::{FinishReason, ModelEvent},
};
use prost::Message;

fn mcp_tool(name: &str) -> pb::McpToolDescriptor {
    pb::McpToolDescriptor {
        tool_name: name.into(),
        description: Some("Useful tool description for the test".into()),
        input_schema_json: Some(format!(
            "{{\"type\":\"object\",\"properties\":{{\"value\":{{\"type\":\"string\",\"description\":\"{}\"}}}}}}",
            "x".repeat(400)
        )),
        ..Default::default()
    }
}

fn catalog(tool_count: usize) -> pb::RequestContext {
    pb::RequestContext {
        mcp_meta_tool_options: Some(pb::McpMetaToolOptions {
            enabled: true,
            mcp_descriptors: vec![pb::McpDescriptor {
                server_name: "test-server".into(),
                server_identifier: "test-server".into(),
                tools: (0..tool_count)
                    .map(|index| mcp_tool(&format!("tool_{index}")))
                    .collect(),
                ..Default::default()
            }],
        }),
        ..Default::default()
    }
}

fn finish_events() -> Vec<ModelEvent> {
    vec![
        ModelEvent::Start {
            model_call_id: "call".into(),
        },
        ModelEvent::TextStart,
        ModelEvent::TextDelta("ok".into()),
        ModelEvent::TextEnd,
        ModelEvent::Done(FinishReason::Stop),
    ]
}

fn set_blob_result(id: u32) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::KvClientMessage(
            pb::KvClientMessage {
                id,
                message: Some(pb::kv_client_message::Message::SetBlobResult(
                    pb::SetBlobResult { error: None },
                )),
            },
        )),
    }
}

fn user_run(id: &str, mode: pb::AgentMode, context: pb::RequestContext) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                action: Some(pb::ConversationAction {
                    action: Some(pb::conversation_action::Action::UserMessageAction(
                        pb::UserMessageAction {
                            user_message: Some(pb::UserMessage {
                                text: "hello".into(),
                                message_id: format!("user-{id}"),
                                mode: mode as i32,
                                ..Default::default()
                            }),
                            request_context: Some(context),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }),
                conversation_id: Some(format!("conversation-{id}")),
                run_id: Some(id.into()),
                requested_model: Some(pb::RequestedModel {
                    model_id: "test-model".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    }
}

async fn run(registry: &TransportRegistry, id: &str, message: pb::AgentClientMessage) {
    let handle = registry.get_or_create(id).await.unwrap();
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(message),
        })
        .await
        .unwrap();
    let mut append_seqno = 1;
    loop {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), output.recv())
            .await
            .expect("run finishes within timeout")
            .expect("output stays open until EndStream");
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            break;
        }
        if let Some(pb::agent_server_message::Message::KvServerMessage(kv)) =
            pb::AgentServerMessage::decode(payload).unwrap().message
        {
            handle
                .command(TransportCommand::Append {
                    seqno: append_seqno,
                    message: Box::new(set_blob_result(kv.id)),
                })
                .await
                .unwrap();
            append_seqno += 1;
        }
    }
}

fn request_context_text(request: &cursor_server::model::ModelRequest) -> String {
    let texts = request
        .history
        .iter()
        .filter(|message| message.message_id.starts_with("request-context:"))
        .map(|message| {
            let ProjectedContent::Parts(parts) = &message.content else {
                panic!("request context message must be parts")
            };
            let [ContentPart::Text { text }] = parts.as_slice() else {
                panic!("request context message must be one text part")
            };
            text.clone()
        })
        .collect::<Vec<_>>();
    assert_eq!(texts.len(), 1, "one request-context is projected");
    texts[0].clone()
}

fn tool_names(request: &cursor_server::model::ModelRequest) -> Vec<&str> {
    request
        .prompt
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect()
}

#[tokio::test]
async fn large_root_catalogues_render_compact_in_agent_and_plan_modes() {
    let (_store_dir, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );

    for (id, mode) in [
        ("root-agent", pb::AgentMode::Agent),
        ("root-plan", pb::AgentMode::Plan),
    ] {
        provider.push(finish_events());
        run(&registry, id, user_run(id, mode, catalog(100))).await;
    }
    provider.push(finish_events());
    run(
        &registry,
        "root-plan-small",
        user_run("root-plan-small", pb::AgentMode::Plan, catalog(1)),
    )
    .await;

    let requests = provider.requests();
    assert_eq!(requests.len(), 3);

    for (index, id) in [(0, "root-agent"), (1, "root-plan")] {
        let context = request_context_text(&requests[index]);
        assert!(
            !context.contains("<input_schema>"),
            "{id}: compact catalogue must omit inline schemas"
        );
        assert!(
            context.contains("GetMcpTools"),
            "{id}: compact catalogue must point at GetMcpTools"
        );
        assert!(
            context.contains("tool_0") && context.contains("tool_99"),
            "{id}: every tool name stays listed"
        );
        assert!(
            tool_names(&requests[index]).contains(&"GetMcpTools"),
            "{id}: the compact guidance needs a callable GetMcpTools tool"
        );
    }

    // Plan mode's manifest does not declare GetMcpTools; a small catalogue
    // stays full and the mode's tool list is left untouched.
    let small = request_context_text(&requests[2]);
    assert!(small.contains("<input_schema>"));
    assert!(!tool_names(&requests[2]).contains(&"GetMcpTools"));
    assert!(tool_names(&requests[2]).contains(&"CallMcpTool"));

    registry.shutdown().await;
}
