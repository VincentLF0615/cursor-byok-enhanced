//! Compiles rules, skills, MCP metadata, and environment context.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path,
};

use prost::Message;
use serde_json::Value;

use crate::{
    cursor::{
        protocol::proto::agent::v1 as pb, services::context_sync::RequestContextSynchronizer,
        tools::runtime::McpRoute,
    },
    model::{normalize_tool_name, ToolDefinition},
    store::BlobId,
    Error, Result,
};

pub async fn hydrate(
    request: &pb::AgentRunRequest,
    context_sync: &RequestContextSynchronizer,
) -> Result<pb::RequestContext> {
    let parts = request
        .action
        .as_ref()
        .and_then(|action| action.request_context_parts.as_ref());
    let conversation_id = request.conversation_id.as_deref().unwrap_or_default();
    // Headless clients (for example `cursor-agent -p`) can start a
    // context-bearing action without inlining a RequestContext or uploading
    // context blobs. Ask the client to compute it through the exec resource
    // protocol, the same way blob-referenced context is loaded.
    if parts.is_none()
        && inline_request_context(request).is_none()
        && expects_request_context(request)
    {
        // The client computes its context locally and answers in milliseconds;
        // keep the wait short so clients that cannot answer are not stalled.
        return match context_sync
            .load_with_timeout(conversation_id, std::time::Duration::from_secs(10))
            .await
        {
            Ok(loaded) => Ok(loaded),
            Err(error) => {
                tracing::warn!(
                    %error,
                    "cannot load Cursor request context; continuing without it"
                );
                Ok(pb::RequestContext::default())
            }
        };
    }
    let mut context = request_context(request).cloned().unwrap_or_default();
    let Some(parts) = parts else {
        if is_background_completion(request) {
            return context_sync.load(conversation_id).await;
        }
        return Ok(context);
    };

    if let Some(current) = context_sync
        .refresh_if_missing(parts, conversation_id)
        .await?
    {
        if current.env.is_some() {
            context.env = current.env;
        }
        if current.user_permissions_auto_run.is_some() {
            context.user_permissions_auto_run = current.user_permissions_auto_run;
        }
        if current.project_permissions_auto_run.is_some() {
            context.project_permissions_auto_run = current.project_permissions_auto_run;
        }
        if current.admin_permissions_auto_run.is_some() {
            context.admin_permissions_auto_run = current.admin_permissions_auto_run;
        }
        context.rules = current.rules;
        context.non_file_rules = current.non_file_rules;
        context.cloud_rule = current.cloud_rule;
        context.agent_skills = current.agent_skills;
        context.skill_options = current.skill_options;
        context.custom_subagents = current.custom_subagents;
        context.tools = current.tools;
        context.mcp_instructions = current.mcp_instructions;
        context.mcp_file_system_options = current.mcp_file_system_options;
        context.mcp_meta_tool_options = current.mcp_meta_tool_options;
        return Ok(context);
    }

    if let Some(part) = decode_part::<pb::RequestContextRulesPart>(
        "rules",
        &parts.rules_blob_id,
        parts.rules_byte_length,
        context_sync,
    )
    .await?
    {
        context.rules = part.rules;
        context.non_file_rules = part.non_file_rules;
        context.cloud_rule = part.cloud_rule;
    }
    if let Some(part) = decode_part::<pb::RequestContextSkillsPart>(
        "skills",
        &parts.skills_blob_id,
        parts.skills_byte_length,
        context_sync,
    )
    .await?
    {
        context.agent_skills = part.agent_skills;
        context.skill_options = part.skill_options;
    }
    if let Some(part) = decode_part::<pb::RequestContextSubagentsPart>(
        "subagents",
        &parts.subagents_blob_id,
        parts.subagents_byte_length,
        context_sync,
    )
    .await?
    {
        context.custom_subagents = part.custom_subagents;
    }
    if let Some(part) = decode_part::<pb::RequestContextMcpsPart>(
        "MCP",
        &parts.mcps_blob_id,
        parts.mcps_byte_length,
        context_sync,
    )
    .await?
    {
        context.tools = part.tools;
        context.mcp_instructions = part.mcp_instructions;
        context.mcp_file_system_options = part.mcp_file_system_options;
        context.mcp_meta_tool_options = part.mcp_meta_tool_options;
    }
    Ok(context)
}

fn is_background_completion(request: &pb::AgentRunRequest) -> bool {
    matches!(
        request
            .action
            .as_ref()
            .and_then(|action| action.action.as_ref()),
        Some(pb::conversation_action::Action::BackgroundTaskCompletionAction(_))
    )
}

async fn decode_part<T: Message + Default>(
    name: &str,
    raw_id: &[u8],
    expected_length: u32,
    context_sync: &RequestContextSynchronizer,
) -> Result<Option<T>> {
    if raw_id.is_empty() {
        if expected_length != 0 {
            return Err(Error::Protocol(format!(
                "{name} context has a byte length but no BlobID"
            )));
        }
        return Ok(None);
    }
    let id = BlobId::from_bytes(raw_id)?;
    let data = context_sync.get(&id).await?.ok_or_else(|| {
        Error::Protocol(format!(
            "{name} context Blob is missing: {}",
            id.to_base64()
        ))
    })?;
    if data.len() != expected_length as usize {
        return Err(Error::Protocol(format!(
            "{name} context Blob length mismatch: expected {expected_length}, got {}",
            data.len()
        )));
    }
    T::decode(data.as_slice())
        .map(Some)
        .map_err(|error| Error::Protocol(format!("invalid {name} context Blob: {error}")))
}

/// 把本地 md 规则目录(rules 服务的存储)合并进请求上下文,
/// 使 BYOK 运行在 IDE 未携带这些规则时也能消费它们。
/// 与 IDE 已发规则按内容去重;读取失败只告警,不影响运行。
pub fn merge_local_rules(context: &mut pb::RequestContext, rules_dir: &Path) {
    let records = match crate::cursor::services::knowledge::RuleStore::open(rules_dir.into())
        .and_then(|store| store.list())
    {
        Ok(records) => records,
        Err(error) => {
            tracing::warn!(%error, "cannot read local rules; continuing without them");
            return;
        }
    };
    let existing = context
        .rules
        .iter()
        .chain(context.non_file_rules.iter())
        .map(|rule| rule.content.trim().to_owned())
        .chain(context.cloud_rule.iter().map(|rule| rule.trim().to_owned()))
        .collect::<HashSet<_>>();
    for record in records {
        if record.knowledge.trim().is_empty() || existing.contains(record.knowledge.trim()) {
            continue;
        }
        context.non_file_rules.push(pb::CursorRule {
            content: record.knowledge,
            ..Default::default()
        });
    }
}

pub fn request_context(request: &pb::AgentRunRequest) -> Option<&pb::RequestContext> {
    request
        .action
        .as_ref()
        .and_then(|action| action.request_context_parts.as_ref())
        .and_then(|parts| parts.dynamic_context.as_ref())
        .or_else(|| inline_request_context(request))
}

/// Request context carried directly on the conversation action.
fn inline_request_context(request: &pb::AgentRunRequest) -> Option<&pb::RequestContext> {
    match request.action.as_ref()?.action.as_ref()? {
        pb::conversation_action::Action::UserMessageAction(action) => {
            action.request_context.as_ref()
        }
        pb::conversation_action::Action::StartPlanAction(action) => action.request_context.as_ref(),
        pb::conversation_action::Action::InjectContextAction(action) => {
            match action.payload.as_ref() {
                Some(pb::inject_context_action::Payload::UserContext(context)) => {
                    context.request_context.as_ref()
                }
                _ => None,
            }
        }
        pb::conversation_action::Action::ExecutePlanAction(action) => {
            action.request_context.as_ref()
        }
        pb::conversation_action::Action::ResumeAction(action) => action.request_context.as_ref(),
        pb::conversation_action::Action::SubscriptionNotificationAction(action) => {
            action.request_context.as_ref()
        }
        _ => None,
    }
}

fn expects_request_context(request: &pb::AgentRunRequest) -> bool {
    matches!(
        request
            .action
            .as_ref()
            .and_then(|action| action.action.as_ref()),
        Some(
            pb::conversation_action::Action::UserMessageAction(_)
                | pb::conversation_action::Action::StartPlanAction(_)
                | pb::conversation_action::Action::ExecutePlanAction(_)
        )
    )
}

/// How the MCP meta-tool catalogue is rendered into request context.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpCatalogMode {
    /// Full tool descriptions and input schemas. Used while the catalogue
    /// stays below the compact threshold.
    Full,
    /// Server identifier, tool name, and a one-line purpose only. A run with
    /// a large catalogue fetches parameters on demand through `GetMcpTools`,
    /// which keeps the fixed request-context message small (issue #55).
    Compact,
}

/// Full-catalogue size above which a run switches to compact rendering.
pub const MCP_CATALOG_COMPACT_TOKENS: u64 = 8_000;

/// Maximum length of a tool's purpose line in compact mode.
const MCP_COMPACT_DESCRIPTION_CHARS: usize = 120;

/// Chooses the catalogue rendering for one request. Root runs and subagents
/// alike switch to the compact catalogue once the full render exceeds the
/// threshold: the request-context message survives compaction, so a large
/// inline catalogue alone can exhaust the budget and fail every compaction.
/// The `enabled` flag is not required: clients that send the meta-tool
/// catalogue do not all set it, and a run whose catalogue alone overflows the
/// budget cannot recover any other way.
pub fn mcp_catalog_mode(context: &pb::RequestContext) -> McpCatalogMode {
    if mcp_catalog_tokens(context) <= MCP_CATALOG_COMPACT_TOKENS {
        return McpCatalogMode::Full;
    }
    McpCatalogMode::Compact
}

/// Estimated tokens of the fully rendered MCP catalogue.
pub fn mcp_catalog_tokens(context: &pb::RequestContext) -> u64 {
    crate::model::estimate_text_tokens(&compile_mcp_section(context, McpCatalogMode::Full))
}

pub fn compile_context(
    context: &pb::RequestContext,
    today: &str,
    mcp_mode: McpCatalogMode,
) -> String {
    let mut sections = Vec::new();
    let mut transcripts = None;
    if let Some(env) = &context.env {
        let workspace = env
            .workspace_paths
            .first()
            .map(String::as_str)
            .unwrap_or("");
        let repo = context.git_repos.iter().find(|repo| repo.path == workspace);
        sections.push(format!(
            "<user_info>\nOS Version: {}\n\nShell: {}\n\nWorkspace Path: {}\n\nIs directory a git repo: {}\n\nTerminals folder: {}\n\nToday's date: {}\n\nNote: Prefer using absolute paths over relative paths as tool call args when possible.\n</user_info>",
            env.os_version,
            env.shell,
            workspace,
            repo.map(|repo| format!("Yes, at {}", repo.path)).unwrap_or_else(|| "No".into()),
            env.terminals_folder,
            today,
        ));
        if !env.agent_transcripts_folder.is_empty() {
            transcripts = Some(format!(
                "<agent_transcripts>\nAgent transcripts (past chats) live in {}. They have names like <uuid>.jsonl, cite parent chat transcripts to the user as [<title for chat <=6 words>\n](<uuid excluding .jsonl>). Don't discuss the folder structure.\n</agent_transcripts>",
                env.agent_transcripts_folder
            ));
        }
    }
    sections.extend(context.git_repos.iter().map(|repo| {
        format!(
            "<git_status>\nThis is the git status at the start of the conversation. Note that this status is a snapshot in time, and will not update during the conversation.\n\n\nGit repo: {}\n\n```\n{}\n```\n</git_status>",
            repo.path, repo.status
        )
    }));
    sections.extend(transcripts);
    let skill_contents = context
        .agent_skills
        .iter()
        .map(|skill| skill.content.as_str())
        .filter(|content| !content.is_empty())
        .collect::<HashSet<_>>();
    // Identical rules repeat in multi-repo workspaces; render each unique body
    // once (issue #55) while keeping the client's original order.
    let mut seen_rules = HashSet::new();
    let mut rules = context
        .rules
        .iter()
        .chain(context.non_file_rules.iter())
        .filter(|rule| {
            !rule.content.trim().is_empty()
                && !is_skill_rule(rule)
                && !skill_contents.contains(rule.content.as_str())
        })
        .filter(|rule| seen_rules.insert(rule.content.trim()))
        .map(|rule| format!("<user_rule>\n{}\n</user_rule>", rule.content))
        .collect::<Vec<_>>();
    rules.extend(
        context
            .cloud_rule
            .iter()
            .filter(|rule| seen_rules.insert(rule.trim()))
            .map(|rule| format!("<user_rule>\n{rule}\n</user_rule>")),
    );
    if !rules.is_empty() {
        sections.push(format!("<rules>\n{}\n</rules>", rules.join("\n")));
    }
    let skills = context
        .agent_skills
        .iter()
        .filter(|skill| !skill.disable_model_invocation)
        .map(|skill| {
            format!(
                "<agent_skill fullPath=\"{}\">{}</agent_skill>",
                xml(&skill.full_path),
                xml(&skill.description),
            )
        })
        .collect::<Vec<_>>();
    if !skills.is_empty() {
        sections.push(format!(
            "<agent_skills>\n<available_skills>\n{}\n</available_skills>\n</agent_skills>",
            skills.join("\n")
        ));
    }
    let subagents = context
        .custom_subagents
        .iter()
        .map(|agent| {
            format!(
                "<subagent name=\"{}\">{}</subagent>",
                xml(&agent.name),
                agent.description
            )
        })
        .collect::<Vec<_>>();
    if !subagents.is_empty() {
        sections.push(format!(
            "<subagents>\n{}\n</subagents>",
            subagents.join("\n")
        ));
    }
    {
        let section = compile_mcp_section(context, mcp_mode);
        if !section.is_empty() {
            sections.push(section);
        }
    }
    sections.join("\n\n")
}

fn compile_mcp_section(context: &pb::RequestContext, mode: McpCatalogMode) -> String {
    let servers = context
        .mcp_meta_tool_options
        .as_ref()
        .into_iter()
        .flat_map(|options| &options.mcp_descriptors)
        .filter_map(|server| compile_mcp_descriptor(server, mode))
        .collect::<Vec<_>>();
    if servers.is_empty() {
        return String::new();
    }
    let guidance = match mode {
        McpCatalogMode::Full => "The following MCP tools are available. Call a listed tool directly with CallMcpTool without calling GetMcpTools first. If a call returns an error, use it to correct the arguments or authentication and retry when appropriate.",
        McpCatalogMode::Compact => "The following MCP tools are available. Parameter schemas are omitted to keep the context small. Before calling a tool, call GetMcpTools with {\"server\": \"<server identifier>\", \"toolName\": \"<tool name>\"} to fetch its input schema, then call CallMcpTool with the arguments.",
    };
    format!(
        "<mcp_meta_tools>\n{guidance}\n<mcp_meta_tool_servers>\n{}\n</mcp_meta_tool_servers>\n</mcp_meta_tools>",
        servers.join("\n")
    )
}

fn compact_description(description: &str) -> String {
    let first_line = description.lines().next().unwrap_or_default().trim();
    let mut compact = first_line
        .chars()
        .take(MCP_COMPACT_DESCRIPTION_CHARS)
        .collect::<String>();
    if first_line.chars().count() > MCP_COMPACT_DESCRIPTION_CHARS {
        compact.push('…');
    }
    compact
}

fn compile_mcp_descriptor(server: &pb::McpDescriptor, mode: McpCatalogMode) -> Option<String> {
    if server.server_identifier.trim().is_empty() {
        return None;
    }
    let tools = server
        .tools
        .iter()
        .filter(|tool| !tool.tool_name.trim().is_empty())
        .map(|tool| {
            let mut lines = vec![format!("<mcp_tool name=\"{}\">", xml(&tool.tool_name))];
            if mode == McpCatalogMode::Full {
                if let Some(path) = tool
                    .definition_path
                    .as_deref()
                    .filter(|value| !value.trim().is_empty())
                {
                    lines.push(format!("<definition_path>{}</definition_path>", xml(path)));
                }
            }
            if let Some(description) = tool
                .description
                .as_deref()
                .filter(|value| !value.trim().is_empty())
                .map(|value| match mode {
                    McpCatalogMode::Full => value.to_string(),
                    McpCatalogMode::Compact => compact_description(value),
                })
                .filter(|value| !value.is_empty())
            {
                lines.push(format!("<description>{}</description>", xml(&description)));
            }
            if mode == McpCatalogMode::Full {
                if let Some(schema) = mcp_input_schema(tool) {
                    lines.push(format!("<input_schema>{}</input_schema>", xml(&schema)));
                }
            }
            lines.push("</mcp_tool>".into());
            lines.join("\n")
        })
        .collect::<Vec<_>>();
    if tools.is_empty() {
        return None;
    }
    Some(format!(
        "<mcp_meta_tool_server name=\"{}\" identifier=\"{}\">\n<tools>\n{}\n</tools>\n</mcp_meta_tool_server>",
        xml(if server.server_name.trim().is_empty() {
            &server.server_identifier
        } else {
            &server.server_name
        }),
        xml(&server.server_identifier),
        tools.join("\n"),
    ))
}

fn mcp_input_schema(tool: &pb::McpToolDescriptor) -> Option<String> {
    tool.input_schema_json
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .map(|value| {
            serde_json::from_str::<Value>(value)
                .map(|value| value.to_string())
                .unwrap_or_else(|_| value.to_string())
        })
        .or_else(|| {
            tool.input_schema
                .as_ref()
                .map(prost_value)
                .map(|value| value.to_string())
        })
}

pub fn meta_mcp_routes(context: &pb::RequestContext) -> HashMap<(String, String), McpRoute> {
    context
        .mcp_meta_tool_options
        .as_ref()
        .into_iter()
        .flat_map(|options| &options.mcp_descriptors)
        .filter(|server| !server.server_identifier.trim().is_empty())
        .flat_map(|server| {
            server.tools.iter().filter_map(move |tool| {
                if tool.tool_name.trim().is_empty() {
                    return None;
                }
                let provider_identifier = if server.server_name.trim().is_empty() {
                    server.server_identifier.clone()
                } else {
                    server.server_name.clone()
                };
                Some((
                    (server.server_identifier.clone(), tool.tool_name.clone()),
                    McpRoute {
                        name: format!("{}-{}", server.server_identifier, tool.tool_name),
                        provider_identifier,
                        tool_name: tool.tool_name.clone(),
                        description: tool.description.clone().unwrap_or_default(),
                    },
                ))
            })
        })
        .collect()
}

fn is_skill_rule(rule: &pb::CursorRule) -> bool {
    Path::new(&rule.full_path)
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.eq_ignore_ascii_case("SKILL.md"))
}

pub fn selected_context(user: &pb::UserMessage) -> Option<String> {
    let selected = user.selected_context.as_ref()?;
    let mut sections = selected.extra_context.clone();
    sections.extend(
        selected
            .files
            .iter()
            .map(|file| format!("<file path=\"{}\">\n{}\n</file>", file.path, file.content)),
    );
    sections.extend(
        selected
            .code_selections
            .iter()
            .map(|value| format!("<code path=\"{}\">\n{}\n</code>", value.path, value.content)),
    );
    sections.extend(selected.terminals.iter().map(|value| {
        format!(
            "<terminal title=\"{}\">\n{}\n</terminal>",
            value.title.as_deref().unwrap_or_default(),
            value.content
        )
    }));
    sections.extend(selected.terminal_selections.iter().map(|value| {
        format!(
            "<terminal_selection title=\"{}\">\n{}\n</terminal_selection>",
            value.title.as_deref().unwrap_or_default(),
            value.content
        )
    }));
    sections.extend(selected.cursor_rules.iter().filter_map(|value| {
        value.rule.as_ref().map(|rule| {
            format!(
                "<rule path=\"{}\">\n{}\n</rule>",
                rule.full_path, rule.content
            )
        })
    }));
    sections.extend(selected.cursor_commands.iter().map(|value| {
        format!(
            "<command name=\"{}\">\n{}\n</command>",
            value.name, value.content
        )
    }));
    sections.extend(selected.selected_skills.iter().map(|value| {
        format!(
            "<skill path=\"{}\">\n{}\n{}\n</skill>",
            value.full_path, value.description, value.content
        )
    }));
    sections.extend(selected.external_links.iter().map(|value| {
        format!(
            "External link: {}{}",
            value.url,
            value
                .pdf_content
                .as_deref()
                .map(|content| format!("\n{content}"))
                .unwrap_or_default()
        )
    }));
    Some(sections.join("\n\n"))
}

pub fn dynamic_mcp(
    request: &pb::AgentRunRequest,
    context: &pb::RequestContext,
) -> Result<BTreeMap<String, (pb::McpToolDefinition, ToolDefinition)>> {
    let direct = request
        .mcp_tools
        .iter()
        .flat_map(|tools| tools.mcp_tools.iter());
    let contextual = context.tools.iter();
    let mut output = BTreeMap::new();
    for wire in direct.chain(contextual) {
        if wire.name.is_empty() {
            return Err(Error::Protocol(
                "MCP tool definition is missing name".into(),
            ));
        }
        let parameters = match wire.input_schema_json.as_deref() {
            Some(json) if !json.trim().is_empty() => serde_json::from_str(json)?,
            _ => prost_value(wire.input_schema.as_ref().ok_or_else(|| {
                Error::Protocol(format!("MCP tool {} is missing input schema", wire.name))
            })?),
        };
        let parameters = normalize_mcp_parameters(&wire.name, parameters)?;
        let name = normalize_tool_name(&wire.name);
        let definition = ToolDefinition {
            name: name.clone(),
            description: wire.description.clone(),
            parameters,
        };
        if output
            .insert(name.clone(), (wire.clone(), definition))
            .is_some()
        {
            return Err(Error::Protocol(format!(
                "duplicate MCP tool name after normalization: {name}"
            )));
        }
    }
    Ok(output)
}

fn normalize_mcp_parameters(tool_name: &str, mut parameters: Value) -> Result<Value> {
    let schema = parameters
        .as_object_mut()
        .ok_or_else(|| invalid_mcp_parameters(tool_name))?;
    match schema.get("type") {
        Some(Value::String(schema_type)) if schema_type == "object" => return Ok(parameters),
        Some(_) => return Err(invalid_mcp_parameters(tool_name)),
        None => {}
    }
    let object_only_union = ["anyOf", "oneOf"].into_iter().any(|keyword| {
        schema
            .get(keyword)
            .and_then(Value::as_array)
            .is_some_and(|branches| {
                !branches.is_empty()
                    && branches.iter().all(|branch| {
                        branch
                            .as_object()
                            .and_then(|branch| branch.get("type"))
                            .and_then(Value::as_str)
                            == Some("object")
                    })
            })
    });
    if !object_only_union {
        return Err(invalid_mcp_parameters(tool_name));
    }
    // OpenAI-compatible function schemas (and the corresponding schema
    // validators used by other providers) require the root schema to declare
    // an object type. Cursor's app-control MCP sometimes sends an object-only
    // `anyOf`/`oneOf` schema without that root annotation. Preserve the union
    // while adding the annotation to the model-facing copy.
    schema.insert("type".into(), Value::String("object".into()));
    Ok(parameters)
}

fn invalid_mcp_parameters(tool_name: &str) -> Error {
    Error::Protocol(format!(
        "MCP tool {tool_name} input schema must describe an object"
    ))
}

fn prost_value(value: &prost_types::Value) -> Value {
    use prost_types::value::Kind;
    match value.kind.as_ref() {
        None | Some(Kind::NullValue(_)) => Value::Null,
        Some(Kind::NumberValue(value)) => serde_json::Number::from_f64(*value)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        Some(Kind::StringValue(value)) => Value::String(value.clone()),
        Some(Kind::BoolValue(value)) => Value::Bool(*value),
        Some(Kind::StructValue(value)) => Value::Object(
            value
                .fields
                .iter()
                .map(|(key, value)| (key.clone(), prost_value(value)))
                .collect(),
        ),
        Some(Kind::ListValue(value)) => {
            Value::Array(value.values.iter().map(prost_value).collect())
        }
    }
}

fn xml(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(content: &str) -> pb::CursorRule {
        pb::CursorRule {
            content: content.into(),
            ..Default::default()
        }
    }

    #[test]
    fn merge_local_rules_appends_and_dedupes_by_content() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("a.md"), "shared rule").unwrap();
        std::fs::write(directory.path().join("b.md"), "local only rule").unwrap();
        std::fs::write(directory.path().join("c.md"), "   \n").unwrap();

        let mut context = pb::RequestContext {
            non_file_rules: vec![rule("  shared rule  ")],
            ..Default::default()
        };
        merge_local_rules(&mut context, directory.path());

        let contents = context
            .non_file_rules
            .iter()
            .map(|rule| rule.content.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            contents,
            ["  shared rule  ", "local only rule"],
            "IDE-sent duplicate is kept once and blank local rules are skipped"
        );
    }

    #[test]
    fn merge_local_rules_survives_a_missing_directory() {
        let directory = tempfile::tempdir().unwrap();
        let mut context = pb::RequestContext::default();
        merge_local_rules(&mut context, &directory.path().join("nested/rules"));
        assert!(context.non_file_rules.is_empty());
    }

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

    #[test]
    fn compact_mode_omits_schemas_and_points_to_get_mcp_tools() {
        let context = catalog(100);
        assert_eq!(mcp_catalog_mode(&context), McpCatalogMode::Compact);

        let compact = compile_context(&context, "2026-12-04", McpCatalogMode::Compact);
        assert!(!compact.contains("<input_schema>"));
        assert!(!compact.contains("<definition_path>"));
        assert!(compact.contains("GetMcpTools"));
        assert!(compact.contains("tool_0"));

        let full = compile_context(&context, "2026-12-04", McpCatalogMode::Full);
        assert!(full.contains("<input_schema>"));
        assert!(full.contains("without calling GetMcpTools first"));
    }

    #[test]
    fn large_catalogs_compact_for_root_and_small_catalogs_stay_full() {
        let large = catalog(100);
        assert_eq!(mcp_catalog_mode(&large), McpCatalogMode::Compact);
        assert_eq!(mcp_catalog_mode(&catalog(1)), McpCatalogMode::Full);
        assert_eq!(
            mcp_catalog_mode(&pb::RequestContext::default()),
            McpCatalogMode::Full
        );

        // The client's `enabled` flag is not the switch: a catalogue that
        // exceeds the threshold must compact regardless.
        let mut unset_flag = large;
        unset_flag.mcp_meta_tool_options.as_mut().unwrap().enabled = false;
        assert_eq!(mcp_catalog_mode(&unset_flag), McpCatalogMode::Compact);
    }

    #[test]
    fn compact_catalog_stays_small_for_the_issue_scenario() {
        let context = catalog(367);
        let full = compile_context(&context, "2026-12-04", McpCatalogMode::Full);
        let compact = compile_context(&context, "2026-12-04", McpCatalogMode::Compact);
        assert!(
            crate::model::estimate_text_tokens(&full) > MCP_CATALOG_COMPACT_TOKENS,
            "367 tools must cross the compact threshold"
        );
        assert!(
            crate::model::estimate_text_tokens(&compact) < 20_000,
            "the compact catalogue must leave room in a 244.8K budget"
        );
        assert_eq!(mcp_catalog_mode(&context), McpCatalogMode::Compact);
    }

    #[test]
    fn root_catalog_with_hundreds_of_large_schemas_compacts() {
        // Issue #55: a root run carried 481 MCP tools with ~1.7M characters of
        // inline schemas (one 207-tool server alone ~1.3M), which no
        // compaction could shrink because request-context is retained.
        let big_tool = |name: &str| {
            pb::McpToolDescriptor {
            tool_name: name.into(),
            description: Some(format!("{name} first line purpose\nsecond line detail")),
            input_schema_json: Some(format!(
                "{{\"type\":\"object\",\"properties\":{{\"value\":{{\"type\":\"string\",\"description\":\"{}\"}}}}}}",
                "x".repeat(6_000)
            )),
            ..Default::default()
        }
        };
        let context = pb::RequestContext {
            mcp_meta_tool_options: Some(pb::McpMetaToolOptions {
                enabled: true,
                mcp_descriptors: vec![
                    pb::McpDescriptor {
                        server_name: "large-server".into(),
                        server_identifier: "large-server".into(),
                        tools: (0..207)
                            .map(|index| big_tool(&format!("large_{index}")))
                            .collect(),
                        ..Default::default()
                    },
                    pb::McpDescriptor {
                        server_name: "rest-server".into(),
                        server_identifier: "rest-server".into(),
                        tools: (0..274)
                            .map(|index| big_tool(&format!("rest_{index}")))
                            .collect(),
                        ..Default::default()
                    },
                ],
            }),
            ..Default::default()
        };
        assert_eq!(mcp_catalog_mode(&context), McpCatalogMode::Compact);
        let full = compile_context(&context, "2026-12-22", McpCatalogMode::Full);
        let compact = compile_context(&context, "2026-12-22", McpCatalogMode::Compact);
        assert!(
            full.len() > 1_000_000,
            "the full catalogue must reproduce the blow-up"
        );
        assert!(
            crate::model::estimate_text_tokens(&compact) < 20_000,
            "481 compact entries must fit comfortably in a 180K budget"
        );
        assert!(!compact.contains("<input_schema>"));
        assert!(compact.contains("GetMcpTools"));
        assert!(compact.contains("large_206"));
        assert!(compact.contains("rest_273"));
    }

    #[test]
    fn duplicate_rules_render_once_in_client_order() {
        let mut context = pb::RequestContext {
            rules: vec![rule("shared rule"), rule("shared rule"), rule("other rule")],
            non_file_rules: vec![rule("shared rule"), rule("  shared rule  ")],
            cloud_rule: Some("shared rule".into()),
            ..Default::default()
        };
        let text = compile_context(&context, "2026-12-22", McpCatalogMode::Full);
        assert_eq!(
            text.matches("<user_rule>\nshared rule\n</user_rule>")
                .count(),
            1
        );
        assert_eq!(
            text.matches("<user_rule>\nother rule\n</user_rule>")
                .count(),
            1
        );
        assert_eq!(text.matches("<user_rule>").count(), 2);
        let shared = text.find("shared rule").unwrap();
        let other = text.find("other rule").unwrap();
        assert!(shared < other, "unique rules keep the client's order");

        context.cloud_rule = Some("cloud rule".into());
        let with_cloud = compile_context(&context, "2026-12-22", McpCatalogMode::Full);
        assert_eq!(
            with_cloud
                .matches("<user_rule>\ncloud rule\n</user_rule>")
                .count(),
            1
        );
        assert_eq!(with_cloud.matches("<user_rule>").count(), 3);
    }
}
