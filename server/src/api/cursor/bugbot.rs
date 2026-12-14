//! Serves Agent Review (bugbot) sessions locally with a Magpie model.
//!
//! The client opens `StreamBugBotAgenticSSE` with a request id and then streams
//! `StreamBugBotAgenticClientMessage` appends (start, exec results). Official
//! mode forwards both to the Cursor upstream; this module handles the Magpie
//! mode selected in the bridge console with a small review loop: the model may
//! ask for read-only repository context (read / grep / ls), the engine asks the
//! client to execute it over the agent exec protocol, and the final round
//! returns structured bug reports.
use std::{
    collections::HashMap,
    convert::Infallible,
    sync::Arc,
    time::Duration,
};

use axum::{
    body::{to_bytes, Body},
    extract::{Extension, State},
    http::{header, HeaderValue, Request, Response, StatusCode},
};
use bytes::Bytes;
use futures_util::StreamExt;
use parking_lot::Mutex;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    cursor::{
        protocol::{
            connect,
            proto::aiserver::v1 as ai,
            proto::agent::v1 as agent,
        },
        services::bugbot::AgentReviewConfig,
        transport::TransportRegistry,
    },
    model::{
        ContentPart, ModelInvocation, ModelRequest, ModelSpec, ProjectedContent, ProjectedMessage,
        PromptSpec, Role,
    },
    provider::{ModelEvent, Provider},
    Result,
};

/// How long the SSE stream waits for the client's start message.
const START_TIMEOUT: Duration = Duration::from_secs(60);

/// Upper bound for the model output to avoid unbounded memory on a runaway
/// model; a normal review answer is far below this.
const MAX_OUTPUT_CHARS: usize = 256 * 1024;

const REVIEW_INSTRUCTIONS: &str = r#"You are a senior code reviewer. Review the provided git diff for real defects: correctness bugs, security issues, resource leaks, race conditions, broken error handling, and violations of the surrounding code's contracts.

You work in rounds and reply with exactly one JSON object per round:
- To inspect the repository (read-only): {"action":"tool","tool":"read|grep|ls","path":"relative/path","pattern":"regex","glob":"*.rs"}
  Use it only when the diff and context files are not enough. Prefer read on files that appear in the diff.
- To finish: {"action":"final","summary":"one sentence summary","issues":[{"title":"short title","description":"what is wrong and why it matters","severity":"high|medium|low","category":"correctness|security|performance|reliability|other","confidence":0.0,"file":"relative path","start_line":1,"end_line":1}]}

Rules:
- Only report issues you can point at in the diff, the context files, or a tool result.
- Do not report style preferences, naming, formatting, or speculative concerns.
- Prefer a few high-confidence findings over many weak ones.
- Use an empty issues array when you find nothing. Do not wrap the JSON in markdown fences."#;

/// Rounds of model calls (tool requests plus the final answer) before the
/// review stops with whatever it has.
const MAX_REVIEW_ROUNDS: usize = 10;
const DEFAULT_REVIEW_ROUNDS: usize = 5;
/// How long the review waits for one tool result from the client. The client
/// only sends heartbeats when it declines to run a tool, so a short window
/// keeps a review from stalling for minutes.
const EXEC_TIMEOUT: Duration = Duration::from_secs(15);
/// Tool output is fed back to the model; cap it so one huge file cannot
/// overflow the next request.
const MAX_TOOL_RESULT_CHARS: usize = 200_000;
/// Budget for the review input. A full 933 KB review context (252 diff files
/// plus 247 context files) reaches ~1.1M tokens and overflows the model, so
/// the diff gets most of the budget and context files fill what is left.
const MAX_INPUT_CHARS: usize = 600_000;

#[derive(Clone)]
pub struct BugbotRegistry {
    config: AgentReviewConfig,
    sessions: Arc<Mutex<HashMap<String, mpsc::UnboundedSender<BugbotCommand>>>>,
}

enum BugbotCommand {
    Client(Box<ai::StreamBugBotAgenticClientMessage>),
}

impl BugbotRegistry {
    pub fn new(config: AgentReviewConfig) -> Self {
        Self {
            config,
            sessions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn local(&self) -> bool {
        self.config.local()
    }

    /// Whether the append belongs to a locally served bugbot session. Official
    /// sessions never match, so their appends keep going upstream.
    pub fn deliver(&self, request_id: &str, message: ai::StreamBugBotAgenticClientMessage) -> bool {
        let sessions = self.sessions.lock();
        let Some(sender) = sessions.get(request_id) else {
            return false;
        };
        sender.send(BugbotCommand::Client(Box::new(message))).is_ok()
    }

    fn subscribe(&self, request_id: &str) -> mpsc::UnboundedReceiver<BugbotCommand> {
        let (sender, receiver) = mpsc::unbounded_channel();
        self.sessions
            .lock()
            .insert(request_id.to_owned(), sender);
        receiver
    }

    fn unsubscribe(&self, request_id: &str) {
        self.sessions.lock().remove(request_id);
    }
}

/// POST /aiserver.v1.AiService/StreamBugBotAgenticSSE
pub async fn sse_handler(
    State(registry): State<TransportRegistry>,
    Extension(bugbot): Extension<BugbotRegistry>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    if !bugbot.local() {
        return Err(crate::Error::Protocol(
            "Agent Review local mode is disabled".into(),
        ));
    }
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .map_err(|error| crate::Error::Protocol(format!("cannot read request body: {error}")))?;
    let request_id: ai::BidiRequestId = connect::decode_unary(&body)?;
    if request_id.request_id.is_empty() {
        return Err(crate::Error::Protocol(
            "bugbot request_id is required".into(),
        ));
    }
    let receiver = bugbot.subscribe(&request_id.request_id);
    // The provider routes by model hash; the console names the review model by
    // its Magpie catalogue id, so resolve it before the session starts.
    let model_hash = registry
        .store()
        .model_by_id(bugbot.config.model.trim())
        .await?
        .map(|model| model.model_hash)
        .ok_or_else(|| {
            crate::Error::Provider(format!(
                "unknown Agent Review model: {}",
                bugbot.config.model
            ))
        })?;
    tracing::info!(
        request_id = %request_id.request_id,
        model = bugbot.config.model,
        model_hash = %model_hash,
        "bugbot SSE session opened"
    );
    let stream = session_stream(
        bugbot.clone(),
        registry.provider(),
        request_id.request_id,
        model_hash,
        receiver,
    );
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response
        .headers_mut()
        .insert("connect-protocol-version", HeaderValue::from_static("1"));
    Ok(response)
}

fn session_stream(
    bugbot: BugbotRegistry,
    provider: Arc<dyn Provider>,
    request_id: String,
    model_hash: String,
    mut receiver: mpsc::UnboundedReceiver<BugbotCommand>,
) -> impl tokio_stream::Stream<Item = std::result::Result<Bytes, Infallible>> {
    let config = bugbot.config.clone();
    async_stream::stream! {
        let start = tokio::time::timeout(START_TIMEOUT, async {
            while let Some(command) = receiver.recv().await {
                let BugbotCommand::Client(message) = command;
                if let Some(
                    ai::stream_bug_bot_agentic_client_message::Message::Start(start),
                ) = message.message
                {
                    return Some(start);
                }
            }
            None
        })
        .await;
        match start {
            Ok(Some(start)) => {
                let (frames, mut output) = mpsc::unbounded_channel::<Bytes>();
                let run = run_review(
                    provider,
                    config,
                    request_id.clone(),
                    model_hash,
                    start,
                    receiver,
                    frames,
                );
                let handle = tokio::spawn(run);
                while let Some(frame) = output.recv().await {
                    yield Ok::<Bytes, Infallible>(frame);
                }
                let _ = handle.await;
            }
            Ok(None) => {
                yield Ok(error_frame("Agent Review session closed before start"));
            }
            Err(_) => {
                yield Ok(error_frame("Agent Review start timed out"));
            }
        }
        bugbot.unsubscribe(&request_id);
    }
}

async fn run_review(
    provider: Arc<dyn Provider>,
    config: AgentReviewConfig,
    request_id: String,
    model_hash: String,
    start: ai::StreamBugBotRequest,
    mut receiver: mpsc::UnboundedReceiver<BugbotCommand>,
    frames: mpsc::UnboundedSender<Bytes>,
) {
    tracing::info!(
        request_id = %request_id,
        model = %config.model,
        diff_files = start.git_diff.as_ref().map(|diff| diff.diffs.len()).unwrap_or(0),
        context_files = start.context_files.len(),
        "bugbot review started"
    );
    let _ = frames.send(response_frame(ai::StreamBugBotResponse {
        status: Some(status(ai::bug_bot_status::Status::InProgress, "Reviewing changes...")),
        ..Default::default()
    }));
    let input = render_input(&start);
    let mut history = vec![user_message(&input)];
    let requested = start
        .iterations
        .filter(|value| *value > 0)
        .map(|value| value as usize)
        .unwrap_or(DEFAULT_REVIEW_ROUNDS);
    let deep = start.deep_review.unwrap_or(false);
    let max_rounds = (if deep { requested.max(8) } else { requested }).min(MAX_REVIEW_ROUNDS);
    let mut tools_unavailable = false;
    for round in 0..max_rounds {
        let output = match call_model_once(
            provider.clone(),
            &model_hash,
            &request_id,
            round,
            history.clone(),
        )
        .await
        {
            Ok(output) => output,
            Err(error) => {
                tracing::warn!(request_id = %request_id, round, %error, "bugbot review failed");
                let _ = frames.send(error_frame(&format!("Agent Review failed: {error}")));
                let _ = frames.send(connect::encode_end_stream());
                return;
            }
        };
        let action = output.action.to_ascii_lowercase();
        if action == "tool" && !output.tool.is_empty() && !tools_unavailable {
            let tool = output.tool.to_ascii_lowercase();
            // The official service hands out UUID exec ids; the client's tool
            // executor may match on that shape when it echoes the result.
            let exec_id = uuid::Uuid::new_v4().to_string();
            let Some(exec) = exec_request(&tool, &exec_id, &output) else {
                history.push(assistant_message(&format!(
                    "Unknown tool '{}'. Use read, grep or ls.",
                    output.tool
                )));
                continue;
            };
            tracing::info!(request_id = %request_id, round, tool, "bugbot tool requested");
            if frames.send(exec_frame(round as u32 + 1, &exec_id, exec)).is_err() {
                return;
            }
            let result = wait_exec(&mut receiver, &exec_id).await;
            let missing = result == "[tool timed out]";
            history.push(assistant_message(&tool_request_text(&output)));
            history.push(user_message(&format!("Tool result:\n{result}")));
            if missing {
                // The client accepted the SSE stream but did not run the tool
                // (only heartbeats came back). Ask for the final answer instead
                // of spending another timeout on every round.
                tools_unavailable = true;
                history.push(user_message(
                    "The client could not execute the tool. Do not request tools again; return the final JSON now using the diff, context files and any earlier tool results.",
                ));
            }
            continue;
        }
        // A tool request after the client refused tool execution means the
        // model ignored the instruction; stop instead of looping without new
        // information.
        let review = if action == "tool" && !output.tool.is_empty() {
            Review {
                summary: "Agent Review finished without local tool execution: the client did not run read/grep/ls.".into(),
                reports: ai::BugReports::default(),
            }
        } else {
            final_review(output)
        };
        tracing::info!(
            request_id = %request_id,
            rounds = round + 1,
            issues = review.reports.bug_reports.len(),
            summary_chars = review.summary.len(),
            tools_unavailable,
            "bugbot review finished"
        );
        let _ = frames.send(response_frame(ai::StreamBugBotResponse {
            bug_reports: Some(review.reports),
            status: Some(status(ai::bug_bot_status::Status::Done, "Agent Review complete")),
            summary: Some(review.summary),
            num_turns: Some(round as i32 + 1),
            ..Default::default()
        }));
        let _ = frames.send(connect::encode_end_stream());
        return;
    }
    tracing::warn!(request_id = %request_id, "bugbot review reached the iteration limit");
    let _ = frames.send(response_frame(ai::StreamBugBotResponse {
        bug_reports: Some(ai::BugReports::default()),
        status: Some(status(
            ai::bug_bot_status::Status::Done,
            "Agent Review stopped at the iteration limit",
        )),
        summary: Some("Review reached the iteration limit before a final answer.".into()),
        ..Default::default()
    }));
    let _ = frames.send(connect::encode_end_stream());
}

/// Waits for the next tool result. Only one tool runs at a time, so the next
/// exec message belongs to the pending request even if the client echoes a
/// different exec id.
async fn wait_exec(receiver: &mut mpsc::UnboundedReceiver<BugbotCommand>, exec_id: &str) -> String {
    let deadline = tokio::time::Instant::now() + EXEC_TIMEOUT;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            tracing::warn!(exec_id, "bugbot tool result timed out");
            return "[tool timed out]".into();
        }
        match tokio::time::timeout(remaining, receiver.recv()).await {
            Ok(Some(BugbotCommand::Client(message))) => {
                if let Some(
                    ai::stream_bug_bot_agentic_client_message::Message::ExecClientMessage(exec),
                ) = message.message
                {
                    tracing::info!(
                        requested = exec_id,
                        echoed = %exec.exec_id,
                        "bugbot tool result received"
                    );
                    return render_exec_result(&exec);
                }
            }
            Ok(None) => return "[session closed]".into(),
            Err(_) => return "[tool timed out]".into(),
        }
    }
}

fn exec_request(
    tool: &str,
    exec_id: &str,
    output: &ActionOutput,
) -> Option<agent::exec_server_message::Message> {
    match tool {
        "read" if !output.path.is_empty() => {
            Some(agent::exec_server_message::Message::ReadArgs(agent::ReadArgs {
                path: output.path.clone(),
                tool_call_id: exec_id.into(),
                offset: None,
                limit: Some(2_000),
                encoding_hint: None,
            }))
        }
        "grep" if !output.pattern.is_empty() => {
            Some(agent::exec_server_message::Message::GrepArgs(agent::GrepArgs {
                pattern: output.pattern.clone(),
                path: Some(output.path.clone()).filter(|path| !path.is_empty()),
                glob: Some(output.glob.clone()).filter(|glob| !glob.is_empty()),
                output_mode: Some("content".into()),
                head_limit: Some(100),
                tool_call_id: exec_id.into(),
                ..Default::default()
            }))
        }
        "ls" => Some(agent::exec_server_message::Message::LsArgs(agent::LsArgs {
            path: if output.path.is_empty() {
                ".".into()
            } else {
                output.path.clone()
            },
            ignore: Vec::new(),
            tool_call_id: exec_id.into(),
            ..Default::default()
        })),
        _ => None,
    }
}

fn render_exec_result(message: &agent::ExecClientMessage) -> String {
    let text = match message.message.as_ref() {
        Some(agent::exec_client_message::Message::ReadResult(result)) => render_read(result),
        Some(agent::exec_client_message::Message::GrepResult(result)) => render_grep(result),
        Some(agent::exec_client_message::Message::LsResult(result)) => render_ls(result),
        _ => "[unsupported tool result]".to_owned(),
    };
    if text.len() > MAX_TOOL_RESULT_CHARS {
        let mut end = MAX_TOOL_RESULT_CHARS;
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}[tool result truncated]", &text[..end])
    } else {
        text
    }
}

fn render_read(result: &agent::ReadResult) -> String {
    match result.result.as_ref() {
        Some(agent::read_result::Result::Success(success)) => match success.output.as_ref() {
            Some(agent::read_success::Output::Content(content)) => content.clone(),
            Some(agent::read_success::Output::Data(data)) => {
                format!("[binary file: {} bytes]", data.len())
            }
            None if success.output_blob_id.is_some() => {
                "[file content is delivered as a blob and cannot be inlined]".into()
            }
            None => String::new(),
        },
        Some(agent::read_result::Result::Error(error)) => format!("read error: {}", error.error),
        Some(agent::read_result::Result::Rejected(rejected)) => {
            format!("read rejected: {}", rejected.reason)
        }
        Some(agent::read_result::Result::FileNotFound(missing)) => {
            format!("file not found: {}", missing.path)
        }
        Some(agent::read_result::Result::PermissionDenied(denied)) => {
            format!("permission denied: {}", denied.path)
        }
        Some(agent::read_result::Result::InvalidFile(invalid)) => {
            format!("invalid file: {} ({})", invalid.path, invalid.reason)
        }
        None => "[empty read result]".into(),
    }
}

fn render_grep(result: &agent::GrepResult) -> String {
    let success = match result.result.as_ref() {
        Some(agent::grep_result::Result::Success(success)) => success,
        Some(agent::grep_result::Result::Error(error)) => {
            return format!("grep error: {}", error.error)
        }
        None => return "[empty grep result]".into(),
    };
    let mut text = String::new();
    for (path, result) in &success.workspace_results {
        match result.result.as_ref() {
            Some(agent::grep_union_result::Result::Content(content)) => {
                for file in &content.matches {
                    for matched in &file.matches {
                        text.push_str(&format!(
                            "{}:{}: {}\n",
                            file.file, matched.line_number, matched.content
                        ));
                    }
                }
            }
            Some(agent::grep_union_result::Result::Files(files)) => {
                for file in &files.files {
                    text.push_str(&format!("{file}\n"));
                }
            }
            Some(agent::grep_union_result::Result::Count(counts)) => {
                for count in &counts.counts {
                    text.push_str(&format!("{}:{}\n", count.file, count.count));
                }
            }
            None => {
                text.push_str(&format!("{path}: [empty]\n"));
            }
        }
    }
    if success
        .workspace_results
        .values()
        .any(|result| matches!(result.result, Some(agent::grep_union_result::Result::Count(_))))
    {
        return text;
    }
    if text.is_empty() {
        "no matches".into()
    } else {
        text
    }
}

fn render_ls(result: &agent::LsResult) -> String {
    let root = match result.result.as_ref() {
        Some(agent::ls_result::Result::Success(success)) => success.directory_tree_root.as_ref(),
        Some(agent::ls_result::Result::Timeout(timeout)) => timeout.directory_tree_root.as_ref(),
        Some(agent::ls_result::Result::Error(error)) => {
            return format!("ls error: {}", error.error)
        }
        Some(agent::ls_result::Result::Rejected(rejected)) => {
            return format!("ls rejected: {}", rejected.reason)
        }
        None => None,
    };
    let Some(root) = root else {
        return "[empty ls result]".into();
    };
    let mut text = String::new();
    render_tree(root, 0, &mut text);
    text
}

fn render_tree(node: &agent::LsDirectoryTreeNode, depth: usize, text: &mut String) {
    if depth > 4 || text.len() > MAX_TOOL_RESULT_CHARS {
        return;
    }
    let indent = "  ".repeat(depth);
    text.push_str(&format!("{indent}{}/\n", node.abs_path));
    for file in &node.children_files {
        text.push_str(&format!("{indent}  {}\n", file.name));
    }
    for child in &node.children_dirs {
        render_tree(child, depth + 1, text);
    }
}

struct Review {
    summary: String,
    reports: ai::BugReports,
}

#[derive(Deserialize, Default)]
struct ActionOutput {
    #[serde(default)]
    action: String,
    #[serde(default)]
    tool: String,
    #[serde(default)]
    path: String,
    #[serde(default)]
    pattern: String,
    #[serde(default)]
    glob: String,
    #[serde(default)]
    summary: String,
    #[serde(default)]
    issues: Vec<ReviewIssue>,
}

#[derive(Deserialize)]
struct ReviewIssue {
    #[serde(default)]
    title: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    severity: String,
    #[serde(default)]
    category: String,
    #[serde(default)]
    confidence: f32,
    #[serde(default)]
    file: String,
    #[serde(default)]
    start_line: i32,
    #[serde(default)]
    end_line: i32,
}

async fn call_model_once(
    provider: Arc<dyn Provider>,
    model_hash: &str,
    request_id: &str,
    round: usize,
    history: Vec<ProjectedMessage>,
) -> Result<ActionOutput> {
    let request = ModelRequest {
        prompt: PromptSpec {
            instructions: REVIEW_INSTRUCTIONS.to_owned(),
            tools: Vec::new(),
        },
        model: ModelSpec::new(model_hash.to_owned()),
        history,
    };
    let invocation = ModelInvocation {
        call_id: format!("bugbot:{request_id}:{round}"),
        run_id: format!("bugbot-{request_id}"),
        conversation_id: format!("bugbot-{request_id}"),
        provider_call_index: round as u64,
        request,
    };
    let mut stream = provider.stream(invocation, CancellationToken::new());
    let mut text = String::new();
    while let Some(event) = stream.next().await {
        match event? {
            ModelEvent::TextDelta(delta) => {
                text.push_str(&delta);
                if text.len() > MAX_OUTPUT_CHARS {
                    return Err(crate::Error::Provider(
                        "Agent Review model output exceeded the size limit".into(),
                    ));
                }
            }
            ModelEvent::Done(_) => break,
            _ => {}
        }
    }
    parse_action(&text)
}

fn user_message(text: &str) -> ProjectedMessage {
    ProjectedMessage {
        message_id: format!("bugbot:{}", text.len() as u64),
        role: Role::User,
        content: ProjectedContent::Parts(vec![ContentPart::Text {
            text: text.to_owned(),
        }]),
    }
}

fn assistant_message(text: &str) -> ProjectedMessage {
    ProjectedMessage {
        message_id: format!("bugbot-assistant:{}", text.len() as u64),
        role: Role::Assistant,
        content: ProjectedContent::Parts(vec![ContentPart::Text {
            text: text.to_owned(),
        }]),
    }
}

fn tool_request_text(output: &ActionOutput) -> String {
    format!(
        "{{\"action\":\"tool\",\"tool\":\"{}\",\"path\":\"{}\",\"pattern\":\"{}\",\"glob\":\"{}\"}}",
        output.tool, output.path, output.pattern, output.glob
    )
}

/// Budget for the review input. A full 933 KB review context (252 diff files
/// plus 247 context files) reaches ~1.1M tokens and overflows the model, so
/// the diff gets most of the budget and context files fill what is left.
fn render_input(start: &ai::StreamBugBotRequest) -> String {
    let mut input = String::new();
    if let Some(guidelines) = start
        .user_instructions
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        input.push_str("User instructions for this review:\n");
        input.push_str(guidelines);
        input.push_str("\n\n");
    }
    let diff_budget = input.len() + MAX_INPUT_CHARS * 3 / 5;
    if let Some(diff) = &start.git_diff {
        input.push_str("Git diff:\n");
        let mut truncated = false;
        for file in &diff.diffs {
            if input.len() >= diff_budget {
                truncated = true;
                break;
            }
            input.push_str(&format!("--- {}\n+++ {}\n", file.from, file.to));
            for chunk in &file.chunks {
                let remaining = diff_budget.saturating_sub(input.len());
                if remaining == 0 {
                    truncated = true;
                    break;
                }
                push_limited(&mut input, &chunk.content, remaining);
                if !chunk.content.ends_with('\n') {
                    input.push('\n');
                }
            }
            if truncated {
                break;
            }
        }
        if truncated {
            input.push_str("[diff truncated to fit the model context]\n");
        }
        input.push('\n');
    }
    if !start.context_files.is_empty() {
        // Context files mentioned by the diff come first: they are the ones a
        // reviewer needs to judge the change.
        let referenced: Vec<&str> = start
            .git_diff
            .as_ref()
            .map(|diff| diff.diffs.iter().map(|file| file.to.as_str()).collect())
            .unwrap_or_default();
        let mut files: Vec<&ai::CodeBlock> = Vec::with_capacity(start.context_files.len());
        for file in &start.context_files {
            if referenced
                .iter()
                .any(|path| path.ends_with(&file.relative_workspace_path))
            {
                files.push(file);
            }
        }
        for file in &start.context_files {
            if !files.iter().any(|known| std::ptr::eq(*known, file)) {
                files.push(file);
            }
        }
        input.push_str("Context files:\n");
        for block in files {
            let remaining = MAX_INPUT_CHARS.saturating_sub(input.len());
            if remaining == 0 {
                input.push_str("[context truncated to fit the model context]\n");
                break;
            }
            input.push_str(&format!("=== {} ===\n", block.relative_workspace_path));
            if let Some(contents) = block
                .file_contents
                .as_deref()
                .filter(|value| !value.is_empty())
                .or_else(|| Some(block.contents.as_str()).filter(|value| !value.is_empty()))
            {
                push_limited(&mut input, contents, remaining);
                if !contents.ends_with('\n') {
                    input.push('\n');
                }
            }
        }
    }
    input
}

/// Appends as much of `text` as fits in `remaining` bytes without splitting a
/// UTF-8 character.
fn push_limited(input: &mut String, text: &str, remaining: usize) {
    if text.len() <= remaining {
        input.push_str(text);
        return;
    }
    let mut end = remaining;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    input.push_str(&text[..end]);
}

fn parse_action(text: &str) -> Result<ActionOutput> {
    // Models sometimes emit an explanation plus one or more JSON objects (or a
    // fenced block with trailing prose). Parse every balanced top-level object
    // and keep the first one that actually carries an action or a result.
    let mut fallback = None;
    for candidate in json_objects(text) {
        let Ok(output) = serde_json::from_str::<ActionOutput>(candidate) else {
            continue;
        };
        if !output.action.is_empty()
            || !output.issues.is_empty()
            || !output.summary.is_empty()
        {
            return Ok(output);
        }
        fallback.get_or_insert(output);
    }
    fallback.ok_or_else(|| {
        crate::Error::Provider("Agent Review model returned no JSON object".into())
    })
}

/// Returns every balanced top-level `{...}` object in `text`, respecting
/// string literals and escapes.
fn json_objects(text: &str) -> Vec<&str> {
    let mut objects = Vec::new();
    let mut depth = 0usize;
    let mut start = None;
    let mut in_string = false;
    let mut escaped = false;
    for (index, ch) in text.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            continue;
        }
        match ch {
            '"' => in_string = true,
            '{' => {
                if depth == 0 {
                    start = Some(index);
                }
                depth += 1;
            }
            '}' if depth > 0 => {
                depth -= 1;
                if depth == 0 {
                    if let Some(begin) = start.take() {
                        objects.push(&text[begin..=index]);
                    }
                }
            }
            _ => {}
        }
    }
    objects
}

fn final_review(output: ActionOutput) -> Review {
    let reports = output
        .issues
        .into_iter()
        .filter(|issue| !issue.title.trim().is_empty() || !issue.description.trim().is_empty())
        .enumerate()
        .map(|(index, issue)| ai::BugReport {
            id: format!("bugbot-{}", index + 1),
            title: Some(issue.title),
            description: issue.description,
            severity: Some(issue.severity).filter(|value| !value.is_empty()),
            category: Some(issue.category).filter(|value| !value.is_empty()),
            confidence: Some(issue.confidence),
            locations: if issue.file.is_empty() {
                Vec::new()
            } else {
                vec![ai::BugLocation {
                    file: issue.file,
                    start_line: issue.start_line.max(1),
                    end_line: issue.end_line.max(issue.start_line.max(1)),
                    code_lines: Vec::new(),
                }]
            },
            ..Default::default()
        })
        .collect();
    Review {
        summary: output.summary,
        reports: ai::BugReports {
            bug_reports: reports,
        },
    }
}

fn status(status: ai::bug_bot_status::Status, message: &str) -> ai::BugBotStatus {
    ai::BugBotStatus {
        status: status as i32,
        message: message.to_owned(),
        ..Default::default()
    }
}

fn response_frame(response: ai::StreamBugBotResponse) -> Bytes {
    let message = ai::StreamBugBotAgenticServerMessage {
        message: Some(
            ai::stream_bug_bot_agentic_server_message::Message::BugbotResponse(response),
        ),
    };
    connect::encode_message(&message).unwrap_or_else(|_| connect::encode_end_stream())
}

fn exec_frame(id: u32, exec_id: &str, message: agent::exec_server_message::Message) -> Bytes {
    let message = ai::StreamBugBotAgenticServerMessage {
        message: Some(
            ai::stream_bug_bot_agentic_server_message::Message::ExecServerMessage(
                agent::ExecServerMessage {
                    id,
                    exec_id: exec_id.to_owned(),
                    message: Some(message),
                    ..Default::default()
                },
            ),
        ),
    };
    connect::encode_message(&message).unwrap_or_else(|_| connect::encode_end_stream())
}

fn error_frame(message: &str) -> Bytes {
    response_frame(ai::StreamBugBotResponse {
        status: Some(status(ai::bug_bot_status::Status::Error, message)),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_review(text: &str) -> Result<Review> {
        parse_action(text).map(final_review)
    }

    #[test]
    fn parses_plain_json() {
        let review = parse_review(
            r#"{"summary":"ok","issues":[{"title":"t","description":"d","severity":"high","file":"a.rs","start_line":3,"end_line":5}]}"#,
        )
        .unwrap();
        assert_eq!(review.summary, "ok");
        assert_eq!(review.reports.bug_reports.len(), 1);
        assert_eq!(review.reports.bug_reports[0].locations[0].file, "a.rs");
    }

    #[test]
    fn parses_fenced_json_with_surrounding_text() {
        let review = parse_review(
            "Here you go:\n```json\n{\"summary\":\"s\",\"issues\":[]}\n```\nDone.",
        )
        .unwrap();
        assert_eq!(review.summary, "s");
        assert!(review.reports.bug_reports.is_empty());
    }

    #[test]
    fn rejects_text_without_json() {
        assert!(parse_action("no issues found").is_err());
    }

    #[test]
    fn parses_tool_action() {
        let output = parse_action(
            r#"{"action":"tool","tool":"read","path":"src/main.rs"}"#,
        )
        .unwrap();
        assert_eq!(output.action, "tool");
        assert_eq!(output.tool, "read");
        assert_eq!(output.path, "src/main.rs");
    }

    #[test]
    fn takes_the_first_meaningful_object_from_multiple() {
        let output = parse_action(
            "I will inspect the file.\n{\"action\":\"tool\",\"tool\":\"read\",\"path\":\"a.rs\"}\nThen I will finish.",
        )
        .unwrap();
        assert_eq!(output.action, "tool");
        assert_eq!(output.path, "a.rs");
    }

    #[test]
    fn braces_inside_strings_do_not_split_objects() {
        let objects = json_objects(r#"{"summary":"use {x}","issues":[]}"#);
        assert_eq!(objects, vec![r#"{"summary":"use {x}","issues":[]}"#]);
    }

    #[test]
    fn input_is_budgeted() {
        let file = |index: usize| ai::FileDiff {
            from: format!("a{index}.rs"),
            to: format!("b{index}.rs"),
            chunks: vec![ai::file_diff::Chunk {
                content: "x".repeat(400_000),
                ..Default::default()
            }],
            ..Default::default()
        };
        let start = ai::StreamBugBotRequest {
            git_diff: Some(ai::GitDiff {
                diffs: (0..10).map(file).collect(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let input = render_input(&start);
        assert!(
            input.len() <= MAX_INPUT_CHARS + 4096,
            "input was {} bytes",
            input.len()
        );
        assert!(input.contains("[diff truncated to fit the model context]"));
    }

    #[test]
    fn renders_diff_and_context() {
        let start = ai::StreamBugBotRequest {
            git_diff: Some(ai::GitDiff {
                diffs: vec![ai::FileDiff {
                    from: "a.rs".into(),
                    to: "b.rs".into(),
                    chunks: vec![ai::file_diff::Chunk {
                        content: "@@ -1 +1 @@\n-old\n+new\n".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }),
            context_files: vec![ai::CodeBlock {
                relative_workspace_path: "ctx.rs".into(),
                file_contents: Some("fn ctx() {}".into()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let input = render_input(&start);
        assert!(input.contains("--- a.rs"));
        assert!(input.contains("@@ -1 +1 @@"));
        assert!(input.contains("=== ctx.rs ==="));
        assert!(input.contains("fn ctx() {}"));
    }
}
