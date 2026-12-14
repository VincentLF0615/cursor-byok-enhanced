//! Serves Agent Review (bugbot) sessions locally with a Magpie model.
//!
//! The client opens `StreamBugBotAgenticSSE` with a request id and then streams
//! `StreamBugBotAgenticClientMessage` appends (start, exec results). Official
//! mode forwards both to the Cursor upstream; this module handles the Magpie
//! mode selected in the bridge console.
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
        protocol::{connect, proto::aiserver::v1 as ai},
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

Rules:
- Only report issues you can point at in the diff or the provided context files.
- Do not report style preferences, naming, formatting, or speculative concerns.
- Prefer a few high-confidence findings over many weak ones.

Return ONLY a JSON object, no markdown fences, matching:
{"summary":"one sentence summary","issues":[{"title":"short title","description":"what is wrong and why it matters","severity":"high|medium|low","category":"correctness|security|performance|reliability|other","confidence":0.0,"file":"relative path","start_line":1,"end_line":1}]}
Use an empty issues array when you find nothing."#;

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
    let result = call_model(provider, &model_hash, &request_id, &start).await;
    let frame = match result {
        Ok(review) => {
            tracing::info!(
                request_id = %request_id,
                issues = review.reports.bug_reports.len(),
                summary_chars = review.summary.len(),
                "bugbot review finished"
            );
            response_frame(ai::StreamBugBotResponse {
                bug_reports: Some(review.reports),
                status: Some(status(ai::bug_bot_status::Status::Done, "Agent Review complete")),
                summary: Some(review.summary),
                num_turns: Some(1),
                ..Default::default()
            })
        }
        Err(error) => {
            tracing::warn!(request_id = %request_id, %error, "bugbot review failed");
            error_frame(&format!("Agent Review failed: {error}"))
        }
    };
    let _ = frames.send(frame);
    let _ = frames.send(connect::encode_end_stream());
}

struct Review {
    summary: String,
    reports: ai::BugReports,
}

async fn call_model(
    provider: Arc<dyn Provider>,
    model_hash: &str,
    request_id: &str,
    start: &ai::StreamBugBotRequest,
) -> Result<Review> {
    let input = render_input(start);
    let request = ModelRequest {
        prompt: PromptSpec {
            instructions: REVIEW_INSTRUCTIONS.to_owned(),
            tools: Vec::new(),
        },
        model: ModelSpec::new(model_hash.to_owned()),
        history: vec![ProjectedMessage {
            message_id: format!("bugbot:{request_id}:diff"),
            role: Role::User,
            content: ProjectedContent::Parts(vec![ContentPart::Text { text: input }]),
        }],
    };
    let invocation = ModelInvocation {
        call_id: format!("bugbot:{request_id}"),
        run_id: format!("bugbot-{request_id}"),
        conversation_id: format!("bugbot-{request_id}"),
        provider_call_index: 0,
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
    parse_review(&text)
}

/// Budget for the review input. A full 933 KB review context (252 diff files
/// plus 247 context files) reaches ~1.1M tokens and overflows the model, so
/// the diff gets most of the budget and context files fill what is left.
const MAX_INPUT_CHARS: usize = 600_000;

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
            if referenced.iter().any(|path| path.ends_with(&file.relative_workspace_path))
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

#[derive(Deserialize)]
struct ReviewOutput {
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

fn parse_review(text: &str) -> Result<Review> {
    let json = extract_json(text).ok_or_else(|| {
        crate::Error::Provider("Agent Review model returned no JSON object".into())
    })?;
    let output: ReviewOutput = serde_json::from_str(json)
        .map_err(|error| crate::Error::Provider(format!("Agent Review JSON: {error}")))?;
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
    Ok(Review {
        summary: output.summary,
        reports: ai::BugReports {
            bug_reports: reports,
        },
    })
}

/// Accepts plain JSON, fenced JSON and text with a JSON object embedded: local
/// models are less disciplined about "only JSON" than the official ones.
fn extract_json(text: &str) -> Option<&str> {
    let trimmed = text.trim();
    if let Some(stripped) = trimmed
        .strip_prefix("```json")
        .or_else(|| trimmed.strip_prefix("```"))
    {
        let end = stripped.rfind("```")?;
        let candidate = stripped[..end].trim();
        if candidate.starts_with('{') {
            return Some(candidate);
        }
    }
    let start = trimmed.find('{')?;
    let end = trimmed.rfind('}')?;
    (start <= end).then(|| trimmed[start..=end].trim())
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

fn error_frame(message: &str) -> Bytes {
    response_frame(ai::StreamBugBotResponse {
        status: Some(status(ai::bug_bot_status::Status::Error, message)),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(parse_review("no issues found").is_err());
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
    fn renders_diff_and_context() {        let start = ai::StreamBugBotRequest {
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
