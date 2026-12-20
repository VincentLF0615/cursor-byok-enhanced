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
    time::{Duration, Instant},
};

use axum::{
    body::{to_bytes, Body},
    extract::{Extension, State},
    http::{header, HeaderValue, Request, Response, StatusCode},
};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use http_body_util::BodyExt;
use parking_lot::{Mutex, RwLock};
use prost::Message;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    cursor::{
        protocol::{
            connect::{self, END_STREAM_FLAG},
            proto::agent::v1 as agent,
            proto::aiserver::v1 as ai,
        },
        services::bugbot::{AgentReviewBudget, AgentReviewConfig},
        transport::TransportRegistry,
    },
    model::{
        estimate_text_tokens, ContentPart, ModelInvocation, ModelRequest, ModelSpec,
        ProjectedContent, ProjectedMessage, PromptSpec, Role,
    },
    provider::{ModelEvent, Provider},
    Result,
};

/// How long the SSE stream waits for the client's start message.
const START_TIMEOUT: Duration = Duration::from_secs(60);

/// Upper bound for the model output to avoid unbounded memory on a runaway
/// model; a normal review answer is far below this.
const MAX_OUTPUT_CHARS: usize = 256 * 1024;

pub const DEFAULT_REVIEW_INSTRUCTIONS: &str = r#"You are a senior code reviewer. Review the provided git diff for real defects: correctness bugs, security issues, resource leaks, race conditions, broken error handling, and violations of the surrounding code's contracts.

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
/// Tool output is fed back to the model; cap one result and the total across
/// the review so tool rounds cannot overflow the window on their own.
const MAX_TOOL_RESULT_CHARS: usize = 24_000;
const TOTAL_TOOL_RESULT_CHARS: usize = 48_000;
/// Review input budget presets live in `AgentReviewBudget`; the model window
/// can still lower the result.
const REVIEW_OUTPUT_TOKENS: u64 = 16_000;
/// Room kept for tool results across the review rounds.
const TOOL_RESULT_RESERVE_TOKENS: u64 = 16_000;
/// Files a reviewer never needs in full: lock files, generated sources,
/// vendored code and build output.
const SKIPPED_FILE_NAMES: &[&str] = &[
    "package-lock.json",
    "npm-shrinkwrap.json",
    "pnpm-lock.yaml",
    "yarn.lock",
    "bun.lockb",
    "cargo.lock",
    "go.sum",
    "poetry.lock",
    "composer.lock",
    "gemfile.lock",
];
const SKIPPED_FILE_SUFFIXES: &[&str] = &[
    ".min.js",
    ".min.css",
    ".map",
    ".snap",
    ".pb.go",
    ".lock",
    ".generated.ts",
    ".generated.rs",
];
const SKIPPED_DIRS: &[&str] = &[
    "/dist/",
    "/build/",
    "/vendor/",
    "/node_modules/",
    "/target/",
    "/coverage/",
    "/__snapshots__/",
    "/.next/",
];
/// Source extensions worth keeping when the client attached a file the diff
/// does not mention.
const SOURCE_EXTENSIONS: &[&str] = &[
    "rs", "ts", "tsx", "js", "jsx", "mjs", "cjs", "go", "py", "java", "kt", "kts", "swift", "c",
    "cc", "cpp", "h", "hpp", "cs", "rb", "php", "scala", "sh", "zsh", "bash", "sql", "proto",
    "toml", "yaml", "yml", "json", "md", "html", "css", "scss", "vue", "svelte", "dart", "ex",
    "exs", "erl", "hs", "lua", "r", "jl", "clj", "elm", "zig", "nim",
];
/// How long the engine remembers that the connected client does not execute
/// read/grep/ls. The client only sends heartbeats for exec requests, so every
/// review would otherwise spend one timeout round rediscovering that.
const TOOL_UNAVAILABLE_TTL: Duration = Duration::from_secs(3_600);
/// Longest custom review prompt the engine accepts. The console enforces a
/// smaller limit; this is the backstop for a hand-edited config file.
const MAX_INSTRUCTIONS_CHARS: usize = 32_000;
/// Lines kept around a diff hunk when a context file is sliced, and the line
/// window used for files attached without any diff hunk. A bounded window is
/// kept even when the diff fits: the diff only carries a few hunk lines, so
/// the untouched surroundings still matter to a reviewer.
const CONTEXT_WINDOW_LINES: i32 = 20;
const CONTEXT_HEAD_LINES: usize = 200;
const UNREFERENCED_CONTEXT_HEAD_LINES: usize = 120;
/// Share of the input budget the context files may use. The diff gets the
/// rest; without a cap a large diff would leave the reviewer without any
/// surrounding context.
const CONTEXT_BUDGET_PERCENT: u64 = 40;
const TOOL_UNAVAILABLE_HINT: &str = "The client could not execute the tool. Do not request tools again; return the final JSON now using the diff, context files and any earlier tool results.";

#[derive(Clone)]
pub struct BugbotRegistry {
    config: Arc<RwLock<AgentReviewConfig>>,
    sessions: Arc<Mutex<HashMap<String, mpsc::UnboundedSender<BugbotCommand>>>>,
    /// Last time a review proved that the client does not execute local tools.
    tools_unavailable_at: Arc<Mutex<Option<Instant>>>,
}

enum BugbotCommand {
    Client(Box<ai::StreamBugBotAgenticClientMessage>),
}

impl BugbotRegistry {
    pub fn new(config: AgentReviewConfig) -> Self {
        Self::with_state(Arc::new(RwLock::new(config)))
    }

    /// Shares one live config handle with the transport registry so desktop
    /// settings can switch Agent Review modes without rebuilding the router.
    pub fn with_state(config: Arc<RwLock<AgentReviewConfig>>) -> Self {
        Self {
            config,
            sessions: Arc::new(Mutex::new(HashMap::new())),
            tools_unavailable_at: Arc::new(Mutex::new(None)),
        }
    }

    pub fn config(&self) -> AgentReviewConfig {
        self.config.read().clone()
    }

    pub fn local(&self) -> bool {
        self.config().local()
    }

    /// Whether a recent review showed that the client declines tool execution.
    /// The flag expires so a client upgrade is picked up without a restart.
    fn tools_unavailable(&self) -> bool {
        self.tools_unavailable_at
            .lock()
            .is_some_and(|at| at.elapsed() < TOOL_UNAVAILABLE_TTL)
    }

    fn note_tools_unavailable(&self) {
        *self.tools_unavailable_at.lock() = Some(Instant::now());
    }

    /// Whether the append belongs to a locally served bugbot session. Official
    /// sessions never match, so their appends keep going upstream.
    pub fn deliver(&self, request_id: &str, message: ai::StreamBugBotAgenticClientMessage) -> bool {
        let sessions = self.sessions.lock();
        let Some(sender) = sessions.get(request_id) else {
            return false;
        };
        sender
            .send(BugbotCommand::Client(Box::new(message)))
            .is_ok()
    }

    fn subscribe(&self, request_id: &str) -> mpsc::UnboundedReceiver<BugbotCommand> {
        let (sender, receiver) = mpsc::unbounded_channel();
        self.sessions.lock().insert(request_id.to_owned(), sender);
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
    let (model_hash, budget) = resolve_review_model(&bugbot, &registry).await?;
    let receiver = bugbot.subscribe(&request_id.request_id);
    tracing::info!(
        request_id = %request_id.request_id,
        model = bugbot.config().model,
        model_hash = %model_hash,
        input_budget_tokens = budget.input_tokens,
        output_tokens = budget.output_tokens,
        "bugbot SSE session opened"
    );
    let stream = session_stream(
        bugbot.clone(),
        registry.provider(),
        request_id.request_id,
        model_hash,
        budget,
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

async fn resolve_review_model(
    bugbot: &BugbotRegistry,
    registry: &TransportRegistry,
) -> Result<(String, ReviewBudget)> {
    let config = bugbot.config();
    let reference = config.model.trim();
    if reference.starts_with(crate::plugin::ADAPTER_ID_PREFIX) {
        let plugins = registry.plugins().ok_or_else(|| {
            crate::Error::Provider(format!(
                "Agent Review plugin model {reference} is unavailable"
            ))
        })?;
        let descriptor = plugins.model_descriptor(reference).await?;
        let budget = review_budget(None, descriptor.max_output_tokens, config.budget);
        return Ok((reference.to_owned(), budget));
    }
    // The bridge console names a catalogue model by its model id, while the
    // desktop app selects either a built-in model hash or a plugin model id.
    // The provider routes built-in models by hash, so resolve both forms.
    let model = match registry.store().model(reference).await? {
        Some(model) => Some(model),
        None => registry.store().model_by_id(reference).await?,
    }
    .ok_or_else(|| crate::Error::Provider(format!("unknown Agent Review model: {reference}")))?;
    let budget = review_budget(
        model.context_window_tokens,
        model.max_output_tokens(),
        config.budget,
    );
    Ok((model.model_hash, budget))
}

fn header_id(headers: &axum::http::HeaderMap) -> Option<String> {
    headers
        .get("x-request-id")
        .or_else(|| headers.get("x-original-request-id"))
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

/// POST /aiserver.v1.AiService/StreamBugBotAgentic (HTTP/2 bidi).
///
/// The HTTP/2 client speaks the same session protocol as the SSE path, but
/// sends `StreamBugBotAgenticClientMessage` frames directly on the request
/// stream instead of through BidiAppend.
pub async fn bidi_handler(
    State(registry): State<TransportRegistry>,
    Extension(bugbot): Extension<BugbotRegistry>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    if !bugbot.local() {
        return Err(crate::Error::Protocol(
            "Agent Review local mode is disabled".into(),
        ));
    }
    let (parts, mut body) = request.into_parts();
    let request_id = header_id(&parts.headers).unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let compression = parts
        .headers
        .get("connect-content-encoding")
        .or_else(|| parts.headers.get("content-encoding"))
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let (model_hash, budget) = resolve_review_model(&bugbot, &registry).await?;
    let receiver = bugbot.subscribe(&request_id);
    tracing::info!(
        request_id = %request_id,
        model = bugbot.config().model,
        model_hash = %model_hash,
        input_budget_tokens = budget.input_tokens,
        output_tokens = budget.output_tokens,
        "bugbot bidi session opened"
    );
    let bugbot_task = bugbot.clone();
    let request_id_task = request_id.clone();
    tokio::spawn(async move {
        let mut pending = BytesMut::new();
        loop {
            while let Some((flags, payload)) = connect::take_frame(&mut pending) {
                if flags & END_STREAM_FLAG != 0 {
                    return;
                }
                let payload = match connect::unpack_payload(flags, payload, compression.as_deref())
                {
                    Ok(payload) => payload,
                    Err(error) => {
                        tracing::warn!(%error, request_id = %request_id_task, "bugbot bidi frame could not be unpacked");
                        continue;
                    }
                };
                match ai::StreamBugBotAgenticClientMessage::decode(payload.as_ref()) {
                    Ok(message) => {
                        bugbot_task.deliver(&request_id_task, message);
                    }
                    Err(error) => {
                        tracing::warn!(%error, request_id = %request_id_task, "bugbot bidi frame did not decode");
                    }
                }
            }
            match body.frame().await {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref() {
                        pending.extend_from_slice(data);
                    }
                }
                Some(Err(error)) => {
                    tracing::warn!(%error, request_id = %request_id_task, "bugbot bidi request body failed");
                    return;
                }
                None => return,
            }
        }
    });
    let stream = session_stream(
        bugbot.clone(),
        registry.provider(),
        request_id,
        model_hash,
        budget,
        receiver,
    );
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/connect+proto"),
    );
    response
        .headers_mut()
        .insert("connect-protocol-version", HeaderValue::from_static("1"));
    Ok(response)
}

/// POST /aiserver.v1.AiService/StreamBugBotAgenticPoll (HTTP/1.0 mode).
pub async fn poll_handler(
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
    let poll: ai::BidiPollRequest = connect::decode_unary(&body)?;
    let request_id = poll
        .request_id
        .as_ref()
        .map(|id| id.request_id.as_str())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| crate::Error::Protocol("bugbot request_id is required".into()))?
        .to_owned();
    let (model_hash, budget) = resolve_review_model(&bugbot, &registry).await?;
    let receiver = bugbot.subscribe(&request_id);
    tracing::info!(
        request_id = %request_id,
        model = bugbot.config().model,
        model_hash = %model_hash,
        input_budget_tokens = budget.input_tokens,
        output_tokens = budget.output_tokens,
        "bugbot poll session opened"
    );
    let frames = session_stream(
        bugbot.clone(),
        registry.provider(),
        request_id,
        model_hash,
        budget,
        receiver,
    );
    let stream = poll_response_stream(frames);
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/connect+proto"),
    );
    response
        .headers_mut()
        .insert("connect-protocol-version", HeaderValue::from_static("1"));
    Ok(response)
}

/// Rewraps the session's Connect server-message envelopes as the seqno-indexed
/// `BidiPollResponse` stream the HTTP/1.0 poll transport expects.
fn poll_response_stream(
    frames: impl tokio_stream::Stream<Item = std::result::Result<Bytes, Infallible>>,
) -> impl tokio_stream::Stream<Item = std::result::Result<Bytes, Infallible>> {
    async_stream::stream! {
        let mut frames = Box::pin(frames);
        let mut seqno = 0i64;
        let mut ended = false;
        while let Some(Ok(chunk)) = frames.next().await {
            let Ok(decoded) = connect::decode_frames(&chunk) else {
                continue;
            };
            for (flags, payload) in decoded {
                if flags & END_STREAM_FLAG != 0 {
                    ended = true;
                    continue;
                }
                let poll = ai::BidiPollResponse {
                    seqno,
                    data: hex::encode(&payload),
                    eof: None,
                };
                if let Ok(frame) = connect::encode_message(&poll) {
                    seqno += 1;
                    yield Ok::<Bytes, Infallible>(frame);
                }
            }
            if ended {
                break;
            }
        }
        let eof = ai::BidiPollResponse {
            seqno,
            data: String::new(),
            eof: Some(true),
        };
        if let Ok(frame) = connect::encode_message(&eof) {
            yield Ok::<Bytes, Infallible>(frame);
        }
        yield Ok::<Bytes, Infallible>(connect::encode_end_stream());
    }
}

fn session_stream(
    bugbot: BugbotRegistry,
    provider: Arc<dyn Provider>,
    request_id: String,
    model_hash: String,
    budget: ReviewBudget,
    mut receiver: mpsc::UnboundedReceiver<BugbotCommand>,
) -> impl tokio_stream::Stream<Item = std::result::Result<Bytes, Infallible>> {
    let config = bugbot.config();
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
                let run = run_review(ReviewJob {
                    provider,
                    config,
                    request_id: request_id.clone(),
                    model_hash,
                    budget,
                    start,
                    receiver,
                    frames,
                    bugbot: bugbot.clone(),
                });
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

async fn run_review(job: ReviewJob) {
    let ReviewJob {
        provider,
        config,
        request_id,
        model_hash,
        budget,
        start,
        mut receiver,
        frames,
        bugbot,
    } = job;
    tracing::info!(
        request_id = %request_id,
        model = %config.model,
        diff_files = start.git_diff.as_ref().map(|diff| diff.diffs.len()).unwrap_or(0),
        context_files = start.context_files.len(),
        input_budget_tokens = budget.input_tokens,
        output_tokens = budget.output_tokens,
        "bugbot review started"
    );
    let _ = frames.send(response_frame(ai::StreamBugBotResponse {
        status: Some(status(
            ai::bug_bot_status::Status::InProgress,
            "Reviewing changes...",
        )),
        ..Default::default()
    }));
    let started = Instant::now();
    let rendered = render_input(&start, budget.input_tokens);
    let instructions = review_instructions(&config);
    tracing::info!(
        request_id = %request_id,
        estimated_tokens = rendered.stats.estimated_tokens,
        diff_files = rendered.stats.diff_files,
        diff_included = rendered.stats.diff_included,
        diff_filtered = rendered.stats.diff_filtered,
        diff_truncated = rendered.stats.diff_truncated,
        context_included = rendered.stats.context_included,
        context_dropped = rendered.stats.context_dropped,
        "bugbot review input rendered"
    );
    let mut history = vec![user_message(&rendered.text)];
    let requested = start
        .iterations
        .filter(|value| *value > 0)
        .map(|value| value as usize)
        .unwrap_or(DEFAULT_REVIEW_ROUNDS);
    let deep = start.deep_review.unwrap_or(false);
    let max_rounds = (if deep { requested.max(8) } else { requested }).min(MAX_REVIEW_ROUNDS);
    let mut tools_unavailable = bugbot.tools_unavailable();
    // The first prompt already carries the hint when the refusal is
    // remembered, but the model still gets one explicit correction round: an
    // immediate empty report would be indistinguishable from a clean review.
    let mut final_requested = false;
    let mut tool_result_chars = 0usize;
    if tools_unavailable {
        history.push(user_message(TOOL_UNAVAILABLE_HINT));
    }
    for round in 0..max_rounds {
        let output = match call_model_once(
            provider.clone(),
            &model_hash,
            &request_id,
            round,
            budget.output_tokens,
            &instructions,
            history.clone(),
        )
        .await
        {
            Ok(output) => output,
            Err(error) => {
                tracing::warn!(request_id = %request_id, round, %error, "bugbot review failed");
                let mut report =
                    ReviewStatsReport::new(&config, &request_id, budget, &rendered.stats, started);
                report.rounds = round;
                report.status = "failed".into();
                write_review_stats(&report);
                let _ = frames.send(error_frame(&format!("Agent Review failed: {error}")));
                let _ = frames.send(connect::encode_end_stream());
                return;
            }
        };
        let action = output.action.to_ascii_lowercase();
        if action == "tool" && !output.tool.is_empty() {
            if !tools_unavailable {
                let tool = output.tool.to_ascii_lowercase();
                // The official service hands out UUID exec ids; the client's
                // tool executor may match on that shape when it echoes the
                // result.
                let exec_id = uuid::Uuid::new_v4().to_string();
                let Some(exec) = exec_request(&tool, &exec_id, &output) else {
                    history.push(assistant_message(&format!(
                        "Unknown tool '{}'. Use read, grep or ls.",
                        output.tool
                    )));
                    continue;
                };
                tracing::info!(request_id = %request_id, round, tool, "bugbot tool requested");
                if frames
                    .send(exec_frame(round as u32 + 1, &exec_id, exec))
                    .is_err()
                {
                    return;
                }
                let result = wait_exec(&mut receiver, &exec_id).await;
                // Tool results accumulate across rounds; keep the total bounded
                // so a chatty client cannot overflow the window on its own.
                let result = limit_tool_result(
                    &result,
                    TOTAL_TOOL_RESULT_CHARS.saturating_sub(tool_result_chars),
                );
                tool_result_chars = tool_result_chars.saturating_add(result.len());
                let missing = result == "[tool timed out]";
                history.push(assistant_message(&tool_request_text(&output)));
                history.push(user_message(&format!("Tool result:\n{result}")));
                if missing {
                    // The client accepted the SSE stream but did not run the
                    // tool (only heartbeats came back). Ask for the final
                    // answer instead of spending another timeout on every
                    // round, and remember it for the next reviews.
                    tools_unavailable = true;
                    final_requested = true;
                    bugbot.note_tools_unavailable();
                    history.push(user_message(TOOL_UNAVAILABLE_HINT));
                }
                continue;
            }
            if !final_requested {
                // The client is known to decline tools but this session has
                // not asked for a final answer yet; do it once.
                history.push(assistant_message(&tool_request_text(&output)));
                history.push(user_message(TOOL_UNAVAILABLE_HINT));
                final_requested = true;
                continue;
            }
        }
        // A tool request after the client refused tool execution means the
        // model ignored the instruction; stop instead of looping without new
        // information.
        let forced_stop = action == "tool" && !output.tool.is_empty();
        let review = if forced_stop {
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
        let mut report =
            ReviewStatsReport::new(&config, &request_id, budget, &rendered.stats, started);
        report.rounds = round + 1;
        report.issues = review.reports.bug_reports.len();
        report.tools_unavailable = tools_unavailable;
        report.status = if forced_stop {
            "incomplete".into()
        } else {
            "done".into()
        };
        write_review_stats(&report);
        let _ = frames.send(response_frame(ai::StreamBugBotResponse {
            bug_reports: Some(review.reports),
            status: Some(status(
                ai::bug_bot_status::Status::Done,
                "Agent Review complete",
            )),
            summary: Some(review.summary),
            num_turns: Some(round as i32 + 1),
            ..Default::default()
        }));
        let _ = frames.send(connect::encode_end_stream());
        return;
    }
    tracing::warn!(request_id = %request_id, "bugbot review reached the iteration limit");
    let mut report = ReviewStatsReport::new(&config, &request_id, budget, &rendered.stats, started);
    report.rounds = max_rounds;
    report.tools_unavailable = tools_unavailable;
    report.status = "iteration_limit".into();
    write_review_stats(&report);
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
        "read" if !output.path.is_empty() => Some(agent::exec_server_message::Message::ReadArgs(
            agent::ReadArgs {
                path: output.path.clone(),
                tool_call_id: exec_id.into(),
                offset: None,
                limit: Some(2_000),
                encoding_hint: None,
            },
        )),
        "grep" if !output.pattern.is_empty() => Some(
            agent::exec_server_message::Message::GrepArgs(agent::GrepArgs {
                pattern: output.pattern.clone(),
                path: Some(output.path.clone()).filter(|path| !path.is_empty()),
                glob: Some(output.glob.clone()).filter(|glob| !glob.is_empty()),
                output_mode: Some("content".into()),
                head_limit: Some(100),
                tool_call_id: exec_id.into(),
                ..Default::default()
            }),
        ),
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

/// Caps a tool result so the accumulated tool output of a review stays inside
/// its reserve. Keeps UTF-8 boundaries intact.
fn limit_tool_result(text: &str, remaining: usize) -> String {
    if remaining == 0 {
        return "[tool result budget exhausted]".into();
    }
    if text.len() <= remaining {
        return text.to_owned();
    }
    let mut end = remaining;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}[tool result truncated]", &text[..end])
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
    if success.workspace_results.values().any(|result| {
        matches!(
            result.result,
            Some(agent::grep_union_result::Result::Count(_))
        )
    }) {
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
    output_tokens: u64,
    instructions: &str,
    history: Vec<ProjectedMessage>,
) -> Result<ActionOutput> {
    let request = ModelRequest {
        prompt: PromptSpec {
            instructions: instructions.to_owned(),
            tools: Vec::new(),
        },
        model: {
            // Send the same output reservation the budget was computed from,
            // otherwise the provider's default (65K) can make input + output
            // exceed a small window.
            let mut model = ModelSpec::new(model_hash.to_owned());
            model.max_output_tokens = Some(output_tokens);
            model
        },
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

/// The console may ship a custom prompt; an empty value keeps the built-in
/// one. The result is capped so a hand-edited config cannot flood the model.
fn review_instructions(config: &AgentReviewConfig) -> String {
    let text = if config.instructions.trim().is_empty() {
        DEFAULT_REVIEW_INSTRUCTIONS
    } else {
        config.instructions.trim()
    };
    limit_instructions(text)
}

/// Caps a custom review prompt without splitting a UTF-8 character.
fn limit_instructions(text: &str) -> String {
    if text.len() <= MAX_INSTRUCTIONS_CHARS {
        return text.to_owned();
    }
    let mut end = MAX_INSTRUCTIONS_CHARS;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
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

/// Result of assembling the review prompt.
struct RenderedInput {
    text: String,
    stats: RenderStats,
}

/// What the renderer kept and dropped, so a large review can be explained
/// from the logs instead of guessed at.
#[derive(Default)]
struct RenderStats {
    diff_files: usize,
    diff_included: usize,
    diff_filtered: usize,
    diff_truncated: usize,
    context_included: usize,
    context_dropped: usize,
    estimated_tokens: u64,
}

/// Token-metered output buffer. The shared estimator is approximate, so the
/// budget is a target and the byte ceiling below stays as a hard backstop.
struct TokenBudget {
    limit: u64,
    used: u64,
}

impl TokenBudget {
    fn new(limit: u64) -> Self {
        Self { limit, used: 0 }
    }

    fn remaining(&self) -> u64 {
        self.limit.saturating_sub(self.used)
    }

    fn push(&mut self, out: &mut String, text: &str) {
        out.push_str(text);
        self.used = self.used.saturating_add(estimate_text_tokens(text));
    }

    /// Appends the longest prefix that still fits. Returns whether the whole
    /// text was written.
    fn push_limited(&mut self, out: &mut String, text: &str) -> bool {
        let remaining = self.remaining();
        if remaining == 0 {
            return false;
        }
        if estimate_text_tokens(text) <= remaining {
            self.push(out, text);
            return true;
        }
        let mut low = 0usize;
        let mut high = text.len();
        while low < high {
            let mid = low + (high - low).div_ceil(2);
            let mut end = mid;
            while end > 0 && !text.is_char_boundary(end) {
                end -= 1;
            }
            if end <= low {
                break;
            }
            if estimate_text_tokens(&text[..end]) <= remaining {
                low = end;
            } else {
                high = end - 1;
            }
        }
        if low > 0 {
            self.used = self.used.saturating_add(estimate_text_tokens(&text[..low]));
            out.push_str(&text[..low]);
        }
        false
    }
}

/// A context file with the diff ranges that mention it, if any, and how much
/// that file changed. Files with larger changes are sliced first.
struct ContextCandidate<'a> {
    block: &'a ai::CodeBlock,
    path: String,
    ranges: Option<Vec<(i32, i32)>>,
    weight: i64,
}

/// Everything one local review needs. Grouped so the spawn site reads as one
/// job instead of a nine-argument call.
struct ReviewJob {
    provider: Arc<dyn Provider>,
    config: AgentReviewConfig,
    request_id: String,
    model_hash: String,
    budget: ReviewBudget,
    start: ai::StreamBugBotRequest,
    receiver: mpsc::UnboundedReceiver<BugbotCommand>,
    frames: mpsc::UnboundedSender<Bytes>,
    bugbot: BugbotRegistry,
}

/// Last review summary, written atomically after every review. The console
/// does not render it, but the file is the first place to look when a review
/// looks too thin or too expensive.
#[derive(serde::Serialize)]
struct ReviewStatsReport {
    updated_at: String,
    request_id: String,
    model: String,
    mode: String,
    budget: String,
    input_budget_tokens: u64,
    output_tokens: u64,
    estimated_tokens: u64,
    diff_files: usize,
    diff_included: usize,
    diff_filtered: usize,
    diff_truncated: usize,
    context_included: usize,
    context_dropped: usize,
    rounds: usize,
    issues: usize,
    tools_unavailable: bool,
    duration_ms: u64,
    status: String,
}

impl ReviewStatsReport {
    fn new(
        config: &AgentReviewConfig,
        request_id: &str,
        budget: ReviewBudget,
        stats: &RenderStats,
        started: Instant,
    ) -> Self {
        Self {
            updated_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            request_id: request_id.to_owned(),
            model: config.model.clone(),
            mode: config.mode.as_str().to_owned(),
            budget: config.budget.as_str().to_owned(),
            input_budget_tokens: budget.input_tokens,
            output_tokens: budget.output_tokens,
            estimated_tokens: stats.estimated_tokens,
            diff_files: stats.diff_files,
            diff_included: stats.diff_included,
            diff_filtered: stats.diff_filtered,
            diff_truncated: stats.diff_truncated,
            context_included: stats.context_included,
            context_dropped: stats.context_dropped,
            rounds: 0,
            issues: 0,
            tools_unavailable: false,
            duration_ms: started.elapsed().as_millis() as u64,
            status: "running".into(),
        }
    }
}

/// Writes the report next to `bridge.db`. Failure is best-effort: a missing
/// stats file must never fail the review itself.
fn write_review_stats(report: &ReviewStatsReport) {
    // 轻量模式不落任何诊断文件。
    if crate::config::lite_mode() {
        return;
    }
    let Ok(dir) = crate::config::managed_data_dir() else {
        return;
    };
    let path = dir.join("agent-review-stats.json");
    let tmp = dir.join(format!(
        "agent-review-stats.json.{}.tmp",
        std::process::id()
    ));
    let Ok(json) = serde_json::to_vec_pretty(report) else {
        return;
    };
    if std::fs::write(&tmp, json).is_ok() {
        let _ = std::fs::rename(&tmp, &path);
    }
}

/// Token split for one review: what the prompt may use and what the answer may
/// generate. The provider receives the same output value as `max_tokens`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ReviewBudget {
    input_tokens: u64,
    output_tokens: u64,
}

/// Picks the budget for one review. The model window is the real constraint:
/// keep room for the answer and for tool results, then apply a safety margin
/// because the estimator under-counts code tokens. Small windows shrink both
/// reservations so the review still runs instead of degrading to an empty
/// prompt. The configured preset caps the input; models without a configured
/// window fall back to 200K.
fn review_budget(
    window_tokens: Option<u64>,
    max_output_tokens: Option<u64>,
    preset: AgentReviewBudget,
) -> ReviewBudget {
    let window = window_tokens.filter(|value| *value > 0).unwrap_or(200_000);
    let output = max_output_tokens
        .unwrap_or(REVIEW_OUTPUT_TOKENS)
        .min(REVIEW_OUTPUT_TOKENS)
        .min(window / 4)
        .max(1_024);
    let reserve = TOOL_RESULT_RESERVE_TOKENS.min(window / 8);
    let usable = window.saturating_sub(output).saturating_sub(reserve);
    let input_tokens = (usable.saturating_mul(4) / 5)
        .min(preset.input_ceiling())
        .min(usable);
    ReviewBudget {
        input_tokens,
        output_tokens: output,
    }
}

/// Assembles the review prompt: user instructions, then the diff ordered by
/// change size, then context files referenced by the diff. Everything is
/// bounded by the token budget, and files that a reviewer does not need in
/// full (lock files, generated sources, vendored code) are skipped.
fn render_input(start: &ai::StreamBugBotRequest, budget_tokens: u64) -> RenderedInput {
    let mut stats = RenderStats::default();
    let mut budget = TokenBudget::new(budget_tokens);
    let mut input = String::new();

    if let Some(guidelines) = start
        .user_instructions
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        budget.push(&mut input, "User instructions for this review:\n");
        budget.push_limited(&mut input, guidelines);
        budget.push(&mut input, "\n\n");
    }

    let mut diff_ranges: HashMap<String, Vec<(i32, i32)>> = HashMap::new();
    let mut diff_weights: HashMap<String, i64> = HashMap::new();

    if let Some(diff) = &start.git_diff {
        let mut files: Vec<&ai::FileDiff> = Vec::new();
        for file in &diff.diffs {
            stats.diff_files += 1;
            let path = normalize_path(&file.to);
            if path.is_empty() || skipped_path(&path) {
                stats.diff_filtered += 1;
                continue;
            }
            let weight = i64::from(file.added.max(0)) + i64::from(file.removed.max(0));
            diff_weights.insert(path.clone(), weight);
            for chunk in &file.chunks {
                // A pure deletion has no new-side lines; anchor its window on
                // the old-side position so the removed code still gets
                // surrounding context.
                if chunk.new_lines > 0 || chunk.old_lines > 0 {
                    let anchor = if chunk.new_lines > 0 {
                        chunk.new_start
                    } else {
                        chunk.old_start
                    };
                    diff_ranges
                        .entry(path.clone())
                        .or_default()
                        .push((anchor.max(1), chunk.new_lines.max(1)));
                }
            }
            files.push(file);
        }
        // Biggest changes first: under a bounded budget they carry the most
        // review value; smaller files fill whatever remains.
        files.sort_by_key(|file| {
            std::cmp::Reverse(i64::from(file.added.max(0)) + i64::from(file.removed.max(0)))
        });
        budget.push(&mut input, "Git diff:\n");
        // Keep a share for the context files the diff references; without it a
        // large diff consumes the whole budget and every context file is
        // dropped.
        let diff_limit = if start.context_files.is_empty() {
            budget_tokens
        } else {
            budget_tokens.saturating_mul(3) / 4
        };
        let file_count = files.len().max(1) as u64;
        let per_file = (diff_limit / file_count * 2)
            .clamp(4_000, (diff_limit / 4).max(4_000))
            .min(diff_limit);
        for file in files {
            if budget.used >= diff_limit || budget.remaining() < 1_000 {
                stats.diff_truncated += 1;
                continue;
            }
            let allowance = per_file.min(budget.remaining());
            let complete = append_diff_file(&mut input, &mut budget, file, allowance);
            stats.diff_included += 1;
            if !complete {
                stats.diff_truncated += 1;
            }
        }
        if stats.diff_truncated > 0 {
            budget.push(
                &mut input,
                "[some diff files were omitted or truncated to fit the model context]\n",
            );
        }
        budget.push(&mut input, "\n");
    }

    if !start.context_files.is_empty() {
        // Context files get their own share of the budget. The diff only
        // carries hunk lines, so the untouched surroundings still matter even
        // when the whole diff fits.
        let context_limit = budget_tokens.saturating_mul(CONTEXT_BUDGET_PERCENT) / 100;
        let context_start = budget.used;
        let mut candidates: Vec<ContextCandidate<'_>> = start
            .context_files
            .iter()
            .map(|block| {
                let path = normalize_path(&block.relative_workspace_path);
                let ranges = ranges_for(&diff_ranges, &path).cloned();
                let weight = weight_for(&diff_weights, &path);
                ContextCandidate {
                    block,
                    path,
                    ranges,
                    weight,
                }
            })
            .collect();
        // Files the diff touches first; within each group the largest change
        // gets the budget first so a few big edits are not drowned out by many
        // tiny ones.
        candidates.sort_by(|a, b| {
            a.ranges
                .is_none()
                .cmp(&b.ranges.is_none())
                .then_with(|| b.weight.cmp(&a.weight))
        });
        budget.push(&mut input, "Context files:\n");
        for candidate in candidates {
            let ContextCandidate {
                block,
                path,
                ranges,
                ..
            } = candidate;
            if path.is_empty() || skipped_path(&path) {
                stats.context_dropped += 1;
                continue;
            }
            if ranges.is_none() && !is_source_path(&path) {
                stats.context_dropped += 1;
                continue;
            }
            let context_used = budget.used.saturating_sub(context_start);
            if context_used >= context_limit || budget.remaining() < 256 {
                stats.context_dropped += 1;
                continue;
            }
            let allowance = 4_000
                .min(context_limit.saturating_sub(context_used))
                .min(budget.remaining());
            append_context_file(&mut input, &mut budget, block, ranges.as_deref(), allowance);
            stats.context_included += 1;
        }
    }

    stats.estimated_tokens = budget.used;
    RenderedInput { text: input, stats }
}

/// Appends one diff file within `allowance` tokens. Returns whether the whole
/// file fit; a file that did not fit keeps its head and is marked truncated.
fn append_diff_file(
    input: &mut String,
    budget: &mut TokenBudget,
    file: &ai::FileDiff,
    allowance: u64,
) -> bool {
    let start = budget.used;
    budget.push(input, &format!("--- {}\n+++ {}\n", file.from, file.to));
    let mut complete = true;
    for chunk in &file.chunks {
        let used = budget.used.saturating_sub(start);
        if used >= allowance {
            complete = false;
            break;
        }
        let chunk_allowance = allowance.saturating_sub(used);
        if estimate_text_tokens(&chunk.content) <= chunk_allowance {
            budget.push(input, &chunk.content);
            if !chunk.content.ends_with('\n') {
                budget.push(input, "\n");
            }
            continue;
        }
        // One hunk is larger than the file allowance: keep its head, which
        // carries the @@ range, and stop inside this file.
        let mut head = String::new();
        let mut head_tokens = 0u64;
        for line in chunk.content.lines() {
            let cost = estimate_text_tokens(line).saturating_add(1);
            if head_tokens + cost > chunk_allowance {
                break;
            }
            head.push_str(line);
            head.push('\n');
            head_tokens += cost;
        }
        if !head.is_empty() {
            budget.push(input, &head);
        }
        budget.push(input, "[... hunk truncated ...]\n");
        complete = false;
        break;
    }
    complete
}

/// Appends one context file. Files referenced by the diff are sliced to the
/// lines around the hunks; the rest keep their head. This beats cutting a file
/// at an arbitrary byte offset, which usually drops the interesting part.
fn append_context_file(
    input: &mut String,
    budget: &mut TokenBudget,
    block: &ai::CodeBlock,
    ranges: Option<&[(i32, i32)]>,
    allowance: u64,
) {
    budget.push(
        input,
        &format!("=== {} ===\n", block.relative_workspace_path),
    );
    let Some(contents) = block
        .file_contents
        .as_deref()
        .filter(|value| !value.is_empty())
        .or_else(|| Some(block.contents.as_str()).filter(|value| !value.is_empty()))
    else {
        budget.push(input, "[empty file]\n");
        return;
    };
    let lines: Vec<&str> = contents.lines().collect();
    let total = lines.len();
    let start = budget.used;
    let mut windows = ranges
        .filter(|ranges| !ranges.is_empty())
        .map(|ranges| context_windows(ranges, total))
        .unwrap_or_default();
    if windows.is_empty() {
        let head = if ranges.is_some() {
            CONTEXT_HEAD_LINES
        } else {
            UNREFERENCED_CONTEXT_HEAD_LINES
        };
        if total > 0 {
            windows.push((1, total.min(head)));
        }
    }
    for (index, (from, to)) in windows.iter().enumerate() {
        if index > 0 {
            budget.push(input, "...\n");
        }
        budget.push(input, &format!("[lines {from}-{to} of {total}]\n"));
        for number in *from..=*to {
            let used = budget.used.saturating_sub(start);
            let line = lines[number - 1];
            let cost = estimate_text_tokens(line).saturating_add(1);
            if used + cost > allowance {
                budget.push(
                    input,
                    &format!("[... {} lines omitted ...]\n", to - number + 1),
                );
                return;
            }
            budget.push(input, line);
            budget.push(input, "\n");
        }
    }
}

/// Merges the windows around diff hunks into a small list of line ranges,
/// clamped to the file size.
fn context_windows(ranges: &[(i32, i32)], total: usize) -> Vec<(usize, usize)> {
    let mut spans: Vec<(usize, usize)> = ranges
        .iter()
        .filter_map(|(start, count)| {
            if *count <= 0 || total == 0 {
                return None;
            }
            let from = (*start as i64 - CONTEXT_WINDOW_LINES as i64).max(1) as usize;
            let to = (*start as i64 + *count as i64 + CONTEXT_WINDOW_LINES as i64)
                .min(total as i64)
                .max(1) as usize;
            (from <= to).then_some((from, to))
        })
        .collect();
    spans.sort_unstable();
    let mut merged: Vec<(usize, usize)> = Vec::new();
    for (from, to) in spans {
        if let Some((_, last_to)) = merged.last_mut() {
            if from <= last_to.saturating_add(1) {
                *last_to = (*last_to).max(to);
                continue;
            }
        }
        merged.push((from, to));
    }
    merged
}

fn normalize_path(path: &str) -> String {
    let path = path.trim();
    let path = path.strip_prefix("./").unwrap_or(path);
    let path = path
        .strip_prefix("a/")
        .or_else(|| path.strip_prefix("b/"))
        .unwrap_or(path);
    path.to_owned()
}

fn skipped_path(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    let name = lower.rsplit('/').next().unwrap_or(lower.as_str());
    if SKIPPED_FILE_NAMES.contains(&name) {
        return true;
    }
    if SKIPPED_FILE_SUFFIXES
        .iter()
        .any(|suffix| name.ends_with(suffix))
    {
        return true;
    }
    // Paths are workspace-relative, so a root-level `dist/foo.js` has no
    // leading slash; normalize both sides before matching directory names.
    let anchored = format!("/{lower}");
    SKIPPED_DIRS.iter().any(|dir| anchored.contains(dir))
}

/// Whether two workspace paths name the same file. Relative paths must match
/// exactly: `Cargo.toml` and `server/Cargo.toml` are different files. Only an
/// absolute path may be shortened to a workspace-relative one.
fn path_matches(known: &str, path: &str) -> bool {
    if known.is_empty() || path.is_empty() {
        return false;
    }
    if known == path {
        return true;
    }
    let shortened = |full: &str, relative: &str| {
        full.starts_with('/')
            && full
                .strip_suffix(relative)
                .is_some_and(|prefix| prefix.ends_with('/'))
    };
    shortened(known, path) || shortened(path, known)
}

fn is_source_path(path: &str) -> bool {
    let extension = path.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    SOURCE_EXTENSIONS.contains(&extension.as_str())
}

fn ranges_for<'a>(
    diff_ranges: &'a HashMap<String, Vec<(i32, i32)>>,
    path: &str,
) -> Option<&'a Vec<(i32, i32)>> {
    if let Some(ranges) = diff_ranges.get(path) {
        return Some(ranges);
    }
    diff_ranges
        .iter()
        .find(|(known, _)| path_matches(known, path))
        .map(|(_, ranges)| ranges)
}

fn weight_for(weights: &HashMap<String, i64>, path: &str) -> i64 {
    if let Some(weight) = weights.get(path) {
        return *weight;
    }
    weights
        .iter()
        .find(|(known, _)| path_matches(known, path))
        .map(|(_, weight)| *weight)
        .unwrap_or(0)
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
        if !output.action.is_empty() || !output.issues.is_empty() || !output.summary.is_empty() {
            return Ok(output);
        }
        fallback.get_or_insert(output);
    }
    fallback
        .ok_or_else(|| crate::Error::Provider("Agent Review model returned no JSON object".into()))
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
        message: Some(ai::stream_bug_bot_agentic_server_message::Message::BugbotResponse(response)),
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
        let review =
            parse_review("Here you go:\n```json\n{\"summary\":\"s\",\"issues\":[]}\n```\nDone.")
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
        let output =
            parse_action(r#"{"action":"tool","tool":"read","path":"src/main.rs"}"#).unwrap();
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
            added: 10_000,
            removed: 10_000,
            ..Default::default()
        };
        let start = ai::StreamBugBotRequest {
            git_diff: Some(ai::GitDiff {
                diffs: (0..10).map(file).collect(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let rendered = render_input(&start, 20_000);
        assert!(
            rendered.stats.estimated_tokens <= 20_000,
            "input was {} tokens",
            rendered.stats.estimated_tokens
        );
        assert!(rendered.text.contains("hunk truncated"));
        assert!(rendered.stats.diff_truncated > 0);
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
                        new_start: 1,
                        new_lines: 1,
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
        let rendered = render_input(&start, 100_000);
        assert!(rendered.text.contains("--- a.rs"));
        assert!(rendered.text.contains("@@ -1 +1 @@"));
        assert!(rendered.text.contains("=== ctx.rs ==="));
        assert!(rendered.text.contains("fn ctx() {}"));
    }

    #[test]
    fn skips_lock_and_generated_files() {
        let start = ai::StreamBugBotRequest {
            git_diff: Some(ai::GitDiff {
                diffs: vec![
                    ai::FileDiff {
                        from: "a/package-lock.json".into(),
                        to: "b/package-lock.json".into(),
                        chunks: vec![ai::file_diff::Chunk {
                            content: "+huge lock diff\n".into(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                    ai::FileDiff {
                        from: "a/app.min.js".into(),
                        to: "b/app.min.js".into(),
                        chunks: vec![ai::file_diff::Chunk {
                            content: "+minified\n".into(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                    ai::FileDiff {
                        from: "a/main.rs".into(),
                        to: "b/main.rs".into(),
                        chunks: vec![ai::file_diff::Chunk {
                            content: "+fn main() {}\n".into(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            ..Default::default()
        };
        let rendered = render_input(&start, 100_000);
        assert!(!rendered.text.contains("package-lock.json"));
        assert!(!rendered.text.contains("app.min.js"));
        assert!(rendered.text.contains("main.rs"));
        assert_eq!(rendered.stats.diff_filtered, 2);
    }

    #[test]
    fn context_is_sliced_even_when_the_diff_is_complete() {
        let start = ai::StreamBugBotRequest {
            git_diff: Some(ai::GitDiff {
                diffs: vec![ai::FileDiff {
                    from: "a/src/main.rs".into(),
                    to: "b/src/main.rs".into(),
                    chunks: vec![ai::file_diff::Chunk {
                        content: "@@ -1 +1 @@\n-old\n+new\n".into(),
                        new_start: 1,
                        new_lines: 1,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }),
            context_files: vec![ai::CodeBlock {
                relative_workspace_path: "src/main.rs".into(),
                file_contents: Some("full file contents".into()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let rendered = render_input(&start, 100_000);
        // The diff only carries the hunk, so the context window is kept even
        // though the whole diff fit.
        assert!(rendered.text.contains("full file contents"));
        assert!(rendered.text.contains("[lines 1-1 of 1]"));
        assert_eq!(rendered.stats.context_included, 1);
    }

    #[test]
    fn context_window_follows_the_diff_hunks() {
        let contents = (1..=400)
            .map(|line| format!("line {line}"))
            .collect::<Vec<_>>()
            .join("\n");
        let start = ai::StreamBugBotRequest {
            git_diff: Some(ai::GitDiff {
                diffs: vec![ai::FileDiff {
                    from: "a/src/lib.rs".into(),
                    to: "b/src/lib.rs".into(),
                    chunks: vec![ai::file_diff::Chunk {
                        // Large enough that the diff itself is truncated, so
                        // the context slice is exercised independently.
                        content: format!("@@ -200 +200 @@\n{}\n", "x".repeat(120_000)),
                        new_start: 200,
                        new_lines: 1,
                        ..Default::default()
                    }],
                    added: 1,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            context_files: vec![ai::CodeBlock {
                relative_workspace_path: "src/lib.rs".into(),
                file_contents: Some(contents),
                ..Default::default()
            }],
            ..Default::default()
        };
        let rendered = render_input(&start, 100_000);
        assert!(rendered.text.contains("[lines 180-221 of 400]"));
        assert!(rendered.text.contains("line 200"));
        assert!(!rendered.text.contains("line 1\n"));
        assert!(!rendered.text.contains("line 400"));
    }

    #[test]
    fn biggest_diff_files_come_first() {
        let file = |name: &str, added: i32| ai::FileDiff {
            from: format!("a/{name}"),
            to: format!("b/{name}"),
            chunks: vec![ai::file_diff::Chunk {
                content: format!("+{name}\n"),
                ..Default::default()
            }],
            added,
            ..Default::default()
        };
        let start = ai::StreamBugBotRequest {
            git_diff: Some(ai::GitDiff {
                diffs: vec![file("small.rs", 1), file("large.rs", 100)],
                ..Default::default()
            }),
            ..Default::default()
        };
        let rendered = render_input(&start, 100_000);
        assert!(rendered.text.find("large.rs").unwrap() < rendered.text.find("small.rs").unwrap());
    }

    #[test]
    fn review_budget_is_window_aware() {
        let standard = AgentReviewBudget::Standard;
        assert_eq!(
            review_budget(Some(200_000), None, standard),
            ReviewBudget {
                input_tokens: AgentReviewBudget::Standard.input_ceiling(),
                output_tokens: REVIEW_OUTPUT_TOKENS,
            }
        );
        assert_eq!(
            review_budget(Some(128_000), None, standard),
            ReviewBudget {
                input_tokens: 76_800,
                output_tokens: REVIEW_OUTPUT_TOKENS,
            }
        );
        // A small window shrinks the output and tool reservations instead of
        // leaving no room for the review input.
        assert_eq!(
            review_budget(Some(32_000), Some(16_000), standard),
            ReviewBudget {
                input_tokens: 16_000,
                output_tokens: 8_000,
            }
        );
    }

    #[test]
    fn review_budget_honours_the_preset() {
        // Economy caps the input well below the window.
        assert_eq!(
            review_budget(Some(1_000_000), None, AgentReviewBudget::Economy),
            ReviewBudget {
                input_tokens: AgentReviewBudget::Economy.input_ceiling(),
                output_tokens: REVIEW_OUTPUT_TOKENS,
            }
        );
        // Deep only reaches its ceiling when the window is large enough.
        assert_eq!(
            review_budget(None, None, AgentReviewBudget::Deep),
            ReviewBudget {
                input_tokens: 134_400,
                output_tokens: REVIEW_OUTPUT_TOKENS,
            }
        );
    }

    #[test]
    fn pure_deletion_still_opens_a_context_window() {
        let contents = (1..=400)
            .map(|line| format!("line {line}"))
            .collect::<Vec<_>>()
            .join("\n");
        let start = ai::StreamBugBotRequest {
            git_diff: Some(ai::GitDiff {
                diffs: vec![ai::FileDiff {
                    from: "a/src/lib.rs".into(),
                    to: "b/src/lib.rs".into(),
                    chunks: vec![ai::file_diff::Chunk {
                        content: format!("@@ -200,1 +200,0 @@\n-{}\n", "x".repeat(120_000)),
                        old_start: 200,
                        old_lines: 1,
                        new_start: 200,
                        new_lines: 0,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }),
            context_files: vec![ai::CodeBlock {
                relative_workspace_path: "src/lib.rs".into(),
                file_contents: Some(contents),
                ..Default::default()
            }],
            ..Default::default()
        };
        let rendered = render_input(&start, 100_000);
        assert!(rendered.text.contains("[lines 180-221 of 400]"));
    }

    #[test]
    fn root_level_build_directories_are_skipped() {
        let start = ai::StreamBugBotRequest {
            git_diff: Some(ai::GitDiff {
                diffs: vec![ai::FileDiff {
                    from: "a/dist/bundle.js".into(),
                    to: "b/dist/bundle.js".into(),
                    chunks: vec![ai::file_diff::Chunk {
                        content: "+bundle\n".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        };
        let rendered = render_input(&start, 100_000);
        assert!(!rendered.text.contains("bundle.js"));
        assert_eq!(rendered.stats.diff_filtered, 1);
    }

    #[test]
    fn path_matching_stops_at_separators() {
        assert!(path_matches("src/main.rs", "src/main.rs"));
        assert!(path_matches("/Users/me/repo/src/main.rs", "src/main.rs"));
        assert!(!path_matches("Cargo.toml", "server/Cargo.toml"));
        assert!(!path_matches("main.rs", "src/main.rs"));
        assert!(!path_matches("", "src/main.rs"));
    }

    #[test]
    fn tool_results_stay_within_the_total_reserve() {
        assert_eq!(limit_tool_result("short", 10), "short");
        assert_eq!(
            limit_tool_result("0123456789", 0),
            "[tool result budget exhausted]"
        );
        let capped = limit_tool_result("0123456789", 4);
        assert!(capped.starts_with("0123"));
        assert!(capped.ends_with("[tool result truncated]"));
    }

    #[test]
    fn custom_review_instructions_override_the_default() {
        let config = AgentReviewConfig {
            instructions: "  custom prompt  ".into(),
            ..Default::default()
        };
        assert_eq!(review_instructions(&config), "custom prompt");
        assert_eq!(
            review_instructions(&AgentReviewConfig::default()),
            DEFAULT_REVIEW_INSTRUCTIONS
        );
        let config = AgentReviewConfig {
            instructions: "x".repeat(MAX_INSTRUCTIONS_CHARS + 100),
            ..Default::default()
        };
        assert_eq!(review_instructions(&config).len(), MAX_INSTRUCTIONS_CHARS);
    }
}

#[cfg(test)]
mod protocol_tests {
    use super::*;

    #[tokio::test]
    async fn poll_response_stream_rewraps_connect_messages_as_seqno_polls() {
        let message = ai::StreamBugBotAgenticServerMessage {
            message: Some(
                ai::stream_bug_bot_agentic_server_message::Message::BugbotResponse(
                    ai::StreamBugBotResponse {
                        summary: Some("review done".into()),
                        ..Default::default()
                    },
                ),
            ),
        };
        let frame = connect::encode_message(&message).unwrap();
        let frames = futures_util::stream::iter(vec![Ok::<Bytes, Infallible>(frame)]);
        let stream = poll_response_stream(frames);
        let chunks: Vec<Bytes> = stream
            .filter_map(|item| async move { item.ok() })
            .collect()
            .await;
        assert_eq!(chunks.len(), 3, "message + eof + end stream");
        let (flags, payload) = connect::decode_frames(&chunks[0]).unwrap().pop().unwrap();
        assert_eq!(flags, 0);
        let poll = ai::BidiPollResponse::decode(payload).unwrap();
        assert_eq!(poll.seqno, 0);
        assert_ne!(poll.eof, Some(true));
        let decoded = ai::StreamBugBotAgenticServerMessage::decode(
            hex::decode(&poll.data).unwrap().as_slice(),
        )
        .unwrap();
        assert_eq!(decoded, message);

        let (_, payload) = connect::decode_frames(&chunks[1]).unwrap().pop().unwrap();
        let eof = ai::BidiPollResponse::decode(payload).unwrap();
        assert_eq!(eof.seqno, 1);
        assert_eq!(eof.eof, Some(true));
        let (flags, _) = connect::decode_frames(&chunks[2]).unwrap().pop().unwrap();
        assert_eq!(flags, END_STREAM_FLAG);
    }
}
