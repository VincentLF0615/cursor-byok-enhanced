//! Maps conversation IDs to active conversation runtimes.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::sync::{mpsc, Mutex, Notify};

use crate::{
    cursor::{
        prompting::PromptCompiler, protocol::proto::agent::v1 as pb, transport::TransportHandle,
    },
    model::{ConversationId, ModelSpec, RunId, SubagentKind, SubagentModelOverride},
    provider::Provider,
    run::{CommandResult, RunHandle},
    search::WebCache,
    store::Store,
};

use super::{CompiledMessages, MessageDelivery, PendingMessages, TransportCommand};

/// How long an accepted or claimed completion keeps blocking identical
/// resends / concurrent duplicates.
const BACKGROUND_COMPLETION_RETRY_WINDOW: Duration = Duration::from_secs(5 * 60);

fn background_completion_key(conversation_id: &str, tool_call_id: &str) -> String {
    format!("{conversation_id}\u{0}{tool_call_id}")
}

/// Per-item validity of a background task completion notification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CompletionVerdict {
    /// Originating generation is still live (or finished normally).
    Valid,
    /// Originating generation was cancelled or superseded; consume only.
    Stale,
    /// Progress / reparenting notice, never wakes the model on its own.
    ProgressOnly,
    /// This tool call notification was already accepted.
    Duplicate,
    /// No tool-round record exists for the tool call id (legacy/client shape).
    UnknownOrigin,
}

impl CompletionVerdict {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Valid => "valid",
            Self::Stale => "stale",
            Self::ProgressOnly => "progress_only",
            Self::Duplicate => "duplicate",
            Self::UnknownOrigin => "unknown_origin",
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CompletionItemVerdict {
    pub tool_call_id: String,
    pub reason: i32,
    pub verdict: CompletionVerdict,
    pub origin_conversation_id: Option<String>,
    pub origin_run_id: Option<String>,
    pub origin_run_status: Option<String>,
    pub origin_cursor_request_id: Option<String>,
    pub origin_created_at_ms: Option<i64>,
}

/// Result of evaluating one `BackgroundTaskCompletionAction` batch. The
/// filtered `action` keeps only items allowed to execute (valid finished
/// items plus informational entries); `None` means the whole batch must be
/// consumed and acknowledged without starting a model turn.
#[derive(Clone, Debug)]
pub(crate) struct BackgroundCompletionPlan {
    pub action: Option<pb::BackgroundTaskCompletionAction>,
    pub stale_ids: Vec<String>,
    pub duplicate_ids: Vec<String>,
    pub unknown_ids: Vec<String>,
    pub valid_ids: Vec<String>,
    pub progress_count: usize,
    pub required_origins: Vec<RunId>,
}

#[derive(Clone)]
pub struct ConversationRegistry {
    inner: Arc<RegistryInner>,
}

#[derive(Clone)]
pub(crate) struct ConversationDependencies {
    pub store: Store,
    pub provider: Arc<dyn Provider>,
    pub compiler: PromptCompiler,
    pub web_cache: WebCache,
    /// 本地 rules 服务的 md 存储目录;编译请求上下文时合并其中的规则。
    pub local_rules_dir: Option<std::path::PathBuf>,
    pub auto_review: crate::cursor::services::auto_review::AutoReviewState,
}

/// How many recent request model snapshots are kept for subagent runs that
/// inherit their parent's selected model parameters.
const REQUEST_MODEL_CAPACITY: usize = 256;

/// How many recent request/run aliases are kept per conversation lookup. The
/// mapping survives the transport closing so a late action can still be
/// attributed to its conversation and redirected to the active run.
const REQUEST_CONVERSATION_CAPACITY: usize = 1024;

/// The resolved model and Task model overrides of one Cursor request. A Task
/// subagent run references its parent request but resolves its own model to a
/// bare id, so this snapshot restores the selected reasoning effort, fast flag
/// and context window (from the override that matches the subagent's model, or
/// from the parent when the models are the same).
#[derive(Clone)]
pub(crate) struct RequestModelSnapshot {
    pub model: ModelSpec,
    pub subagent_overrides: Vec<(SubagentKind, SubagentModelOverride)>,
}

/// How many conversations keep a sanitized copy of their last prepared
/// request. A follow-up that arrives after the previous run is gone can start
/// a new generation from this template instead of being dropped.
const CONVERSATION_REQUEST_CAPACITY: usize = 128;

struct ConversationRequests {
    requests: HashMap<ConversationId, pb::AgentRunRequest>,
    order: VecDeque<ConversationId>,
}

impl ConversationRequests {
    fn new() -> Self {
        Self {
            requests: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn remember(&mut self, conversation_id: &ConversationId, request: pb::AgentRunRequest) {
        if !self.requests.contains_key(conversation_id) {
            self.order.push_back(conversation_id.clone());
        }
        self.requests.insert(conversation_id.clone(), request);
        while self.requests.len() > CONVERSATION_REQUEST_CAPACITY {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if &oldest != conversation_id {
                self.requests.remove(&oldest);
            }
        }
    }
}

struct RequestModels {
    models: HashMap<String, RequestModelSnapshot>,
    order: VecDeque<String>,
}

impl RequestModels {
    fn new() -> Self {
        Self {
            models: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn remember(&mut self, request_id: &str, snapshot: RequestModelSnapshot) {
        if !self.models.contains_key(request_id) {
            self.order.push_back(request_id.to_owned());
        }
        self.models.insert(request_id.to_owned(), snapshot);
        while self.models.len() > REQUEST_MODEL_CAPACITY {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if oldest != request_id {
                self.models.remove(&oldest);
            }
        }
    }
}

struct RequestConversations {
    conversations: HashMap<String, ConversationId>,
    order: VecDeque<String>,
}

impl RequestConversations {
    fn new() -> Self {
        Self {
            conversations: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn remember(&mut self, alias: &str, conversation_id: &ConversationId) {
        if !self.conversations.contains_key(alias) {
            self.order.push_back(alias.to_owned());
        }
        self.conversations
            .insert(alias.to_owned(), conversation_id.clone());
        while self.conversations.len() > REQUEST_CONVERSATION_CAPACITY {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if oldest != alias {
                self.conversations.remove(&oldest);
            }
        }
    }
}

struct RegistryInner {
    current: Mutex<HashMap<ConversationId, ActiveRun>>,
    pending: Mutex<HashMap<ConversationId, PendingMessages>>,
    /// Parent Cursor request id -> subagent ids that are still running in the
    /// background. A parent transport keeps its continuation window open while
    /// this set is non-empty so the bridge can wake it when a subagent ends.
    background_subagents: Mutex<HashMap<String, HashSet<String>>>,
    /// Live conversations by Cursor request id. A finished subagent uses the
    /// parent request id from its headers to find the transport to wake.
    transports: Mutex<HashMap<String, TransportHandle>>,
    /// Background completions already queued for a conversation, keyed by
    /// conversation and tool call id. Recorded only after the notification was
    /// accepted, so a rejected batch never blocks the corrected retry.
    background_completions: Mutex<HashMap<String, Instant>>,
    /// In-flight claims for background completions currently preparing a
    /// generation. Prevents two concurrent identical completion frames from
    /// both starting a model turn; released if the attempt aborts.
    background_claims: Mutex<HashMap<String, Instant>>,
    /// Serializes generation invalidation with the validate-and-activate step
    /// of a background completion wake-up.
    generation_gate: Mutex<()>,
    /// Runs that were cancelled or superseded; background completions that
    /// originated from them must be consumed without executing. Backed by the
    /// `invalidated_generations` table across restarts.
    invalidated_generations: Mutex<HashSet<RunId>>,
    /// Request id -> resolved model. Cursor resolves a Task subagent's model
    /// to the bare parent model id, so the subagent request carries no
    /// reasoning effort, fast flag or context. The parent request's model
    /// selection is kept here for the subagent to inherit.
    request_models: Mutex<RequestModels>,
    /// Request id / run id -> conversation id. Late ConversationActions can
    /// arrive on a transport that no longer owns the conversation (or whose
    /// previous request already finished); this mapping lets the runtime find
    /// the conversation's current owner instead of dropping the action.
    request_conversations: Mutex<RequestConversations>,
    /// Conversation id -> sanitized copy of the last prepared RunRequest.
    conversation_requests: Mutex<ConversationRequests>,
    changed: Notify,
    pub dependencies: ConversationDependencies,
}

#[derive(Clone)]
struct ActiveRun {
    run_id: RunId,
    transport: TransportHandle,
    handle: RunHandle,
}

impl ConversationRegistry {
    pub fn new(
        store: Store,
        provider: Arc<dyn Provider>,
        compiler: PromptCompiler,
        web_cache: WebCache,
        local_rules_dir: Option<std::path::PathBuf>,
        auto_review: crate::cursor::services::auto_review::AutoReviewState,
    ) -> Self {
        Self {
            inner: Arc::new(RegistryInner {
                current: Mutex::new(HashMap::new()),
                pending: Mutex::new(HashMap::new()),
                background_subagents: Mutex::new(HashMap::new()),
                transports: Mutex::new(HashMap::new()),
                background_completions: Mutex::new(HashMap::new()),
                background_claims: Mutex::new(HashMap::new()),
                generation_gate: Mutex::new(()),
                invalidated_generations: Mutex::new(HashSet::new()),
                request_models: Mutex::new(RequestModels::new()),
                request_conversations: Mutex::new(RequestConversations::new()),
                conversation_requests: Mutex::new(ConversationRequests::new()),
                changed: Notify::new(),
                dependencies: ConversationDependencies {
                    store,
                    provider,
                    compiler,
                    web_cache,
                    local_rules_dir,
                    auto_review,
                },
            }),
        }
    }

    pub(crate) fn dependencies(&self) -> &ConversationDependencies {
        &self.inner.dependencies
    }

    /// Records a subagent that the client is running in the background for the
    /// given parent request. The parent transport then keeps waiting for the
    /// completion instead of closing its stream after the idle timeout.
    pub(crate) async fn mark_background_subagent(&self, parent_request_id: &str, agent_id: &str) {
        self.inner
            .background_subagents
            .lock()
            .await
            .entry(parent_request_id.to_owned())
            .or_default()
            .insert(agent_id.to_owned());
    }

    pub(crate) async fn clear_background_subagent(&self, parent_request_id: &str, agent_id: &str) {
        let mut all = self.inner.background_subagents.lock().await;
        if let Some(agents) = all.get_mut(parent_request_id) {
            agents.remove(agent_id);
            if agents.is_empty() {
                all.remove(parent_request_id);
            }
        }
    }

    /// Kept for the server-push wake-up path: registering background
    /// subagents still feeds `is_background_subagent`, but the parent turn no
    /// longer stays open waiting for a pushed completion.
    #[allow(dead_code)]
    pub(crate) async fn has_background_subagents(&self, parent_request_id: &str) -> bool {
        self.inner
            .background_subagents
            .lock()
            .await
            .get(parent_request_id)
            .is_some_and(|agents| !agents.is_empty())
    }

    /// Only subagents that were actually parked in the background may wake the
    /// parent. Synchronous subagents (forced or client-chosen) never register,
    /// so their completion must not produce a second parent turn.
    pub(crate) async fn is_background_subagent(
        &self,
        parent_request_id: &str,
        agent_id: &str,
    ) -> bool {
        self.inner
            .background_subagents
            .lock()
            .await
            .get(parent_request_id)
            .is_some_and(|agents| agents.contains(agent_id))
    }

    pub(crate) async fn register_transport(&self, handle: TransportHandle) {
        self.inner
            .transports
            .lock()
            .await
            .insert(handle.request_id().to_owned(), handle);
    }

    /// Keeps the model a Cursor request resolved to so its Task subagent runs
    /// (which reference this request as their parent) can inherit the
    /// selected reasoning effort, fast flag and context window.
    pub(crate) async fn remember_request_model(
        &self,
        request_id: &str,
        snapshot: RequestModelSnapshot,
    ) {
        self.inner
            .request_models
            .lock()
            .await
            .remember(request_id, snapshot);
    }

    pub(crate) async fn request_model_snapshot(
        &self,
        request_id: &str,
    ) -> Option<RequestModelSnapshot> {
        self.inner
            .request_models
            .lock()
            .await
            .models
            .get(request_id)
            .cloned()
    }

    pub(crate) async fn unregister_transport(&self, request_id: &str) {
        self.inner.transports.lock().await.remove(request_id);
    }

    pub(crate) async fn transport(&self, request_id: &str) -> Option<TransportHandle> {
        self.inner.transports.lock().await.get(request_id).cloned()
    }

    /// Keeps a request id or run id alias associated with its conversation so
    /// late actions and queued follow-ups can be routed even after the
    /// original transport closed.
    pub(crate) async fn remember_request_conversation(
        &self,
        alias: &str,
        conversation_id: &ConversationId,
    ) {
        if alias.is_empty() {
            return;
        }
        self.inner
            .request_conversations
            .lock()
            .await
            .remember(alias, conversation_id);
    }

    pub(crate) async fn conversation_for_request(
        &self,
        request_id: &str,
    ) -> Option<ConversationId> {
        if request_id.is_empty() {
            return None;
        }
        if let Some(conversation) = self
            .inner
            .request_conversations
            .lock()
            .await
            .conversations
            .get(request_id)
            .cloned()
        {
            return Some(conversation);
        }
        let transports = self.inner.transports.lock().await;
        transports
            .get(request_id)
            .and_then(|handle| handle.conversation_id())
            .map(ConversationId::new)
    }

    /// Keeps a sanitized copy (no conversation state, no prefetched blobs) of
    /// the last prepared request for a conversation so a follow-up action that
    /// arrives after the previous run is gone can still start a generation.
    pub(crate) async fn remember_conversation_request(
        &self,
        conversation_id: &ConversationId,
        request: pb::AgentRunRequest,
    ) {
        self.inner
            .conversation_requests
            .lock()
            .await
            .remember(conversation_id, request);
    }

    pub(crate) async fn conversation_request(
        &self,
        conversation_id: &ConversationId,
    ) -> Option<pb::AgentRunRequest> {
        self.inner
            .conversation_requests
            .lock()
            .await
            .requests
            .get(conversation_id)
            .cloned()
    }

    pub(crate) async fn has_pending(&self, conversation_id: &ConversationId) -> bool {
        self.inner
            .pending
            .lock()
            .await
            .get(conversation_id)
            .is_some_and(|pending| !pending.is_empty())
    }

    pub(crate) async fn active_transport(
        &self,
        conversation_id: &ConversationId,
    ) -> Option<TransportHandle> {
        self.inner
            .current
            .lock()
            .await
            .get(conversation_id)
            .map(|active| active.transport.clone())
    }

    pub(crate) fn bind_transport(
        &self,
        handle: TransportHandle,
        receiver: mpsc::Receiver<TransportCommand>,
    ) {
        super::ConversationRuntime::spawn(self.clone(), handle, receiver);
    }

    /// Activates `run_id` as the conversation's run unless one of
    /// `required_origins` was invalidated concurrently (for example the
    /// generation that dispatched a background task was cancelled while the
    /// completion notification was still being prepared). Returns `false`
    /// when activation must be skipped without starting a model turn.
    pub(crate) async fn activate(
        &self,
        conversation_id: ConversationId,
        run_id: RunId,
        transport: TransportHandle,
        handle: RunHandle,
        required_origins: &[RunId],
    ) -> bool {
        let request_id = transport.request_id().to_owned();
        let previous_invalidated = {
            let _gate = self.inner.generation_gate.lock().await;
            for origin in required_origins {
                if self.is_generation_invalidated_locked(origin).await {
                    tracing::info!(
                        conversation_id = %conversation_id,
                        run_id = %run_id,
                        origin_run_id = %origin,
                        origin_invalidated = true,
                        request_id,
                        "skipping activation; background completion origin was invalidated"
                    );
                    return false;
                }
            }
            let previous = self.inner.current.lock().await.insert(
                conversation_id.clone(),
                ActiveRun {
                    run_id: run_id.clone(),
                    transport,
                    handle,
                },
            );
            let mut previous_invalidated = None;
            if let Some(previous) = previous.filter(|previous| previous.run_id != run_id) {
                let previous_request_id = previous.transport.request_id().to_owned();
                tracing::info!(
                    conversation_id = %conversation_id,
                    run_id = %run_id,
                    request_id,
                    previous_run_id = %previous.run_id,
                    previous_request_id,
                    "cancelling previous active run for conversation"
                );
                self.inner
                    .invalidated_generations
                    .lock()
                    .await
                    .insert(previous.run_id.clone());
                previous.handle.cancel();
                previous_invalidated = Some((previous.run_id, previous_request_id));
            }
            previous_invalidated
        };
        if let Some((previous_run_id, previous_request_id)) = previous_invalidated {
            self.persist_generation_invalidation(
                &previous_run_id,
                "superseded_by_activation",
                Some(conversation_id.as_str()),
                Some(&previous_request_id),
            )
            .await;
        }
        true
    }

    async fn is_generation_invalidated_locked(&self, run_id: &RunId) -> bool {
        if self
            .inner
            .invalidated_generations
            .lock()
            .await
            .contains(run_id)
        {
            return true;
        }
        match self
            .inner
            .dependencies
            .store
            .is_generation_invalidated(run_id)
            .await
        {
            Ok(true) => {
                self.inner
                    .invalidated_generations
                    .lock()
                    .await
                    .insert(run_id.clone());
                true
            }
            Ok(false) => false,
            Err(error) => {
                tracing::warn!(
                    run_id = %run_id,
                    %error,
                    "failed to load invalidated generation marker"
                );
                false
            }
        }
    }

    pub(crate) async fn is_generation_invalidated(&self, run_id: &RunId) -> bool {
        self.is_generation_invalidated_locked(run_id).await
    }

    async fn persist_generation_invalidation(
        &self,
        run_id: &RunId,
        reason: &str,
        conversation_id: Option<&str>,
        request_id: Option<&str>,
    ) {
        if let Err(error) = self
            .inner
            .dependencies
            .store
            .mark_generation_invalidated(run_id, reason)
            .await
        {
            tracing::warn!(
                run_id = %run_id,
                %error,
                "failed to persist invalidated generation marker"
            );
        }
        tracing::info!(
            run_id = %run_id,
            reason,
            conversation_id = conversation_id.unwrap_or(""),
            request_id = request_id.unwrap_or(""),
            "generation invalidated for background completions"
        );
    }

    /// Marks `run_id` as cancelled/superseded. Background completions that
    /// originated from this generation are consumed without executing.
    pub(crate) async fn invalidate_generation(
        &self,
        run_id: &RunId,
        reason: &str,
        conversation_id: Option<&str>,
        request_id: Option<&str>,
    ) {
        let inserted = {
            let _gate = self.inner.generation_gate.lock().await;
            self.inner
                .invalidated_generations
                .lock()
                .await
                .insert(run_id.clone())
        };
        if inserted {
            self.persist_generation_invalidation(run_id, reason, conversation_id, request_id)
                .await;
        }
    }

    pub(crate) async fn background_completion_origins_valid(&self, origins: &[RunId]) -> bool {
        for origin in origins {
            if self.is_generation_invalidated(origin).await {
                return false;
            }
        }
        true
    }

    async fn tool_call_origins_for(&self, call_id: &str) -> Vec<crate::store::ToolCallOrigin> {
        match self
            .inner
            .dependencies
            .store
            .tool_call_origins(call_id)
            .await
        {
            Ok(origins) => origins,
            Err(error) => {
                tracing::warn!(
                    tool_call_id = call_id,
                    %error,
                    "failed to look up tool call origin"
                );
                Vec::new()
            }
        }
    }

    /// Evaluates a background task completion batch item by item against its
    /// originating generation. `dedup_conversation` is the id used for the
    /// accepted/duplicate map; `strict_conversation` is the request's
    /// conversation id when it carried one (a mismatch with the tool call's
    /// origin marks the item stale).
    pub(crate) async fn evaluate_background_completion(
        &self,
        request_id: &str,
        dedup_conversation: &str,
        strict_conversation: Option<&str>,
        action: &pb::BackgroundTaskCompletionAction,
    ) -> BackgroundCompletionPlan {
        let mut kept = Vec::new();
        let mut items = Vec::new();
        let mut stale_ids = Vec::new();
        let mut duplicate_ids = Vec::new();
        let mut unknown_ids = Vec::new();
        let mut valid_ids = Vec::new();
        let mut required_origins: Vec<RunId> = Vec::new();
        let mut progress_count = 0usize;
        let mut executable = false;

        for completion in &action.completions {
            let reason = pb::BackgroundTaskCompletionReason::try_from(completion.reason);
            let tool_call_id = completion
                .tool_call_id
                .clone()
                .filter(|id| !id.is_empty())
                .unwrap_or_default();
            if matches!(reason, Ok(pb::BackgroundTaskCompletionReason::TaskFinished))
                && tool_call_id.is_empty()
            {
                // Malformed finished item: keep it so later validation reports
                // the protocol error instead of silently acknowledging it.
                kept.push(completion.clone());
                items.push(CompletionItemVerdict {
                    tool_call_id,
                    reason: completion.reason,
                    verdict: CompletionVerdict::UnknownOrigin,
                    origin_conversation_id: None,
                    origin_run_id: None,
                    origin_run_status: None,
                    origin_cursor_request_id: None,
                    origin_created_at_ms: None,
                });
                executable = true;
                continue;
            }
            if !matches!(reason, Ok(pb::BackgroundTaskCompletionReason::TaskFinished)) {
                progress_count += 1;
                kept.push(completion.clone());
                items.push(CompletionItemVerdict {
                    tool_call_id,
                    reason: completion.reason,
                    verdict: CompletionVerdict::ProgressOnly,
                    origin_conversation_id: None,
                    origin_run_id: None,
                    origin_run_status: None,
                    origin_cursor_request_id: None,
                    origin_created_at_ms: None,
                });
                continue;
            }

            let already_accepted = self
                .background_completion_accepted(dedup_conversation, &tool_call_id)
                .await;
            let origins = self.tool_call_origins_for(&tool_call_id).await;
            let matched_origin = match strict_conversation.filter(|id| !id.is_empty()) {
                Some(conversation) => origins
                    .iter()
                    .find(|origin| origin.conversation_id == conversation)
                    .cloned(),
                None => origins.first().cloned(),
            };
            let conversation_mismatch = strict_conversation
                .filter(|id| !id.is_empty())
                .is_some_and(|conversation| {
                    !origins.is_empty()
                        && !origins
                            .iter()
                            .any(|origin| origin.conversation_id == conversation)
                });
            let origin = matched_origin.or_else(|| origins.first().cloned());

            let mut verdict = if already_accepted {
                CompletionVerdict::Duplicate
            } else if conversation_mismatch {
                CompletionVerdict::Stale
            } else if let Some(origin) = origin.as_ref() {
                if self
                    .is_generation_invalidated(&RunId::new(origin.run_id.clone()))
                    .await
                {
                    CompletionVerdict::Stale
                } else {
                    CompletionVerdict::Valid
                }
            } else {
                CompletionVerdict::UnknownOrigin
            };
            if conversation_mismatch && already_accepted {
                verdict = CompletionVerdict::Duplicate;
            }

            items.push(CompletionItemVerdict {
                tool_call_id: tool_call_id.clone(),
                reason: completion.reason,
                verdict,
                origin_conversation_id: origin.as_ref().map(|value| value.conversation_id.clone()),
                origin_run_id: origin.as_ref().map(|value| value.run_id.clone()),
                origin_run_status: origin.as_ref().map(|value| value.run_status.clone()),
                origin_cursor_request_id: origin
                    .as_ref()
                    .and_then(|value| value.cursor_request_id.clone()),
                origin_created_at_ms: origin.as_ref().map(|value| value.created_at_ms),
            });

            match verdict {
                CompletionVerdict::Duplicate => {
                    duplicate_ids.push(tool_call_id);
                }
                CompletionVerdict::Stale => {
                    stale_ids.push(tool_call_id);
                }
                CompletionVerdict::Valid => {
                    valid_ids.push(tool_call_id);
                    executable = true;
                    kept.push(completion.clone());
                    if let Some(origin) = origin.as_ref() {
                        let run_id = RunId::new(origin.run_id.clone());
                        if !required_origins.contains(&run_id) {
                            required_origins.push(run_id);
                        }
                    }
                }
                CompletionVerdict::UnknownOrigin => {
                    unknown_ids.push(tool_call_id);
                    executable = true;
                    kept.push(completion.clone());
                }
                CompletionVerdict::ProgressOnly => {}
            }
        }

        for item in &items {
            tracing::info!(
                request_id,
                conversation_id = dedup_conversation,
                strict_conversation = strict_conversation.unwrap_or(""),
                tool_call_id = %item.tool_call_id,
                reason = item.reason,
                verdict = item.verdict.as_str(),
                origin_conversation_id = item.origin_conversation_id.as_deref().unwrap_or(""),
                origin_run_id = item.origin_run_id.as_deref().unwrap_or(""),
                origin_run_status = item.origin_run_status.as_deref().unwrap_or(""),
                origin_cursor_request_id = item.origin_cursor_request_id.as_deref().unwrap_or(""),
                origin_created_at_ms = item.origin_created_at_ms.unwrap_or_default(),
                "background completion item verdict"
            );
        }
        tracing::info!(
            request_id,
            conversation_id = dedup_conversation,
            batch_size = action.completions.len(),
            valid = valid_ids.len(),
            stale = stale_ids.len(),
            duplicate = duplicate_ids.len(),
            unknown_origin = unknown_ids.len(),
            progress_only = progress_count,
            executable,
            "background completion evaluated"
        );

        BackgroundCompletionPlan {
            action: executable.then_some(pb::BackgroundTaskCompletionAction { completions: kept }),
            stale_ids,
            duplicate_ids,
            unknown_ids,
            valid_ids,
            progress_count,
            required_origins,
        }
    }

    /// Marks stale/duplicate finished completions as consumed (deduplicated)
    /// without allowing execution. Returns the ids that were newly recorded.
    pub(crate) async fn consume_background_completions(
        &self,
        conversation_id: &str,
        tool_call_ids: &[String],
    ) -> Vec<String> {
        let mut consumed = Vec::new();
        for tool_call_id in tool_call_ids {
            if !self
                .background_completion_accepted(conversation_id, tool_call_id)
                .await
            {
                self.mark_background_completion(conversation_id, tool_call_id)
                    .await;
                consumed.push(tool_call_id.clone());
            }
        }
        consumed
    }

    /// Reserves the given finished completions for this generation. Returns
    /// `false` if any id was already accepted or is being claimed by another
    /// concurrent completion request.
    pub(crate) async fn claim_background_completions(
        &self,
        conversation_id: &str,
        tool_call_ids: &[String],
    ) -> bool {
        if tool_call_ids.is_empty() {
            return true;
        }
        let now = Instant::now();
        let mut claims = self.inner.background_claims.lock().await;
        claims.retain(|_, at| now.duration_since(*at) < BACKGROUND_COMPLETION_RETRY_WINDOW);
        let accepted = self.inner.background_completions.lock().await;
        for tool_call_id in tool_call_ids {
            let key = background_completion_key(conversation_id, tool_call_id);
            if accepted.contains_key(&key) || claims.contains_key(&key) {
                return false;
            }
        }
        drop(accepted);
        for tool_call_id in tool_call_ids {
            claims.insert(
                background_completion_key(conversation_id, tool_call_id),
                now,
            );
        }
        true
    }

    pub(crate) async fn release_background_completions(
        &self,
        conversation_id: &str,
        tool_call_ids: &[String],
    ) {
        let mut claims = self.inner.background_claims.lock().await;
        for tool_call_id in tool_call_ids {
            claims.remove(&background_completion_key(conversation_id, tool_call_id));
        }
    }

    pub async fn deliver(
        &self,
        conversation_id: &ConversationId,
        compiled: CompiledMessages,
    ) -> CommandResult {
        if compiled.delivery == MessageDelivery::Ignore {
            return CommandResult::Applied;
        }
        let active = self
            .inner
            .current
            .lock()
            .await
            .get(conversation_id)
            .cloned();
        let Some(active) = active else {
            tracing::info!(
                conversation_id = %conversation_id,
                event_id = %compiled.event_id,
                delivery = ?compiled.delivery,
                messages = compiled.messages.len(),
                "conversation has no active run; queueing message for next generation"
            );
            self.inner
                .pending
                .lock()
                .await
                .entry(conversation_id.clone())
                .or_default()
                .push(compiled);
            return CommandResult::RunEnded;
        };
        if compiled
            .target_run_id
            .as_ref()
            .is_some_and(|target| target != &active.run_id)
        {
            tracing::warn!(
                conversation_id = %conversation_id,
                active_run_id = %active.run_id,
                request_id = active.transport.request_id(),
                event_id = %compiled.event_id,
                target_run_id = ?compiled.target_run_id,
                "message delivery target does not match the active run"
            );
            return CommandResult::StaleTarget;
        }
        let event_id = compiled.event_id.clone();
        let delivery = compiled.delivery;
        let message_count = compiled.messages.len();
        let pending = compiled.clone();
        let result = match compiled.delivery {
            MessageDelivery::Ignore => CommandResult::Applied,
            MessageDelivery::InsertMessages => {
                active
                    .handle
                    .insert_messages(compiled.event_id, compiled.messages)
                    .await
            }
            MessageDelivery::BreakMessages => {
                active
                    .handle
                    .break_messages(compiled.event_id, compiled.messages, compiled.interrupted)
                    .await
            }
        };
        if matches!(result, CommandResult::RunClosing | CommandResult::RunEnded) {
            tracing::info!(
                conversation_id = %conversation_id,
                active_run_id = %active.run_id,
                request_id = active.transport.request_id(),
                %event_id,
                ?delivery,
                ?result,
                "active run is closing; queueing message for next generation"
            );
            self.inner
                .pending
                .lock()
                .await
                .entry(conversation_id.clone())
                .or_default()
                .push(pending);
        }
        tracing::info!(
            conversation_id = %conversation_id,
            active_run_id = %active.run_id,
            request_id = active.transport.request_id(),
            %event_id,
            ?delivery,
            messages = message_count,
            ?result,
            "message delivery result"
        );
        result
    }

    /// Whether the same completion was already queued for this conversation
    /// within the retry window.
    pub async fn background_completion_accepted(
        &self,
        conversation_id: &str,
        tool_call_id: &str,
    ) -> bool {
        let now = Instant::now();
        let mut completions = self.inner.background_completions.lock().await;
        completions.retain(|_, accepted| {
            now.duration_since(*accepted) < BACKGROUND_COMPLETION_RETRY_WINDOW
        });
        completions.contains_key(&background_completion_key(conversation_id, tool_call_id))
    }

    /// Records an accepted completion after it was queued into the
    /// conversation. Only from this point on may a resend be deduplicated.
    pub async fn mark_background_completion(&self, conversation_id: &str, tool_call_id: &str) {
        let key = background_completion_key(conversation_id, tool_call_id);
        let mut claims = self.inner.background_claims.lock().await;
        let mut completions = self.inner.background_completions.lock().await;
        claims.remove(&key);
        completions.insert(key, Instant::now());
    }

    pub(crate) async fn release(&self, conversation_id: &ConversationId, run_id: &RunId) {
        let mut current = self.inner.current.lock().await;
        if current
            .get(conversation_id)
            .is_some_and(|run| &run.run_id == run_id)
        {
            current.remove(conversation_id);
            self.inner.changed.notify_waiters();
        }
    }

    pub(crate) async fn wait_until_idle(&self, conversation_id: &ConversationId) {
        loop {
            let changed = self.inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self
                .inner
                .current
                .lock()
                .await
                .contains_key(conversation_id)
            {
                return;
            }
            changed.await;
        }
    }

    /// Takes queued messages for the next generation, dropping background
    /// completion entries whose originating generation was invalidated after
    /// they were queued. Stale items are marked consumed so a resend is
    /// acknowledged as a duplicate without waking the model.
    pub(crate) async fn take_pending_eligible(
        &self,
        conversation_id: &ConversationId,
    ) -> Vec<CompiledMessages> {
        let pending: Vec<CompiledMessages> = self
            .inner
            .pending
            .lock()
            .await
            .remove(conversation_id)
            .map(|mut pending| pending.drain().collect())
            .unwrap_or_default();
        if pending.is_empty() {
            return Vec::new();
        }
        let mut kept = Vec::new();
        let mut stale_ids = Vec::new();
        for entry in pending {
            if entry.background_completion_tool_call_ids.is_empty() {
                kept.push(entry);
                continue;
            }
            let mut entry_stale = Vec::new();
            let mut entry_valid = false;
            for tool_call_id in &entry.background_completion_tool_call_ids {
                let origins = self.tool_call_origins_for(tool_call_id).await;
                let invalidated = match origins.first() {
                    Some(origin) => {
                        self.is_generation_invalidated(&RunId::new(origin.run_id.clone()))
                            .await
                    }
                    None => false,
                };
                if invalidated {
                    entry_stale.push(tool_call_id.clone());
                } else {
                    entry_valid = true;
                }
            }
            if !entry_stale.is_empty() {
                tracing::info!(
                    conversation_id = %conversation_id,
                    event_id = %entry.event_id,
                    tool_call_ids = entry_stale.join(","),
                    entry_kept = entry_valid,
                    "dropping stale queued background completion"
                );
                stale_ids.extend(entry_stale);
            }
            if entry_valid {
                kept.push(entry);
            }
        }
        for tool_call_id in stale_ids {
            self.mark_background_completion(conversation_id.as_str(), &tool_call_id)
                .await;
        }
        if !kept.is_empty() {
            tracing::info!(
                conversation_id = %conversation_id,
                events = ?kept.iter().map(|message| message.event_id.as_str()).collect::<Vec<_>>(),
                pending_depth = kept.len(),
                "taking queued messages for the next generation"
            );
        }
        kept
    }

    /// Puts entries taken by [`Self::take_pending_eligible`] back when a
    /// generation aborts before activation.
    pub(crate) async fn restore_pending(
        &self,
        conversation_id: &ConversationId,
        entries: Vec<CompiledMessages>,
    ) {
        if entries.is_empty() {
            return;
        }
        let mut pending = self.inner.pending.lock().await;
        let slot = pending.entry(conversation_id.clone()).or_default();
        for entry in entries {
            slot.push(entry);
        }
    }

    pub async fn shutdown(&self) {
        let current = std::mem::take(&mut *self.inner.current.lock().await);
        for (conversation_id, active) in current.into_iter() {
            tracing::info!(
                %conversation_id,
                run_id = %active.run_id,
                request_id = active.transport.request_id(),
                "cancelling active run because the engine is shutting down"
            );
            active.handle.cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ReasoningSpec;

    fn snapshot(effort: &str) -> RequestModelSnapshot {
        let mut spec = ModelSpec::new("model-id");
        spec.reasoning = ReasoningSpec {
            enabled: true,
            effort: Some(effort.into()),
        };
        RequestModelSnapshot {
            model: spec,
            subagent_overrides: Vec::new(),
        }
    }

    #[test]
    fn request_models_keep_the_latest_snapshots() {
        let mut models = RequestModels::new();
        models.remember("parent", snapshot("max"));
        assert_eq!(
            models
                .models
                .get("parent")
                .and_then(|model| model.model.reasoning.effort.as_deref()),
            Some("max")
        );
        models.remember("parent", snapshot("high"));
        assert_eq!(models.models.len(), 1);
        assert_eq!(
            models
                .models
                .get("parent")
                .and_then(|model| model.model.reasoning.effort.as_deref()),
            Some("high")
        );
        for index in 0..REQUEST_MODEL_CAPACITY {
            models.remember(&format!("req-{index}"), snapshot("max"));
        }
        assert_eq!(models.models.len(), REQUEST_MODEL_CAPACITY);
        assert!(!models.models.contains_key("parent"));
    }
}
