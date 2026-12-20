//! Maps request IDs to active transport handles.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use tokio::sync::{mpsc, Mutex, Notify};

use crate::{
    cursor::{
        conversation::ConversationRegistry, prompting::PromptCompiler,
        services::observability::CursorTraceService,
    },
    plugin::PluginRegistry,
    provider::Provider,
    search::WebCache,
    store::Store,
    Result,
};

use super::{OutputHub, TransportHandle};

#[derive(Clone)]
pub struct TransportRegistry {
    inner: Arc<RegistryInner>,
}

/// How long RunSSE/RunPoll waits for the append that decides the route before
/// answering with a terminal error. A client reconnecting to a request that
/// belonged to a previous engine process never gets another append; without
/// this bound its stream would stay open forever and the UI stuck in
/// "planning next moves". 20 seconds leaves room for the normal race where the
/// stream opens slightly before the append arrives.
const DEFAULT_ROUTE_WAIT: Duration = Duration::from_millis(20_000);

/// How long an HTTP/2 `AgentService/Run` stream with buffered model-less
/// frames waits for a model-bearing RunRequest before being treated as a
/// local stream (mirroring the HTTP/1.1 model-less append default).
const DEFAULT_MODEL_PEEK_WAIT: Duration = Duration::from_millis(500);

struct RegistryInner {
    local: Mutex<HashMap<String, LocalTransport>>,
    next_local_generation: AtomicU64,
    route_wait_ms: AtomicU64,
    model_peek_ms: AtomicU64,
    upstream: Mutex<HashMap<String, u64>>,
    /// Next `BidiPollResponse.seqno` for each run served through RunPoll.
    /// The output hub replays history to every new subscription, so this
    /// cursor must live across separate poll requests.
    poll_sequences: Mutex<HashMap<String, Arc<tokio::sync::Mutex<i64>>>>,
    route_changed: Notify,
    store: Store,
    traces: CursorTraceService,
    web_cache: WebCache,
    plugins: Option<PluginRegistry>,
    conversations: ConversationRegistry,
    provider: Arc<dyn Provider>,
    auto_review: crate::cursor::services::auto_review::AutoReviewState,
    agent_review: Arc<parking_lot::RwLock<crate::cursor::services::bugbot::AgentReviewConfig>>,
}

#[derive(Clone)]
struct LocalTransport {
    generation: u64,
    handle: TransportHandle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportRoute {
    Local,
    Upstream(u64),
}

impl TransportRegistry {
    pub fn new(store: Store, provider: Arc<dyn Provider>, compiler: PromptCompiler) -> Self {
        Self::with_web_cache(store, provider, compiler, WebCache::default())
    }

    pub fn with_web_cache(
        store: Store,
        provider: Arc<dyn Provider>,
        compiler: PromptCompiler,
        web_cache: WebCache,
    ) -> Self {
        Self::build(store, provider, compiler, web_cache, None, None)
    }

    /// 附带本地 rules 目录的构造;编译请求上下文时会合并该目录下的 md 规则。
    pub fn with_local_rules(
        store: Store,
        provider: Arc<dyn Provider>,
        compiler: PromptCompiler,
        local_rules_dir: std::path::PathBuf,
    ) -> Self {
        Self::build(
            store,
            provider,
            compiler,
            WebCache::default(),
            None,
            Some(local_rules_dir),
        )
    }

    pub fn with_plugins(
        store: Store,
        provider: Arc<dyn Provider>,
        compiler: PromptCompiler,
        web_cache: WebCache,
        plugins: PluginRegistry,
        local_rules_dir: std::path::PathBuf,
    ) -> Self {
        Self::build(
            store,
            provider,
            compiler,
            web_cache,
            Some(plugins),
            Some(local_rules_dir),
        )
    }

    fn build(
        store: Store,
        provider: Arc<dyn Provider>,
        compiler: PromptCompiler,
        web_cache: WebCache,
        plugins: Option<PluginRegistry>,
        local_rules_dir: Option<std::path::PathBuf>,
    ) -> Self {
        let auto_review = crate::cursor::services::auto_review::AutoReviewState::new(store.clone());
        Self {
            inner: Arc::new(RegistryInner {
                local: Mutex::new(HashMap::new()),
                next_local_generation: AtomicU64::new(1),
                route_wait_ms: AtomicU64::new(DEFAULT_ROUTE_WAIT.as_millis() as u64),
                model_peek_ms: AtomicU64::new(DEFAULT_MODEL_PEEK_WAIT.as_millis() as u64),
                upstream: Mutex::new(HashMap::new()),
                poll_sequences: Mutex::new(HashMap::new()),
                route_changed: Notify::new(),
                traces: CursorTraceService::new(store.clone()),
                conversations: ConversationRegistry::new(
                    store.clone(),
                    provider.clone(),
                    compiler,
                    web_cache.clone(),
                    local_rules_dir,
                    auto_review.clone(),
                ),
                store,
                web_cache,
                plugins,
                provider,
                auto_review,
                agent_review: Arc::new(parking_lot::RwLock::new(
                    crate::cursor::services::bugbot::AgentReviewConfig::default(),
                )),
            }),
        }
    }

    pub fn store(&self) -> &Store {
        &self.inner.store
    }

    /// Shared Auto-Review classifier state (config + Cursor HTTP clients).
    pub fn auto_review(&self) -> crate::cursor::services::auto_review::AutoReviewState {
        self.inner.auto_review.clone()
    }

    pub fn set_auto_review(&self, config: crate::cursor::services::auto_review::AutoReviewConfig) {
        self.inner.auto_review.set_config(config);
    }

    /// Shared Agent Review config handle used by the bugbot routes.
    pub fn agent_review_state(
        &self,
    ) -> Arc<parking_lot::RwLock<crate::cursor::services::bugbot::AgentReviewConfig>> {
        self.inner.agent_review.clone()
    }

    pub fn set_agent_review(&self, config: crate::cursor::services::bugbot::AgentReviewConfig) {
        *self.inner.agent_review.write() = config;
    }

    /// The provider shared with conversation runs; Agent Review reuses it for
    /// its local review loop.
    pub fn provider(&self) -> Arc<dyn Provider> {
        self.inner.provider.clone()
    }

    pub fn trace(
        &self,
        request_id: &str,
    ) -> crate::cursor::services::observability::CursorTraceRecorder {
        self.inner.traces.recorder(request_id)
    }

    pub fn web_cache(&self) -> &WebCache {
        &self.inner.web_cache
    }

    pub fn plugins(&self) -> Option<&PluginRegistry> {
        self.inner.plugins.as_ref()
    }

    pub fn conversations(&self) -> &ConversationRegistry {
        &self.inner.conversations
    }

    pub async fn get_or_create(&self, request_id: &str) -> Result<TransportHandle> {
        self.get_or_create_for_append(request_id, false).await
    }

    pub(crate) async fn get_or_create_for_append(
        &self,
        request_id: &str,
        replace_closing: bool,
    ) -> Result<TransportHandle> {
        let mut local = self.inner.local.lock().await;
        if let Some(transport) = local.get(request_id) {
            if transport.handle.accepting_appends() || !replace_closing {
                return Ok(transport.handle.clone());
            }
        }
        local.remove(request_id);
        let (commands, receiver) = mpsc::channel(128);
        let output = Arc::new(OutputHub::default());
        let trace = self.inner.traces.recorder(request_id);
        trace.resume();
        let handle = TransportHandle::new(request_id.into(), commands, output, trace);
        let generation = self
            .inner
            .next_local_generation
            .fetch_add(1, Ordering::Relaxed);
        local.insert(
            request_id.into(),
            LocalTransport {
                generation,
                handle: handle.clone(),
            },
        );
        drop(local);
        self.inner.route_changed.notify_waiters();
        self.inner
            .conversations
            .bind_transport(handle.clone(), receiver);

        let registry = Arc::downgrade(&self.inner);
        let request_id = request_id.to_string();
        let lifecycle = handle.clone();
        tokio::spawn(async move {
            lifecycle.wait_transport_closed().await;
            if let Some(registry) = registry.upgrade() {
                let mut local = registry.local.lock().await;
                if local
                    .get(&request_id)
                    .is_some_and(|transport| transport.generation == generation)
                {
                    local.remove(&request_id);
                    drop(local);
                    registry.poll_sequences.lock().await.remove(&request_id);
                }
            }
        });
        Ok(handle)
    }

    /// Durable sequence cursor shared by all `RunPoll` requests of one run.
    pub async fn poll_sequence(&self, request_id: &str) -> Arc<tokio::sync::Mutex<i64>> {
        self.inner
            .poll_sequences
            .lock()
            .await
            .entry(request_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(0)))
            .clone()
    }

    pub async fn local(&self, request_id: &str) -> Option<TransportHandle> {
        self.inner
            .local
            .lock()
            .await
            .get(request_id)
            .map(|transport| transport.handle.clone())
    }

    pub async fn mark_upstream(&self, request_id: &str) {
        let mut upstream = self.inner.upstream.lock().await;
        let generation = upstream.get(request_id).copied().unwrap_or_default() + 1;
        upstream.insert(request_id.into(), generation);
        drop(upstream);
        self.inner.route_changed.notify_waiters();
    }

    pub async fn upstream(&self, request_id: &str) -> bool {
        self.inner.upstream.lock().await.contains_key(request_id)
    }

    /// Whether the same completion was already accepted within the retry
    /// window. This is a read-only probe: the slot is only recorded after the
    /// completion has actually been queued into the conversation, so a batch
    /// rejected by validation never blocks the client's corrected retry.
    pub async fn background_completion_accepted(
        &self,
        conversation_id: &str,
        tool_call_id: &str,
    ) -> bool {
        self.inner
            .conversations
            .background_completion_accepted(conversation_id, tool_call_id)
            .await
    }

    /// Records an accepted completion after it was queued. Later resends stop
    /// starting another model turn until the retry window expires.
    pub async fn mark_background_completion(&self, conversation_id: &str, tool_call_id: &str) {
        self.inner
            .conversations
            .mark_background_completion(conversation_id, tool_call_id)
            .await;
    }

    /// Overrides how long RunSSE/RunPoll waits for the append that decides the
    /// route. Tests use a short window so the timeout path runs quickly.
    pub fn set_route_wait_timeout(&self, timeout: Duration) {
        let millis = timeout.as_millis().clamp(1, u64::MAX as u128) as u64;
        self.inner.route_wait_ms.store(millis, Ordering::Relaxed);
    }

    pub fn route_wait_timeout(&self) -> Duration {
        Duration::from_millis(self.inner.route_wait_ms.load(Ordering::Relaxed).max(1))
    }

    /// Overrides how long an HTTP/2 Run stream waits for a model-bearing frame
    /// before defaulting to a local route. Tests use a short window.
    pub fn set_model_peek_timeout(&self, timeout: Duration) {
        let millis = timeout.as_millis().clamp(1, u64::MAX as u128) as u64;
        self.inner.model_peek_ms.store(millis, Ordering::Relaxed);
    }

    pub fn model_peek_timeout(&self) -> Duration {
        Duration::from_millis(self.inner.model_peek_ms.load(Ordering::Relaxed).max(1))
    }

    /// Waits until the request route is decided, giving up after
    /// [`Self::route_wait_timeout`]. `None` means no append registered the
    /// request in time (for example a reconnect to a request owned by a
    /// previous engine process): callers must end the stream with a terminal
    /// error instead of leaving it open.
    pub async fn wait_route(&self, request_id: &str) -> Option<TransportRoute> {
        tokio::time::timeout(self.route_wait_timeout(), async {
            loop {
                let changed = self.inner.route_changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if self.inner.local.lock().await.contains_key(request_id) {
                    return TransportRoute::Local;
                }
                if let Some(generation) = self.inner.upstream.lock().await.get(request_id).copied()
                {
                    return TransportRoute::Upstream(generation);
                }
                changed.await;
            }
        })
        .await
        .ok()
    }

    pub fn finish_upstream(&self, request_id: String, generation: u64) {
        let registry = self.clone();
        tokio::spawn(async move {
            let mut upstream = registry.inner.upstream.lock().await;
            if upstream.get(&request_id) == Some(&generation) {
                upstream.remove(&request_id);
            }
        });
    }

    pub async fn shutdown(&self) {
        self.inner.conversations.shutdown().await;
        let handles = std::mem::take(&mut *self.inner.local.lock().await);
        self.inner.upstream.lock().await.clear();
        self.inner.poll_sequences.lock().await.clear();
        for transport in handles.into_values() {
            transport.handle.disconnect().await;
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                transport.handle.wait_transport_closed(),
            )
            .await;
        }
    }
}
