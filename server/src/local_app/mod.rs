//! Exposes the local desktop application integration.
mod account;
mod agent_stream;
mod ca;
mod process;
mod proxy;
mod settings;

use std::{net::SocketAddr, sync::Arc};

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::{
    api::cursor::proxy::CursorProxy,
    cursor::services::bugbot::AgentReviewConfig,
    cursor::transport::TransportRegistry,
    network::NetworkClients,
    store::{Store, TabMode, TabSettings},
    Error, Result,
};

use self::{ca::CaManager, proxy::ProxyRuntime};

pub(crate) fn proxy_host_allowed(host: &str) -> bool {
    proxy::is_cursor_host(host)
}

pub(crate) fn request_uses_local_cursor_token(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .is_some_and(account::is_local_cursor_authorization)
}

#[cfg(test)]
pub(crate) fn local_cursor_authorization() -> String {
    format!("Bearer {}", account::local_token().unwrap())
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CaState {
    Missing,
    Untrusted,
    Ready,
    Invalid,
}

/// Prepare the standalone bridge CA without opening a database or touching Cursor.
pub fn initialize_bridge_ca() -> Result<CaState> {
    let ca = CaManager::managed()?;
    ca.initialize_local()?;
    ca.state()
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IntegrationState {
    Disabled,
    Enabled,
    Degraded,
}

#[derive(Clone, Debug, Serialize)]
pub struct CursorHarnessStatus {
    pub platform: &'static str,
    pub ca: CaState,
    pub configured_models: usize,
    pub enabled_models: usize,
    pub integration: IntegrationState,
    pub settings_applied: bool,
    pub proxy_url: Option<String>,
    pub ca_install_command: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
pub struct SetEnabled {
    pub enabled: bool,
}

#[derive(Clone)]
pub struct CursorHarness {
    inner: Arc<Inner>,
}

struct Inner {
    store: Store,
    ca: CaManager,
    ca_initialization: Mutex<()>,
    backend_addr: RwLock<Option<SocketAddr>>,
    tab_mode: Arc<RwLock<TabMode>>,
    agent_review: Arc<RwLock<AgentReviewConfig>>,
    auto_review: Arc<RwLock<crate::cursor::services::auto_review::AutoReviewConfig>>,
    /// Shared with the MITM proxy so HTTP/2 bidi `AgentService/Run` streams
    /// can be served locally without bouncing through the HTTP/1 backend.
    local_registry: RwLock<Option<TransportRegistry>>,
    proxy: Mutex<ProxyRuntime>,
}

impl CursorHarness {
    pub fn new(store: Store) -> Result<Self> {
        Ok(Self {
            inner: Arc::new(Inner {
                store,
                ca: CaManager::managed()?,
                ca_initialization: Mutex::new(()),
                backend_addr: RwLock::new(None),
                tab_mode: Arc::new(RwLock::new(TabMode::default())),
                agent_review: Arc::new(RwLock::new(AgentReviewConfig::default())),
                auto_review: Arc::new(RwLock::new(
                    crate::cursor::services::auto_review::AutoReviewConfig::default(),
                )),
                local_registry: RwLock::new(None),
                proxy: Mutex::new(ProxyRuntime::default()),
            }),
        })
    }

    /// Selects whether Agent Review is served by the Cursor upstream or by a
    /// local Magpie model. Must be called before the proxy starts; the caller
    /// restarts the engine when the console changes the mode.
    pub fn set_agent_review(&self, config: AgentReviewConfig) {
        *self.inner.agent_review.write() = config.clone();
        if let Some(registry) = self.inner.local_registry.read().as_ref() {
            registry.set_agent_review(config);
        }
    }

    pub fn agent_review(&self) -> AgentReviewConfig {
        self.inner.agent_review.read().clone()
    }

    /// Selects whether `ClassifyAgentAutoReview` calls are served locally by a
    /// Magpie model. Must be called before the proxy starts.
    pub fn set_auto_review(&self, config: crate::cursor::services::auto_review::AutoReviewConfig) {
        *self.inner.auto_review.write() = config.clone();
        if let Some(registry) = self.inner.local_registry.read().as_ref() {
            registry.set_auto_review(config);
        }
    }

    pub fn auto_review(&self) -> crate::cursor::services::auto_review::AutoReviewConfig {
        self.inner.auto_review.read().clone()
    }

    pub fn set_backend_addr(&self, addr: SocketAddr) {
        *self.inner.backend_addr.write() = Some(addr);
    }

    /// Shares the local transport registry with the MITM proxy so HTTP/2 bidi
    /// `AgentService/Run` streams are served without leaving the process.
    pub fn set_transport_registry(&self, registry: TransportRegistry) {
        *self.inner.local_registry.write() = Some(registry);
    }

    /// Run only the loopback proxy. The caller owns settings and process lifecycle.
    pub async fn start_proxy_only(&self) -> Result<String> {
        if !matches!(self.inner.ca.state()?, CaState::Ready) {
            return Err(Error::Config(
                "bridge requires an already trusted CA".into(),
            ));
        }
        let backend = self
            .inner
            .backend_addr
            .read()
            .ok_or_else(|| Error::Config("bridge backend is not ready".into()))?;
        let mut proxy = self.inner.proxy.lock().await;
        if let Some(url) = proxy.url() {
            return Ok(url);
        }
        *self.inner.tab_mode.write() = TabMode::Direct;
        // Reuse the port persisted by a previous run so Cursor's `http.proxy`
        // keeps pointing at a live listener across bridge restarts.
        let requested_port = self.inner.store.port_settings().await?.proxy_port;
        let registry = self.inner.local_registry.read().clone();
        let upstream = CursorProxy::cursor(NetworkClients::new(self.inner.store.clone()));
        let (url, actual_port) = proxy
            .start(
                backend,
                self.inner.ca.load()?,
                requested_port,
                self.inner.tab_mode.clone(),
                self.inner.agent_review.clone(),
                self.inner.auto_review.clone(),
                registry,
                upstream,
            )
            .await?;
        if let Err(error) = self.inner.store.set_proxy_port(actual_port).await {
            proxy.stop().await;
            return Err(error);
        }
        Ok(url)
    }

    pub async fn stop_proxy_only(&self) {
        self.inner.proxy.lock().await.stop().await;
    }

    pub async fn proxy_port(&self) -> Option<u16> {
        self.inner.proxy.lock().await.port()
    }

    pub async fn cleanup_stale_settings(&self) -> Result<()> {
        settings::clear_stale_managed_settings()
    }

    pub async fn status(&self) -> Result<CursorHarnessStatus> {
        let models = self.inner.store.models().await?;
        let configured_models = models.len();
        let enabled_models = configured_models;
        let ca = self.inner.ca.state()?;
        if self.inner.store.cursor_takeover_enabled().await?
            && matches!(ca, CaState::Ready)
            && self.inner.backend_addr.read().is_some()
        {
            self.enable().await?;
        }
        let proxy = self.inner.proxy.lock().await;
        let proxy_url = proxy.url();
        let settings_applied = proxy_url
            .as_deref()
            .map(settings::settings_match)
            .transpose()?
            .unwrap_or(false);
        let integration = match (proxy.running(), settings_applied) {
            (false, false) => IntegrationState::Disabled,
            (true, true) => IntegrationState::Enabled,
            _ => IntegrationState::Degraded,
        };
        Ok(CursorHarnessStatus {
            platform: std::env::consts::OS,
            ca,
            configured_models,
            enabled_models,
            integration,
            settings_applied,
            proxy_url,
            ca_install_command: self.inner.ca.install_command(),
        })
    }

    pub async fn initialize_ca(&self) -> Result<CursorHarnessStatus> {
        let _initialization = self.inner.ca_initialization.lock().await;
        let manager = self.inner.ca.clone();
        tokio::task::spawn_blocking(move || manager.initialize_local())
            .await
            .map_err(|error| Error::Store(format!("CA initialization task failed: {error}")))??;
        self.status().await
    }

    pub async fn set_enabled(&self, enabled: bool) -> Result<CursorHarnessStatus> {
        if enabled {
            self.inner.store.set_cursor_takeover_enabled(true).await?;
            self.enable().await?;
        } else {
            self.inner.store.set_cursor_takeover_enabled(false).await?;
            self.disable().await?;
        }
        self.status().await
    }

    pub async fn set_tab_settings(&self, settings: TabSettings) -> Result<TabSettings> {
        let saved = self.inner.store.set_tab_settings(settings).await?;
        *self.inner.tab_mode.write() = saved.mode;
        Ok(saved)
    }

    async fn enable(&self) -> Result<()> {
        if !matches!(self.inner.ca.state()?, CaState::Ready) {
            return Err(Error::Config(
                "initialize and trust the CA before enabling Cursor".into(),
            ));
        }
        let backend_addr = self
            .inner
            .backend_addr
            .read()
            .ok_or_else(|| Error::Config("desktop management server is not ready".into()))?;
        let mut proxy = self.inner.proxy.lock().await;
        let settings_applied = proxy
            .url()
            .as_deref()
            .map(settings::settings_match)
            .transpose()?
            .unwrap_or(false);
        if !settings_applied {
            // Terminating Cursor only makes the freshly written http.proxy take effect
            // sooner; it is optional, so a failed probe or kill must not block takeover.
            if let Err(error) = process::terminate_cursor().await {
                tracing::warn!(%error, "could not terminate Cursor before applying proxy settings");
            }
        }
        if proxy.running() {
            if let Some(url) = proxy.url() {
                apply_cursor_configuration(&url).await?;
            }
            return Ok(());
        }
        let ca = self.inner.ca.load()?;
        let requested_port = self.inner.store.port_settings().await?.proxy_port;
        *self.inner.tab_mode.write() = self.inner.store.tab_settings().await?.mode;
        let registry = self.inner.local_registry.read().clone();
        let upstream = CursorProxy::cursor(NetworkClients::new(self.inner.store.clone()));
        let (url, actual_port) = proxy
            .start(
                backend_addr,
                ca,
                requested_port,
                self.inner.tab_mode.clone(),
                self.inner.agent_review.clone(),
                self.inner.auto_review.clone(),
                registry,
                upstream,
            )
            .await?;
        if let Err(error) = self.inner.store.set_proxy_port(actual_port).await {
            proxy.stop().await;
            return Err(error);
        }
        if let Err(error) = apply_cursor_configuration(&url).await {
            proxy.stop().await;
            return Err(error);
        }
        Ok(())
    }

    pub async fn disable(&self) -> Result<()> {
        settings::clear_proxy_settings()?;
        self.inner.proxy.lock().await.stop().await;
        Ok(())
    }
}

async fn apply_cursor_configuration(proxy_url: &str) -> Result<()> {
    account::inject_if_missing().await?;
    settings::write_proxy_settings(proxy_url)
}
