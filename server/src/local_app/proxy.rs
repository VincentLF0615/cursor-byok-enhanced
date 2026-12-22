//! Configures the local application proxy.
use std::{net::SocketAddr, sync::Arc};

use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use hudsucker::{
    certificate_authority::RcgenAuthority,
    hyper::{Request, Response, Uri},
    rustls::crypto::ring,
    Body, HttpContext, HttpHandler, Proxy, RequestOrResponse,
};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

use parking_lot::RwLock;

use crate::{
    api::cursor::proxy::{CursorProxy, UPSTREAM_URL_HEADER},
    cursor::{
        services::{
            auto_review::{self, AutoReviewConfig},
            bugbot::{is_bugbot_path, AgentReviewConfig},
            tab::is_tab_path,
        },
        transport::TransportRegistry,
    },
    store::TabMode,
    Error, Result,
};

use super::ca::LoadedCa;

#[derive(Default)]
pub struct ProxyRuntime {
    url: Option<String>,
    port: Option<u16>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl ProxyRuntime {
    pub fn running(&self) -> bool {
        self.task.as_ref().is_some_and(|task| !task.is_finished())
    }
    pub fn url(&self) -> Option<String> {
        self.running().then(|| self.url.clone()).flatten()
    }
    pub fn port(&self) -> Option<u16> {
        if self.running() {
            self.port
        } else {
            None
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn start(
        &mut self,
        backend: SocketAddr,
        ca: LoadedCa,
        requested_port: u16,
        tab_mode: Arc<RwLock<TabMode>>,
        agent_review: Arc<RwLock<AgentReviewConfig>>,
        auto_review: Arc<RwLock<AutoReviewConfig>>,
        registry: Option<TransportRegistry>,
        upstream: CursorProxy,
    ) -> Result<(String, u16)> {
        if let Some(url) = self.url() {
            return Ok((url, self.port.unwrap_or_default()));
        }
        let listener = bind_proxy_listener(requested_port).await?;
        let address = listener.local_addr()?;
        let (stop, done) = oneshot::channel();
        let authority = RcgenAuthority::new(ca.issuer, 1_000, ring::default_provider());
        let proxy = Proxy::builder()
            .with_listener(listener)
            .with_ca(authority)
            .with_rustls_connector(ring::default_provider())
            .with_http_handler(CursorRelay {
                backend,
                tab_mode,
                agent_review,
                auto_review,
                registry,
                upstream,
            })
            .with_graceful_shutdown(async move {
                let _ = done.await;
            })
            .build()
            .map_err(|error| Error::Store(format!("build Cursor proxy: {error}")))?;
        self.stop = Some(stop);
        self.url = Some(format!("http://{address}"));
        self.port = Some(address.port());
        self.task = Some(tokio::spawn(async move {
            if let Err(error) = proxy.start().await {
                tracing::error!(%error, "Cursor proxy stopped unexpectedly");
            }
        }));
        Ok((self.url.clone().unwrap(), address.port()))
    }

    pub async fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), task).await;
        }
        self.url = None;
        self.port = None;
    }
}

async fn bind_proxy_listener(requested_port: u16) -> Result<TcpListener> {
    let requested = SocketAddr::from(([127, 0, 0, 1], requested_port));
    match TcpListener::bind(requested).await {
        Ok(listener) => Ok(listener),
        Err(error) if requested_port != 0 => {
            tracing::warn!(%requested, %error, "configured proxy port unavailable; selecting a random port");
            Ok(TcpListener::bind("127.0.0.1:0").await?)
        }
        Err(error) => Err(error.into()),
    }
}

#[derive(Clone)]
struct CursorRelay {
    backend: SocketAddr,
    tab_mode: Arc<RwLock<TabMode>>,
    agent_review: Arc<RwLock<AgentReviewConfig>>,
    auto_review: Arc<RwLock<AutoReviewConfig>>,
    registry: Option<TransportRegistry>,
    upstream: CursorProxy,
}

impl HttpHandler for CursorRelay {
    async fn handle_request(
        &mut self,
        _ctx: &HttpContext,
        mut request: Request<Body>,
    ) -> RequestOrResponse {
        let original = request.uri().clone();
        if let Some(response) = refuse_agent_websocket(&request) {
            return RequestOrResponse::Response(response);
        }
        // HTTP/2 collapses a run into one bidirectional `AgentService/Run`
        // stream. Answering it directly here keeps the request and response
        // bodies streaming end to end; rebuilding it as an HTTP/1 backend call
        // would serialize the two directions.
        if is_cursor_host(original.host().unwrap_or_default())
            && original.path() == super::agent_stream::RUN_PATH
        {
            if let Some(registry) = self.registry.clone() {
                return super::agent_stream::handle(
                    registry,
                    self.upstream.clone(),
                    request,
                    original,
                )
                .await;
            }
        }
        let locally_routed = should_route_locally(
            original.path(),
            *self.tab_mode.read(),
            self.agent_review.read().local(),
            self.auto_review.read().local(),
        );
        if is_cursor_host(original.host().unwrap_or_default()) && locally_routed {
            if let Ok(value) = original.to_string().parse() {
                request.headers_mut().insert(UPSTREAM_URL_HEADER, value);
            }
            let path = original
                .path_and_query()
                .map(|value| value.as_str())
                .unwrap_or("/");
            if let Ok(uri) = format!("http://{}{}", self.backend, path).parse::<Uri>() {
                *request.uri_mut() = uri;
                // The local backend speaks HTTP/1.1 for these rewritten calls;
                // upstream requests keep the incoming HTTP/2 version so the
                // patched forwarder can negotiate h2 with Cursor.
                *request.version_mut() = hudsucker::hyper::Version::HTTP_11;
            }
        }
        request.into()
    }

    async fn should_intercept_connect(
        &mut self,
        _ctx: &HttpContext,
        request: &Request<Body>,
    ) -> bool {
        request
            .uri()
            .authority()
            .is_some_and(|authority| is_cursor_host(authority.host()))
    }

    async fn should_intercept_tls(
        &mut self,
        _ctx: &HttpContext,
        hello: hudsucker::rustls::server::ClientHello<'_>,
    ) -> bool {
        hello.server_name().is_some_and(is_cursor_host)
    }
}

pub fn is_cursor_host(host: &str) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    matches!(host.as_str(), "api2.cursor.sh" | "api3.cursor.sh") || host.ends_with(".cursor.sh")
}

const AGENT_RUN_WEBSOCKET_PATH: &str = "/agent/v1/run";

// Grok Build 3.34.23+/3.35.4 routes AgentService/Run over a WebSocket when
// HTTP/2 is disabled. The bridge only implements the HTTP transports, and
// hudsucker would otherwise accept the upgrade with 101 and forward the
// session untouched to the Cursor upstream. A 426 makes the client remember
// `upgrade-refused` and fall back to HTTP.
fn refuse_agent_websocket(request: &Request<Body>) -> Option<Response<Body>> {
    let uri = request.uri();
    if !is_cursor_host(uri.host().unwrap_or_default())
        || !is_agent_websocket_upgrade(uri, request.headers())
    {
        return None;
    }
    tracing::info!(
        path = AGENT_RUN_WEBSOCKET_PATH,
        "refusing Agent WebSocket upgrade; client falls back to HTTP"
    );
    Some(upgrade_required_response())
}

fn is_agent_websocket_upgrade(uri: &Uri, headers: &HeaderMap) -> bool {
    uri.path() == AGENT_RUN_WEBSOCKET_PATH && is_websocket_upgrade(headers)
}

fn is_websocket_upgrade(headers: &HeaderMap) -> bool {
    let upgrade = headers
        .get(header::UPGRADE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("websocket"));
    let connection = headers
        .get(header::CONNECTION)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
        });
    upgrade && connection
}

fn upgrade_required_response() -> Response<Body> {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::UPGRADE_REQUIRED;
    response
        .headers_mut()
        .insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    response
        .headers_mut()
        .insert("sec-websocket-version", HeaderValue::from_static("13"));
    response
}

fn is_local_path(path: &str) -> bool {
    matches!(
        path,
        "/agent.v1.AgentService/RunSSE"
            | "/agent.v1.AgentService/RunPoll"
            | "/aiserver.v1.BidiService/BidiAppend"
            | "/aiserver.v1.AiService/AvailableDocs"
            | "/aiserver.v1.DashboardService/GetEffectiveUserPlugins"
            | "/aiserver.v1.DashboardService/GetUserPrivacyMode"
            | "/agent.v1.AgentService/UpdateConversationMetadata"
            | "/aiserver.v1.AiService/GetServerConfig"
            | "/aiserver.v1.ServerConfigService/GetServerConfig"
            | "/aiserver.v1.AiService/AvailableModels"
            | "/agent.v1.AgentService/GetUsableModels"
            | "/aiserver.v1.AiService/GetUsableModels"
            | "/agent.v1.AgentService/GetDefaultModelForCli"
            | "/aiserver.v1.AiService/GetDefaultModelForCli"
            | "/aiserver.v1.AiService/GetDefaultModel"
            | "/aiserver.v1.AiService/GetDefaultModelNudgeData"
            | "/aiserver.v1.AuthService/GetEmail"
            | "/aiserver.v1.AuthService/GetUserMeta"
            | "/aiserver.v1.DashboardService/GetMe"
            | "/aiserver.v1.DashboardService/GetTeams"
            | "/aiserver.v1.DashboardService/GetUserProfile"
            | "/aiserver.v1.DashboardService/GetCurrentPeriodUsage"
            | "/aiserver.v1.DashboardService/GetUsageLimitStatusAndActiveGrants"
            | "/aiserver.v1.AiService/KnowledgeBaseAdd"
            | "/aiserver.v1.AiService/KnowledgeBaseList"
            | "/aiserver.v1.AiService/KnowledgeBaseUpdate"
            | "/aiserver.v1.AiService/KnowledgeBaseRemove"
            | "/aiserver.v1.AiService/WriteGitCommitMessage"
            | "/aiserver.v1.NetworkService/IsConnected"
            | "/aiserver.v1.AnalyticsService/BootstrapStatsig"
            | "/auth/full_stripe_profile"
            | "/auth/stripe_profile"
    )
}

fn should_route_locally(
    path: &str,
    tab_mode: TabMode,
    bugbot_local: bool,
    auto_review_local: bool,
) -> bool {
    is_local_path(path)
        || (is_tab_path(path) && tab_mode != TabMode::Direct)
        || (bugbot_local && is_bugbot_path(path))
        || (auto_review_local && path == auto_review::CLASSIFY_AUTO_REVIEW_PATH)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_cli_transport_and_model_metadata_routes_stay_local() {
        for path in [
            "/aiserver.v1.AiService/GetServerConfig",
            "/aiserver.v1.ServerConfigService/GetServerConfig",
            "/agent.v1.AgentService/GetDefaultModelForCli",
            "/aiserver.v1.AiService/GetDefaultModelForCli",
            "/aiserver.v1.AiService/GetDefaultModel",
            "/aiserver.v1.AiService/GetDefaultModelNudgeData",
            "/aiserver.v1.AiService/AvailableDocs",
            "/aiserver.v1.DashboardService/GetEffectiveUserPlugins",
            "/aiserver.v1.DashboardService/GetUserPrivacyMode",
            "/aiserver.v1.AuthService/GetUserMeta",
            "/agent.v1.AgentService/UpdateConversationMetadata",
            "/auth/full_stripe_profile",
            "/auth/stripe_profile",
        ] {
            assert!(is_local_path(path), "{path} must not reach Cursor upstream");
        }
    }

    #[test]
    fn agent_run_websocket_upgrade_is_refused_with_426() {
        let request = Request::builder()
            .method("GET")
            .uri("https://api2.cursor.sh/agent/v1/run")
            .header("upgrade", "websocket")
            .header("connection", "keep-alive, Upgrade")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
            .body(Body::empty())
            .unwrap();
        let response =
            refuse_agent_websocket(&request).expect("Agent WebSocket upgrade must be refused");
        assert_eq!(response.status(), StatusCode::UPGRADE_REQUIRED);
        assert_eq!(
            response
                .headers()
                .get(header::UPGRADE)
                .and_then(|value| value.to_str().ok()),
            Some("websocket")
        );

        let uri: Uri = "https://api2.cursor.sh/agent/v1/run".parse().unwrap();
        let mut ordinary = HeaderMap::new();
        ordinary.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/proto"),
        );
        assert!(!is_agent_websocket_upgrade(&uri, &ordinary));
        let other: Uri = "https://api2.cursor.sh/aiserver.v1.BidiService/BidiAppend"
            .parse()
            .unwrap();
        let mut upgrade = HeaderMap::new();
        upgrade.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        upgrade.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
        assert!(!is_agent_websocket_upgrade(&other, &upgrade));
    }
}
