//! Keeps Cursor Agent traffic on the endpoint selected with `agent -e` unless
//! the bridge lets Grok Build choose its own HTTP protocol.
use axum::{
    body::Body,
    http::{header, HeaderValue, Response, StatusCode},
};
use prost::Message;

use crate::Result;

const HTTP2_CONFIG_UNSPECIFIED: i32 = 0;
const HTTP2_CONFIG_FORCE_ALL_DISABLED: i32 = 1;
/// Set by the bridge supervisor from bridge-settings.json `httpProtocol`.
/// Absent keeps the historical force-disable (standalone/desktop paths).
/// `auto` follows Grok Build's own default and `http2` explicitly selects h2,
/// so both stop overriding the client; the HTTP/1.x modes keep forcing
/// HTTP/1.1. `auto` still relies on the client default (HTTP/2 on 3.34.19).
const BRIDGE_HTTP_PROTOCOL_ENV: &str = "CURSOR_BRIDGE_HTTP_PROTOCOL";

#[derive(Clone, PartialEq, Message)]
struct ServerConfigResponse {
    #[prost(string, tag = "6")]
    config_version: String,
    #[prost(int32, tag = "7")]
    http2_config: i32,
    #[prost(bool, optional, tag = "28")]
    cli_sandbox_default_enabled: Option<bool>,
}

pub async fn get() -> Result<Response<Body>> {
    let payload = server_config().encode_to_vec();
    let mut response = Response::new(Body::from(payload));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    Ok(response)
}

fn http2_config_for(protocol: Option<&str>) -> i32 {
    match protocol {
        Some("auto") | Some("http2") => HTTP2_CONFIG_UNSPECIFIED,
        _ => HTTP2_CONFIG_FORCE_ALL_DISABLED,
    }
}

fn server_config() -> ServerConfigResponse {
    server_config_for(std::env::var(BRIDGE_HTTP_PROTOCOL_ENV).ok().as_deref())
}

fn server_config_for(protocol: Option<&str>) -> ServerConfigResponse {
    ServerConfigResponse {
        config_version: "cursor_byok_local_agent_v1".into(),
        http2_config: http2_config_for(protocol),
        cli_sandbox_default_enabled: Some(true),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forces_agent_cli_to_use_the_selected_legacy_endpoint_by_default() {
        for protocol in [
            None,
            Some(""),
            Some("http1.1"),
            Some("http1.0"),
            Some("http3"),
        ] {
            let config = server_config_for(protocol);
            assert_eq!(
                config.http2_config, HTTP2_CONFIG_FORCE_ALL_DISABLED,
                "{protocol:?}"
            );
            assert_eq!(config.cli_sandbox_default_enabled, Some(true));
        }
    }

    #[test]
    fn auto_and_explicit_http2_follow_grok_build() {
        for protocol in [Some("auto"), Some("http2")] {
            assert_eq!(
                server_config_for(protocol).http2_config,
                HTTP2_CONFIG_UNSPECIFIED,
                "{protocol:?}"
            );
        }
    }
}
