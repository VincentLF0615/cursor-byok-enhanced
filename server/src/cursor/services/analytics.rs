//! Implements Cursor analytics endpoints and event handling.
use axum::{
    body::{Body, Bytes},
    extract::Extension,
    http::{header, HeaderValue, Request, Response, StatusCode},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use bytes::{BufMut, BytesMut};
use prost::Message;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::{api::cursor::proxy, Error, Result};

pub const BOOTSTRAP_STATSIG_PATH: &str = "/aiserver.v1.AnalyticsService/BootstrapStatsig";
const AGENT_RETRIES_GATE: &str = "nal_agent_retries";
/// Cursor only dispatches background-task completion wake-ups when this gate
/// is on. Without a Cursor login the upstream Statsig bootstrap is rejected
/// and the client falls back to our local one, so it must opt in explicitly;
/// otherwise a Multitask subagent finishes in the background while the parent
/// turn is never resumed.
const LONG_RUNNING_JOBS_GATE: &str = "long_running_jobs";
/// The local agent host only mirrors session background work (and therefore
/// subagent completions) into the renderer while the agent store harness runs.
/// Its gate defaults to off; without a Cursor login the client uses our local
/// Statsig bootstrap, so it must be enabled here or Multitask completions are
/// never dispatched back to the parent conversation.
const AGENT_STORE_SYNC_GATE: &str = "agent_store_sync_client";
/// Enables the local agent-host topology that owns background subagent
/// sessions. The model loop stays on this backend because
/// `agent_host_local_loop` remains off; only execution/session management
/// moves to the local host, which is what mirrors and dispatches background
/// task completions.
const AGENT_HOST_GATE: &str = "cursor_agent_host";
/// Cursor 3.27 的 `agent_host_local_loop` 会切换到全新的本地循环协议
/// (RunInferenceRunRequest),桥接尚未实现,所以显式关闭,继续走经典 agent 循环。
const LOCAL_LOOP_GATE: &str = "agent_host_local_loop";
/// Grok Build 3.34.23 / 3.35.4 在 HTTP/2 被禁用时会把 `AgentService/Run`
/// 改走 `wss://api2.cursor.sh/agent/v1/run`（`agent.v1.AgentWebSocketProtocol`），
/// 桥接只实现 HTTP 传输，WS 升级会被 hudsucker 原样转发到 Cursor 官方并在
/// 客户端形成重连循环。关闭此 gate 让客户端继续使用 HTTP/1.1 SSE 或 HTTP/2。
const AGENT_WEBSOCKET_GATE: &str = "nal_websocket_client";
const LOCAL_RULE: &str = "local_enabled";

#[derive(Clone, PartialEq, Message)]
struct BootstrapStatsigResponse {
    #[prost(string, tag = "1")]
    config: String,
    #[prost(uint64, tag = "2")]
    generated_at_ms: u64,
}

pub async fn bootstrap_statsig(
    Extension(upstream): Extension<proxy::CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    match proxy::forward_buffered(&upstream, request).await {
        Ok(response) if response.status.is_success() => match patch_upstream(response) {
            Ok(response) => Ok(response),
            Err(error) => {
                tracing::warn!(%error, "Cursor Statsig bootstrap was invalid; using local bootstrap");
                local_response()
            }
        },
        Ok(response) => {
            tracing::warn!(status = %response.status, "Cursor Statsig bootstrap was rejected; using local bootstrap");
            local_response()
        }
        Err(error) => {
            tracing::warn!(%error, "Cursor Statsig bootstrap was unavailable; using local bootstrap");
            local_response()
        }
    }
}

fn patch_upstream(response: proxy::BufferedResponse) -> Result<Response<Body>> {
    let (framed, payload) = unary_payload(&response.body)?;
    let mut message = BootstrapStatsigResponse::decode(payload)?;
    let mut config = serde_json::from_str::<Value>(&message.config)?;
    enable_agent_retries(&mut config)?;
    disable_local_loop(&mut config)?;
    enable_long_running_jobs(&mut config)?;
    enable_agent_store_sync(&mut config)?;
    enable_agent_host(&mut config)?;
    disable_agent_websocket(&mut config)?;
    log_gates("upstream", &config);
    message.config = serde_json::to_string(&config)?;
    Ok(response.with_body(encode_unary(&message, framed)))
}

fn local_response() -> Result<Response<Body>> {
    let generated_at_ms = chrono::Utc::now().timestamp_millis() as u64;
    let mut config = json!({
        "feature_gates": {},
        "dynamic_configs": {},
        "layer_configs": {},
        "user": {
            "userID": "local_ultra",
            "customIDs": { "localUserID": "local_ultra" }
        },
        "has_updates": true,
        // Cursor names this hash "djb2", but its clients compute
        // `hash * 31 + charCode` in decimal. Declaring it keeps lookups
        // pointing at the hashed keys this response emits; "none" made every
        // lookup miss after bootstrap.
        "hash_used": "djb2",
        "sdkParams": {
            "stableID": "local_ultra",
            "disableDiagnosticsLogging": true
        },
        "time": generated_at_ms
    });
    enable_agent_retries(&mut config)?;
    disable_local_loop(&mut config)?;
    enable_long_running_jobs(&mut config)?;
    enable_agent_store_sync(&mut config)?;
    enable_agent_host(&mut config)?;
    disable_agent_websocket(&mut config)?;
    log_gates("local", &config);
    let message = BootstrapStatsigResponse {
        config: serde_json::to_string(&config)?,
        generated_at_ms,
    };
    let body = message.encode_to_vec();
    let mut response = Response::new(Body::from(body.clone()));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        body.len()
            .to_string()
            .parse()
            .expect("body length is a valid header value"),
    );
    Ok(response)
}

fn enable_agent_retries(config: &mut Value) -> Result<()> {
    set_gate(config, AGENT_RETRIES_GATE, true)
}

fn disable_local_loop(config: &mut Value) -> Result<()> {
    set_gate(config, LOCAL_LOOP_GATE, false)
}

fn enable_long_running_jobs(config: &mut Value) -> Result<()> {
    set_gate(config, LONG_RUNNING_JOBS_GATE, true)
}

fn enable_agent_host(config: &mut Value) -> Result<()> {
    set_gate(config, AGENT_HOST_GATE, true)
}

fn enable_agent_store_sync(config: &mut Value) -> Result<()> {
    set_gate(config, AGENT_STORE_SYNC_GATE, true)
}

fn disable_agent_websocket(config: &mut Value) -> Result<()> {
    set_gate(config, AGENT_WEBSOCKET_GATE, false)
}

/// Applies a gate under both its canonical name and its Statsig lookup key.
/// The workbench checks the canonical name first and falls back to the hashed
/// key, while Molten looks up only the hashed key; an entry missing from the
/// path in use silently evaluates to the upstream value or the default.
/// Publishing both keys keeps every client correct.
fn set_gate(config: &mut Value, name: &str, enabled: bool) -> Result<()> {
    let hashed = statsig_key(config, name);
    let keys = if hashed == name {
        vec![name.to_owned()]
    } else {
        vec![name.to_owned(), hashed]
    };
    let root = config
        .as_object_mut()
        .ok_or_else(|| Error::Protocol("Statsig bootstrap config must be an object".into()))?;
    let gates = root
        .entry("feature_gates")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| Error::Protocol("Statsig feature_gates must be an object".into()))?;
    for key in keys {
        gates.insert(
            key.clone(),
            if enabled {
                enabled_gate(&key)
            } else {
                disabled_gate(&key)
            },
        );
    }
    Ok(())
}

fn disabled_gate(name: &str) -> Value {
    let mut gate = enabled_gate(name);
    if let Some(object) = gate.as_object_mut() {
        object.insert("value".into(), Value::Bool(false));
    }
    gate
}

fn statsig_key(config: &Value, name: &str) -> String {
    match config.get("hash_used").and_then(Value::as_str) {
        Some("djb2") => djb2(name),
        Some("sha256") => STANDARD.encode(Sha256::digest(name.as_bytes())),
        _ => name.to_owned(),
    }
}

/// Cursor's Statsig client hashes a gate name as `hash * 31 + charCode` over
/// UTF-16 code units, truncated to 32 bits, and looks the gate up by that
/// decimal string. Both the algorithm and the radix must match the client or
/// every lookup misses, which silently leaves the gate at the upstream value.
fn djb2(value: &str) -> String {
    value
        .encode_utf16()
        .fold(0_u32, |hash, character| {
            hash.wrapping_mul(31).wrapping_add(u32::from(character))
        })
        .to_string()
}

fn log_gates(source: &str, config: &Value) {
    let gates: Vec<&str> = config
        .get("feature_gates")
        .and_then(Value::as_object)
        .map(|gates| gates.keys().map(String::as_str).collect())
        .unwrap_or_default();
    let hash_used = config
        .get("hash_used")
        .and_then(Value::as_str)
        .unwrap_or("none");
    tracing::info!(
        source,
        hash_used,
        ?gates,
        "serving Cursor Statsig bootstrap"
    );
}

fn enabled_gate(name: &str) -> Value {
    json!({
        "name": name,
        "value": true,
        "rule_id": LOCAL_RULE,
        "ruleID": LOCAL_RULE,
        "group_name": LOCAL_RULE,
        "groupName": LOCAL_RULE,
        "secondary_exposures": [],
        "secondaryExposures": [],
        "undelegated_secondary_exposures": [],
        "undelegatedSecondaryExposures": [],
        "is_device_based": false,
        "isDeviceBased": false,
        "id_type": "userID",
        "idType": "userID"
    })
}

fn unary_payload(body: &Bytes) -> Result<(bool, &[u8])> {
    if body.len() < 5 {
        return Ok((false, body));
    }
    let flags = body[0];
    let length = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
    if length != body.len() - 5 {
        return Ok((false, body));
    }
    if flags != 0 {
        return Err(Error::Protocol(format!(
            "cannot patch compressed or terminal Statsig frame: flags={flags}"
        )));
    }
    Ok((true, &body[5..]))
}

fn encode_unary(message: &impl Message, framed: bool) -> Bytes {
    let payload = message.encode_to_vec();
    if !framed {
        return Bytes::from(payload);
    }
    let mut output = BytesMut::with_capacity(5 + payload.len());
    output.put_u8(0);
    output.put_u32(payload.len() as u32);
    output.extend_from_slice(&payload);
    output.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn djb2_matches_cursor_statsig_keys() {
        // Values computed with the client's own hash: `(hash * 31 + charCode)`
        // over UTF-16 code units, truncated to 32 bits, emitted in decimal.
        assert_eq!(djb2("agent_store_sync_client"), "1563501783");
        assert_eq!(djb2("cursor_agent_host"), "2516219691");
        assert_eq!(djb2("long_running_jobs"), "119294905");
        assert_eq!(djb2("nal_agent_retries"), "101914982");
        assert_eq!(djb2("agent_host_local_loop"), "1967931573");
        assert_eq!(djb2("nal_websocket_client"), "579159465");
    }

    #[test]
    fn disables_agent_websocket_gate_under_both_keys() {
        let mut config = json!({"feature_gates": {}, "hash_used": "djb2"});
        disable_agent_websocket(&mut config).unwrap();
        for key in [AGENT_WEBSOCKET_GATE, "579159465"] {
            assert_eq!(config["feature_gates"][key]["value"], Value::Bool(false));
        }
    }
}
