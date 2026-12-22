//! Publishes the configured model catalog to Cursor.
use std::{
    fs,
    io::Read,
    path::PathBuf,
    sync::{Mutex, MutexGuard, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::{Body, Bytes},
    extract::{Extension, State},
    http::{header, HeaderMap, HeaderValue, Request, Response, StatusCode},
};
use bytes::{BufMut, BytesMut};
use prost::Message;

use crate::{
    api::cursor::proxy::{self, CursorProxy},
    cursor::{protocol::proto::agent::v1 as agent, transport::TransportRegistry},
    model::{format_token_count, parse_token_count, ModelConfig},
    plugin::PluginModelDescriptor,
    Error, Result,
};

#[derive(Clone, PartialEq, Message)]
struct AvailableModelsAddition {
    #[prost(string, repeated, tag = "1")]
    model_names: Vec<String>,
    #[prost(message, repeated, tag = "2")]
    models: Vec<AvailableModel>,
    #[prost(message, optional, tag = "15")]
    display_configuration: Option<ModelPickerDisplayConfiguration>,
}

#[derive(Clone, PartialEq, Message)]
struct ModelPickerDisplayConfiguration {
    #[prost(message, optional, tag = "1")]
    routed_model_view_config: Option<RoutedModelViewConfig>,
    #[prost(message, optional, tag = "2")]
    named_models_view_config: Option<NamedModelsViewConfig>,
}

#[derive(Clone, PartialEq, Message)]
struct RoutedModelViewConfig {
    #[prost(bool, optional, tag = "5")]
    hide_routed_model_view: Option<bool>,
}

#[derive(Clone, PartialEq, Message)]
struct NamedModelsViewConfig {
    #[prost(message, optional, tag = "3")]
    named_view_to_routed_model_view_no_button: Option<NoAutoButton>,
}

#[derive(Clone, PartialEq, Message)]
struct NoAutoButton {}

impl AvailableModelsAddition {
    fn with_local_picker(mut self, local_only: bool) -> Self {
        if local_only {
            // Cursor otherwise supplies its built-in Auto display configuration.
            // Explicit NoButton also clears a previously cached Auto toggle/button.
            self.display_configuration = Some(ModelPickerDisplayConfiguration {
                routed_model_view_config: Some(RoutedModelViewConfig {
                    hide_routed_model_view: Some(true),
                }),
                named_models_view_config: Some(NamedModelsViewConfig {
                    named_view_to_routed_model_view_no_button: Some(NoAutoButton {}),
                }),
            });
        }
        self
    }
}

#[derive(Clone, PartialEq, Message)]
struct AvailableModel {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(bool, tag = "2")]
    default_on: bool,
    #[prost(bool, optional, tag = "5")]
    supports_agent: Option<bool>,
    #[prost(int32, optional, tag = "6")]
    degradation_status: Option<i32>,
    #[prost(message, optional, tag = "8")]
    tooltip_data: Option<TooltipData>,
    #[prost(bool, optional, tag = "9")]
    supports_thinking: Option<bool>,
    #[prost(bool, optional, tag = "10")]
    supports_images: Option<bool>,
    #[prost(bool, optional, tag = "14")]
    supports_max_mode: Option<bool>,
    #[prost(string, optional, tag = "17")]
    client_display_name: Option<String>,
    #[prost(string, optional, tag = "18")]
    server_model_name: Option<String>,
    #[prost(bool, optional, tag = "19")]
    supports_non_max_mode: Option<bool>,
    #[prost(message, optional, tag = "20")]
    tooltip_data_for_max_mode: Option<TooltipData>,
    #[prost(bool, optional, tag = "21")]
    is_recommended_for_background_composer: Option<bool>,
    #[prost(bool, optional, tag = "22")]
    supports_plan_mode: Option<bool>,
    #[prost(string, optional, tag = "24")]
    inputbox_short_model_name: Option<String>,
    #[prost(bool, optional, tag = "25")]
    supports_sandboxing: Option<bool>,
    #[prost(bool, optional, tag = "26")]
    supports_cmd_k: Option<bool>,
    #[prost(message, repeated, tag = "29")]
    parameter_definitions: Vec<ModelParameterDefinition>,
    #[prost(message, repeated, tag = "30")]
    variants: Vec<ModelVariant>,
    #[prost(string, repeated, tag = "36")]
    legacy_slugs: Vec<String>,
    #[prost(string, repeated, tag = "37")]
    id_aliases: Vec<String>,
    #[prost(int32, optional, tag = "38")]
    named_model_section_index: Option<i32>,
    #[prost(string, optional, tag = "41")]
    vendor_name: Option<String>,
    #[prost(message, optional, tag = "42")]
    vendor: Option<AvailableModelVendor>,
    /// Lets Cursor/Grok Build enable Run Mode "Auto-Review": the client only
    /// offers it when at least one model in the catalogue declares it. The
    /// bridge engine implements the server-side classifier gate for these
    /// models (official Cursor classifier by default, Magpie classifier when
    /// configured in the bridge console).
    #[prost(bool, optional, tag = "45")]
    supports_smart_mode_classifier: Option<bool>,
    #[prost(message, repeated, tag = "48")]
    model_picker_badges: Vec<ModelPickerBadge>,
}

#[derive(Clone, PartialEq, Message)]
struct TooltipData {
    #[prost(string, optional, tag = "7")]
    markdown_content: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct ModelParameterDefinition {
    #[prost(string, tag = "1")]
    id: String,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(string, optional, tag = "3")]
    markdown_tooltip: Option<String>,
    #[prost(message, optional, tag = "4")]
    parameter_type: Option<ModelParameterType>,
    #[prost(bool, optional, tag = "5")]
    is_cycleable_by_hotkey: Option<bool>,
}

#[derive(Clone, PartialEq, Message)]
struct ModelParameterType {
    #[prost(message, optional, tag = "1")]
    boolean_parameter: Option<BooleanParameter>,
    #[prost(message, optional, tag = "2")]
    enum_parameter: Option<EnumParameter>,
}

#[derive(Clone, PartialEq, Message)]
struct BooleanParameter {
    #[prost(message, repeated, tag = "1")]
    values: Vec<BooleanParameterValue>,
}

#[derive(Clone, PartialEq, Message)]
struct BooleanParameterValue {
    #[prost(string, tag = "1")]
    value: String,
    #[prost(string, optional, tag = "2")]
    display_name: Option<String>,
    #[prost(bool, optional, tag = "3")]
    increases_model_cost: Option<bool>,
}

#[derive(Clone, PartialEq, Message)]
struct EnumParameter {
    #[prost(message, repeated, tag = "1")]
    values: Vec<EnumParameterValue>,
}

#[derive(Clone, PartialEq, Message)]
struct EnumParameterValue {
    #[prost(string, tag = "1")]
    value: String,
    #[prost(string, optional, tag = "2")]
    display_name: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct ModelVariant {
    #[prost(message, repeated, tag = "1")]
    parameter_values: Vec<ModelParameterValue>,
    #[prost(string, tag = "2")]
    display_name: String,
    #[prost(bool, tag = "3")]
    is_max_mode: bool,
    #[prost(bool, optional, tag = "4")]
    is_default_max_config: Option<bool>,
    #[prost(bool, optional, tag = "5")]
    is_default_non_max_config: Option<bool>,
    #[prost(message, optional, tag = "6")]
    tooltip_data: Option<TooltipData>,
    #[prost(string, optional, tag = "8")]
    display_name_outside_picker: Option<String>,
    #[prost(string, optional, tag = "9")]
    variant_string_representation: Option<String>,
    #[prost(string, optional, tag = "11")]
    legacy_slug: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct ModelParameterValue {
    #[prost(string, tag = "1")]
    id: String,
    #[prost(string, tag = "2")]
    value: String,
}

#[derive(Clone, PartialEq, Message)]
struct ModelPickerBadge {
    #[prost(string, tag = "1")]
    label: String,
    #[prost(int32, tag = "2")]
    variant: i32,
    #[prost(bool, tag = "3")]
    dismiss_on_selection: bool,
}

#[derive(Clone, PartialEq, Message)]
struct AvailableModelVendor {
    #[prost(int32, tag = "1")]
    id: i32,
    #[prost(string, tag = "2")]
    display_name: String,
}

#[derive(Clone, PartialEq, Message)]
struct UsableModelsAddition {
    #[prost(message, repeated, tag = "1")]
    models: Vec<agent::ModelDetails>,
}

#[derive(Clone, PartialEq, Message)]
struct DefaultModelResponse {
    #[prost(string, tag = "1")]
    model: String,
    #[prost(string, tag = "2")]
    thinking_model: String,
    #[prost(bool, tag = "3")]
    max_mode: bool,
    #[prost(string, tag = "4")]
    next_default_set_date: String,
}

#[derive(Clone, PartialEq, Message)]
struct DefaultModelNudgeDataResponse {
    #[prost(string, tag = "1")]
    nudge_date: String,
    #[prost(bool, tag = "2")]
    should_default_switch_on_new_chat: bool,
    #[prost(string, repeated, tag = "3")]
    models_with_no_default_switch: Vec<String>,
    #[prost(string, tag = "4")]
    conversion_model_override: String,
}

const CLI_LOCAL_MODEL_API_KEY: &str = "cursor-byok-local";

const CONTEXTS: [(&str, &str); 5] = [
    ("200k", "200K"),
    ("356k", "356K"),
    ("500k", "500K"),
    ("800k", "800K"),
    ("1m", "1M"),
];
const EFFORTS: [(&str, &str); 5] = [
    ("low", "Low"),
    ("medium", "Medium"),
    ("high", "High"),
    ("xhigh", "Extra High"),
    ("max", "Max"),
];
const DEFAULT_CONTEXT: &str = "200k";

fn variant_string(name: &str, context: &str, effort: Option<&str>, fast: bool) -> String {
    match effort {
        Some(effort) => format!("{name}[context={context},reasoning={effort},fast={fast}]"),
        None => format!("{name}[context={context},fast={fast}]"),
    }
}

fn context_options(context_window_tokens: Option<u64>) -> Vec<(String, String)> {
    let mut contexts = CONTEXTS
        .into_iter()
        .map(|(value, display_name)| (value.to_owned(), display_name.to_owned()))
        .collect::<Vec<_>>();
    if let Some(tokens) = context_window_tokens.filter(|tokens| *tokens > 0) {
        let value = tokens.to_string();
        let duplicate = contexts
            .iter()
            .any(|(existing, _)| parse_token_count(existing) == Some(tokens));
        if !duplicate {
            contexts.push((value, format!("{} (Custom)", format_token_count(tokens))));
        }
    }
    contexts
}

/// Context value of the model's default variant. It follows the declared
/// window (issue #55): an exact match against the standard choices (1M →
/// "1m", 500K → "500k"), otherwise the custom numeric value that
/// `context_options()` adds (for example "128000"). Models without a declared
/// window keep the 200K default.
fn default_context_value(context_window_tokens: Option<u64>) -> String {
    let Some(tokens) = context_window_tokens.filter(|tokens| *tokens > 0) else {
        return DEFAULT_CONTEXT.to_owned();
    };
    CONTEXTS
        .into_iter()
        .find(|(value, _)| parse_token_count(value) == Some(tokens))
        .map(|(value, _)| value.to_owned())
        .unwrap_or_else(|| tokens.to_string())
}

/// Restrict a dedicated bridge to its own provider catalogue.
#[derive(Clone, Copy)]
pub struct LocalCatalogOnly;

/// How long a cached official catalogue stays usable after the last successful
/// upstream response. Long enough to bridge restarts and transient upstream
/// outages; authentication rejections never read the cache, so a signed-out
/// user never sees subscription models.
const CATALOG_CACHE_TTL: Duration = Duration::from_secs(30 * 24 * 60 * 60);
/// Official catalogue fetches block the model picker and every run start when
/// the upstream is unreachable. Wait only briefly and fall back to the cached
/// or local catalogue instead of letting the OS TCP timeout (~90 s on Windows)
/// stall the whole client (issue #52).
const CATALOG_UPSTREAM_TIMEOUT: Duration = Duration::from_secs(4);
const CATALOG_CACHE_MAGIC: &[u8; 5] = b"MCAT1";

#[derive(Clone)]
struct CachedCatalogue {
    framed: bool,
    content_type: Option<String>,
    saved_at_ms: u64,
    payload: Bytes,
}

struct CacheState {
    entry: Option<CachedCatalogue>,
    disk_checked: bool,
}

/// Remembers the last successful official catalogue payload for one endpoint.
///
/// When the official catalogue request fails (network error, 5xx, 429 or an
/// undecodable frame) the fallback merges this cached official payload with
/// the current local catalogue instead of answering with a local-only one.
/// A local-only response is a complete, valid catalogue for the client: it
/// drops the disabled-model preferences of every missing official model and
/// resets a selected official model back to Auto (issue #40).
pub(crate) struct CatalogCache {
    key: &'static str,
    file: Option<PathBuf>,
    state: Mutex<CacheState>,
}

impl CatalogCache {
    #[cfg(test)]
    fn memory(key: &'static str) -> Self {
        Self {
            key,
            file: None,
            state: Mutex::new(CacheState {
                entry: None,
                disk_checked: true,
            }),
        }
    }

    fn managed(key: &'static str) -> Self {
        // 不在构造时创建目录：默认（仅本地目录）模式从不写入缓存。
        // 轻量模式只保留内存缓存，不向磁盘写官方目录快照。
        let file = if crate::config::lite_mode() {
            None
        } else {
            crate::config::managed_data_dir()
                .ok()
                .map(|dir| dir.join("model-catalog").join(format!("{key}.bin")))
        };
        Self {
            key,
            file: file.clone(),
            state: Mutex::new(CacheState {
                entry: None,
                disk_checked: file.is_none(),
            }),
        }
    }

    #[cfg(test)]
    fn with_dir(key: &'static str, dir: &std::path::Path) -> Self {
        let file = Some(dir.join(format!("{key}.bin")));
        Self {
            key,
            file: file.clone(),
            state: Mutex::new(CacheState {
                entry: None,
                disk_checked: file.is_none(),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, CacheState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn store(&self, framed: bool, payload: &[u8], content_type: Option<&str>, saved_at_ms: u64) {
        if payload.is_empty() {
            return;
        }
        let entry = CachedCatalogue {
            framed,
            content_type: content_type.map(str::to_owned),
            saved_at_ms,
            payload: Bytes::copy_from_slice(payload),
        };
        let encoded = encode_cached_catalogue(&entry);
        let mut state = self.lock();
        state.entry = Some(entry);
        state.disk_checked = true;
        let Some(file) = self.file.as_deref() else {
            return;
        };
        if let Some(parent) = file.parent() {
            if let Err(error) = fs::create_dir_all(parent) {
                tracing::warn!(
                    %error,
                    key = self.key,
                    path = %parent.display(),
                    "cannot create catalogue cache directory"
                );
                return;
            }
        }
        let temporary = file.with_extension("bin.tmp");
        if let Err(error) =
            fs::write(&temporary, &encoded).and_then(|()| fs::rename(&temporary, file))
        {
            tracing::warn!(
                %error,
                key = self.key,
                path = %file.display(),
                "cannot persist official catalogue cache"
            );
        }
    }

    fn load(&self, now_ms: u64) -> Option<CachedCatalogue> {
        let mut state = self.lock();
        if !state.disk_checked {
            state.disk_checked = true;
            if let Some(file) = self.file.as_deref() {
                match fs::read(file) {
                    Ok(bytes) => match decode_cached_catalogue(&bytes) {
                        Some(entry) => state.entry = Some(entry),
                        None => tracing::warn!(
                            key = self.key,
                            path = %file.display(),
                            "ignoring malformed official catalogue cache"
                        ),
                    },
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => tracing::warn!(
                        %error,
                        key = self.key,
                        path = %file.display(),
                        "cannot read official catalogue cache"
                    ),
                }
            }
        }
        let entry = state.entry.clone()?;
        if now_ms.saturating_sub(entry.saved_at_ms) > CATALOG_CACHE_TTL.as_millis() as u64 {
            state.entry = None;
            return None;
        }
        Some(entry)
    }
}

fn available_catalog_cache() -> &'static CatalogCache {
    static CACHE: OnceLock<CatalogCache> = OnceLock::new();
    CACHE.get_or_init(|| CatalogCache::managed("available_models"))
}

fn usable_catalog_cache() -> &'static CatalogCache {
    static CACHE: OnceLock<CatalogCache> = OnceLock::new();
    CACHE.get_or_init(|| CatalogCache::managed("usable_models"))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn encode_cached_catalogue(entry: &CachedCatalogue) -> Vec<u8> {
    let content_type = entry.content_type.as_deref().unwrap_or("").as_bytes();
    let content_type = &content_type[..content_type.len().min(u16::MAX as usize)];
    let mut out = Vec::with_capacity(16 + content_type.len() + entry.payload.len());
    out.extend_from_slice(CATALOG_CACHE_MAGIC);
    out.push(u8::from(entry.framed));
    out.extend_from_slice(&entry.saved_at_ms.to_be_bytes());
    out.extend_from_slice(&(content_type.len() as u16).to_be_bytes());
    out.extend_from_slice(content_type);
    out.extend_from_slice(&entry.payload);
    out
}

fn decode_cached_catalogue(bytes: &[u8]) -> Option<CachedCatalogue> {
    if bytes.len() < 16 || &bytes[..5] != CATALOG_CACHE_MAGIC {
        return None;
    }
    let framed = match bytes[5] {
        0 => false,
        1 => true,
        _ => return None,
    };
    let saved_at_ms = u64::from_be_bytes(bytes[6..14].try_into().ok()?);
    if saved_at_ms == 0 {
        return None;
    }
    let content_type_len = u16::from_be_bytes(bytes[14..16].try_into().ok()?) as usize;
    let content_type_end = 16usize.checked_add(content_type_len)?;
    if content_type_end >= bytes.len() {
        return None;
    }
    let content_type = std::str::from_utf8(&bytes[16..content_type_end])
        .ok()
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    Some(CachedCatalogue {
        framed,
        content_type,
        saved_at_ms,
        payload: Bytes::copy_from_slice(&bytes[content_type_end..]),
    })
}

/// Transient upstream failures fall back to the cached official catalogue;
/// authentication and permission failures (`401`/`403` and other client
/// errors) keep the historical local-only fallback so subscription models are
/// not resurrected for a signed-out or unauthorized user.
fn fallback_uses_cache(status: StatusCode) -> bool {
    status.is_server_error()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
}

fn response_content_type(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
}

pub async fn available_models(
    State(registry): State<TransportRegistry>,
    Extension(proxy): Extension<CursorProxy>,
    local_only: Option<Extension<LocalCatalogOnly>>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let models = registry.store().models().await?;
    let aliases = registry.store().model_aliases().await?;
    let plugin_models = match registry.plugins() {
        Some(plugins) => plugins.configured_models().await,
        None => Vec::new(),
    };
    tracing::info!(
        model_count = models.len(),
        plugin_model_count = plugin_models.len(),
        "appending BYOK models to Cursor AvailableModels"
    );
    let mut available_models = models
        .iter()
        .map(|model| {
            available_model(
                model,
                aliases
                    .get(&model.model_hash)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]),
            )
        })
        .collect::<Vec<_>>();
    available_models.extend(plugin_models.iter().map(available_plugin_model));
    let local = AvailableModelsAddition {
        model_names: models
            .iter()
            .map(|model| model.model_hash.clone())
            .chain(plugin_models.iter().map(|model| model.id.clone()))
            .collect(),
        models: available_models,
        ..Default::default()
    }
    .with_local_picker(local_only.is_some())
    .encode_to_vec();
    catalog_response(
        local,
        local_only,
        available_catalog_cache(),
        proxy::forward_buffered(&proxy, request),
    )
    .await
}

pub async fn usable_models(
    State(registry): State<TransportRegistry>,
    Extension(proxy): Extension<CursorProxy>,
    local_only: Option<Extension<LocalCatalogOnly>>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let models = registry.store().models().await?;
    let plugin_models = match registry.plugins() {
        Some(plugins) => plugins.configured_models().await,
        None => Vec::new(),
    };
    tracing::info!(
        model_count = models.len(),
        plugin_model_count = plugin_models.len(),
        "appending BYOK models to Cursor GetUsableModels"
    );
    let local = UsableModelsAddition {
        models: models
            .iter()
            .map(usable_model)
            .chain(plugin_models.iter().map(usable_plugin_model))
            .collect(),
    }
    .encode_to_vec();
    catalog_response(
        local,
        local_only,
        usable_catalog_cache(),
        proxy::forward_buffered(&proxy, request),
    )
    .await
}

pub async fn default_model_for_cli(
    State(registry): State<TransportRegistry>,
) -> Result<Response<Body>> {
    let models = registry.store().models().await?;
    let plugin_models = configured_plugin_models(&registry).await;
    let default_hash = registry.store().bridge_default_model_hash().await?;
    Ok(local_response(
        agent::GetDefaultModelForCliResponse {
            model: default_model_details(&models, &plugin_models, default_hash.as_deref()),
        }
        .encode_to_vec(),
    ))
}

pub async fn default_model(State(registry): State<TransportRegistry>) -> Result<Response<Body>> {
    let models = registry.store().models().await?;
    let plugin_models = configured_plugin_models(&registry).await;
    let default_hash = registry.store().bridge_default_model_hash().await?;
    Ok(local_response(
        default_model_response(&models, &plugin_models, default_hash.as_deref()).encode_to_vec(),
    ))
}

pub async fn default_model_nudge(
    State(registry): State<TransportRegistry>,
) -> Result<Response<Body>> {
    let models = registry.store().models().await?;
    let plugin_models = configured_plugin_models(&registry).await;
    Ok(local_response(
        default_model_nudge_response(&models, &plugin_models).encode_to_vec(),
    ))
}

async fn configured_plugin_models(registry: &TransportRegistry) -> Vec<PluginModelDescriptor> {
    match registry.plugins() {
        Some(plugins) => plugins.configured_models().await,
        None => Vec::new(),
    }
}

/// The selected model (bridge default hash) wins the default-model lookup
/// even when the catalogue order puts another model first; unknown hashes or a
/// missing selection keep the historical first-row fallback.
fn pick_default_model<'a>(
    models: &'a [ModelConfig],
    default_hash: Option<&str>,
) -> Option<&'a ModelConfig> {
    default_hash
        .and_then(|hash| models.iter().find(|model| model.model_hash == hash))
        .or_else(|| models.first())
}

fn default_model_details(
    models: &[ModelConfig],
    plugin_models: &[PluginModelDescriptor],
    default_hash: Option<&str>,
) -> Option<agent::ModelDetails> {
    pick_default_model(models, default_hash)
        .map(usable_model)
        .or_else(|| plugin_models.first().map(usable_plugin_model))
}

fn default_model_id<'a>(
    models: &'a [ModelConfig],
    plugin_models: &'a [PluginModelDescriptor],
    default_hash: Option<&str>,
) -> &'a str {
    pick_default_model(models, default_hash)
        .map(|model| model.model_hash.as_str())
        .or_else(|| plugin_models.first().map(|model| model.id.as_str()))
        .unwrap_or_default()
}

fn default_model_response(
    models: &[ModelConfig],
    plugin_models: &[PluginModelDescriptor],
    default_hash: Option<&str>,
) -> DefaultModelResponse {
    let model = default_model_id(models, plugin_models, default_hash).to_owned();
    DefaultModelResponse {
        thinking_model: model.clone(),
        model,
        max_mode: false,
        next_default_set_date: String::new(),
    }
}

fn default_model_nudge_response(
    models: &[ModelConfig],
    plugin_models: &[PluginModelDescriptor],
) -> DefaultModelNudgeDataResponse {
    DefaultModelNudgeDataResponse {
        nudge_date: "0".into(),
        should_default_switch_on_new_chat: false,
        models_with_no_default_switch: models
            .iter()
            .map(|model| model.model_hash.clone())
            .chain(plugin_models.iter().map(|model| model.id.clone()))
            .collect(),
        conversion_model_override: String::new(),
    }
}

async fn catalog_response(
    local: Vec<u8>,
    local_only: Option<Extension<LocalCatalogOnly>>,
    cache: &CatalogCache,
    upstream: impl std::future::Future<Output = Result<proxy::BufferedResponse>>,
) -> Result<Response<Body>> {
    catalog_response_with_timeout(local, local_only, cache, upstream, CATALOG_UPSTREAM_TIMEOUT)
        .await
}

async fn catalog_response_with_timeout(
    local: Vec<u8>,
    local_only: Option<Extension<LocalCatalogOnly>>,
    cache: &CatalogCache,
    upstream: impl std::future::Future<Output = Result<proxy::BufferedResponse>>,
    timeout: Duration,
) -> Result<Response<Body>> {
    if local_only.is_some() {
        return Ok(local_response(local));
    }
    let upstream = match tokio::time::timeout(timeout, upstream).await {
        Ok(result) => result,
        Err(_) => {
            tracing::warn!(
                timeout_ms = timeout.as_millis() as u64,
                "Cursor catalog upstream timed out"
            );
            return Ok(cached_or_local_response(
                cache,
                local,
                "Cursor catalog upstream timed out",
            ));
        }
    };
    match upstream {
        Ok(upstream) if upstream.status.is_success() => match unary_payload(&upstream.body) {
            Ok((framed, payload)) => {
                cache.store(
                    framed,
                    &payload,
                    response_content_type(&upstream.headers),
                    now_ms(),
                );
                Ok(merge_buffered(upstream, framed, &payload, &local))
            }
            // 合并失败（压缩帧解压失败、无法解析的上游报文等）不能把 500
            // 抛给 Cursor，否则模型菜单会整体不可用；有缓存时使用上一次的
            // 官方目录，避免纯本地目录让客户端清掉官方模型偏好（issue #40）。
            Err(error) => {
                tracing::warn!(%error, "Cursor catalog merge failed");
                Ok(cached_or_local_response(
                    cache,
                    local,
                    "Cursor catalog merge failed",
                ))
            }
        },
        Ok(upstream) if fallback_uses_cache(upstream.status) => {
            tracing::warn!(
                status = %upstream.status,
                "Cursor catalog upstream rejected request"
            );
            Ok(cached_or_local_response(
                cache,
                local,
                "Cursor catalog upstream rejected request",
            ))
        }
        Ok(upstream) => {
            // 401/403 等鉴权或客户端错误不读取缓存：登出或无权限的用户
            // 不应看到订阅模型。
            tracing::warn!(
                status = %upstream.status,
                "Cursor catalog upstream rejected request; using local catalog"
            );
            Ok(local_response(local))
        }
        Err(error) => {
            tracing::warn!(%error, "Cursor catalog upstream unavailable");
            Ok(cached_or_local_response(
                cache,
                local,
                "Cursor catalog upstream unavailable",
            ))
        }
    }
}

fn cached_or_local_response(cache: &CatalogCache, local: Vec<u8>, reason: &str) -> Response<Body> {
    let Some(entry) = cache.load(now_ms()) else {
        tracing::warn!("{}; using local catalog", reason);
        return local_response(local);
    };
    tracing::warn!(
        saved_at_ms = entry.saved_at_ms,
        "{}; using cached official catalog",
        reason
    );
    let mut headers = HeaderMap::new();
    let content_type = entry.content_type.as_deref().unwrap_or("application/proto");
    if let Ok(value) = HeaderValue::from_str(content_type) {
        headers.insert(header::CONTENT_TYPE, value);
    }
    let upstream = proxy::BufferedResponse {
        status: StatusCode::OK,
        headers,
        body: Bytes::new(),
    };
    upstream.with_body(merged_body(entry.framed, &entry.payload, &local))
}

fn merge_buffered(
    upstream: proxy::BufferedResponse,
    framed: bool,
    payload: &[u8],
    extra: &[u8],
) -> Response<Body> {
    upstream.with_body(merged_body(framed, payload, extra))
}

fn merged_body(framed: bool, payload: &[u8], extra: &[u8]) -> Bytes {
    if framed {
        let mut merged = BytesMut::with_capacity(5 + payload.len() + extra.len());
        merged.put_u8(0);
        merged.put_u32((payload.len() + extra.len()) as u32);
        merged.extend_from_slice(payload);
        merged.extend_from_slice(extra);
        merged.freeze()
    } else {
        let mut merged = BytesMut::with_capacity(payload.len() + extra.len());
        merged.extend_from_slice(payload);
        merged.extend_from_slice(extra);
        merged.freeze()
    }
}

fn local_response(body: Vec<u8>) -> Response<Body> {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    response
}

fn unary_payload(body: &Bytes) -> Result<(bool, Bytes)> {
    if body.len() < 5 {
        return Ok((false, body.clone()));
    }
    let flags = body[0];
    let length = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
    if length != body.len() - 5 {
        return Ok((false, body.clone()));
    }
    match flags {
        0 => Ok((true, body.slice(5..))),
        // Connect/gRPC 压缩帧（flag bit 0）：请求已声明 identity，但个别
        // 代理仍会压缩；解压后按未压缩帧合并返回。
        1 => {
            let mut decoder = flate2::read::GzDecoder::new(&body[5..]);
            let mut payload = Vec::new();
            decoder.read_to_end(&mut payload).map_err(|error| {
                Error::Protocol(format!("cannot decompress model catalog frame: {error}"))
            })?;
            Ok((true, Bytes::from(payload)))
        }
        _ => Err(Error::Protocol(format!(
            "cannot merge compressed or terminal model catalog frame: flags={flags}"
        ))),
    }
}

fn available_model(model: &ModelConfig, aliases: &[String]) -> AvailableModel {
    let contexts = context_options(model.context_window_tokens);
    let default_context = default_context_value(model.context_window_tokens);
    let tooltip = model_tooltip(model);
    let variants = model_variants(
        &model.model_hash,
        &model.display_name,
        &tooltip,
        &contexts,
        true,
        &default_context,
    );
    let legacy_slugs = variants
        .iter()
        .filter_map(|variant| variant.legacy_slug.clone())
        .collect();
    AvailableModel {
        name: model.model_hash.clone(),
        default_on: true,
        supports_agent: Some(true),
        degradation_status: Some(0),
        tooltip_data: Some(tooltip.clone()),
        supports_thinking: Some(true),
        supports_images: Some(true),
        supports_max_mode: Some(true),
        client_display_name: Some(model.display_name.clone()),
        server_model_name: Some(model.model_hash.clone()),
        supports_non_max_mode: Some(true),
        tooltip_data_for_max_mode: Some(tooltip),
        is_recommended_for_background_composer: Some(false),
        supports_plan_mode: Some(true),
        inputbox_short_model_name: Some(model.display_name.clone()),
        supports_sandboxing: Some(true),
        supports_cmd_k: Some(false),
        parameter_definitions: model_parameters(&contexts, true),
        variants,
        legacy_slugs,
        id_aliases: aliases.to_vec(),
        named_model_section_index: Some(1),
        vendor_name: Some("cursor".into()),
        vendor: Some(AvailableModelVendor {
            id: 6,
            display_name: "Cursor".into(),
        }),
        supports_smart_mode_classifier: Some(true),
        model_picker_badges: vec![ModelPickerBadge {
            label: model
                .group_name
                .clone()
                .unwrap_or_else(|| provider_host(&model.base_url)),
            variant: 1,
            dismiss_on_selection: false,
        }],
    }
}

/// 徽章回退标签:base_url 的主机名。入库时已校验为带主机的 HTTP(S) URL,
/// 解析失败仅是理论分支,此时原样返回 base_url。
fn provider_host(base_url: &str) -> String {
    reqwest::Url::parse(base_url.trim())
        .ok()
        .and_then(|url| url.host_str().map(str::to_lowercase))
        .unwrap_or_else(|| base_url.trim().into())
}

fn model_parameters(
    contexts: &[(String, String)],
    thinking: bool,
) -> Vec<ModelParameterDefinition> {
    let mut parameters = vec![ModelParameterDefinition {
        id: "context".into(),
        name: "Context".into(),
        markdown_tooltip: Some("Context size used to trigger conversation compaction.".into()),
        parameter_type: Some(ModelParameterType {
            boolean_parameter: None,
            enum_parameter: Some(EnumParameter {
                values: contexts
                    .iter()
                    .map(|(value, display_name)| EnumParameterValue {
                        value: value.clone(),
                        display_name: Some(display_name.clone()),
                    })
                    .collect(),
            }),
        }),
        is_cycleable_by_hotkey: Some(false),
    }];
    if thinking {
        parameters.push(ModelParameterDefinition {
            id: "reasoning".into(),
            name: "Effort".into(),
            markdown_tooltip: Some("Effort the model uses to generate its response.".into()),
            parameter_type: Some(ModelParameterType {
                boolean_parameter: None,
                enum_parameter: Some(EnumParameter {
                    values: EFFORTS
                        .into_iter()
                        .map(|(value, display_name)| EnumParameterValue {
                            value: value.into(),
                            display_name: Some(display_name.into()),
                        })
                        .collect(),
                }),
            }),
            is_cycleable_by_hotkey: Some(true),
        });
    }
    parameters.push(ModelParameterDefinition {
        id: "fast".into(),
        name: "Fast".into(),
        markdown_tooltip: Some("Significantly faster but consumes more usage".into()),
        parameter_type: Some(ModelParameterType {
            boolean_parameter: Some(BooleanParameter {
                values: vec![
                    BooleanParameterValue {
                        value: "false".into(),
                        display_name: None,
                        increases_model_cost: None,
                    },
                    BooleanParameterValue {
                        value: "true".into(),
                        display_name: Some("Fast".into()),
                        increases_model_cost: Some(true),
                    },
                ],
            }),
            enum_parameter: None,
        }),
        is_cycleable_by_hotkey: Some(false),
    });
    parameters
}

fn model_variants(
    name: &str,
    display_name: &str,
    tooltip: &TooltipData,
    contexts: &[(String, String)],
    thinking: bool,
    default_context: &str,
) -> Vec<ModelVariant> {
    // 非思考模型没有 Effort 轴,变体网格只剩 Context × Fast。
    let efforts: &[Option<(&str, &str)>] = if thinking {
        &[
            Some(EFFORTS[0]),
            Some(EFFORTS[1]),
            Some(EFFORTS[2]),
            Some(EFFORTS[3]),
            Some(EFFORTS[4]),
        ]
    } else {
        &[None]
    };
    let mut variants = Vec::with_capacity(contexts.len() * efforts.len() * 2);
    for (context, context_name) in contexts {
        for effort in efforts {
            for fast in [false, true] {
                variants.push(model_variant(
                    name,
                    display_name,
                    tooltip,
                    (context, context_name),
                    *effort,
                    fast,
                    default_context,
                ));
            }
        }
    }
    variants
}

fn model_variant(
    name: &str,
    display_name: &str,
    tooltip: &TooltipData,
    context: (&str, &str),
    effort: Option<(&str, &str)>,
    fast: bool,
    default_context: &str,
) -> ModelVariant {
    let (context, context_name) = context;
    let mut suffix = Vec::with_capacity(3);
    if context != default_context {
        suffix.push(context_name);
    }
    if let Some((_, effort_name)) = effort {
        suffix.push(effort_name);
    }
    if fast {
        suffix.push("Fast");
    }
    let suffix = suffix.join(" ");
    let display_name = if suffix.is_empty() {
        display_name.to_owned()
    } else {
        format!(
            "{display_name} <span style=\"color: var(--cursor-text-tertiary);\">{suffix}</span>"
        )
    };
    let is_default =
        context == default_context && !fast && effort.is_none_or(|(effort, _)| effort == "high");
    let mut parameter_values = vec![ModelParameterValue {
        id: "context".into(),
        value: context.into(),
    }];
    if let Some((effort, _)) = effort {
        parameter_values.push(ModelParameterValue {
            id: "reasoning".into(),
            value: effort.into(),
        });
    }
    parameter_values.push(ModelParameterValue {
        id: "fast".into(),
        value: fast.to_string(),
    });
    ModelVariant {
        parameter_values,
        display_name: display_name.clone(),
        is_max_mode: false,
        is_default_max_config: is_default.then_some(true),
        is_default_non_max_config: is_default.then_some(true),
        tooltip_data: Some(tooltip.clone()),
        display_name_outside_picker: Some(display_name),
        variant_string_representation: Some(variant_string(
            name,
            context,
            effort.map(|(effort, _)| effort),
            fast,
        )),
        legacy_slug: Some(format!(
            "{name}-{context}{}{}",
            effort
                .map(|(effort, _)| format!("-{effort}"))
                .unwrap_or_default(),
            if fast { "-fast" } else { "" }
        )),
    }
}

fn model_tooltip(model: &ModelConfig) -> TooltipData {
    TooltipData {
        markdown_content: Some(model.tooltip_data.clone()),
    }
}

fn available_plugin_model(model: &PluginModelDescriptor) -> AvailableModel {
    let tooltip = TooltipData {
        markdown_content: model.description.clone(),
    };
    // Effort 与上下文档位由宿主统一提供,与内置模型一致;插件不再声明这两项。
    let contexts = context_options(None);
    let variants = model_variants(
        &model.id,
        &model.display_name,
        &tooltip,
        &contexts,
        true,
        DEFAULT_CONTEXT,
    );
    let legacy_slugs = variants
        .iter()
        .filter_map(|variant| variant.legacy_slug.clone())
        .collect();
    AvailableModel {
        name: model.id.clone(),
        default_on: true,
        supports_agent: Some(true),
        degradation_status: Some(0),
        tooltip_data: Some(tooltip.clone()),
        supports_thinking: Some(true),
        supports_images: Some(model.images),
        supports_max_mode: Some(false),
        client_display_name: Some(model.display_name.clone()),
        server_model_name: Some(model.id.clone()),
        supports_non_max_mode: Some(true),
        tooltip_data_for_max_mode: Some(tooltip.clone()),
        is_recommended_for_background_composer: Some(false),
        supports_plan_mode: Some(true),
        inputbox_short_model_name: Some(model.display_name.clone()),
        supports_sandboxing: Some(true),
        supports_cmd_k: Some(false),
        parameter_definitions: model_parameters(&contexts, true),
        variants,
        legacy_slugs,
        id_aliases: Vec::new(),
        named_model_section_index: Some(1),
        vendor_name: Some(model.provider_type.clone()),
        vendor: Some(AvailableModelVendor {
            id: 6,
            display_name: model.provider_type.clone(),
        }),
        supports_smart_mode_classifier: Some(true),
        model_picker_badges: vec![ModelPickerBadge {
            label: model.plugin_name.clone(),
            variant: 1,
            dismiss_on_selection: false,
        }],
    }
}

fn cli_local_model_credentials() -> agent::model_details::Credentials {
    agent::model_details::Credentials::ApiKeyCredentials(agent::ApiKeyCredentials {
        api_key: CLI_LOCAL_MODEL_API_KEY.into(),
        base_url: None,
    })
}

fn usable_plugin_model(model: &PluginModelDescriptor) -> agent::ModelDetails {
    agent::ModelDetails {
        model_id: model.id.clone(),
        display_model_id: model.id.clone(),
        display_name: model.display_name.clone(),
        display_name_short: model.display_name.clone(),
        thinking_details: Some(agent::ThinkingDetails::default()),
        credentials: Some(cli_local_model_credentials()),
        ..Default::default()
    }
}

fn usable_model(model: &ModelConfig) -> agent::ModelDetails {
    agent::ModelDetails {
        model_id: model.model_hash.clone(),
        display_model_id: model.model_hash.clone(),
        display_name: model.display_name.clone(),
        display_name_short: model.display_name.clone(),
        thinking_details: Some(agent::ThinkingDetails::default()),
        credentials: Some(cli_local_model_credentials()),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ModelType, OPENAI_CHAT_ENDPOINT};

    fn model() -> ModelConfig {
        ModelConfig {
            model_hash: "local-model-hash".into(),
            sort_order: 0,
            display_name: "Local Model".into(),
            group_name: None,
            model_type: ModelType::OpenAi,
            base_url: "https://provider.example/v1/chat/completions".into(),
            use_full_url: true,
            api_key: "provider-secret".into(),
            tooltip_data: "Local Model".into(),
            model_id: "upstream-model".into(),
            reasoning_effort: None,
            openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: None,
            max_completion_tokens: None,
            anthropic_max_tokens: None,
            anthropic_thinking_effort: None,
            thinking_budget_tokens: None,
            created_at_ms: 0,
            updated_at_ms: 0,
        }
    }

    #[test]
    fn local_models_declare_auto_review_classifier_support() {
        // Cursor/Grok Build only offers Run Mode "Auto-Review" when a model in
        // AvailableModels declares supports_smart_mode_classifier (tag 45).
        assert_eq!(
            available_model(&model(), &[]).supports_smart_mode_classifier,
            Some(true)
        );
    }

    #[test]
    fn available_model_exposes_route_identity_display_name_and_aliases() {
        let model = model();
        let renamed = ModelConfig {
            display_name: "Renamed".into(),
            ..model.clone()
        };
        let available = available_model(&renamed, &["legacy-hash".into()]);
        assert_eq!(available.name, "local-model-hash");
        assert_eq!(available.client_display_name.as_deref(), Some("Renamed"));
        assert_eq!(available.id_aliases, vec!["legacy-hash".to_string()]);
        assert_eq!(available_model(&model, &[]).name, available.name);
    }

    fn variant_value<'a>(variant: &'a ModelVariant, id: &str) -> Option<&'a str> {
        variant
            .parameter_values
            .iter()
            .find(|value| value.id == id)
            .map(|value| value.value.as_str())
    }

    #[test]
    fn default_variant_follows_the_declared_context_window() {
        // Issue #55: a model declaring 1M kept the 200K default variant, so
        // Cursor sent context=200k and compaction used an 180K budget.
        let declared = ModelConfig {
            context_window_tokens: Some(1_000_000),
            ..model()
        };
        let available = available_model(&declared, &[]);
        let defaults = available
            .variants
            .iter()
            .filter(|variant| variant.is_default_max_config == Some(true))
            .collect::<Vec<_>>();
        assert_eq!(defaults.len(), 1);
        let default = defaults[0];
        assert_eq!(variant_value(default, "context"), Some("1m"));
        assert_eq!(variant_value(default, "reasoning"), Some("high"));
        assert_eq!(variant_value(default, "fast"), Some("false"));
        assert_eq!(default.is_default_non_max_config, Some(true));
        assert_eq!(
            default.variant_string_representation.as_deref(),
            Some("local-model-hash[context=1m,reasoning=high,fast=false]")
        );
        assert!(default.display_name.contains("High"));
        assert!(!default.display_name.contains("1M"));

        let legacy = available
            .variants
            .iter()
            .find(|variant| {
                variant_value(variant, "context") == Some("200k")
                    && variant_value(variant, "reasoning") == Some("high")
                    && variant_value(variant, "fast") == Some("false")
            })
            .expect("200k variant stays selectable");
        assert_eq!(legacy.is_default_max_config, None);
        assert_eq!(legacy.is_default_non_max_config, None);
        assert!(legacy.display_name.contains("200K"));

        let contexts = available
            .parameter_definitions
            .iter()
            .find(|definition| definition.id == "context")
            .and_then(|definition| definition.parameter_type.as_ref())
            .and_then(|parameter_type| parameter_type.enum_parameter.as_ref())
            .expect("context enum parameter");
        assert_eq!(
            contexts
                .values
                .iter()
                .map(|value| value.value.as_str())
                .collect::<Vec<_>>(),
            vec!["200k", "356k", "500k", "800k", "1m"]
        );
    }

    #[test]
    fn default_context_keeps_200k_unless_the_model_declares_a_window() {
        assert_eq!(default_context_value(None), "200k");
        assert_eq!(default_context_value(Some(0)), "200k");
        assert_eq!(default_context_value(Some(200_000)), "200k");
        assert_eq!(default_context_value(Some(500_000)), "500k");
        assert_eq!(default_context_value(Some(1_000_000)), "1m");
        assert_eq!(default_context_value(Some(128_000)), "128000");

        let undeclared = available_model(&model(), &[]);
        let default = undeclared
            .variants
            .iter()
            .find(|variant| variant.is_default_max_config == Some(true))
            .expect("default variant");
        assert_eq!(variant_value(default, "context"), Some("200k"));

        let custom = available_model(
            &ModelConfig {
                context_window_tokens: Some(128_000),
                ..model()
            },
            &[],
        );
        let default = custom
            .variants
            .iter()
            .find(|variant| variant.is_default_max_config == Some(true))
            .expect("default variant");
        assert_eq!(variant_value(default, "context"), Some("128000"));
        assert!(default.display_name.contains("High"));
        assert!(!default.display_name.contains("128K"));
    }

    #[test]
    fn bridge_picker_hides_auto_using_cursor_wire_fields() {
        let bridge = AvailableModelsAddition::default().with_local_picker(true);
        // AvailableModels field 15 -> routed field 1 / hide field 5;
        // named field 2 / NoButton field 3. Empty NoButton must stay present.
        assert_eq!(
            bridge.encode_to_vec(),
            [0x7a, 8, 0x0a, 2, 0x28, 1, 0x12, 2, 0x1a, 0]
        );
        let decoded = AvailableModelsAddition::decode(bridge.encode_to_vec().as_slice()).unwrap();
        assert!(decoded.display_configuration.is_some());
        assert!(AvailableModelsAddition::default()
            .with_local_picker(false)
            .encode_to_vec()
            .is_empty());
    }

    #[test]
    fn cli_model_details_use_local_routing_credentials() {
        let details = usable_model(&model());
        assert_eq!(details.model_id, "local-model-hash");
        assert_eq!(details.display_name, "Local Model");
        let agent::model_details::Credentials::ApiKeyCredentials(credentials) =
            details.credentials.expect("API credentials")
        else {
            panic!("expected API key credentials");
        };
        assert_eq!(credentials.api_key, CLI_LOCAL_MODEL_API_KEY);
        assert_eq!(credentials.base_url, None);
        assert_ne!(credentials.api_key, "provider-secret");
    }

    #[test]
    fn cli_plugin_model_details_use_local_routing_credentials() {
        let details = usable_plugin_model(&PluginModelDescriptor {
            id: "plugin:test/provider/model".into(),
            plugin_id: "plugin:test".into(),
            plugin_name: "Test Plugin".into(),
            provider_id: "provider".into(),
            model_id: "model".into(),
            display_name: "Plugin Model".into(),
            description: None,
            icon: String::new(),
            provider_type: "test".into(),
            max_output_tokens: None,
            images: false,
            enabled: true,
        });
        assert_eq!(details.model_id, "plugin:test/provider/model");
        let agent::model_details::Credentials::ApiKeyCredentials(credentials) =
            details.credentials.expect("API credentials")
        else {
            panic!("expected API key credentials");
        };
        assert_eq!(credentials.api_key, CLI_LOCAL_MODEL_API_KEY);
        assert_eq!(credentials.base_url, None);
    }

    #[test]
    fn cli_default_responses_use_the_local_model_hash() {
        let models = vec![model()];
        let details = default_model_details(&models, &[], None).expect("default model");
        assert_eq!(details.model_id, "local-model-hash");

        let response = default_model_response(&models, &[], None);
        assert_eq!(response.model, "local-model-hash");
        assert_eq!(response.thinking_model, "local-model-hash");

        let nudge = default_model_nudge_response(&models, &[]);
        assert_eq!(
            nudge.models_with_no_default_switch,
            vec!["local-model-hash"]
        );
    }

    #[test]
    fn selected_model_hash_wins_the_default_lookup_over_catalogue_order() {
        let mut first = model();
        first.model_hash = "first-hash".into();
        let mut second = model();
        second.model_hash = "second-hash".into();
        second.display_name = "Second Model".into();
        let models = vec![first, second];
        let details = default_model_details(&models, &[], Some("second-hash"))
            .expect("selected default model");
        assert_eq!(details.model_id, "second-hash");
        let response = default_model_response(&models, &[], Some("second-hash"));
        assert_eq!(response.model, "second-hash");
        // A stale or unknown hash must not break the catalogue.
        let response = default_model_response(&models, &[], Some("missing-hash"));
        assert_eq!(response.model, "first-hash");
    }
    #[tokio::test]
    async fn bridge_catalogue_excludes_subscription_models_without_polling_upstream() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let polled = AtomicBool::new(false);
        let local = AvailableModelsAddition {
            model_names: vec!["local-model-hash".into()],
            models: vec![available_model(&model(), &[])],
            ..Default::default()
        }
        .with_local_picker(true)
        .encode_to_vec();
        let upstream = async {
            polled.store(true, Ordering::SeqCst);
            Ok(proxy::BufferedResponse {
                status: StatusCode::OK,
                headers: Default::default(),
                body: AvailableModelsAddition {
                    model_names: vec![
                        "cursor-grok-4.7-high-fast".into(),
                        "cursor-grok-4.6-high-fast".into(),
                    ],
                    models: vec![],
                    ..Default::default()
                }
                .encode_to_vec()
                .into(),
            })
        };
        let response = catalog_response(
            local,
            Some(Extension(LocalCatalogOnly)),
            &CatalogCache::memory("test"),
            upstream,
        )
        .await
        .unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let (_, payload) = unary_payload(&body).unwrap();
        let decoded = AvailableModelsAddition::decode(payload).unwrap();
        assert_eq!(decoded.model_names, vec!["local-model-hash"]);
        assert!(
            !polled.load(Ordering::SeqCst),
            "bridge must not fetch a subscription catalogue"
        );
    }

    #[tokio::test]
    async fn bridge_usable_catalogue_is_local_even_with_an_authenticated_request() {
        let local = UsableModelsAddition {
            models: vec![usable_model(&model())],
        }
        .encode_to_vec();
        let response = catalog_response(
            local,
            Some(Extension(LocalCatalogOnly)),
            &CatalogCache::memory("test"),
            async {
                panic!("upstream must not be polled, regardless of login or upstream response");
                #[allow(unreachable_code)]
                Ok(proxy::BufferedResponse {
                    status: StatusCode::OK,
                    headers: Default::default(),
                    body: Bytes::new(),
                })
            },
        )
        .await
        .unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let (_, payload) = unary_payload(&body).unwrap();
        let decoded = UsableModelsAddition::decode(payload).unwrap();
        assert_eq!(decoded.models.len(), 1);
        assert_eq!(decoded.models[0].model_id, "local-model-hash");
    }

    #[tokio::test]
    async fn ordinary_byok_keeps_the_upstream_catalogue() {
        let local = AvailableModelsAddition {
            model_names: vec!["local".into()],
            models: vec![],
            ..Default::default()
        }
        .encode_to_vec();
        let response = catalog_response(local, None, &CatalogCache::memory("test"), async {
            Ok(proxy::BufferedResponse {
                status: StatusCode::OK,
                headers: Default::default(),
                body: AvailableModelsAddition {
                    model_names: vec!["official".into()],
                    models: vec![],
                    ..Default::default()
                }
                .encode_to_vec()
                .into(),
            })
        })
        .await
        .unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let (_, payload) = unary_payload(&body).unwrap();
        assert_eq!(
            AvailableModelsAddition::decode(payload)
                .unwrap()
                .model_names,
            vec!["official", "local"]
        );
    }

    #[tokio::test]
    async fn merge_failure_falls_back_to_the_local_catalogue() {
        // flags=1 标记压缩帧，但空载荷不是合法 gzip：解压失败后降级本地目录，
        // 保持模型选择器可用（没有缓存时）。
        let local = AvailableModelsAddition {
            model_names: vec!["local".into()],
            models: vec![],
            ..Default::default()
        }
        .encode_to_vec();
        let response = catalog_response(local, None, &CatalogCache::memory("test"), async {
            Ok(proxy::BufferedResponse {
                status: StatusCode::OK,
                headers: Default::default(),
                body: Bytes::from_static(&[1, 0, 0, 0, 0]),
            })
        })
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let (_, payload) = unary_payload(&body).unwrap();
        assert_eq!(
            AvailableModelsAddition::decode(payload)
                .unwrap()
                .model_names,
            vec!["local"]
        );
    }

    fn available_local_catalogue() -> Vec<u8> {
        AvailableModelsAddition {
            model_names: vec!["local".into()],
            models: vec![],
            ..Default::default()
        }
        .encode_to_vec()
    }

    fn available_official_catalogue() -> Vec<u8> {
        AvailableModelsAddition {
            model_names: vec!["official".into()],
            models: vec![],
            ..Default::default()
        }
        .encode_to_vec()
    }

    fn buffered(body: impl Into<Bytes>, status: StatusCode) -> proxy::BufferedResponse {
        proxy::BufferedResponse {
            status,
            headers: Default::default(),
            body: body.into(),
        }
    }

    async fn merged_model_names(response: Response<Body>) -> Vec<String> {
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let (_, payload) = unary_payload(&body).unwrap();
        AvailableModelsAddition::decode(payload)
            .unwrap()
            .model_names
    }

    #[tokio::test]
    async fn official_catalogue_cache_survives_upstream_failure() {
        let cache = CatalogCache::memory("available");
        let local = available_local_catalogue();
        let official = Bytes::from(available_official_catalogue());
        let first = catalog_response(local.clone(), None, &cache, async {
            Ok(buffered(official.clone(), StatusCode::OK))
        })
        .await
        .unwrap();
        assert_eq!(merged_model_names(first).await, vec!["official", "local"]);

        // 网络失败不能返回纯本地目录：客户端会把缺失的官方模型从禁用列表
        // 中永久删除，并把选中的官方模型回退为 Auto（issue #40）。
        let offline = catalog_response(local.clone(), None, &cache, async {
            Err::<proxy::BufferedResponse, _>(Error::Protocol("upstream reset".into()))
        })
        .await
        .unwrap();
        assert_eq!(offline.status(), StatusCode::OK);
        assert_eq!(merged_model_names(offline).await, vec!["official", "local"]);

        for status in [StatusCode::BAD_GATEWAY, StatusCode::TOO_MANY_REQUESTS] {
            let response = catalog_response(local.clone(), None, &cache, async {
                Ok(buffered(Bytes::new(), status))
            })
            .await
            .unwrap();
            assert_eq!(
                merged_model_names(response).await,
                vec!["official", "local"]
            );
        }
    }

    #[tokio::test]
    async fn catalog_upstream_timeout_falls_back_to_cache_then_local() {
        let cache = CatalogCache::memory("available");
        let local = available_local_catalogue();
        let official = Bytes::from(available_official_catalogue());

        // No cache: a hung upstream must not block the catalogue request.
        let started = std::time::Instant::now();
        let response = catalog_response_with_timeout(
            local.clone(),
            None,
            &cache,
            std::future::pending::<Result<proxy::BufferedResponse>>(),
            Duration::from_millis(20),
        )
        .await
        .unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(merged_model_names(response).await, vec!["local"]);

        // Once an official catalogue has been seen, a timeout keeps it merged
        // with the current local catalogue (issue #40 and #52).
        catalog_response_with_timeout(
            local.clone(),
            None,
            &cache,
            async { Ok(buffered(official, StatusCode::OK)) },
            Duration::from_millis(20),
        )
        .await
        .unwrap();
        let response = catalog_response_with_timeout(
            local,
            None,
            &cache,
            std::future::pending::<Result<proxy::BufferedResponse>>(),
            Duration::from_millis(20),
        )
        .await
        .unwrap();
        assert_eq!(
            merged_model_names(response).await,
            vec!["official", "local"]
        );
    }

    #[tokio::test]
    async fn auth_rejection_does_not_reuse_cached_official_catalogue() {
        let cache = CatalogCache::memory("available");
        let local = available_local_catalogue();
        let official = Bytes::from(available_official_catalogue());
        catalog_response(local.clone(), None, &cache, async {
            Ok(buffered(official, StatusCode::OK))
        })
        .await
        .unwrap();

        for status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN] {
            let response = catalog_response(local.clone(), None, &cache, async {
                Ok(buffered(Bytes::new(), status))
            })
            .await
            .unwrap();
            assert_eq!(merged_model_names(response).await, vec!["local"]);
        }
    }

    #[tokio::test]
    async fn official_catalogue_cache_survives_engine_restart() {
        let directory = tempfile::tempdir().unwrap();
        let local = available_local_catalogue();
        let official = Bytes::from(available_official_catalogue());
        {
            let cache = CatalogCache::with_dir("available", directory.path());
            catalog_response(local.clone(), None, &cache, async {
                Ok(buffered(official, StatusCode::OK))
            })
            .await
            .unwrap();
        }
        let restarted = CatalogCache::with_dir("available", directory.path());
        let response = catalog_response(local, None, &restarted, async {
            Err::<proxy::BufferedResponse, _>(Error::Protocol("upstream reset".into()))
        })
        .await
        .unwrap();
        assert_eq!(
            merged_model_names(response).await,
            vec!["official", "local"]
        );
    }

    #[tokio::test]
    async fn expired_official_catalogue_cache_is_ignored() {
        let directory = tempfile::tempdir().unwrap();
        let expired = encode_cached_catalogue(&CachedCatalogue {
            framed: false,
            content_type: None,
            saved_at_ms: now_ms() - CATALOG_CACHE_TTL.as_millis() as u64 - 1,
            payload: Bytes::from(available_official_catalogue()),
        });
        std::fs::write(directory.path().join("available.bin"), expired).unwrap();
        let cache = CatalogCache::with_dir("available", directory.path());
        let response = catalog_response(available_local_catalogue(), None, &cache, async {
            Err::<proxy::BufferedResponse, _>(Error::Protocol("upstream reset".into()))
        })
        .await
        .unwrap();
        assert_eq!(merged_model_names(response).await, vec!["local"]);
    }

    #[tokio::test]
    async fn compressed_catalogue_frame_is_decompressed_and_cached() {
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;

        let cache = CatalogCache::memory("available");
        let local = available_local_catalogue();
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&available_official_catalogue()).unwrap();
        let compressed = encoder.finish().unwrap();
        let mut body = Vec::with_capacity(5 + compressed.len());
        body.push(1);
        body.extend_from_slice(&(compressed.len() as u32).to_be_bytes());
        body.extend_from_slice(&compressed);

        let response = catalog_response(local.clone(), None, &cache, async {
            Ok(buffered(Bytes::from(body), StatusCode::OK))
        })
        .await
        .unwrap();
        assert_eq!(
            merged_model_names(response).await,
            vec!["official", "local"]
        );

        let response = catalog_response(local, None, &cache, async {
            Err::<proxy::BufferedResponse, _>(Error::Protocol("upstream reset".into()))
        })
        .await
        .unwrap();
        assert_eq!(
            merged_model_names(response).await,
            vec!["official", "local"]
        );
    }

    #[test]
    fn catalogue_cache_entry_roundtrip_and_malformed_rejection() {
        let entry = CachedCatalogue {
            framed: true,
            content_type: Some("application/grpc".into()),
            saved_at_ms: 123,
            payload: Bytes::from_static(b"payload"),
        };
        let encoded = encode_cached_catalogue(&entry);
        let decoded = decode_cached_catalogue(&encoded).unwrap();
        assert!(decoded.framed);
        assert_eq!(decoded.content_type.as_deref(), Some("application/grpc"));
        assert_eq!(decoded.saved_at_ms, 123);
        assert_eq!(decoded.payload, entry.payload);
        assert!(decode_cached_catalogue(&encoded[..16]).is_none());
        let mut corrupted = encoded.clone();
        corrupted[5] = 2;
        assert!(decode_cached_catalogue(&corrupted).is_none());
    }
}
