//! Headless Cursor protocol bridge. No desktop/account writes or management API.
use cursor_server::{
    api, config,
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        transport::TransportRegistry,
    },
    local_app::CursorHarness,
    model::ModelConfigInput,
    network::NetworkClients,
    plugin::{PluginRegistry, PluginRuntime},
    provider::ProviderRouter,
    search::WebCache,
    store::Store,
};
use serde::Deserialize;
use serde_json::json;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

#[derive(Deserialize)]
struct Connection {
    gateway: String,
    key: String,
    // An empty model/catalogue is a valid standby state: the bridge starts
    // before the user has configured any provider model in Magpie and hot
    // loads the catalogue once Magpie writes it.
    #[serde(default)]
    model: String,
    #[serde(default)]
    models: Vec<BridgeModel>,
    // Agent Review mode selected in the bridge console. Absent means official:
    // the plugin never changes review behaviour until the user opts in.
    #[serde(default, rename = "agentReview")]
    agent_review: Option<cursor_server::cursor::services::bugbot::AgentReviewConfig>,
    // Auto-Review classifier source selected in the bridge console. Absent
    // means the official Cursor classifier (`ClassifyAgentAutoReview`).
    #[serde(default, rename = "autoReview")]
    auto_review: Option<cursor_server::cursor::services::auto_review::AutoReviewConfig>,
}
#[derive(Deserialize)]
struct BridgeModel {
    id: String,
    #[serde(default)]
    name: String,
    context: Option<u64>,
    // Per-model request format, injected by the supervisor from
    // bridge-settings.json `modelEndpoints`. Absent/empty means "keep the
    // bridge default", so a distributed plugin never changes behaviour until
    // the user explicitly picks a format.
    #[serde(default)]
    endpoint: String,
    // Set by the supervisor when `name` is a console display name (alias)
    // authored by the user. Aliases are shown verbatim; default labels keep
    // Magpie's "model · provider" text so same-named models from different
    // providers stay distinguishable.
    #[serde(default)]
    alias: bool,
}

/// Default Cursor label for a Magpie model: keep the whole "model · provider"
/// label (issue #54: same-named models from different providers must stay
/// distinguishable), dropping only a trailing " · <id>" segment left over from
/// older catalogues such as "Opus · routing group · group/opus". Empty names
/// fall back to the id so the label is never blank.
fn short_name(name: &str, id: &str) -> String {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return id.to_string();
    }
    let suffix = format!(" · {id}");
    trimmed
        .strip_suffix(&suffix)
        .map(str::trim)
        .filter(|segment| !segment.is_empty())
        .unwrap_or(trimmed)
        .to_string()
}

/// Console display names are user-authored aliases: whatever the user set is
/// shown as-is (no provider suffix added, no segment stripped).
fn model_display_name(model: &BridgeModel) -> String {
    if model.alias && !model.name.trim().is_empty() {
        model.name.clone()
    } else {
        short_name(&model.name, &model.id)
    }
}

struct BridgeCatalogue {
    inputs: Vec<ModelConfigInput>,
    /// Hash of the model selected in Magpie (connection.json `model`). It is
    /// kept as the explicit default model for Cursor/CLI, while the catalogue
    /// order itself follows the supervisor's modelOrder instead of forcing the
    /// selected model to the front of the picker. `None` means standby with no
    /// selected model (for example before any provider model exists).
    default_model_hash: Option<String>,
}

fn catalogue(bytes: &[u8]) -> Result<BridgeCatalogue, Box<dyn std::error::Error>> {
    let c: Connection = serde_json::from_slice(bytes)?;
    let url = url::Url::parse(&c.gateway)?;
    if url.scheme() != "http"
        || !matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("only a loopback Magpie gateway is supported".into());
    }
    if c.key.trim().is_empty() {
        return Err("missing gateway key".into());
    }
    let models = c.models;
    let mut seen = std::collections::HashSet::new();
    let inputs = models
        .into_iter()
        .enumerate()
        .map(|(i, m)| -> Result<ModelConfigInput, Box<dyn std::error::Error>> {
            if !seen.insert(m.id.clone()) {
                return Err("duplicate model id".into());
            }
            // Map the user-selected per-model endpoint onto the engine's model
            // config. Unset keeps the historical default (openai + /v1/responses),
            // so existing installs behave exactly as before until a format is chosen.
            let (model_type, openai_endpoint) = match m.endpoint.trim() {
                "" => ("openai", None),
                "chat" => ("openai", Some("/v1/chat/completions")),
                "responses" => ("openai", Some("/v1/responses")),
                "anthropic" => ("anthropic", None),
                other => return Err(format!("unsupported model endpoint: {other}").into()),
            };
            let mut value = json!({
                "sort_order": i, "display_name": model_display_name(&m),
                "group_name":"Magpie", "type": model_type, "base_url": c.gateway.trim_end_matches('/'),
                "api_key":c.key, "tooltip_data":format!("Magpie / {}",m.id), "model_id":m.id,
                "context_window_tokens":m.context.filter(|v| *v > 0),
                "custom_headers_enabled":true, "custom_headers":{"User-Agent":"cursor-magpie-bridge/0.2.56-bridge.1"}
            });
            if let Some(endpoint) = openai_endpoint {
                value["openai_endpoint"] = json!(endpoint);
            }
            if m.endpoint.trim() == "anthropic" {
                // Do not inherit the desktop app's xhigh thinking default: the
                // bridge must only forward what the Cursor request asked for.
                value["anthropic_thinking_effort"] = json!("none");
            }
            Ok(serde_json::from_value(value)?)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let default_model_hash = if c.model.trim().is_empty() {
        None
    } else {
        let selected = inputs
            .iter()
            .find(|input| input.model_id == c.model)
            .ok_or("selected model missing from catalogue")?;
        Some(cursor_server::model::model_hash(selected)?)
    };
    Ok(BridgeCatalogue {
        inputs,
        default_model_hash,
    })
}

/// Diagnostics go to stderr: stdout carries the ready event the supervisor
/// parses, so log output must never share that stream. The supervisor already
/// redirects stderr into the size-limited engine log.
fn init_diagnostics(lite: bool) {
    use tracing_subscriber::prelude::*;
    // Lite mode keeps only error-level diagnostics so a protocol or store
    // failure still reaches engine.log; normal forwarding stays silent.
    // `CURSOR_BRIDGE_LOG_FILTER` (for example `cursor_server=info`) overrides
    // the filter for field diagnosis without changing the storage mode.
    // Normal mode keeps RUST_LOG.
    let filter = if lite {
        match std::env::var("CURSOR_BRIDGE_LOG_FILTER") {
            Ok(value) if !value.trim().is_empty() => {
                tracing_subscriber::EnvFilter::new(value.trim())
            }
            _ => tracing_subscriber::EnvFilter::new("cursor_server=error"),
        }
    } else {
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| "cursor_server=info".into())
    };
    tracing_subscriber::registry()
        .with(filter)
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_ansi(false),
        )
        .init();
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Lite mode keeps SQLite in process memory. Request forwarding, runs and
    // tool rounds keep working, but nothing is written to data/bridge.db.
    let lite = std::env::var("CURSOR_BRIDGE_RUN_MODE").as_deref() == Ok("lite");
    config::set_lite_mode(lite);
    init_diagnostics(lite);
    config::set_subagent_sync(
        std::env::var("CURSOR_BRIDGE_SUBAGENT_MODE").as_deref() == Ok("sync"),
    );
    let argument = std::env::args().nth(1);
    if argument.as_deref() == Some("--version") {
        println!("0.2.56-bridge.1");
        return Ok(());
    }
    if argument.as_deref() == Some("--help") || argument.is_none() {
        println!("cursor-magpie-bridge 0.2.56-bridge.1\nUsage: cursor-magpie-bridge --init-ca | CONNECTION.json\nRequires CURSOR_BYOK_DATA_DIR (absolute path). --init-ca never modifies certificate trust.");
        return Ok(());
    }
    // A dedicated directory is mandatory: never open the desktop BYOK database.
    if std::env::var_os("CURSOR_BYOK_DATA_DIR").is_none() {
        return Err("CURSOR_BYOK_DATA_DIR is required".into());
    }
    if argument.as_deref() == Some("--init-ca") {
        let state = cursor_server::local_app::initialize_bridge_ca()?;
        println!(
            "{}",
            json!({"ca":state, "certificate":config::managed_data_dir()?.join("ca/ca.crt")})
        );
        return Ok(());
    }
    let path = PathBuf::from(argument.unwrap());
    let mut contents = tokio::fs::read(&path).await?;
    let agent_review = serde_json::from_slice::<Connection>(&contents)
        .ok()
        .and_then(|connection| connection.agent_review)
        .unwrap_or_default();
    let auto_review = serde_json::from_slice::<Connection>(&contents)
        .ok()
        .and_then(|connection| connection.auto_review)
        .unwrap_or_default();
    let BridgeCatalogue {
        inputs,
        default_model_hash,
    } = catalogue(&contents)?;
    let root = config::managed_data_dir()?;
    let store = if lite {
        Store::connect_lite().await?
    } else {
        Store::connect(&format!("sqlite://{}", root.join("bridge.db").display())).await?
    };
    store
        .set_bridge_default_model_hash(default_model_hash.as_deref())
        .await?;
    store.replace_bridge_models(&inputs).await?;
    if lite {
        // The in-memory database cannot remember the port across restarts, but
        // Cursor keeps using the old http.proxy until it restarts. Reuse the
        // port the supervisor observed last time; a busy port still falls back
        // to a random one inside the proxy listener.
        if let Some(port) = std::env::var("CURSOR_BRIDGE_PROXY_PORT")
            .ok()
            .and_then(|value| value.parse::<u16>().ok())
            .filter(|port| *port != 0)
        {
            store.set_proxy_port(port).await?;
        }
    }
    let plugins =
        PluginRegistry::managed(store.clone(), PluginRuntime::managed()?, "1.0.1".into())?;
    let clients = NetworkClients::new(store.clone());
    let provider = Arc::new(ProviderRouter::new(
        store.clone(),
        plugins.clone(),
        clients.clone(),
        Duration::from_secs(3600),
        Duration::from_secs(1800),
    ));
    let registry = TransportRegistry::with_plugins(
        store.clone(),
        provider,
        PromptCompiler::new(PromptAssets::embedded()?),
        WebCache::managed()?,
        plugins,
        root.join("rules"),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    registry.web_cache().set_service_addr(address);
    // 默认只发布桥接自己的目录（LocalCatalogOnly）。显式开启后不再挂这一层：
    // AvailableModels / GetUsableModels 会合并 Cursor 官方目录，并把 Magpie
    // 模型追加在后面；display_configuration 也不再注入，Cursor 的 Auto 视图
    // 跟随官方响应恢复。官方模型的请求本就按 model_hash 查表转发上游，无需
    // 额外路由。
    let merge_official_models =
        std::env::var("CURSOR_BRIDGE_OFFICIAL_MODELS").as_deref() == Ok("1");
    let mut router = api::router_with_agent_review(
        registry.clone(),
        clients,
        agent_review.clone(),
        auto_review.clone(),
        None,
    )?;
    if !merge_official_models {
        router = router.layer(axum::Extension(
            cursor_server::cursor::services::model_catalog::LocalCatalogOnly,
        ));
    }
    tracing::info!(merge_official_models, "model catalogue mode");
    let harness = CursorHarness::new(store.clone())?;
    harness.set_agent_review(agent_review);
    harness.set_auto_review(auto_review);
    harness.set_backend_addr(address);
    harness.set_transport_registry(registry.clone());
    let proxy = harness.start_proxy_only().await?;
    let shutdown = CancellationToken::new();
    let cancel = shutdown.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move { cancel.cancelled().await })
            .await
    });
    println!(
        "{}",
        json!({"event":"ready","proxy":proxy,"backend":format!("http://{address}"),"models":inputs.len(),"mode":if lite{"lite"}else{"default"}})
    );
    // The supervisor owns stdin. Its death must not leave an orphan TLS proxy.
    let parent_closed = CancellationToken::new();
    let parent_signal = parent_closed.clone();
    std::thread::spawn(move || {
        use std::io::Read;
        let mut buf = [0u8; 64];
        while matches!(std::io::stdin().read(&mut buf), Ok(n) if n > 0) {}
        parent_signal.cancel();
    });
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    let mut terminate = Box::pin(terminate);
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = &mut terminate => break,
            _ = parent_closed.cancelled() => break,
            _ = interval.tick() => {
                if server.is_finished() { break; }
                match tokio::fs::read(&path).await {
                    Ok(next) if next != contents => match catalogue(&next) {
                        Ok(BridgeCatalogue { inputs, default_model_hash }) => {
                            let default_saved = store
                                .set_bridge_default_model_hash(default_model_hash.as_deref())
                                .await
                                .is_ok();
                            if default_saved && store.replace_bridge_models(&inputs).await.is_ok() {
                                contents = next;
                                println!("{}",json!({"event":"catalogue","models":inputs.len()}));
                            } else { eprintln!("catalogue update failed; retaining last complete catalogue"); }
                        }
                        Err(_) => eprintln!("invalid catalogue; retaining last complete catalogue"),
                    },
                    _ => {},
                }
            }
        }
    }
    harness.stop_proxy_only().await;
    registry.shutdown().await;
    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(10), server).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cursor_server::model::{ModelType, OPENAI_RESPONSES_ENDPOINT};
    fn config() -> serde_json::Value {
        json!({"gateway":"http://127.0.0.1:3425/v1","key":"test-only","model":"p/b","models":[{"id":"p/a","name":"A","context":200000},{"id":"p/b","name":"B"}]})
    }
    #[test]
    fn catalogue_preserves_order_and_marks_selected_model_as_default() {
        let parsed = catalogue(&serde_json::to_vec(&config()).unwrap()).unwrap();
        assert_eq!(parsed.inputs[0].model_id, "p/a");
        assert_eq!(parsed.inputs[1].model_id, "p/b");
        assert_eq!(
            parsed.default_model_hash,
            Some(cursor_server::model::model_hash(&parsed.inputs[1]).unwrap())
        );
        assert_eq!(parsed.inputs[0].context_window_tokens, Some(200000));
        assert_eq!(parsed.inputs[0].base_url, "http://127.0.0.1:3425/v1");
        assert_eq!(parsed.inputs[0].api_key, "test-only");
    }
    #[test]
    fn renaming_display_name_preserves_model_identity() {
        let mut first = config();
        first["model"] = json!("p/a");
        first["models"] = json!([{"id": "p/a", "name": "Alpha"}]);
        let mut renamed = first.clone();
        renamed["models"] = json!([{"id": "p/a", "name": "Beta"}]);
        let alpha = catalogue(&serde_json::to_vec(&first).unwrap()).unwrap();
        let beta = catalogue(&serde_json::to_vec(&renamed).unwrap()).unwrap();
        assert_eq!(alpha.inputs[0].display_name, "Alpha");
        assert_eq!(beta.inputs[0].display_name, "Beta");
        assert_eq!(
            cursor_server::model::model_hash(&alpha.inputs[0]).unwrap(),
            cursor_server::model::model_hash(&beta.inputs[0]).unwrap()
        );
        assert_eq!(alpha.default_model_hash, beta.default_model_hash);
    }

    #[test]
    fn default_display_name_keeps_provider_and_drops_trailing_id() {
        assert_eq!(
            short_name("DeepSeek V4 Pro · 供应商B", "imported/deepseek-v4-pro"),
            "DeepSeek V4 Pro · 供应商B"
        );
        assert_eq!(
            short_name("Opus · routing group · group/opus", "group/opus"),
            "Opus · routing group"
        );
        assert_eq!(short_name("Fable", "group/fable"), "Fable");
        assert_eq!(short_name("  Spaced · 供应商  ", "p/a"), "Spaced · 供应商");
        assert_eq!(short_name("", "p/a"), "p/a");
        assert_eq!(short_name("p/a", "p/a"), "p/a");
    }

    #[test]
    fn same_named_models_from_different_providers_keep_distinct_labels() {
        let mut c = config();
        c["model"] = json!("deepseek/deepseek-v4-pro");
        c["models"] = json!([
            {"id": "deepseek/deepseek-v4-pro", "name": "DeepSeek V4 Pro · 供应商A"},
            {"id": "imported/deepseek-v4-pro", "name": "DeepSeek V4 Pro · 供应商B"}
        ]);
        let parsed = catalogue(&serde_json::to_vec(&c).unwrap()).unwrap();
        assert_eq!(parsed.inputs[0].display_name, "DeepSeek V4 Pro · 供应商A");
        assert_eq!(parsed.inputs[1].display_name, "DeepSeek V4 Pro · 供应商B");
    }

    #[test]
    fn alias_display_name_is_shown_verbatim() {
        let mut c = config();
        c["model"] = json!("p/a");
        c["models"] = json!([
            {"id": "p/a", "name": "我的模型 · 备注 · p/a", "alias": true},
            {"id": "p/b", "name": "Plain", "alias": true},
            {"id": "p/c", "name": "  ", "alias": true}
        ]);
        let parsed = catalogue(&serde_json::to_vec(&c).unwrap()).unwrap();
        assert_eq!(parsed.inputs[0].display_name, "我的模型 · 备注 · p/a");
        assert_eq!(parsed.inputs[1].display_name, "Plain");
        // An empty alias falls back to the id instead of rendering a blank label.
        assert_eq!(parsed.inputs[2].display_name, "p/c");
    }

    #[test]
    fn anthropic_endpoint_opts_out_of_the_xhigh_default() {
        let mut c = config();
        c["model"] = json!("p/a");
        c["models"] = json!([{"id": "p/a", "name": "A", "endpoint": "anthropic"}]);
        let parsed = catalogue(&serde_json::to_vec(&c).unwrap()).unwrap();
        assert_eq!(parsed.inputs[0].model_type, ModelType::Anthropic);
        assert_eq!(
            parsed.inputs[0].anthropic_thinking_effort.as_deref(),
            Some("none")
        );
    }

    #[test]
    fn unset_endpoint_keeps_the_existing_defaults() {
        let parsed = catalogue(&serde_json::to_vec(&config()).unwrap()).unwrap();
        assert_eq!(parsed.inputs[0].model_type, ModelType::OpenAi);
        let normalized = cursor_server::model::normalize_model_input(&parsed.inputs[0]).unwrap();
        assert_eq!(normalized.openai_endpoint, OPENAI_RESPONSES_ENDPOINT);
        assert_eq!(normalized.anthropic_thinking_effort, None);
    }

    #[test]
    fn empty_catalogue_is_a_valid_standby_state() {
        let mut c = config();
        c["model"] = json!("");
        c["models"] = json!([]);
        let parsed = catalogue(&serde_json::to_vec(&c).unwrap()).unwrap();
        assert!(parsed.inputs.is_empty());
        assert_eq!(parsed.default_model_hash, None);
    }

    #[test]
    fn catalogue_without_selected_model_keeps_models_and_no_default() {
        let mut c = config();
        c["model"] = json!("");
        let parsed = catalogue(&serde_json::to_vec(&c).unwrap()).unwrap();
        assert_eq!(parsed.inputs.len(), 2);
        assert_eq!(parsed.default_model_hash, None);
    }

    #[test]
    fn selected_model_outside_an_empty_catalogue_is_rejected() {
        let mut c = config();
        c["model"] = json!("p/b");
        c["models"] = json!([]);
        assert!(catalogue(&serde_json::to_vec(&c).unwrap()).is_err());
    }

    #[test]
    fn rejects_remote_and_duplicate_models() {
        let mut c = config();
        c["gateway"] = json!("http://evil.example/v1");
        assert!(catalogue(&serde_json::to_vec(&c).unwrap()).is_err());
        let mut c = config();
        c["models"] = json!([{"id":"p/b"},{"id":"p/b"}]);
        assert!(catalogue(&serde_json::to_vec(&c).unwrap()).is_err());
    }
    #[tokio::test]
    async fn catalogue_update_is_atomic_and_retains_last_valid_models() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            dir.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let inputs = catalogue(&serde_json::to_vec(&config()).unwrap())
            .unwrap()
            .inputs;
        store.replace_bridge_models(&inputs).await.unwrap();
        let duplicate = vec![inputs[0].clone(), inputs[0].clone()];
        assert!(store.replace_bridge_models(&duplicate).await.is_err());
        assert_eq!(store.models().await.unwrap().len(), 2);
        let mut invalid = inputs.clone();
        invalid[1].api_key = "".into();
        assert!(store.replace_bridge_models(&invalid).await.is_err());
        assert_eq!(store.models().await.unwrap().len(), 2);
        store.replace_bridge_models(&inputs[..1]).await.unwrap();
        assert_eq!(store.models().await.unwrap().len(), 1);
        store
            .set_bridge_default_model_hash(Some("selected-hash"))
            .await
            .unwrap();
        assert_eq!(
            store.bridge_default_model_hash().await.unwrap().as_deref(),
            Some("selected-hash")
        );
        store.set_bridge_default_model_hash(None).await.unwrap();
        assert_eq!(store.bridge_default_model_hash().await.unwrap(), None);
        store.replace_bridge_models(&[]).await.unwrap();
        assert!(store.models().await.unwrap().is_empty());
    }
    #[tokio::test]
    async fn lite_store_keeps_its_schema_in_shared_memory() {
        let store = Store::connect_lite().await.unwrap();
        let inputs = catalogue(&serde_json::to_vec(&config()).unwrap())
            .unwrap()
            .inputs;
        store.replace_bridge_models(&inputs).await.unwrap();
        // Two concurrent queries may use different pool connections; both must
        // see the same in-memory database and its migrated schema.
        let (a, b) = tokio::join!(store.models(), store.models());
        assert_eq!(a.unwrap().len(), 2);
        assert_eq!(b.unwrap().len(), 2);
        // The seeded service_settings row proves migrations ran in memory too.
        assert!(!store.detailed_logging().await.unwrap());
    }
}
