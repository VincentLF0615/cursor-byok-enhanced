# Changelog

## 0.2.56 — 2026-12-22

- **修复（issue #57：官方模型转发到 HTTP/2-only 的 `agentn.global.api5.cursor.sh` 全部失败）**：
  - **根因**：0.2.53 起官方模型 HTTP/2 `AgentService/Run` 与 `CursorProxy` 请求改经 `NetworkClients::cursor_client()`（reqwest + `use_native_tls()` + 系统代理）。`server/Cargo.toml` 的 reqwest 特性开启了 `http2` 与 `native-tls` 但缺少 `native-tls-alpn`；reqwest 0.12 中 native-tls 后端的 ALPN 全部受该特性门控（`async_impl/client.rs` 的 `tls.request_alpns(&["h2","http/1.1"])` 与 `connect.rs` 的 `negotiated_alpn() == b"h2" → negotiated_h2()`），未启用时客户端不发送 ALPN 也不会切换 h2，实际只能发 HTTP/1.1。`agentn.global.api5.cursor.sh` 为 HTTP/2-only 服务端（`api2.cursor.sh` 同时支持 HTTP/1.1 与 HTTP/2），被路由到该主机的官方模型 Run、`UpdateConversationMetadata` 等请求必然 `error sending request`（issue 实测 grok-4.6 48 次失败 47 次，元数据请求 71 次全失败）。
  - **修复**：reqwest features 增加 `native-tls-alpn`（启用 `native-tls/alpn` 与 `hyper-tls/alpn`；native-tls 0.2.18 的 Schannel / Security Framework / OpenSSL 后端均实现 ALPN；不引入新依赖、不改 `Cargo.lock`）。native-tls 客户端开始通告 ALPN 并按协商结果使用 h2；不支持 h2 的上游与本地 HTTP 连接保持原行为。
  - **测试**：`network::tests::native_tls_clients_advertise_h2_over_alpn` 捕获 `client_builder` 发出的 TLS ClientHello，断言 ALPN 列表包含 `h2` 与 `http/1.1`（移除该特性时用例失败：`client did not advertise h2 ALPN: []`）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿（lib 286 + bin 13 + 集成测试全部通过；本机 CRLF 检出下既有的 `prefix_stability` 模板断言失败与本次改动无关）。
  - **真机验证（Windows 10，隔离引擎 + 真实 Cursor 上游）**：经引擎代理请求 `POST https://agentn.global.api5.cursor.sh/agent.v1.AgentService/UpdateConversationMetadata`，0.2.55 返回 502 `error sending request for url (...)`；0.2.56 返回 415 `Unsupported Media Type`，日志 `forwarded Cursor backend request ... upstream_host=agentn.global.api5.cursor.sh status=415`，`api2.cursor.sh` 同请求保持 415 正常（本机直连 `agentn.global.api5.cursor.sh` 仅 HTTP/2 可访问：`curl --http2` 200、`--http1.1` 协议错误）。
- 版本号升至 0.2.56。

## 0.2.55 — 2026-12-22

- **修复（issue #55：根会话全量内联 MCP `input_schema` 导致 `request-context` 不可压缩爆炸，叠加 1M 模型默认 Context=200K 触发 `context overflow after compaction`）**：
  - **根因一（根会话未启用精简目录）**：`compile/context.rs` 的 `mcp_catalog_mode()` 对根运行无条件返回 Full，`compile_mcp_descriptor()` 将每个 MCP 工具的完整 `input_schema` / `definition_path` 内联进 `<mcp_meta_tools>`；而 `run/compaction.rs::partition()` 按设计保留最新 `request-context:*` 消息，`validate_compacted()` 估算 `prompt + 保留消息 + 摘要` 超过预算即报错，固定底噪本身超过预算时压缩永远无法收敛。481 个工具的目录约 47.5 万 tokens。
  - **修复一**：`mcp_catalog_mode(context)` 不再区分根运行与子代理，完整目录估算超过 `MCP_CATALOG_COMPACT_TOKENS = 8_000` 即进入 Compact（server + 工具名 + 120 字符首行用途，省略 schema 与 definition path，引导 `GetMcpTools` → `CallMcpTool`）；`compile/run.rs` 在 Compact 运行的 prompt 工具集缺少 `GetMcpTools` 时（Ask / Plan / Debug / Multitask 静态清单未声明），从内置工具目录补入该定义，普通运行工具集与 `prefix_stability` 摘要不变。
  - **根因二（默认 Context 档位固定 200K）**：`services/model_catalog.rs` 的 `DEFAULT_CONTEXT = "200k"` 对所有模型固定，`is_default_*` 与显示名后缀都按它判断；客户端默认变体发送 `context=200k`，`compile/model.rs` 解析为 200,000 后 `configuration.rs::configure()` 以请求参数优先，覆盖 DB 中声明的 `context_window_tokens = 1,000,000`，压缩预算只有 180,000。
  - **修复二**：`default_context_value(context_window_tokens)` 让默认变体跟随声明窗口：与标准档位精确匹配取该档（1M → `1m`、500K → `500k`、200K → `200k`），自定义窗口取数值（如 `128000`），未声明保持 `200k`；`model_variants()` / `model_variant()` 的默认标记与显示名后缀基于该默认档位；`available_plugin_model()` 仍为 `200k`；手动选档仍以请求参数为准。
  - **规则去重**：`compile_context()` 对 `rules` / `non_file_rules` / `cloud_rule` 按 `trim()` 后内容去重并保持客户端顺序，消除多仓库工作区重复 `<user_rule>` 底噪。
  - **测试**：`context.rs` 新增根/子代理大目录 Compact、481 工具场景、规则去重用例；`model_catalog.rs` 新增 1M 默认变体 / 自定义 128000 / 未声明 200k 用例；`compile/model.rs` 新增 `context=1m` 解析用例；`prompting/compiler.rs` 新增内置工具解析用例；新增集成测试 `server/tests/mcp_catalog_compaction.rs`（根 Agent/Plan 大目录精简且 `GetMcpTools` 可调用、Plan 小目录保持 Full 且不注入工具）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿（lib 285 + 集成测试全部通过）。
- 版本号升至 0.2.55。

## 0.2.54 — 2026-12-22

- **修复（issue #54：多个供应商共用同名模型时，Grok Build（Cursor）模型列表无法区分供应商）**：
  - **根因**：Magpie `/v1/models` 的 `magpie_label` 为「模型名 · 供应商」（如 `DeepSeek V4 Pro · 供应商A` 与 `DeepSeek V4 Pro · 供应商B`），`connection.json` 的模型 `name` 保存该标签；`bin/cursor-magpie-bridge.rs` 的 `short_name()` 按 ` · ` 切段只取第一段，把供应商后缀丢弃（原始动机是规避上游 `"${name} · ${id}"` 拼出的三段长名）。
  - **显示名规则**：默认 `display_name` 保留完整的「模型名 · 供应商」标签，仅剥离末尾与模型 ID 相同的段（`Opus · routing group · group/opus` → `Opus · routing group`），空名回退 `id`。
  - **控制台别名原样显示**：`BridgeModel` 新增 `alias`（serde default false）；`alias: true` 时 `display_name` 原样使用 `name`（不追加供应商、不剥离任何段），别名留空回退 `id`。
  - **测试**：`bin/cursor-magpie-bridge` 新增两段标签保留、三段剥 ID、同名不同供应商标签区分与别名原样用例；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server --bin cursor-magpie-bridge` 通过（13 项）。
  - **真机验证**：本机 macOS Apple Silicon 升级后 `model_configs.display_name` 保留 `模型名 · 供应商`（别名模型原样显示），模型哈希与升级前一致；Grok Build（Cursor）Settings → Models 显示带供应商的完整名称。
- 版本号升至 0.2.54。

## 0.2.53 — 2026-12-22

- **修复（issue #52：Windows / 官方模型共存时发消息约 90 秒 Magpie 才收到请求；官方模型在系统代理或企业根证书环境下不可用）**：
  - **根因一（官方目录上游无超时）**：开启「显示官方模型」共存后，`AvailableModels` / `GetUsableModels` 每次都会先请求 Cursor 官方目录；`catalog_response` 直接 `await` `proxy::forward_buffered`，`reqwest` 客户端也没有连接/总超时。上游不可达或被网络策略黑洞时只能等系统 TCP 重试耗尽（Windows 约 90 秒）才回退缓存/本地目录，期间客户端模型目录与首个回合被阻塞。
  - **根因二（HTTP/2 官方模型转发通道绕过系统代理与系统根证书）**：HTTP/2 的 `/agent.v1.AgentService/Run` 官方模型请求此前交还 hudsucker，使用 `webpki-roots` 直连且不读系统代理；HTTP/1.1 则走 reqwest（native-tls + `system-proxy`）。Windows 默认 HTTP/2 且使用 Clash 系统代理或企业 TLS 拦截证书时，官方模型请求失败/重连并拖累客户端 agent host。
  - **目录超时与连接超时**：新增 `CATALOG_UPSTREAM_TIMEOUT = 4s`，超时立即使用缓存官方目录（若存在）或本地目录，并记录 `Cursor catalog upstream timed out`（`timeout_ms`）；`network::client_builder` / `blocking_client_builder` 增加 10 秒 `connect_timeout`（不限制长流总时长）。
  - **HTTP/2 官方 Run 流式转发**：`agent_stream` 不再把官方模型 Run 交还 hudsucker，改用 `CursorProxy` 的 reqwest 客户端流式转发请求体与响应体（`http2` feature，native-tls，系统代理，10 秒连接超时），保留 bidi Connect 流式语义；增加 `request_id` / `model_id` / `upstream_host` / 耗时日志。
  - **系统根证书**：vendored hudsucker 的 rustls connector 优先加载操作系统信任库（`rustls-native-certs`），仅在系统库为空时回退 bundled webpki roots，兼容企业 TLS 拦截根证书。
  - **测试**：`services::model_catalog` 新增目录上游超时回退测试（无缓存回退本地目录、有缓存保留官方+本地合并）；`local_app::agent_stream` 官方模型用例改为本地假上游验证 reqwest 流式转发（方法、路径、请求体、响应体、`x-request-id`）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server --lib`（279 通过）；全量 `cargo test --locked -p cursor-server` 仅既有 Windows CRLF 模板断言 `prefix_stability::every_captured_mode_owns_and_renders_its_runtime_template` 失败（与本次改动无关）。
  - **真机验证（Windows 10）**：新构建的 Windows 引擎在挂起不应答的假代理下 `AvailableModels` 4.04 秒返回 200 并回退本地目录，日志 `Cursor catalog upstream timed out timeout_ms=4000`；隔离 supervisor 生命周期（连接/断开/设置精确还原/agent-env 清理/开始菜单入口恢复）5 项通过。
- 版本号升至 0.2.53。

## 0.2.52 — 2026-12-22

- **修复（issue #11：控制台修改模型显示名导致 Cursor 旧会话丢失原选模型）**：
  - **根因**：`model_hash` 的哈希输入包含 `display_name`（`[request_url, model_id, api_key, display_name, openai_endpoint?]`）。桥接目录把控制台自定义显示名写入 `display_name`；改显示名触发目录热更新后 `model_hash` 变化，而 Cursor 用 `AvailableModel.name`（即 `model_hash`）持久化选模标识，旧会话因此报 `unknown model` 或回落到其他模型。
  - **标识与显示名解耦**：`model_hash()` 改为仅哈希路由身份字段 `request_url + model_id + api_key (+ openai_endpoint for OpenAI)`；`display_name` / `tooltip_data` / `group_name` 成为纯展示字段，修改显示名不再改变选模标识。不同供应商或路由的同名模型仍通过 `request_url` / `model_id` / `api_key` / endpoint 区分。
  - **旧哈希兼容别名**：新增迁移 `0012_model_aliases.sql` 的 `model_aliases` 表（`alias_hash → model_hash`）。`replace_bridge_models` 在迁移旧库或目录刷新时记录旧公式哈希（含历史显示名与 `legacy_model_hash`）；`Store::model()` 在直查未命中时按别名解析；`AvailableModels` 的本地模型通过 `id_aliases` 暴露别名；`update_model` 对同路由旧行保留原标识；删除模型时同步清理别名。目录热更新改名后主标识保持稳定、别名持续累积。
  - **测试**：`model::configuration` 新增显示名不影响哈希、路由字段区分与 `legacy_model_hash` 历史值（`333565696cdea348`）测试；`store::models` 新增 `update_model` 改名保持标识、旧库行升级登记别名且改名后别名仍可解析测试；`services::model_catalog` 新增 `AvailableModel` 的 `name` / `client_display_name` / `id_aliases` 测试；`bin/cursor-magpie-bridge` 新增目录改名保持 `model_hash` 与 `default_model_hash` 测试；迁移版本断言更新至 12。`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server` 全绿。
  - **本机验证**：真实引擎二进制目录热更新 `Alpha → Beta` 后 `model_configs.model_hash` 保持 `24a08b0bf8f3c145`、`display_name` 更新为 `Beta`，`model_aliases` 记录旧哈希 `333565696cdea348` 与 `f323ac8db5d5c62e`；用 0.2.51 引擎生成的旧库启动 0.2.52 后旧哈希 `333565696cdea348` 保留为别名。
- 版本号升至 0.2.52。

## 0.2.51 — 2026-12-21

- **修复（issue #45：已取消/被新 generation 取代的旧代后台任务完成通知仍会启动新的模型循环，按其旧计划继续写文件/派发工具）**：
  - **根因**：客户端以无 parent headers 的独立 transport 派发 `run_request action="background_task_completion"`；`compile::prepare` 将其投影为 `starts_turn=true`/`background_completion=true`，`spawn_run_request` 在无 active run 时经 `deliver` 入 pending 并立即 `take_pending` 折叠回 `initial_messages` 启动全新 root Run（`RunAction::Start`）。取消路径（`CancelAction` / prepare 取消）与替换路径未留下任何「发起代已失效」标记，首次送达的通知可跨过取消边界独立执行；0.2.49 的取消结清、Resume 守卫与 120s 看门狗均不覆盖该 `starts_turn=true` 新轮。
  - **失效代登记**：`ConversationRegistry::invalidate_generation` 在 `CancelAction` 命中活跃运行（`cancel_action`）、同 transport 新 generation 替换前代（`superseded_same_transport`）、`activate` 抢占前代（`superseded_by_activation`）时登记失效 `run_id`（内存 + 新迁移 `0011_generation_invalidation.sql` 的 `invalidated_generations` 表，跨重启生效）；transport 断开 / engine shutdown 导致的取消不登记。
  - **归属回查与逐项判定**：新增 `Store::tool_call_origins`（`tool_round_calls → tool_rounds → runs` 按 `tool_call_id` 回查发起代、状态与请求 id）；`evaluate_background_completion` 逐项给出 `valid / stale / progress_only / duplicate / unknown_origin`（无记录旧客户端按兼容放行并记录 `unknown_origin`），输出过滤后的可执行批次与 `required_origins`，并记录 `background completion item verdict` / `background completion evaluated` 日志（含 `request_id`）。
  - **消费与执行分离**：失效/进度/重复项只记入去重表（`consume_background_completions`），不触发模型或工具；整批不可执行时不再进入 `compile::prepare` 或启动服务器 generation，而是走 `FinishConsumed`（空 `TurnEndedUpdate` + 正常结束流）。`route_local_append`（HTTP/2 与 BidiAppend 共用）在建 transport/generation 前完成评估与过滤；`spawn_run_request` 重新评估、过滤后再 `claim_background_completions`（并发重复完成只允许一个 generation 进入准备，未接受时 RAII 释放），`prepare` 之后与 `activate` 之前再校验 origin，仍失效则 `finish_consumed_stream` 收尾并恢复无关 pending；`activate` 在 `generation_gate` 锁内原子校验 `required_origins` 并登记被抢占前代失效。
  - **全入口覆盖**：活跃流 `ConversationAction::BackgroundTaskCompletionAction`、内部 `WakeBackgroundCompletion`（后台子代理唤醒父代前按 parent tool call 归属校验）、`output::forward_background_completion` 兜底评估；`CompiledMessages` 新增 `background_completion_tool_call_ids`，`take_pending_eligible` 丢弃入队后才失效的后台完成条目并将其标记 consumed，`restore_pending` 用于激活中止时恢复无关消息。
  - **诊断**：HTTP/2 `agent run stream opened` / `agent run stream closed`（reason、frames、parent headers、conversation_hint）与非 run_request/conversation_action 帧记录；`background completion consumed without execution` / `background completion run consumed without execution`、`generation invalidated for background completions`、`background completion consumed; finishing stream without execution`；`model context prepared` 增加 `simulated_messages` 与 `user_message_ids`；pending 日志补 `pending_depth`。
  - **测试**：`server/tests/resume_and_cancel.rs` 新增 3 项（取消后 stale 后台完成消费不启动模型/不派发工具、重发去重且新用户 turn 正常；progress-only 完成正常 ack；completed origin 正常唤醒模型对照）；迁移版本断言更新至 11；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server` 全绿。隔离协议 harness 既有 7 场景 + 新增 D1–D6 在新引擎 default/lite 均 13/13（旧 0.2.49 对照 8/13）；Grok Build / Cursor 3.35.12 真机验证：正常未取消后台完成 `verdict=valid` 正常唤醒、取消后旧代后台完成延迟到达时 `verdict=stale` 消费且客户端 23ms 收到 `Request successful` 无重试、无 `host turnStarted event mismatched turnId`。
- 版本号升至 0.2.51。

## 0.2.50 — 2026-12-21

- **修复（issue #50：经桥接点击「AI 生成提交信息」稳定 `HTTP 525`）**：
  - **根因**：提交设置为空 `model_id`（直连）时，`commit_message::forward_direct` 错误复用 Tab 设置 `tab_settings().service_url()`；默认 `TabMode::Public` 指向公共 Tab 服务 `https://tab.leokun.cn`，`WriteGitCommitMessage` 被发往该主机并得到 Cloudflare 525（实测 `tab.leokun.cn` 的 `/` 与 `WriteGitCommitMessage` 均返回 525），而 Cursor 官方客户端直连 `api2.cursor.sh` 正常。公共 Tab 服务只应服务 Tab/CPP 端点。
  - **修复**：`forward_direct` 直接调用 `proxy::forward`，遵循代理写入的 `x-server-upstream-url` 回到原始 Cursor 主机（无头模式回退 `CursorProxy` 上游）；转发日志新增 `upstream_host`（不含 query 与凭据）便于识别转发目标。
  - **测试**：`server/tests/commit_message.rs` 新增直连转发用例（空 `model_id` + 不可达的 Custom Tab 设置，请求仍命中假 Cursor 上游并原样返回响应）。
- **修复（issue #48：Fork 含图片历史的会话后纯文本追问失败，`Cursor message is missing image`）**：
  - **根因**：Cursor 客户端在 checkpoint root 消息中把 AI-SDK 图片字节序列化为 `{"type":"image","image":{"__type":"Uint8Array","hex":"..."},"mimeType":"image/..."}`；引擎 `messages::decode` 只接受 `image` 为 base64 字符串，`required_string(part, "image")` 对对象返回 `None` 并报 `Cursor message is missing image`。图片本体内联在 hex 中，客户端已传、并非 blob 缺失；引擎自己写的 checkpoint 用 base64 字符串形态，所以原会话自写自读正常，Fork 后分支首次以 BYOK 模型水合客户端原始 root 消息时触发。首次尝试约 20 秒来自 243 条 root 的串行 KV GET，之后 blob 命中本地 `bridge.db` 缓存，重试约 8 ms 在同一条消息上再次失败。
  - **解码兼容**：`decode.rs` 支持 `Uint8Array` hex（含 `__type`/裸 `hex`）、data URL、旧 base64 字符串、`data` 字段（base64/Uint8Array/字节数组）及 `mimeType`/`mediaType` 回退；无法解码返回带 part 序号与编码类型的 `Error::Attachment`，不静默丢图、不记录图片正文。编码端保持 base64 字符串输出，避免破坏已发布 checkpoint 前缀。
  - **工具结果图片**：`decode_tool_result` 解析 `experimental_content` 中的图片到 `provider_parts`；`ToolResultContent.provider_parts` 仅在非空时随消息持久化，`encode.rs` 按 `{"type":"image","data":base64,"mimeType":...}` 写回 `experimental_content`（无图片时保持原文本形态）；旧版已持久化、缺少 `provider_parts` 的同一工具结果消息在导入时一次性补全（其余字段必须一致，真正的内容冲突仍拒绝）。补解码↔编码往返测试。
  - **prepare 诊断**：`hydrate_messages` 失败时记录 `root_message_index`（1 起）、`blob_id`、`part_index`、`image_encoding`、`lookup_result`（`client_missing` / `timeout` / `client_error` / `decode_failed`）与 `timeout_ms`；`compile/images.rs` 记录 `message_id`、`image_index`、`image_reference`（`data` / `blob_id` / `blob_id_with_data` / `missing`）、`lookup_result`（`client_missing` / `timeout` / `client_omitted` / `empty` / `found`）与 `mime_type`；不记录图片字节或正文；故障日志用 `error` 级以保留在轻量模式。
  - **缺失引用重试与错误收口**：`BlobSynchronizer::get_with_retry` 在客户端返回缺失（`None`）时 250ms 后重试一次，超时/哈希不匹配/客户端错误不重试；`GET_TIMEOUT` 超时单列 `Error::BlobTimeout`（记录 `timeout_ms`，映射 `unavailable`）；历史 root 消息缺失或历史图片不可解码返回 `Error::Attachment` → Connect `failed_precondition`（非重试，避免对同一不可恢复错误自动重试 4 次），错误文本指出 root 消息序号、Blob 与需处理的附件；当前轮 `SelectedImage` 缺 blob/缺 payload 仍为 `invalid_argument`，错误文本附 message id / image index / Blob 提示。
  - **测试**：`messages/tests.rs` 新增 6 项（hex 对象、data URL/旧 base64/`data` 字段、失败上下文不含正文、工具结果图片往返、无图片保持空 `provider_parts`、工具结果图片失败分类）；新增 `server/tests/image_history.rs` 8 项（Cursor 形态历史图片进入模型请求、malformed 历史图片 `failed_precondition`、缺失 root Blob 重试一次后 `failed_precondition`、当前轮缺失 Blob 重试恢复、当前轮缺失 Blob 重试后 `invalid_argument`、客户端未传 payload、历史工具结果图片进入模型请求、旧消息 `provider_parts` 升级补全且真实冲突仍拒绝）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server` 全量通过。
- 版本号升至 0.2.50。

## 0.2.49 — 2026-12-21

- **修复（issue #45/#46/#47 在 0.3.1 上复现：取消后 pending 工具轮残留、Resume 重放旧工具阻塞新指令、追问在流内/跨流丢失）**：
  - **取消结清 pending 工具轮**：`run/tool_round.rs` 在取消（`RunCommand::Cancel` / cancellation token）时把本轮未完成调用提交为 interrupted 结果（日志 `pending tool call settled as interrupted`），不再把 `pending_tool_calls` 留给客户端；取消路径不等待 checkpoint Blob 确认，慢/不读的客户端不会阻塞 canceled 结束帧。支持 Cursor `CancelAction.interrupted_pending_tool_call_resolutions`（`ShellResult` 复用正常 Shell 结果渲染、`TaskResult` 取 suffix/error；`UserMessageAction` 携带的 resolutions 同样生效）。
  - **Resume 不重复派发**：`compile::prepare` 不再无条件信任 `conversation_state.pending_tool_calls`：
    - 纯只读 pending 轮（Read / Grep / Glob / ReadLints / WebSearch / WebFetch）允许重放，保留 Cursor checkpoint 恢复语义；
    - 含副作用工具（Shell / Write / Edit / Delete / Task / MCP 等）或 store 已有派发记录的轮次不重放：优先使用 store 已结清结果与客户端 resolutions，缺失的记 interrupted；若 store 某个 run 的 checkpoint head 已包含全部结果，则以该 head 为 base，避免回退掉引擎已写入的中断结果；
    - 新 turn（UserMessage / InjectContext / StartPlan / BackgroundTaskCompletion）携带旧 pending 时，把旧 assistant + tool 结果作为 interrupted 写入历史（与 base 已有内容去重），不再静默丢弃或重放。
  - **Resume 工具轮看门狗**：重放的 pending 工具轮默认 120 秒无客户端结果（`CURSOR_BRIDGE_RESUME_TOOL_TIMEOUT_MS` 可调）即按 interrupted 结清、向客户端发 abort 并继续模型循环（`resumed tool round timed out waiting for client results`）；超时后的迟到结果按 interrupted 丢弃，不会把仍在运行的模型轮打断为 Protocol 错误。所有工具轮每 30 秒记录一次等待进度（`tool round still waiting for client tool results`）。
  - **用户文本不丢**：
    - `UserMessageAction` / `BackgroundTaskCompletionAction` / `InjectContextAction` 不再以 `RunPhase::Running` 为投递前提（prepare 阶段缓冲、finalizing 阶段入队），通道存活即投递；
    - 投递失败时依次回放当前 generation 请求、或使用 registry 记住的该会话最后一次请求模板（`remember_conversation_request`，已剥离 `conversation_state`/`pre_fetched_blobs`/`run_id`）启动新 generation；`ForwardAction` 的 `Start` 结果会真正启动新 generation；`prepare` 阶段收到取消会取消准备中的 generation 并以 canceled 结束流；
    - `InjectContextAction` 先按同会话别名把 `expected_run_id` 重定向到活跃 request id（别名额外记录引擎执行 `run_id` = `<request_id>:<hex>`）；指向其他会话仍拒绝，不跨会话串话；被拒绝的 `injection_id` 不占用去重名额，同 id 重试可重新评估；
    - 运行 TurnCompleted 时若 registry 有因 closing 入队的 pending 消息，自动按该会话最近请求启动下一代消费，不再饥饿。
  - **诊断**：`bidi::trace_metadata` / `bidi append received` / `agent run stream message received` 新增 `interrupted_resolutions` 与 `resolution_tool_call_ids`（仅 id，无正文）；新增 `pending tool call settled as interrupted`（`resolved_by_client`）、`skipping replay of pending tool round; settling as interrupted`（`unsafe_tools`/`using_store_head`）、`replaying pending tool round from conversation state`、`resumed tool round timed out waiting for client results`、`starting new generation for ...`、`starting next generation for queued runtime messages` 等日志；轻量模式可用 `CURSOR_BRIDGE_LOG_FILTER`（如 `cursor_server=info`）临时打开 INFO 日志而不切换存储模式。
  - **轻量模式内存库不再丢 schema/数据**：`connect_lite()` 改为稳定的命名共享内存库（`file:magpie-lite-<pid>-<seq>?mode=memory&cache=shared`）并保持一条进程级锚点连接；当 SQLx 丢弃并重建连接池连接（例如被中止的查询留下不一致连接）时，新连接仍打开同一库，不再出现 `no such table: runs / conversation_checkpoints`（0.3.1 轻量模式下取消后的注入因此直接失败）。
  - **测试**：`server/tests/resume_and_cancel.rs` 新增 6 项（取消结清 + 同会话 Resume 不重放、CancelAction ShellResult resolution、无 store 历史的有副作用调用不重放、只读调用仍重放、Turn 结束后 InjectContext 启动新 generation、后台完成跨 transport 追问只处理一次）；新增 `server/tests/resume_timeout.rs`（看门狗超时、abort、迟到结果丢弃）；`store::sqlite` 新增连接重建后 schema/数据保留测试；全量 `cargo test -p cursor-server` 通过（267 lib + 全部集成测试）。
- 版本号升至 0.2.49。

## 0.2.48 — 2026-12-20

- **修复（多工具调用工具轮竞态导致子代理/流中断 `settled tool round has no completion barrier`）**：
  - **根因**：`conversation/output.rs` 在处理 `CommitCause::ToolResult` 时，用重新查询的 `tool_round` 实时快照 `status == Settled` 判断“本次提交是否结清本轮”。同一轮有 ≥2 个工具调用时，结果 A 提交（未结清，无 barrier）后结果 B 很快提交（结清，带 barrier）；输出任务若在 B 提交后才处理 A，则看到已结清快照而 A 没有 barrier，抛出 Protocol 错误并中断整条 Run 流，客户端表现为 `ConnectError: [invalid_argument] settled tool round has no completion barrier` 并反复 resume 重试，最终子代理 `Stopped with error`。轻量模式单连接 SQLite 使输出只读查询排在结清提交之后，竞态几乎必然触发；默认模式 WAL 多连接下同样存在但偶发。
  - **修复**：`tool_round_settled` 改为取自本次提交事件自带的 `state.barrier.is_required()`（引擎在 `committed.settled == true` 时才附加 barrier），删除基于过期快照的误报错误分支；快照只用于读取工具调用详情。`BreakMessages` 中断路径同样按每条结果的 barrier 处理结清。
  - **测试**：新增 `server/tests/tool_round_barrier.rs`（一轮两个 Read 调用、两个结果连续回传）：轻量单线程在修复前首轮必现失败，修复后轻量/默认与并发场景均通过；全量 `cargo test -p cursor-server` 406 项通过。
- **轻量模式日志策略调整**：`init_diagnostics` 的轻量过滤器从 `off` 改为 `cursor_server=error`——正常转发仍零日志，仅协议/存储等错误写入 stderr（由插件落入 `engine.log`），便于定位问题；迁移诊断输出、观测明细与 Cursor trace 仍保持关闭。
- 版本号升至 0.2.48。

## 0.2.47 — 2026-12-20

- **轻量模式真正轻量化（`CURSOR_BRIDGE_RUN_MODE=lite`，默认模式不受影响）**：
  - **诊断静默**：`init_diagnostics` 在轻量模式下使用 `off` 过滤器，不再格式化/输出任何 tracing 日志（stdout 的 `ready` / `catalogue` 事件保持不变）；`Store::connect_lite` 跳过迁移诊断输出与 `log_sqlite_state` 的十余条 PRAGMA 查询；官方目录缓存只保留内存副本（不写磁盘快照），Agent Review 统计与 bidi 解码失败转储不再落盘。
  - **观测写入短路**：`CallRecorder` 在轻量模式下只保留每次模型调用的 `start` / `usage` / `finish` 记录（供 `latest_context_usage` 压缩估算锚点与取消状态使用），跳过请求体序列化、响应头/首字/首有效响应计时与响应分片缓冲；`CursorTraceService` 不启动 worker，recorder 初始即 DISABLED，trace 事件零分配。
  - **单连接内存库**：`connect_lite()` 的连接池从 8 降为 1（固定连接，不回收），消除 shared-cache 表级锁导致的 `SQLITE_LOCKED`（不走 `busy_timeout`）并降低内存与调度开销；新增并发读写压力测试。
- **请求体单次序列化（两模式通用）**：OpenAI Chat / Responses / Anthropic provider 只序列化一次请求 JSON，HTTP 请求与 telemetry 共用同一份字节，不再为记录字节数二次 `serde_json::to_string`；新增 `record_llm_request_bytes`。
- **遥测写入失败降级（两模式通用）**：`CallRecorder` 所有存储写入失败改为 warn 后忽略，不再把观测失败传入模型流中断对话；分片缓冲失败后丢弃，避免无界增长。
- **Cursor trace 关闭时零开销（两模式通用）**：`CursorTraceRecorder::is_disabled()` 在 trace 关闭时跳过负载拷贝、metadata 构造与每响应 `TraceStreamSink` 任务；bidi 处理器在 tracing INFO 关闭时跳过 `trace_metadata` 扫描。
- **索引迁移**：新增 `0010_llm_calls_conversation_created`（`conversation_id, created_at_ms DESC`），支撑 `latest_context_usage`，避免 `llm_calls` 增长后的全表扫描。
- **测试**：新增轻量模式 recorder / trace 服务 / 单连接并发读写测试，更新迁移版本断言；`cargo test -p cursor-server` 全量通过。
- 版本号升至 0.2.47。

## 0.2.46 — 2026-12-20

- **修复（issue #45 / #46：旧 Run 取消后带旧 run_id 的恢复请求重放 pending tool round，前台追问被忽略、无回复）**：
  - **根因**：`compile::action` 仅识别 `UserMessageAction` / `BackgroundTaskCompletionAction` / `ExecutePlanAction` / `SummarizeAction`；其余动作（包括携带追问文本的 `InjectContextAction`、`StartPlanAction`、`SubscriptionNotificationAction`，以及 `CancelAction`、`ResumeAction` 等）全部落入默认分支，`starts_turn=false` → `RunAction::Resume { conversation_state.pending_tool_calls }`。当客户端把跟进消息放在 RunRequest 的 `InjectContextAction` 等动作中、同时携带旧 run 的 pending 工具调用时，引擎忽略追问内容并重放旧工具轮，`messages` 表无新 user 记录、模型上下文没有追问；日志因 `trace_metadata` 只映射 4 种动作而显示 `action="other"` 且 `user_message_id=""`。
  - **RunRequest 动作显式分类**：`InjectContextAction`（UserContext / SystemContext）、`StartPlanAction` 与 `SubscriptionNotificationAction` 作为新 turn 编译（保留消息与事件身份，旧 `pending_tool_calls` 不再重放并记录日志）；仅 `ResumeAction` / 无 action / `GoalContinuationAction` 允许 `RunAction::Resume` 重放 pending 工具轮；`CancelAction` / `CancelSubagentAction` 在 runtime 层按取消处理（也覆盖以 RunRequest 形式到达的取消）；`ShellCommandAction` / `BackgroundShellAction` / `BackgroundSubagentAction` / `AsyncAskQuestionCompletionAction` 返回明确 `unsupported Cursor RunRequest action` Protocol 错误，绝不静默重放旧工具；`compile::prepare` 记录 `classified Cursor RunRequest action` 与忽略旧 pending 调用的日志。
- **修复（issue #46 / #47：Stop/Cancel 未生效、取消目标错配与取消原因不可区分）**：
  - `action_conversation` 除 transport 绑定与 InjectContext `expected_run_id` 外新增 request id 别名兜底（`request_alias`），旧 run_id / 旧 request_id 上的取消与动作可定位到同会话活跃 transport 并转发；
  - `RunRequest` 携带 `CancelAction` / `CancelSubagentAction` 时不再进入 `compile::prepare` 启动新 Run，而是直接按 runtime 取消并正常结束该请求流；
  - 取消全链路日志：`cancel action received` / `resolved conversation from request id alias` / `cancelling active run on cancel action` / `aborting running tool executions` / `cancel action dropped: no conversation binding`（无法归属时 warn 丢弃，不误取消其它会话）；取消原因补齐：同 transport 新 generation 取代、跨 transport `activate` 接管（含 `request_id`）、transport 断开、命令通道关闭、引擎关闭；
  - 运行结束后的迟到 `ExecClientMessage`（工具结果）记录 `ignoring exec client message for a run that is no longer running` 并忽略，迟到结果不会重启模型调用。
- **诊断日志（不含消息正文、命令参数或凭据）**：
  - 接收：`agent run stream message received` / `bidi append received` / RunRequest trace metadata 补 `request_run_id`、精确 action 变体（`resume` / `inject_context` / `start_plan` / `cancel` / `subscription_notification` 等）、`injection_id`、`expected_run_id`、`user_message_id`、`pending_tool_calls`、`turns`、`root_messages`；
  - 排队与投递：`queueing runtime message for active run delivery`、`runtime message delivery finished`、`message delivery result`、`conversation has no active run; queueing message for next generation`、`active run is closing; queueing message for next generation`、`taking queued messages for the next generation`、`runtime message delivered to active run`、`breaking active model cycle / tool round for newer message`、`detaching tool round without dispatch because a newer message is pending`；
  - 模型上下文：每次模型调用前输出 `model context prepared`（`messages` / `user_messages` / `assistant_messages` / `tool_messages`、最近 6 条 `tail_message_ids`、`trailing_user_message`、`continue_tail`），`initial runtime messages committed`，恢复工具轮次日志补 `request_id`；
  - 工具轮次：`dispatching tool round to client transport`（`request_id` / `round_id` / `calls` / `tool_call_ids`）、`tool round cancelled ...`。
- **测试**：新增 `server/tests/resume_and_cancel.rs` 7 项集成测试（InjectContext RunRequest 新 turn 不重放旧工具、StartPlan RunRequest 新 turn、未支持 action 明确 Protocol 错误、RunRequest Cancel 取消活跃 Run、request 别名 transport 取消恢复中的工具轮次且忽略迟到结果、无会话绑定 Cancel 不误取消、跨 transport 追问打断恢复中的工具轮）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server` 全部通过（含新增 7 项）。
- 版本号升至 0.2.46。

## 0.2.45 — 2026-12-20

- **修复（issue #45：后台完成通知触发独立运行后，前台续聊长时间无输出、工具卡缺失）**：
  - **分析**：`rejecting bidi append with incomplete parent headers` 是 0.2.57 / 引擎 0.2.21 起对无 parent headers 的客户端派发 `background_task_completion` 的预期回退（当普通 root Run 执行）；任何真正到达引擎的前台 Run / 新 generation 都会通过 `ConversationRegistry::activate` 与 `store::claim_run` 抢占后台 Run。后台 Run 持续执行工具而前台消息未产生新 user 记录，说明消息未成为 Run 或被静默丢弃。高风险路径包括：`InjectContextAction` 的 `expected_run_id` 不匹配时直接 Rejected 不落库、跨 transport ConversationAction 只查本地 generation、HTTP/2 同 `x-request-id` 第二流 per-stream seqno 从 0 重置被 `OrderedInbox` 静默丢弃、无模型首帧的 HTTP/2 流在 peek 循环无限等待。
  - **HTTP/2 路由加固**：新增 transport 级单调 seqno（`bidi::AUTO_SEQNO` + `TransportHandle::allocate_append_seqno`），同 request_id 的新流不会再被按旧序号丢弃；`OrderedInbox` 返回 Stale / Duplicate 并由 runtime 记录 warn。`agent_stream.rs` 对无模型首帧增加有界等待（默认 500ms，`TransportRegistry::set_model_peek_timeout` 可调），超时按本地路由并返回响应，不再挂起；RunRequest / ConversationAction 日志补齐 action、conversation_id、injection_id、expected_run_id 与 user_message_id。
  - **跨 transport 排队与 ownership**：`ActiveRun` 记录拥有者 transport，`ConversationRegistry` 保留 request / run id → conversation 别名（容量 1024）；新增 `TransportCommand::ForwardAction`，非 owning transport 上的 `UserMessageAction` / `BackgroundTaskCompletionAction` / `InjectContextAction` / `CancelAction` / `CancelSubagentAction` 转发给同 conversation 的活跃 transport。
  - **InjectContext 重定向与去重**：同 conversation 的 `expected_run_id` 指向旧 run 时重定向到当前活跃 request_id 并接收；不同 conversation 或未知 run 仍拒绝。注入与用户消息按 `injection_id` / `message_id` 去重，`queued / delivered / rejected / user_message_appended` 状态事件同时回发来源流与拥有者流。
  - **日志**：客户端派发后台完成无 parent headers 时改为 info（明确作为独立 transport Run 执行），不再输出误导性的 `rejecting ...` WARN；`activate` 取消旧 Run、上下文注入 forward / retarget / deliver / reject、重复用户消息、HTTP/2 action 接收与乱序丢弃补日志。
  - **测试**：新增 inbox stale/duplicate 丢弃单测、HTTP/2 无模型首帧与同 request_id 第二流用例、InjectContext 同 conversation 重定向与非 owner transport 转发/状态回显集成用例；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server --lib`（263 通过）、`interrupt`（19 通过）、`conversation_delivery`（4 通过）及 `agent_stream`（4 通过）全部通过；全量 `--no-fail-fast` 仅本机 Windows 工作区 CRLF prompt 模板导致的既有 `prefix_stability` 断言失败，与本次改动无关。
- 版本号升至 0.2.45。

## 0.2.44 — 2026-12-20

- **改进（issue #44 补充反馈：会话恢复时重复分类/再次超时，审批请求缺少下发与恢复日志）**：
  - **恢复重放复用审批决定**：`AutoReviewState` 新增按 `(conversation_id, tool_call_id)` 记录的最近手动审批决定（TTL 10 分钟）：`CachedApproval::Block{reason}` 或实验模式 `CachedApproval::Plain`。`review_call` 命中缓存时直接复用（不再调用分类器、不再等待一次超时），日志输出 `auto review approval decision reused for resumed tool call`，原 `auto review blocked tool call` 增加 `reused` 字段；`RunAction::Resume` 重放 pending tool round 时输出 `resuming pending tool round from conversation state`（`run_id` / `calls` / `tool_call_ids`）。
  - **审批下发日志**：`ToolDispatcher::start` 在派发 `Block` / `PlainManualApproval` 后输出 `auto review manual approval request dispatched`（`tool_call_id` / `tool` / `message_id` / `reason` / `plain_manual_approval`），便于核对审批请求已发往客户端。
  - **实验开关 `plainApprovalOnFailure`（默认关闭）**：开启后，分类器**失败**（超时 / 网络错误 / 5xx / 空响应 / 无效响应等，不含分类器明确拒绝）转手动审批时，不再写 `smart_mode_approval`（仅 `skip_approval=false` + `smart_mode_classifier_allowed=false`），让客户端走默认手动审批卡片，用于排查「带分类原因时不显示审批按钮」的客户端问题；明确的 `ALLOW` / `BLOCK` 判定不受影响。`ReviewDecision` 新增 `PlainManualApproval`，Shell / MCP / WebFetch / fetch_mcp_resource 编码均已适配。
  - `AutoReviewConfig` 新增 camelCase serde 字段 `plainApprovalOnFailure`（默认 `false`），旧配置缺省自动补齐。
- **测试**：新增 `auto_review_reuses_a_block_decision_for_a_replayed_tool_call`、`auto_review_plain_approval_on_failure_omits_the_reason`、`shell_plain_manual_approval_omits_smart_mode_approval` 与配置序列化断言；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server`（259 单测 + 全部集成测试）全部通过。
- 版本号升至 0.2.44。

## 0.2.43 — 2026-12-20

- **改进（issue #44：Auto-Review 官方分类器偶发超时后直接转人工，失败类型与来源不可区分）**：
  - **可配置超时**：`AutoReviewConfig` 新增 `officialTimeoutSeconds` / `magpieTimeoutSeconds`（默认 15 秒，允许 5–120 秒）；官方分类器由此前「发送 / 读响应体」两段各 10 秒改为单次总 deadline 覆盖发送与读取，超时错误记录阶段（`request` / `response`）与耗时；本地分类端点沿用 `magpieTimeoutSeconds`。
  - **失败分类**：`ClassifyFailure` 区分超时（含阶段）、网络错误、鉴权失败（HTTP 401/403）、上游状态（5xx/429/其他）、空响应、响应解码 / 模型输出无效、分类器返回 `Result::Error` 与本地配置错误。`review_call` 失败日志新增 `source` / `error_kind` / `stage` / `elapsed_ms` / `attempts` / `fallback_used` / `backup_error_kind`；手动审批 reason 改为写明分类来源、失败类型与耗时（例：`Auto-Review Cursor 官方分类器超时（上限 15 秒，已等待 15.0s），请手动审批。`），鉴权失败附带「可在控制台将分类器切换为 Magpie 模型」提示；官方明确拒绝仍原样保留 `block_reason`。
  - **瞬时失败重试一次**：`retryOnce`（默认开启）对超时、网络错误、5xx/429、空响应与无效响应重发一次同样的只读分类 RPC（`attempt_index` 递增为 1），不重放会话、不重复执行工具；鉴权失败、配置错误与明确 ALLOW/BLOCK 结论不重试。
  - **备用审核**：`backup { enabled, model }`（默认关闭，需显式启用并指定模型）。仅在官方分类器超时 / 网络错误 / 5xx / 空响应 / 无效响应 / `Result::Error` 等未给出结论时，改用指定 Magpie 模型复核同一分类载荷；官方明确的 ALLOW/BLOCK 保留原判不触发备用；备用也失败仍按 fail-closed 转手动审批，reason 同时写明主 / 备失败摘要；备用给出的 BLOCK 在 reason 前缀「备用审核（Magpie 模型复核）」。
  - 桌面端 Control API（`GET/PUT /__byok-api__/api/settings/auto-review`）自动兼容新字段；`set_auto_review_settings` 校验超时范围（5–120 秒）与备用模型必填；旧 `effective.json`（仅 `mode`/`model`）按默认值加载；集成测试通过 `router_with_agent_review(..., Some(upstream))` 把官方分类器指向本地假上游。
- **测试**：新增官方响应超过超时阈值（1 秒上限对照 1.2 秒延迟，调高到 5 秒后成功）、明确拒绝不重试不触发备用、超时重试一次后转备用、备用审核超时转人工、401 不重试不备用、瞬时 503/502 重试一次并携带 `attempt_index=1`、配置默认/校验/序列化、失败分类与审批原因文本等用例；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server` 全部通过。
- 版本号升至 0.2.43。

## 0.2.42 — 2026-12-19

- **修复（issue #40：官方与 Magpie 模型共存时，目录回退导致模型偏好丢失、选择器回到 Auto）**：官方共存模式下 `AvailableModels` / `GetUsableModels` 在官方上游失败、返回非 2xx 或合并失败时会回退「只有本地 Magpie 模型」的 200 目录。Cursor/Grok Build 客户端会把该响应当作完整目录：不在目录中的 `aiSettings.modelOverrideDisabled` 条目会被永久过滤删除（关闭过的官方模型再次出现），上次选中的官方模型不在目录时读取会回退 `default`（Auto）。
- **修复方式（`server/src/cursor/services/model_catalog.rs`）**：为两个目录接口分别缓存最近一次成功的官方 payload（内存 + `<data>/model-catalog/<endpoint>.bin` 持久化，30 天 TTL，记录帧格式与 `Content-Type`）：
  - 上游网络错误、合并/解帧失败、5xx / 429 / 408 时，用缓存官方目录 + 当前本地目录重新合并返回；没有缓存时保持原来的纯本地回退；引擎重启后从磁盘恢复缓存；
  - 401/403 等鉴权 / 客户端错误仍回退纯本地目录，不向未登录或无权限用户展示缓存的订阅模型；
  - `unary_payload()` 支持 gzip 压缩帧（flags=1）解压后合并，解压失败按合并失败处理；
  - 日志区分 `using cached official catalog` 与 `using local catalog`，便于按 `Cursor catalog` 关键字排查。
- **测试**：新增上游失败复用缓存、5xx/429 复用缓存、401/403 不泄露缓存、引擎重启后磁盘缓存、过期缓存忽略、gzip 压缩帧合并、缓存编码往返/损坏拒绝用例；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server` 全部通过。
- 版本号升至 0.2.42。

## 0.2.41 — 2026-12-19

- **修复（issue #38：引擎重启或旧会话重连后 RunSSE/RunPoll 永久悬挂）**：`TransportRegistry::wait_route()` 等不到 BidiAppend/Run 注册路由时会无限等待。引擎的路由表（`local` / `upstream`）只在进程内存中：引擎重启（控制台改设置、升级、崩溃自愈）或旧 transport 结束后，客户端若对旧 `request_id` 续接 `RunSSE`/`RunPoll` 而不重发 `BidiAppend`，请求连响应头都不返回，界面停在「Planning next moves」直到手动 Stop，而新窗口/新分支因发出新的 append 建立路由仍正常。
- **修复方式**：`TransportRegistry::wait_route()` 改为有界等待（默认 20 秒，`set_route_wait_timeout()` 可调，测试用短窗口），超时返回 `None`；`RunSSE` / `RunPoll` handler 超时后返回 HTTP 200 的 Connect `not_found` 结束帧（`route_unavailable_response`，message 提示请求已不可用、引擎可能已重启），并记录 `no append registered a route before the wait timeout` warn 日志（含 `request_id` / `timeout_ms`）与 trace 结束原因。正常「流先于 append 到达」的竞态（`RunPoll`/`RunSSE` 先打开、append 随后注册路由）仍在等待窗口内正常恢复，不受影响。
- **测试**：新增 `run_sse_for_an_unknown_request_ends_with_not_found_after_route_timeout`、`run_poll_for_an_unknown_request_ends_with_not_found_after_route_timeout`（`server/tests/protocol_modes.rs`）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server` 全部通过。
- 版本号升至 0.2.41。

## 0.2.40 — 2026-12-18

- **修复（checkpoint 中 system 消息被编码为数组，issue #36）**：`cursor/checkpoint/messages/encode.rs` 的 `stable_messages()` 将系统提示词构造成 `ProjectedContent::Parts([Text])`，`wire_message()` 对所有角色统一调用 `wire_content()`，将 `Parts` 序列化为数组 `[{"type":"text",...}]`。Magpie 会话写入的 system root 因此为数组；切回官方模型或混用模型继续对话时，Cursor 校验 blob 会报 `Invalid conversation message: System message content must be a string, got array`。
- **修复方式**：`wire_message()` 对 `Role::System` 走专用 `wire_system_content()`，要求单个文本 part 并输出 `Value::String`；`user` / `assistant` / `tool` 编码保持不变。`decode_text()` 本就同时支持字符串与旧数组格式，已有 checkpoint 可正常读取；旧会话先用 Magpie 模型发送一轮即可由引擎重写为字符串 system root。
- **测试**：新增 system root 字符串编码与解码往返、旧数组 system root 仍可解码、system 非文本内容报错用例；`cargo test -p cursor-server`、严格 clippy 通过；真机验证 Magpie 新 checkpoint 切官方模型不再报错。
- 版本号升至 0.2.40。

## 1.0.6 — 2026-12-18

- **新增（桌面设置页的 Agent Review / Auto-Review 配置）**：参考桥接控制台，在「设置」页新增两张卡片，保存后桌面端引擎立即生效，无需重启应用：
  - **Agent Review**：模型来源（Cursor 官方模型 / Magpie 模型）、Magpie 模型选择（已配置的内置模型与插件模型）、上下文预算（省约 50K / 标准约 100K / 深入约 200K token）、提示词编辑与「恢复默认提示词」（默认文本由引擎下发 `default_instructions`）。官方模式保持 Cursor 订阅与计费；Magpie 模式由所选本地模型完成 review。
  - **Auto-Review**：分类器来源（Cursor 官方分类器 / Magpie 模型）与 Magpie 模型选择。官方模式调用失败（未订阅 / 401 / 超时等）按 fail-closed 转手动审批，不会自动放行；Auto-Review 只决定动作是否需要手动审批，允许列表仍按原规则生效。
  - 后端新增 `GET/PUT /__byok-api__/api/settings/agent-review`、`GET/PUT /__byok-api__/api/settings/auto-review`，将配置持久化到 `service_settings`（`agent_review` / `auto_review`）并同步到 CursorHarness、代理路由与 Bugbot/分类器状态；选择 Magpie 时校验必须指定模型。
  - 审核模型支持三类标识：桌面内置模型 hash、桥接模型的 Magpie catalogue id（`model_id`）与插件模型 ID（`plugin:...`）；Agent Review 的插件模型使用 200K 默认窗口计算预算。
- **改进（添加模型时「备注」不再必填）**：此前桌面端表单与后端 `normalize_model_input` 都把 `tooltip_data` 当作必填项（原实现要求模型说明非空）。现在备注留空时自动回退为「显示名称」（与旧版配置导入规则一致），备注不参与 model hash，已有模型配置与路由不受影响；表单提示同步改为可选项。
- **随包引擎升级至 0.2.39**：包含桌面审核设置存储与实时生效、Agent Review/Auto-Review 模型解析扩展，以及模型备注回退。
- 版本号为 `1.0.6`。

## 0.2.39 — 2026-12-18

- **新增（桌面端审核设置持久化与实时生效）**：`store::settings` 新增 `agent_review` / `auto_review` 配置读写（`AgentReviewConfig` / `AutoReviewConfig`，含 Magpie 模式必须指定模型的校验）；`ControlService` 新增对应 getter/setter 并同步到 `CursorHarness` 与 `TransportRegistry`；桌面控制 API 新增 `GET/PUT /__byok-api__/api/settings/agent-review`（返回内置默认提示词 `default_instructions`）与 `/api/settings/auto-review`。
- **机制**：`App::new` 在启动时读取已保存配置并传入 `api::router_with_agent_review` 与 `CursorHarness`；`BugbotRegistry` 改为共享 `Arc<RwLock<AgentReviewConfig>>` 句柄，与 TransportRegistry 的 Agent Review 状态同步，运行中切换官方/Magpie 模式即时生效（代理路由、本地 bugbot 路由与 Auto-Review 本地分类端点均读取实时配置）。
- **改进（审核模型解析）**：Agent Review 与 Auto-Review Magpie 分类器同时接受内置模型 hash、模型 id 与插件模型 ID（`plugin:`）；Agent Review 插件模型以 200K 默认窗口与描述符 `maxOutputTokens` 计算预算（`resolve_review_model`）。
- **改进（模型备注可选）**：`normalize_model_input` 在 `tooltip_data` 为空时回退为 `display_name`（与旧版配置导入一致），桌面端新增/编辑模型不再要求填写备注；`model_hash` 不含备注字段，已有配置与路由不变。
- **测试**：新增存储设置持久化/校验单测、空备注回退单测；`cargo test -p cursor-server`（本机 CRLF 检出下跳过 1 个既有模板断言）、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`npm --prefix apps/desktop run check` 均通过。
- 版本号升至 0.2.39。

## 0.2.38 — 2026-12-17

- **新增（Auto-Review 分类器接管，issue #34）**：Grok Build（Cursor）Run Mode「Auto-Review」此前不可用；桥接目录的 BYOK 模型未声明分类器支持，且引擎不处理 `aiserver.v1.AiService/ClassifyAgentAutoReview`。
  - 模型目录（`cursor/services/model_catalog.rs`）为本地与插件模型写入 `AvailableModel.supports_smart_mode_classifier = true`（tag 45）。
  - 新增 `cursor/services/auto_review.rs`：对 Shell / MCP / fetch_mcp_resource / WebFetch 构造 `SmartModeClassifierArgs`（目标、工作区路径、project/user/admin auto-run instructions、最近 2 条 user/assistant 对话，8K 字符上限）。官方模式使用当前 Run 捕获的 Cursor 凭证与请求头调用 `https://api2.cursor.sh/aiserver.v1.AiService/ClassifyAgentAutoReview`（10 秒超时）；Magpie 模式用控制台指定的模型本地分类（15 秒超时）。任何错误、空结果或非 ALLOW 结果按 fail-closed 转手动审批。
  - Tool codec（Shell / MCP / fetch_mcp_resource / WebFetch）：ALLOW 写 `skip_approval=true` + `smart_mode_classifier_allowed=true`；BLOCK 写 `smart_mode_approval{request_id, reason}`。
  - Magpie 模式下本地响应 `POST /aiserver.v1.AiService/ClassifyAgentAutoReview`（覆盖 managed-local / 私有推理客户端直连），官方模式透传上游。
  - 请求上下文补齐：`UserMessageAction` / `ExecutePlanAction` 无内联 `RequestContext` 且无 `request_context_parts` 时，经 exec 协议 `RequestContextArgs` 向客户端请求上下文（10 秒超时回退默认上下文），使 headless CLI 等客户端也能启用 Auto-Review；`ResumeAction` 保持原行为。blob 模式刷新上下文时补齐 `env` 与 auto-run 权限字段。
  - `classify_magpie` 的分类调用 ID 改用 UUID，避免同一 `tool_call_id` 重复分类触发 `llm_calls.call_id` 唯一约束。
- **验证**：`cargo test -p cursor-server`（新增 `server/tests/auto_review.rs` 4 项与工具编码/派发单测；本机 CRLF 检出下 1 个既有模板断言 `prefix_stability::every_captured_mode_owns_and_renders_its_runtime_template` 因 LF 断言失败，已单独跳过验证其余全部通过）、`cargo clippy -p cursor-server --all-targets -- -D warnings` 通过；真实 `cursor-agent -p --auto-review` 与 Grok Build 3.35.4 界面实测官方/Magpie 的允许与拦截流程。
- 版本号升至 0.2.38。

## 0.2.37 — 2026-12-16

- **修复（Grok Build 3.34.23 / 3.35.4 在 HTTP/1.1 下一直「正在重新连接…」，issue #32 / #33）**：新客户端在 HTTP/2 被禁用时会为 `AgentService/Run` 启用 `wss://api2.cursor.sh/agent/v1/run`（`agent.v1.AgentWebSocketProtocol`）传输。桥接只实现 HTTP 传输，hudsucker 会先用 101 接受升级再把 WebSocket 原样转发到 Cursor 官方，客户端因拿不到本地模型响应而不断重试，界面停在「正在重新连接…」。
- **Statsig**：`cursor/services/analytics.rs` 在本地与上游 `BootstrapStatsig` 中同时关闭 `nal_websocket_client`（原名与 djb2 哈希键），让客户端回到 `BidiAppend/RunSSE` 或 HTTP/2 `AgentService/Run`。
- **代理兜底**：`local_app/proxy.rs` 对 cursor 主机的 `/agent/v1/run` WebSocket 升级直接返回 `426 Upgrade Required`；客户端把 426 视为 `upgrade-refused` 并记住改走 HTTP，覆盖客户端仍缓存旧 gate 的情况。
- **测试**：新增 `nal_websocket_client` 哈希键与关闭结果单测、代理拒绝 `/agent/v1/run` 升级返回 426 的单测；`cargo test -p cursor-server` 与严格 clippy 通过。
- 版本号升至 0.2.37。

## 0.2.36 — 2026-12-16

- **构建（发布体积优化）**：根 `Cargo.toml` 新增 `[profile.release]`：`strip = "symbols"`、`lto = "thin"`、`codegen-units = 1`，发布二进制去掉符号表并跨 crate 内联去死代码；`panic = "unwind"` 与全部 8 种 tree-sitter 语法保持不变。
- **依赖（统一加密后端为 ring）**：`rcgen` 去掉 `aws_lc_rs` feature（使用默认 `ring`），`local_app/proxy.rs` 的 `RcgenAuthority` 与 rustls connector 改用 `rustls::crypto::ring::default_provider()`；vendored `hudsucker` 的 `tokio-rustls` 关闭默认 feature 并显式启用 `ring`，不再经 `tokio-rustls` 默认值引入 `aws-lc-rs`。`aws-lc-rs` / `aws-lc-sys`（CMake 构建的 4.3MB 静态库）从依赖树移除。
- **本地 CA（适配 ring 后端）**：ring 不提供 RSA 密钥生成，新建 CA 改用 ECDSA P-256（`PKCS_ECDSA_P256_SHA256`）；既有 RSA CA 私钥仍由 `KeyPair::from_pem` 正常加载并继续签发叶子证书，已信任 CA 的用户无需更换证书。
- **测试**：`cargo test -p cursor-server`（NO_PROXY 本地回环）与严格 clippy 通过；本机实测本地代理、HTTPS 转发与证书签发正常。
- 版本号升至 0.2.36。

## 0.2.35 — 2026-12-16

- **新增（无模型待机启动）**：桥接引擎允许空的模型目录与空的选中模型。此前 `catalogue()` 要求 `model` 必须存在于非空 `models` 中，`replace_bridge_models` 也拒绝空目录，用户首次安装尚未在 Magpie 配置供应商模型时引擎无法启动。现在空目录是合法待机状态（`default_model_hash` 为空、模型表清空），代理仍正常就绪；Magpie 后续写入模型目录后引擎按既有 2 秒热更新自动加载，无需重启。
- **默认模型哈希**：`set_bridge_default_model_hash` 改为接受 `Option<&str>`，空值删除既有哈希；选中模型为空时回退目录第一行（空目录时默认模型为空）。
- **测试**：新增空目录待机、空选中模型保留目录、非空选中模型仍拒绝、默认哈希设置/清除与空目录替换用例；`cargo test -p cursor-server`（NO_PROXY 本地回环）与严格 clippy 通过；实机验证空目录启动 `ready models=0` → 写入模型 `catalogue models=2` → 清空 `catalogue models=0`。
- 版本号升至 0.2.35。

## 0.2.34 — 2026-12-15

- **修复（子代理指定不同模型时没有推理强度）**：父代理 Opus（1M Max Fast）并把 Explore/Task 子代理模型设为 Sonnet（1M Max Fast）时，子代理请求 `group/sonnet` 的 `reasoning_effort` 为空、`fast=0`，Magpie 日志没有「推理强度」行。0.2.33 的继承只覆盖「子代理与父代理同模型」，跨模型时无参数可继承。
- **修复方式**：父请求的 `subagent_model_overrides`（Cursor Task Models 设置，例如 `explore → Sonnet × 1M × max × fast`）随请求模型快照一起保留（`RequestModelSnapshot`）；子代理请求编译时，若自身未携带 reasoning 参数，先按子代理模型 id 匹配当前请求 / 父请求的 override 并应用其 effort、fast 与上下文档位（`inherited="subagent_model"` / `"parent_subagent_model"`），无匹配时再回退到同模型父继承（`"parent"`）。
- **日志**：`resolved run model` 新增 `overrides`（如 `["explore:…[1000000|max|true]"]`），`inherited` 显示继承来源。
- **真机验证**：父 Opus 1M Max Fast、Explore Subagent Model = Sonnet 1M Max Fast；两个并行子代理请求均为 `group/sonnet`、`reasoning_effort=max`、`fast=1`，Magpie routing 全部 `effort=max`；子代理执行 Shell 输出 `sonnet-a-ok` / `sonnet-b-ok`，完成后父代理汇总成功。
- **测试**：新增跨模型 override（当前请求/父请求）、override 无 effort 忽略、同模型父继承回退等用例；`cargo test -p cursor-server` 与严格 clippy 全部通过。
- 版本号升至 0.2.34。

## 1.0.5 — 2026-12-15

- **随包引擎升级至 0.2.34**：包含 0.2.33 与 0.2.34 的子代理推理强度修复——Task / Multitask 子代理与父代理同模型时继承父请求的 reasoning effort、fast 与上下文档位；跨模型时按 Cursor Task Models 设置（父请求的 `subagent_model_overrides`）应用子代理模型的 effort / fast / context（实测父 Opus + Explore 子代理 Sonnet 1M Max Fast：子代理请求为 `group/sonnet`、`reasoning_effort=max`、`fast=1`）。
- **可观测性**：`resolved run model` 日志包含 `effort` / `fast` / `context` / `subagent` / `inherited` / `overrides`。
- 版本号为 `1.0.5`。

## 0.2.33 — 2026-12-15

- **修复（Task / Multitask 子代理没有推理强度）**：Real-machine 对比父子请求日志可见，子代理请求 `reasoning_effort` 为空、`fast=0`，父代理为 `max` / `fast=1`。根因在 Cursor 客户端：`Task` 工具的 `model` 参数会被解析成裸父模型 id，子代理 run 的 `requested_model` 只带 `modelId`，不带父代理选中的 `context` / `reasoning` / `fast` 参数；桥接 Anthropic 模型的 `anthropic_thinking_effort` 又是 `none`（不补默认思考档位），于是发往上游的 `/v1/messages` 没有 `output_config.effort`，Magpie 请求日志里没有「推理强度」行。
- **修复方式**：会话注册表按请求 ID 保留解析后的 `ModelSpec` 快照（最近 256 条）；Task 子代理请求（带 `x-parent-request-id` 父请求头）编译时，若自身未携带 reasoning 参数且模型与父相同，则继承父请求的 reasoning effort、fast 与上下文档位。实测把 Task 的 `model` 注入为目录变体字符串反而会被客户端原样发往上游并报 `ERROR_BAD_MODEL_NAME`，因此 `Task.model` 注入保持裸模型 id。
- **日志**：新增 INFO 日志 `resolved run model`（model_id / effort / fast / context / subagent / inherited）便于核对父子请求。
- **测试**：新增 `inherit_parent_model`（同模型复制父选择、异模型不继承）、`RequestModels` 快照覆盖与容量淘汰、`prepare_call` 默认/显式 model 注入用例；`cargo test -p cursor-server` 与严格 clippy 全部通过。
- 版本号升至 0.2.33。

## 0.2.32 — 2026-12-15

- **修复（控制台排序不生效）**：桥接引擎此前在解析 `connection.json` 时按 `m.id != c.model` 把当前选中模型强制排到目录第 0 位，导致控制台 `modelOrder` 调整的顺序在 Grok Build（Cursor）里总被选中模型抢占第一。现在 `catalogue()` 保留 `effective.json` 的模型顺序（即控制台 `modelOrder`）；选中模型改由 `bridge_default_model_hash` 设置单独记录，`GetDefaultModel` / `GetDefaultModelForCli` 优先返回该模型，哈希缺失或失效时回退第一行，保持新会话默认模型行为不变。
- **热更新**：引擎每 2 秒重读连接文件时同时更新默认模型哈希与模型目录，选中模型切换后无需重启。
- **测试**：新增强调顺序保留 + 默认模型哈希，以及默认模型查询优先选中模型、未知哈希回退第一行的用例；`cargo test -p cursor-server` 210 项及集成测试全部通过，严格 clippy 无警告。
- 版本号升至 0.2.32。

## 1.0.4 — 2026-12-15

- **随包引擎升级至 0.2.32**：包含 0.2.25–0.2.32 的全部引擎增强与修复（HTTP/1.0 轮询、HTTP/2 双向流与 Agent Review 三协议入口、Agent Review 上下文预算与自定义提示词、Read 图片 Blob 同步修复等）。
- **模型目录顺序**：桥接 `catalogue()` 不再把当前连接选中的模型强制排到目录第 0 位，模型目录顺序保留 `effective.json`（控制台 `modelOrder`）的设置；选中模型改由 `bridge_default_model_hash` 作为显式默认模型，`GetDefaultModel` / `GetDefaultModelForCli` 仍优先返回该模型。桌面端未设置该字段时继续回退目录第一行，行为不变。
- **桌面端行为不变**：桌面应用内配置的模型列表与默认模型逻辑保持原样；本次改动只影响下游插件使用的无头桥接目录排序。
- 版本号为 `1.0.4`。

本仓库从引擎 `0.2.23` 开始记录。更早的逐版本变化（插件 0.2.2 → 0.2.64 期间）见
[插件仓库 CHANGELOG](https://github.com/kingchen95272025/magpie-agent-cursor-bridge-enhanced/blob/master/CHANGELOG.md)。

## 0.2.31 — 2026-12-14

- **新增（HTTP/1.0 轮询）**：实现 `AgentService/RunPoll` 本地长轮询（`api/cursor/run_poll.rs`）：OutputHub 历史回放 + 每 run 序号游标，兼容 `BidiPollResponse`（`data` 为十六进制 `AgentServerMessage`、`seqno` 跨 poll 连续、结束 `eof=true`）；上游 run 保持转发。
- **新增（HTTP/2 双向流）**：实现 `AgentService/Run` Connect bidi 本地接管（`local_app/agent_stream.rs`）：增量拆帧、gzip 压缩帧（`0x01` 标志 + `Connect-Content-Encoding`）解压、首帧模型判定本地/上游；官方模型请求重建原始前缀后交还代理转发。
- **新增（Agent Review 三协议）**：`StreamBugBotAgentic`（h2 bidi）与 `StreamBugBotAgenticPoll`（HTTP/1.0 poll）本地入口复用现有 review 会话。
- **协议选择**：`GetServerConfig` 读取 `CURSOR_BRIDGE_HTTP_PROTOCOL`，`auto` 与显式 `http2` 时解除 `FORCE_ALL_DISABLED`（跟随 Grok Build 默认）；`http1.1`/`http1.0` 保持 HTTP/1.1 兜底。
- **代理**：内置 `vendor/hudsucker` 补丁保留上游 HTTP/2 版本（不强制降级 HTTP/1.1），本地重写请求显式使用 HTTP/1.1；本地重写加入 `RunPoll` 路由。
- **测试**：新增 Connect 拆帧/解压、h2 Run 本地与上游、Agent Review 轮询包装、`GetServerConfig` 档位单测，以及 `protocol_modes.rs` 的 RunPoll 端到端用例。
- 版本号升至 0.2.31。

## 0.2.30 — 2026-12-14

- **新增（自定义 Agent Review 提示词）**：`agentReview.instructions` 支持控制台编辑 review 系统提示词；空值使用内置默认，控制台「恢复默认提示词」把编辑框还原为默认文本。引擎限制 32K 字符（UTF-8 安全截断），控制台侧限制 16K。
- **测试**：新增自定义提示词、空白回落与超长截断用例；`cargo test -p cursor-server` 203 通过，严格 clippy 无警告。
- 版本号升至 0.2.30。

## 0.2.29 — 2026-12-14

- **修复（Agent Review 上下文去重过激）**：0.2.28 把「diff 完整包含」当成文件已完整可见，导致 247 个上下文文件全部跳过，模型只能看到 8.7K 的 hunk、随即请求 `read`。实际上 diff 只含 hunk 行，未改动的上下文仍然重要。现在不再整份去重：上下文文件统一按 diff hunk 行号 ±20 行切片，并限制在输入预算的 40% 内（实测输入约 30–50K，仍远低于旧版 169K）。
- **新增（上下文预算档位）**：`agentReview.budget` 支持 `economy` / `standard` / `deep`，输入上限分别约 50K / 100K / 200K token，仍按模型窗口收敛；控制台可选择，切换后引擎自动重启。
- **上下文排序**：被 diff 引用的文件优先，同组内按改动量降序，避免少量大改被大量小文件淹没。
- **测试**：新增上下文切片、预算档位相关用例；`cargo test -p cursor-server` 202 通过，严格 clippy 无警告。
- 版本号升至 0.2.29。

## 0.2.28 — 2026-12-14

- **优化（Agent Review 上下文占用，issue #26 后续）**：用户反馈单次 review 占用 169K/200K token、缓存命中 0%。根因是输入预算写死 `600K` 字符且不感知模型窗口，每次必然吃满。现在改为 token 预算：默认 100K，按「模型窗口 − 输出预留 − 工具预留」收敛；小窗口同步缩小预留，避免算出 0 预算后提交空 review；发送给 provider 的 `max_tokens` 与预算使用同一个输出预留，保证 input + output 不超窗。
- **裁剪**：diff 按改动行数降序填充，并为被引用的 context 预留 25% 预算；跳过 lock 文件、生成代码（`.min.js` / `.map` / `.pb.go` / `*.generated.*`）、vendored 与构建目录（含仓库根目录）；context 文件同样先过过滤，未被 diff 引用且非源码的直接丢弃；diff 已完整包含的 context 不再重复（相对路径精确匹配，避免根 `Cargo.toml` 与 `server/Cargo.toml` 互吞）；被引用文件按 diff hunk 行号 ±40 行切片，纯删除 hunk 用旧行号锚点，替代原先的头部字节硬切。
- **缓存**：Anthropic 请求同时给首条 user（稳定的 review 前缀）和最新 user 打 `cache_control`；此前每轮只标记最新消息，首轮的大前缀无法在第二轮命中缓存。断点总数仍不超过 Anthropic 上限 4 个。
- **工具降级**：客户端拒绝执行 read/grep/ls 后按 1 小时记忆，后续 review 首轮直接要求最终结论，省一次 15 秒超时与一轮全量请求；同时保留一次纠正机会，避免模型不配合时直接返回空报告。单个工具结果上限 200K→24K 字符，整轮累计 48K 字符，防止多轮工具结果叠加超窗。
- **可观测性**：新增 `bugbot review input rendered` 日志（估算 token、diff/context 的保留/过滤/截断/去重数量），便于按真实仓库校准预算。
- **测试**：新增预算窗口、lock/生成文件过滤、context 去重与窗口切片、纯删除锚点、路径边界、工具结果上限等用例；`cargo test -p cursor-server` 200 通过，严格 clippy 无警告。
- 版本号升至 0.2.28。

## 0.2.27 — 2026-12-14

- **修复（Read 图片工具卡片裂图，issue #28）**：Agent 通过 `Read` 读取本地图片/截图后，模型能看到图，但 Cursor 聊天窗口的工具卡片显示裂图。根因是 `ConversationOutput::forward_completion` 只把图片写入本地 `bridge.db`，随后把工具结果改写成引用式 `DataBlobId`，却从未通过 `SetBlobArgs` 把该 Blob 同步给 Cursor；客户端渲染时查不到 Blob，重试后回退 `mg-media://` fetch，触发 CSP/CORS 拦截，最终显示裂图。现在先经 `BlobSynchronizer::persist` 同步图片 Blob，再改写为 `DataBlobId`；同步失败时保留内联图片字节，让「裂图」降级为旧的内联渲染，而不是整轮 Run 失败。
- **存储**：Read 图片 Blob 在其 Step 上补充 `BlobEdge`，避免 `clear_statistics` 清理 trace 时误回收仍被 Turn 引用的图片。
- **可观测性**：同步成功后记录一条 `synchronized Read-tool image Blob to Cursor`（路径、字节数、BlobID），同步失败保留内联数据并记录 warn，便于现场定位。
- **测试**：新增 `server/tests/read_image_blob_sync.rs`：断言图片 Blob 经 `SetBlobArgs` 同步且 Step 保留父边；客户端拒绝同步时保留内联数据、Run 正常结束且模型仍收到图片；同一图片重复读取只同步一次且两个 Step 均保持可达。
- 版本号升至 0.2.27。

## 0.2.26 — 2026-12-14

- **新增（Agent Review Magpie 模式）**：控制台可选择 Agent Review 由 Cursor 官方模型或指定 Magpie 模型执行。Magpie 模式下引擎本地服务 `StreamBugBotAgenticSSE`，解析 `StreamBugBotRequest`（diff / 上下文文件 / 指令），调用 Magpie 模型并返回 `BugReports`；输入按 600K 字符预算裁剪，避免超出模型上下文。
- **多轮工具协议**：支持 read/grep/ls 的 `ExecServerMessage` 往返与多轮迭代（默认 5 轮，deep_review 8 轮）；当前 Cursor 客户端只回心跳、不执行本地工具时，15 秒后降级为直接输出结论（日志 `tools_unavailable=true`），不再多轮空等。
- **修复**：`Connection.agentReview` 按 camelCase 反序列化（此前会静默回落官方模式）；控制台配置的模型 ID 通过 `store.model_by_id` 解析为 provider hash（此前报 unknown model）。
- **测试**：新增 Agent Review 单测（配置、路由、JSON 多对象解析、输入预算、工具动作）。
- 版本号升至 0.2.26。

## 0.2.25 — 2026-12-14

- **修复（Agent Review 一直 Reviewing）**：Cursor 的 Agent Review（bugbot）在 `cursor.general.disableHttp2` 下通过 `BidiAppend` 上传 `StreamBugBotAgenticClientMessage`。桥接此前把它当作 Run 会话的 `AgentClientMessage` 解码，失败后返回 400，配对的下行 SSE 永远等不到 start，界面无限停在「Reviewing your changes...」（issue #26）。现在无法解码的 `BidiAppend` 原样转发 Cursor 上游，并把该 `request_id` 标记为 upstream 路由，同一会话后续可解码的消息（KV / exec 结果）也不会再被误判为本地 Run。
- **测试**：新增 `server/tests/agent_review.rs`：bugbot 载荷转发上游、可解码消息不泄漏上游、bugbot 载荷不能解码为 `AgentClientMessage` 三条用例。
- **边界**：Agent Review 仍使用 Cursor 官方模型（默认 `claude-sonnet-5-thinking-high`）与官方计费，Magpie 不参与；无官方权益时由上游返回明确错误，不再无限等待。
- 版本号升至 0.2.25。

## 0.2.24 — 2026-12-09

- **修复（桥接默认思考档位）**：无头桥接中 `endpoint: "anthropic"` 的模型不再继承桌面应用的 `xhigh` thinking 默认。`catalogue()` 显式写入 `anthropic_thinking_effort: "none"`，`normalize_model_input` 将 `none` 归一为未设置；Cursor 请求显式携带的 effort / thinking 仍然优先透传。此前仅切换请求格式就会把模型推到最高推理档，导致探索性工具调用（尤其是读文件）异常增多。
- **测试**：新增「`none` 关闭默认」「桌面输入保持 `xhigh`」「显式 effort 保留」「未设置 endpoint 行为不变」四组用例；`cargo fmt`、`cargo clippy -D warnings` 与相关单测通过。
- 版本号升至 0.2.24。

## 1.0.3 — 2026-12-09

- **修复（桥接 Anthropic 请求格式）**：随包引擎升级至 `0.2.24`。无头桥接中 `endpoint: "anthropic"` 的模型不再继承 `xhigh` thinking 默认，只透传 Cursor 请求显式携带的 effort / thinking，避免切换请求格式后探索性工具调用（大量读文件）异常增多。
- **桌面端行为不变**：桌面应用内配置的 Anthropic 模型仍保留原有 `xhigh` 默认；本次改动只影响下游插件使用的无头桥接目录。
- **下游**：插件 `v0.2.67` 固定引用 `engine-0.2.24` 并已重建五平台二进制。
- 版本号为 `1.0.3`。

## 1.0.2 — 2026-12-09

首个独立桌面客户端发布：

- 提供 macOS（arm64 / x64）、Windows x64、Linux x64 桌面安装包，见
  [GitHub Releases](https://github.com/kingchen95272025/cursor-byok-enhanced/releases/latest)。
- 客户端使用本仓库的更新源与新的 Tauri 更新签名密钥；安装后由本仓库的 `latest.json` 提供升级。
- 合并引擎 `0.2.23` 的全部增强：Cursor 3.27/3.29+/3.33 协议兼容、后台子代理完成链路、
  MCP 大目录紧凑渲染、轻量模式与 Linux 用户级证书信任。
- 版本号为 `1.0.2`；引擎自身版本仍为 `0.2.23`。

## 0.2.23 — 2026-12-09

首次把 `magpie-agent-cursor-bridge-enhanced` 对底层引擎的全部改动同步到本仓库，基线为
`leookun/cursor-byok` 归档 HEAD `31e9f5c`。本仓库作为**独立可用的网关与桌面应用**发布，
同时被下游插件直接作为底层引擎构建；发布标签 `engine-0.2.23`。完整说明见
[docs/ENGINE-CHANGES.md](./docs/ENGINE-CHANGES.md)。

### 协议与传输

- `BidiAppend` 同时接受 `data_binary`（Cursor 3.29+ 原始字节）与 hex `data`；解码失败落 `.bin` 原始报文。
- 移除 `ConversationStateStructure.plan`（tag 7），避免 Cursor 3.27 的非长度分隔 wire type 导致整条请求解码失败。
- 不含模型的 append 路由到本地 BYOK，兼容 agent-host 心跳与失败重试。
- Cursor 3.33 后台完成通知：从请求体补全 tool call id；已绑定 parent 的 transport 复用 parent header。
- 缺失的 `UserMessage.message_id` 由文本摘要生成，保证重试幂等。

### 无头运行

- 新增 `cursor-magpie-bridge` 二进制：本地 TLS 代理 + 后端服务，不写 Cursor 设置与桌面数据库。
- 连接文件每 2 秒热更新，原子替换模型目录；非法内容保留上一份完整目录。
- stdout 只输出 `ready` / `catalogue` 事件；stdin 关闭与信号触发优雅退出。
- `--init-ca` 仅初始化 CA，不修改系统信任；`start_proxy_only` 端口优先复用持久化端口。
- 轻量模式（`CURSOR_BRIDGE_RUN_MODE=lite`）：SQLite 内存库，不写 `bridge.db`。

### Statsig 与模型目录

- 本地/上游 Statsig bootstrap 显式开启 `long_running_jobs`、`agent_store_sync_client`、`cursor_agent_host`，关闭 `agent_host_local_loop`。
- 修正 djb2 算法与进制（`hash*31+charCode` 十进制），`hash_used` 返回 `djb2`。
- 默认 `LocalCatalogOnly`：只发布本地模型并隐藏 Auto；`CURSOR_BRIDGE_OFFICIAL_MODELS=1` 时合并官方目录。
- 目录合并失败降级本地目录，不再向客户端返回 500。
- 模型显示名取第一个 ` · ` 段，路由与 `tooltip_data` 不变。

### 后台子代理

- 完成通知进入运行时：活跃流注入、空闲流重放、无父头时按客户端派发的普通 Run 执行。
- 完成通知批内结构先校验、入队后才去重；`conversation_id + tool_call_id` 5 分钟幂等。
- 重复完成正常结束自己的 `RunSSE`，不截断原始请求。
- checkpoint 回写 Success / Error / Aborted、完成时间与 `completion_reason`；子代理 id 可由父 tool call 绑定恢复。
- `is_background` 取客户端 `background_reason` 与模型 `run_in_background` 的并集；`CURSOR_BRIDGE_SUBAGENT_MODE=sync` 强制同步。
- 父回合在后台子代理运行时正常结束，2 秒空闲释放 transport；服务端唤醒仅作兜底。

### MCP 与投影

- 子代理 MCP 目录超过 8,000 tokens 时紧凑渲染（去 schema，引导 `GetMcpTools`）。
- 请求上下文投影只保留最新一份；紧凑文本只替换模型面对副本，不改写持久化消息。

### 存储

- `replace_bridge_models` 单事务原子替换，先解除 `llm_calls.model_hash` 外键引用。
- 轻量内存库使用 shared-cache，保持常驻连接与 schema。

### Linux

- 证书信任接受系统锚点、Cursor `argv.json` 与安装器写入的 NSS 指纹（`ca/trusted.json`），无需 root。
- `openssl-sys` 在 Linux target 下改为 vendored，支持 amd64 容器交叉编译 arm64；macOS/Windows 保持原生 TLS；补全 `openssl-src` 锁文件。

### 质量

- 对同步代码执行 rustfmt；修复 clippy `needless_update` 与 `cloned_ref_to_slice_refs` 告警。
- 新增/调整单测覆盖目录校验、Statsig 哈希、模型目录、MCP 紧凑渲染、完成通知去重与投影预算。
- `cargo check`、`cargo clippy -D warnings` 通过；`cargo test -p cursor-server` 见仓库 CI。
