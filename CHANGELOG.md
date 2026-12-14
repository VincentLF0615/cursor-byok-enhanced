# Changelog

本仓库从引擎 `0.2.23` 开始记录。更早的逐版本变化（插件 0.2.2 → 0.2.64 期间）见
[插件仓库 CHANGELOG](https://github.com/kingchen95272025/magpie-agent-cursor-bridge-enhanced/blob/master/CHANGELOG.md)。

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
