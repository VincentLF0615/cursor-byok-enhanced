# 版本与下游约定

本仓库是**独立项目**，同时被 `magpie-agent-cursor-bridge-enhanced` 作为底层引擎直接消费。本文定义版本发布、下游升级与基准比较的规则。

## 一、三个角色

| 角色 | 位置 | 权限 | 职责 |
|---|---|---|---|
| `0.2.56` | `0.3.14` | issue #57：reqwest 启用 `native-tls-alpn`，native-tls 客户端通告 ALPN 并按协商切换 HTTP/2，修复官方模型/元数据请求访问 HTTP/2-only 的 `agentn.global.api5.cursor.sh` 失败 |
| `0.2.55` | `0.3.12` | issue #54 + #55：模型显示名保留 Magpie 完整标签「模型名 · 供应商」与别名原样显示；根运行/子代理大 MCP 目录（>8,000 tokens）统一紧凑渲染，缺 `GetMcpTools` 的 mode 自动补工具定义；默认 Context 档位跟随模型声明窗口（1M → `1m`、自定义窗口用数值）；规则内容去重 |
| `0.2.54` | —（并入 `0.2.55`） | issue #54：默认模型显示名保留 Magpie 完整标签与别名原样显示（未单独随插件发布） |
| `0.2.53` | `0.3.9` | issue #52：官方目录上游请求 4 秒超时并回退缓存/本地目录；出站 reqwest 客户端 10 秒连接超时；HTTP/2 官方模型 Run 改经 native-tls + 系统代理的 reqwest 流式转发；hudsucker 优先使用系统根证书 |
| `0.2.52` | `0.3.7` | issue #11：`model_hash` 移除 `display_name`（仅保留 request_url/model_id/api_key/endpoint），显示名改为纯展示字段；`model_aliases` 迁移表记录旧公式哈希并在 `replace_bridge_models` 延续历史别名，`Store::model()` 别名解析、`AvailableModels.id_aliases` 暴露别名、`update_model` 同路由保留旧标识 |
| 归档基准 | `$HOME/Code/tools/cursor-byok` | **只读** | 上游 `leookun/cursor-byok` 归档后的最终版本（HEAD `31e9f5c`，含 `v1.0.1` 及其后的外部 API 功能）；仅用于差异比较，不是运行时依赖 |
| 本仓库 | `$HOME/Code/tools/cursor-byok-enhanced`（`kingchen95272025/cursor-byok-enhanced`） | 可写 | 独立可用的网关与桌面应用；**引擎改动的唯一落点**；按自身版本线发布 |
| 下游插件 | `$HOME/Code/tools/magpie-agent-cursor-bridge-enhanced`（`kingchen95272025/magpie-agent-cursor-bridge-enhanced`） | 可写 | 固定引用本仓库的引擎标签，克隆源码构建 `cursor-magpie-bridge`；负责安装、守护、控制台与 Magpie 连接 |

基线信息：

- 上游 tag：`v1.0.1` → `2068ab20513288e6a0289d33febe872a30608610`
- 归档 HEAD：`31e9f5cbc98a7d28cffcb5efbb9323cd3e143354`
- 当前引擎版本：`0.2.56`，发布标签 `engine-0.2.56`

## 二、独立使用与发布

本仓库可以独立运行：

- **桌面应用**：`apps/desktop` + `cursor-server`，在界面中配置模型；
- **无头模式**：`cursor-magpie-bridge` + `connection.json`，可接任意回环兼容网关。

发布规则：

- 引擎版本以 `cursor-magpie-bridge --version` 为准；
- 每次原生源码变化提升引擎版本，并打标签 `engine-<version>`（例如 `engine-0.2.24`）；
- 标签是下游插件的引用锚点；标签一旦发布不再移动；
- 仅文档变化不提升引擎版本、不打新标签。

版本字符串位于 `server/src/bin/cursor-magpie-bridge.rs` 的三处：`--version` 输出、Usage 文本、模型请求 `User-Agent`。

## 三、修改引擎并升级下游

### 1. 在本仓库开发

```sh
cd $HOME/Code/tools/cursor-byok-enhanced
git switch -c feat/<topic>
# 修改 server/ 或 protocols/ 或 apps/
cargo fmt --all
cargo clippy -p cursor-server --all-targets -- -D warnings
cargo test -p cursor-server
```

要求：

- 不改归档目录；差异比较以归档 HEAD 为基准；
- 新行为尽量配测试；协议兼容类改动在 `docs/ENGINE-CHANGES.md` 补一条“现象 → 机制”；
- 桌面应用路径同样需要能构建（`make build-desktop` 或至少前端 `npm --prefix apps/desktop run check`）。

### 2. 提升版本并打标签

1. 修改 `server/src/bin/cursor-magpie-bridge.rs` 的三处版本字符串；
2. 更新 `CHANGELOG.md`；
3. 提交后打注解标签并推送：

```sh
git tag -a engine-0.2.56 -m "cursor-byok-enhanced engine 0.2.56"
git push origin main
git push origin engine-0.2.56
```

### 3. 升级下游插件

插件不再维护 `source.patch` / `source-linux.patch`，而是直接克隆本仓库的标签构建。升级步骤：

1. 在插件的四个构建脚本中更新克隆标签与固定 commit：
   - `scripts/build-native.sh`
   - `scripts/build-native-macos-x64.sh`
   - `scripts/build-native-windows.sh`
   - `scripts/build-native-linux.sh`
2. 更新 `.github/workflows/test.yml` 的“Verify pinned engine”步骤（标签与 commit）；
3. 重建五平台引擎，更新 `integrity.json` 的 `engineVersion` 与各平台摘要；
4. 插件 `CHANGELOG.md` 记录引擎版本与随包平台；
5. 运行 `node --test test/*.test.js` 与插件 CI。

插件的构建命令示例（与脚本一致）：

```sh
git clone --branch engine-0.2.56 --depth 1 \
  https://github.com/kingchen95272025/cursor-byok-enhanced.git "$build/source"
test "$(git -C "$build/source" rev-parse HEAD)" = "<pinned-commit>"
cargo build --manifest-path "$build/source/Cargo.toml" --locked --release \
  -p cursor-server --bin cursor-magpie-bridge
```

### 4. 版本对照

| 引擎版本 | 插件版本 | 主要内容 |
|---|---|---|
| `0.2.51` | `0.3.6` | issue #45：失效代（被取消/被新 generation 取代）后台完成通知门禁——`CancelAction`/同 transport 替换/`activate` 抢占时登记失效 run（内存 + `invalidated_generations` 表持久化），按 `tool_call_id` 经 `tool_round_calls → tool_rounds → runs` 回查发起代；按项判定 valid/stale/progress-only/duplicate/unknown-origin 并过滤，消费与执行分离，全失效批次以空 `TurnEndedUpdate` + 正常结束流 ack 不启动模型；补齐无/有 parent headers、活跃流 `ConversationAction`、内部 `WakeBackgroundCompletion`、`pending` 队列与 early dedup 并发 claim、prepare 后/activate 前二次校验（`generation_gate`）；新增 HTTP/2 流级 opened/closed、`background completion item verdict/evaluated`、`generation invalidated for background completions`、`model context prepared` 的 `simulated_messages`/`user_message_ids` 等诊断日志 |
| `0.2.50` | `0.3.5` | issue #50：`WriteGitCommitMessage` 直连不再复用 Tab 设置误发到 `tab.leokun.cn`（525），改为按原始上游转发，转发日志记录 `upstream_host`；issue #48：历史 root 消息图片解码兼容 Cursor 客户端 `{"__type":"Uint8Array","hex"}`、data URL、旧 base64、`data` 字段，工具结果 `experimental_content` 图片解析到 `provider_parts` 并随消息持久化/写回；prepare 阶段结构化诊断（消息序号/part/编码类型/查找结果/超时）；缺失 Blob 重试一次；历史附件不可恢复返回 `failed_precondition`（当前轮保留 `invalid_argument`） |
| `0.2.49` | `0.3.2` | 取消结清 pending 工具轮与客户端 interrupted resolutions（ShellResult/TaskResult）；Resume 不重放有副作用/已派发调用并优先使用 store 结清结果与 head，只读调用可重放（看门狗 120 秒超时结清 + abort + 迟到结果丢弃）；用户消息/注入/后台完成在 prepare/finalizing 不丢（请求模板回退、ForwardAction Start、pending auto-start、拒绝不占去重名额、execution run id 别名）；诊断字段与日志补齐、`CURSOR_BRIDGE_LOG_FILTER`；轻量模式命名共享内存库 + 锚点连接修复连接重建丢 schema（issue #45/#46/#47） |
| `0.2.48` | `0.3.1` | 修复多工具调用工具轮竞态：`settled tool round has no completion barrier`（输出处理器改用本次提交的 barrier 判定 settled，不再读取过期实时快照）；轻量模式日志过滤器从 off 调整为 error 仅保留错误日志 |
| `0.2.47` | `0.3.0` | 轻量模式真正轻量化：关闭 tracing 与迁移诊断、CallRecorder 仅保留 start/usage/finish 最小记录、禁用 Cursor trace、单连接内存 SQLite（消除 shared-cache `SQLITE_LOCKED`）；请求体单次序列化、遥测写入失败降级不中断对话、trace 关闭零开销、`llm_calls` 会话索引迁移 |
| `0.2.46` | `0.2.99` | RunRequest 动作显式分类（InjectContext / StartPlan / SubscriptionNotification 成为新 turn，Cancel 走 runtime 取消，未支持动作显式报错，仅 Resume/无动作/GoalContinuation 重放 pending tool round）；取消按 request id 别名跨 transport 路由与全链路日志；迟到工具结果忽略；无正文诊断日志（接收/排队/模型上下文/工具派发）（issue #45 / #46 / #47） |
| `0.2.45` | `0.2.98` | 后台完成与前台续聊并发加固：HTTP/2 transport 级单调 seqno 与无模型首帧有界等待；跨 transport ConversationAction 转发、InjectContext 同 conversation 重定向与去重、状态事件回发来源流；后台完成无 parent headers 日志澄清（issue #45） |
| `0.2.44` | `0.2.97` | 恢复重放 pending 工具调用时复用原审批决定（不重复分类/二次超时）；审批下发与恢复重放日志；实验开关 `plainApprovalOnFailure`（分类失败时按普通手动审批下发，不带 smart_mode_approval，issue #44） |
| `0.2.43` | `0.2.96` | Auto-Review 分类器容错：官方/Magpie 超时可配置（默认 15 秒，5–120 秒）、瞬时失败重试一次、显式启用的备用 Magpie 审核（仅无结论失败触发，保留官方明确结论）、失败类型细分与审批原因/日志显示来源与耗时（issue #44） |
| `0.2.42` | `0.2.93` | 官方共存模式目录回退缓存：`AvailableModels`/`GetUsableModels` 缓存最近一次成功的官方目录（内存 + 磁盘，30 天 TTL），上游失败/5xx/429 时合并缓存而非返回纯本地目录，避免客户端清空 `modelOverrideDisabled` 与选中项回退 Auto；401/403 不读缓存；支持 gzip 压缩帧（issue #40） |
| `0.2.41` | `0.2.92` | `RunSSE`/`RunPoll` 未知 `request_id` 的路由等待改为有界（默认 20 秒），超时返回 Connect `not_found` 结束帧，修复引擎重启或旧会话重连后永久挂在「Planning next moves」（issue #38） |
| `0.2.40` | `0.2.90` | 修复 checkpoint system 消息编码为数组导致官方模型继续会话报 `System message content must be a string, got array`（issue #36）；system root 输出字符串，旧会话用 Magpie 模型发送一轮即可重写 |
| `0.2.39` | —（桌面 1.0.6） | 桌面端 Agent Review / Auto-Review 设置持久化与实时生效、审核模型支持内置 hash/模型 id/插件模型、模型备注可选回退显示名称 |
| `0.2.38` | `0.2.88` | Auto-Review 分类器接管（官方直通 + Magpie 本地分类 + 本地 `ClassifyAgentAutoReview` 端点），模型目录声明 `supports_smart_mode_classifier`，无上下文 Run 通过 exec 协议取上下文（issue #34） |
| `0.2.37` | `0.2.86` | 关闭 `nal_websocket_client` gate 并对 `/agent/v1/run` WebSocket 升级返回 426，修复 Grok Build 3.34.23/3.35.4 在 HTTP/1.1 下「正在重新连接…」（issue #32 / #33） |
| `0.2.36` | `0.2.85` | 发布体积优化：release 配置 `strip = "symbols"` + `lto = "thin"` + `codegen-units = 1`；统一加密后端为 ring（移除 `aws-lc-rs`/`aws-lc-sys`）；插件发布资产改为 gzip 压缩分发 |
| `0.2.35` | `0.2.84` | 无模型待机启动：引擎允许空模型目录与空选中模型，首次安装未配置供应商模型时也可启动并挂代理，模型出现后热更新 |
| `0.2.34` | `0.2.82` | 子代理跨模型继承：Task 子代理按 `subagent_model_overrides` 应用 Sonnet 等子代理模型的 effort/fast/context |
| `0.2.33` | `0.2.80` | Task 子代理继承父请求的 reasoning effort / fast / context（会话注册表保留请求模型快照，子代理按父请求头补齐） |
| `0.2.32` | `0.2.79` | 收回「选中模型强制置顶」：目录顺序沿用控制台 `modelOrder`，选中模型改由 `bridge_default_model_hash` 作为显式默认模型（默认查询优先返回，缺失回退第一行） |
| `0.2.31` | `0.2.77` | 请求协议兼容：HTTP/1.0 轮询 `RunPoll`、HTTP/2 双向流 `AgentService/Run`（含 gzip Connect 帧）、Agent Review bidi/poll、`GetServerConfig` 随协议选择放开 h2、内置 hudsucker 补丁保留上游 HTTP/2 |
| `0.2.30` | `0.2.76` | Agent Review 支持自定义提示词（控制台编辑/恢复默认）；上文 0.2.29 的上下文修复与预算档位一并发布 |
| `0.2.28` | `0.2.75` | Agent Review 输入改为模型窗口感知的 token 预算，过滤/排序/窗口切片上下文，修复 Anthropic 首轮前缀缓存断点（issue #26 后续） |
| `0.2.27` | `0.2.74` | Read 图片 Blob 经 `SetBlobArgs` 同步给客户端，修复工具卡片裂图（issue #28） |
| `0.2.26` | `0.2.72` | Agent Review 支持 Magpie 模型（控制台选择、本地 review、多轮工具协议；客户端不执行本地工具时降级为直接结论） |
| `0.2.25` | `0.2.71` | Agent Review（bugbot）上行 `BidiAppend` 回退转发上游，修复无限 Reviewing（issue #26） |
| `0.2.24` | `0.2.67` | 桥接 Anthropic 模型不再继承桌面端 `xhigh` thinking 默认，仅透传 Cursor 显式请求的 effort |
| `0.2.23` | `0.2.64` | 首次同步：上行双编码、3.27/3.33 兼容、后台子代理完成链路、MCP 紧凑目录、轻量模式、Linux 信任与 vendored OpenSSL |

引擎版本只在原生源码变化时提升；仅插件 JS 层变化时，插件版本提升而 `engineVersion` 保持不变。

## 四、禁止事项

- 不在归档目录 `$HOME/Code/tools/cursor-byok` 中修改、提交或变基；
- 不在插件仓库重新引入对上游源码打补丁的构建方式；
- 不在本仓库提交 `target/`、构建临时目录或平台二进制；
- 不把插件的私有机密（网关 Key、真实连接文件）写入本仓库。
