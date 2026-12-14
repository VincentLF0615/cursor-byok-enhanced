# Agent Review 本地接管设计（引擎 0.2.26 / 插件 0.2.72）

## 1. 背景

Issue #26 修复后（引擎 0.2.25 / 插件 0.2.71），Agent Review 在桥接开启时可以正常完成，但仍使用 **Cursor 官方模型与官方计费**：

- 下行：`aiserver.v1.AiService/StreamBugBotAgenticSSE`（`disableHttp2` 下的降级通道）；
- 上行：`aiserver.v1.BidiService/BidiAppend` 携带 `StreamBugBotAgenticClientMessage`；
- 服务端：Cursor 官方 bugbot，模型由 `editor_bugbot_config.model` 决定（默认 `claude-sonnet-5-thinking-high`）。

目标：控制台增加「Agent Review 模型」选项，可选 **官方** 或 **Magpie**，并全局指定一个 Magpie 模型；Magpie 模式下 review 的模型调用走桥接（计费走 Magpie）。

## 2. 总体链路

### 官方模式（默认，保持现状）

```text
Cursor ─ SSE StreamBugBotAgenticSSE ─┐
       └ BidiAppend (bugbot start)  ─┴─ MITM 透传 ── Cursor api5（官方模型）
```

### Magpie 模式

```text
Cursor ─ SSE StreamBugBotAgenticSSE ─── 本地引擎 bugbot 会话
       └ BidiAppend (bugbot start/exec) ─ 本地引擎 bugbot 会话
                                             │
                                             ├─ provider（Magpie 模型）
                                             ├─ exec 工具往返（agent.v1.ExecServerMessage）
                                             └─ StreamBugBotResponse（BugReports）
```

## 3. 配置

`bridge-settings.json`：

```json
"agentReview": { "mode": "official", "model": "" }
```

- `mode`: `official` | `magpie`；
- `model`: 全局生效的 Magpie 模型 ID（`mode=magpie` 时必填）。

传递链路：`bridge-settings.json` → supervisor 写入 `effective.json.agentReview` → 引擎启动时读取 `Connection.agentReview`；模式变化时由 supervisor 重启引擎（与 `runMode` 相同路径），控制台无需改动 Cursor 设置。

## 4. 引擎实现分层

### M1 · 骨架

1. `cursor::protocol::proto::aiserver::v1` 补齐 bugbot 类型（最小字段集）：
   `StreamBugBotAgenticClientMessage` / `StreamBugBotAgenticServerMessage` /
   `StreamBugBotRequest` / `StreamBugBotResponse` / `BugReports` / `BugReport` /
   `BugLocation` / `BugBotStatus` / `GitDiff` / `FileDiff` / `CodeBlock` / `ModelDetails`。
2. 配置结构 `AgentReviewConfig` 进入 `Connection` 与 `CursorRelay`。
3. 路由：`mode=magpie` 时 `StreamBugBotAgenticSSE/Poll/Agentic` 本地路由；`official` 时保持透传。
4. `BidiAppend` 分流：能解码为 `AgentClientMessage` → 现有 Run 逻辑；解码失败且属于 bugbot 本地会话 → 投递 bugbot transport；其余 → 保持现有上游回退。

### M2 · 单轮 review

- 解析 `StreamBugBotRequest`（diff、context_files、user_instructions）；
- 构造 review prompt，调用 Magpie 模型；
- 解析结构化 `BugReports`，发送 `StreamBugBotResponse { status: DONE, bug_reports }`。

### M3 · 工具往返与多轮

- 模型输出工具意图（read / grep / ls）→ `ExecServerMessage` 下行；
- `BidiAppend` 回传 `ExecClientMessage` → 结果写入对话 → 继续调用模型；
- 迭代上限取 `StreamBugBotRequest.iterations`（缺省 5），支持 `deep_review` 提高轮次；
- 结束发送 `BugReports` 与结束帧；错误发送 Connect 错误帧。

### M4 · 控制台

- 「Agent Review」卡片：官方 / Magpie 单选 + 模型下拉（复用模型目录）；
- 保存后写入 `bridge-settings.json`，引擎重启生效；
- 状态栏显示当前模式与模型。

## 5. 测试与验证

- 单元测试：配置解析、路由决策、prompt 构造、`BugReports` 编解码；
- 集成测试：mock provider + exec 往返，断言 SSE 帧序列与最终 `BugReports`；
- 本机实测（Cursor 3.34.16）：官方模式回归 + Magpie 模式完成一次 review；
- 回归：普通对话、Tab 补全、后台子代理不受影响。

## 6. 边界与风险

- Magpie 模式的 review 质量取决于模型与 prompt，可能弱于官方 bugbot；
- 官方 bugbot 的 KV / Blob 工具（`SetBlobResult` 等）属于官方服务端私有链路，本地模式不实现，模型只使用只读工具；
- `StreamBugBotAgentic`（bidi）在 `disableHttp2=true` 下不会被使用；如需支持需另做 h2 保真（见 issue #26 分析）；
- 官方模式行为保持不变；本地模式失败时返回明确错误，不静默卡住。
