# cursor-byok-enhanced

> 独立可用的 Cursor 本地模型网关，同时也是 [Magpie ↔ Grok Build（Cursor）桥接](https://github.com/kingchen95272025/magpie-agent-cursor-bridge-enhanced) 的底层引擎。基于 [leookun/cursor-byok](https://github.com/leookun/cursor-byok) `v1.0.1` 归档版的增强分支。

[下载桌面客户端](https://github.com/kingchen95272025/cursor-byok-enhanced/releases/latest) · [配套插件（下游消费方）](https://github.com/kingchen95272025/magpie-agent-cursor-bridge-enhanced) · [English](./README-EN.md) · [增强清单](./docs/ENGINE-CHANGES.md) · [构建指南](./docs/BUILD.md) · [同步约定](./docs/SYNC.md)

---

## 一、这是什么

`cursor-byok-enhanced` 是一个可以**独立运行**的 Cursor 本地模型网关。它继承上游 `cursor-byok` 的完整能力：桌面应用、模型管理、OpenAI / Anthropic 协议、Agent 工具调用、Skills、MCP 与会话指标；你可以直接用它把 Cursor 接到自己的模型服务，不需要任何插件。

同时，它也是 `magpie-agent-cursor-bridge-enhanced` 插件的**底层引擎**：插件固定引用本仓库的引擎版本，直接克隆源码并构建 `cursor-magpie-bridge`，不再对上游打补丁。两个仓库是**独立项目 + 下游消费者**的关系，本仓库不依赖插件即可使用。

当前同步基线：上游 `v1.0.1`（`2068ab2`），归档 HEAD `31e9f5c`；增强引擎版本 **0.2.55**（桌面端 1.0.6；插件 0.3.11 固定 `engine-0.2.55`）。

## 二、独立运行与下游消费

### 2.1 独立使用（不依赖插件）

```text
Cursor / Grok Build（Cursor）
        │ HTTPS（本机代理）
        ▼
cursor-byok-enhanced
├── 桌面应用（apps/desktop + cursor-server）   ← 图形界面配置与管理模型
└── cursor-magpie-bridge（无头模式）          ← connection.json 自托管
        │ OpenAI Chat Completions / Responses、Anthropic Messages
        ▼
你的模型服务（OpenAI、Anthropic、任意兼容网关）
```

独立使用时，协议兼容、Agent 工具调用、MCP、后台子代理等增强全部生效；Magpie 不是必需组件。

### 2.2 作为插件引擎

```text
Cursor / Grok Build（Cursor）
        │ BidiAppend / RunSSE（HTTPS，经本机代理）
        ▼
magpie-agent-cursor-bridge-enhanced（Node 插件）
        │ 固定引用本仓库的 engine-0.2.55，直接克隆源码构建
        │ connection.json + CURSOR_BYOK_DATA_DIR / CURSOR_BRIDGE_* 环境
        ▼
cursor-magpie-bridge（本仓库的无头入口）
        │ OpenAI Chat Completions / Responses、Anthropic Messages
        ▼
Magpie 网关 → 模型服务商
```

职责边界：

| 层 | 负责 | 不负责 |
|---|---|---|
| 本仓库（独立项目） | 本地 TLS 代理、Bidi 协议、Prompt 编译、会话与检查点、工具编排、模型转发、存储、桌面管理界面 | Cursor 安装包、账号体系；插件安装与守护 |
| 插件（下游消费者） | 安装与升级、证书信任、后台守护、控制台、Grok Build 代理设置、模型目录下发 | 协议转译、会话状态、引擎源码 |
| Magpie（仅插件路径） | 模型目录、API Key、上游模型路由与计费 | Cursor 私有协议 |

归档 HEAD 比 `v1.0.1` 多出上游自己的“外部 API”功能，本仓库一并保留完整历史；本分支的增强提交位于归档 HEAD 之后。

## 三、相对上游的增强

完整清单（含代码落点与测试）见 [docs/ENGINE-CHANGES.md](./docs/ENGINE-CHANGES.md)。按主题概览：

| # | 主题 | 问题 / 现象 | 机制 |
|---|---|---|---|
| 1 | 上行编码兼容 | Cursor 3.29+ 默认把 `AgentClientMessage` 放进 `data_binary`，上游只接受 hex `data`，返回 `InvalidArgument` 后界面 30 秒提示 “Connection stalled” | 先归一为原始字节，再共用同一解码器；解码失败落 `.bin` 原始报文 |
| 2 | 协议字段容错 | Cursor 3.27 在 `ConversationStateStructure` 的 tag 7 发送非长度分隔 wire type，`optional bytes plan = 7` 导致整条 `AgentRunRequest` 解码失败 | 删除该字段声明，未知 tag 按 protobuf 规则跳过 |
| 3 | 后台完成通知 header | Cursor 3.33 的 completion 只带父 request header，tool call id 在请求体；后续 append 不复带 parent header，上游强校验后 400 | 从请求体补全 tool call id；已绑定 parent 的 transport 对后续 append 复用原 parent |
| 4 | Multitask 子代理完成 | 客户端仅在 `long_running_jobs` gate 开启时派发完成通知；状态永远停在 `Backgrounded`，界面显示 Stopped | 本地/上游 Statsig bootstrap 显式开 gate；完成通知进入运行时；checkpoint 回写 Success / Error / Aborted |
| 5 | 完成通知幂等 | 客户端在未收到 run 流时按同一 tool call id 反复上报（实测 5 次 / 5 分钟） | 批内结构先校验、入队后才记录去重槽；按 `conversation_id + tool_call_id` 做 5 分钟去重；重复请求正常结束自己的 RunSSE |
| 6 | 无头运行 | 上游入口面向桌面端，会写 Cursor 设置/账号态 | 新增 `cursor-magpie-bridge` 无头入口：仅本地 TLS 代理 + 后端服务，stdout 事件、stdin 守护、目录热更新、端口复用 |
| 7 | 模型目录 / Statsig | 未登录 Cursor 时上游 Statsig 401；模型菜单混入订阅模型；Auto 视图不可控 | `LocalCatalogOnly` 只发布本地目录并隐藏 Auto；可选合并官方目录；djb2 修正为 `hash*31+charCode` 十进制；合并失败降级本地目录 |
| 8 | MCP 大目录 | 根运行或子代理携带数百个 MCP 工具时，固定 request-context 超出预算、压缩无法收敛 | 根运行与子代理目录超过约 8000 tokens 时改用紧凑渲染（去 schema，引导 `GetMcpTools` 按需取参；缺少该工具的 mode 自动补工具定义）；规则内容去重；投影层只保留最新一份 request-context |
| 9 | Linux 无 root 信任 | 上游只认系统锚点，Linux 安装需要 root | 同时接受 Cursor `argv.json` 与安装器写入的 NSS 指纹；vendored OpenSSL 支持交叉编译 |
| 10 | 轻量模式 | `bridge.db` 持续增长，磁盘敏感场景需要“只转发” | 单连接内存 SQLite + 观测明细 / trace 关闭，仅保留 error 级日志；只保留核心转发与压缩锚点；端口从 `CURSOR_BRIDGE_PROXY_PORT` 复用；不写任何磁盘会话 |
| 11 | 默认 Context 档位 | 模型声明 1M 窗口，但未手动选档时目录默认变体仍为 200K，压缩预算只有 180K | 目录默认变体跟随模型声明的上下文窗口（1M → `1m`、500K → `500k`、自定义窗口用数值，未声明保持 `200k`）；手动选档仍以请求参数为准 |

## 四、快速开始

### 4.1 方式一：桌面应用（独立使用）

可以从 [GitHub Releases](https://github.com/kingchen95272025/cursor-byok-enhanced/releases/latest) 直接下载当前平台的安装包；也可以从源码构建：

```sh
npm --prefix apps/desktop ci
npm --prefix apps/desktop run build
make build-desktop     # 生成桌面安装包；开发调试可用 make dev-desktop
```

桌面端构建需要 Tauri 工具链与平台依赖，完整说明见 [docs/BUILD.md](./docs/BUILD.md)。协议兼容、Agent 工具、MCP 与后台子代理增强对桌面应用同样生效。

### 4.2 方式二：无头引擎（自托管 / 插件）

需要 Rust stable 工具链：

```sh
cargo build --locked --release -p cursor-server --bin cursor-magpie-bridge
# 产物：target/release/cursor-magpie-bridge
```

macOS Intel、Windows x64 交叉编译与 Linux x64/arm64（含 Docker 交叉）见 [docs/BUILD.md](./docs/BUILD.md)。

#### 4.2.1 初始化 CA

```sh
export CURSOR_BYOK_DATA_DIR="$HOME/.local/share/cursor-byok-enhanced"
./target/release/cursor-magpie-bridge --init-ca
```

`--init-ca` 只生成/加载本地 CA，**不会修改系统信任**。独立使用时需要自行让 Cursor 信任 `ca/ca.crt`；由插件安装时，插件会完成证书信任与代理接管。

#### 4.2.2 准备连接文件

```json
{
  "gateway": "http://127.0.0.1:3425/v1",
  "key": "gateway-key",
  "model": "group/model-a",
  "models": [
    { "id": "group/model-a", "name": "Model A · routing group", "context": 200000, "endpoint": "chat" },
    { "id": "group/model-b", "name": "Model B" }
  ]
}
```

约束：

- `gateway` 必须是 `http://127.0.0.1`、`http://localhost` 或 `http://[::1]` 回环地址，且不能带用户名、密码、query、fragment；可以是任意兼容网关，插件路径下通常是 Magpie；
- `key` 非空，`model` 必须出现在 `models` 中，`id` 不得重复；
- `endpoint` 取值：空（默认，OpenAI Responses API）、`chat`（`/v1/chat/completions`）、`responses`（`/v1/responses`）、`anthropic`（Anthropic Messages）；
- `display_name` 取 `name` 第一个 ` · ` 之前的部分，避免选择器被三段长名截断；`group_name` 固定为 `Magpie`（插件路径的显示分组）。

#### 4.2.3 启动

```sh
export CURSOR_BYOK_DATA_DIR="$HOME/.local/share/cursor-byok-enhanced"
./target/release/cursor-magpie-bridge /absolute/path/connection.json
```

成功时 stdout 输出一行就绪事件（stdout 只承载事件，日志全部走 stderr）：

```json
{"event":"ready","proxy":"http://127.0.0.1:PORT","backend":"http://127.0.0.1:PORT","models":2,"mode":"default"}
```

连接文件变化后 2 秒内热更新；成功输出 `{"event":"catalogue","models":N}`。文件非法或写入不完整时保留上一份完整目录，不会清空模型。

## 五、无头模式运行契约（自托管 / 插件）

### 5.1 环境变量

| 变量 | 取值 | 作用 |
|---|---|---|
| `CURSOR_BYOK_DATA_DIR` | 绝对路径，**必填** | CA、`bridge.db`、规则等数据的根目录；拒绝相对路径 |
| `CURSOR_BRIDGE_RUN_MODE` | `lite` | 轻量模式：单连接 SQLite 内存库，不创建/写入 `bridge.db`；正常转发零日志，仅 error 级日志写入 engine.log；关闭观测明细（llm_calls 仅保留 start/usage/finish 最小记录，不采集 Cursor trace） |
| `CURSOR_BRIDGE_PROXY_PORT` | 端口号 | 轻量模式下复用上次代理端口；端口占用时回退随机端口 |
| `CURSOR_BRIDGE_SUBAGENT_MODE` | `sync` | 强制 Task 子代理同步执行（`run_in_background=false`） |
| `CURSOR_BRIDGE_OFFICIAL_MODELS` | `1` | 关闭 `LocalCatalogOnly`，合并 Cursor 官方目录与 Magpie 目录；官方模型请求原样转发上游 |

### 5.2 生命周期

- stdin 由父进程持有（插件或自托管 shell）；stdin 关闭（或收到 `SIGTERM` / `Ctrl-C`）时优雅退出，避免留下孤儿 TLS 代理；
- 代理端口默认绑定 `127.0.0.1:0`，并优先复用数据库里记录的端口，保证 Cursor 的 `http.proxy` 在引擎重启后仍然有效；
- 引擎只监听回环地址，不对外暴露服务。

### 5.3 版本

| 位置 | 当前值 |
|---|---|
| `cursor-magpie-bridge --version` | `0.2.32` |
| 模型请求 `User-Agent` | `cursor-magpie-bridge/0.2.32` |
| 插件 `integrity.json` → `engineVersion` | `0.2.32` |

改版本时四处同步：`server/src/bin/cursor-magpie-bridge.rs` 的三处字符串（`--version`、Usage、User-Agent），以及插件仓库的 `integrity.json`（必要时还有 `package.json` / `version.js`）。详见 [docs/SYNC.md](./docs/SYNC.md)。

## 六、兼容边界

- **已覆盖的协议断点**：Cursor 3.27（`plan` 字段）、3.29+（`data_binary`）、3.33（后台完成通知 header）；完整适配范围以插件仓库的兼容矩阵为准，其余版本走同一套公共路径。
- **本地循环保持关闭**：Statsig gate `agent_host_local_loop` 被显式置为 `false`，继续使用经典 agent 循环；`RunInferenceRunRequest` 尚未实现。
- **不修改客户端**：不修改 Cursor/Grok Build 安装包或二进制，不改变登录与账号体系，不接管 Tab 补全。
- **桌面应用是独立产品的一部分**：`apps/desktop` 与 `cursor-server` 可单独构建使用；无头入口只是同一引擎的另一种运行方式。

## 七、目录结构（关键部分）

```text
protocols/cursor/                  # 抓取并整理的 Cursor 私有协议（protobuf）
server/
├── src/
│   ├── bin/cursor-magpie-bridge.rs   # 无头入口（323 行）：目录、CA、生命周期、模式开关
│   ├── api/cursor/                   # 1,272 行：BidiAppend、RunSSE、handler 路由
│   ├── cursor/
│   │   ├── compile/                  # 2,503 行：请求 → 会话事件 / Prompt 编译、MCP 目录渲染
│   │   ├── conversation/             # 2,787 行：运行时、传输注册表、完成通知与去重
│   │   ├── checkpoint/               # 2,147 行：会话检查点、子代理状态回写
│   │   ├── services/                 # 5,023 行：模型目录、Statsig、分析等
│   │   ├── tools/                    # 6,882 行：工具编解码与结果渲染
│   │   └── transport/                #   743 行：传输抽象与注册
│   ├── local_app/                    # 1,265 行：本地 TLS 代理、CA、Harness
│   ├── model/                        # 1,942 行：模型投影、Token 估算、供应商输入
│   ├── run/                          # 2,986 行：运行引擎与压缩
│   └── store/                        # 4,566 行：SQLite、模型目录、设置
├── tests/                            # 会话投递、断点恢复、压缩、提交信息等
└── examples/magpie_smoke.rs          # 显式实时冒烟：TLS proxy → Cursor → Magpie → 模型
docs/
├── ENGINE-CHANGES.md                 # 增强清单：现象 → 机制 → 代码落点 → 测试
├── BUILD.md                          # 三平台构建、测试与故障排查
└── SYNC.md                           # 独立版本线与下游插件的版本约定
```

行数为源码实测（不含空白与注释筛选，仅作规模参考）。上游架构原则见 [AGENTS.md](./AGENTS.md)。

## 八、构建与测试

```sh
cargo fmt --all -- --check
cargo clippy -p cursor-server --all-targets -- -D warnings
cargo test -p cursor-server
```

上游 CI（`.github/workflows/ci.yml`）在 Linux 上对整个 workspace 执行 fmt、clippy 与测试；桌面端与前端的构建保持不变。新增改动的测试覆盖见 `docs/ENGINE-CHANGES.md` 的「测试」一节。

## 九、维护与下游版本

- **唯一基准**：`$HOME/Code/tools/cursor-byok`（归档版，只读）；不要在其中直接修改。
- **改动落点**：本仓库。引擎改动、格式化、锁文件更新都在这里提交。
- **独立发布**：本仓库按自身版本发布；归档基准只用于差异比较，不是运行时依赖。
- **下游插件**：`magpie-agent-cursor-bridge-enhanced` 直接克隆本仓库的固定标签（`engine-0.2.55`）并构建 `cursor-magpie-bridge`，不再维护 `source.patch`。引擎升级时，插件更新固定标签/commit、重建五平台二进制与 `integrity.json` 摘要。详见 [docs/SYNC.md](./docs/SYNC.md)。
- **相互引用**：本仓库 README 与插件仓库 README、`THIRD_PARTY_NOTICES.md` 互相链接，便于从任一端找到引擎源码与消费方。

## 十、许可证与致谢

- 上游项目：[leookun/cursor-byok](https://github.com/leookun/cursor-byok) `v1.0.1`（MIT，Copyright 2026 leookun）；本仓库保留原始 [LICENSE](./LICENSE) 与完整 git 历史。
- 下游消费方：[kingchen95272025/magpie-agent-cursor-bridge-enhanced](https://github.com/kingchen95272025/magpie-agent-cursor-bridge-enhanced)（直接构建本仓库作为其底层引擎）。
- 本仓库是独立项目，与 Cursor 及其开发者无关联，也未获其认可。Cursor 私有协议可能随版本变化，升级客户端前请先确认引擎兼容性。
