# cursor-byok-enhanced

> A standalone local model gateway for Cursor, and the underlying engine of the [Magpie ↔ Grok Build (Cursor) bridge](https://github.com/kingchen95272025/magpie-agent-cursor-bridge-enhanced). An enhanced fork of the archived [leookun/cursor-byok](https://github.com/leookun/cursor-byok) `v1.0.1`.

[Download desktop app](https://github.com/kingchen95272025/cursor-byok-enhanced/releases/latest) · [Companion plugin (downstream consumer)](https://github.com/kingchen95272025/magpie-agent-cursor-bridge-enhanced) · [中文](./README.md) · [Change inventory](./docs/ENGINE-CHANGES.md) · [Build guide](./docs/BUILD.md) · [Sync workflow](./docs/SYNC.md)

---

## What this repository is

`cursor-byok-enhanced` is a **standalone** local model gateway for Cursor. It inherits the full upstream `cursor-byok` feature set: desktop app, model management, OpenAI / Anthropic protocols, agent tool calling, Skills, MCP, and session metrics. You can use it directly with your own model services without any plugin.

It is also the **underlying engine** of `magpie-agent-cursor-bridge-enhanced`: the plugin pins a release of this repository, clones its source, and builds `cursor-magpie-bridge` directly instead of patching upstream. The two repositories are an **independent project plus a downstream consumer**; this repository does not depend on the plugin to run.

The archive HEAD contains an upstream "external API" feature added after `v1.0.1`; this repository keeps that history unchanged. Enhancement commits sit after the archive HEAD.

Baseline: upstream `v1.0.1` (`2068ab2`), archive HEAD `31e9f5c`. Enhanced engine version: **0.2.55**, matching `engineVersion` in the plugin's `integrity.json` at plugin `0.3.11`.

## Standalone use and downstream consumption

### Standalone (no plugin)

```text
Cursor / Grok Build (Cursor)
        │ HTTPS (local proxy)
        ▼
cursor-byok-enhanced
├── desktop app (apps/desktop + cursor-server)   ← configure models in the UI
└── cursor-magpie-bridge (headless mode)         ← self-hosted via connection.json
        │ OpenAI Chat Completions / Responses, Anthropic Messages
        ▼
your model services (OpenAI, Anthropic, any compatible gateway)
```

Protocol compatibility, agent tools, MCP, and background-subagent enhancements all apply to standalone use. Magpie is not required.

### As the plugin engine

```text
Cursor / Grok Build (Cursor)
        │ BidiAppend / RunSSE over an HTTPS proxy
        ▼
magpie-agent-cursor-bridge-enhanced (Node plugin)
        │ pins engine-0.2.55 and clones this repository directly
        │ connection.json + CURSOR_BYOK_DATA_DIR / CURSOR_BRIDGE_* environment
        ▼
cursor-magpie-bridge (this repository's headless entrypoint)
        │ OpenAI Chat Completions / Responses, Anthropic Messages
        ▼
Magpie gateway → model providers
```

| Layer | Owns | Does not own |
|---|---|---|
| This repository (independent) | local TLS proxy, Bidi protocol, prompt compilation, conversations/checkpoints, tool orchestration, provider forwarding, storage, desktop UI | Cursor binaries, account system; plugin installation/supervision |
| Plugin (downstream) | install/upgrade, certificate trust, supervision, console, Cursor proxy settings, catalogue delivery | protocol translation, conversation state, engine source |
| Magpie (plugin path only) | model catalogue, API keys, upstream routing and billing | Cursor private protocols |

## Enhancements over upstream

See [docs/ENGINE-CHANGES.md](./docs/ENGINE-CHANGES.md) for code locations and tests. Summary:

| # | Area | Symptom | Mechanism |
|---|---|---|---|
| 1 | Uplink encoding | Cursor 3.29+ sends `AgentClientMessage` in `data_binary`; upstream only accepts hex `data` and returns `InvalidArgument`, then the UI shows "Connection stalled" after 30s | Normalize either encoding to bytes, decode once; dump raw `.bin` on failure |
| 2 | Proto tolerance | Cursor 3.27 sends a non-length-delimited wire type for tag 7; `optional bytes plan = 7` aborts `AgentRunRequest` decoding | Drop the field declaration; unknown tags are skipped |
| 3 | Completion headers | Cursor 3.33 sends only parent request headers; the tool call id is in the body, and follow-up appends omit parent headers; upstream rejects both with 400 | Recover the tool call id from the body; reuse the bound parent for follow-up appends |
| 4 | Multitask subagents | The client dispatches completions only when `long_running_jobs` is on; state stays `Backgrounded` and the UI shows Stopped | Enable the gate in both Statsig bootstrap paths; route completions into the runtime; write Success / Error / Aborted back to the checkpoint |
| 5 | Completion idempotency | The client resends the same completion until it sees a run stream (observed 5 times in 5 minutes) | Validate the batch before taking any dedup slot; dedup by `conversation_id + tool_call_id` for 5 minutes; finish duplicate streams normally |
| 6 | Headless runtime | The upstream entrypoint targets the desktop app and writes Cursor settings/account state | New `cursor-magpie-bridge` entrypoint: local TLS proxy + backend only, stdout events, stdin watchdog, catalogue hot reload, port reuse |
| 7 | Catalogue / Statsig | Unauthenticated Cursor gets 401 from upstream Statsig; subscription models leak into the menu; the Auto view is uncontrollable | `LocalCatalogOnly` publishes only local models and hides Auto; optional official-catalogue merge; corrected decimal djb2 (`hash*31+charCode`); local fallback on merge failure |
| 8 | Large MCP catalogues | Root runs and subagents with hundreds of MCP tools overflow the fixed request-context budget and compaction cannot converge | Compact rendering above ~8,000 tokens for root runs and subagents (no schemas, point to `GetMcpTools`; modes lacking that tool receive its definition); duplicate rules deduplicated; projection keeps only the newest request-context message |
| 9 | Linux trust without root | Upstream only checks a system anchor, so Linux trust needs root | Accept Cursor `argv.json` and the installer's NSS fingerprint; vendored OpenSSL enables cross builds |
| 10 | Lite mode | `bridge.db` keeps growing; disk-sensitive setups want forwarding only | In-memory shared-cache SQLite; reuse `CURSOR_BRIDGE_PROXY_PORT`; no conversation data reaches disk |
| 11 | Default context tier | A model declaring a 1M window still defaulted to the 200K variant, leaving a 180K compaction budget | The default catalogue variant follows the declared context window (1M → `1m`, 500K → `500k`, custom windows use their numeric value, undeclared stays `200k`); an explicit request choice still wins |

## Quick start

### Option 1: desktop app (standalone)

Download the installer for your platform from [GitHub Releases](https://github.com/kingchen95272025/cursor-byok-enhanced/releases/latest), or build from source:

```sh
npm --prefix apps/desktop ci
npm --prefix apps/desktop run build
make build-desktop     # installer; use `make dev-desktop` for development
```

Desktop builds require the Tauri toolchain and platform dependencies; see [docs/BUILD.md](./docs/BUILD.md). Protocol, agent-tool, MCP, and background-subagent enhancements apply here as well.

### Option 2: headless engine (self-hosted / plugin)

```sh
cargo build --locked --release -p cursor-server --bin cursor-magpie-bridge
# output: target/release/cursor-magpie-bridge
```

Cross builds for macOS Intel, Windows x64, and Linux x64/arm64 are covered in [docs/BUILD.md](./docs/BUILD.md).

#### Initialize the CA

```sh
export CURSOR_BYOK_DATA_DIR="$HOME/.local/share/cursor-byok-enhanced"
./target/release/cursor-magpie-bridge --init-ca
```

`--init-ca` only creates/loads the local CA; it **does not modify system trust**. Standalone users must make Cursor trust `ca/ca.crt`. The plugin installer handles trust and proxy takeover for its own deployments.

#### Connection file

```json
{
  "gateway": "http://127.0.0.1:3425/v1",
  "key": "magpie-key",
  "model": "group/model-a",
  "models": [
    { "id": "group/model-a", "name": "Model A · routing group", "context": 200000, "endpoint": "chat" },
    { "id": "group/model-b", "name": "Model B" }
  ]
}
```

Rules:

- `gateway` must be a loopback `http://` URL (`127.0.0.1`, `localhost`, or `[::1]`) without credentials, query, or fragment; any compatible gateway works, with Magpie being the usual plugin-path choice;
- `key` must be non-empty; `model` must exist in `models`; ids must be unique;
- `endpoint`: empty (default, OpenAI Responses API), `chat` (`/v1/chat/completions`), `responses` (`/v1/responses`), `anthropic` (Anthropic Messages);
- `display_name` uses the first ` · ` segment of `name`; `group_name` is always `Magpie` (the plugin-path group).

#### Run

```sh
export CURSOR_BYOK_DATA_DIR="$HOME/.local/share/cursor-byok-enhanced"
./target/release/cursor-magpie-bridge /absolute/path/connection.json
```

On success, stdout carries one ready event (stdout is reserved for events; logs go to stderr):

```json
{"event":"ready","proxy":"http://127.0.0.1:PORT","backend":"http://127.0.0.1:PORT","models":2,"mode":"default"}
```

The connection file is hot-reloaded within 2 seconds and emits `{"event":"catalogue","models":N}` on success. Invalid or partially written files keep the last complete catalogue.

## Runtime contract

### Environment

| Variable | Value | Purpose |
|---|---|---|
| `CURSOR_BYOK_DATA_DIR` | absolute path, **required** | root for CA, `bridge.db`, rules; relative paths are rejected |
| `CURSOR_BRIDGE_RUN_MODE` | `lite` | in-memory SQLite on a single pinned connection; never creates or writes `bridge.db`; normal forwarding logs nothing (only error-level lines reach engine.log); disables observability detail (llm_calls keeps only start/usage/finish, no Cursor traces) |
| `CURSOR_BRIDGE_PROXY_PORT` | port | reuse the previous proxy port in lite mode; falls back to a random port if busy |
| `CURSOR_BRIDGE_SUBAGENT_MODE` | `sync` | force Task subagents to run inline (`run_in_background=false`) |
| `CURSOR_BRIDGE_OFFICIAL_MODELS` | `1` | drop `LocalCatalogOnly` and merge the official Cursor catalogue with local models; official requests pass through |

### Lifecycle

- The parent process owns stdin (the plugin when bundled). Closing stdin (or `SIGTERM` / `Ctrl-C`) shuts the engine down gracefully so no orphan TLS proxy remains;
- The proxy binds `127.0.0.1:0` by default and prefers the persisted port, keeping Cursor's `http.proxy` valid across engine restarts;
- Only loopback addresses are exposed.

### Version

| Location | Value |
|---|---|
| `cursor-magpie-bridge --version` | `0.2.24` |
| Model request `User-Agent` | `cursor-magpie-bridge/0.2.24` |
| Plugin `integrity.json` → `engineVersion` | `0.2.24` |

A version bump touches three strings in `server/src/bin/cursor-magpie-bridge.rs` (`--version`, Usage, User-Agent) plus the plugin's `integrity.json` (and `package.json` / `version.js` when appropriate). See [docs/SYNC.md](./docs/SYNC.md).

## Compatibility boundaries

- Covered protocol breakpoints: Cursor 3.27 (`plan` field), 3.29+ (`data_binary`), 3.33 (completion headers); see the plugin repository for the full compatibility matrix. All other versions share the common path.
- The local loop stays off: Statsig gate `agent_host_local_loop` is forced to `false`; `RunInferenceRunRequest` is not implemented.
- No client modification: Cursor/Grok Build binaries, login, and accounts are untouched; Tab completion is not intercepted.
- The desktop app is part of the standalone product: `apps/desktop` and `cursor-server` build and run on their own; the headless entrypoint is another way to run the same engine.

## Repository layout

```text
protocols/cursor/                  # captured Cursor private protocols (protobuf)
server/
├── src/
│   ├── bin/cursor-magpie-bridge.rs   # headless entrypoint (323 lines)
│   ├── api/cursor/                   # BidiAppend, RunSSE, handler routing (1,272 lines)
│   ├── cursor/
│   │   ├── compile/                  # prompt/event compilation, MCP catalogue (2,503 lines)
│   │   ├── conversation/             # runtime, transport registry, completions (2,787 lines)
│   │   ├── checkpoint/               # checkpoints and subagent state (2,147 lines)
│   │   ├── services/                 # catalogue, Statsig, analytics (5,023 lines)
│   │   ├── tools/                    # tool codecs and rendering (6,882 lines)
│   │   └── transport/                # transport abstraction (743 lines)
│   ├── local_app/                    # local TLS proxy, CA, harness (1,265 lines)
│   ├── model/                        # projection, token estimation, provider input (1,942 lines)
│   ├── run/                          # run engine and compaction (2,986 lines)
│   └── store/                        # SQLite, catalogue, settings (4,566 lines)
├── tests/                            # delivery, recovery, compaction, commit messages
└── examples/magpie_smoke.rs          # explicit live smoke test
docs/
├── ENGINE-CHANGES.md                 # symptom → mechanism → code → tests
├── BUILD.md                          # builds, tests, troubleshooting
└── SYNC.md                           # sync contract with the baseline and plugin
```

Line counts are measured from source and are approximate size indicators only. Upstream architecture principles live in [AGENTS.md](./AGENTS.md).

## Build and test

```sh
cargo fmt --all -- --check
cargo clippy -p cursor-server --all-targets -- -D warnings
cargo test -p cursor-server
```

Upstream CI (`.github/workflows/ci.yml`) runs fmt, clippy, and tests for the whole workspace on Linux; desktop and frontend jobs are unchanged.

## Maintenance and sync

- **Baseline**: `$HOME/Code/tools/cursor-byok` (archived, read-only). Never edit it in place.
- **Changes land here.** Engine changes, formatting, and lockfile updates are committed in this repository.
- **Independent releases**: this repository releases on its own version line; the archive is a comparison baseline, not a runtime dependency.
- **Downstream plugin**: `magpie-agent-cursor-bridge-enhanced` clones a pinned tag (`engine-0.2.55`) of this repository and builds `cursor-magpie-bridge` directly; it no longer maintains `source.patch`. Engine upgrades update the pinned tag/commit and rebuild the five platform binaries plus `integrity.json` digests. See [docs/SYNC.md](./docs/SYNC.md).
- **Cross-references**: this README, the plugin README, and `THIRD_PARTY_NOTICES.md` link to each other.

## License and acknowledgements

- Upstream: [leookun/cursor-byok](https://github.com/leookun/cursor-byok) `v1.0.1` (MIT, Copyright 2026 leookun). This fork keeps the original [LICENSE](./LICENSE) and full git history.
- Downstream consumer: [kingchen95272025/magpie-agent-cursor-bridge-enhanced](https://github.com/kingchen95272025/magpie-agent-cursor-bridge-enhanced) (builds this repository as its underlying engine).
- This is an independent project, not affiliated with or endorsed by Cursor or its developers. Private protocols may change between client versions; verify compatibility before upgrading Cursor.
