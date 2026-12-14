<!-- Provenance for this fork and the upstream components it contains. -->
# 上游与出处

## 本仓库的分叉基线

- 上游仓库：https://github.com/leookun/cursor-byok
- 上游 tag：`v1.0.1`
- 上游 commit：`2068ab20513288e6a0289d33febe872a30608610`
- 归档 HEAD：`31e9f5cbc98a7d28cffcb5efbb9323cd3e143354`
- 许可证：MIT（Copyright 2026 leookun），见 [LICENSE](./LICENSE)
- 本机只读基准：`$HOME/Code/tools/cursor-byok`
- 下游消费方（插件）：https://github.com/kingchen95272025/magpie-agent-cursor-bridge-enhanced

原作者已归档 `leookun/cursor-byok`。归档 HEAD 比 `v1.0.1` 多出上游自己的“外部 API”功能提交；本仓库保留这些提交与完整 git 历史，增强提交位于归档 HEAD 之后。

增强引擎版本：`0.2.29`。本仓库既可作为独立网关与桌面应用运行，也作为下游插件的底层引擎被直接构建。相对归档 HEAD 的差异见 [docs/ENGINE-CHANGES.md](./docs/ENGINE-CHANGES.md)；版本与下游约定见 [docs/SYNC.md](./docs/SYNC.md)。

## 语义检索组件（上游保留）

本仓库的 Rust 语义检索实现参考并于运行时兼容以下上游：

- 仓库：https://github.com/MinishLab/semble
- 基线 commit：`921849164e2632dd4f0e1c1370f82cfe15ed6d6c`
- 许可证：MIT
- 模型：`minishlab/potion-code-16M-v2`

Rust 实现保留外部可用的索引与检索行为，运行时不再依赖 Python。

## 与 Cursor 的关系

本仓库是独立项目，与 Cursor 及其开发者无关联，也未获其认可。Cursor 私有协议可能随客户端版本变化；引擎只做本机协议适配，不修改 Cursor 安装包、登录或账号体系。
