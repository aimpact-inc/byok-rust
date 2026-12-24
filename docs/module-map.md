# TS 版的包怎样对齐 Rust 版

Rust 版通过下游验收后，TS 版在 byok-sdk 原仓库里重新整理：包的边界、名字、职责和依赖方向都对齐 Rust 版的 crate。这里是新旧对照，对应 [M5-7](plan.md#m5-带回-ts-版)。

包整理好以后，公开 API 也向 Rust 版靠：模块、名字、概念和接口的形状以 Rust 版为准，见 [ADR-0007](adr/0007-carry-results-back.md) 第 7 条。有些接口换的是形状，不只是名字，例如 `HostExecutionCore` 到 `Runs`，所以不能全靠脚本改写。

取证对象是 byok-sdk `2e951884f`（2026-12-23 的 main，包版本 0.57.0）。行数不含 `*.test.ts`，路径相对该仓库的 `packages/`。

## 新旧对照

| 新的 TS 包 | 对应 crate | 职责 | 从哪里搬 |
| --- | --- | --- | --- |
| `@byok-sdk/kernel` | `byok-kernel` | 状态规则，不碰 I/O | `protocol/task-state.ts`；`cloud/inbound.ts` 里的判断；`cloud`、`server`、`cloud-dataplane` 各一份 `task-attempts.ts` 里的判断；`client/daemon/task-runner/reducer*.ts`；`server/execution-core/transitions.ts` |
| `@byok-sdk/wire` | `byok-wire` | 帧、payload、签名、加密 | `protocol` 的大部分；`core` 的 `direct-channel`、`sealed-payload`、`sealed-provider-secret`、`device-assertion`、`attestation`、`hpke`、`webcrypto` |
| `@byok-sdk/store` | `byok-store` | 端口、所有的表、原子提交 | 端口：`core`、`cloud/stores/ports.ts`。实现：`server/stores/sqlite`、`cloud-dataplane`。`core/in-memory` 和 `cloud/stores/in-memory` 不搬：和 SQLite 重复的先删掉，SQLite 组装还在用的部件（配对码、nonce、在线状态等）在改表结构时落盘，见 [ADR-0003](adr/0003-one-kernel-one-commit.md) 第 6 条 |
| `@byok-sdk/runtime` | `byok-runtime` | 与 agent 的合约和它的检查 | `client/types.ts`、`client/tool-authorization.ts`、`client/file-scope-types.ts`、`client/runtime` 的一部分；`client/testing` 里不碰具体 agent 的部分 |
| `@byok-sdk/platform` | `byok-platform` | 进程树、文件安全、系统密钥库 | `client/adapters` 的 `process-tree`、`win32-job-object`；`client/util` 的一部分；`keys` 的三个系统密钥库；`client/daemon/device-credential-store.ts` |
| `@byok-sdk/worker` | `byok-worker` | 驱动具体的 agent，唯一认识 OAR 和 Pi 的地方 | `client/adapters`；`client/runtime` 里的 ACP 和 OAR 部分；`client/tool-authorization-ipc.ts` 和其余的 `client/file-scope-*.ts`，这里也是由 worker 执行 |
| `@byok-sdk/device` | `byok-device` | 一台设备：身份、账本、Agent home、投递 | `client/daemon`、`client/agent-home*.ts`、`client/mcp`；`client/mcp-server` 作为子入口 `device/mcp-server` |
| `@byok-sdk/host` | `byok-host` | Run 和重试、HTTP 接口、认证、扩展注册、时间表 | `cloud` 的 `api`、`handlers`、`auth`、`inbound.ts`；`server` 的入口、唤醒和 `execution-core` |
| `@byok-sdk/bot-collaboration` | `byok-bot-collaboration` | Bot、线程和回合的规则，卡片确认 | 就是现在的同名包，包名不变 |
| `@byok-sdk/cli` | `byok-cli` | 可执行程序，只做组合 | `client/bin`、`client/lifecycle`、`client/diagnostics` |

搬完后，TS 公开的包是上面 10 个加 `market-data` 和 `watch-worker`。`protocol`、`core`、`client`、`cloud`、`server`、`cloud-dataplane` 和 `keys` 这七个包不再存在。

有三处 TS 自己的约束：

- **部署环境用子入口隔开。** Workers 上不能带 Node 的 SQLite。`store` 分成 `store`、`store/sqlite` 和 `store/postgres`，`host` 的 Node 监听放在 `host/node`。CI 检查主入口能在 Workers 上加载。
- **`worker` 仍在 daemon 进程里运行，由可执行入口组装。** Rust 里没有谁依赖 `worker`，因为它是单独的进程。TS 里由 `cli` 或产品自己的入口创建驱动，再按 `runtime` 的合约传给 `device`；`device` 不 import `worker`。进程布局不带回，见 [ADR-0007](adr/0007-carry-results-back.md) 第 5 条。
- **`execution-core` 用到 `node:async_hooks` 等 Node 模块。** 搬进 `host` 前要换掉，或者确认 Workers 支持。

依赖方向以 [architecture.toml](../architecture.toml) 为准。TS 仓整份引用，在 CI 里检查包的依赖。TS 的例外逐条列在检查脚本里：`cli` 可以依赖 `worker`、`runtime` 和 `wire`，因为由它组装驱动；`wire` 只能用 `kernel` 的租户标识和错误基类。检查要有反例：往 `device` 加一个 `worker` 的 import，CI 失败；从干净安装的 CLI 能启动默认驱动。

这些边界在仓库里都保留。对外公开哪几个包，发布前再由 owner 决定。

## 只属于一边

| 内容 | 去向 |
| --- | --- |
| 行情（`market-data`） | 产品功能，已经是独立的包，不对应任何 crate。包名不动，只改内部引用 |
| 盯盘和报告布局（`protocol/watch.ts`、`report-layout*`） | 产品功能，随 M5-6 移出协议包。盯盘是可插拔的插件（owner 在 2026-12-24 定下）：`bot-collaboration` 里的盯盘规则和状态也一起移进 `watch-worker` 那个插件，它不对应任何 crate；报告布局移到 AiphaBee |
| 模型档案、厂商目录和选择界面用的逻辑（`protocol/model-profiles.ts`、`keys` 的 `model-route`、`pi-model-catalog*`） | 展示用的目录归产品，随 M5-6 移出 |
| `conformance`、`testkit` | 仓内的检查，不发布，继续保留，按新的包改引用 |
| `unsafe`、管道协议、worker 进程 | 只在 Rust |
| Bun 打包、koffi、npm 子进程、Pi launcher | 只在 TS，留在 `worker` 和 `platform` |

## TS 版余下的功能

其余 TS 功能的去留见 [ADR-0012](adr/0012-placement-of-remaining-features.md)，要做的排在 [M4](plan.md#m4-下游切换)。

已经在 Rust 版里的：后台服务的安装和启停（`byok_platform::service`，Windows 还没有），本机的 provider 档案和 key（`byok_device::providers`），Bot 的说明用的 Agent home 投影（`byok_device::profiles`）。

## 怎么搬

1. Rust 版通过下游验收后开始，排在 M5-1 到 M5-6 之后。那时规则已经各自收拢，搬动时只移动代码，不改行为。
2. 顺序从没有依赖的开始：`kernel`、`wire`、`store`、`platform`、`runtime`、`worker`、`device`、`host`、`bot-collaboration`、`cli`。
3. 一次搬一个包，一个 PR。用 `git mv` 保留历史，改掉所有引用，同一个 PR 里删掉旧的那份。状态、协议和执行行为的测试除 import 路径外一字不改，并全部通过。检查包名、路径和发布清单的测试随对应的 PR 更新，列在 PR 里，原来能拦下的反例仍要拦得下。不留转发和别名。
4. 全部搬完再发一个版本，和 M5-6 合在一起，下游只改一次。

从第一步到最后一步之间，main 不能发版。期间要修线上的缺陷，就从上一个发布的提交拉分支去发，再把修复带回 main。所以这段时间要短，开始前先停掉会改同一批文件的功能开发。

## 下游要改什么

按各仓默认分支统计产品代码里的具名 import，不含测试，一个入口里的一个名字算一对。动态 import 和整包 import 没有算进去。

| 下游 | 总数 | 换包名 | 随 M5-6 移出协议包 | 不变 |
| --- | --- | --- | --- | --- |
| AiphaBee（0.57.0） | 372 | 213 | 59 | 100 |
| Salesko（0.22.0，9 月之后没有更新） | 150 | 几乎全部 | 0 | 几乎没有 |

- 换的是包、名字和一部分接口的形状。发布时附一张“旧入口和旧名字、新入口和新名字”的表。只换了位置或名字的由脚本改写，形状变了的在表里写明怎么改。
- npm 上的旧包停在最后一个版本，标记为弃用并指向新包。这一步在发布时由 owner 执行。
- Salesko 从 0.22.0 升级本来就要跨很多版本。它的设备端和协调端都换到 Rust 版（owner 在 2026-12-24 定下），所以这些 import 会随旧代码一起删掉，不用改。
