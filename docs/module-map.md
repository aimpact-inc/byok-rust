# TS 版的包怎样对齐 Rust 版

Rust 版通过下游验收后，TS 版在 byok-sdk 原仓库里重新整理：包的边界、名字、职责和依赖方向都对齐 Rust 版的 crate。这里是新旧对照，对应 [M5-7](plan.md#m5-带回-ts-版)。

取证对象是 byok-sdk `2e951884f`（2026-12-23 的 main，包版本 0.57.0）。行数不含 `*.test.ts`，路径相对该仓库的 `packages/`。

## 新旧对照

| 新的 TS 包 | 对应 crate | 职责 | 从哪里搬 |
| --- | --- | --- | --- |
| `@byok-sdk/kernel` | `byok-kernel` | 状态规则，不碰 I/O | `protocol/task-state.ts`；`cloud/inbound.ts` 里的判断；`cloud`、`server`、`cloud-dataplane` 各一份 `task-attempts.ts` 里的判断；`client/daemon/task-runner/reducer*.ts`；`server/execution-core/transitions.ts` |
| `@byok-sdk/wire` | `byok-wire` | 帧、payload、签名、加密 | `protocol` 的大部分；`core` 的 `direct-channel`、`sealed-payload`、`sealed-provider-secret`、`device-assertion`、`attestation`、`hpke`、`webcrypto` |
| `@byok-sdk/store` | `byok-store` | 端口、所有的表、原子提交 | 端口：`core`、`cloud/stores/ports.ts`。实现：`core/in-memory`、`cloud/stores/in-memory`、`server/stores/sqlite`、`cloud-dataplane` |
| `@byok-sdk/runtime` | `byok-runtime` | 与 agent 的合约和它的检查 | `client/types.ts`、`client/testing`、`client/runtime` 的一部分 |
| `@byok-sdk/platform` | `byok-platform` | 进程树、文件安全、系统密钥库 | `client/adapters` 的 `process-tree`、`win32-job-object`；`client/util` 的一部分；`keys` 的三个系统密钥库；`client/daemon/device-credential-store.ts` |
| `@byok-sdk/worker` | `byok-worker` | 驱动具体的 agent，唯一认识 OAR 和 Pi 的地方 | `client/adapters`；`client/runtime` 里的 ACP 和 OAR 部分 |
| `@byok-sdk/device` | `byok-device` | 一台设备：身份、账本、Agent home、投递 | `client/daemon`、`client/agent-home*.ts`、`client/mcp`、`client/tool-authorization*.ts`、`client/file-scope*.ts` |
| `@byok-sdk/host` | `byok-host` | Run 和重试、HTTP 接口、认证、扩展注册、时间表 | `cloud` 的 `api`、`handlers`、`auth`、`inbound.ts`；`server` 的入口、唤醒和 `execution-core` |
| `@byok-sdk/bot-collaboration` | `byok-bot-collaboration` | Bot、线程和回合的规则，卡片确认 | 就是现在的同名包，包名和公开的名字不变，只改内部引用 |
| `@byok-sdk/cli` | `byok-cli` | 可执行程序，只做组合 | `client/bin`、`client/lifecycle`、`client/diagnostics` |

搬完后，TS 公开的包是上面 10 个加 `market-data` 和 `watch-worker`。`protocol`、`core`、`client`、`cloud`、`server`、`cloud-dataplane` 和 `keys` 这七个包不再存在。

有三处 TS 自己的约束：

- **部署环境用子入口隔开。** Workers 上不能带 Node 的 SQLite。`store` 分成 `store`、`store/sqlite` 和 `store/postgres`，`host` 的 Node 监听放在 `host/node`。CI 检查主入口能在 Workers 上加载。
- **`worker` 仍在 daemon 进程里运行，由可执行入口组装。** Rust 里没有谁依赖 `worker`，因为它是单独的进程。TS 里由 `cli` 或产品自己的入口创建驱动，再按 `runtime` 的合约传给 `device`；`device` 不 import `worker`。进程布局不带回，见 [ADR-0007](adr/0007-carry-results-back.md) 第 5 条。
- **`execution-core` 用到 `node:async_hooks` 等 Node 模块。** 搬进 `host` 前要换掉，或者确认 Workers 支持。

依赖方向以 [architecture.toml](../architecture.toml) 为准。TS 仓整份引用，在 CI 里检查包的依赖。TS 只多一条，单独列在检查脚本里：`cli` 可以依赖 `worker`。检查要有反例：往 `device` 加一个 `worker` 的 import，CI 失败；从干净安装的 CLI 能启动默认驱动。

这些边界在仓库里都保留。对外公开哪几个包，发布前再由 owner 决定。

## 只属于一边

| 内容 | 去向 |
| --- | --- |
| 行情（`market-data`） | 产品功能，已经是独立的包，不对应任何 crate。包名不动，只改内部引用 |
| 盯盘和报告布局（`protocol/watch.ts`、`report-layout*`） | 产品功能，随 M5-6 移出协议包。盯盘并进 `watch-worker`，这个包也不对应任何 crate；报告布局移到 AiphaBee |
| 模型档案、厂商目录和选择界面用的逻辑（`protocol/model-profiles.ts`、`keys` 的 `model-route`、`pi-model-catalog*`） | 展示用的目录归产品，随 M5-6 移出 |
| `conformance`、`testkit` | 仓内的检查，不发布，继续保留，按新的包改引用 |
| `unsafe`、管道协议、worker 进程 | 只在 Rust |
| Bun 打包、koffi、npm 子进程、Pi launcher | 只在 TS，留在 `worker` 和 `platform` |

## Rust 计划里还没有位置的功能

这些 TS 功能在 [plan.md](plan.md) 里没有对应的工作包。它们不挡 M1.5，但下游切换前要逐项决定：在 Rust 里做、放产品仓，或者不要。

- 后台服务的安装、升级和回滚（`client/lifecycle`，约 5,400 行）
- 厂商配置和密钥托管（`keys` 的 `registry`、`profile-store`、`custody`）
- 技能包（`core/skill-pack.ts`、`client/daemon/skill-*`）
- Agent 记忆，以及 Bot 协作里依赖它的做梦（`client/daemon/agent-memory*`、`server/execution-core/memory*.ts`）
- 给扩展作者写 MCP server 的工具（`client/mcp-server`），AiphaBee 在用
- 预先准备输入和 Agent home 投影。Salesko 的产品代码两样都引用了，而 Rust 版目前打算明确拒绝这两类请求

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

- 名字本身不改，改的是从哪个包引入。发布时附一张“旧入口、新入口”的表，并提供一个改写 import 的脚本。
- npm 上的旧包停在最后一个版本，标记为弃用并指向新包。这一步在发布时由 owner 执行。
- Salesko 从 0.22.0 升级本来就要跨很多版本。它按 M4 先换到 Rust 设备端，协调端直接升到整理后的版本，中间不用再改一次。
