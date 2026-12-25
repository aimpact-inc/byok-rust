# ADR-0020 总管-分管家协同、Unified Outbox、订阅周配速、搜索路由与分层记忆总体架构

状态：提案（总体架构与模块边界总纲，待 owner 批准后按 `P1–P8` 工作包独立推进）。首期 `P1–P3` 的精确施工规格见同批 [ADR-0021](0021-unified-outbox-and-working-state.md)；后续 `P4–P8` 各以独立子 ADR（`0022..0025`）落定细节。本总纲遵守 [docs/spec.md](../spec.md) `I1–I12`、[architecture.toml](../../architecture.toml) 依赖方向及 [ADR-0002](0002-crate-topology.md)、[ADR-0004](0004-runtime-contract-and-worker.md)、[ADR-0006](0006-sdk-and-product-boundary.md)、[ADR-0008](0008-bot-collaboration-crate.md)、[ADR-0010](0010-postgres-store.md)、[ADR-0012](0012-placement-of-remaining-features.md)、[ADR-0019](0019-host-head-tool-approval.md) 与 `byok-sdk/docs/adr/ADR-0066-multiple-accounts-per-runtime.md`，不改变 `byok-store` `Format::version = 8` 与 `byok-wire` v9。

---

## 1. 问题与目标

以 `byok-bot-collaboration`、`byok-device` 和多 Runtime 底座构建的多 Bot 架构，已经具备独立身份与工作空间、多 Runtime 替换和可靠 `Delivery` 投递能力。但在面向普通用户和多订阅用户的个人助理体验上，对照单主对话方案（MiniMax Bunny）与社区参考实现（Alma、Magpie），仍存在四项结构性缺口：

1. **对人输出分散，缺少统一注意力收口**：`crates/byok-bot-collaboration/src/rules/channel.rs:195-204` 中，只要 `thread.is_main()` 且回合成功、文本非空就产出 `Content::Answer`，多 Bot 协同时会连续打断用户；`views.rs:94-96` 将失败或无法启动的线程计入 `Listed::NeedsYou`，但 `rules/channel.rs:182-186` 的 `Waits` 仅覆盖 `Question | Card`，且 `turns/ear.rs:511` 只在回合结束调用 `channel::queue`，遗漏回合外阻塞与 `byok-host` `ToolGate` 审批；桌面端（AiphaBee `desktop/nsh-app/src/desktop.ts:537-598`）依赖渲染进程内存态判断推送，重启或首读易静默或重复打扰。
2. **缺少零轮询全局入口与跨换段工作账本**：多 Bot 协作缺乏可指派的总管角色和有界 BBS 态势投影，查询全局进度容易退化为逐个唤醒 Bot 问询；同时缺少独立于原生 Session 的线程级 `WorkingState`，换号、故障恢复或压缩换段后易丢失目标与用户纠正。
3. **多订阅/多套餐算力缺少安全调度**：用户常持有多个周/月重置的订阅账号或包月 API 套餐，但 `crates/byok-device/src/runtimes.rs:329` 目前仍拒绝 `target.account`；同时现有 `Lane::Background` 同时承载了主对话派发的必要子任务（`rules/deed.rs:254`），无法区分必要任务与弹性后台任务。
4. **搜索与长期记忆的跨 Runtime 边界尚未收齐**：`ADR-0012` 早期将网页搜索划归产品，而 PR #302 已将 `WebSearch` 能力与 `crates/byok-device/src/search.rs`（HTTP Search API 池 + API-Key 小模型代搜）落入 SDK，需明确取代范围并守住 OAuth 合规边界；长期记忆已具备设备侧文件权威（`crates/byok-device/src/memory.rs`）与默认关闭的夜间整理（`crates/byok-bot-collaboration/src/dream.rs`），需要明确单一数据权威与防串味/防误删红线。

目标：**保留多 Bot 独立身份、BBS 协作与可嵌入 SDK 通用性，吸收统一对人输出与长期状态管理体验，让多个专业 Bot 对外呈现出如同一位总管整理的连贯体验，并在不越过凭据合规与付费边界的前提下高效利用用户已有算力。**

---

## 2. 四层总体架构与核心原则

```text
┌──────────────────────────────────────────────────────────────────────┐
│ Desktop / Mobile / Web / IM                                          │
└───────────────────────────────┬──────────────────────────────────────┘
                                │ Inbox / Unified Outbox (ADR-0021)
┌───────────────────────────────┴──────────────────────────────────────┐
│ Product Coordination                                                 │
│   Chief Role (可选) ───── BBS 共享黑板 ───── Topic Lead               │
│                                    │                                 │
│                       Specialist Bots / Verifier                     │
└───────────────────────────────┬──────────────────────────────────────┘
                                │
┌───────────────────────────────┴──────────────────────────────────────┐
│ Bot Collaboration SDK (byok-bot-collaboration)                       │
│   Thread / Turn / Root / Card / Question / Delivery / Dream          │
│   Audience × Attention × DeliveryPolicy / Unified Outbox / WorkingState │
└───────────────────────────────┬──────────────────────────────────────┘
                                │
┌───────────────────────────────┴──────────────────────────────────────┐
│ Execution Core (byok-kernel / byok-store / byok-host / byok-runtime) │
│   内核状态机 / 原子事务 / Run 与 ToolGate / SearchPolicy 能力契约      │
└───────────────────────────────┬──────────────────────────────────────┘
                                │
┌───────────────────────────────┴──────────────────────────────────────┐
│ Device Services (byok-device / byok-worker)                          │
│   OAR 原生 CLI (全部 OAuth/个人订阅) | 内置 pi-runtime (纯 API/Plan)   │
│   多账号与周配速 | HTTP Search API 池 | Bot 文件记忆 (8 KiB 常驻上限)  │
└──────────────────────────────────────────────────────────────────────┘
```

核心分工原则：**协调层（`Chief Role` / `Topic Lead` / 产品）决定业务上要做什么，资源调度层（`byok-device` / `byok-worker`）决定允许在哪个账号与通道执行以及当前容量/付费约束是否放行。** 总管不感知具体套餐公式、账号凭据或搜索供应商参数。

---

## 3. 核心架构决定

### 决定一：`pi-runtime` 与 `oar` 的 OAuth / 订阅凭据硬分界

- **内置 `pi-runtime` 彻底不做 OAuth 登录**：保持 `crates/byok-worker/src/pi.rs:119` 的 `Descriptor.subscription = false`，仅接入标准 API Key、以独立 API Key 发放的国内外 Coding Plan 包月套餐、用户 Gateway 与本地模型（对应 `crates/byok-worker/src/pi/service.rs:24-28` 的 `Access::{Api, Gateway, Local}`）。不在 `pi-runtime` 中另建第二套 OAuth 刷新逻辑，避免旋转 Refresh Token 双端互踢（如 `refresh_token_reused`）。
- **所有 OAuth 与个人订阅登录态全部收口至 `oar` 官方原生 CLI**：包括 Claude Code、Codex、Antigravity 等。Claude 与 Antigravity 明确禁止第三方程序提取其 OAuth 凭据直调接口；即使对于允许 OAuth 的厂商（如 ChatGPT 或部分国内厂商），内置 `pi-runtime` 也不自建 OAuth 流程。
- **单一凭据权威，Token 字节不出 `byok-worker`**：由 `byok-device` 与 `byok-worker` 通过 `oar`（`crates/byok-worker/src/cli.rs`，`Descriptor.subscription = true`）托管各厂商隔离配置目录（如 `CODEX_HOME`、`CLAUDE_CONFIG_DIR`）与原生登录态；不向 `byok-host`、`byok-store` 或 `pi-runtime` 复制或中转任何 OAuth Token。这同时守住 [docs/spec.md](../spec.md) `I9` 与 `ADR-0066 D8.1`（SDK 不保存、不复制任何 token）。

### 决定二：角色化协同——`Chief`（可选角色）+ `Topic Lead` + `Specialist` 与有界 BBS 态势投影

总管不是硬编码进 SDK 的特殊表或必选单点，而是产品层可指派的**角色（`Chief Role`）**：用户可指定任意 Bot 担任 `Chief`，也允许不需要总管的产品独立运行。

| 角色 | 职责 | 交付权 |
| --- | --- | --- |
| `Chief` | 全局协调、跨事项冲突仲裁、统一全局汇报入口 | 跨事项汇总与用户全局问询 |
| `Topic Lead` | 单个事项（BBS Topic）的最终交付责任人（沿用 AiphaBee `desktop/src/host/groups/synthesis.ts:175` 首帖目标 Bot 基础） | 单领域事项经核验后可直接结案交付，无需总管多花一轮模型复述 |
| `Specialist` | 专业子任务执行与证据产出 | 默认仅向事项黑板与 Lead 输出，不直接打扰用户 |

**零轮询态势投影、输入硬预算与快照水位**：

- Host 确定性读取 BBS 状态差量并追加在当轮用户消息末尾（不改系统提示与工具前缀，守住 `I12`），严禁通过 `@分管家` 轮询进度。
- 差量注入设硬输入预算（实验起点为 `<= 2,000 Tokens` / `8 KiB` UTF-8 字节），按优先级纳入：`NeedsYou` 待用户决策 > `Failed/Blocked` 异常与冲突 > 用户当前询问事项 > 已完成重要交付 > 其他普通变化。超出部分仅列出计数与 Topic ID，由本地只读工具（`bbs_inspect` / `bbs_search`）按需拉取。
- **水位推进规则**：`chief_observed_seq` 只能推进到本次构建输入快照时实际纳入的 `snapshot_seq`，严禁推进到回合结束时刻，避免并发期间的新变化被跳过。

### 决定三：Unified Outbox 与三维正交输出决策（规格见 [ADR-0021](0021-unified-outbox-and-working-state.md)）

- 将输出决策拆为三个正交维度：`Audience`（直聊或协同、`lead` 身份）、`Attention`（`L0` 静默 / `L1` 可见 / `L2` 打断）、`DeliveryPolicy`（原会话回复 / 主动通知 / 仅记录）。例如用户在 IM 直聊提问的 `L1` 普通回复仍原路返回；协同语境下非 Lead 专家的普通回复判为 `L0`。
- Outbox 仅存轻索引不存业务正文；状态每次迁移都分配提交序单调递增的新 `change_seq`（复用 [ADR-0010](0010-postgres-store.md) §5 锁行原则，禁止裸 DB `SEQUENCE`），确保跨端 `seq > cursor` 不漏任何状态变更。
- 补齐回合外通知触发点（线程 `Blocked` 与经 `byok-host` `Follower` 钩子对接的 `ADR-0019` `ToolGate` 审批）；待审批提醒在 `Ask::is_pending()` 变为 `false` 的事务立即撤销（不等 `CardEnd`）；对第三方 IM 诚实区分未发（同事务取消）、发送中（竞态收敛）、已接受（平台支持才尽力撤回/更新，不支持则保留历史消息）三态保证。

### 决定四：多账号订阅周配速与付费安全边界（前置依赖 `M4-13`，后续子 ADR `0023`）

- **前置依赖**：`crates/byok-device/src/runtimes.rs:329` 当前拒绝 `target.account`。必须先完成 `M4-13` 多账号执行（`oar` 隔离 CLI 配置目录实例与 `pi-runtime` 多 API/Plan Profile），再实施跨账号智能调度。
- **不复用 `Lane::Background` 表达弹性任务**：`crates/byok-bot-collaboration/src/rules/deed.rs:254` 中主对话派发的必要子任务同样使用 `Lane::Background`，`rules/report.rs:169` 回报又切回 `Foreground`。引入独立且沿任务链继承的 `WorkClass`：`Required`、`Verification`、`Maintenance`、`Backlog`。
- **授权与容量正交**：`允许执行 = 用户已授权 × 任务确有必要 × Root 预算允许 × 当前容量允许 × 付费约束满足`。周/月余量充足（参考 Magpie `PaceDrain`：周期余量与重置时间为主轴、短窗口仅作限速阀、活跃会话保持账号粘性守住 `I12`）只能提升已授权任务的执行质量或优先消耗闲置资源，不能凭余额自动扩大任务范围，也不能自动打开默认关闭的 `Dream`（`crates/byok-bot-collaboration/src/dream.rs:3`）。
- **零额外费用前置硬约束**：事后响应头（如超额标记）无法阻止跨界的第一笔请求产生费用。凡标记为“不允许额外费用”的弹性任务（`Verification / Maintenance / Backlog`），仅在**服务商侧已关闭超额计费**或**调用前已知周期余量留有安全边际**时放行；额度未知或临近边界时 fail-closed 挂起。具体厂商套餐换算公式与冷却阈值放在设备配置/实现规格中，不作为 SDK 架构常量。

### 决定五：跨 Runtime 统一搜索能力契约与合规四通道（局部更新 [ADR-0012](0012-placement-of-remaining-features.md)，后续子 ADR `0024`）

**取代关系说明**：本决定局部更新 [ADR-0012](0012-placement-of-remaining-features.md) 第 43 行“网页搜索完全归产品提供 MCP 工具集”的早期划分，以反映 PR #302 已将 `byok_runtime::WebSearch`、`SearchRoute` 和 `crates/byok-device/src/search.rs`（HTTP Search API 池 + API-Key 小模型代搜）纳入 SDK 的事实。SDK 负责**厂商中立的能力契约与凭据托管边界**，具体厂商与计费策略仍由用户配置和 Adapter 决定，不在 SDK 内硬编码具体厂商或模型名字符串（遵守 `AGENTS.md` 第 4 条，差异写入 `Descriptor` 与 `SearchPolicy`）。

搜索能力契约表达：是否支持原生检索、域名/时间过滤、可验证来源引用、是否产生额外费用及当前可用性。按厂商合规政策区分，执行严格限定**合规四通道**：

1. **`oar` 官方原生 CLI 会话内原生检索**：当前回合由官方 CLI 自行管理登录态并执行原生检索。
2. **基于 `oar` 托管 `CODEX_HOME` 的本机 ChatGPT 原生代搜通道**：OpenAI 官方允许第三方 Coding Agent 使用 ChatGPT OAuth 且开源了 `codex-rs`。在 `byok-device` + `byok-worker` 统一托管的隔离 `CODEX_HOME` 单一凭据权威内，可供内置 `pi-runtime` 等无原生检索的会话经本机网关共享闲置 ChatGPT 订阅搜网页：`byok-worker` 可将 `codex-rs` 的 `web.run` 直搜作为零模型轮次的**可降级快路径（Fast-path）**，若上游内部路径返回 `404/4xx`，自动回退至 `oar` 官方 `codex` CLI 只读单轮 `web_search` 或下一通道，不将 `/alpha/search` 当作不可降级的硬承诺。Token 字节始终不出 `byok-worker`，`pi-runtime` 仍保持零 OAuth。
3. **用户配置的 HTTP Search API 池**：复用并扩展 `crates/byok-device/src/search.rs`（支持多 Key 轮转与只读工具暴露给未启用原生检索的 Runtime）。
4. **`pi-runtime` 显式 API-Key 小模型代搜**：仅限 `Access::Api`（含独立 API Key 发放的 Coding Plan），由用户在设备配置中指定模型与预算。

**明确禁止**：严禁对禁止第三方提取凭据的厂商（如 Claude Code、Antigravity）提取或中转 OAuth Token 跨进程直调 `/v1/messages` 或 `googleapis.com` 代搜；严禁在 `pi-runtime` 内另建第二套 OAuth 刷新逻辑。

### 决定六：`WorkingState` 与分层记忆单一数据权威（`WorkingState` 见 [ADR-0021](0021-unified-outbox-and-working-state.md)，长期记忆增强见后续子 ADR `0025`）

| 层级 | 内容 | 唯一可编辑权威 | 生命周期与约束 |
| --- | --- | --- | --- |
| `WorkingState` | 当前目标、已完成、待办、约束、关键产物引用 | `RunStore` 线程关联行 | 换号、`session_lost`、压缩换段保留；用户主动 `ClearContext`（`rules/thread.rs:960`）彻底清除 |
| `Durable Memory` | 用户偏好、项目规则、长期事实 | 设备本地文件（`MEMORY.md`、`notes/*`，`crates/byok-device/src/memory.rs`）；若未来引入结构化提取条目则单独以 DB 为权威 | 常驻摘要仅在新会话首条消息前注入一次，上限统一为 **`MOST_RESIDENT_BYTES = 8 * 1024`（8 KiB UTF-8 字节）**，**绝不写入或按日改写系统提示前缀（严守 `I12`）** |
| `Conversation Archive` | 用户原话、回答与决策记录 | `RunStore` 既有 `Turn / Answer` | 按保留政策留存 |
| 检索与汇总索引 | 词法/向量索引、可重算视图 | 无（纯可重建派生缓存） | 禁止在 Host DB 与 Device 文件之间形成双权威 |

后续 `P8`（长期记忆增强与 Sleep 整理）必须遵守四条红线：

1. **真实来源核验**：`crates/byok-bot-collaboration/src/routine.rs:309` 定时任务会继承 `Authority::Owner`，因此自动提取全局偏好必须核验真实 `Source::Owner` 消息来源、原文引文边界与绝对时间锚点，不能仅看 `Authority`。
2. **作用域严格隔离**：去重与聚类键必须包含 **`(tenant, bot_id, scope)`**（含 `project:<repo_key>`），禁止跨项目合并导致指令串味。
3. **禁止按向量相似度自动删改记忆**：否定句（如“允许自动发布”与“不允许自动发布”）可能具有极高相似度；自动去重仅限同 `scope` 下规范化文本完全一致且来源/时间锚点不冲突的记录，语义相似仅输出可审阅候选。
4. **基于既有 `dream.rs` 演进**：`crates/byok-bot-collaboration/src/dream.rs:27-38` 已实现默认关闭且按需读取/局部更新文件，先观察 #299 实际效果再决定是否扩展三层 Sleep Consolidation，避免推翻重来。

### 决定七：内置 `pi-runtime` 的内化边界与 TS 版（M5）重构对齐

- **内化准入原则**：只有必须接触“发往模型厂商的精确 HTTP 请求字节、原始 HTTP 响应头或模型流协议”的原语才进入 `pi-runtime`。当前明确仅含三项协议层原语：
  1. **预先准备输入三原语**（[ADR-0015](0015-prepared-input.md)、[pi-runtime#40](https://github.com/aimpact-inc/pi-runtime/issues/40)）：空会话写入有序历史、只算不发返回首个请求正文 `SHA-256` 与字节数、发送前核对摘要；
  2. **`Mode::Host` 过滤参数透传**（[ADR-0024](0024-cross-runtime-search-contract.md)、[pi-runtime#41](https://github.com/aimpact-inc/pi-runtime/issues/41)）：`web_search` 在 `mode: "host"` 下暴露并透传 `count / allowedDomains / blockedDomains / recencyDays`，使 `byok-worker` 可零 OAuth 承接通道 ② `CODEX_HOME` 代搜；
  3. **`request_usage` 脱敏限流/配额响应头快照**（[ADR-0023](0023-work-class-and-weekly-pace-routing.md)、[pi-runtime#42](https://github.com/aimpact-inc/pi-runtime/issues/42)）：透传标准化的非敏感 `rateLimits` 快照，让 `Access::Api` 包月 Coding Plan 与直连 API 汇入同一个 `PaceDrain` 调度池。
  所有 OAuth 登录、`CODEX_HOME` 代搜实现、`Outbox`、`WorkingState`、`WorkClass`、分层记忆与并行 `subagent`（[ADR-0016](0016-pi-subagents.md)）均留在 `byok-worker` / `byok-device` / `byok-bot-collaboration`，保证跨全部 Runtime 一致生效。
- **TS 版内置 Runtime 现状与 M5 对齐路径**：TS 版（`byok-sdk 0.57.1`）当前在 `packages/client/src/bin/pi-rpc-host.ts` 以 Node/Bun 库级嵌入 `@earendil-works/pi-*`（`1.9.1`），通过 `InlineExtension` 注入工具、权限与子 Agent，且在 `pi-rpc-host.ts:28` 遗留了 `'pi-auth-store'` 本地凭据源。按“先完成 Rust 版再重构对齐 TS 版”（[ADR-0007](0007-carry-results-back.md)、`byok-sdk` `ADR-0094`）：M5 阶段 0 先删除 TS 内置 Pi 的 `'pi-auth-store'` 路径（对齐 `Descriptor.subscription = false`）；阶段 D/E 将 `@byok-sdk/worker` 对齐到 `check_runtime` 与共享的 `Outbox / WorkingState / WorkClass` 规则数据；由于 `pi-runtime` 保持零宿主策略的纯 JSONL RPC，TS `@byok-sdk/worker` 既可短期维持 TS Pi launcher 适配同一合约，也可平滑切换为直接驱动按平台分发的 `pi-runtime` 可执行文件。

---

## 4. 模块归属（严格对齐 `architecture.toml`）

| 模块 | `wasm` | 本总纲归属 |
| --- | --- | --- |
| `byok-kernel` | `true` | 不变；不引入 Bot、Outbox、配额或记忆概念 |
| `byok-store` | `true` | 保持 `Format::version = 8`；复用 `extension_rows` 与 `Place` 索引，新增支持附带 `rows/checks` 的 `runs::tell_with`（[ADR-0021](0021-unified-outbox-and-working-state.md)） |
| `byok-runtime` | — | 厂商中立的 `SearchPolicy` / `Descriptor` 能力描述与多账号目标字段 |
| `byok-host` | `true` | 增加 `Follower::approval` 钩子以同事务对接 `ADR-0019` `ToolGate` 审批；不依赖 `byok-bot-collaboration` |
| `byok-bot-collaboration` | `true` | `Audience / Attention / DeliveryPolicy`、`Unified Outbox`、`WorkingState`、`WorkClass`、`Dream`（不引入 `Group / Topic` 概念） |
| `byok-device` | — | `M4-13` 多账号管理与周配速策略、`search.rs` HTTP Search API 池、本地文件记忆（8 KiB 常驻上限）与可选检索索引 |
| `byok-worker` | — | `oar` 驱动全部 OAuth/原生 CLI 订阅；内置 `pi-runtime` 维持 `subscription = false` 与 `Access::{Api, Gateway, Local}` |
| 产品 Host | — | `Chief Role`、`Topic Lead`、BBS 共享黑板与有界差量投影、具体 IM 适配器、用户授权与前端通知呈现 |

---

## 5. `P1–P8` 独立工作包与子 ADR 路线图

| 顺序 | 工作包 | 规格文档 / 跟踪 Issue | 核心验收 |
| --- | --- | --- | --- |
| `P1` | `Audience × Attention × DeliveryPolicy` | [ADR-0021](0021-unified-outbox-and-working-state.md) | 三个协作 Bot 不重复向用户发送普通答复；IM 直聊 `L1` 仍原路回复 |
| `P2` | `Unified Outbox` 与跨端同步 | [ADR-0021](0021-unified-outbox-and-working-state.md) | `change_seq` 断线补齐不漏状态变更；`Ask::is_pending()` 退出即撤回提醒；重启不重发；补齐 `Blocked` 与 `ToolGate` 触发 |
| `P3` | `WorkingState` 线程工作账本 | [ADR-0021](0021-unified-outbox-and-working-state.md) | 换号、`session_lost`、换段保留目标与约束；`ClearContext` 彻底清空；不破坏 `I12` |
| `P4` | `Chief Role + Topic Lead + BBS` | [ADR-0022](0022-chief-topic-lead-and-bbs.md) | 不唤醒专家即可回答全局进度；单领域事项 `Topic Lead` 直接交付；差量受 `2,000 Tokens` 预算与 `snapshot_seq` 约束 |
| `P5` | `M4-13` 多账号与 `Capacity` 基础 | `ADR-0066` / [ADR-0023](0023-work-class-and-weekly-pace-routing.md) | `oar` 账号隔离、`target.account` 真实切换、额度未知 fail-closed 与付费前硬门控（可与 `P1–P4` 并行） |
| `P6` | `WorkClass` 周配速与弹性调度 | [ADR-0023](0023-work-class-and-weekly-pace-routing.md) / [#325](https://github.com/aimpact-inc/byok-rust/issues/325)（含 [pi-runtime#42](https://github.com/aimpact-inc/pi-runtime/issues/42)） | 依赖 `P5`；不误挂起 `Lane::Background` 必要子任务；闲置额度仅加速已授权任务 |
| `P7` | 跨 Runtime 统一搜索能力契约 | [ADR-0024](0024-cross-runtime-search-contract.md) / [#326](https://github.com/aimpact-inc/byok-rust/issues/326)（含 [pi-runtime#41](https://github.com/aimpact-inc/pi-runtime/issues/41)） | 合规四通道共用统一契约，显式标注来源与费用属性；`pi-runtime` 零 OAuth，禁对 Claude/Antigravity 提取 OAuth Token（可与 `P1–P4` 并行） |
| `P8` | 长期记忆增强与 Sleep 整理 | [ADR-0025](0025-layered-memory-and-consolidation.md) / [#327](https://github.com/aimpact-inc/byok-rust/issues/327) | 无向量可用、`(tenant, bot_id, scope)` 隔离、仅按精确一致自动去重、可预览回滚（可与 `P1–P4` 并行） |

---

## 6. 没有选

- **把所有厂商型号、冷却秒数和套餐换算公式写进长期 SDK ADR**：厂商策略变动远快于核心架构，写入 ADR 会导致频繁失真，且硬编码模型名违反 `AGENTS.md` 第 4 条。
- **在内置 `pi-runtime` 中另建 OAuth 登录，或对 Claude / Antigravity 提取 CLI OAuth Token 代搜**：在 `pi-runtime` 重复实现 OAuth 会引发旋转 Refresh Token 双端互踢；对 Claude / Antigravity 提取凭据直调接口触发厂商条款与封号风险，且违反 `I9` 与 `ADR-0066 D8.1`。
- **把 `Chief`、`Group`、`Topic` 放进 `byok-bot-collaboration`**：违背 `ADR-0008` 与 `ADR-0006`，污染无 BBS 场景的产品边界。
- **将长期记忆摘要放进系统提示前缀并按日重建**：直接破坏 `I12` 的跨日 Prompt Cache 稳定性。
- **用 `Lane::Background` 承载弹性调度与费用准入**：会将用户主对话派发的必要子线程误判为可挂起的后台维护任务。
- **在没有 `M4-13` 的前提下先设计自动跨账号切换**：`byok-device/src/runtimes.rs:329` 仍直接拒绝 `target.account`，无底层支撑。

---

## 7. 代价与限制

- 本总纲将架构收敛为 `P1–P8` 独立包，前期需维护多份子 ADR，换取每期边界清晰、可独立验收与回滚。
- ChatGPT 原生代搜的 `web.run` 直搜（`/alpha/search`）属于非 SemVer 内部路径，因此只能作为可降级快路径；一旦上游变更返回 `404/4xx`，必须自动回退至 `oar` 官方 `codex` CLI 只读单轮 `web_search`、HTTP Search API 池或显式 API-Key 小模型代搜，无法保证永久零模型轮次。
- 放弃对 Claude / Antigravity 等禁止提取凭据的厂商做跨进程 OAuth 代搜后，未登录 ChatGPT 账号且未启用原生检索的 `pi-runtime` 仍需依赖用户自配的 HTTP Search API 池或显式 API-Key 小模型代搜；合规性与长期可维护性优先于有封号风险的路径。
- 本总纲不改变任何现有代码、协议或存储表结构；`P4–P8` 的详细协议、阈值与测试矩阵由各自子 ADR 与实测数据定稿。
