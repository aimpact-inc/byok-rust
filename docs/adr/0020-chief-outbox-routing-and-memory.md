# ADR-0020 总管-分管家协同、Unified Outbox、订阅周配速与搜索路由及分层记忆架构

状态：提案（待 owner 批准后按阶段拆分子工作包实施；遵守 [docs/spec.md](../spec.md) I1–I12、[ADR-0002](0002-crate-topology.md) `architecture.toml` 依赖方向与 [ADR-0006](0006-sdk-and-product-boundary.md) / [ADR-0008](0008-bot-collaboration-crate.md) 产品边界，不破坏 wire v9）。

关联文档：[ADR-0002](0002-crate-topology.md)、[ADR-0006](0006-sdk-and-product-boundary.md)、[ADR-0008](0008-bot-collaboration-crate.md)、[ADR-0012](0012-placement-of-remaining-features.md)、[ADR-0016](0016-pi-subagents.md)、[ADR-0019](0019-host-head-tool-approval.md)、[docs/plan.md](../plan.md)、`byok-sdk/docs/adr/ADR-0066-multiple-accounts-per-runtime.md`。

---

## 1. 问题

以 `byok-bot-collaboration`、`byok-device` 和多 Runtime 底座为基础的多 Bot 架构，已经具备独立专业身份、工作空间、多 Runtime 替换和可靠 `Delivery` 投递能力。但在面向普通人与重度多订阅用户的个人助理体验上，对照单主对话方案（MiniMax Bunny）与社区最佳实践（Magpie、Alma），当前实现仍存在四项结构性缺口：

1. **对人输出分散，缺少统一的注意力收口**：
   - `crates/byok-bot-collaboration/src/rules/channel.rs:194-202` 中，只要 `thread.is_main()` 且回合成功、文本非空，就会无条件产出 `Content::Answer`。在多 Bot 协同（例如 BBS 话题 `@研究 @财务 @审核`）时，多个 Bot 的 `main` 各自独立投递，用户会被连续打断多次。
   - 渠道通知与状态视图存在口径分裂：`crates/byok-bot-collaboration/src/views.rs:94-96` 将失败或无法启动的线程计入 `Status::NeedsYou`，但 `crates/byok-bot-collaboration/src/rules/channel.rs:177-239` 的 `Waits` 仅覆盖 `Question | Card`，遗漏了不可恢复失败/阻塞的通知。
   - 桌面产品层（例如 AiphaBee `desktop/nsh-app/src/desktop.ts:537-598`）在渲染进程里维护内存态 `asksSeen`、`finishedSeen` 与 `digestTimer`，靠轮询看板快照做 diff 再反向推送；首次读取时已完成的任务会静默，窗口关闭或无头运行时整条推送链路失效。
2. **多专业管家缺少零轮询的单一总管（Chief Bot）收口**：
   - 产品层已有 `mainBotId`、`synthesis.ts` 和每 2 小时运行的 `conflict-check.ts` 雏形，但未整合成统一的总管统筹模型；若让总管逐个私信分管家询问进度，会白白浪费模型轮次并放大延迟。
3. **多订阅周余额利用率不足，搜索工具路由未统一**：
   - 现有 TS 多账号路由（`byok-sdk/packages/bot-collaboration/src/providers.ts:266-285`）只按静态 `usedRatio` 排序并每小时轮询一次 `accountUsage`，未将 `resetsAt` 折算为到期泄洪配速，也未区分 **周/月余额（限量主轴）** 与 **5h 突发窗口（限速保护阀）**；当用户持有多个 Pro/Max 订阅时，快重置的闲置周额度无法被优先消纳，也不会在后台任务碰到 `100%` 时自动阻断付费 `Overage / Credits`。
   - `byok-device/src/search.rs` 已实现 8 家第三方 HTTP Search API 与密钥槽隔离，但尚未把 `codex`（`@search` 直连后端与 `luna`）、`claude`（`haiku`）、`agy/google`（`gemini-helium` 独立无工具子调用）统一抽象成面向全部 Runtime 的搜索路由，也缺少多 API `Mix` 并发交错去重和 Tavily `/usage` 额度预检。
4. **长期会话与分层记忆不够扎实**：
   - `crates/byok-bot-collaboration/src/content.rs:33-36` 在 `Plan::Fresh`（换号、`session_lost`、`ClearContext` 或换段）时仅携带最近 `HISTORY_TURNS = 12`（上限 `40 KiB`），缺少跨会话存活的结构化工作状态账本（`WorkingState`）。
   - 现有 `crates/byok-bot-collaboration/src/dream.rs` 以整段提示词单轮重写 `MEMORY.md`，缺少作用域隔离、原始时间锚点、无向量词法回退、自动化回合防污染，以及零 Token 优先、可干跑可回滚的三层睡眠整理。

### 目标与设计前提

- **以「单一总管」守住用户心智**：多 Bot 分工协作留在幕后，用户默认只面对一个了解全局的 Always-On 总管和干净的 Unified Outbox。
- **极致节省协调损耗**：把花在互相问进度、轮询、丢 Prompt Cache、传话转述和空转定时任务上的额度压到接近 0。
- **最大程度利用用户花不完的订阅资源**：以用户各订阅的周/月余额与 `resetsAt` 为主轴，将省下来与临近重置的沉没算力自动转化为独立交叉验收（Verifier）、并行方案比选、BBS 托管事项推进和夜间记忆整理。
- **守住既有硬边界**：不修改 wire v9、不把 BBS/Topic/品牌塞进 SDK、不建双权威消息正文表、不破坏 `wasm32-unknown-unknown` 编译目标与 `I1–I12`。

---

## 2. 决定一：总体拓扑——「1 个 Always-On 总管 + N 个专业分管家 + BBS 共享态势黑板」

```text
 Desktop          Mobile          Web           IM
    │                │             │             │
    └────────────────┴──────┬──────┴─────────────┘
                            ▼
                      Unified Inbox
                  (去重 / 权限 / 准入)
                ┌───────────┴───────────┐
      默认入口  │                       │  专家直通车(1v1 / 单点@)
                ▼                       ▼
         ┌─────────────┐        ┌───────────────────┐
         │ 总管 Bot     │        │ Unified Outbox    │
         │ (Always-On) │───────►│  (薄注意力索引)    │
         └──────┬──────┘ 汇报   │ L0 静默 / L1 可见  │
                │ 派单/退回      │ L2 打断 -> 投递   │
       Host 零Token差量投影      └─────────▲─────────┘
       + 本地 bbs_inspect                  │ 结构化 Card/Question/
                │                          │ ToolGate/Failed 直挂
                ▼                          │
 ┌─────────────────────────────────────────┴─────────────────┐
 │                 BBS 共享态势黑板 (Topics)                  │
 │  • 机读态势头: high_water_seq / status / status_note / 决策│
 │  • 证据与交付流: 原始回复 / 产物引用 / Verifier 核验记录    │
 └────────▲──────────────────▲──────────────────▲────────────┘
          │ L1 交卷/证据      │ L1 交卷/证据      │ 只读核验
   ┌──────┴──────┐    ┌──────┴──────┐    ┌──────┴──────┐
   │ 研究分管家   │    │ 代码分管家   │    │ 弹性 Verifier│
   │ main+Threads│    │ main+Threads│    │ (盈余异构账号)│
   └─────────────┘    └─────────────┘    └─────────────┘
          ▲                  ▲                  ▲
 ═════════╧══════════════════╧══════════════════╧═════════════
  [byok-device / Host 共享底座]
   1. 订阅周配速路由 (Magpie Pace/PaceDrain + 响应头实时记账 + CapacityBrief)
   2. 统一搜索路由 (@search 直搜 -> 初级模型周盈余代搜 -> 自定义 API 池 Mix)
   3. 分层记忆系统 (WorkingState + 定时发布摘要 + 双路召回 + 三层 Sleep 整理)
```

### 2.1 角色契约

- **总管（Chief Bot）**：
  - 唯一默认对人汇报、跨事项协调和全局态势问答入口。
  - **不垄断专业工具与领域记忆**：专业 MCP、专属技能和项目执行留在各分管家，避免总管提示词膨胀和工具污染。
  - **持有引用而非副本**（吸纳 Alma `Lead` 设计）：每个 BBS Topic 维护单调序号 `high_water_seq`，总管维护已读水位 `chief_observed_seq`。Host 在唤醒总管前以 **0 模型调用**确定性拼装每个变更 Topic 的百字级机读态势头（约 `100 Token/Topic`）：
    - Topic 标题、显式持久化的 `leadBotId` 与归档状态；
    - 参与分管家的 `Thread::status`（`working / waiting / needs_you / ready_for_review / failed`）；
    - 每轮结局自带的 120 字 `status_note`（`crates/byok-bot-collaboration/src/content/schema.rs:84`）；
    - 已拍板的决策记录（`topic_decisions`）、改动文件列表与受影响 provider 配额异常。
  - 差量摘要严格追加在当轮 User Message 末尾，系统提示与工具 Schema 段内冻结，守住 [docs/spec.md](../spec.md) I12 前缀缓存。
  - 总管挂载本地只读 Host 工具 `bbs_inspect` / `bbs_search`（直读本地存储，0 分管家回合开销），按引用按需拉取原文或产物片段。
  - **硬约束**：总管在 BBS 发 `@分管家` **仅限立项派单、追单改向或验收退回重修**，严禁发消息轮询“进度如何”。
- **分管家（Specialist Bots）**：
  - 拥有独立身份、工作目录、专属 MCP/Skills 与独立记忆目录；
  - 在 BBS 协作中只向黑板交付阶段结果与一手证据（L1），不各自向用户推送常规答复。

### 2.2 三类总管唤醒脉冲（前置零模型门禁）

Always-On 不是后台死循环调模型，而是由 Host 按三类事件经零模型门禁按需唤醒：

| 唤醒场景 | 零模型门禁条件 | 本轮末尾追加输入 | 对人输出（经 Outbox） |
| --- | --- | --- | --- |
| **用户主动找总管** | 收到用户消息 | 用户原话 + 自 `chief_observed_seq` 以来的全量 BBS 差量头 + `CapacityBrief` | 当轮直答全局态势，或开帖 `@分管家` 派单 |
| **事项收敛 / 不可恢复异常** | 多管家 Topic 全员 settled（含 Verifier 核验完成），或出现换号后仍不可恢复的 `Failed`（带 10s 合批防抖） | 该 Topic 各分管家结论、关键分歧、证据引用与 Verifier 结论 | 验收通过产出 1 条终态汇报（L2/L1）；未通过且处于 G3 盈余档则 L0 静默退回 `leadBotId` 重修（最多 1 轮） |
| **定时巡检脉冲**（升级 `conflict-check`） | 到巡检/简报点，**且** `high_water_seq > chief_observed_seq` 或有到期托管任务（无增量直接 0 Token 跳过） | 活跃 Topic 差量 + 滞留未决卡片 + 各订阅池脱敏 `CapacityBrief` | 跨帖冲突预警（L2）；常规进展压为晨/晚简报（L1/L2）；处于 G3 档时静默调度托管事项或 Sleep 整理（L0） |

每次唤醒完成后推进 `chief_observed_seq`；总管回合失败或取消时不推进水位，避免漏看差量。

### 2.3 五条省算力铁律

1. **会话账号粘性保 Prompt Cache**：同一活跃会话（尤其是总管 `main`）不跨轮次乱跳账号；负载均衡只发生在**新开子 `Thread`、独立只读 `Verifier` 和自然换段点**（冷启动天然不破热缓存）。
2. **按复杂度走最短路径**：
   - **0 轮**：无差量心跳、状态投影、额度检查、卡片状态流转，纯代码短路；
   - **1 轮**：轻量问答由总管直答；用户 1v1 私聊专家或单点明确专家的小活直达该分管家，免绕总管复述；
   - **2 轮**：单管家拆并行子 `Thread`，复用 `REPORT_MS = 3_000`（`crates/byok-bot-collaboration/src/rules/report.rs:17`）合批回报 1 次；
   - **多管家 BBS + 总管收口**：仅在跨专业复杂任务或 G3 盈余提质时展开。
3. **黑板“摘要推、原文拉”**：只推百字级态势差量，原文与长产物留本地 SQLite 按 `bbs_inspect` 按需拉取，杜绝长文反复喂入总管上下文。
4. **结构化阻塞卡直通 Outbox**：分管家的 `Card`、`Question` 和 `ToolGate` 审批直挂 Outbox 待办（标明来源 Bot 与 Topic），用户批复直达原线程并写入 `topic_decisions`；总管下一轮读黑板自然获知决策，0 转述轮次。
5. **结案即卸载上下文**：Topic 结案归档后原文留冷存储，总管下次换段立即丢弃该 Topic 过程差量，仅在 `WorkingState` 账本留一行 `TopicId + 结论锚点`。

---

## 3. 决定二：Unified Outbox、三级注意力门控与跨端消费闭环

### 3.1 薄注意力事件索引（禁止建立第二份消息正文表）

为遵守单权威原则（避免与 `TurnEnd` / `CardEnd` / `QuestionEnd` 形成双权威），Unified Outbox 物理上是一张**只存游标与引用的薄索引**：

- **L0 静默**：Worker 启动/普通进度、工具执行、内部自检、无异常巡检、退回返修过程。**不写入 Outbox**，现有 `Turn` / `Receipt` / 审计记录天然就是 L0。
- **L1 可见**：分管家写入 BBS 的阶段产物、普通任务完成、常规简报。写入会话/BBS 并生成 L1 索引项，界面可见但不主动响铃。
- **L2 打断**：待批 `Card`、待答 `Question`、可交互 `ToolGate` 审批、不可恢复 `Failed / Blocked`、跨帖冲突预警、总管核验完毕的重要交付。触发主动推送与角标。

逻辑记录结构：

```text
OutboxEntry {
  seq: u64,                     // 单调递增游标，驱动断线补齐
  level: L1 | L2,
  subject: Turn(TurnId) | Card(CardId) | Question(QuestionId)
         | Approval(AttemptId, ApprovalId) | TopicSummary(TopicId, Revision),
  source_bot: BotId,
  state: Open | Seen | Resolved | Superseded,
  created_at: u64,
  updated_at: u64,
}
```

正文、选项和业务终态一律回查 `subject` 指向的权威行。客户端（桌面、移动、Web、IM）全部按 `seq` 游标拉取增量并上报本地焦点状态，**彻底下线渲染进程内存态 `asksSeen` / `finishedSeen` 轮询 diff 推送逻辑**。

### 3.2 SDK 与 BBS 解耦原语：`Audience`

不把 Group / Topic 概念引入 `byok-bot-collaboration`（保护 [ADR-0006](0006-sdk-and-product-boundary.md)、[ADR-0008](0008-bot-collaboration-crate.md) 与 `wasm = true`），改为在入站回合上增加正交的受众策略：

```rust
pub enum Audience {
    /// 用户直接对话或总管终态汇报：main 正常答复进入对人输出。
    DirectOwner,
    /// 由产品 Host（如 BBS）协调扇出的分管家回合：
    /// main 常规文本降为 L1（仅留痕不推送），Card/Question/Failed/Blocked 仍穿透为 L2。
    Coordinated,
}
```

同时修补现有 `crates/byok-bot-collaboration/src/rules/channel.rs:177-239` 与 `views.rs:94-96` 的口径差异：将 `Waits` 从 `{ Question, Card }` 扩展为包含不可恢复的 `{ Failed, Blocked }`（额度耗尽换号成功时不触发 `NeedsYou`，仅在全池耗尽或不可恢复失败时穿透为 L2）。

### 3.3 三层定级权分离

| 层次 | 权威归属 | 决策内容 |
| --- | --- | --- |
| **协议硬事实** | `byok-bot-collaboration::rules` | Worker 进展固定 L0；待批 `Card`、待答 `Question`、不可恢复 `Failed / Blocked` 固定 L2；命中长期免确认 `Rule` 自动降级；`Audience::Coordinated` 抑制常规 `Answer` 主动推送 |
| **回合语义价值** | `bot-turn-outcome` 结构化字段 | `Lane::Foreground` 默认直达；`Lane::Background`（`Routine`、`Trigger`、巡检）必须显式声明 `attention: silent | record | notify`，消除定时任务“无异常也推送”的噪音 |
| **终端打扰控制** | 产品 Host 投递器 | 免打扰时段、本机窗口焦点抑制、输入期简报合并、非紧急 L1/L2 汇总整点 Digest。**只决定终端此刻是否响铃，不改写事件本身的 L1/L2 等级** |

### 3.4 已投递 / 已读 / 已处理分离与同事务撤回

严格区分三个正交事实：**已投递（Delivery）**、**已读（`ViewThread` / `Seen`）**、**已处理（`CardEnd` / `QuestionEnd` / `ReviewThread` / `Resolved`）**，三者互不替代。

- `CardEnd`、`QuestionEnd`、`ReviewThread` 以及 `ToolGate` 裁决提交时，遵循 [docs/spec.md](../spec.md) I4 在**同一个 `RunStore` 事务**内将关联且处于 `pending / staged` 的 `Delivery` 与 `OutboxEntry` 标记为 `Superseded`，杜绝用户在手机批准后桌面或 IM 仍继续提醒。
- `crates/byok-bot-collaboration/src/channel.rs` 的 `Channel` trait 增加可选能力方法（默认返回不支持）：`retract(delivery)` 与 `update(delivery, state)`，用于支持撤回/更新卡片的 IM 平台实现“跨端收起”。

---

## 4. 决定三：订阅周配速算力路由引擎

将路由器从被动选号器升级为**向上给总管报算力档位、向下按周余额斜率泄洪**的主动调度内核。配额采集与核心排序逻辑直接移植 Magpie（`yetone/magpie` 的 `internal/provider/{planquota.go,window_pace.go,cap_pace.go,claude_limits.go,codex_limits.go}` 与 `internal/routes/strategies.go`），不另行发明一套重复规则。

### 4.1 主轴：周/月余额（`Span >= 24h`）+ 5h 限速保护阀

1. **核心配速指标**：
   - 每个周期窗口计算进度差 $\text{PaceDelta} = \text{Used}\% - \text{Elapsed}\%$ 与待消纳密度：
     $$\text{Pace}(a) = \frac{\text{Remaining}_{\text{budget}}\%}{\max(\Delta t_{\text{hours}},\; \epsilon)}$$
   - **10% 带宽分桶**（`p >= 0.9 * top` 归入同桶）：同桶内保持既有顺序，防止两个账号配速交替时频繁换号击穿 Prompt Cache。
2. **`Pace` 与 `PaceDrain` 双策略**：
   - **总管 `main`**：固定粘在最稳热缓存账号上，仅在账号耗尽、失效或自然换段点切换；
   - **新开子 `Thread` 与弹性 `Verifier`**：采用 **`PaceDrain`**——选中当前 `Pace` 最高（最临近重置、周余额剩得最多）的账号后粘住运行直到耗尽、限速或进入休息，再重新选号。
3. **`WeekLow` 特判（5h 与 7d 严格区分）**：
   - `5h` 等短窗口（`Span < 24h`）是**限速保护阀**：用量 `>= 90%`（`LowShare`）时 `seatTier` 降为 `1`，退居二线让路给其他账号/Provider，避免用户在某个重度 Coding 任务上撞 5h 墙；
   - `7d / 30d` 等预算窗口（`Span >= 24h`）是**限量主轴**：若 `5h` 仍有余量而仅周窗口 `>= 90%`（`WeekLow == true`），`seatTier` **保持 `0` 继续优先消耗**，避免重置前最后 10% 周余额白白作废。
4. **三段防抖与滑动窗口识别**（移植 `cap_pace.go`）：
   - `paceRoom = 5%`：窗口刚开始使用不足 5% 时不触发节奏限流；
   - `paceStep = 2%`：滞回步长，一旦因超前被挂起，须等时间线超过已用比例 2 个百分点才放行，防高频抖动；
   - `paceLast = 2%`：窗口最后 2% 时间（7 天窗口最后 `3h22m`，30 天窗口最后 `14h24m`）解除节奏保留，全力冲刺消纳剩余额度；
   - `Rolls` 检测：连续两次观测到重置时间随当前时刻等幅顺移，自动判定为滑动窗口，不套用固定周期进度线。

### 4.2 零轮询实时捎带记账、多方案采集与超额付费硬护栏

- **响应头/事件实时捎带**（零额外请求）：
  - Claude 回复从 `rate_limit_event`（`anthropic-ratelimit-unified-*`）实时更新 `five_hour`、`seven_day`、`seven_day_opus`、`seven_day_sonnet` 及 `isUsingOverage`；
  - Codex 回复从 `x-codex-primary/secondary-*`、`codex.rate_limits` 与 `x-codex-credits-*` 实时更新窗口和付费 Credits 状态。
- **多订阅与 Token Plan 采集**（移植 `planquota.go`、`window_holds.go`）：
  - 覆盖 Agy/Google `PoolWindow` 共享池归属映射，以及 GLM/Z.ai Coding Plan（含加油包）、Kimi Code、MiniMax Token Plan、OpenCode Go、Command Code、Volcengine Ark、腾讯云、小米 MiMo 等套餐接口；
  - 保留 `byok-device` 单向降频巡检作为兜底（无活跃使用或响应头已新鲜覆盖的账号跳过轮询）。
- **付费超额硬护栏（无例外）**：
  - 检测到 `isUsingOverage == true` 或套餐窗口 `100%` 进入付费 `Credits` 后，**一切 `Lane::Background` 弹性任务（Verifier、托管推进、`Dream`/Sleep）立即换号或挂起至 `resetsAt` 自动续跑，严禁越界消耗付费超额额度**。`Lane::Foreground` 仍遵循用户自己的账号设置。

### 4.3 向上赋能总管：脱敏 `CapacityBrief` 与三档自动挂挡

遵守 `ADR-066` 隐私规则（账号邮箱、原始凭据与内部 ID 永不进入模型上下文），路由器在总管当轮消息尾部投射约 `50 Token` 的脱敏算力态势牌 `CapacityBrief`，并自动挂入三档：

| 档位 | 触发条件 | 路由器底层行为 | 总管获授权的调度动作 |
| --- | --- | --- | --- |
| **G1 紧缺保底档** | 全池可用周期余额紧缺或短窗均 `>= 90%` | 拒绝弹性后台准入，挂起至 `resetsAt` 续跑；严保热缓存账号 | 走最短路径直答/单线程，不拆非必要子任务 |
| **G2 均衡常态档** | 消耗贴近日均线，无临近过期大额盈余 | 前台保粘性，新开 `Worker` 按 `PaceDrain` 分摊 | 常规多管家协同；仅置顶/高优事项申请 Verifier |
| **G3 盈余泄洪档** | 存在明显落后于时间线的周/月余额或闲置第二订阅（且短窗安全） | 放行弹性队列，优先派往 `Pace` 最高账号并禁止跨付费超额 | ① 自动派**异构盈余账号**跑独立只读 `Verifier` + 最多 1 轮 L0 静默返修；② 复杂任务并行多子线程比选；③ 闲时推进 BBS 托管事项并放开 Layer 3 记忆整理 |

---

## 5. 决定四：跨 Runtime 统一搜索工具路由

借鉴 Magpie 搜索网关（`internal/gateway/search*.go`、`codex_search.go`、`codeassist.go`、`side_effort.go`），在现有 `byok-device/src/search.rs`（8 家 HTTP Search API 与密钥槽隔离）基础上扩展统一搜索路由，通过本机 MCP 网关（与 `pi-runtime` Host RPC）向所有 Runtime 暴露同一个 `web_search` 与 `web_fetch` 契约。

### 5.1 工具契约

- `web_search`: `{ query, count?: 1..=20 (default 6), allowed_domains?: string[], blocked_domains?: string[], recency_days?: number }`，返回 `{ summary?, sources: [{ url, title, snippet, published_at, provenance }] }`。
- `web_fetch`: 按 URL 拉取公开页面正文（复用 `M4-8` 内网/回环 SSRF 阻断与重定向检查、字节截断）。
- 主模型自身已具备受控原生搜索且用户未开启全局接管时，维持现有 `SearchRoute::Native` 直连路径；否则进入下方统一三级路由。

### 5.2 三级路由优先级（支持 `SearchFirst`: `subscription_first` | `api_first`）

1. **P0 零 Token 订阅直搜（`codex @search`）**：
   - 当设备存在可用且未在搜索冷却中的 Codex/ChatGPT 订阅账号时，首选 `POST <CodexBase>/alpha/search`（`codexSearchModel = "@search"`）。
   - 支持原生 `domains / blocked_domains / recency / search_context_size / image_query`，响应约 2 秒且**不经模型推理、不消耗对话 Token 与 5h 窗口**（Magpie 实测参考：Plus 账号连续 151 次直搜几乎不消耗窗口，而走 `luna` 模型搜 51 次约耗 1% 窗口且耗时 7–15 秒）。
2. **P1 初级模型周盈余代搜（`claude / agy / codex`）**：
   - 仅从已启用且有周期余量的账号中按 `smallWords` 词表筛选小模型：`haiku`、`helium`、`luna`、`flash`、`mini`（匹配前先剥离 `"gemini"` 子串，防止把 Gemini Pro 误判为小模型；排除 `nano / lite / image / audio / tts / embed / codex-auto-review`）。若某账号仅开启了旗舰模型（`large == true`），经 `choreFlagshipRank` 排到全部小模型之后。
   - **各体系适配规则**：
     - **Claude（`haiku`）**：走 Messages `web_search_20250305`（`max_uses: 3`），剥离厂商私有 `encrypted_content`，提取标题、URL 与引用摘要；
     - **Agy / Google（`gemini-helium` / `flash`）**：Code Assist 与 AI Studio 拒绝同时携带 `googleSearch` 与普通 Function Calling（返回 `400`），因此强制拆为**无任何函数工具的单轮独立子请求**执行 `googleSearch`，提取 `GroundingChunks` 写回主工具结果。同时沿用 `AskedOnly` 合规约束：体系内自搜直接允许，跨第三方模型代搜须用户显式授权开启；
     - **Codex（`gpt-6-luna`）**：仅在 P0 `@search` 失败或用户显式指定模型时作为回退。
   - **思考档位决策**：
     - 常规 `web_search` 默认 **`none / low`**（系统提示词定位为纯事实检索器：只提取具体数字、日期、版本与 URL，不做建议推理）。默认开 `medium` 会白白拉高延迟，且部分模型会拒绝 `thinkingBudget`（如 `gemini-helium` 只认 `thinkingLevel`）或把输出配额耗在思考上导致空正文。
     - 仅在深度多跳调研或用户显式指定时启用 `medium`，同时按 `replyRoom` 自动上调 `max_tokens`（加思考预算），并对“思考耗尽无正文”的模型做进程内降级熔断（`SideRoomSpent`）。
   - **防幻觉硬校验与限流物理隔离**：
     - 代搜回复若未携带真实服务端搜索工具调用块（如 `server_tool_use` / `web_search_call` / `GroundingChunks`），一律判定 `errNotSearched` fail-closed 并切下一个搜索源，绝不把模型记忆脑补当作搜索结果；
     - 搜索请求遭遇 429/鉴权失败时，只写入独立的 **`SearchRest` 冷却表**（按 `(provider, key_hash)` 或 `(runtime, account_id)` 隔离），**绝不连坐封禁该账号正常的编码/对话路由**。
3. **P2 自定义 HTTP Search API 池**：
   - 复用 `byok-device/src/search.rs` 已有 8 家适配器（`tavily / exa / firecrawl / parallel / perplexity / tinyfish / brave / searxng`）与 `KeyStore` 原子密钥槽（严守 [docs/spec.md](../spec.md) I9，禁重定向泄露 Key，禁进日志）。
   - 对照 Magpie 补齐三项能力：① **Tavily `GET /usage` 额度预检**（区分 Key 限额、Plan 共享限额与 PayGo 余额，用尽自动垫底）；② **多 Key 轮转与分级冷却**（`401/403` 10 分钟、`402/432/433` 1 小时、`429` 按 `Retry-After` 限定在 `30s..=10m`，`408/502/503/504` 短重试）；③ **`Mix` 并发交错合并**（勾选多个 API 时并发检索，按排名交错并按规范化 URL 去重）。

---

## 6. 决定五：融合 Alma 的四层记忆与工作状态系统（深化 M4-3 / M4-4）

吸收 Alma（`yetone/alma` `server-go/internal/bots/memory.go`、`server-go/internal/memories/sleep.go`、`electron/memory-chronology.ts`、`postmortem/225` & `474`）与 Magpie（`docs/subsystems/memory.md`）中经过真实故障验证的设计，将记忆与长期会话拆成四层：

### 6.1 第一层：`WorkingState`（在途工作状态账本 + 换段交接头）

- **归属**：`byok-bot-collaboration`，按线程/主对话行存储（`wasm = true`）。
- **内容**：结构化记录当前在途的「用户纠正、硬约束、待答缺口、活跃 Topic/任务引用锚点」。
- **零额外轮次更新**：作为 `bot-turn-outcome` Schema 中的可选增量字段，由主对话/线程在正常回答结束时顺手提交更新，不另起后台总结调用。
- **用途**：在 `Plan::Fresh`（换号、`session_lost`、`ClearContext` 或主动换段）时与最近历史一起作为固定交接头注入，解决 12 轮历史截断导致长期约束丢失的问题，也解开多账号的会话粘性锁死。

### 6.2 第二层：Bot 专属文件记忆、三级作用域与定时发布摘要（守住 I12）

- **Bot 专属文件目录**（对齐 Alma `bots/memory.go`）：每 Bot 独立目录下维护 `MEMORY.md`（长期要点与索引）、`memory/YYYY-MM-DD.md`（每日笔记）和 `people/<name>.md`（人物档案，群聊/协作中比向量检索更可靠）。强鉴权约束：任一 Bot 只允许写入自身专属记忆，禁止越权改写他 Bot 记忆。
- **颗粒化三级作用域**：
  - `global`：用户画像、偏好、通用工作原则，总管与全部分管家共享；
  - `project:<repo_key>`：按 git remote 标识仓库（多 worktree 共享），显式礼让仓内 `AGENTS.md` / `CLAUDE.md`——冲突时以仓内文件为准并提示记忆过期；
  - `bot:<bot_id>`：该分管家的领域专属知识，隔离防串味。
- **定时发布摘要（Published Digest，守住 I12）**：
  - 新保存的记忆立即可通过记忆工具实时检索；
  - 但注入系统/指令前缀的预算制摘要（总上限 `8000` 字符，按 `pinned > kind 优先级 > 30 天半衰期强化强度 Strength` 整条装箱，超预算整条省略绝不腰斩）**仅在每日发布点或用户手动编辑时重新生成**，会话运行中途绝不改写前缀，保住厂商 Prompt Cache。

### 6.3 第三层：无向量不丢数据的双路召回、增量蒸馏与时间锚点铁律

直接吸收 Alma `postmortem/474` 与 `postmortem/225` 的生产教训：

1. **文本先行落库，缺 Embedding 永不静默丢数据**：
   - 记忆文本不依赖向量模型即可完整写入、编辑、删除与检索；
   - 默认提供**双路互补检索**：① 词法 + **CJK 双字（bigram）** 检索；② 会话/BBS 归档原文 `grep` + 分页精读（`--full` 分页协议，明确披露截断与未读页，严禁模型拿 80 字预览冒充全文）；
   - 配置本地量化 ONNX 或远端 Embedding 后，后台批量补算向量，并通过 **Reciprocal Rank Fusion（RRF）** 融合语义与词法结果；Embedding 失败或维度不匹配时自动降级词法并显式提示用户，绝不把失败吞成“已完成”。
2. **显式操作与后台蒸馏严格分离**：
   - 前台记忆工具只响应用户显式“记住 / 忘掉 / 更新”；
   - 隐式知识由静默后按游标运行的**后台增量蒸馏**提取（默认使用初级快模型；**严禁配置慢速推理模型**）。游标仅在蒸馏真正执行并落盘成功后推进，区分“无新内容”与“模型/配置缺失跳过”。
3. **防自动化污染、引句核验与二次确认**：
   - 来自 `Authority::Bot` 或 `Authority::Outside` 的回合在蒸馏输入中标为 `Operator`，严禁提炼为 `global` 用户画像或偏好；
   - 候选记忆必须携带逐字匹配的源文本 `quote`（防把助手指令当用户事实）；
   - 新增隐式记忆先进入 `candidate`（待审），经 **2 个不同对话**（`global` 需跨 **2 个不同项目**）再次由用户亲口提及后自动晋升 `active`；用户删除或否决的文本记入 `dismissed`（匹配时保留数字与反义词守卫，如“不上传”不匹配“上传”、“9090”不匹配“8080”）。
4. **原始时间锚点（`MemoryOriginAnchor`）**：
   - 每条时间敏感记忆强制记录源消息 `{ messageId, sentAt, timeZone }`；
   - 相对日期一律按原消息发送时刻与时区解析，分别存储发生日、计划截止日与实际完成日；“承诺/计划”不等同于“已完成”，“导入旧记录”不使其变为近期事件；
   - 同样措辞但来源时间锚点不同的两条记忆**不得自动判重**。

### 6.4 第四层：三层渐进式「睡眠整理（Sleep Consolidation）」（绑定 G3 档位）

取代现有 `dream.rs` 的单轮全量重写模式，按成本由低到高分三层执行，且仅在启用（按 `ADR-0012` 默认关闭，或由用户在 G3 盈余泄洪档授权开启）时触发：

| 层级 | 执行方式 | Token 成本 | 规则与安全边界 |
| --- | --- | --- | --- |
| **Layer 1** | 纯代码确定性规则 | **0** | 按 `(归一化文本, 时间锚点身份)` 精确去重；归档已过期且 `accessCount == 0` 的 `temporary` 记忆 |
| **Layer 2** | 向量剪枝聚类 | **0** | 若已有向量，用 4 段 Cauchy-Schwarz 后缀范数剪枝 + 并查集聚类（严格按 `bot_id` 与来源类别隔离，禁跨 Bot 混并）；仅对余弦 `>= 0.95` **且无需时间调解**（`!requiresTemporalMediation`）的近重复项直接归并 |
| **Layer 3** | 有界初级模型合成 | 仅按模糊簇计费 | 仅对余弦 `0.75 ~ 0.95`（或无向量时字词/SimHash 高相似）的模糊簇分批送入初级快模型判断合并或淘汰；**无候选簇时整晚 0 模型请求**；受 G3 档位与每晚请求上限约束 |

- **可逆与护栏**：
  - 用户手写或 `pinned` 的记忆（`Fixed`）永不被模型自动改写或淘汰；
  - 所有被合并/淘汰记录同事务移入 `memory_archive`（保留 30 天，记录 `archived_reason` 与 `merged_into`），支持 **`Preview` 干跑预览**与一键 **`Undo` 回滚**；
  - 被高频召回（例如 `>= 5` 次）的 `procedure` 记忆可向用户建议提炼为技能包 `SKILL.md` 并归档原记忆。

---

## 7. 模块归属与 `architecture.toml` / `wasm` 边界核对

无需新增 crate，完全落在现有 10 个 crate 拓扑与产品层分界之内：

| 归属层 | `wasm` | 本方案承接职责 | 依赖约束核对 |
| --- | --- | --- | --- |
| `byok-kernel` | 是 | 维持现有 Run/Attempt/ToolGate 状态机；不引入 Bot/搜索/记忆概念 | 无变化 |
| `byok-wire` | 是 | **不修改 wire v9**；后续如跨设备暴露新能力须另立 wire 修订 | 无变化 |
| `byok-store` | 是 | 复用 `extension_rows` 与 `RunStore` 事务（`I4`），承载薄 Outbox 索引、`WorkingState` 与记忆表/索引行 | 不认识聚合业务语义 |
| `byok-bot-collaboration` | 是 | `Audience::{DirectOwner, Coordinated}`；补齐 `Waits` 对不可恢复 `Failed / Blocked` 覆盖；`bot-turn-outcome` 增加 `attention` 与增量 `WorkingState`；`CardEnd / QuestionEnd / ReviewThread` 同事务 `Superseded` 关联未发 `Delivery`；`Channel` 可选 `retract / update`；`CapacityBrief` 投影口与 `dream` 三层抽象入口 | 仅依赖 `byok-host / byok-store / byok-kernel / byok-wire`，无 I/O |
| `byok-runtime` | 否 | 统一搜索请求/响应与 `SearchRest` 错误类型、`CapacityBrief` / 配额窗口数据投影（不含运行时名分支） | 无变化 |
| `byok-worker` | 否 | 响应头/事件实时配额提取（通过 `Descriptor` 声明能力，禁按 runtime 名字硬分支）；`googleSearch` 无函数工具独立子调用执行；`@search` / 初级模型代搜适配；`pi-runtime` 内置 0.6E/0.95E 软硬压缩 | 仍为唯一接触 `oar` / `pi-runtime` 的 crate |
| `byok-device` | 否 | 多账号配额表与 Magpie `Pace / PaceDrain` 选号引擎、`WeekLow` 与 `Overage / Credits` 护栏；扩展 `search.rs`（`@search` / 初级代搜 / `SearchRest` / `Mix` / Tavily `/usage`）；本机 MCP 暴露统一 `web_search / web_fetch` 与记忆工具；本地/远端 Embedding 队列 | 秘密继续全归 `KeyStore`（`I9`） |
| 产品 Host（`boki` / `aiphabee`） | — | 总管 `Chief Bot` 角色与 BBS Topic 共享黑板（`high_water_seq / chief_observed_seq / leadBotId`）；零 Token 态势差量拼装与本地 `bbs_inspect / bbs_search`；Unified Outbox 消费端、终端免打扰/焦点抑制/Digest；跨端游标同步；下线渲染层内存 diff 推送 | 符合 ADR-0006 群组与 UI 归产品 |

---

## 8. 分阶段实施路线图

按依赖关系拆分为四个可独立交付、可独立验证的阶段，每阶段单独拆 PR（并同步带回 TS 版 `byok-sdk`，遵守 [ADR-0094](https://github.com/aimpact-inc/byok-sdk/blob/main/docs/adr/ADR-0094-align-with-rust.md)）：

| 阶段 | 工作包范围 | 关键验收标准 |
| --- | --- | --- |
| **Phase 1：收口对人出口** | `Audience::{DirectOwner, Coordinated}`；`Waits` 补齐 `Failed / Blocked`；`bot-turn-outcome` `attention` 字段；`CardEnd / QuestionEnd / ReviewThread` 同事务 `Superseded`；Host 薄 Outbox `seq` 索引；下线客户端内存 diff 推送 | 并发 3 Bot `Coordinated` 回合仅产生 L1 留痕不发 3 条主动推送；任一 `Card / Failed` 穿透 L2；已处理审批同事务作废待发提醒；关窗/首读/重连按 `seq` 不漏不重 |
| **Phase 2：总管与黑板协同** | `Chief Bot` + Topic 持久化 `high_water_seq / chief_observed_seq / leadBotId`；零 Token 差量拼装与 `bbs_inspect / bbs_search`；合并升级 `conflict-check` 与 `synthesis`（含 1 轮有界退回）；`WorkingState` 账本与换段交接头 | 无增量巡检 0 模型调用；用户问全局态势总管当轮直答且 0 次 `@分管家` 问询；`Plan::Fresh` 换号/重开保留 `WorkingState` 约束；`I12` 前缀在会话内逐字节不变 |
| **Phase 3：订阅周配速与统一搜索路由** | 移植 Magpie `Pace / PaceDrain`、`WeekLow`、`cap_pace` 三段防抖、`planquota.go` 与响应头实时记账；`CapacityBrief` 三档联动与 `Overage / Credits` 硬护栏；`byok-device::search` 统一 `@search` / `haiku / helium / luna` 代搜（含 `googleSearch` 隔离与 `SearchRest`）/ API 池 `Mix` 与 Tavily `/usage` | 周余量临近重置账号优先被 `PaceDrain` 消纳；5h `>= 90%` 自动退让而仅 7d `>= 90%` 继续消耗；后台任务碰到 `Overage / Credits` 硬停不扣费；`@search` 零模型 Token 完成检索；无服务端搜索块 fail-closed；搜索 429 不封禁对话路由 |
| **Phase 4：Alma 分层记忆与 Sleep 整理** | Bot 文件记忆目录与三级作用域；定时发布摘要；无向量词法/CJK 双字 + 原文分页 `grep` 双路召回；`MemoryOriginAnchor` 与防自动化 `Operator` 隔离的增量蒸馏；三层可干跑/可回滚 Sleep Consolidation | 无 Embedding 时记忆正常保存与词法召回且界面明示降级；`Authority::Outside` 无法污染 `global` 画像；同文异时不去重；无相似簇整晚 0 模型请求；Layer 1/2/3 可 `Preview` 与 `Undo` 恢复 |

---

## 9. 没有选

- **退化为单 Bot 单主对话（完全照搬 MiniMax Bunny）**：丧失多专业 Bot 隔离、独立记忆/工具与跨 Runtime 并行协作优势。
- **建立保存完整正文的物理 Unified Outbox 大表**：与 `TurnEnd` / `CardEnd` / `QuestionEnd` 形成双权威和状态漂移。
- **把 BBS Group / Topic 塞进 `byok-bot-collaboration`**：违反 [ADR-0006](0006-sdk-and-product-boundary.md) 与 [ADR-0008](0008-bot-collaboration-crate.md)，污染不需要群组的下游（如 Salesko）。
- **总管通过私信或 `@分管家` 轮询进度**：浪费额度与串行延迟，违背共享黑板原则。
- **初级模型代搜默认开启 `medium` 思考**：徒增延迟、成本及 `max_tokens` 耗尽空回复风险；检索层只做忠实提取。
- **在缺少 Embedding 时跳过记忆写入，或沿用单轮全量窗口重写 `MEMORY.md`**：前者重演 Alma `postmortem/474` 静默丢数据事故，后者浪费额度、容易丢时间锚点且不可逆。
- **将 `0.6E / 0.95E` 窗口级后台软硬压缩放进 `byok-bot-collaboration`**：外部 CLI（Claude Code / Codex）上下文窗口由 CLI 黑盒自管；窗口级异步压缩仅适用于内置 `pi-runtime`（`byok-worker`），跨 Runtime 的长期连续性由 `WorkingState` 交接头保障。

---

## 10. 代价与限制

- **实施跨度**：横跨 `byok-bot-collaboration`、`byok-worker`、`byok-device` 与产品 Host，需严格按 Phase 1–4 拆 PR 推进，每步补齐穷举测试与真实进程验证，不在单一 PR 里混改。
- **外部 API 变动敏感度**：`codex /alpha/search`、`claude rate_limit_event`、Agy Code Assist `googleSearch` 与各家套餐用量接口依赖上游私有/非冻结契约，需与 Magpie 一样保持 fail-closed 降级与未知字段宽容（读不到报未知，绝不伪造 0%）。
- **跨设备同步范围**：Phase 1 的薄 Outbox `seq` 与同事务 `Superseded` 率先解决单机 Host + 本地多端/IM 一致性；多台 Host 之间跨网络推送仍受 P4/P5 远程通道边界约束，不在本 ADR 扩展中继服务。
- **G3 弹性任务延迟**：虽然 `Verifier` 与静默返修能用闲置周额度换取一次交付质量，但多 Bot 复杂话题的终态汇报会多出 1 轮核验延迟；通过 L1 即时落盘一手证据缓解“黑箱等待感”。
- **TS 版对齐成本**：依据 [ADR-0094](https://github.com/aimpact-inc/byok-sdk/blob/main/docs/adr/ADR-0094-align-with-rust.md)，本 ADR 批准后涉及 `byok-bot-collaboration`、`providers` 与 `search` 的公开契约须在 Rust 版验证冻结后同步带回 `byok-sdk`。
