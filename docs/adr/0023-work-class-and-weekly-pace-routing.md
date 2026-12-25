# ADR-0023 `WorkClass`、五元准入与订阅周配速路由

状态：提案（对应 [ADR-0020](0020-chief-outbox-routing-and-memory.md) 的工作包 `P6`，**硬前置依赖 `M4-13` / `P5` 多账号执行**，待 owner 批准后实施）。

遵守 [docs/spec.md](../spec.md) `I1–I12`、[architecture.toml](../../architecture.toml) 依赖方向与 [ADR-0004](0004-runtime-contract-and-worker.md)、[ADR-0008](0008-bot-collaboration-crate.md)、[ADR-0020](0020-chief-outbox-routing-and-memory.md) 以及 `byok-sdk/docs/adr/ADR-0066-multiple-accounts-per-runtime.md`。

## 1. 问题与背景

多订阅与多包月 API 套餐用户普遍同时持有多个按周/月重置的账号，但当前代码存在三项障碍，无法直接实施安全的多账号弹性调度：

1. **底层多账号尚未落地**：`crates/byok-device/src/runtimes.rs:329-331` 当前直接拒绝 `target.account.is_some()`，且 `runtimes.rs:458` 固定上报 `accounts: None`。在 `M4-13` 完成隔离配置目录与真实账号切换之前，任何跨账号路由都无底层支撑。
2. **`Lane::Background` 语义混杂，不能表达弹性任务**：`crates/byok-bot-collaboration/src/rules/thread.rs:138-143` 仅定义了 `Lane::{Foreground, Background}`；`crates/byok-bot-collaboration/src/rules/deed.rs:254`（`Deed::Open`）、`deed.rs:268`（`Deed::Message`）与 `deed.rs:298`（`Deed::Forward`）把主对话派发的必要子任务全部标为 `Lane::Background`，而 `crates/byok-bot-collaboration/src/rules/report.rs:169` 回报主线程时又切回 `Lane::Foreground`。若直接用 `Lane::Background` 判断能否挂起或限流，会误杀用户正等待结果的必要子任务。
3. **缺少调用前的零额外费用硬门控**：部分订阅或套餐在额度越界后会自动进入按量超额计费。响应头里的超额标记只在**事后**到达，无法阻止跨界的第一笔请求产生费用。

## 2. 前置依赖（`M4-13` / `P5`）

本 ADR 仅在满足以下 `M4-13` 验收条件后进入实施：

1. `byok-device` 托管各 CLI 的隔离配置目录（`CODEX_HOME`、`CLAUDE_CONFIG_DIR`）与多 API/Plan Profile，去掉 `runtimes.rs:329` 对 `target.account` 的无条件拒绝并上报真实 `accounts`。
2. `byok-device` 按账号提供带时间戳与新鲜度的只读额度快照（`AccountCapacitySnapshot`），OAuth Token 字节始终不出 `byok-worker`（`I9`、`ADR-0066 D8.1`）。
3. 现有 `Thread.account: Option<Account>`（`crates/byok-bot-collaboration/src/rules/thread.rs:45`）继续作为会话粘性载体工作。

## 3. 硬边界

1. **绝不复用 `Lane::Background` 表达弹性调度**：`Lane` 继续只决定调度队列先后顺序；任务弹性与可挂起性由正交枚举 `WorkClass` 决定。
2. **SDK 不硬编码厂商名、型号或套餐换算公式**：遵守 `AGENTS.md` 第 4 条与 [ADR-0020](0020-chief-outbox-routing-and-memory.md) §6。周期长度、权重公式、安全边际与冷却阈值全部放在设备配置（`PaceConfig`），不写入 SDK 代码分支或常量。
3. **余额不能扩权**：周/月余量充足只影响**已授权**任务的通道选择与优先级配速，**绝不能**自动扩大任务范围、越权启动未授权子任务，或自动打开默认关闭的 `Dream`（`crates/byok-bot-collaboration/src/rules/dream.rs:3`）。
4. **额度未知或临近边界时 fail-closed**：零额外费用约束必须在调用前成立，禁止“先试发一笔看响应头”。
5. **不破坏 `I12` 粘性缓存**：只要当前账号仍处于可用配速桶且未触发冷却/认证失败，活跃会话不得因微小余额波动频繁换号。
6. **不升级 `byok-store` `Format::version = 8` 与 `byok-wire` v9**：`WorkClass` 随协作层行字段持久化（或扩展 JSON 默认值迁移规则按 [AGENTS.md](../../AGENTS.md) 第 6 条单 major 推进）；`byok-kernel` 不引入 `WorkClass` 或套餐概念，保持 `wasm = true`。

## 4. 决定

### 4.1 正交枚举 `WorkClass` 与任务链继承规则

在 `crates/byok-bot-collaboration/src/rules/` 新增与 `Lane` 正交的 `WorkClass`（排序表达**重要性递增**）：

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkClass {
    /// 可延迟、可丢弃或等闲置周期再跑的后台工作（如可选预索引、非紧急整理）。
    Backlog,
    /// 例行维护回合（如用户显式开启的 Dream、定期记忆梳理）。
    Maintenance,
    /// 独立核验、交叉复查（如置顶 Topic 自动核验）。
    Verification,
    /// 用户当前直接请求及其必须完成的子任务。
    Required,
}
```

#### 任务链继承矩阵

| 入口 / 事件 | `WorkClass` 赋值规则 | 与 `Lane` 的关系 |
| --- | --- | --- |
| `Source::Owner`（用户发话） | 固定 `Required` | `Lane::Foreground` |
| `Deed::Open`（`deed.rs:254`） / `Deed::Message`（`deed.rs:268`） / `Deed::Forward`（`deed.rs:298`） | 默认继承父回合 `parent.work_class`；若调用显式传入候选级别，取 `min(parent.work_class, requested)`（**只允许降级，严禁子任务自我提权**） | 维持 `Lane::Background`（但若 `parent == Required`，其 `WorkClass` 仍为 `Required`，不会被弹性阀门误挂起） |
| `Deed::Continue`（同线程续跑） | 继承 `turn.work_class` | `Lane::Foreground` |
| `Source::Reports`（`report.rs:169`） | 沿用 `root.work_class`（确保 `Required` 根的汇总报告不被降级） | `Lane::Foreground` |
| `Source::Answer` / `Source::Action` | 继承被回答/批准的原回合 `work_class` | 维持原线程规则 |
| `Source::Dream`（用户显式开启的夜间整理） | 固定 `Maintenance` | `Lane::Background` |
| `Source::Event`（定时 Routine / 外部触发） | 由 Routine/调用方显式声明，缺省 `Maintenance`（不得缺省为 `Required`） | `Lane::Background` |
| 产品发起的独立置顶核验 | `Verification`（除非用户本轮显式点名要求复核） | 由产品传给 `Call` |

### 4.2 五元正交准入公式

一次尝试是否允许在候选账号上发起，必须同时满足五个彼此独立的布尔谓词：

```text
Admit(task, account) =
    Authorization(task)
  ∧ Necessity(task)
  ∧ RootBudget(task.root)
  ∧ Capacity(account)
  ∧ CostConstraint(task, account)
```

| 谓词 | 判断权威 | 数据来源 | 失败语义 |
| --- | --- | --- | --- |
| `Authorization` | `byok-bot-collaboration` / 产品 | `Authority`、用户显式开关（如 `Dream::enabled`）、允许的账号池 | 硬拒绝（`Refused`），不重试、不因余额放行 |
| `Necessity` | `byok-bot-collaboration` / 产品 | `WorkClass` 与任务状态（非取消、非已过期） | 跳过或归档，不发请求 |
| `RootBudget` | `byok-bot-collaboration` (`rules/budget.rs:15-56`) | `Root.spent` 与 `Limits { ms, tokens }` | 触发 `BlockKind::BudgetExhausted`（对接 ADR-0021 `L2`） |
| `Capacity` | `byok-device` | 账号可用态、冷却期、短窗口限速阀、周期剩余额度快照 | 换同桶/更优可用账号或延后排队（不误报永久失败） |
| `CostConstraint` | `byok-device`（前置硬门控） | `allow_overage` 策略 × 服务商超额计费状态 × 安全边际 | **Fail-closed 挂起**（`CostGateBlocked`），绝不冒险发送首笔可能超额的请求 |

依赖方向守卫：`byok-bot-collaboration` 不依赖 `byok-device`（`architecture.toml`）。`Authorization × Necessity × RootBudget` 在 `byok-bot-collaboration` 判定，`Capacity × CostConstraint` 在 `byok-device` 调用前强制复核（唯一真源），防止调度与执行之间出现 TOCTOU 竞争窗口。

### 4.3 零额外费用前置硬门控

对于所有**禁止额外费用**的调用——默认包括全部 `Verification`、`Maintenance`、`Backlog`，以及用户未显式开启 `allow_overage = true` 的 `Required`：

```rust
pub enum OverageBilling {
    /// 已通过服务商控制台/API 权威字段确认关闭超额按量计费。
    ConfirmedDisabled,
    /// 服务商可能对越界请求按量计费。
    Enabled,
    /// 未知或快照已过期。
    Unknown,
}

pub enum QuotaKnowledge {
    Known {
        cycle_remaining: f64,       // 归一化的周期剩余单位（与 estimated_cost 同量纲）
        cycle_reset_at: u64,
        observed_at: u64,
        max_age_ms: u64,
    },
    Unknown,
}
```

前置放行条件（满足其一才放行，否则 **fail-closed 挂起**）：

1. `overage == OverageBilling::ConfirmedDisabled` 且账号未处于硬停机/冷却态；**或**
2. `overage` 非 `ConfirmedDisabled`，**且** `quota` 为 `Known` 且未过期（`now - observed_at <= max_age_ms`），**且** `cycle_remaining >= estimated_request_cost + safety_margin(work_class)`。

硬约束：
- `safety_margin` 按设备配置设定（`Backlog > Maintenance > Verification > Required`），并随并发在途请求预扣（in-flight reservation），避免 N 个并发请求同时读到同一份剩余额度一起击穿边界。
- 一旦响应头出现超额/接近上限信号，立即刷新该账号状态为 `Exhausted` 或 `Unknown` 并中止后续准入；**但这只是事后止损，不能替代上述前置硬门控**。
- 当所有允许账号均被零额外费用门控拦截时，返回可区分的阻塞原因（`NoEligibleZeroFeeAccount`），不得静默退回按量 API 账户，也不得把 `allow_overage` 隐式翻转为 `true`。

### 4.4 `PaceDrain` 周/月配速主轴、短窗口限速阀与分桶粘性

设备调度器（`byok-device`）对通过 `Admit` 且符合 `WorkClass` 允许通道的候选账号集合执行确定性打分与选择。

#### 1. 周期配速主轴（Primary Axis）

按每个账号当前绑定周期（周或月，取自设备配置与账号快照）计算剩余配速比（仅用无量纲比例，公式参数来自配置）：

- `time_left_ratio = clamp((cycle_reset_at - now) / cycle_duration, eps, 1.0)`
- `pace_ratio = remaining_fraction / time_left_ratio`

语义：`pace_ratio > 1.0` 表示余量相对剩余时间富余（重置前可能浪费）；`pace_ratio < 1.0` 表示消耗偏快。

- 对弹性任务（`Backlog` / `Maintenance` / `Verification`）：只允许在配置声明的富余阈值以上（例如 `pace_ratio >= min_pace_for(work_class)`）执行，并优先选用**距离重置更近且 `pace_ratio` 更高**的账号。
- 对 `Required` 任务：不要求富余阈值（只要通过五元准入即可执行），同等桶内仍偏好更富余、重置更早的账号以平衡总利用率。

#### 2. 短窗口限速阀（Secondary Valve）

短窗口（如 RPM / TPM / 5h 突发窗）仅作**瞬时限流与冷却阀门**：
- 触达短窗口阈值时将账号暂时标为 `Throttled { until }`，等待短窗口恢复或改选其他合格账号；
- **短窗口余量不覆盖周/月重置主轴**：即使某账号 5h 窗口满血，若其周余量低于安全边际或处于 `Tight` 边界，弹性任务仍不得被路由过去。

#### 3. 分桶粘性（`I12` 缓存保护）

将账号按当前配速与可用性划分为粗粒度桶：

```rust
pub enum PaceBucket {
    /// 富余，可承接全部允许的 WorkClass。
    Surplus,
    /// 正常可用，可承接 Required（弹性任务按配置收敛）。
    Normal,
    /// 临近安全边际，仅承接 Required 或等待释放。
    Tight,
    /// 额度耗尽、超额风险、快照过期或冷却中，不可准入。
    Blocked,
}
```

粘性规则（配合 `Thread.account`）：
1. 活跃会话若绑定了 `previous_account`，且该账号仍处于可承接当前 `WorkClass` 的桶（`Surplus` 或 `Normal`；对 `Required` 甚至含 `Tight`）且未冷却，**保持原账号不变**，保护 Prompt Cache 与会话连贯（`I12`）。
2. 仅在以下条件发生时允许切换账号：
   - `previous_account` 跌入 `Blocked` 或被弹性规则拒绝（如 `Maintenance` 跌出 `Surplus`）；
   - 用户显式 `Retarget`；
   - 新会话启动（`Plan::Fresh`，无历史缓存包袱）。
3. 进入新桶须带迟滞回差（配置项 `hysteresis`），避免账号在阈值边缘抖动引发反复换号。

### 4.5 `Access::Api` 套餐与直连 API 的额度采集路径

直连 API 与以独立 API Key 分发的包月 Coding Plan 的剩余额度与重置窗口位于模型 HTTP 响应头中，只有 `pi-runtime` 能观测到。由 `pi-runtime` 在 `request_usage`（`src/usage.rs:354-367`，跟踪于 [pi-runtime#42](https://github.com/aimpact-inc/pi-runtime/issues/42)）透传标准化的脱敏限流/配额响应头快照（如 `rateLimits`），经 `byok-worker` 汇入 `byok-device` 的 `AccountCapacitySnapshot`，与 `oar` CLI 的 `account_usage` 共用同一套 `PaceDrain` 判定。`pi-runtime` 内部不保存任何配速策略、分桶状态或账户选择逻辑。

### 4.6 设备配置边界（无 SDK 硬编码）

`PaceConfig` 存放在 `byok-device` 本地配置（非密钥，与 `ADR-0066` 账号配置分离），包含：

- 每个账号/套餐 profile 的 `cycle_duration_ms`、`overage_billing` 声明、`quota_max_age_ms`；
- 按 `WorkClass` 的 `min_pace_ratio`、`safety_margin_fraction`、`allow_overage`（默认 `false`）；
- 分桶边界与迟滞回差 `hysteresis`；
- 默认并发预扣估算规则（`estimated_cost`）。

任何缺失配置项的账号一律按 `OverageBilling::Unknown` 与 `QuotaKnowledge::Unknown` 处理（fail-closed）。

## 5. 模块归属（对齐 `architecture.toml`）

| 模块 | 职责 |
| --- | --- |
| `byok-kernel`（`wasm = true`） | 不变 |
| `byok-runtime` | 定义厂商中立的 `AccountId` / `AccountCapacitySnapshot` / `PaceBucket` / `CostGateReason` 契约类型（不含套餐公式或厂商名分支） |
| `byok-bot-collaboration`（`wasm = true`） | 新增 `WorkClass` 与任务链继承规则；`Authorization × Necessity × RootBudget` 判定；保持 `Dream` 默认关闭 |
| `byok-device` | 依赖 `M4-13`；管理 `PaceConfig`、额度快照新鲜度、并发在途预扣、零额外费用前置硬门控、`PaceDrain` 分桶选择与粘性决策 |
| `byok-worker` | 执行经 `target.account` 指定的隔离账号环境并回传真实响应/限流信号（含透传自 `pi-runtime` `request_usage` 的脱敏限流头快照，不自行改选账号） |

## 6. 测试要求

1. **`WorkClass` 与继承穷举测试（`byok-bot-collaboration`）**：
   - `Required` 主回合通过 `Deed::Open` / `Message` / `Forward` 派发的子任务虽然 `lane == Lane::Background`，断言 `work_class == WorkClass::Required`；
   - 子任务请求高于父级 `WorkClass` 时被封顶为 `parent.work_class`；
   - `Source::Reports` 保留 `root.work_class`；
   - `Source::Dream` 固定 `Maintenance`，且在余量 `100%` 富余时未启用 `Dream` 仍绝不触发。
2. **零额外费用前置硬门控穷举测试（`byok-device`）**：
   - `OverageBilling::{ConfirmedDisabled, Enabled, Unknown} × QuotaKnowledge::{KnownFreshAboveMargin, KnownFreshBelowMargin, KnownStale, Unknown} × allow_overage::{false, true}` 全矩阵断言（重点验证 `Unknown` 与 `KnownStale` 与 `BelowMargin` 在 `allow_overage == false` 时全部 fail-closed）；
   - 并发预扣测试：remaining 仅够 1 次请求时，并发 2 个请求只有 1 个放行、第 2 个挂起。
3. **`PaceDrain` 与粘性测试（`byok-device`）**：
   - 两个都健康且即将重置不同的账号，弹性任务优先选 `pace_ratio` 更高且更早重置者；
   - 短窗口限流只临时跳过该账号，不改变周/月主轴排序；
   - 活跃会话在 `previous_account` 处于同一可用桶内微小波动时保持不变（`I12`）；跌出可用桶或冷却后才切换；回差区间内不来回抖动。

## 7. 没有选

- **在 `M4-13` 之前先上线跨账号路由**：`runtimes.rs:329` 直接拒绝 `target.account`，没有底层隔离目录就无法验证与上线。
- **直接用 `Lane::Background` 表示可挂起弹性任务**：会把 `deed.rs:254/268/298` 中用户主对话派发的必要子任务误挂起。
- **依赖响应头的事后超额标记来做零额外费用控制**：第一笔越界请求本身就会计费，事后拦截无法防止首笔扣费。
- **把具体套餐公式、窗口秒数和权重写进 SDK 常量**：厂商策略变化快，且硬编码违反 `AGENTS.md` 第 4 条。
- **按实时余额细粒度打分每轮切换最优账号**：频繁切换会击穿 Prompt Cache，违背 `I12` 并反而增加总消耗。
- **余额富余时自动打开 `Dream`**：违背 `rules/dream.rs:3` opt-in 原则与用户授权边界。

## 8. 代价与限制

- 多账号额度快照依赖各厂商 CLI / API 的可见额度接口；若某账号不暴露剩余额度且未确认关闭超额计费，则零额外费用门控会保守挂起弹性任务（用户需显式确认关闭超额计费或允许按量）。
- 并发在途预扣采用保守估算值（`estimated_request_cost`），可能在高并发临界处提前留出少量未用完余量，换取零首笔超额风险。
- 在同一可用桶内维持粘性意味着不会瞬时榨干全账号池的微小差额，换取会话连贯与 Prompt Cache 命中率。
