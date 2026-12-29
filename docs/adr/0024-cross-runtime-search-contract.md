# ADR-0024 跨 Runtime 统一搜索能力契约与合规四通道

状态：已批准（owner，2026-12-26），代码已合入，通道 ② 尚未用真实账号验证。对应 [ADR-0020](0020-chief-outbox-routing-and-memory.md) 的工作包 `P7`。

**取代关系**：本 ADR **明确取代** [ADR-0012](0012-placement-of-remaining-features.md) 第 43 行“网页搜索由产品提供 MCP 工具集、SDK 不带默认搜索能力”的早期划分，以反映 PR #302 已将 `byok_runtime::{WebSearch, SearchRoute, SearchToolBackend, SearchToolProvider, SearchToolTarget, SearchPoolStrategy, SearcherModel, MagpieSearch, SearchFallback, SearchKeys}`（`crates/byok-runtime/src/lib.rs:462-700`）与 `crates/byok-device/src/search.rs` 纳入 SDK 的事实。反向回链已同步补至 [ADR-0012](0012-placement-of-remaining-features.md) 第 43 行（遵循 `AGENTS.md` 权威规则）。

遵守 [docs/spec.md](../spec.md) `I1–I12`、[architecture.toml](../../architecture.toml) 依赖方向与 [ADR-0004](0004-runtime-contract-and-worker.md)、[ADR-0006](0006-sdk-and-product-boundary.md)、[ADR-0020](0020-chief-outbox-routing-and-memory.md)、[ADR-0023](0023-work-class-and-weekly-pace-routing.md) 以及 `byok-sdk/docs/adr/ADR-0066-multiple-accounts-per-runtime.md`。

## 1. 问题与背景

PR #302 落地之后，仓库内实际形成了两套未完全对齐的搜索现状：

1. **能力声明过粗**：`crates/byok-runtime/src/lib.rs:54-56` 的 `Descriptor.search` 仅为一个布尔值；`crates/byok-worker/src/pi.rs:122` 为 `true`，而 `crates/byok-worker/src/cli.rs:264` 固定为 `false`。`crates/byok-device/src/runtimes.rs:151-156` 与 `runtimes.rs:258-263` 仅在 `descriptor.search == true` 时下发 `launch.search` / `launch.search_keys`，导致非 `pi` runtime 无法复用已托管在 `byok-device/src/search.rs` 的 HTTP Search API 池。此外 `runtimes.rs:210-213` 在 `host_approves == true` 时直接跳过 `resolve_search`，缺少与 `ToolGate` 协同的明确契约。
2. **原生订阅代搜与 OAuth 边界待固化**：对于不自带原生搜索的会话（如内置 `pi-runtime`），必须明确区分“允许在 `oar` 隔离 `CODEX_HOME` 内单权威委派的 ChatGPT 原生代搜”与“严禁跨进程提取 OAuth Token 的 Claude / Antigravity”。
3. **费用与降级不透明**：搜索通道从包含在订阅内的通道降级到按次计费 HTTP API 或小模型代搜时，需要显式能力与来源标注，遵守 [ADR-0023](0023-work-class-and-weekly-pace-routing.md) 的零额外费用约束。

## 2. 硬边界

1. **厂商中立，禁止硬编码模型名或按 runtime 名字分支**：遵守 `AGENTS.md` 第 4 条。所有差异通过 `Descriptor`、`SearchCapability` 与 `SearchPolicy` 表达；SDK 内不出现具体模型名字符串常量或 `if runtime == "..."` 分支。
2. **`pi-runtime` 永远零 OAuth**：保持 `crates/byok-worker/src/pi.rs:119` 的 `Descriptor.subscription = false`，仅允许 `crates/byok-worker/src/pi/service.rs:24-28` 的 `Access::{Api, Gateway, Local}`。严禁在 `pi-runtime` 内实现任何 OAuth 登录、Token 存储或 Refresh 流程。
3. **严禁对禁止提取凭据的厂商跨进程提取 OAuth Token**：禁止从钥匙串、配置文件或子进程读取 Claude Code 或 Antigravity 的 OAuth Token 跨进程直调 `/v1/messages`、`googleapis.com` 或其他接口代搜。
4. **OAuth Token 字节永远不出 `byok-worker`**：守住 `I9` 与 `ADR-0066 D8.1`；不向 `byok-host`、`byok-store`、`byok-device` 或 `pi-runtime` 复制或回传任何 OAuth Token 字节。
5. **不静默从免费通道降级到额外付费通道**：未经策略授权（`allow_extra_fee == false`），禁止在通道 ①/② 失败时静默切换到按次计费的通道 ③ 或按量 API 计费的通道 ④。
6. **保留工具名冲突防护**：向内置 `pi-runtime` 挂载只读工具时，不得使用 `web_read` 或 `web_search`（`crates/byok-worker/src/tools/web_fetch.rs:43` 已明确 pi-runtime 保留这两个名称）。
7. **不破坏 `I12`**：搜索工具定义在会话生命周期内冻结不变；具体降级与通道可用性通过工具调用返回值或当次消息体现，不动态改写系统提示或工具清单。

## 3. 决定

### 3.1 厂商中立的 `SearchCapability` 与结果来源契约

在 `crates/byok-runtime/src/lib.rs` 中以厂商中立结构体表达搜索能力，替换仅靠单一布尔值的表达盲区（`Descriptor.search` 保留兼容语义并在接入新字段时同步更新 `api.tsv`）：

```rust
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchCapability {
    /// 会话内自带原生网页检索（不需要设备挂载外部搜索工具）。
    pub native_search: bool,
    /// 可接受设备网关挂载的只读 HTTP 搜索工具。
    pub tool_channel: bool,
    /// 是否支持按域名过滤与时间范围过滤。
    pub domain_filter: bool,
    pub time_filter: bool,
    /// 是否返回可验证的来源 URL / 标题引用。
    pub verifiable_citations: bool,
    /// 费用归属分类。
    pub cost_class: SearchCostClass,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchCostClass {
    IncludedInSubscription,
    MeteredApi,
    SelfHosted,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchPolicy {
    pub route: SearchRoute,          // 复用 PR #302 已有类型
    pub max_searches: Option<u32>,
    /// 是否允许回退到可能产生额外费用的通道（③ 按量 API 或 ④ API 小模型代搜）。
    pub allow_extra_fee: bool,
    /// 是否允许使用设备本地 oar 托管的 ChatGPT 原生代搜委派（通道 ②）。
    pub allow_delegated_native: bool,
}
```

每次搜索执行结果（无论经哪条通道返回）必须携带来源与费用元数据：

```rust
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchProvenance {
    pub channel: SearchChannelKind,       // NativeCli | DelegatedNative | HttpPool | ApiSearcher | LoopbackGateway
    pub extra_fee_possible: bool,
    pub degraded_from: Option<SearchChannelKind>,
    pub degraded_reason: Option<String>,
    pub citations: Vec<SearchCitation>,   // url + optional title/snippet
}
```

### 3.2 合规四通道规格

严格限定以下四条合规执行通道；任何产品或适配器不得新增第 5 条未审计 OAuth 通道。

| 通道 | 执行位置 | 凭据权威 | 适用对象 | 费用属性 | 关键约束 |
| --- | --- | --- | --- | --- | --- |
| **① `oar` 原生 CLI 会话内检索** | 官方 CLI 进程内（`cli.rs:219`、`cli.rs:179`、`cli.rs:261`） | 官方 CLI 自身隔离目录 | 当前运行在该 CLI 上的回合 | `IncludedInSubscription` | Token 不出 CLI/`byok-worker`；不经过 `byok-device/src/search.rs` |
| **② `oar` 托管 `CODEX_HOME` 本机 ChatGPT 原生代搜委派** | `byok-worker` 本机内部服务 | `oar` 托管的隔离 `CODEX_HOME`（`cli/without_proxy.rs:55`） | `pi-runtime` 等无原生检索的会话（经设备本机网关调用） | `IncludedInSubscription` | 单一凭据权威，防 `refresh_token_reused`；`web.run` `/alpha/search` 为可降级快路径；Token 不出 `byok-worker` |
| **③ `byok-device/src/search.rs` HTTP Search API 池** | `byok-device` 网关（只读 MCP 工具） | 设备系统密钥库（`byok-search-*`，`search.rs:370-374`） | **所有**未启用原生检索且允许工具的 Runtime（包括非 `pi` CLI 与 `pi-runtime`） | `MeteredApi` 或 `SelfHosted`（视服务商） | 复用 PR #302 `SearchToolProvider` 8 家实现与 SSRF 校验（`search.rs:618-650`）；Key 不进子进程环境变量 |
| **④ `pi-runtime` 显式 `Access::Api` 小模型代搜** | `byok-worker` 内置 `pi-runtime` | 设备密钥库（`searcher` 槽位） | `Access::Api`（含独立 API Key 的 Coding Plan）或 `Access::Local`（`local: true`） | `MeteredApi` 或 `SelfHosted` | 禁止 OAuth；模型与 `max_tokens`（`64..=8192`）/`max_calls` 由用户配置（`search.rs:563-591`） |

#### 通道 ② 细则：单权威委派与可降级快路径

1. **为什么合规**：OpenAI 官方允许第三方 Coding Agent 使用 ChatGPT OAuth 且开源了 `codex-rs`。本通道严格复用 `oar` 托管的隔离 `CODEX_HOME`，不建立第二套 OAuth 登录器或独立 refresh token 存储，避免旋转 Refresh Token 双端互踢（`refresh_token_reused`）。
2. **串行化刷新保护**：`byok-worker` 针对每个 `CODEX_HOME` 持有单飞锁（目录里的文件锁，因为每个会话有自己的 worker 进程），确保并发委派与正常 `codex` 会话不并发刷新同一份凭据。
3. **按失败原因处理**。原生检索受委派许可、账号、数据去向、过滤条件、调用次数和渠道授权约束。下表同时适用于首次调用和后续候选。每次实际发送计入调用上限。

   | 结果 | 处理 |
   | --- | --- |
   | 明确不支持该能力，例如适配器确认端点不存在 | 允许尝试一次已授权的只读 CLI 检索。仅当该能力也不可用且 `allow_extra_fee` 为真，才可考虑用户已选的 ③/④ |
   | 参数错误（400、422）、无法保留查询条件 | 返回参数或能力错误，不删参数重试 |
   | 身份或权限拒绝（401、403） | 立即停止并报告原错误，不换账号或通道 |
   | 限流（429） | 记录对应范围的冷却和可用的重试时间，当前调用返回限流 |
   | 超时、响应不完整、非预期格式、原因不明的 404 或其他错误 | 返回明确错误，不重复提交，不推断未计费 |

   HTTP 状态码本身不能证明能力缺失。候选必须重新通过 `SearchPolicy`、用户授权和 [ADR-0023](0023-work-class-and-weekly-pace-routing.md) §4.3 的适用费用检查，保持查询、域名、时效、结果数和引用要求。取消、额度不足或没有符合要求的候选时停止。记录实际通道、费用属性和脱敏后的改道原因。
4. **零 Token 泄露与 `pi-runtime` `Mode::Host` 桥接**：本机网关与 `pi-runtime` 只接收结构化检索结果与 `SearchProvenance`，绝不接触 ChatGPT access/refresh token 字节；`pi-runtime` 自身仍保持 `subscription = false`。内置 `pi-runtime` 通过其已有的 `Host search`（`"fallback": {"type": "host"}`，`pi-runtime/src/external_tools.rs:285`）配合 `byok-runtime` 新增 `SearchFallback::Host`（`crates/byok-runtime/src/lib.rs:599-603`）接入本通道，既由 `pi-runtime` 合法持有保留名 `web_search`（`web_fetch.rs:43`）与 `sources` 引用账本，又保持 `pi-runtime` 100% 零 OAuth；过滤参数 `count / allowedDomains / blockedDomains / recencyDays` 的 `Mode::Host` 暴露与透传见 [pi-runtime#41](https://github.com/aimpact-inc/pi-runtime/issues/41)（补齐 `pi-runtime/src/search/tools.rs:38-57`）。TS 凭据来源的迁移按 [M5](../plan.md) 单独验收。
5. **快路径的请求**与 Codex 自己的 `web.run` 相同（`codex-rs/codex-api/src/endpoint/search.rs`）：`id`、`model`、`commands.search_query`、`settings` 和 `max_output_tokens`。`model` 必填，SDK 不写死名字，先取 `CODEX_HOME/config.toml` 里用户选的，再取 `models_cache.json` 里 Codex 会首先列出的。两处都没有时不发请求，按能力缺失处理。端点没有结果数字段，`count` 在本地截取引用。
6. **CLI 能保留的过滤条件**只有 `allowedDomains`（`tools.web_search.allowed_domains`）和 `count`。带 `blockedDomains` 或 `recencyDays` 的查询不交给 CLI，返回能力错误。

#### 通道 ③ 细则：向非 `pi` Runtime 暴露只读工具

1. 复用 PR #302 `crates/byok-runtime/src/lib.rs:462-514` 定义的 `SearchToolProvider`（`Tavily`、`Exa`、`Firecrawl`、`Parallel`、`Perplexity`、`Tinyfish`、`Brave`、`Searxng`）与 `SearchPoolStrategy::{Order, Random}`，以及 `crates/byok-device/src/search.rs:27-33` 限额（`MAX_SLOTS = 32`、`MAX_KEYS_PER_SLOT = 16`、`MAX_POOL_PROVIDERS = 16`、`MAX_RESULTS = 20`）和 `check_url`（`search.rs:618-650`）HTTPS / loopback / LAN 校验。
2. 由 `byok-device` 本地网关挂载只读工具（`only_reads: true`、`is_harmless: true`，遵循 `web_fetch.rs:43` 避开 `web_read` / `web_search` 保留名，如 `byok_web_search`），使 `descriptor.mcp_servers == true` 但无原生检索的非 `pi` runtime 同样可使用搜索池，且 Key 字节不出设备网关进程（`I9`）。
3. **与 `host_approves` / `ToolGate` 协同**：现有 `runtimes.rs:210-213` 在 `host_approves == true` 时跳过 `resolve_search`；改为允许只读搜索池挂载到网关并受 `ToolGate`（`ADR-0019`）正常策略控制，不再因 `host_approves == true` 悄悄剥夺搜索能力。若某 runtime 自身不支持工具也不支持原生检索，按 `I11` 明确拒绝 `SearchRoute::Tool`。
4. 现有 `SearchFallback::Magpie`（`byok-runtime/src/lib.rs:599-603`、`search.rs:592-615`）保持可选本机 loopback（`127.0.0.1`）附加回退，不构成第 5 条 OAuth 通道。
5. 搜索 API 的 key 由用户自己提供，余额和花费上限由用户在供应商后台管理，SDK 不查询供应商余额，也不为各渠道分配金额。用户配置的搜索池遇到 HTTP 402 或 429 时，先按配置顺序尝试同一槽位的下一把不同密钥，全部耗尽后再尝试下一家已授权且能保留过滤条件的服务。其他错误不触发槽位内换钥。用户填了某家的 key，就是允许调用它：产品接线时向 `search_tool` 传 `allow_extra_fee = true`，不再另问一次。这不改变 §3.3：订阅通道（①、②）仍不得静默改走 ③/④。
6. 每家服务商的请求字段、认证头和返回结构按其文档分别适配（`crates/byok-device/src/search/adapter.rs`）。无法保留的过滤条件在发送前拒绝，由池中下一家继续。返回后再按域名核对一次。结构不符是错误，不当作零条结果。SearXNG 的时效只接受 1、30 和 365 天，且只对支持它的引擎有效。
7. 产品路径由 `TaskAdmission` 接线：设备配了搜索池时，每个任务在认领前按所选 runtime 挂载 `byok_web_search`，任务结束时收回调用权。路由为 `SearchRoute::Tool`（`byok search … --direct`）时，自带原生检索的 runtime 也会得到它，原生检索仍然保留。路由为 `Auto` 时，搜索池只是后备，自带原生检索的 runtime 不挂载，避免包含在订阅内的检索旁边多出一个收费工具。工具清单在会话内不变，所以用户改动这项设置后，已有会话不能继续，Host 会另开一个会话。

#### 通道 ④ 细则：`pi-runtime` 显式 API-Key 小模型代搜

- 仅当目标槽位绑定 `Access::Api`（含独立 API Key 发放的 Coding Plan）或 `local: true` 的 `Access::Local` 时放行；任何试图绑定 OAuth 凭据或未配置 `vendor` / `model` 的请求均 fail-closed 拒绝（`search.rs:563-591`）。
- 每次调用受 `max_calls`、`max_tokens`（`64..=8192`）与 `SearchPolicy.max_searches` 双重封顶，限制单次任务内的递归调用和输出量。

### 3.3 明确禁止清单

- 禁止在 `pi-runtime` 内实现 OAuth 登录、OAuth Token 持久化或 Refresh 逻辑。
- 禁止读取 Claude Code / Antigravity 的钥匙串或本地配置以提取 OAuth Token 跨进程直调 `/v1/messages`、`googleapis.com` 或第三方代理代搜。
- 禁止把 `/alpha/search` 等非 SemVer 上游内部路径写死为不可降级的硬依赖。
- 禁止在 `allow_extra_fee == false` 时从通道 ①/② 静默回退到通道 ③/④。
- 禁止把搜索 API Key 写入子进程环境变量、命令行、日志或 wire 消息（`I9`）。

## 4. 模块归属（对齐 `architecture.toml`）

| 模块 | 职责 |
| --- | --- |
| `byok-runtime` | 定义 `SearchCapability`、`SearchCostClass`、`SearchPolicy`、`SearchProvenance` 与既有 `WebSearch` / `SearchRoute` 契约 |
| `byok-device` | 托管 `search.rs` HTTP Search API 池与密钥库；通过本地网关向 `mcp_servers: true` 的非 `pi` runtime 暴露只读搜索工具；执行 `allow_extra_fee` 费用门控与 `ToolGate` 联动 |
| `byok-worker` | `oar` 运行通道 ① 与通道 ②（独占 `CODEX_HOME` 单飞锁、`web.run` 快路径 + `codex` CLI 只读单轮降级，Token 不出本进程）；`pi-runtime` 保持 `subscription = false` 与通道 ④ |
| `byok-host` / `byok-bot-collaboration` | 不接触任何搜索供应商 Key 或 OAuth Token，仅消费结果引用与 `SearchProvenance` |

## 5. 测试要求

1. **合规边界与拒绝测试**：
   - 断言 `pi.rs` 的 `Descriptor.subscription == false`，拒绝向 `Access::Api` 槽位注入 OAuth 凭据；
   - 断言通道 ② 响应结构、日志与网关 IPC 帧中不包含任何 Token 字节（`I9`）。
2. **通道 ② 降级链测试（真实或本地 mock HTTP + CLI harness）**：
   - 确认能力缺失且授权、调用次数和过滤能力满足时，CLI 只调用一次，检验全部过滤条件与 `SearchProvenance`。仅返回 404、400、422、401、403、429、超时或无效响应时，其他通道调用数为零。429 另验冷却范围。
   - CLI 确认能力缺失且 `allow_extra_fee == false` 时返回不可用，③/④ 调用数为零。
   - 即使允许额外费用，未授权的通道、无法保持过滤条件或超过调用次数上限的候选调用数仍为零。成功时核对实际来源和费用标记。
   - 并发 2 次通道 ② 委派共用同一 `CODEX_HOME` 时按单飞锁串行化刷新。
3. **通道 ③ 跨 Runtime 与安全测试**：
   - 构造无原生搜索但 `mcp_servers: true` 的测试 runtime，验证可调用只读 HTTP 搜索池工具且 Key 不出现在子进程环境或输出；
   - 复用 `search.rs` URL 校验断言拒绝凭据 URL、unspecified IP 与公网明文 HTTP；
   - `host_approves == true` 时仍按 `ToolGate` 正确挂载与受控放行。
4. **工具名与 `I12` 回归测试**：
   - 挂载给内置 `pi-runtime` 的工具名不与 `web_read` / `web_search` 冲突；
   - 通道 ② 发生降级后，同一会话的工具清单与系统提示逐字节不变。
5. **契约一致性**：
   - `byok_runtime::testing::check_runtime` 验证各 driver 声明的 `SearchCapability` 与实际行为一致；修改公开接口时同步更新 `api.tsv` 并通过 `cargo xtask arch`。

## 6. 没有选

- **维持 `ADR-0012` 第 43 行“网页搜索完全归产品提供 MCP 工具集”**：已与 PR #302 落入 `byok-device/src/search.rs` 和 `byok-runtime::WebSearch` 的代码现实脱节，继续维持会导致双权威和规范漂移。
- **在 `pi-runtime` 内另建 ChatGPT OAuth 登录与刷新**：与 `oar` 托管的 `CODEX_HOME` 形成双端刷新，必然诱发旋转 Refresh Token 互踢（`refresh_token_reused`）。
- **提取 Claude Code / Antigravity 的 OAuth Token 跨进程直调接口代搜**：违反厂商条款并带来封号风险，同时破坏 `I9` 与 `ADR-0066 D8.1`。
- **把 `web.run` `/alpha/search` 承诺为永久零轮次主路径**：非 SemVer 内部接口随时可能变动，必须设计为可降级快路径。
- **对 `host_approves == true` 的会话继续跳过搜索解析**：会导致启用 Host 工具审批的产品无法使用已配置的 HTTP Search API 池。

## 7. 代价与限制

- 未登录 ChatGPT 账号且未启用原生检索的 `pi-runtime`，在放弃 Claude / Antigravity 跨进程 OAuth 代搜后，必须依赖用户自配的 HTTP Search API 池（通道 ③）或显式 API-Key 小模型代搜（通道 ④）。
- 能力缺失时改用已授权的 CLI 可能增加模型调用。结果未知时保留错误和已使用的调用次数，避免重复提交。
- 扩展 `byok-runtime` 的 `SearchCapability` 与调整 `runtimes.rs` `host_approves` 行为属于公开契约演进，实施 PR 需同步更新 `api.tsv`。
