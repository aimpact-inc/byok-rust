# ADR-0015 预先准备输入：设备先算出请求，执行时只发一样的

owner 在 2026-12-24 定下，包括在 v9 里给 `binding.runtime` 加第二种写法。

[ADR-0027](0027-desktop-cutover.md) 撤销原产品的切换与联验安排。以下 SDK 合约和测试要求继续有效。

## 问题

Host 需要在下发任务之前核对预算。设备先计算完整请求的摘要和字节数，预算允许时才执行。执行时发出的第一个请求必须和准备时计算的请求逐字节一致。

## 决定

1. **只有一条执行路径。** 带 `preparation` 的 offer 用普通的 `Execution`、准入和 worker。`byok-runtime` 的合约加三样：`Descriptor` 里的一项能力，算请求的 `Runtime::prepare`，和 `Launch` 里带历史与正文摘要的一个可选字段。现在只有内置 Pi 有这项能力，其他 agent 在认领前拒绝。
2. **请求只由 pi-runtime 生成。** 设备和 worker 都不拼请求，也不估大小。准备时启动一次 pi-runtime，让它算完就退出：不要 key，不联网，不留下会话。
3. **一份准备只有两个状态：已经有了答复，或者已经给了某个 attempt。** 答复有三种：能用（`ready: true`）；算好了但不能用（`ready: false`），例如请求没有带预算规则，或者规则是给另一版 runtime 定的；拒绝，写明原因。只有能用的才能给 attempt，否则 offer 得到 `preparation_not_ready`。规则在 `byok-kernel`，记录和执行账本在同一个 SQLite 文件里。
4. **先存，再答复，最后确认消息。** 算完以后一次提交写下记录和要发的答复，然后 `PUT` 给 Host，Host 收下才确认消息。同一个 `requestId` 再来，发的还是存下的那份；内容不同就答 `request_conflict`。Host 用自己的错误代码说永远不收时（`input_preparation_request_not_found`、两种 conflict、两种 receipt 错误），记下来，确认消息，继续往下。没有代码的失败都当作暂时的，包括 404，因为正在部署的 Host 也会这样答。
5. **用掉和认领是同一次提交。** 账本写下“已认领”的那次提交，同时把准备记给这个 attempt，以后不再还回来。别的 attempt 再用，得到 `preparation_already_pinned`。
6. **能在认领前查的都在认领前查。** 查的是：记录在不在、过没过期、Agent 和 profile 版本、策略版本、两个摘要、模型和地址、runtime 身份，以及现在的工具清单和准备时是否一字不差。认领之后还有最后一道：pi-runtime 发出第一个请求之前核对正文的摘要，不同就不发，任务失败。
7. **产品可以先核对请求。** 设备开始算之前，调用产品给的一个可选的检查。产品可以通过 `verify-source` 向自己的 Host 核实请求的来源和有效性。答不上来就拒绝，不当作通过。
8. **模型只看到 Host 点名的工具集。** pi 自己的读写文件和命令工具不给，和 TS 版一样（`client/src/daemon/prepared-tool-surface.ts:453`）。Host 要的那条消息就用 agent 最后的回答，不另加工具。
9. **输入范围。** 下面这些一律用固定的代码拒绝：放在 blob 里的上下文、图片、记忆、`toolChoice`，以及要结构化结果的 offer。`temperature` 写进请求，和正文一起算进摘要；执行时用准备时的值，不用档案里的。哪个协议、哪个模型收哪些值只有 pi-runtime 知道，它不收的，准备以 `unsupported_input` 拒绝。模型选项和 pi-runtime 本来的做法一样就接受，例如 `supportsStore: false`；会让请求不同、pi-runtime 又做不到的才拒绝，例如 `zaiToolStream: true`。
10. **读不到用量就算失败。** 和 TS 版一样：有一次模型请求没有报告输入 token，任务以 `usage_unavailable` 失败；达到模型窗口，以 `context_overflow` 失败。

### 上下文怎么交给 pi

Host 给的文档有一份 `systemPrompt` 和一串 user、assistant 文字消息。`systemPrompt` 原样作系统提示，最后一条作 `prompt`，前面的作历史。最后一条不是 user 就拒绝（`bad_request`）。

### 每一步被强杀之后

| 最后写下的 | 重启之后 |
| --- | --- |
| 什么都没写 | Host 重新送来，再算一遍。没有花过钱，也没有联过网 |
| 准备的记录 | 发送存下的答复 |
| 答复已经送到，消息还没确认 | 再送一次同样的内容，Host 当作重复 |
| offer 已经存下，还没认领 | 照常准入，准备还能用 |
| 已认领，准备已用掉 | 照现有的规则报告中断，不重跑（[I7](../spec.md)）。Host 要重来，就重新准备 |

### 记录里有什么

- 收到的请求，和它的 SHA-256。
- 工具清单、pi 的会话 id、runtime 的身份。会话 id 要在准备时定下，因为有的厂商的请求里带着由它算出的缓存 key。
- 发给模型的正文的摘要和字节数。正文不存，执行时重新生成，用摘要核对。
- 存下的答复、到期时间，以及用了它的 attempt。

到了产品定的期限就删内容。这一行留到请求自己的 `deadlineAt` 之后，再晚来的同一个请求会因为过期被拒绝。正在使用的，等执行结束再删。

同一时间只算一份，其余的排队等到各自的期限。期限取 Host 的 `deadlineAt` 和产品定的上限中较早的一个。

### 答复里的每个字段

协议里有两个同名的 `requestDigest`，代码里分开叫。offer 带回 `binding` 里的那个，终态的 `preparedObservation` 带 `artifact` 里的那个。

| 字段 | 填什么 |
| --- | --- |
| `reference` | 记录的 id |
| `binding.requestDigest` | 收到的请求、`scopeId`、runtime 身份和策略版本一起的摘要，和 TS 版一样。Host 只原样带回，不自己算 |
| `binding.scopeId`、`binding.target` | 这台设备上这个 Agent 的 id；请求里的地址和模型 |
| `binding.runtime` | 填不出，见[协议要改一处](#协议要改一处) |
| `artifact.requestDigest`、`projection.digest` | 正文原样字节的 SHA-256，64 位小写十六进制，没有前缀 |
| `requestBytes`、`projectionBytes` | 正文的字节数 |
| `projection`、`residual` | 版本 3、`content_complete`；`[]`。整个正文都算在内，没有剩下的部分 |
| `envelopeDigest` | 请求、工具清单、会话 id、runtime 身份和正文摘要一起的摘要。offer 的 `artifactDigest` 和它比 |
| `toolManifestDigest`、`toolBindingDigest`、`observationDigest` | 工具清单的摘要，三处是同一个值，因为清单只有一份 |
| `counter` | 不填。准备阶段不调用计数接口，v9 允许省略 |

`initialPromptTokens` 是第一个请求的全部输入 token，命中缓存的也算。`maxPromptTokens` 是这个任务里最大的一次。

## 要 pi-runtime 做的

pi-runtime 0.1.0 只接受一条 `prompt`，也不能只算不发。需要三项，已提到它的仓库（[pi-runtime#40](https://github.com/aimpact-inc/pi-runtime/issues/40)）：

1. **从已有的对话开始。** 开新会话时带上按顺序的 user 和 assistant 文字消息，一次写入。只对还没有消息的会话有效。
2. **只算不发。** 同样的配置、工具、历史和 `prompt`，返回第一个请求正文的 SHA-256 和字节数。必须和真正发送走同一段代码，不要 key，不联网，不留会话。`--list-models` 已经是这种“启动一次就退出”的用法。
3. **发送前核对。** `prompt` 可以带上期望的摘要。第一个请求的正文对不上，就在联网之前以单独的错误类型失败；对上了，网络出错时可以重发同样的正文。带了摘要的那一轮，第一个请求之前不压缩历史，也不插入 steer。同一轮后面的请求不受影响。

## 协议要改一处

原先设备的答复里，`binding.runtime` 只有 npm 包的写法：`tarballIntegrity`（`sha512-…`）、`closureDigest`、`provenanceDigest` 等都是必填（`protocol/src/input-preparation.ts:379`）。pi-runtime 是一个可执行文件，每个平台一份，填不出这些值，也不能编。

在 v9 里给 `runtime` 加第二种写法：名字、版本、commit。它在每个平台上都一样，worker 启动 pi-runtime 时本来就核对这三样和文件的 SHA-256。TS 版设备的答复不变。旧的 Host 不认识新写法，会拒绝，所以 Host 要先升级。[ADR-0005](0005-wire-v9-first.md) 说 v9 表达不了的需求要开 v10，这里是 owner 同意的一个例外：只增加一种写法，已有的内容都不变。

准备输入的 HTTP golden 以 TS 仓为准，`byok-wire` 使用同一份用例。

`accountingPolicyRef.ruledRuntime` 是一个字符串，写法不用改，内容用同样的三样拼成。设备照样核对它：预算的规则是针对某一版生成的请求定的，换了版本就不能再用，答 `ready: false`。

## SDK 验收

- 真实的 pi-runtime 对着假的模型服务，算出的摘要和字节数等于服务收到的第一个请求。
- 在[五个持久化时点](#每一步被强杀之后)分别强杀设备再启动，没认领的照常跑完，认领过的不会再发请求。
- 准备之后改工具、换 pi-runtime 或改历史，模型服务一个请求也收不到。
- 用 Host 的下发、答复和查询接口完成一轮带 `preparation` 的 v9 `task.offer`，核对最终消息与用量。

## 理由

- Host 根据完整请求的字节数核对预算，设备不能用估算值代替实际请求。
- 准备阶段不调用付费计数接口，可以在本机重新计算，无需保存中间状态。
- TS 版先把准备标成占用，再写认领，结束后还回去（`task-runner/offer-launch.ts:241`、`:312`，`finish.ts:519`）。在两次写入之间被杀，准备就白费；还的时候写失败，它一直被占着；还了以后，别的任务能再用一次。合成一次提交，这三种情况都没有了。
- 每份准备仅供一个 Attempt 使用。重试需要新的准备。

带回 TS 版的：第 3 到第 5 条。其中 Host 永远不收的答复，TS 版会一直留在收件箱里，挡住游标（`input-preparation-remote.ts:382`，读代码推断，没有复现）。

## 没有选

- **不改 pi-runtime，由设备估一个上界。** 设备要知道每家厂商的请求怎么拼，pi-runtime 一改就不准，而且没有东西会报错。
- **把历史塞进一条 `prompt` 或系统提示。** 不用第 1 项，但模型看到的是另一种对话，每一轮的开头也都不同，缓存失效（I12）。
- **由 worker 自己拼请求并发送。** 要在 pi-runtime 之外再写一套厂商接口。
- **给 `runtime` 填占位的值。** 预算规则按 runtime 的版本定，假的值会让规则套在错的版本上，出了错也查不到。
- **让 Host 自己算 `binding.requestDigest`，代替 `verify-source`。** 能少一次来回，但这个字段的含义要在两个版本里一起改，也推翻已有的裁定。
- **为 `runtime` 开 v10。** 能换成更简单的写法，但使用旧版本的下游都要同步切换（[ADR-0005](0005-wire-v9-first.md)）。加一种写法就够。

## 代价和限制

- 每一轮多启动一次 pi-runtime。
- 每一轮都是新会话。Z.ai 自动缓存相同的开头，不受影响；靠会话 id 缓存的厂商，跨轮用不上缓存。
- 认领之后、开始之前被杀，这份准备就用掉了，要重新准备一次。这样换来的是不会执行两次。

最初的产品需求和规则依据：byok-sdk `2cf827efe`（0.57.1）、pi-runtime `54b1cad`（v0.1.0）、salesko-new `4b1944c9`。都是读代码得到的，没有运行 Salesko。
