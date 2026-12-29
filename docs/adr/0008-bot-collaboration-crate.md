# ADR-0008 Bot 协作是 SDK 的一个独立 crate

## 决定

1. Bot 协作进 SDK，crate 名 `byok-bot-collaboration`，和 TS 的包 `@byok-sdk/bot-collaboration` 同名。owner 在 2026-12-23 定下：它是这个 SDK 的核心功能。这取代同一天早些时候“先放 AiphaBee”的决定。
2. 它依赖 `byok-host`、`byok-store`、`byok-kernel` 和 `byok-wire`。`byok-host` 不依赖它，不用 Bot 的产品不链接它。
3. 两边各管各的状态。一次执行能不能变，仍只由 `byok-kernel` 决定。Bot 的线程、回合、卡片和预算由这个 crate 的 `rules` 模块决定，写法和内核相同：纯函数，不碰 I/O，用穷举测试。
4. 回合的结果、它触发的下一个 Run、要发出去的消息，在一次提交里写入。`byok-store` 为此提供一个口子，让其他聚合的行加入同一个事务；它不认识这些行的含义。
5. 按行存储，每个 Bot、线程和回合各占自己的行。不搬 TS 版“一个租户一份 JSON”的账本。
6. 能编译到 `wasm32-unknown-unknown`。TS 版的 `host-kit` 和 `rules` 已经跑在 Workers 上。

## 分界

| 归 `byok-bot-collaboration` | 归 `byok-host` | 归产品 |
| --- | --- | --- |
| Bot、线程、回合、收件合并、线程间转发 | Run、重试、排队，设备接口 | 对话界面、文案、名字和头像 |
| 卡片确认、提问、长期免确认规则、话题预算 | 工具、动作和连接的注册，动作的执行和回执 | 具体连接器 |
| 给 agent 的上下文，回合结果的校验 | 定时：什么时候该触发 | 模型和厂商的展示目录 |
| 渠道的接口：收到什么、发出什么、怎样去重。Telegram 和 Discord 的实现在 `byok-channels`，见 [ADR-0028](0028-telegram-and-discord.md) | | 其他 IM 平台 |

## 规则从哪里来

以 TS 仓 `ed772a78e` 的 `packages/bot-collaboration` 和 `docs/spec.md` 的 K8 各章为准，理由见那边的 ADR-0039、0049、0057、0082、0083、0084 和 0085。每条规则照 [AGENTS.md](../../AGENTS.md) 第 9 条说明它保护什么，说不出的不移植。

## 第一版不做

- **盯盘。** 它是产品功能，留在 TS 和用户自己的 Cloudflare 上。这里只留一个通用入口：外部事件带着去重键触发一个回合。
- **Agent 记忆和做梦。** 不在 B-1 到 B-4 里。记忆在切换 AiphaBee 之前做，做梦在切换之后，见 [ADR-0012](0012-placement-of-remaining-features.md)。
- **本机和托管之间切换。** AiphaBee 现在从空数据开始，先只做本机一种。
- **旧账本的迁移。** 同上。

## 理由

- AiphaBee 的桌面版整个建立在它上面：产品代码用到它的 78 个名字，没有它就切不过去。
- 单独一个 crate，不用 Bot 的产品就不带上它，`byok-host` 也不会长出 Bot 的概念。这和 TS 仓 ADR-0046 “Agent 是核心包的单位”一致。

## 没有选

- **先写在 AiphaBee，以后再提。** 规则要写两遍，第二遍还要迁移 AiphaBee 的数据。
- **放进 `byok-host` 当模块。** Host 的公开接口会带上线程和卡片，而另一个下游用不到。
- **放进 `byok-kernel`。** 内核只管一次执行，Bot 的规则比它大很多，变得也快。
