# ADR-0028 Telegram 和 Discord 的收发归 SDK

> SDK 执行引擎名称、协议版本和聊天范围的后续决定见 [ADR-0029](0029-brain-and-chat.md)。

关联：[ADR-0006](0006-sdk-and-product-boundary.md)、[ADR-0008](0008-bot-collaboration-crate.md)

## 决定

新增 crate `byok-channels`，为 `byok_bot_collaboration::messaging::Platform` 实现 Telegram 和 Discord。owner 在 2026-12-29 定为 SDK 的基础能力，这取代 ADR-0006 和 ADR-0008 里“具体的 IM 机器人归产品”的划分。

1. **只做私聊文字。** 群聊、图片、语音、按钮、斜杠命令和流式编辑都不做。群里谁能说话还没有规则，`hear` 本来就不收。
2. **它只收发和翻译。** 谁能开始回合、要不要重试、走哪条路，仍由 Host 决定。第一段没被收下就交回给 Host，不自己重试。第一段到了以后，只在时限内重试平台确定没收下的后续分段。
3. **产品说账号是谁。** `Desk::seat` 按平台验证过的数字 id 回答。名字只用来显示。绑定的流程和界面归产品。
4. **机器人属于一个租户。** `Channels` 只让消息从本租户的机器人发出去，别的租户的地址等于没有连接。
5. **地址写成 `<机器人 id>/<会话 id>`。** `Outgoing` 不说是哪个机器人，同一租户可以有几个，所以由地址说明。
6. **产品可以不用它。** 不依赖它就不链接它。其他平台照旧由产品实现 `Platform`。

## 从 Alma 拿了什么

传输的做法来自 [yetone/alma](https://github.com/yetone/alma) `83a9c6d29`（MIT），声明在 [NOTICE](../../NOTICE)。

| Alma | 这里 |
| --- | --- |
| `server-go/internal/telegram/poll.go`：长轮询、失败后越等越久 | 相同。但它先推进 offset 再处理，进程退出会丢消息；这里等 Host 存好才推进，也不另存见过的 id，因为 `Messaging::receive` 已经去重 |
| `server-go/internal/discord/gateway.go`：心跳、断线续传、关闭码 | 相同。只留一个连接，只要私聊的 intent，它不需要 Discord 批准 |
| `server-go/internal/discord/rest.go`：请求失败自动重试 | 不拿。重试由 Host 决定，两边都重试会重复发 |
| `server-go/internal/telegrambridge/richmessage.go`：Markdown 转成 Telegram 的格式 | 不拿，约 1500 行。Telegram 先发纯文本 |

## 没有选

- **WhatsApp。** Alma 没有这个渠道，没有可以照搬的实现。官方 Cloud API 要商业账号和公网 webhook，和“从用户机器往外连”的做法不同。要做就另写一个 ADR。
- **放进 `byok-bot-collaboration`。** 它要能编译到 WASM，也不开连接。
- **用 `teloxide` 和 `serenity`。** 它们自己管重试和缓存，和 Host 的回执冲突。这里只用到几个接口。
- **给 `Outgoing` 加机器人字段。** 公开接口冻结到 byok-sdk 阶段 E，地址已经够用。

## 代价与约束

- Discord 不重发离线期间的私聊。进程重启，或离线到会话过期，中间的消息收不到，发的人不会知道。
- 一个 Telegram token 只能有一个读者。产品在两台机器上跑同一个机器人，两边会互相挤掉。
- 只有图片、没有文字的消息会被丢掉。
- 两个平台都查不到一次投递的结果，结果不明的消息停在“可能没送达”，由主人决定要不要再发。Discord 的 `nonce` 只挡得住几分钟内的重复。
- 代理只支持 HTTP 代理。
- 收发的证据来自本机假平台。对真实的 Telegram 和 Discord 只用假 token 试过：TLS、WebSocket 升级、`IDENTIFY` 和 4004 关闭码都对，代理没有试。用真实机器人的验收还没有做。
