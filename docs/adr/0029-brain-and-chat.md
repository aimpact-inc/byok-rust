# ADR-0029 Brain、wire v10 和聊天连接

本决定更新 [ADR-0004](0004-runtime-contract-and-worker.md)、[ADR-0005](0005-wire-v9-first.md)、[ADR-0007](0007-carry-results-back.md) 和 [ADR-0028](0028-telegram-and-discord.md)。[冻结期公告](https://github.com/aimpact-inc/byok-sdk/issues/3499#issuecomment-8273871543)记录了 TS 名称映射。

## Brain

产品选择执行引擎时使用 Brain。设备通过 `byok_device::brains::Brains` 选择，worker 的 OAR、Pi 和 ACP 实现同一个 `byok_brain::Brain` 合约。设备仍按 Descriptor 做决定。Executor 表示认领者，Agent 表示工作身份，原生会话归设备。上游 OAR 函数、pi-runtime 的 RPC 和 Tokio 保持上游命名。

设备和 worker 必须同时升级，私有握手使用 `/brain-2`。Host 和设备只说 wire v10。SDK 的 runtime 字段、类型和原因码改为 brain，例如 `usage.brain`、`brainUnavailable`、`brainLaunchMs`、`ruledBrain`、`brain_exited`。加密内容保持 v2。旧客户端、仍有 v9 消息的队列、存有旧字段的 Bot 数据不支持原地混用。发布前需协调 TS 和下游，排空旧任务并在隔离的新 store 验证，保留旧 store 供回退。禁止用双读来处理迁移。

v10 语料以 TypeScript 的 wire 包为准。Rust 端整份复制，使用同一提交的解码器生成预期输出，见[来源](../../crates/byok-wire/tests/golden/README.md)。两端的实际收发由[互通测试](../../interop/README.md)验证。

## 聊天

在 `byok-channels` 增加可选的 Node 24 子进程。固定版本的 Mingle 只提供各平台传输和登录，不启动它的 Agent、GitHub 渠道、数据库或 Web 服务。这样可以直接使用平台维护的 SDK，代价是使用这些连接的产品需要额外分发 Node、适配器和依赖。原生 Telegram 和 Discord 保留纯 Rust 私聊能力。每个机器人只能用一个监听器，不能同时启动两个实现。

渠道支持文字，群和话题默认关闭。接入方必须通过 `Desk::group_seat` 为该地址选择独立 Bot 和主线程，禁止复用私聊的会话、记忆和备用投递地址。只有平台确认的主人点名或回复 Bot 才能进入。群里其他人不能借用主人的身份发起任务。群聊的授权隔离依赖产品正确分配 Seat。桌面和 Web 界面、凭据保险库及授权选择归产品。

外部连接使用 `chat/<bot 十六进制>/<会话 JSON 十六进制>`，会话保留种类和平台 ID。原路回复必须匹配消息里的地址。租户来自已认证的调用者。无法确认收件的发送返回 Unknown。适配器掌握外部确认时机，进程退出时未交给 Host 的消息可能丢失。需要 Telegram 存好才确认的产品继续使用原生私聊入口。
