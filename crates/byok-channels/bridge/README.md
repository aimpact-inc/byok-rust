# 聊天连接

`byok_channels::Channels::open` 启动一个本地 Node.js 24 子进程。它只加载选中的聊天适配器。Rust Host 使用原来的 Inbox、Desk、Messaging 和 outbox。应用内聊天也走这条路。没有使用这些渠道的程序无需安装 Node。

## 准备

在此目录执行以下命令。需要 Git、tar 和官方 Node 24 以上版本。Windows 可以用 node prepare.mjs 代替 sh prepare.sh。

```sh
npm ci --ignore-scripts
sh prepare.sh
node --test session.test.mjs
cargo test -p byok-channels --locked --test channels local_chat_round_trip -- --ignored
```

构建用的源码固定在 [Mingle 1b2e52a](https://github.com/earayu/Mingle/tree/1b2e52afb4cc20fba4f67230e8e1b063d6267e15/src/channels)。已有该提交时可执行 `sh prepare.sh /path/to/Mingle`。源码里的 Telegram 转发和飞书合并转发通过 forwarded.patch 标注为引文。请在构建机准备，运行时无需访问源码仓库。

## 桌面打包

从 Cargo metadata 找到 byok-channels 的目录。使用目标平台官方 Node 发行包运行 `node bridge/package.mjs <空目录绝对路径> [Mingle 仓库]`。命令不写入 Cargo checkout，只从指定提交导出适配器，按锁文件安装依赖，复制 Node 和许可证，用随包 Node 离线加载每个渠道的向导。非 macOS 验证 iMessage 明确拒绝。产品应整体分发输出目录，按平台给其中的 node 或 node.exe 签名。

将 BYOK_TEST_CHANNEL_BUNDLE 设为输出绝对路径后运行上面的 local_chat_round_trip，验收包内向导、Host 收发和断开后立即重连。外部平台真号收发需另验。

## 从创建到收发

1. 将同一个 `Arc<Channels>` 交给 Host 作为 Platform。用受信任的 Node 和 main.mjs 绝对路径、App、已认证的 TenantId 以及该 Host 的 Inbox 调用 `channels.open`。每个连接独占一个 Chat，持续消费 `chat.next().await`。丢弃 Chat 会请求停止连接。立即重连同一账号前应等待 chat.close().await 成功。事件流结束代表进程关闭，不能据此认定投递成功。
2. 根据 Event::Guide 展示 method、manual、url 和 actions。字段 key 和 secret 由适配器提供。扫码调用 `chat.start(agent, None)`，手工填表传 `Some(BTreeMap)`。Progress 中的 qr_ready 包含 qrContent 和 expiresAt，needs_code 用 `chat.code` 回答。等待管理员批准时保留连接，等 Ready 再允许收发。
3. Save 包含完整凭据。只保存到该租户、平台和机器人的私有保险库，同一连接再次 Save 时覆盖。恢复用 `chat.resume(saved)`。Claim 的验证码只在主人的本机界面展示，十分钟内在私聊输入，五次错误后失效。禁止将 Save、Claim、二维码或验证码写日志、交给模型或放入命令行。
4. 通过 Owner 事件把平台用户 ID 绑定到产品中已认证的主人。Desk::seat 按租户、平台、机器人和用户 ID 返回 Seat。群和话题还要按 Account.address 在 Desk::group_seat 明确授权，使用隔离的 Bot 和主线程。默认拒绝群消息。Desk::heard 收到回合后唤醒 Host，回复由原 outbox 投递。
5. 应用内聊天在登录后使用 App::Local，agent 参数是稳定且唯一的连接 ID。用 `chat.post(text)` 发消息，Answer 返回文字和回复目标。可运行的 Rust 示例见 [local_chat_round_trip](../tests/channels/main.rs)。

| App | 接入 |
| --- | --- |
| WeChat | 扫码，必要时输入手机验证码 |
| WeCom | 扫码或 botId、secret |
| Feishu | 扫码、桌面链接或 appId、appSecret |
| DingTalk | 扫码、桌面链接或 clientId、clientSecret |
| Qq | appId、appSecret（扫码组件标为 UNLICENSED，不随包分发） |
| Slack | botToken 和 appToken |
| Discord、Telegram | token |
| IMessage | 仅 macOS 自聊。用 setup(None) 查询权限，用户主动选择后用 setup(Some(action)) 触发设置 |
| Local | 已认证的应用内主人，无外部凭据 |

原生 Telegram 和 Discord 私聊与子进程不可同时监听同一个机器人。接收端只交给 Host 文字，不下载外部附件。

## 发送图片、文件和流式回复

默认发送文字。产品在 `Words::presentation` 按租户与投递 ID 查询持久授权。只有 `Approved` 的租户、投递 ID、平台和完整目标地址与本次发送一致，才交给该连接。授权缺失或撤销时返回 `Denied`，重试时也要复核。群授权不能用私聊授权代替。审批只走 Host 的原卡片与主人身份校验，聊天文字不能批准操作。

- `Media::File` 接收一个文件名和字节，大小上限取 8 MiB 和适配器声明值中较小者。仅在支持上传时暂存，首段带附件，回执后清理。Local 的 `Event::Answer` 包含 `files` 数组中的 `name` 和 `base64`。长文按平台 UTF-16 上限拆分。已送达部分文字或附件被丢弃时返回 `Unknown`，不整条重发。
- `Media::Live` 只用于支持编辑的原消息回复。产品用 watch 发送进度，在 Host 的 15 秒发送期限内释放发送端，以本次投递的正文结束同一张卡。正文和首次进度各限一段，后续空白或超长更新会提前结束。平台不支持时拒发，不改发私聊。

## 私聊选择 Bot

新连接由产品绑定 Main Bot。主人在私聊发送 `/switch`，产品收到 `Event::Switch`，按 Main 在前返回当前可用的私聊 Bot。发送 `/switch 2` 时，SDK 按这个连接最近展示的列表查出稳定 ID，产品再次核对资格、写入绑定后调用 `request.respond`，返回实际绑定和最新名单。不能持久化时保留原绑定。普通数字仍是消息。

菜单只用于本次连接的同一主人和地址，十分钟过期。切换不重开平台连接，不改变已发起的任务或群授权。Local 的连接 ID 也应独立于所选 Bot。群、话题、转发和未经授权的请求不会得到名单或改变绑定。
