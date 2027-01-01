# 产品规格

## 它做什么

产品（Host）提交一次工作。byok 把它派给用户的一台设备，设备用用户自己的 agent 和凭据执行，结果可靠地回到产品。

两种 Host 共用同一套执行规则，各自持有状态和授权：

- **Personal Host** 由用户管理，协调端和设备端在同一台机器上。
- **SaaS Host** 由厂商按租户管理，协调端在服务器上，设备通过网络连接。

## 词汇

| 词 | 含义 | wire v10 的名字 |
| --- | --- | --- |
| Tenant | 隔离边界，来自已认证的主体 | — |
| Installation | 某产品在某台机器上的一次登记 | `deviceId` |
| Agent | 拥有 home 和 session 的工作身份 | `agentRef` |
| Run | 产品提交的一次工作，持有重试策略 | —（Host 侧叫 intent） |
| Attempt | 把 Run 派给一个 Installation 的一次尝试 | `taskId` |
| Brain | 执行 Agent 会话的引擎 | `brain` |
| Executor | 认领 attempt 的 Brain | `executor.id` |
| Session | brain 的原生会话，不离开设备 | `sessionRef` |

重试会产生新的 Attempt。旧 Attempt 的报告只会落到旧 Attempt 上，所以不需要 epoch。

## 不可破坏的约束

| # | 约束 | 现在由谁保证 |
| --- | --- | --- |
| I1 | 一个 Attempt 最多被认领一次，认领后执行者不变 | 内核，已测 |
| I2 | 结果一旦可读就不再改变 | 内核，已测 |
| I3 | Host 取消之后到达的完成报告只作证据，不改变结果 | 内核，已测 |
| I4 | 状态和它产生的消息一起提交，或者都不提交 | store，已测 |
| I5 | 一个租户读不到、也改不了另一个租户的 Attempt | store，已测；从主体取租户在 M3 |
| I6 | 设备只在持久提交之后才确认收到 | `byok_device::mailbox` 和 `byok_device::tasks`，已测；加密的任务走同一条路，真实进程在执行中被杀的那一次也测了 |
| I7 | 设备重启后，可能已经开始的执行不会再次开始 | 内核和本地账本，已测 |
| I8 | 确认进程树已经全部结束，才释放 workspace | `byok-platform`：Windows 由内核的 Job 保证整棵树结束。Linux 和 macOS 只保证观察到过或仍有关联的进程已结束：macOS 上瞬间脱离的守护进程，以及 owner 和它的上级都被强杀前最后一次记录之后脱离的进程，可能漏掉。其余情况（`hidepid`、系统服务）见 `process_tree` 的模块文档 |
| I9 | provider key 不进环境变量、命令行、文件、日志和协议消息 | 设备到 worker 的管道，已测；worker 到 Codex 走它的标准输入，已测；worker 发给设备的文字里，key 换成 `[redacted]`，已测；Claude Code 只能从环境变量拿 key，所以不接受 byok 的 key，用自己的登录；worker 到 pi-runtime 走它的标准输入，已测 |
| I10 | 加密任务失败就是失败，不退回明文 | 设备一侧：`byok_device::sealed` 和 `byok_device::tasks` 的 `protect`，已测：客户端密封了输出的任务，设备发出的字节里没有 agent 的原文 |
| I11 | brain 做不到的选项会被拒绝，不会被悄悄忽略 | 合约，已测 |
| I12 | 同一个会话里，发给模型的工具、系统提示和已有的历史一字不变，新内容只加在后面；重开会话也一样 | Codex、Claude Code 和 pi-runtime，已测，包括重开会话；给 agent 的上下文，Bot 协作 B-3 |

I12 保护用户的账单。厂商只对和上次完全相同的开头按缓存价计费，开头一变，整段历史就按原价重算。日期、打开的文件、记忆这类会变的内容放进当次的消息。压缩历史必然会让缓存失效一次，所以只在需要时做。

有的厂商要先收到请求才会缓存，做法各不相同。走 OpenAI Chat 协议的服务尤其如此，所以启动参数要写明厂商（`Provider::vendor`）：不写的话，OpenRouter 上的 Claude 每一轮都按原价收费。

device 和 worker 用完 key 就清零自己的内存，包括管道两端编码和解码的缓冲。清不到的是 JSON 解析器、流的缓冲和 agent 客户端内部的副本，它们留到内存被重新使用。

I9 管不到 agent 自己写的文件：服务商的报错里如果带着 key，Codex 会把这段文字写进自己的 home。

模型如果把 key 拆成两半，中间夹一次工具调用，两半会原样发给设备：换掉 key 只看连在一起的文字，而工具调用要按顺序马上告诉用户，不能等后面的文字。

任务的结果文档从 agent 直接到网关，不经过换掉 key 的那一步。所以网关不收带 key 的结果，已测。模型先把 key 编码再写进结果，网关认不出。

I9 不承诺 agent 读不到 key。agent 与 worker 属于同一个系统用户，默认按用户自己的配置运行（见 [ADR-0004](adr/0004-runtime-contract-and-worker.md)）。

## 设备的密钥放在哪里

macOS 放在钥匙串，Windows 放在 Credential Manager。Linux 有两种，由运行机器的人选：

| 机器 | 用什么 | 需要什么 |
| --- | --- | --- |
| 有桌面 | 系统密钥库（Secret Service） | 软件包 `libsecret-tools`；用户已登录，默认密钥环已解锁 |
| 没有桌面的服务器 | 用户指定绝对路径的一个文件 | 目录已存在，权限 0700；文件权限 0600；两者都属于运行设备的用户，路径里没有符号链接 |

不指定路径就用系统密钥库。它用不了时直接报错，说明是没装 `secret-tool`、没有会话总线、没有默认密钥环，还是密钥环锁着。不会改用文件，也不会弹窗等人解锁。

写文件时进程被杀，旧内容或新内容完整留下一份，旁边可能多出一个 `.<文件名>.tmp`，里面是全部密钥，权限同样是 0600。下一次写入或删除会清掉它。

默认密钥环换过以后，同一个名字可能有两个条目，设备会报错。先解锁所有密钥环，再用 `secret-tool clear service <名字> account byok` 清掉再重新配对，名字是 `byok-device-` 加上 device root 里 `identity-slot` 文件的内容。

文件没有加密：能读到这块磁盘或它的备份的人就能拿到密钥。macOS 和 Windows 没有这个选项，它们在没有桌面时也有系统密钥库可用。

## 不做

- 不在云端执行 agent，不替用户保管 key。
- 不在 SDK 里放行业工具、具体连接器、报告、界面和品牌。聊天连接、账号认领和收发由 SDK 提供，见 [ADR-0029](adr/0029-brain-and-chat.md)。
- 不提供动态库插件接口。
- 不兼容 TS 版的本地数据库文件，也不和 TS 版共用同一个 store。
