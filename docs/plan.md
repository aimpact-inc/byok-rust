# 开发计划

每个里程碑写明做什么、怎样算完成。完成的标准是能跑的证据。进度记在 GitHub issue。

```mermaid
flowchart LR
  M0[M0 骨架] --> M1[M1 runtime 接缝]
  M0 --> W[wire v9 payload 和加密]
  M1 --> M2[M2 设备端]
  W --> M2
  M2 --> M3[M3 协调端]
  M3 --> M4[M4 下游切换]
  M4 --> M5[M5 带回 TS 版]
```

M1 和 wire 可以并行，两边不改同一个 crate。

## M0 骨架

内核、store、wire 帧、runtime 合约、依赖检查。已经在仓库里。

完成标准：README 里的四条命令全部通过。

## M1 runtime 接缝

风险最高，所以最先做。它要回答一个问题：`oar` 和 pi-rust 能不能在不 fork、不大改的前提下守住我们的约束。两个上游都在并行开发。

| 工作包 | crate | 内容 | 完成标准 |
| --- | --- | --- | --- |
| M1-1 | `byok-platform` | 进程树：POSIX 进程组加残留扫描；Windows 先挂起、放进 Job，再恢复 | 对 worker 和设备各做一次 SIGKILL，三个系统上都没有残留进程 |
| M1-2 | `byok-worker` | 设备与 worker 之间的管道协议，key 只走管道 | 用标记 key 检查环境变量、命令行、子进程环境、scratch 目录和日志，全都找不到 |
| M1-3 | `byok-worker` | `oar` driver，先做 Codex，再做 Claude Code | 真实 CLI 加本机回环模型，通过 `check_runtime`；Host 的 MCP 工具能被调用；恢复会话后历史还在 |
| M1-4 | `byok-worker` | pi-rust 的 RPC driver | 同上；另外 `ToolGate` 拒绝的调用没有执行 |
| M1-5 | `byok-worker` | 给 pi-rust 用的文件和命令工具 | 路径不能逃出 workspace；取消后命令的子进程全部结束 |

依赖：M1-1 → M1-2 → M1-3 和 M1-4 → M1-5。M1-3 和 M1-4 可以并行。

M1-4 可以先对着模拟厂商做原型，正式接入的时机以 pi-rust 的 PRD 里程碑为准。另外要它补四项：[失败结果带结构化原因](https://github.com/Ancienttwo/pi-rust/issues/8)、[接受 JSON Schema 2020-12](https://github.com/Ancienttwo/pi-rust/issues/9)、[不在工作目录写文件](https://github.com/Ancienttwo/pi-rust/issues/10)、[发布可固定版本的可执行文件](https://github.com/Ancienttwo/pi-rust/issues/11)。

## wire v9

| 工作包 | 内容 | 完成标准 |
| --- | --- | --- |
| W-1 | 任务类 payload：offer、claim、started、progress、complete、fail、decline、cancel、steer、approval | golden 全部往返；`packages/protocol/src` 里每条 `refine` 有一个反例，结果与 TS 解码器一致 |
| W-2 | 其余 payload 和 HTTP 请求体 | 同上，加 46 行 HTTP golden |
| W-3 | 设备证明、断言、规范 JSON | TS 的签名向量逐字节一致 |
| W-4 | HPKE、加密任务、直连通道 | TS 的加密向量全部通过；篡改后失败，不退回明文 |

W-1 和 W-3 是 M2 的前提。W-2 和 W-4 可以晚些。

## M2 设备端

对端是 TS 的 `createByokServer`，固定在 0.57.0。

| 工作包 | 内容 | 完成标准 |
| --- | --- | --- |
| M2-1 | 设备身份、配对、系统密钥库 | 与 TS 服务端配对、续期、吊销都成功 |
| M2-2 | 设备端状态机，放进 `byok-kernel`。以 TS 的 `task-runner/reducer*.ts` 为依据 | 穷举测试；TS 的 reducer 用例导出后结果一致 |
| M2-3 | 本地账本、收发、游标 | 在每个持久写入点杀进程再启动，不重复执行、不丢终态 |
| M2-4 | Agent home、单写者锁、workspace 检查 | 两个设备进程抢同一个 home，只有一个成功；符号链接逃逸被拒绝 |
| M2-5 | MCP 网关和工具授权 | 吊销后的下一次调用被拒绝 |
| M2-6 | `byok-cli` 无界面运行 | 在没有 Node 的机器上跑完一次 Codex 任务和一次 Pi 任务 |

完成标准：同一组任务分别跑 TS 设备端和 Rust 设备端，服务端读到的结果一致。

## M3 协调端

| 工作包 | 内容 | 完成标准 |
| --- | --- | --- |
| M3-1 | Run、重试和排队，按行存储 | 历史增长到 10 倍，一次命令读写的行数不变 |
| M3-2 | HTTP 接口和认证，租户只取自已认证主体 | TS 设备端 0.57.0 能连上并跑完整组任务 |
| M3-3 | Postgres 后端 | 通过与 SQLite 相同的检查，另加并发认领 |
| M3-4 | 内容存储，读取方必须校验摘要 | 被换掉内容的 blob 被拒绝 |
| M3-5 | 扩展注册表：工具、动作、连接 | 用一个只读工具集和一个有写入的动作验证，后者在丢失回执后不会重复写 |

## M4 下游切换

先无界面设备（Salesko 的 local agent），再桌面（AiphaBee）。桌面界面已经是 Rust，它和 Host 之间怎么连，开工前写 ADR。

完成标准：两个产品的真实流程、重启恢复和约定负载都通过；旧写入者先停。

## M5 带回 TS 版

在 TS 仓里做，每项一个 PR，行为不变。做法和理由见 [ADR-0007](adr/0007-carry-results-back.md)。

| 工作包 | 内容 | 完成标准 |
| --- | --- | --- |
| M5-1 | `byok-kernel` 导出状态规则的数据文件，TS 仓整份引用 | 改动内核的任意一条转移，TS 仓的检查会失败 |
| M5-2 | TS 版只留一处状态规则，三份 `task-attempts` 改成只比较版本 | 数据文件全部通过；三个 store 里没有状态判断 |
| M5-3 | 受理和终态改成一次提交 | 在每个写入点中断，都不留下半成品 |
| M5-4 | Host 账本按行存储 | 历史增长到 10 倍，一次命令读写的行数不变 |
| M5-5 | 设备端改成显式状态机 | `daemon/` 里没有 `this['…']`；合约检查的场景全部通过 |
| M5-6 | 产品功能移出协议包和设备端，连接器改用注册表 | 加一个连接器不改数据库结构；AiphaBee 和 Salesko 能升级 |

依赖：M5-1 → M5-2 → M5-3。其余三项可以并行。M5-6 会改公开接口，要跟一次 MINOR 发布。

完成标准：两个版本跑同一份数据文件，结果一致；TS 版的产品源码净减少。

## 什么时候停

出现任何一条就停下来重新决定，不靠延期解决：

- M1 要守住约束，就得 fork `oar`，或者 pi-rust 的 RPC 给不出必需的信号。
- M2 结束时，仍有必需的 v9 行为对不上。
- 任一下游切换后还得自己留一份执行逻辑。
- TS 仓换到 wire v10，而 Rust 版还没过 M2。

停下之后，已经验证的状态规则仍可以按 M5-1 到 M5-3 带回 TS 版，M1 的 `byok-platform` 仍可以给 TS 设备端当 helper 用。

## 要 owner 定的事

| 问题 | 建议 | 最晚 |
| --- | --- | --- |
| 切换时用户的本地数据 | 重新开始并重新配对，沿用 TS 版的做法。桌面聊天记录单独做一次性导入 | M2 开工前 |
| Bot 协作规则放哪 | 先放 AiphaBee。出现第二个使用方再提进 SDK | M4 开工前 |
| Salesko 的 Workers 协调端 | M3 期间保留 TS 版，两边说同一个 v9。M3 之后再评估 Rust/WASM | M3 结束时 |
| TS 仓的方向文档 | `product-direction.zh-CN.md` 写着沿用 TypeScript Host。本计划获批后，在 TS 仓补一份 ADR，写明先完成 Rust 版、再按它重构 TS 版 | 本计划获批时 |
