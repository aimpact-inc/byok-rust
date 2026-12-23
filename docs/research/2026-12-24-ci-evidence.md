# M2、M3 和 Bot 协作的全量运行

2026-12-24 在 main 的 `884d812` 上手动触发，16 个 job 全绿，没有重跑，全部跑在同一个提交上。它证明的是下表各 job 跑过的东西，不等于这几个里程碑已经完成，见[没有覆盖的](#没有覆盖的)。

| 工作流 | 运行 |
| --- | --- |
| `CI` | [51429620905](https://github.com/aimpact-inc/byok-rust/actions/runs/51429620905)，从第一个 job 开始到最后一个结束 9 分 31 秒 |
| `TypeScript server` | [51431498485](https://github.com/aimpact-inc/byok-rust/actions/runs/51431498485) |
| `TypeScript device` | [51432053847](https://github.com/aimpact-inc/byok-rust/actions/runs/51432053847) |

## 每个 job

真实 agent 是 Codex 0.179.0、Claude Code 2.1.353 和 pi-runtime 的 `8aa3b18`，对着本机回环的假模型，用不值钱的 key。TS 包都是已发布的 0.57.0。

| job | 系统 | 用时 | 跑了什么 |
| --- | --- | --- | --- |
| `check` | Linux | 9:23 | 格式、clippy、整个 workspace 的测试（包括 Bot 规则的穷举和在每次提交前后强杀）、crate 依赖方向和 wasm 编译、导出的状态规则、cargo-deny |
| `platform` | Windows | 8:02 | `byok-platform`、`byok-runtime`、`byok-worker`、`byok-device`、`byok-cli` 的测试；用默认根目录的设备跑完脚本 agent 的任务 |
| `lint-windows` | Windows | 2:03 | 同样五个 crate 的 clippy |
| `secret-service` | Ubuntu 22.04 | 0:51 | 真实 gnome-keyring 里的密钥，包括写到一半被杀 |
| `secret-service` | Ubuntu 26.04 | 0:59 | 同上 |
| `service` | Linux | 2:22 | 真实 systemd 用户服务里的 `byok run` |
| `postgres` | 16 | 1:22 | 与 SQLite 相同的 store 检查，另加并发认领和两个 Host 共用一个库 |
| `postgres` | 18 | 1:23 | 同上 |
| `agents` | Linux | 4:48 | 真实 Codex 和 Claude Code 的 driver 检查；经过设备和 Host 的六个场景各跑一遍：任务、强杀后报告、已存的结果只送一次、结果文档、Host 的说明、Bot 的一轮和停止 |
| `agents` | Windows | 6:30 | 只有 driver 检查 |
| `pi` | Linux | 4:12 | 真实 pi-runtime 的 driver 检查和同样六个场景；在没有 Node、没有外网的容器里各跑一个 Codex 任务和一个 Pi 任务 |
| `pi` | Windows | 5:04 | 只有 driver 检查 |
| `interop` | Linux | 0:41 | `byok-wire` 和 TS SDK 双向互读 |
| `cloud` | Linux | 4:03 | 这里的设备和已发布的 TS 设备各跑十个场景，对着已发布的 `@byok-sdk/cloud`、真实 Postgres 18 和签名地址的对象存储，Host 读到的一致 |
| `pairing`（`TypeScript server`） | Linux | 1:16 | 这里的设备对着已发布的 `@byok-sdk/server`：配对、续期、吊销、做完一个任务 |
| `device`（`TypeScript device`） | Linux | 2:03 | 已发布的 `@byok-sdk/client` 对着这里的 Host：配对、续期、任务、重启后补送、吊销 |

## 没有覆盖的

每个 `#[ignore]` 的测试都有 job。下面这些没有：

- **macOS**：这次没有跑 `macOS` 工作流。它也不含真实 agent 和 launchd 服务；计划把完整的 macOS 验收放在第一个产品切换之前。
- **Windows 上经过设备和 Host 的真实 agent**：`real_task` 的真实 agent 场景用 Unix 的程序查进程，Windows 上没有写。那里只有 driver 检查和脚本 agent 的场景。
- **Windows 上的 `byok-host`、`byok-store` 和 `byok-bot-collaboration`**：只在 Linux 上测。
- **M2-3d 的密封内容**：#159、#166 和 #174 还没有合入。
- **真实的模型服务和真实账号**：所有场景都用假模型。
