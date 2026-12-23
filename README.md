# byok-rust

byok SDK 的 Rust 版：产品把任务派给用户设备上的 coding agent，agent 用用户自己的账号和模型 key 干活。

它重写 [TypeScript 版 byok-sdk](https://github.com/aimpact-inc/byok-sdk)，并在重写时清掉技术债。完成后，这里验证过的结构再带回 TS 版。目前只有架构骨架，不能用于产品。

| 想知道 | 看 |
| --- | --- |
| 产品边界和不可破坏的约束 | [docs/spec.md](docs/spec.md) |
| crate 怎么分、一次任务怎么走 | [docs/architecture.md](docs/architecture.md) |
| 为什么这样定 | [docs/adr/](docs/adr/) |
| 先做什么、什么时候停 | [docs/plan.md](docs/plan.md) |
| TS 版的技术债和去向 | [docs/research/2026-12-23-ts-baseline.md](docs/research/2026-12-23-ts-baseline.md) |

## 现在有什么

| crate | 内容 |
| --- | --- |
| `byok-kernel` | 一次派发的全部状态规则，纯函数，对所有可达状态做了穷举测试 |
| `byok-store` | 状态和消息一次提交，SQLite 实现 |
| `byok-wire` | wire v9 信封帧，562 行 TS golden 逐字节往返；全部 payload 和 46 行 HTTP body 都有类型 |
| `byok-runtime` | 与 coding agent 的合约，每个 driver 都要过的检查，以及设备与 worker 之间的帧 |
| `byok-worker` | 每个 session 一个的 worker 进程；还没有真实 agent 的 driver |
| `byok-device` | 启动 worker，独占 device root 和 Agent home，与 Host 配对、换令牌；还不能收发消息 |

## 在 Linux 上

设备的密钥默认放进系统密钥库，需要装 `libsecret-tools`。没有桌面的服务器要指定一个只有本人能读的文件，见[规格](docs/spec.md#设备的密钥放在哪里)。

## 开发

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo xtask arch
```

`cargo xtask arch` 按 [architecture.toml](architecture.toml) 检查 crate 依赖方向，并确认纯 crate 能编译到 WASM。
