# byok-rust

[Brain 和 wire v10 的切换要求](docs/adr/0029-brain-and-chat.md) · [聊天连接和 onboarding](crates/byok-channels/bridge/README.md)

byok SDK 的 Rust 版：产品把任务派给用户设备上的 coding agent，agent 用用户自己的账号和模型 key 干活。

它重写 [TypeScript 版 byok-sdk](https://github.com/aimpact-inc/byok-sdk)，并在重写时清掉技术债。完成后，这里验证过的结构再带回 TS 版。还在开发，不能用于产品。

| 想知道 | 看 |
| --- | --- |
| 产品边界和不可破坏的约束 | [docs/spec.md](docs/spec.md) |
| crate 怎么分、一次任务怎么走 | [docs/architecture.md](docs/architecture.md) |
| 为什么这样定 | [docs/adr/](docs/adr/) |
| 先做什么、什么时候停 | [docs/plan.md](docs/plan.md) |
| TS 版的技术债和去向 | [docs/research/2026-12-23-ts-baseline.md](docs/research/2026-12-23-ts-baseline.md) |

## 有哪些 crate

每个 crate 归谁管什么、能依赖谁，写在 [architecture.toml](architecture.toml)，`status` 说明它是否已经存在。做到哪一步看 [issue](https://github.com/aimpact-inc/byok-rust/issues)，细节看各 crate 的模块文档。

## 在 Linux 上

设备的密钥默认放进系统密钥库，需要装 `libsecret-tools`。没有桌面的服务器要指定一个只有本人能读的文件，见[规格](docs/spec.md#设备的密钥放在哪里)。

## 开发

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo xtask arch
```

`cargo xtask arch` 按 [architecture.toml](architecture.toml) 检查 crate 依赖方向，确认纯 crate 能编译到 WASM，并核对公开接口的清单 [api.tsv](api.tsv)。改了公开接口就跑 `cargo xtask api` 重新生成它，别手改。每一列的意思见[架构](docs/architecture.md#公开接口的清单)。

## 发布

1. 改 `Cargo.toml` 的 `version`，合进 `main`。
2. 在 `main` 上手动触发 `Release draft` 工作流。它给四个平台各打一个 zip，装着 `byok`、`byok-worker` 和许可证，并给 Windows x64 生成 `byok-<版本>-x86_64-pc-windows-msvc-setup.exe`。`SHA256SUMS` 列出草稿里这五个文件的校验值。设备只从自己所在的目录启动 `byok-worker`，两个程序要放在一起。
3. 核对草稿，写好说明再公开。公开时才建标签。

程序和安装包都没有签名。内置 Pi 用的 `pi-runtime` 不随 zip 或安装包分发，要从[它的发布页](https://github.com/aimpact-inc/pi-runtime/releases)下载 [manifest.json](crates/byok-worker/src/pi/manifest.json) 固定的那个版本。

### Windows 安装包

[NSH Setup v0.1.2](https://github.com/huacnlee/nsh-setup/releases/tag/v0.1.2) 从 Windows zip 解出的文件生成安装包。默认安装到当前用户的 `%LOCALAPPDATA%\Programs\byok`，不修改 PATH。在 PowerShell 中运行 `& "$env:LOCALAPPDATA\Programs\byok\byok.exe" --version` 查看版本。

在 Windows 上本地打包时，把 `NSH_SETUP_DIR` 设为解压后含 `ISCC.exe` 的目录，在干净的工作树中运行：

```powershell
$env:RUSTFLAGS = '-C target-feature=+crt-static'
python scripts/package.py build --target x86_64-pc-windows-msvc --out target/dist
```

发布工作流会校验编译器的 SHA256，并在干净的 Windows runner 上加 `--check-installer`。它会实际安装、逐文件比对、启动两个程序并卸载。已有 byok 安装的机器上请勿加这个选项。
