# byok-rust

本分支的项目代码采用 [AGPL-3.0-only](LICENSE)。另见[商业授权](COMMERCIAL.md)和[贡献协议](CONTRIBUTING.md)。 BYOK Wire 协议规范正文采用 [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)，范围见[授权说明](COMMERCIAL.md)。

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

## 本机 Brain 安装和更新

把同一构建的 `byok` 和 `byok-worker` 放在一起，无需配对即可执行：

```sh
byok brain check opencode
byok brain install opencode
byok brain update opencode
```

桌面端可用 `byok_device::worker::Workers::maintain_brain` 查询单个 Brain。用户点安装时传 `BrainAction::Install`，点更新时传 `BrainAction::Update`。只在 `Installable` 时提供安装。已有 CLI 不重复安装。查新可能访问厂商网络，`update_available` 为空代表未知。只有 `can_update` 为真时才提供原生更新操作。

安装使用当前 OAR 提供的官方安装渠道，版本由厂商在该渠道发布，安装后重新探测。支持的 Brain 有 `codex`、`claude`、`agy`、`grok`、`opencode`（v2）和 `dsh`（仅安装），实际可用性取决于平台和安装方式。内置 Pi、指定了 `program` 的 CLI 和没有 OAR 安装器的 Brain 需单独管理。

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

## 下游应用的 Windows 安装包

SDK 源码和四个平台的 ZIP 都带有 `scripts/nsh-setup.py`。它用 Python 标准库下载并校验 [NSH Setup v0.1.2](https://github.com/huacnlee/nsh-setup/releases/tag/v0.1.2)，解压到临时目录，仅为本次构建把编译器放在 PATH 首位。构建结束后清理工具并返回子进程的退出码。SDK 自身不生成安装包。

在下游项目目录中运行。下面的 `$sdk` 指向 SDK 源码根目录或 ZIP 解压目录。仅在 Cargo.toml 中声明 Git 依赖不会把脚本安装到 PATH。

```powershell
# 用下游自己的安装脚本
python "$sdk/scripts/nsh-setup.py" iscc /Odist app.iss

# 在 BOKi 仓库中运行完整的 Windows 打包流程，仍需满足 BOKi 的其他构建要求
python "$sdk/scripts/nsh-setup.py" python scripts/package-desktop.py --out dist

# 离线时单独提供对应构建机的官方原始压缩包，校验规则相同
python "$sdk/scripts/nsh-setup.py" --archive .\nsh-setup-windows-x86_64.zip iscc /Odist app.iss
```

构建机支持 Windows x64、Linux x86_64 和 Apple Silicon macOS，建议使用 Python 3.12 以上。Intel Mac 的 SDK ZIP 也包含脚本，但上游未提供该主机的编译器。应用名称、版本、安装内容和签名由下游控制。

## 发布

1. 改 `Cargo.toml` 的 `version`，合进 `main`。
2. 在 `main` 上手动触发 `Release draft` 工作流。它给四个平台各打一个 zip，装着 `byok`、`byok-worker`、许可证和下游打包脚本，再建一个带 `SHA256SUMS` 的草稿。设备只从自己所在的目录启动 `byok-worker`，两个程序要放在一起。
3. 核对草稿，写好说明再公开。公开时才建标签。

程序没有签名。内置 Pi 用的 `pi-runtime` 不在 zip 里，要从[它的发布页](https://github.com/aimpact-inc/pi-runtime/releases)下载 [manifest.json](crates/byok-worker/src/pi/manifest.json) 固定的那个版本。
