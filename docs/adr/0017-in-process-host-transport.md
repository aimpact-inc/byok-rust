# ADR-0017 桌面端进程内 Host 传输

关联：[plan.md M4](../plan.md#m4-下游切换)（“桌面界面已经是 Rust，它和 Host 之间怎么连，开工前写 ADR”）

## 决定

在 `byok_device::http::Client` 内部增加 `Network` / `InProcess` 传输分派，不改 wire v9，也不引入 `byok-device -> byok-host` 的依赖（保持 [architecture.toml](../../architecture.toml) 的拓扑不变）。

1. **内部传输枚举。** `Client` 持有：
   - `Network(reqwest::Client)`：沿用现有网络路径，`Client::new(server_url)` 构造。
   - `InProcess { handler, external_https }`：由 `Client::in_process(handler)` 构造，直接调用进程内的异步 `http::Request<Full<Bytes>> -> http::Response<B>` 处理函数（例如包一层 `byok_host::http::App::handle`）。
2. **固定虚拟 origin。** `InProcess` 客户端使用公开常量 `IN_PROCESS_ORIGIN = "https://byok.internal"` 作为 `origin()`。`Identity::open_with_client(root, product_id, client, secrets)` 将 `Settings.server_url` 设为 `client.origin()`，使 key store 的 `Entry` 绑定到 `https://byok.internal`，不会与网络 Host 的配对混用。`Identity::open` 复用同一构造路径。
3. **共享外层语义。** `Client` 只有一套外层实现，同时覆盖 `Network` 和 `InProcess`：
   - `address()` 的同源 / `https` 校验；
   - `within(deadline, ...)` 的超时控制；
   - drop 取消：丢弃 `send()` / `download()` / `upload()` future 时直接丢弃进程内 handler future 与流式响应体，不另起脱离任务；
   - 通过 `http_body_util::BodyExt::frame` 逐帧读取并强制 `max_answer_bytes` 上限，绝不在检查上限前缓冲无界响应体；
   - `Retry-After` 的 `pause()` 解析；
   - 不回显 URL、凭据或服务端内部错误文本的 `HttpError`（进程内响应体出错时仅报告流失败，与 hyper 断开连接的行为一致，完整内部错误仍由 Host 侧 `Environment::failed` 接收）。
4. **外链 Blob 显式 opt-in。** `InProcess` 客户端默认 `external_https: None`。同源地址（含相对路径 `/byok/blobs/...` 与 `https://byok.internal/...`）走进程内 `handler`；外部 `https://` 预签名 Blob 地址默认 fail-closed，返回 `HttpError::ServerUrl(...)`，不访问网络也不调用 `handler`。只有调用方显式调用 `Client::with_external_https()` 后，外部 `https://` 才经禁用重定向的 `reqwest::Client` 访问；非 `https://` 的跨源地址始终拒绝。
5. **单写者互斥与 `byok service`。** 进程内设备与 `byok service`（以及另一个桌面实例）共用同一 `DeviceRoot` 文件锁。同一个 `device_root` 同时只能被一个写者打开，第二方打开时得到 `HomeError::Busy`；崩溃重启后的 `DeviceRoot::recover()`、`Executions::open` 与 journal/mailbox 恢复路径完全不变（I7/I8/I9）。
6. **复用范围。** AiphaBee Desktop 与 Boki Desktop 共用这一传输层：各自在组合根把本地 SQLite 版 `byok_host::http::App` 包装进 `Client::in_process`，零监听端口、零本机回环 HTTP 服务，也不需要在桌面端维护端口分配、回环鉴权或代理绕过逻辑。需要直连远程对象存储预签名 URL 时再显式调用 `with_external_https()`。

## 为什么这样放

- `byok_host::http::App::handle` 已经是“收 `http::Request<B>`、回 `http::Response<Answer>`、不开 socket、不启任务、不读时钟”的纯入口，只差设备侧去掉回环 TCP 这一层。
- 接缝放在 `byok_device::http::Client` 内部，而不是再包一层 `Transport` trait：现有 `identity`、`connection`、`blobs` 全部经 `identity.client()` 发请求，只需要在 `Identity` 增补一个 `open_with_client` 入口即可复用整套配对、续期、长轮询、消息投递、Blob 与任务执行逻辑。
- 如果改走 `127.0.0.1:0` 回环端口，需要额外处理端口占用、防火墙弹窗、环境变量代理（`NO_PROXY`）、进程外窥探与停机排空；固定 `https://byok.internal` 的进程内调用没有这些问题，同时还能在单元测试里直接证明零 TCP 端口绑定。
- 外部 `https://` 改成显式 opt-in，避免误把纯本机桌面应用变成隐式出网客户端。

## 没有选

- **本机回环 HTTP（`http://127.0.0.1:<port>`）。** 多一次序列化和 socket 开销，引入端口与权限面，且 drop 取消依赖连接关闭传递。
- **在 `byok-device` 直接依赖 `byok-host`。** 违反 `architecture.toml`，会让仅连接远端 Coordinator 的设备端二进制带上 Host 与调度实现。
- **跳过 `Client` 直接调用 `App` 方法。** 会绕开 wire v9 的编解码、幂等、鉴权与令牌续期路径，导致桌面端和远端 Host 行为分叉。

## 代价与约束

- `byok-device` 增加 `bytes`、`http`、`http-body` 三个直接依赖（均已在 workspace `Cargo.lock` 中被 `byok-host` 使用）。
- 进程内 `Client::in_process` 仅服务单一进程内的 Host 实例；跨进程共享同一 `device_root` 时仍由 `DeviceRoot` 锁拒绝并发写入。
- Host 若被外部设备或浏览器访问，仍走独立网络进程和 `Client::new`；两者共用同一份 wire v9 协议与 `App::handle`。
