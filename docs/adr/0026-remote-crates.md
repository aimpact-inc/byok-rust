# ADR-0026 手机连接桌面的通道归 SDK，手机能做什么归产品

关联：[ADR-0006](0006-sdk-and-product-boundary.md)、[ADR-0017](0017-in-process-host-transport.md)

## 决定

手机连进桌面应用的机制收进 SDK，分成两个 crate：

| crate | 管什么 |
| --- | --- |
| `byok-remote` | 配对、监听、限速、撤销、加密会话、分块和心跳、连接中继、局域网直连，以及手机这一侧的连接 |
| `byok-relay-wire` | 桌面和中继之间的合约：房间地址、`HostHello` 的签名和验证、消息和关闭码 |

留在产品仓的是：手机能调用哪些方法、每个方法的结果和事件怎样过滤、界面、中继服务端和它的唤醒推送。

1. **产品只实现一个接口。** `PhoneBridge::admit` 收到方法名和参数，或者拒绝，或者交回一个可以执行的调用，并说明它是读还是写。`PhoneBridge::event` 决定一个事件给手机看什么，`None` 就是不给。两个方法都没有默认实现。
2. **通道不认识任何方法名，也不过滤内容。** 交给手机的 JSON 都是产品包成 `ForPhone` 的。
3. **撤销和写入排成一个顺序。** `Access::Write` 的调用拿到提交许可才执行。撤销先等正在执行的写入结束，再返回；之后的写入一律不执行。读取不让撤销等待，撤销之后也不再送出它的结果。
4. **默认全关。** 监听只绑 `127.0.0.1`，能配置的只有端口。中继和直连各自另外打开。直连只接受已经配对的手机，不提供配对的路径。
5. **中继的合约只有一份。** 权威是 `byok-relay-wire`。用别的语言写的中继服务端，用 `crates/byok-relay-wire/tests/golden/host-hello-v1.json` 检查自己的验签。

`byok-remote` 在 iOS 和 Android 上只编译手机这一侧，不带 `byok-platform`。

## 理由

- 配对、监听、限速、撤销在两个下游各有一份：AiphaBee 桌面版从 TS 版的 `examples/desktop-bot-app` 复制，Boki 又移植了一份。它们满足 [ADR-0006](0006-sdk-and-product-boundary.md) 的第一个条件。
- 中继、直连和分块目前只有 Boki 在用。owner 在 2026-12-27 定为 SDK 的核心功能，因为它们和前一组共用同一个会话、同一份撤销记录。拆开以后，每个产品要自己证明一遍撤销对每条路都有效。
- 方法和过滤留在产品，因为它们说的是产品的数据。SDK 给一份默认的过滤，就要认识对话和卡片的字段。
- 合约单独成一个 crate，是为了挡住一类能力（[ADR-0002](0002-crate-topology.md) 的第一条）：中继不该能解密。`byok-relay-wire` 不依赖别的 byok crate，所以只依赖它的中继服务端里没有解密的代码。用 Cargo feature 做不到这一点：同一次构建里只要有一个 crate 打开它，大家就都有了。

## 没有选

- **放进 `byok-host`。** Host 要能编译到 WASM，不开 socket。手机也不需要 Host。
- **让手机直接用 `App::handle`。** 那是设备和 Host 之间的 wire v9。手机不是一台设备，拿不到它的凭据，也不该看到它的内容。[ADR-0017](0017-in-process-host-transport.md) 不变。
- **由 SDK 列出允许的方法，产品补充。** 每加一个方法都要改 SDK。
- **把中继服务端也收进来。** 它要部署和运维，还带着厂商的推送。目前只有一个使用方。

## 代价与约束

- 线上的字面值带着来源产品的名字：`__bokiChunk`、`__bokiRoutes`、`__bokiPing`、`__bokiPong`，以及签名的域 `boki-relay-host-auth-v1`。已安装的手机和已部署的中继都认它们，所以原样保留。要改名就换协议版本，手机、桌面和中继一起换。`User-Agent` 也是原来的 `BokiRemote/0.1`，没有服务端读它，可以单独改。
- `hostKeyId` 的算法在 `byok-relay-wire` 和 `byok-wire` 各有一份，这是不让前者依赖后者的代价。`byok-remote` 有一个测试让两边算同一对公钥。
- `phones.json`、`revocations.json` 和 `host/remote-port` 的格式与 TS 版相同，换过来不丢配对。`remote/` 目录不能跟着 Host 的备份一起恢复，否则撤销过的手机会回来。
- 产品改用这两个 crate 之前，它自己的那一份还在。改用时在同一个变更里删掉旧的。
- 从真实手机经过公网中继的验收由产品做，这里只有本机进程内的证据。
