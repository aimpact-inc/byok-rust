# ADR-0014 Salesko 的协调端与 Postgres 同区运行

**已由 [ADR-0027](0027-desktop-cutover.md) 取代。** 以下为原始决定和验证边界，部署与切换条件已退出开发计划。

[问题 #266](https://github.com/aimpact-inc/byok-rust/issues/266) · [本机验证和复现步骤](../research/2026-12-24-salesko-native-host.md)

## 决定

Salesko 的设备端和协调端都用 Rust。协调端以原生进程常驻在 Postgres 所在的区域，使用现有的 `byok_host::http::App` 和 `PostgresStore`。前面的 Worker 只转发 HTTP 请求和应答。认证、租户隔离、任务状态、幂等和重试仍由 Host 处理。Worker 不写库，也不替 Host 确认任务。

按两个 Host 实例设计。它们连接同一个 Postgres，使用同一个持久的结果和对象存储。容量规划要给每个 Host 的连接池和专用监听连接留位置。不得把实例的临时磁盘当作两个 Host 都能读到的存储。本机测试用共享目录，不能据此认定跨机器的存储已经验收。

## 为什么这样放

[ADR-0010](0010-postgres-store.md) 要求会话设置和持续的 LISTEN 连接。每次提交可能需要多次数据库往返。[Hyperdrive](https://developers.cloudflare.com/hyperdrive/reference/supported-databases-and-features/#unsupported-postgresql-features) 不支持 LISTEN 和 NOTIFY。原生 Host 可以直连 Postgres，沿用同一套事务与通知实现。支持其他产品在 Workers 上使用 TS SDK 的决定不变。

[Cloudflare Containers](https://developers.cloudflare.com/containers/concepts/architecture/) 能从 Worker 转发到容器中的 HTTP 进程，值得作为原生程序的另一种运行环境。它的[区域限制](https://developers.cloudflare.com/containers/concepts/placement/)无法证明与某个数据库处在同一机房。还没有在远端验证到数据库的连接、实例休眠后重新监听和空闲期间的定时唤醒。暂不以容器为首个部署目标。改用它之前要测这三项，并重跑同一组故障测试，无需另写 store。

## 故障时

- Worker 不可用时，设备保留未确认的消息并在恢复后重送。没有应答无法判断 Host 是否已经提交，提交方重用原来的请求键和内容。
- 一个 Host 不可用时，从健康实例中选择另一个。两者都不可用时返回暂时失败。转发端不编造任务结果。测试由客户端选择备用地址，未验证生产负载均衡。
- Postgres 断线时不能把无法确认的提交当作失败后重新派发。以同一个键读回或重放。监听连接恢复后唤醒等待者并回查库，通知只用于缩短等待时间。
- 旧版 v1 与新版 v9 的切换按 [ADR-0001](0001-new-repository-and-replacement-order.md) 先停旧写入者，使用独立数据和重新配对。这里的两个实例都运行同一版 Rust，不能用 TS 和 Rust 双写代替它们。

## 费用和上线条件

以 [DigitalOcean Basic 的按月标价](https://www.digitalocean.com/pricing/droplets) 为例，两台各 1 vCPU、1 GiB 的机器每台每月 6 美元，合计每月 12 美元。仅用于比较常驻计算费用，未指定供应商，也未实测这一规格能承载产品峰值。还要单列 Worker、数据库、共享存储、流量和负载均衡的费用。

部署前需在目标区域验证实际负载下的延迟和连接数、共享结果读回、转发中断和备用实例接管。此决定不批准部署、购买资源或切换用户数据。
