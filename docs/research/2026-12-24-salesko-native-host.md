# Salesko 原生 Host 的本机验证

2026-12-24，在 byok-rust `4eef7114` 上加入转发测试。macOS arm64，
Postgres 17.11，workerd 2026-11-04。Postgres 用新建的临时实例，Host 和
workerd 只监听回环地址，使用测试设备和虚拟任务。

## 结果

| 场景 | 实测 |
| --- | --- |
| 两个原生 Host 共用一个 Postgres | 两个 Host 各提交同一批 Run，每台测试设备 60 个。设备经 workerd 向两个 Host 竞争认领和提交终态。240 个 Run 都完成，均只有一个 Attempt。每个 Run 的结果内容与被接受的终态相符，每台设备的投递记录恰好 60 条。 |
| 跨进程唤醒 | 在一个进程中等设备消息，由另一个进程提交 Run。监听者收到通知，读到消息。 |
| Postgres 监听连接中断 | 终止监听用的 Postgres backend，并让代理截住后续的监听连接。另一进程在断开期间提交，恢复连接后监听者补读；随后的第三次提交也能唤醒它。 |
| Host 工作时被强杀 | 有设备报告在处理时，对第二个 Host 发 SIGKILL，再启动。共杀三次，客户端遇到 3 次应答丢失和 284 次 HTTP 失败后重试。仍得到上述 240 个结果。 |

两个 Host 各用一个 `byok_host::http::App` 和独立的 `PostgresStore`。本机
workerd 的转发程序只将请求交给指定的 Host。在重开第二个 Host 时更换
测试转发地址，另一地址始终可用。

## 复现

在专用的临时 Postgres 实例上运行。测试会重建名为
`byok_test_two_hosts` 和 `byok_test_news` 的数据库。
`BYOK_POSTGRES_URL` 填该实例的管理库地址。
`BYOK_TEST_WORKERD` 填本机 workerd 可执行文件路径。

```sh
cargo test --locked -p byok-host --test two_hosts -- --ignored --nocapture
cargo test --locked -p byok-store --test postgres -- \
  --ignored --exact a_listener_hears_another_process_also_after_a_lost_connection
```

第一条运行两个原生 Host 进程。必须确认输出包含 `240 tasks over workerd`。未设置 `BYOK_TEST_WORKERD` 时走原有的直接 HTTP 路径，不能作为转发验收。其
`another_host` 条目是子进程入口，实际场景是
`a_host_that_is_killed_under_load_loses_nothing_and_repeats_nothing`。
第二条从 Postgres 层验证专用 LISTEN 连接，和 HTTP 场景各自运行。

本次验证覆盖本机的原生进程、回环 HTTP 转发和 Postgres 直连。
Cloudflare 的远端路由、生产身份认证、负载均衡及 Containers 仍需独立证据。
