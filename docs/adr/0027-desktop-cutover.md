# ADR-0027 M4 以 AiphaBee 桌面切换为目标

2026-12-28，owner 取消 Salesko 原有接入方向。本决定取代 [ADR-0014](0014-salesko-native-host.md)，并撤销 [ADR-0012](0012-placement-of-remaining-features.md) 和 [ADR-0015](0015-prepared-input.md) 中的 Salesko 专项排期与产品验收。

## 决定

1. [M4](../plan.md#m4-下游切换) 直接验收 AiphaBee 桌面端。Bot 协作和进程内 Personal Host 可以并行验证。切换前仍须完成平台验收，停掉旧写入者，并在产品锁定的 SDK 提交上复验真实流程、重启恢复与约定负载。
2. 取消 Salesko 两端切换、同区双 Host 部署验收和专用 Agent home 格式扩展。原工作包 M4-1、M4-2 的编号不复用。保留现有预备输入、Bot 投影、无界面设备、SaaS Host、Postgres 和 wire v9 的行为与测试。
3. [手机通道](0026-remote-crates.md) 可独立验收。每个产品分别记录所用版本和真机结果。Boki 的结果不能代替 AiphaBee 的桌面验收。[TS 对齐](0007-carry-results-back.md) 仍在原仓推进。

## 证据边界

[原工作包与验收条件](https://github.com/aimpact-inc/byok-rust/blob/c880ffe369763378d4fad5649d907f44a9940d51/docs/plan.md#m4-下游切换)和[原产品接入清单](https://github.com/aimpact-inc/byok-rust/blob/c880ffe369763378d4fad5649d907f44a9940d51/docs/adr/0015-prepared-input.md#salesko-切换时要改的)留作历史依据。

旧路线的[本机双 Host 验证](../research/2026-12-24-salesko-native-host.md)仍可用于回归。它只覆盖报告列出的本机条件，不能证明跨机共享存储或目标区域接管。取消排期不涉及删除产品数据、迁移、部署或发布。
