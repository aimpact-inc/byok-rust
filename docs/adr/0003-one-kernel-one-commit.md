# ADR-0003 规则只在内核，一次决定一次提交

## 决定

1. `Attempt::decide(command)` 是 Attempt 唯一的转移函数。状态是和类型，不合法的组合编译不过。
2. 决定的产物是下一个状态，加上要发给设备的消息。两者在一次事务里提交。
3. store 端口只有 `load`、`commit(期望版本, 变更)` 和按序读消息。适配器比较版本，不看状态。
4. 提交冲突时重读、重算、再提交。次数上界是 `Attempt::MAX_COMMITS`，超过就报错。
5. Attempt 对应 wire v9 的 `taskId`。重试由 Run 持有，每次重试产生新的 Attempt。不引入 epoch 或租约。
6. 不写内存版 store。测试用临时目录里的 SQLite 文件。

## 理由

TS 版的转移表 `TASK_TRANSITIONS`（`packages/protocol/src/task-state.ts`）在协调端没有代码执行，只有设备端的观察和状态展示在用。真正的规则写在 `cloud/src/inbound.ts` 和三套 store 里：内存、SQLite 和 Postgres 各有一份 `task-attempts`，共 1120 行。

TS 版受理一次任务要先后写 attempt、offer 回执、mailbox 和送达标记（`cloud/src/api/enqueue.ts`），终态要先写回执再写状态（`cloud/src/inbound.ts` 的 `recordTerminal`）。中间任何一步失败，都靠重放来修补。一次提交去掉了这些中间状态。

TS 仓 ADR-0026 提过 `leaseEpoch`，后来没有采用。每个 Attempt 的目标设备固定、只能认领一次，旧报告只能落到旧 Attempt 上，所以不需要它。

## 比 TS 版更严的地方

- 认领之后不能再拒绝，除非 Host 已经取消。TS 协调端接受，记为失败。TS 设备端只在认领没有发出，或协调端拒绝了它的认领时发 `task.decline`（`client/src/daemon/task-runner/reducer-offer-rows.ts` 的 O5、C9、C10），所以碰不到这条。

## 和 TS 版一样的地方

- 认领后可以直接完成：完成就证明开始过。TS 设备端的 `task.started` 只在内存里，重启后只补发终态。如果拒绝它，结果会丢，任务永远停在 `Claimed`。
- 拒绝不带 executor，所以不和认领比较。认领的答复丢失、Host 又取消时，设备重发的认领会被拒绝，它接着只发 `task.decline`。这证明没有东西在跑，取消到此结束。

## 取消或结束之后（#72）

下面每条在发布版设备端 `@byok-sdk/client` 0.57.0 上跑过（`crates/byok-host/tests/ts_device.rs`）。收到 `rejected` 后，它把这条消息从 outbox 里删掉（`client/src/daemon/connection-manager.ts` 的 `drainOutbox`），终态另在 journal 里记为已拒绝（`create-daemon/start-connection.ts` 的 `rejectTerminal`），重启后也不补发。只有 POST 本身没拿到回答时才原样重发。

| 情况 | 内核 | 设备端的反应 |
| --- | --- | --- |
| 结束后又来一份不同的报告 | `AlreadySettled`，Host 回 `state_conflict` | 停下 |
| 取消或结束后原 executor 重发 `claim`、发 `task.started` | `Cancelled` / `AlreadySettled`，回 `state_conflict` | `claim` 被拒后不启动，发一次 `task.decline`；这份 decline 被接受或被拒都到此为止。`task.started` 被拒后照常跑完，完成报告收作证据 |
| 对已结束的 attempt 请求取消 | `AlreadySettled` | 不涉及设备：没有消息发出去 |
| 认领前就取消，`task.cancelled` 带了 executor | 接受，不记 executor | 发一次，结束 |
| 认领前就取消，之后报完成或失败 | 收下，结果仍是取消 | 发一次，结束。这个版本只在认领被接受后才启动，测试要让网络代 Host 接受认领才走得到 |
| 认领前就取消 | `cancelling`，结果已定 | 认领在途时回 `task.cancelled`；一直离线的设备只收到取消，什么都不回，attempt 停在 `cancelling` 直到吊销。Run 在取消时已经结束 |
| 取消中被吊销 | 结果和原因仍是取消，吊销原因记在 `closed_by` | 下一个请求得到 401，停机（`device_revoked`） |

结果一旦给出就不再改，所以吊销原因不能换掉取消原因。TS 版也是两份都留：读者看到取消原因，`terminalCause` 记吊销。

## 代价

每个命令多一次读。TS 版的 Postgres 认领是一条带条件的 UPDATE。M3 如果测出延迟问题，再考虑由内核规则生成的条件语句。
