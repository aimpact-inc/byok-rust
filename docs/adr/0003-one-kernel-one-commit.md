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

## 代价

每个命令多一次读。TS 版的 Postgres 认领是一条带条件的 UPDATE。M3 如果测出延迟问题，再考虑由内核规则生成的条件语句。
