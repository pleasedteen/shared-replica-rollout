# 分批发布工具 + 本地查询服务夹具

用 TypeScript / Node.js 从零实现的分批（滚动）发布工具，附带一个**可独立运行**的本地 HTTP
查询服务夹具。零运行时依赖（仅 `typescript`/`tsx` 作为开发依赖），持久化使用本地文件
（原子快照 + JSONL 事件日志 + 目录互斥锁，满足“SQLite 或本地文件”中的文件方案）。

## 1. 它解决什么问题

运维选择**目标实例、配置版本、并行重启上限**后启动发布。核心约束：

- 配置只有在实例**重启完成重新接查询时才生效**（`activeVersion` 仅在回到 `in_service` 时更新）。
- 每个**查询入口**有自己的成员名单和**最低可用实例数**；同一实例可属于多个入口。
- 一台实例从停服到重新能接查询，**全程同时占用**：
  - 全局并行重启额度；
  - 它所属每个入口的可用余量。
- 发布期间入口继续只把请求交给**可用成员**，响应带实际处理实例 `servedBy` 和生效版本 `activeVersion`。
- 某台实例卡在启动时，只要并行额度和相关入口余量仍够，**其他目标实例继续切换**；卡住的
  实例持续占用额度/余量，故障解除后自动续跑。
- 支持**暂停 / 继续 / 回退**：
  - 暂停成功后不再发起新的停服；已停服的实例可以继续恢复；继续后接着发布。
  - 回退取消尚未开始的正向切换，把已受影响的实例恢复到**各自发布前的版本**；回退重启同样
    遵守各入口最低可用数与全局并行上限。
- 发布进程在实例已停服或恢复中、结果未收齐时退出，**重启 worker 即可从快照接手**；进程退出
  期间仍在服务的实例继续响应查询（夹具是独立进程）。
- 运维可查询每台实例的切换进度、最近一次确认的生效版本和等待原因。

## 2. 目录结构

```
src/
  shared/types.ts        夹具与发布工具共享的领域类型
  fixture/server.ts      独立 HTTP 查询服务夹具（实例状态机、入口查询、故障注入）
  deploy/
    types.ts             发布/任务状态机与只读视图类型
    client.ts            夹具 HTTP 客户端
    store.ts             文件持久化（快照 + 事件日志 + mkdir 互斥锁）
    engine.ts            调度引擎：门限、对账、暂停/继续/回退、崩溃接手
  cli/relctl.ts          运维命令行
topologies/topology.json 带共享成员的入口拓扑 + 可复现的启动卡住故障
test/                    16 个集成/端到端测试（node:test，零额外测试框架）
scripts/demo.sh          一条命令的可复现演示（含故障注入与回退）
scripts/verify-midrollback.sh
                         一条命令验证“中途回退”修复（80 秒内，spec 可读输出）
```

## 3. 安装与测试

```bash
npm install
npm test
```

`npm test` 先做严格 TypeScript 类型检查（含 `noUnusedLocals`），再用 Node 内置测试运行器
执行全部 16 个用例，在普通开发机上约 **11~13 秒**完成。

只验证本次“发布中途回退”修复（启动卡住 × 就绪/回退相遇 × 受理后 worker 退出与接手）：

```bash
bash scripts/verify-midrollback.sh
# 等价于：npm run verify:midrollback（或 npm run test:midrollback）
```

该命令先类型检查，再以 spec 报告运行 `test/rollback-midflight.test.ts` 的两个用例
（进程内精确时序场景 + 真实 CLI 子进程场景），实测约 **12 秒**；脚本内置 70 秒
测试超时与 80 秒总用时判定，输出末尾打印 `VERIFY_MIDROLLBACK_OK` 与总用时。

## 4. 启动与操作方式

开两个终端。

### 终端 A：启动查询服务夹具（独立服务）

```bash
npm run fixture
# 等价于：
# node --import tsx src/cli/relctl.ts fixture --topology topologies/topology.json --port 4730
```

夹具自带 6 台实例（`inst-a`~`inst-f`，初始均为 `v1`）和 3 个入口：

| 入口 | 成员 | 最低可用数 |
| --- | --- | --- |
| `entry-orders` | a, b, c, d | 3 |
| `entry-billing` | c, d, e, f | 2 |
| `entry-search` | a, e | 1 |

共享成员：`inst-a`（orders+search）、`inst-c/inst-d`（orders+billing）、`inst-e`（billing+search）。
拓扑里预置故障：**`inst-d` 每次启动都会卡在 `stuck_starting`**。

### 终端 B：发布操作

```bash
# 1) 发起发布：选目标实例、目标版本、并行重启上限
node --import tsx src/cli/relctl.ts deploy \
  --fixture http://127.0.0.1:4730 \
  --targets inst-a,inst-b,inst-c,inst-d \
  --version v2 --parallel 2
# deploy 默认前台挂 worker 跑到结束；加 --no-wait 只创建发布单并落盘
```

后续命令（状态默认落在 `./.state/<发布id>/`，多个发布时用 `--id` 指定）：

```bash
# 2) 查看每台实例的切换进度、夹具真实状态、最近确认版本、等待原因
node --import tsx src/cli/relctl.ts status

# 3) 暂停 / 继续
node --import tsx src/cli/relctl.ts pause
node --import tsx src/cli/relctl.ts resume

# 4) 回退（默认前台驱动到回退结束，退出码 2 表示回退完成；--no-wait 仅落盘）
node --import tsx src/cli/relctl.ts rollback

# 5) worker 崩溃/被杀死后，用同一份持久化状态接手
node --import tsx src/cli/relctl.ts worker

# 6) 通过入口发查询：响应含 servedBy（实际处理实例）与 activeVersion（生效版本）
node --import tsx src/cli/relctl.ts query --fixture http://127.0.0.1:4730 --entry entry-orders

# 7) 查看夹具全部实例的真实状态
node --import tsx src/cli/relctl.ts instances --fixture http://127.0.0.1:4730

# 8) 故障注入 / 解除（拓扑已预置 inst-d，也可对任意实例动态注入）
node --import tsx src/cli/relctl.ts fault  --fixture http://127.0.0.1:4730 --instance inst-d
node --import tsx src/cli/relctl.ts fault  --fixture http://127.0.0.1:4730 --instance inst-d --clear
```

也可以直接跑一键演示（自动起夹具、发布、观察卡住、暂停/继续、解除故障、回退）：

```bash
bash scripts/demo.sh
```

## 5. 可复现的故障场景

`topologies/topology.json` 中 `faults.stuckStartInstances = ["inst-d"]`，因此对包含 `inst-d`
的目标集发起发布时，可稳定复现：

1. `inst-d` 停服后启动，进入 `stuck_starting` 并一直停在那里；
2. 它持续占着 1 个并行额度，以及 `entry-orders`、`entry-billing` 两个入口的可用余量；
3. 只要剩余额度与两个入口的余量仍够，`inst-a/b/c` 照常依次完成切换（`status` 可见
   `inst-d` 的等待原因是“实例启动卡住，持续占用并行额度与入口余量”）；
4. 期间 `GET /entries/entry-orders/query` 永远只返回可用成员，不会选中 `inst-d`；
5. 执行 `fault --instance inst-d --clear` 解除故障后，`inst-d` 继续启动并完成，发布自动收敛；
6. 若并行上限为 1 且卡住的是首台实例，后续实例的等待原因会明确显示
   “并行重启已达上限（1/1）”——对应测试 `stuck.test.ts` 第二个用例。

## 6. 持久化与崩溃接手

每次发布在状态目录下写两份文件：

- `snapshot.json`：完整发布状态，临时文件 + `rename` 原子替换；
- `events.jsonl`：追加事件日志（停服/启动请求、观察、完成、暂停、回退、错误等）；
- `lock.dir/`：基于 `mkdir` 原子性的互斥锁，保证同一发布同一时刻只有一个 worker 写状态，
  残留锁按陈旧时间自动回收。

worker 每个 tick（默认 250ms）都先读快照、再向夹具拉取全部实例的**真实状态**做对账
（`reconcile`），然后才在门限允许时发停/启请求。因此无论进程死在哪个阶段，重启后都能凭
“快照 + 夹具真实状态”把任务推到正确状态，包括“启动请求已发但快照没来得及更新”的边角。
夹具连续不可用时 worker 会重试并记录 `error` 事件，连续 50 个周期失败才退出。

## 7. 调度门限（为什么不会击穿最低可用数）

发起任何一次停服（正向或回退）前，引擎统一检查：

1. 全局：处于占用态（`stopping/stopped/starting/stuck/rollback_*`）的任务数 `< maxParallel`；
2. 对候选实例所属的**每个**入口：`成员数 − 入口内已在途占用数 − 候选自己 1 >= minAvailable`。

任务严格按运维给定的目标顺序排队；队首被门限挡住时，后续任务不插队，等待原因写明是
并行额度还是哪个入口的余量不足。实例一旦停服，引擎会立即（同一轮）发起启动，启动不新增
占用——它本就占着额度与余量，直到重新 `in_service` 才释放。

## 8. 发布中途受理回退（卡住 / 在途启动与回退相遇）

回退可能在发布尚未收敛时下达：有的目标已用新版接流（`done`），有的已摘流但还没恢复
（`stopping/stopped/starting/stuck`，例如 `inst-d` 一直卡在 `stuck_starting`），
还有的尚未开始（`queued`）。`rollback --no-wait` 在这种窗口下也必须立即受理，
引擎在受理事务内按夹具真实状态做一次**回退归位**并落盘，worker 每个周期再幂等归位兜底：

| 受理时任务状态 | 归位动作 | 第一次接流的版本 |
| --- | --- | --- |
| `queued`（尚未开始切换） | 直接置 `cancelled`，不发任何停/启请求 | 发布前版本（从未被改动） |
| `done`（已用新版接流） | 置 `rollback_pending`，按门限重新摘流 | 再次启动后为各自 `fromVersion` |
| `stopping`（停服排空中） | 并入 `rollback_stopping`，沿用同一次排空 | 恢复启动用 `fromVersion` |
| `stopped`（已停服待启动） | 并入 `rollback_stopped`，立即以 `fromVersion` 启动 | `fromVersion` |
| `starting` / `stuck`（重启在途，旧启动指向新版） | 并入 `rollback_starting`，调用夹具 `POST /instances/:id/retarget` 把**待生效版本**改回 `fromVersion`；**不重置重启计时、不重启进度** | 首次就绪即 `fromVersion` |

夹具的 `retarget` 只改写 `desiredVersion`（仅允许 `starting/stuck_starting`），
因此“沿用当前重启进度”是字面意义上的：在途定时器保持原 deadline，卡住实例在故障解除后
也会用修正后的版本就绪。若归位/修正晚于就绪、实例已经以新版回到 `in_service`
（“就绪与回退相遇”的竞态），对账与归位会把该任务改判为 `rollback_pending`，
走一次受门限约束的重新摘流，绝不把新版误判成回退完成。

所有回退停服（包括已新版实例的重新摘流）与正向发布使用同一套门限：全局并行重启上限
`maxParallel`，以及候选所属每个入口的 `minAvailable`。卡住/在途实例在真正回到
`in_service` 前持续占用额度与入口余量，所以当卡住成员把某入口余量占满时，其余回退
摘流会明确等待（`status` 可见“回退等待：入口 … 停服后可用数将为 …”），故障解除、
卡住实例以原版恢复后自动继续。

受理归位随 `rollback_requested` 同一事务写入快照与事件日志（含 `rollback_adopted`、
`task_cancelled`）。因此 `rollback --no-wait` 进程退出、乃至在途 worker 被 SIGTERM
杀死后，新执行的 `worker` 只需读取“原发布状态 + 夹具真实状态”即可接手：被修正过
待生效版本的实例会按原版接流，其余任务沿回退状态机收敛到 `rolled_back`。
这条链路的确定性验证就是第 3 节的 `bash scripts/verify-midrollback.sh`
（`test/rollback-midflight.test.ts`）。
