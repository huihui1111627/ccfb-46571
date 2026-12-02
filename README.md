# LockMgr — 表/页/行多层锁管理器 + 事务脚本自测 + 可视化控制台

用 Go 实现的一个进程内关系存储锁管理器，面向寄卖行（二手包/表/首饰）高并发上架、改价、锁货、结算与年底品类盘点冻结的场景。

- 三层对象：**表 (table) → 页 (page) → 行 (row)**，资源 key 为 `t:<table>` / `p:<table>:<page>` / `r:<table>:<page>:<row>`。
- 六种锁模式与完整对称兼容矩阵：`IS / IX / S / U / SIX / X`。
- 并发事务的读写序列由**固定种子**脚本生成；自测在真实 goroutine 并发下校验锁不变量，并用提交顺序串行重放逐行比对。
- 自带网页控制台：层级锁树 + 行网格、等待关系图（力导向）、FIFO 队列、锁升级/死锁/超时记录、兼容矩阵说明、场景控制。

## 运行

```bash
# 1) 固定种子大规模自测（6 个阶段，约 10~20 秒，全部通过才退出 0）
go run ./cmd/selftest
# 可选：-seed 20261203 -txns 80

# 2) 启动网页控制台
go run ./cmd/server -addr 127.0.0.1:8080
# 打开 http://127.0.0.1:8080 ，选择场景后点“▶ 开始”
```

单元/集成测试（含 `-race`）：

```bash
go test ./...
go test -race ./...
```

## 目录结构

```
cmd/selftest/main.go      自测入口：6 个场景阶段 + 统计 + 串行校验 + 退出码
cmd/server/main.go        Web 服务器入口
internal/lock/            纯锁管理器（无存储依赖）
  modes.go                模式、兼容矩阵、Merge/Covers、层级 key、意向模式
  manager.go              锁表、资源树、授予/等待队列、FIFO 调度、升级、
                          内存预算、WFG、Tarjan SCC 死锁检测、快照
  manager_test.go         矩阵/FIFO 批放行/防饥饿/升级死锁/超时/内存上限/表级 O(1)
internal/store/store.go   表/页/行内存关系存储（带 RWMutex）
internal/engine/
  script.go               固定种子脚本生成器 + 5 个确定性演示场景
  engine.go               事务执行、层级加锁、升级策略、超时/回滚、
                          死锁检测与受害者中止、内存压力升级、后台不变量检查、State
  verify.go               提交顺序串行重放 + 读观察/最终值逐行比对
  engine_test.go          引擎集成测试（含 race）
internal/web/
  server.go               HTTP API（/api/state /api/run /api/stop /api/reset /api/meta）
  embed.go                内嵌静态资源
  static/index.html       单文件控制台（原生 JS + SVG，无外部依赖）
```

## 需求逐条对应

1. **任意层加 S/X，表锁 O(事务数) 判冲突**
   行锁自动在页、表上取 `IS`（读）/`IX`（写、U）意向锁；同一事务在每个资源上只有一条合并后的锁记录。整张表的 S/X 请求只检查**表级每事务一条**的授予记录（`Compatible` 矩阵），不扫描任何行。自测 `TestTableLockConflictJudgedAtTableLevel` 用 200 把行锁验证表 X 立即与表 IX 冲突。

2. **完整共存规则，含读→写升级**
   兼容矩阵见 `internal/lock/modes.go` 包注释与网页“兼容规则”弹窗（矩阵对称）。升级时以 `Merge(旧模式, 请求模式)` 得到有效模式，只与**其他事务**的持有锁重新判定；自身旧锁不计冲突。S→X、U→X、IS+S→S、S+IX→SIX 等合并均有单测。

3. **行锁超阈值自动升级表锁；冲突可等待或放弃**
   事务在同一表上的行锁数 ≥ `EscalationThreshold` 时，自动申请目标表锁（含 X/U 行→表 X；仅 S 行→表 S）。升级节点在表资源队列中被授予时，原子地把表锁升级并释放该事务在该表的全部行锁（页意向保留，数量很少）。申请冲突时按 `EscalationTimeout` 等待：成功则记录 `escalation-granted` 并释放行锁；超时则记录 `escalation-abandoned-timeout`，**行锁全部保留**，事务继续（带 1.2s 冷却避免反复申请）。阶段 4/5 与 `DemoEscalationConflict`/`DemoEscalationOK` 确定性覆盖两条路径。

4. **FIFO 排队、兼容批量放行、写锁不被读锁饿死**
   每个资源一条队列；调度器从头扫描，放行与当前授予集兼容的最长前缀（多个兼容请求同批放行），遇到第一个不能放行的请求即停止——后来的请求（哪怕与现有锁兼容）不能越过队首。因此队首写锁不会被后续读锁插队。`TestFIFOBatchingAndNoWriterStarvation` 用 T1 持 S、T2 排 X、T3 排 S 的序列严格验证顺序。
   对**已持有该资源锁的事务的重入/兼容请求**（如每行操作重复取表/页意向）走快速授予路径，不进队列，避免无意义的护航；新请求一律排队。

5. **“先读再改”在读取阶段错开**
   脚本中 `ReadForUpdate` 步骤在读取阶段即取 **U（更新锁）**：U 与 S 共存，但 U 与 U、U 与 X 互斥，同一行只允许一个预备修改者；随后 `Write` 走 U→X 升级（自身锁合并，立即授予）。两个事务的同行“读-改”不会再出现双 S 互升级死锁。生成器中该模式权重最高的配对之一；残留的纯 S→X 升级/多行动态顺序死锁由检测器兜底。

6. **锁表内存上限 + 优先升级最大占用者**
   锁表按条目估算内存（授予锁/等待节点/资源各有字节权重），`MaxMemBytes` 为硬上限：超限的新请求返回 `ErrLockTableFull`，引擎触发一次 `TopHolders`（按锁条目数排序）最大事务的最大表升级后重试。后台压力循环在用量 ≥ `MemHighWater`（默认 0.85）时持续执行同样的优先升级。阶段 6 `DemoMemoryPressure`（6 块×40 行 + 块间停顿）稳定触发 ≥3 次 `memory-pressure` 升级并释放数百行条目；`TestMemoryCapHardBackstop` 验证硬上限。

7. **等锁超时只放弃本次请求**
   每个请求带超时；超时/ ctx 取消时仅把该等待节点移出队列并返回 `ErrWaitTimeout`，事务已持有的锁一条不动，脚本继续后续步骤。`DemoTimeout`（持有者持 X 1.4s，等待者 150ms 超时后继续读另一行、写第三行并提交）与 `TestTimeoutAbandonsOnlyRequest` 验证。

**死锁处理**：后台检测器每 15~25ms 基于**锁冲突等待图**用 Tarjan SCC（O(V+E)）找环，每个 SCC 取一条代表环；受害者选择环上持有锁条目最少的事务（平局取小 ID）。受害者中止时：用 before-image 逆序回滚其全部写入 → `ReleaseAll(ErrTxnAborted)` 释放所有锁并唤醒其阻塞请求 → 记录完整环、路径、受害者与持锁数到网页“死锁处理”。FIFO 排队先后边也画在网页图中（虚线），但不参与死锁环判定——纯排队依赖由请求超时兜底，避免把公平性排队误判成死锁而大规模中止。

## 自测与正确性证明

`cmd/selftest` 跑 6 个阶段：

1. **stress-fixed-seed**：固定种子 20261203、80 个并发事务、4 表 × 2000 行（8000 行）、主表集中 + 热点子集 + U 锁错开 + 少量开场表锁/页锁/随机中止；
2. **deterministic-deadlocks**：4 对时序确定的双事务反向加锁，断言恰好 ≥4 个死锁、4 个受害者；
3. **wait-timeout-keeps-locks**：断言超时记录、持锁者与超时事务后续写入都正确落库；
4. **escalation-conflict-abandon**：表 IX 持有者 + 行锁大户，断言升级超时放弃且行锁保留；
5. **escalation-granted**：单事务 12 次行写、阈值 4，断言 ≥2 次升级共释放 12 行且值正确；
6. **memory-pressure-escalation**：80KB 预算 + 分块大事务，断言 ≥3 次内存压力升级、释放 ≥120 行、240 个值正确。

每个阶段：

- 运行中后台不变量检查器每 50~100ms 调 `CheckInvariants`（同资源任意两授予锁必须兼容），结束后再做一次权威检查；
- `VerifySerial` 取所有**已提交事务按提交顺序**的实际操作日志（含每次读观察到的值与每次写的值），在全新存储上重放：逐读比对观察值、逐写重放，最后与线上存储逐行比对全部 8000/960/60 行。

最近一次运行（`go run ./cmd/selftest`，EXIT=0）结果摘要：

```
phases=6  deadlocks=16  timeouts=101  escalationsGranted=6  escalationsAbandoned=1  maxWait=849ms
phase1(stress, seed=20261203, 80 txns, 4×2000 rows): committed=66 aborted=14 (deadlocks=12)
  VERIFY OK: 583 read observations checked, 505 writes replayed, 8000 rows compared
phase2 deterministic-deadlocks: 4/4 cycles detected, 4 victims aborted
phase3 timeout: 1 timeout at 152ms, holder value + waiter continuation both correct
phase4 escalation-conflict: escalation abandoned after 150ms wait, row locks kept
phase5 escalation-granted: 3 escalations released 4+4+4=12 rows
phase6 memory-pressure: 3 pressure escalations released 80+80+80 rows
✅ ALL SELF-TEST CHECKS PASSED
```

> 统计数字随机器调度略有波动（脚本序列与种子固定，并发交错不固定）；不变量与串行校验是确定性的通过条件，6 个阶段的机制断言均按确定性时序设计，多次运行与 `-race` 重复执行均稳定通过。`go test -race ./...` 全部通过。

## 网页控制台

- 顶部：场景选择（随机压测 / 经典死锁 / 超时保锁 / 升级演示 / 内存压力）、种子、事务数、升级阈值、开始/停止/重置、兼容规则弹窗；统计卡含提交/死锁/超时/升级/最长等待与锁表内存水位条。
- 左：表→页树（锁数/等待数徽标，可展开），选中页的**行网格**（按最强模式着色，黄角标为等待数），底部对象详情（持有者/等待队列，可点事务跳转）。
- 中：**等待关系图**，力导向布局；实线=锁冲突（标注 `请求模式⊘持有模式`），虚线=FIFO 排队；红色高亮当前死锁环与环上事务；点节点查看事务。
- 右：实时日志（按级别着色）、死锁处理卡片（环路径 → 受害者 → 回滚动作）、升级记录表、超时记录表、事务表（状态/进度/持锁数/耗时）。
- 数据每 250ms 轮询 `/api/state`；`/api/run` 以后台波次方式持续生成新种子波次（网页演示用），`/api/stop` 停波次，`/api/reset` 回到空闲初始态。

## 设计取舍说明

- **严格 FIFO 队首阻塞**换取写锁绝不被读锁插队（需求 4 的硬保证），代价是队首被阻塞时后续兼容请求也不超越；活跃负载下由死锁检测（20ms 级）与等待超时（可配置）保证活性，自测中因此产生较多超时统计——这是设计内的兜底路径而非正确性问题。
- **死锁检测只用冲突边 + SCC**：排队边表达的是调度公平顺序，可能形成“排队环”但会被超时解除；纳入检测会导致密集队列下图的级联误杀（开发中曾用全量简单环 DFS，在密集图上指数爆炸，已改为 Tarjan SCC 并分离两类图）。
- **升级目标模式按实际持有决定**：有 X/U 行锁才升表 X，纯 S 行锁升表 S；表 X 升级要求表级无任何其他事务授予（意向锁也冲突），因此高并发下升级常等待/放弃——与真实数据库锁升级行为一致。
- **内存预算按条目估算**（非精确 `runtime` 字节），因为限制目标是锁表条目规模；权重常量在 `lock.Config` 中可调。
- 存储为进程内内存结构、写直接应用 + 事务 before-image  undo，足以完整验证锁协议与串行等价；未实现磁盘持久化/WAL（题目要求的是锁管理器与可验证的并发语义）。
