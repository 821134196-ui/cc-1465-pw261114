# 双版本连接参数的滚动切换（Rolling Switchover）

两个版本的连接参数（旧 `v1` / 新 `v2`）对应两个连接池。切换时旧池仍在执行
旧任务、部分租户持有不能迁移的长会话，而短调用可以先迁到新池。本仓库实现了
一套**以租户为单位准入与归还、过渡期总连接数硬上限、并从等待请求推断旧池
关闭时机**的滚动切换协调器，并用可重复运行的测试与演练脚本量化两种取舍的代价。

- 纯 Python 标准库实现（Python 3.11），无第三方依赖；
- 连接/握手用可脚本化的 `FakeConnectionFactory` 模拟（建连延迟、初始化失败），
  真实系统中只需把它替换为真正的驱动建连逻辑，协调器代码不变；
- 24 个 `unittest` 测试全部通过（连续多轮稳定，约 1.6s）；
- `demo.py` 复现三个场景并输出代价报告，22 项不变量/预期检查全部通过。

## 运行

```bash
# 全部单元/集成测试（两种方式均可）
python3 run_tests.py
PYTHONPATH=. python3 -m unittest discover -s tests -v

# 代价演练（场景 0 正常切换 + 场景 A 保会话代价 + 场景 B 释放容量代价 + 对照 B'）
python3 demo.py

# 一键两者
./run_checks.sh
```

## 目录结构

```
rolling_switch/
  connections.py  ConnParams（两版参数）/ Connection / FakeConnectionFactory
  budget.py       ConnectionBudget：跨两池的过渡期总连接上限 + FIFO 等待队列 + 等待统计
  ledger.py       TenantLedger：以租户为单位的并发准入、按 租户×版本 记账与归还
  pool.py         Pool：版本化连接池（空闲/在途/建连预留、容量队列、预热、
                  reap_idle 回收、drain 排空超时、force 强关）
  policy.py       RetirementSnapshot / infer_retirement（等待队列→关闭决策纯函数）
                  SessionRetentionPolicy（优先保持会话）
                  CapacityReleasePolicy（优先释放容量）
  switch.py       RollingSwitchover：状态机、租户路由、acquire/call/CallLease、
                  supervisor 周期推断、新池失败回滚/旧池异步重建、时间线与指标
  workload.py    并发短调用负载生成 + StateSampler 队列/容量峰值采样 + wait_until
tests/
  test_rolling_switch.py   24 个测试（预算/台账/池/推断表/端到端/两个代价场景/对照）
demo.py           可运行的代价演练与报告
run_tests.py      测试入口
run_checks.sh     测试 + demo 一键校验
```

## 核心机制与需求对应

### 1. 租户为单位的准入与归还

- **迁移准入**：`RollingSwitchover.migrate_tenant(tenant)` 把租户加入迁移集合；
  此后该租户的**短调用**优先路由新池，未迁移租户仍走旧池。
- **并发准入**：`TenantLedger.admit(tenant, timeout)` 按租户名额（可选
  `max_per_tenant`）准入；`CallLease.release()` 幂等归还，依次完成
  `Pool.checkin`（连接回空闲队列）→ `TenantLedger.note_connection(tenant, version, -1)`
  （租户×版本持有数回退）→ 租户并发名额释放。测试
  `test_per_tenant_quota_is_enforced_by_coordinator` 验证名额超限排队/超时与归还后计数归零。
- **长会话版本粘滞**：`CallKind.LONG_SESSION` 的调用记录 `pins[tenant]`，
  长会话绑定在建立时的版本池上，切换不强行搬迁在途会话
  （`test_long_session_is_version_pinned_to_old`）。

路由规则（`RollingSwitchover.decide_route`）：

| 调用类型 | 路由 |
| --- | --- |
| 长会话 | 粘滞到租户已固定的版本；新发起的长会话默认落旧池 |
| 短调用 | 租户已迁移且新池可用 → `v2`；否则 → `v1` |
| 新池初始化失败且验证优先 | 全部回滚 `v1`（旧池原封不动） |
| 容量优先且旧池已释放、重建中 | 无池可服务 → 快速失败 `SwitchUnavailable` |

路由选定后若目标池恰被关闭/退役，`acquire` 会自动改道另一可用池一次
（`route_reroute` 时间线事件）。

### 2. 限定过渡期总连接数

`ConnectionBudget(total_cap)` 是两个池共享的**唯一总闸**，计数的是
**已打开的物理连接**（含空闲）：

- `Pool._create_connection` 建连前必须 `budget.acquire()` 取令牌，连接关闭时
  （`Pool._close_conn_locked`）归还；
- 令牌用尽时请求进入 FIFO 等待队列，授权按队首顺序泵出，记录
  `wait_count / total_wait_time / max_wait / timeout_count`；
- 每个池另有自己的 `max_size`（池级容量队列），两层队列各司其职；
- 演练与测试用 `StateSampler` 高频采样并断言 `budget.held ≤ cap`、
  `cap_violations == []`（场景 A/B/正常切换/对照均覆盖）。

关键取舍：连接归还到池的空闲队列**不**释放预算令牌（连接仍占着数据库侧连接）；
只有 `reap_idle()` / `close()` 真正关闭连接才还令牌 —— 这正是“回收旧池空闲
容量”这一动作的资源含义。

### 3. 从正在等待的请求推断何时关闭旧池

`infer_retirement(snapshot, mode=...)` 是纯函数决策表，快照包含：

- 旧池 `checked_out`（在途，含长会话）、`idle`、`queue_depth`（池队列等待者）；
- 全局预算 `queued` 与各等待者年龄；
- 新池是否就绪/失败；
- 按租户×版本统计的旧池持有分布。

关闭旧池的硬条件（两种策略一致）：

```
new_ready 且 old_checked_out == 0 且 old_queue_depth == 0
```

最后一条直接来自等待请求：**只要还有请求在等旧池容量，旧池就不能关**。
`RollingSwitchover.start_supervisor(interval)` 后台周期执行
“快照 → 推断 → 动作”，动作包括 `CLOSE_OLD`（优雅排空后关闭）、
`RECLAIM_IDLE`（关闭旧池空闲连接、归还预算）、`RETIRE_OLD`（标记退役）。

`TestOldCloseInferredFromWaitingRequests` 用确定性编排验证：旧池 `max_size=1`
被占时，一个未迁移请求在旧池队列等待 → 推断为 `WAIT` 且 `supervise_once`
不关闭旧池；占用人归还、等待者放行并归还后，推断才给出 `CLOSE_OLD`。

### 4. 两种策略与两个代价场景

| 策略 | 行为取向 | 演练场景 | 观测到的代价 |
| --- | --- | --- | --- |
| `SessionRetentionPolicy` | 验证优先、保持会话：不提前释放旧池；新池初始化成功才切流量；旧池自然排空且旧队列清空后才关 | **A** 旧池 2 条长会话各持 0.8s，总 cap=4 | 长会话零中断；`begin→old_closed ≈ 0.81s`（≈ 最长长会话）；2 个短调用在预算队列各等约 0.8s（最大准入等待 0.81s，等待总时长 1.62s）；峰值连接 4/4，零违约、零失败 |
| `CapacityReleasePolicy` | 释放容量优先：`release_before_verify=True` 时切换一开始就退役旧池并回收全部空闲连接；等待压力超阈值还会 `RECLAIM_IDLE/RETIRE_OLD`；新池失败后异步重建旧池 | **B** 新参数握手必失败，旧池预热 3 条，重建延迟 0.6s | 时间线为 `old_retired(回收3) → new_pool_init_failed → old_rebuild_start → old_rebuilt(0.60s)`；失败窗口 6 个并发请求全部 `SwitchUnavailable` 快速失败；重建后第二波 4/4 恢复并走 v1；全程 cap=4 无违约 |
| `SessionRetentionPolicy`（对照 B'） | 同样的新池初始化失败 | 旧池 3 条预热、8 并发 | `begin → rolled_back`，旧池始终 RUNNING；8/8 全部由 v1 成功（池扩到 4 条仍在 cap 内），**零请求失败**；代价仅为切换暂停 |

测试中的阈值断言留有调度余量（例如场景 A 断言关闭跨度 ≥ 长会话时长 − 0.12s、
最大排队等待 ≥ 长会话时长 × 0.5；场景 B 断言失败波次 ≥5/6、重建耗时
≥ 设定延迟 − 0.12s），连续 5 轮重复运行无抖动。

## 关键时序（场景 A，实测一次）

```
t=0.000  两个长会话已持有 v1 连接（预算 held=2）；switch_begin；新池预热（held=3）
t≈0.02   6 个短调用发起：1 个用新池空闲连接，1 个新建（held=4 满），
         2 个在总预算 FIFO 队列等待，2 个在新池容量队列等待（0.10s 后复用）
t=0.18   中途断言：旧池 checked_out=2、state=running、未关闭
t=0.800  两个长会话归还 → 旧池出现 2 条空闲连接
t≈0.810  supervisor 推断 CLOSE_OLD（在途=0 且旧队列=0 且新池就绪）
         → 关闭旧池 2 条连接、释放 2 个预算令牌 → 队列等待者获授权建连并完成
结果      6/6 成功且全部 v2；old_closed 跨度 0.810s；最大准入等待 0.809s
```

## 接入真实系统的替换点

1. 用真实驱动实现 `ConnectionFactory.open(ConnParams, tenant)`：建立 socket/握手、
   应用超时与认证；`ConnParams` 可直接承载两套 DSN/参数版本。
2. 把 `Clock` 换成生产时钟（默认 `time.monotonic`）；负载侧的 `hold` 模拟替换为
   真实业务调用。
3. `RollingSwitchover` 可作为进程内协调器嵌入服务；多实例部署时，预算与
   等待队列需要替换为集群级配额（如 Redis/数据库计数 + 分布式锁），
   决策表 `infer_retirement` 与状态机可直接复用。
4. 生产中建议保留 `SessionRetentionPolicy` 作为默认（先验证新池再释放旧容量），
   `CapacityReleasePolicy` 仅在容量极度紧张且新参数已通过金丝雀验证时使用。

## 测试覆盖清单（24）

- `TestConnectionBudget`（3）：硬上限/快路径、超时移除等待者、FIFO 顺序与链式泵出；
- `TestTenantLedger`（2）：租户名额准入/归还、租户×版本记账；
- `TestPool`（5）：空闲复用、max_size 队列超时与归还后服务、reap 归还预算、
  排空超时报告在途长任务、force 强关；
- `TestRetirementInference`（7）：关闭条件、旧队列等待、长会话在途等待、
  新池未就绪等待、容量策略压力回收/强制退役、保留策略不激进回收；
- `TestTenantAdmissionRouting`（2）：协调器租户配额、长会话版本粘滞；
- `TestHappyRollingSwitch`（1）：端到端迁移 + supervisor 自动关旧池 + cap 不变量；
- `TestOldCloseInferredFromWaitingRequests`（1）：等待请求驱动关闭时机的确定性集成；
- `TestScenarioARetainSessionCost`（1）：保会话代价的完整量化断言；
- `TestScenarioBNewPoolInitFailure`（2）：释放容量代价 + 验证优先对照。
