"""滚动连接参数切换的测试套件。

覆盖：
1. 全局总连接预算（cap/FIFO/超时/统计）；
2. 租户级准入与归还台账；
3. 版本池（复用、容量队列、回收预算、排空超时、强关）；
4. 旧池关闭时机的等待队列推断（纯决策表 + 集成）；
5. 正常滚动切换端到端（supervisor 自动推断关闭旧池、总连接数不超限）；
6. 场景 A：旧池长任务不可释放 —— 优先保持会话的代价；
7. 场景 B：新池初始化失败 —— 优先释放容量的代价，以及验证优先策略的对照。

运行：
    PYTHONPATH=. python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rolling_switch import (  # noqa: E402
    AdmissionTimeout,
    CallKind,
    CapacityReleasePolicy,
    ConnParams,
    ConnectionBudget,
    FakeConnectionFactory,
    Pool,
    PoolClosedError,
    PoolDrainTimeout,
    PoolState,
    RollingSwitchover,
    RetirementAction,
    RetirementSnapshot,
    SessionRetentionPolicy,
    SwitchPhase,
    TenantLedger,
    infer_retirement,
)
from rolling_switch.workload import (  # noqa: E402
    StateSampler,
    WorkloadResult,
    run_short_calls,
    wait_until,
)


def params(version: str = "v1", **kw) -> ConnParams:
    return ConnParams(version=version, dsn=f"dsn://{version}-db/app", **kw)


def make_switch(**kw) -> RollingSwitchover:
    kw.setdefault("factory", FakeConnectionFactory())
    kw.setdefault("total_cap", 4)
    kw.setdefault("old_pool_max", 4)
    kw.setdefault("new_pool_max", 4)
    kw.setdefault("policy", SessionRetentionPolicy())
    return RollingSwitchover(params("v1"), params("v2"), **kw)


# ----------------------------------------------------------------------
# 1. 全局连接预算
# ----------------------------------------------------------------------
class TestConnectionBudget(unittest.TestCase):
    def test_cap_is_hard_limit_and_fast_path(self):
        b = ConnectionBudget(cap=2)
        l1 = b.acquire()
        l2 = b.acquire()
        self.assertEqual(b.held, 2)
        self.assertIsNone(b.try_acquire())
        l1.release()
        l3 = b.try_acquire()
        self.assertIsNotNone(l3)
        l2.release()
        l3.release()
        self.assertEqual(b.held, 0)

    def test_timeout_removes_waiter_and_allows_next(self):
        b = ConnectionBudget(cap=1)
        held = b.acquire()
        with self.assertRaises(AdmissionTimeout):
            b.acquire(timeout=0.05)
        self.assertEqual(b.queued, 0)
        self.assertEqual(b.timeout_count, 1)
        held.release()
        lease = b.acquire(timeout=0.5)
        lease.release()

    def test_fifo_waiters_are_served_in_order(self):
        b = ConnectionBudget(cap=1)
        main = b.acquire()
        order: list[str] = []
        order_lock = threading.Lock()

        def worker(name: str) -> None:
            lease = b.acquire(timeout=2.0)
            with order_lock:
                order.append(name)
            lease.release()

        t1 = threading.Thread(target=worker, args=("first",))
        t2 = threading.Thread(target=worker, args=("second",))
        t1.start(); t2.start()
        self.assertTrue(wait_until(lambda: b.queued == 2, 2.0))
        main.release()
        t1.join(3); t2.join(3)
        self.assertFalse(t1.is_alive() or t2.is_alive())
        self.assertEqual(order, ["first", "second"])
        self.assertGreaterEqual(b.total_wait_time, 0.0)


# ----------------------------------------------------------------------
# 2. 租户台账
# ----------------------------------------------------------------------
class TestTenantLedger(unittest.TestCase):
    def test_per_tenant_admission_and_return(self):
        ledger = TenantLedger(max_per_tenant=1)
        lease = ledger.admit("t-a", timeout=0.2)
        self.assertEqual(ledger.held("t-a"), 1)
        with self.assertRaises(AdmissionTimeout):
            ledger.admit("t-a", timeout=0.05)
        # 其他租户不受影响
        lease_b = ledger.admit("t-b", timeout=0.2)
        lease_b.release()
        lease.release()
        self.assertEqual(ledger.held("t-a"), 0)
        self.assertEqual(ledger.held("t-b"), 0)

    def test_version_accounting(self):
        ledger = TenantLedger()
        ledger.note_connection("t1", "v1", +1)
        ledger.note_connection("t1", "v1", +1)
        ledger.note_connection("t1", "v2", +1)
        self.assertEqual(ledger.held_on_version("t1", "v1"), 2)
        self.assertEqual(ledger.held_on_version("t1", "v2"), 1)
        self.assertEqual(ledger.tenants_on_version("v1"), {"t1": 2})
        ledger.note_connection("t1", "v1", -2)
        self.assertEqual(ledger.held_on_version("t1", "v1"), 0)


# ----------------------------------------------------------------------
# 3. 连接池
# ----------------------------------------------------------------------
class TestPool(unittest.TestCase):
    def setUp(self):
        self.factory = FakeConnectionFactory()
        self.budget = ConnectionBudget(cap=4)
        self.pool = Pool("old", params("v1"), self.factory, self.budget, max_size=2)

    def test_idle_connection_is_reused(self):
        self.pool.prewarm(1)
        c1 = self.pool.checkout("t1", timeout=1)
        self.assertEqual(self.pool.idle_count, 0)
        self.pool.checkin(c1)
        c2 = self.pool.checkout("t1", timeout=1)
        self.assertIs(c1, c2)
        self.pool.checkin(c2)

    def test_pool_max_queue_times_out_then_serves_after_return(self):
        budget = ConnectionBudget(cap=4)
        pool = Pool("old-one", params("v1"), self.factory, budget, max_size=1)
        c1 = pool.checkout("t1", timeout=1)
        with self.assertRaises(AdmissionTimeout):
            pool.checkout("t2", timeout=0.05)
        self.assertEqual(pool.stats.queue_timeouts, 1)
        pool.checkin(c1)
        c2 = pool.checkout("t2", timeout=1)
        self.assertEqual(c2, c1)
        pool.checkin(c2)
        pool.close(force=True)

    def test_reap_idle_returns_budget_tokens(self):
        self.pool.prewarm(2)
        self.assertEqual(self.budget.held, 2)
        self.assertEqual(self.factory.live, 2)
        reaped = self.pool.reap_idle()
        self.assertEqual(reaped, 2)
        self.assertEqual(self.budget.held, 0)
        self.assertEqual(self.factory.live, 0)
        self.assertEqual(self.pool.open_count, 0)

    def test_close_drain_timeout_reports_outstanding_long_task(self):
        conn = self.pool.checkout("long-tenant", timeout=1)
        with self.assertRaises(PoolDrainTimeout) as ctx:
            self.pool.close(timeout=0.1)
        self.assertEqual(ctx.exception.held_outstanding, 1)
        # 排空超时不应把池标记为关闭：长会话仍持有连接，旧池继续可用
        self.assertIs(self.pool.state, PoolState.RUNNING)
        self.assertFalse(conn.closed)
        # 长任务归还后，优雅关闭成功
        self.pool.checkin(conn)
        closed = self.pool.close(timeout=1)
        self.assertEqual(closed, 1)
        self.assertIs(self.pool.state, PoolState.CLOSED)
        self.assertEqual(self.budget.held, 0)
        with self.assertRaises(PoolClosedError):
            self.pool.checkout("x", timeout=0.2)

    def test_force_close_tears_down_held_connections(self):
        conn = self.pool.checkout("t", timeout=1)
        closed = self.pool.close(force=True)
        self.assertEqual(closed, 1)
        self.assertTrue(conn.closed)
        self.assertEqual(self.budget.held, 0)
        self.assertIs(self.pool.state, PoolState.CLOSED)


# ----------------------------------------------------------------------
# 4. 等待队列 → 旧池关闭推断（纯决策表）
# ----------------------------------------------------------------------
def snapshot(**overrides) -> RetirementSnapshot:
    base = dict(
        phase="new_ready",
        old_state="running",
        new_state="running",
        old_checked_out=0,
        old_idle=0,
        old_open=0,
        old_queue_depth=0,
        new_ready=True,
        new_failed=False,
        new_open=1,
        new_queue_depth=0,
        budget_cap=4,
        budget_held=1,
        budget_queued=0,
        budget_wait_ages=[],
        pinned_tenants={},
        migrated_count=2,
    )
    base.update(overrides)
    return RetirementSnapshot(**base)


class TestRetirementInference(unittest.TestCase):
    def test_close_when_drained_and_no_waiters(self):
        d = infer_retirement(snapshot())
        self.assertIs(d.action, RetirementAction.CLOSE_OLD)
        self.assertIn("等待队列已空", d.reason)

    def test_wait_while_old_pool_has_waiting_request(self):
        d = infer_retirement(snapshot(old_queue_depth=1))
        self.assertIs(d.action, RetirementAction.WAIT)
        self.assertIn("等待", d.reason)

    def test_wait_while_long_sessions_held(self):
        d = infer_retirement(
            snapshot(old_checked_out=2, old_open=2, pinned_tenants={"long-a": 2})
        )
        self.assertIs(d.action, RetirementAction.WAIT)
        self.assertIn("在途连接", d.reason)

    def test_wait_when_new_pool_not_ready(self):
        d = infer_retirement(snapshot(new_ready=False, new_open=0))
        self.assertIs(d.action, RetirementAction.WAIT)

    def test_capacity_policy_reclaims_idle_under_wait_pressure(self):
        # 旧池尚有 1 条在途（不能关）+ 2 条空闲；等待压力来自预算队列
        d = infer_retirement(
            snapshot(
                old_checked_out=1, old_open=3, old_idle=2,
                budget_queued=3, budget_wait_ages=[0.02],
            ),
            mode="release_capacity",
            pressure_waiters=2,
        )
        self.assertIs(d.action, RetirementAction.RECLAIM_IDLE)

    def test_capacity_policy_forces_retire_when_no_idle_left(self):
        # 旧池 2 条连接全部被长会话占用、无空闲可回收，压力持续
        d = infer_retirement(
            snapshot(
                old_checked_out=2, old_open=2, old_idle=0,
                pinned_tenants={"long-a": 2},
                budget_queued=3, budget_wait_ages=[0.3],
            ),
            mode="release_capacity",
            pressure_waiters=2,
            pressure_age=0.1,
            allow_force_retire=True,
        )
        self.assertIs(d.action, RetirementAction.RETIRE_OLD)

    def test_retention_policy_does_not_aggressively_reclaim(self):
        d = infer_retirement(
            snapshot(
                old_checked_out=2, old_open=2, old_idle=0,
                pinned_tenants={"long-a": 2},
                budget_queued=3, budget_wait_ages=[0.3],
            ),
            mode="retain_sessions",
        )
        self.assertIs(d.action, RetirementAction.WAIT)
        self.assertIn("在途连接", d.reason)


# ----------------------------------------------------------------------
# 5. 租户级准入 / 路由记账集成
# ----------------------------------------------------------------------
class TestTenantAdmissionRouting(unittest.TestCase):
    def test_per_tenant_quota_is_enforced_by_coordinator(self):
        sw = make_switch(max_per_tenant=1)
        sw.start_old(warm=1)
        sw.begin()
        sw.migrate_tenant("t1")
        first = sw.acquire("t1", CallKind.SHORT, timeout=1)
        self.assertEqual(first.version, "v2")  # 已迁移 → 新池预热连接
        with self.assertRaises(AdmissionTimeout):
            sw.acquire("t1", CallKind.SHORT, timeout=0.1)
        first.release()
        self.assertEqual(sw.ledger.held("t1"), 0)
        self.assertEqual(sw.ledger.held_on_version("t1", "v2"), 0)
        sw.stop_supervisor()

    def test_long_session_is_version_pinned_to_old(self):
        sw = make_switch()
        sw.start_old(warm=1)
        long_lease = sw.acquire("long-tenant", CallKind.LONG_SESSION, timeout=1)
        self.assertEqual(long_lease.version, "v1")
        self.assertEqual(sw.pins["long-tenant"], "old")
        sw.begin()
        # 同一租户新发起的长会话仍粘滞旧版本
        long2 = sw.acquire("long-tenant", CallKind.LONG_SESSION, timeout=1)
        self.assertEqual(long2.version, "v1")
        long2.release()
        long_lease.release()
        sw.stop_supervisor()


# ----------------------------------------------------------------------
# 6. 正常滚动切换端到端
# ----------------------------------------------------------------------
class TestHappyRollingSwitch(unittest.TestCase):
    def test_short_calls_move_to_new_and_old_closes_from_empty_queues(self):
        sw = make_switch(policy=SessionRetentionPolicy(), supervisor_interval=0.01)
        sw.start_old(warm=2)
        sampler = StateSampler(sw, 0.005).start()
        self.assertEqual(sw.begin(), SwitchPhase.NEW_READY)
        for t in ("tenant-a", "tenant-b", "tenant-c"):
            sw.migrate_tenant(t)
        sw.start_supervisor()

        result = run_short_calls(
            sw, ["tenant-a", "tenant-b", "tenant-c"],
            calls_per_tenant=4, hold=0.01, concurrency=6, timeout=3,
        )
        self.assertEqual(len(result.failures), 0, msg=result.summary())
        self.assertTrue(wait_until(lambda: sw.phase is SwitchPhase.COMPLETED, 5))
        sw.stop_supervisor()
        sampler.stop()

        # 所有短调用都落在新池
        self.assertTrue(all(o.version == "v2" for o in result.successes))
        # 旧池已由推断逻辑关闭
        self.assertIs(sw.old.state, PoolState.CLOSED)
        # 过渡期总连接数从不超过 cap
        self.assertEqual(sampler.cap_violations, [])
        self.assertLessEqual(sw.budget.peak_held, 4)
        self.assertFalse(
            [e for e in sw.events() if e["event"] == "supervisor_error"],
            msg=sw.events(),
        )
        # 旧池关闭事件由一次 CLOSE_OLD 决策产生
        self.assertEqual(len(sw.events("old_pool_closed")), 1)


# ----------------------------------------------------------------------
# 7. 等待队列直接驱动旧池关闭时机（关键需求）
# ----------------------------------------------------------------------
class TestOldCloseInferredFromWaitingRequests(unittest.TestCase):
    def test_old_pool_waits_for_queued_request_then_closes(self):
        sw = make_switch(total_cap=4, old_pool_max=1, new_pool_max=2,
                         policy=SessionRetentionPolicy())
        sw.start_old(warm=1)  # 旧池唯一连接处于空闲
        self.assertEqual(sw.begin(), SwitchPhase.NEW_READY)

        # 一个未迁移租户的在途调用占住旧池唯一连接
        holder = sw.acquire("holder", CallKind.SHORT, timeout=1)
        self.assertEqual(holder.version, "v1")

        # 另一个未迁移租户的请求在旧池队列上等待
        box: dict = {}

        def waiter() -> None:
            try:
                box["lease"] = sw.acquire("laggard", CallKind.SHORT, timeout=3)
                box["ok"] = True
            except Exception as exc:  # noqa: BLE001
                box["error"] = repr(exc)

        t = threading.Thread(target=waiter, daemon=True)
        t.start()
        self.assertTrue(wait_until(lambda: sw.old.queue_depth >= 1, 2))

        snap = sw.snapshot()
        self.assertEqual(snap.old_queue_depth, 1)
        decision = sw.policy.evaluate(snap)
        self.assertIs(decision.action, RetirementAction.WAIT)
        self.assertIn("等待", decision.reason)
        # 手动执行一次监督决策：旧池必须保持打开
        self.assertIs(sw.supervise_once().action, RetirementAction.WAIT)
        self.assertIs(sw.old.state, PoolState.RUNNING)
        self.assertIsNot(sw.phase, SwitchPhase.COMPLETED)

        # 占用人归还 → 等待者被放行
        holder.release()
        self.assertTrue(wait_until(lambda: "lease" in box, 3), box)
        t.join(2)
        self.assertTrue(box.get("ok"), msg=box)
        self.assertEqual(box["lease"].version, "v1")
        box["lease"].release()

        # 旧池彻底排空、旧队列清空后，推断应给出 CLOSE_OLD
        self.assertTrue(wait_until(lambda: sw.old.checked_out_count == 0, 2))
        decision = sw.supervise_once()
        self.assertIs(decision.action, RetirementAction.CLOSE_OLD)
        self.assertIs(sw.old.state, PoolState.CLOSED)
        self.assertIs(sw.phase, SwitchPhase.COMPLETED)


# ----------------------------------------------------------------------
# 8. 场景 A：旧池长任务不可释放 → 优先保持会话的代价
# ----------------------------------------------------------------------
class TestScenarioARetainSessionCost(unittest.TestCase):
    LONG_HOLD = 0.5

    def test_long_undeletable_tasks_delay_old_close_and_queue_new_calls(self):
        factory = FakeConnectionFactory()
        sw = RollingSwitchover(
            params("v1"), params("v2"), factory,
            total_cap=4, old_pool_max=4, new_pool_max=4,
            policy=SessionRetentionPolicy(), supervisor_interval=0.01,
        )
        sw.start_old(warm=2)
        sampler = StateSampler(sw, interval=0.005).start()

        # 两个租户在切换前持有长会话，各占一条旧连接，持续 LONG_HOLD
        long_leases = []
        release_threads: list[threading.Thread] = []
        for tenant in ("long-a", "long-b"):
            lease = sw.acquire(tenant, CallKind.LONG_SESSION, timeout=2)
            long_leases.append(lease)
            th = threading.Thread(
                target=lambda l=lease: (time.sleep(self.LONG_HOLD), l.release()),
                daemon=True,
            )
            th.start()
            release_threads.append(th)

        sw.begin()
        for tenant in ("short-1", "short-2", "short-3"):
            sw.migrate_tenant(tenant)
        sw.start_supervisor()

        # 短调用冲击波在后台跑，主线程在长会话存续期间做中途断言
        work_box: dict = {}

        def run_workload() -> None:
            work_box["result"] = run_short_calls(
                sw, ["short-1", "short-2", "short-3"],
                calls_per_tenant=2, hold=0.10, concurrency=6, timeout=5,
            )

        wt = threading.Thread(target=run_workload, daemon=True)
        wt.start()

        time.sleep(0.15)
        # 长任务仍在：旧池两条连接被占，旧池绝不能被关闭，切换未完成
        self.assertEqual(sw.old.checked_out_count, 2)
        self.assertIs(sw.old.state, PoolState.RUNNING)
        self.assertIsNot(sw.phase, SwitchPhase.COMPLETED)
        self.assertEqual(sw.snapshot().old_checked_out, 2)

        wt.join(10)
        self.assertNotIn("error", work_box)
        result: WorkloadResult = work_box["result"]  # type: ignore[name-defined]
        self.assertEqual(len(result.failures), 0, msg=result.summary())

        self.assertTrue(wait_until(lambda: sw.phase is SwitchPhase.COMPLETED, 6))
        sw.stop_supervisor()
        sampler.stop()
        for th in release_threads:
            th.join(2)

        # —— 不变量：过渡期总连接数始终 ≤ 4 ——
        self.assertEqual(sampler.cap_violations, [])
        self.assertLessEqual(sw.budget.peak_held, 4)
        self.assertFalse([e for e in sw.events() if e["event"] == "supervisor_error"])

        # —— 代价 1：旧池关闭时刻被最长长会话拖住（≈ LONG_HOLD） ——
        span = sw.span("switch_begin", "old_pool_closed")
        self.assertIsNotNone(span)
        self.assertGreaterEqual(span, self.LONG_HOLD - 0.12, msg=f"span={span}")
        self.assertLess(span, self.LONG_HOLD + 1.5)

        long_release_ts = max(
            e["t"] for e in sw.events("call_released")
            if e.get("kind") == "long_session"
        )
        close_ts = sw.events("old_pool_closed")[0]["t"]
        self.assertGreaterEqual(close_ts + 0.05, long_release_ts)

        # —— 代价 2：被总预算挡住的短调用产生显著排队等待 ——
        waits = result.acquire_wait_stats()
        self.assertGreaterEqual(waits["max"], self.LONG_HOLD * 0.5, msg=waits)
        self.assertGreaterEqual(sw.budget.wait_count, 1)
        self.assertGreaterEqual(sw.budget.total_wait_time, 0.2)
        self.assertGreaterEqual(sampler.max_budget_queued, 1)

        # —— 收益：短调用最终全部由新池承接；长会话租约均被正常归还（非强杀） ——
        self.assertTrue(all(o.version == "v2" for o in result.successes))
        self.assertTrue(all(lease._released for lease in long_leases))


# ----------------------------------------------------------------------
# 9. 场景 B：新池初始化失败 → 优先释放容量的代价
# ----------------------------------------------------------------------
class TestScenarioBNewPoolInitFailure(unittest.TestCase):
    REBUILD_DELAY = 0.5

    def test_capacity_first_release_causes_failure_window_then_rebuild(self):
        factory = FakeConnectionFactory()
        policy = CapacityReleasePolicy(
            release_before_verify=True,
            rebuild_delay=self.REBUILD_DELAY,
            pressure_waiters=2,
        )
        sw = RollingSwitchover(
            params("v1"),
            params("v2", fail_init=True, handshake_delay=0.01,
                   init_error="new endpoint handshake reset"),
            factory,
            total_cap=4, old_pool_max=4, new_pool_max=4,
            policy=policy, supervisor_interval=0.02,
        )
        sw.start_old(warm=3)
        sampler = StateSampler(sw, interval=0.005).start()

        phase = sw.begin()
        # 容量优先策略在新池验证前就释放了旧池，失败钩子已触发异步重建
        self.assertIs(phase, SwitchPhase.RECOVERING_OLD)
        self.assertIs(sw.old.state, PoolState.RETIRING)
        self.assertEqual(sw.old.open_count, 0)
        self.assertEqual(sw.budget.held, 0)

        # 顺序证据：释放旧容量 → 新池初始化失败
        retire_ts = sw.events("old_retired")[0]["t"]
        fail_ts = sw.events("new_pool_init_failed")[0]["t"]
        self.assertLess(retire_ts, fail_ts)
        self.assertIsNotNone(sw.new_init_error)
        self.assertIn("handshake", str(sw.new_init_error))

        # 失败窗口内的并发调用：无池可服务，快速失败（容量释放的直接代价）
        barrier = threading.Barrier(6)
        wave1 = run_short_calls(
            sw, [f"burst-{i}" for i in range(6)],
            hold=0.01, concurrency=6, timeout=1.0, start_barrier=barrier,
        )
        self.assertGreaterEqual(len(wave1.failures), 5, msg=wave1.summary())
        self.assertTrue(
            all("SwitchUnavailable" in o.error for o in wave1.failures),
            msg=[o.error for o in wave1.failures],
        )
        self.assertLessEqual(len(wave1.successes), 1)
        self.assertGreaterEqual(sw.metrics.failed_acquisitions, len(wave1.failures))

        # 旧池重建完成（承担 REBUILD_DELAY 的重建代价）
        self.assertTrue(
            wait_until(lambda: sw.phase is SwitchPhase.ROLLED_BACK, 5),
            msg=sw.phase,
        )
        rebuild_cost = sw.span("old_rebuild_start", "old_rebuilt")
        self.assertIsNotNone(rebuild_cost)
        self.assertGreaterEqual(rebuild_cost, self.REBUILD_DELAY - 0.12)

        # 重建后第二波流量恢复，全部由（重建的）旧 v1 池服务
        wave2 = run_short_calls(
            sw, [f"recover-{i}" for i in range(4)],
            hold=0.01, concurrency=4, timeout=2.0,
        )
        self.assertEqual(len(wave2.failures), 0, msg=wave2.summary())
        self.assertTrue(all(o.version == "v1" for o in wave2.successes))

        sampler.stop()
        sw.stop_supervisor()
        self.assertEqual(sampler.cap_violations, [])
        # 代价汇总可观测：失败数 + 重建耗时 + 新池建连失败计数
        self.assertGreaterEqual(factory.total_failed, 1)
        self.assertGreaterEqual(len(wave1.failures), 5)

    def test_retention_first_policy_keeps_old_pool_and_zero_failures(self):
        """对照：验证优先（先确认新池可用再动旧池）遇到同样的初始化失败。"""
        factory = FakeConnectionFactory()
        sw = RollingSwitchover(
            params("v1"),
            params("v2", fail_init=True),
            factory,
            total_cap=4, old_pool_max=4, new_pool_max=4,
            policy=SessionRetentionPolicy(),
            supervisor_interval=0.02,
        )
        sw.start_old(warm=3)
        sampler = StateSampler(sw, interval=0.005).start()

        phase = sw.begin()
        self.assertIs(phase, SwitchPhase.ROLLED_BACK)
        # 旧池原封不动：仍在 RUNNING，3 条预热连接都在，从未被退役/回收
        self.assertIs(sw.old.state, PoolState.RUNNING)
        self.assertEqual(sw.old.open_count, 3)
        self.assertEqual(sw.events("old_retired"), [])
        self.assertEqual(sw.events("old_pool_closed"), [])

        result = run_short_calls(
            sw, [f"safe-{i}" for i in range(8)],
            hold=0.02, concurrency=8, timeout=2.0,
        )
        self.assertEqual(len(result.failures), 0, msg=result.summary())
        self.assertTrue(all(o.version == "v1" for o in result.successes))
        self.assertEqual(sampler.cap_violations, [])
        self.assertLessEqual(sw.budget.peak_held, 4)

        sampler.stop()
        sw.stop_supervisor()
        self.assertEqual(factory.total_failed, 1)  # 只有新池那一次探测失败


if __name__ == "__main__":
    unittest.main(verbosity=2)
