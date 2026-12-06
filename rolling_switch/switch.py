"""滚动切换协调器：把预算、租户台账、两个版本池与退役策略编排起来。

对外主入口：

>>> sw = RollingSwitchover(old_params, new_params, factory, total_cap=4, ...)
>>> sw.start_old(warm=2)
>>> sw.begin()                      # 按策略初始化新池、执行切换动作
>>> sw.migrate_tenant("t1")         # 租户准入新池（仅影响短调用路由）
>>> with sw.call("t1") as conn:     # 以租户为单位准入并取连接
...     ...
>>> sw.start_supervisor()           # 后台按等待队列推断并关闭旧池
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional

from .budget import ConnectionBudget
from .clock import Clock
from .connections import ConnParams, Connection, FakeConnectionFactory
from .errors import AdmissionTimeout, PoolClosedError, SwitchUnavailable
from .ledger import TenantLedger, TenantLease
from .pool import Pool, PoolState
from .policy import (
    CapacityReleasePolicy,
    RetirementAction,
    RetirementDecision,
    RetirementSnapshot,
    SessionRetentionPolicy,
    SwitchPolicy,
)


class SwitchPhase(str, Enum):
    NOT_STARTED = "not_started"
    MIGRATING = "migrating"          # 已 begin，新池初始化/策略动作进行中
    NEW_READY = "new_ready"          # 新池初始化成功，迁移租户短调用走新池
    DRAINING_OLD = "draining_old"    # 旧池已开始退役/排空
    COMPLETED = "completed"          # 旧池已关闭，切换完成
    NEW_FAILED = "new_failed"        # 新池初始化失败（策略处理中）
    RECOVERING_OLD = "recovering_old"  # 旧容量已释放，正在重建旧池
    ROLLED_BACK = "rolled_back"      # 已回滚：全部流量仍由旧版本服务


class CallKind(str, Enum):
    SHORT = "short"
    LONG_SESSION = "long_session"


@dataclass
class SwitchMetrics:
    attempts: int = 0
    successful: int = 0
    failed_acquisitions: int = 0
    reroutes: int = 0
    begin_at: Optional[float] = None
    new_ready_at: Optional[float] = None
    new_failed_at: Optional[float] = None
    old_released_at: Optional[float] = None
    old_closed_at: Optional[float] = None
    rollback_at: Optional[float] = None
    rebuild_started_at: Optional[float] = None
    rebuilt_at: Optional[float] = None
    completed_at: Optional[float] = None


class CallLease:
    """一次租户调用的完整租约：持有连接 + 租户名额，释放时按租户归还。

    幂等；同时支持 ``with`` 语法。
    """

    def __init__(
        self,
        sw: "RollingSwitchover",
        tenant: str,
        kind: CallKind,
        conn: Connection,
        pool: Pool,
        ledger_lease: TenantLease,
        route: str = "old",
    ):
        self._sw = sw
        self.tenant = tenant
        self.kind = kind
        self.conn = conn
        self.pool = pool
        self.route = route
        self.version = pool.version
        self._ledger_lease = ledger_lease
        self._released = False
        self.acquired_at = sw.clock.now()

    @property
    def connection(self) -> Connection:
        return self.conn

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        held_for = self._sw.clock.now() - self.acquired_at
        # 1) 连接归还到对应版本池（空闲可复用/可被回收）
        returned = self.pool.checkin(self.conn)
        # 2) 租户 × 版本记账回退
        self._sw.ledger.note_connection(self.tenant, self.version, -1)
        # 3) 租户并发名额归还
        self._ledger_lease.release()
        self._sw.record(
            "call_released",
            tenant=self.tenant,
            version=self.version,
            kind=self.kind.value,
            held_seconds=round(held_for, 6),
            checkin_accepted=returned,
        )

    def __enter__(self) -> Connection:
        return self.conn

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


class RollingSwitchover:
    def __init__(
        self,
        old_params: ConnParams,
        new_params: ConnParams,
        factory: Optional[FakeConnectionFactory] = None,
        *,
        total_cap: int = 8,
        old_pool_max: int = 8,
        new_pool_max: int = 8,
        max_per_tenant: Optional[int] = None,
        policy: Optional[SwitchPolicy] = None,
        clock: Optional[Clock] = None,
        supervisor_interval: float = 0.01,
    ):
        self.old_params = old_params
        self.new_params = new_params
        self.clock = clock or Clock()
        self.factory = factory or FakeConnectionFactory(self.clock)
        self.budget = ConnectionBudget(total_cap, self.clock)
        self.ledger = TenantLedger(max_per_tenant, self.clock)
        self.policy: SwitchPolicy = policy or SessionRetentionPolicy()
        self.supervisor_interval = supervisor_interval

        self._ref_lock = threading.RLock()
        self._old = Pool(
            "old-pool-v1", old_params, self.factory, self.budget,
            max_size=old_pool_max, clock=self.clock,
        )
        self._new = Pool(
            "new-pool-v2", new_params, self.factory, self.budget,
            max_size=new_pool_max, clock=self.clock,
        )

        self.phase = SwitchPhase.NOT_STARTED
        self.migrated: set[str] = set()
        self.pins: dict[str, str] = {}
        self.new_init_error: Optional[BaseException] = None
        self.metrics = SwitchMetrics()
        self.timeline: list[dict[str, Any]] = []
        self._timeline_lock = threading.Lock()

        self._sup_stop = threading.Event()
        self._sup_thread: Optional[threading.Thread] = None
        self._rebuild_thread: Optional[threading.Thread] = None
        self._lifecycle_lock = threading.Lock()

    # ------------------------------------------------------------------
    # 事件时间线（演示/测试据此断言顺序与代价）
    # ------------------------------------------------------------------
    def record(self, event: str, **fields: Any) -> dict[str, Any]:
        entry = {"t": self.clock.now(), "event": event, **fields}
        with self._timeline_lock:
            self.timeline.append(entry)
        return entry

    def events(self, event: Optional[str] = None) -> list[dict[str, Any]]:
        with self._timeline_lock:
            if event is None:
                return list(self.timeline)
            return [e for e in self.timeline if e["event"] == event]

    def elapsed_since(self, event_name: str) -> Optional[float]:
        """从指定事件到当前（或最后一条时间线）的秒数。"""
        evs = self.events(event_name)
        if not evs:
            return None
        return self.clock.now() - evs[-1]["t"]

    def span(self, start_event: str, end_event: str) -> Optional[float]:
        a = self.events(start_event)
        b = self.events(end_event)
        if not a or not b:
            return None
        return b[0]["t"] - a[0]["t"]

    # ------------------------------------------------------------------
    # 池引用（重建旧池时整体替换）
    # ------------------------------------------------------------------
    @property
    def old(self) -> Pool:
        with self._ref_lock:
            return self._old

    @property
    def new(self) -> Pool:
        with self._ref_lock:
            return self._new

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------
    def start_old(self, warm: int = 0) -> Pool:
        """启动旧版本池（模拟切换前已在服务的存量池），可预热存量连接。"""
        self.record("old_pool_start", version=self.old_params.version, warm=warm)
        if warm:
            self._old.prewarm(warm)
        return self._old

    def migrate_tenant(self, tenant: str) -> None:
        """租户准入新池：此后该租户的**短调用**优先路由到新池。"""
        self.migrated.add(tenant)
        self.record("tenant_migrated", tenant=tenant, migrated_count=len(self.migrated))

    def begin(self) -> SwitchPhase:
        """开始滚动切换：执行策略的 begin 动作并初始化新池。"""
        with self._lifecycle_lock:
            if self.phase is not SwitchPhase.NOT_STARTED:
                return self.phase
            self.metrics.begin_at = self.clock.now()
            self.phase = SwitchPhase.MIGRATING
            self.record(
                "switch_begin",
                policy=self.policy.name,
                total_cap=self.budget.cap,
                old_max=self._old.max_size,
                new_max=self._new.max_size,
                old_open=self._old.open_count,
            )

            # 策略前置动作（容量优先策略会在这里释放旧容量）
            self.policy.on_begin(self)

            # 初始化新池（可能失败 —— 场景 B）
            try:
                self._new.initialize(min_size=1)
                self.metrics.new_ready_at = self.clock.now()
                self.phase = SwitchPhase.NEW_READY
                self.record(
                    "new_pool_ready",
                    version=self.new_params.version,
                    open=self._new.open_count,
                    init_cost=self.metrics.new_ready_at - self.metrics.begin_at,
                )
                self.policy.on_new_ready(self)
            except BaseException as exc:  # 初始化失败是被演练的核心路径
                self.new_init_error = exc
                self.metrics.new_failed_at = self.clock.now()
                self.phase = SwitchPhase.NEW_FAILED
                self.record(
                    "new_pool_init_failed",
                    error_type=type(exc).__name__,
                    error=str(exc),
                    cost=self.metrics.new_failed_at - self.metrics.begin_at,
                )
                self.policy.on_new_init_failed(self, exc)
            return self.phase

    def rollback_to_old(self, reason: str = "") -> None:
        """回滚：旧池保持服务（验证优先策略的新池失败路径）。"""
        self.metrics.rollback_at = self.clock.now()
        self.phase = SwitchPhase.ROLLED_BACK
        self.record(
            "rollback_to_old",
            reason=reason,
            old_state=self._old.state.value,
            old_open=self._old.open_count,
            budget_held=self.budget.held,
        )

    def retire_old(self, reason: str = "") -> int:
        """标记旧池退役并立即回收其空闲连接（释放总预算）。"""
        old = self._old
        old.mark_retiring()
        reaped = old.reap_idle()
        if self.metrics.old_released_at is None:
            self.metrics.old_released_at = self.clock.now()
        if self.phase in (SwitchPhase.MIGRATING, SwitchPhase.NEW_READY):
            self.phase = SwitchPhase.DRAINING_OLD
        self.record(
            "old_retired",
            reason=reason,
            reaped_idle=reaped,
            old_open_after=old.open_count,
            budget_held=self.budget.held,
        )
        return reaped

    def close_old_pool(self, reason: str = "", *, force: bool = False) -> int:
        """关闭旧池（默认优雅排空；inference 已保证无在途/无等待）。"""
        old = self._old
        if old.state is PoolState.CLOSED:
            return 0
        closed = old.close(force=force)
        self.metrics.old_closed_at = self.clock.now()
        if self.phase not in (SwitchPhase.ROLLED_BACK, SwitchPhase.RECOVERING_OLD,
                              SwitchPhase.NEW_FAILED):
            self.phase = SwitchPhase.COMPLETED
        self.metrics.completed_at = self.clock.now()
        self.record("old_pool_closed", closed=closed, force=force, reason=reason)
        return closed

    def rebuild_old_async(self, delay: float = 0.0, reason: str = "") -> threading.Thread:
        """旧容量已释放且新池失败后，异步重建旧池（承担重建延迟）。"""
        if self._rebuild_thread is not None and self._rebuild_thread.is_alive():
            return self._rebuild_thread
        self.phase = SwitchPhase.RECOVERING_OLD
        self.metrics.rebuild_started_at = self.clock.now()
        self.record("old_rebuild_start", delay=delay, reason=reason)

        def _work() -> None:
            try:
                if delay:
                    self.clock.sleep(delay)
                rebuilt = Pool(
                    "old-pool-v1-rebuilt",
                    self.old_params,
                    self.factory,
                    self.budget,
                    max_size=self._old.max_size,
                    clock=self.clock,
                )
                rebuilt.initialize(min_size=1)
                with self._ref_lock:
                    previous = self._old
                    self._old = rebuilt
                # 退役的旧对象上可能还有零星在途连接，强制收尾释放预算
                try:
                    previous.close(force=True)
                except Exception:
                    pass
                self.metrics.rebuilt_at = self.clock.now()
                self.phase = SwitchPhase.ROLLED_BACK
                self.record(
                    "old_rebuilt",
                    rebuild_cost=self.metrics.rebuilt_at - self.metrics.rebuild_started_at,
                    old_open=rebuilt.open_count,
                    budget_held=self.budget.held,
                )
            except BaseException as exc:  # 重建也失败：保持不可用状态并记录
                self.record("old_rebuild_failed", error=str(exc))

        t = threading.Thread(target=_work, name="old-pool-rebuild", daemon=True)
        self._rebuild_thread = t
        t.start()
        return t

    # ------------------------------------------------------------------
    # 路由
    # ------------------------------------------------------------------
    def _pool_usable(self, pool: Pool) -> bool:
        return pool.state in (PoolState.RUNNING, PoolState.RETIRING) and (
            pool.state is PoolState.RUNNING or pool.checked_out_count > 0 or pool.idle_count > 0
        )

    def decide_route(self, tenant: str, kind: CallKind) -> Optional[str]:
        """返回 ``"old"`` / ``"new"``；无池可服务时返回 ``None``。"""
        old = self._old
        new = self._new
        phase = self.phase

        # 恢复窗口：旧池已释放、重建未完成，没有可服务的池
        if phase is SwitchPhase.RECOVERING_OLD:
            return None

        # 长会话版本粘滞：长会话必须留在它建立时的版本上
        if kind is CallKind.LONG_SESSION:
            pinned = self.pins.get(tenant, "old")
            if pinned == "new" and self._pool_usable(new):
                return "new"
            return "old" if self._pool_usable(old) else (
                "new" if self._pool_usable(new) else None
            )

        # 短调用：已迁移租户优先新池（新池必须可用）
        if tenant in self.migrated and self._pool_usable(new):
            return "new"

        # 回滚/失败后一律旧版本（可能是重建后的新对象）
        if phase in (SwitchPhase.NEW_FAILED, SwitchPhase.ROLLED_BACK):
            return "old" if self._pool_usable(old) else None

        return "old" if self._pool_usable(old) else (
            "new" if self._pool_usable(new) else None
        )

    # ------------------------------------------------------------------
    # 租户级准入与归还
    # ------------------------------------------------------------------
    def acquire(
        self,
        tenant: str,
        kind: CallKind | str = CallKind.SHORT,
        *,
        timeout: Optional[float] = 2.0,
    ) -> CallLease:
        """以租户为单位准入一次调用，返回 :class:`CallLease`。"""
        if isinstance(kind, str):
            kind = CallKind(kind)
        deadline = None if timeout is None else self.clock.now() + timeout
        self.metrics.attempts += 1

        # 第一层：租户并发名额准入
        ledger_lease = self.ledger.admit(
            tenant,
            timeout=None if deadline is None else max(0.0, deadline - self.clock.now()),
        )
        try:
            lease = self._acquire_on_route(tenant, kind, deadline, ledger_lease)
        except BaseException:
            ledger_lease.release()
            self.metrics.failed_acquisitions += 1
            raise
        self.metrics.successful += 1
        if kind is CallKind.LONG_SESSION:
            # 记录长会话的版本粘滞方向（"old"/"new"），后续同租户长调用沿用
            self.pins[tenant] = lease.route
        return lease

    def _acquire_on_route(
        self,
        tenant: str,
        kind: CallKind,
        deadline: Optional[float],
        ledger_lease: TenantLease,
    ) -> CallLease:
        route = self.decide_route(tenant, kind)
        if route is None:
            raise SwitchUnavailable(
                f"租户 {tenant!r} 的 {kind.value} 调用无可用连接池"
                f"（phase={self.phase.value}）"
            )

        remaining = None if deadline is None else max(0.0, deadline - self.clock.now())
        try:
            pool = self._old if route == "old" else self._new
            conn = pool.checkout(tenant, timeout=remaining)
        except PoolClosedError:
            # 路由选定后目标池恰好被关闭/退役：改道另一个可用池一次
            alt_route = "new" if route == "old" else "old"
            alt_pool = self._new if alt_route == "new" else self._old
            if self._pool_usable(alt_pool):
                self.metrics.reroutes += 1
                self.record(
                    "route_reroute", tenant=tenant,
                    from_route=route, to_route=alt_route,
                    reason="目标池已关闭/退役",
                )
                remaining = None if deadline is None else max(0.0, deadline - self.clock.now())
                conn = alt_pool.checkout(tenant, timeout=remaining)
                pool = alt_pool
                route = alt_route
            else:
                raise

        # 第二层记账：租户 × 版本持有数
        self.ledger.note_connection(tenant, pool.version, +1)
        return CallLease(self, tenant, kind, conn, pool, ledger_lease, route=route)

    def call(
        self,
        tenant: str,
        kind: CallKind | str = CallKind.SHORT,
        *,
        timeout: Optional[float] = 2.0,
    ):
        """上下文管理器形式：``with sw.call("t1") as conn: ...``。"""
        lease = self.acquire(tenant, kind, timeout=timeout)
        return _CallContext(lease)

    # ------------------------------------------------------------------
    # 等待队列推断 + 后台 supervisor
    # ------------------------------------------------------------------
    def snapshot(self) -> RetirementSnapshot:
        old = self._old
        new = self._new
        return RetirementSnapshot(
            phase=self.phase.value,
            old_state=old.state.value,
            new_state=new.state.value,
            old_checked_out=old.checked_out_count,
            old_idle=old.idle_count,
            old_open=old.open_count,
            old_queue_depth=old.queue_depth,
            new_ready=new.state is PoolState.RUNNING and new.open_count > 0,
            new_failed=self.phase is SwitchPhase.NEW_FAILED
            or new.state is PoolState.FAILED,
            new_open=new.open_count,
            new_queue_depth=new.queue_depth,
            budget_cap=self.budget.cap,
            budget_held=self.budget.held,
            budget_queued=self.budget.queued,
            budget_wait_ages=self.budget.wait_ages(),
            pinned_tenants=self.ledger.tenants_on_version(self.old_params.version),
            migrated_count=len(self.migrated),
        )

    def supervise_once(self) -> RetirementDecision:
        """执行一次“快照 → 推断 → 动作”，返回决策（测试/手动驱动用）。"""
        snap = self.snapshot()
        decision = self.policy.evaluate(snap)
        self.apply_decision(decision)
        return decision

    def apply_decision(self, decision: RetirementDecision) -> None:
        if decision.action is RetirementAction.CLOSE_OLD:
            self.close_old_pool(reason=decision.reason)
        elif decision.action is RetirementAction.RETIRE_OLD:
            self.retire_old(reason=decision.reason)
        elif decision.action is RetirementAction.RECLAIM_IDLE:
            reaped = self._old.reap_idle()
            if reaped:
                self.record(
                    "old_idle_reclaimed",
                    reaped_idle=reaped,
                    reason=decision.reason,
                    budget_held=self.budget.held,
                )
        elif decision.action is RetirementAction.ROLLBACK:
            if self.phase is SwitchPhase.NEW_FAILED:
                self.rollback_to_old(reason=decision.reason)
        # WAIT：无动作

    def start_supervisor(self, interval: Optional[float] = None) -> None:
        if self._sup_thread is not None and self._sup_thread.is_alive():
            return
        self._sup_stop.clear()
        interval = self.supervisor_interval if interval is None else interval

        def _loop() -> None:
            while not self._sup_stop.wait(interval):
                try:
                    self.supervise_once()
                except Exception as exc:  # 监督循环不能因单次推断异常退出
                    self.record("supervisor_error", error=repr(exc))

        self._sup_thread = threading.Thread(
            target=_loop, name="switch-supervisor", daemon=True
        )
        self._sup_thread.start()
        self.record("supervisor_start", interval=interval, policy=self.policy.name)

    def stop_supervisor(self, timeout: float = 1.0) -> None:
        self._sup_stop.set()
        if self._sup_thread is not None:
            self._sup_thread.join(timeout)

    # ------------------------------------------------------------------
    # 汇总报告
    # ------------------------------------------------------------------
    def report(self) -> dict[str, Any]:
        return {
            "phase": self.phase.value,
            "policy": self.policy.name,
            "migrated_tenants": sorted(self.migrated),
            "budget": self.budget.stats(),
            "old_pool": self.old.snapshot(),
            "new_pool": self.new.snapshot(),
            "factory": self.factory.snapshot(),
            "ledger": self.ledger.snapshot(),
            "metrics": {
                k: (v if not isinstance(v, float) else round(v, 6))
                for k, v in vars(self.metrics).items()
            },
            "timeline": list(self.timeline),
        }


class _CallContext:
    """让 ``sw.call(...)`` 同时支持 ``with sw.call(...) as conn``。"""

    def __init__(self, lease: CallLease):
        self._lease = lease

    def __enter__(self) -> Connection:
        return self._lease.connection

    def __exit__(self, exc_type, exc, tb) -> None:
        self._lease.release()
