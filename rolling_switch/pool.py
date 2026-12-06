"""版本化连接池。

每个 :class:`Pool` 绑定一套 :class:`ConnParams`（v1 旧参数或 v2 新参数），
内部维护空闲连接、在途连接与建连预留；建连受全局
:class:`~rolling_switch.budget.ConnectionBudget` 总闸约束。

池的生命周期：

``RUNNING`` → ``RETIRING``（旧池开始退役，空闲连接可被回收）→ ``CLOSED``

初始化失败时为 ``FAILED``。
"""

from __future__ import annotations

import threading
from collections import deque
from enum import Enum
from typing import Optional

from .clock import Clock
from .connections import ConnParams, Connection, FakeConnectionFactory
from .budget import ConnectionBudget
from .errors import AdmissionTimeout, PoolClosedError, PoolDrainTimeout


class PoolState(str, Enum):
    RUNNING = "running"
    RETIRING = "retiring"
    CLOSED = "closed"
    FAILED = "failed"


class PoolStats:
    def __init__(self) -> None:
        self.created = 0
        self.checkouts = 0
        self.checkins = 0
        self.closed = 0
        self.queue_waits = 0
        self.queue_timeouts = 0

    def as_dict(self) -> dict:
        return {
            "created": self.created,
            "checkouts": self.checkouts,
            "checkins": self.checkins,
            "closed": self.closed,
            "queue_waits": self.queue_waits,
            "queue_timeouts": self.queue_timeouts,
        }


class Pool:
    def __init__(
        self,
        name: str,
        params: ConnParams,
        factory: FakeConnectionFactory,
        budget: ConnectionBudget,
        *,
        max_size: int = 10,
        clock: Optional[Clock] = None,
    ):
        if max_size < 1:
            raise ValueError("max_size 必须为正整数")
        self.name = name
        self.params = params
        self.version = params.version
        self.factory = factory
        self.budget = budget
        self.max_size = max_size
        self.clock = clock or Clock()

        self._cond = threading.Condition()
        self._idle: deque[Connection] = deque()
        self._checked: set[Connection] = set()
        self._all: set[Connection] = set()
        self._creating = 0
        self._queue_depth = 0
        self.state = PoolState.RUNNING
        self.stats = PoolStats()

    # ------------------------------------------------------------------
    # 状态快照
    # ------------------------------------------------------------------
    @property
    def idle_count(self) -> int:
        with self._cond:
            return len(self._idle)

    @property
    def checked_out_count(self) -> int:
        """已借出未归还的连接数（长会话就体现在这里）。"""
        with self._cond:
            return len(self._checked)

    @property
    def open_count(self) -> int:
        """当前打开的物理连接数（含空闲与在途）。"""
        with self._cond:
            return len(self._all)

    @property
    def queue_depth(self) -> int:
        """正在池容量队列上等待的请求数（近似：进入等待循环的次数由统计体现，
        这里用条件变量无法直接取等待线程数，故维护计数器）。"""
        with self._cond:
            return self._queue_depth

    def snapshot(self) -> dict:
        with self._cond:
            return {
                "name": self.name,
                "version": self.version,
                "state": self.state.value,
                "max_size": self.max_size,
                "idle": len(self._idle),
                "checked_out": len(self._checked),
                "open": len(self._all),
                "creating_reserved": self._creating,
                "queue_depth": self._queue_depth,
                "stats": self.stats.as_dict(),
            }

    # ------------------------------------------------------------------
    # 建连 / 预热 / 初始化
    # ------------------------------------------------------------------
    def _remaining(self, deadline: Optional[float]) -> Optional[float]:
        if deadline is None:
            return None
        return max(0.0, deadline - self.clock.now())

    def _create_connection(
        self, tenant: Optional[str], deadline: Optional[float]
    ) -> Connection:
        """申请全局预算并通过工厂建连；成功后登记进 ``_all``。"""
        token = self.budget.acquire(timeout=self._remaining(deadline))
        try:
            conn = self.factory.open(self.params, tenant=tenant)
        except BaseException:
            token.release()
            raise
        conn.budget_token = token
        with self._cond:
            if self.state is PoolState.CLOSED:
                # 建连期间池被关闭：立即回收
                self.factory.close(conn)
                token.release()
                raise PoolClosedError(f"池 {self.name} 在初始化期间被关闭")
            self._all.add(conn)
            self.stats.created += 1
        return conn

    def prewarm(self, n: int) -> None:
        """预先建立 n 条空闲连接（模拟旧池已在运行的存量连接）。"""
        for _ in range(n):
            conn = self._create_connection(None, None)
            with self._cond:
                self._idle.append(conn)
                self._cond.notify_all()

    def initialize(self, min_size: int = 1) -> None:
        """新池初始化：建立首批连接；失败则标记 FAILED 并清理。"""
        try:
            self.prewarm(min_size)
        except BaseException:
            with self._cond:
                self.state = PoolState.FAILED
                # 清理已建立的部分连接
                for conn in list(self._all):
                    self._close_conn_locked(conn)
                self._cond.notify_all()
            raise

    def mark_failed(self) -> None:
        with self._cond:
            self.state = PoolState.FAILED
            self._cond.notify_all()

    # ------------------------------------------------------------------
    # 借出 / 归还（租户记账由 Coordinator 完成）
    # ------------------------------------------------------------------
    def checkout(
        self, tenant: str, *, timeout: Optional[float] = None
    ) -> Connection:
        deadline = None if timeout is None else self.clock.now() + timeout

        with self._cond:
            while True:
                if self.state is PoolState.CLOSED:
                    raise PoolClosedError(f"连接池 {self.name} 已关闭")
                if self.state is PoolState.FAILED:
                    raise PoolClosedError(f"连接池 {self.name} 初始化失败且不可用")

                if self._idle:
                    conn = self._idle.popleft()
                    self._checked.add(conn)
                    conn.tenant = tenant
                    self.stats.checkouts += 1
                    return conn

                if self.state is PoolState.RUNNING and (
                    len(self._all) + self._creating < self.max_size
                ):
                    self._creating += 1
                    break  # 锁外建连

                # 容量已满（或池已退役且无空闲）：排队等待归还
                self._queue_depth += 1
                self.stats.queue_waits += 1
                remaining = self._remaining(deadline)
                if remaining is not None and remaining <= 0:
                    self._queue_depth -= 1
                    self.stats.queue_timeouts += 1
                    raise AdmissionTimeout(
                        f"池 {self.name} 等待连接超时 "
                        f"(max={self.max_size}, checked={len(self._checked)})"
                    )
                if not self._cond.wait(remaining):
                    self._queue_depth -= 1
                    self.stats.queue_timeouts += 1
                    raise AdmissionTimeout(
                        f"池 {self.name} 等待连接超时 "
                        f"(max={self.max_size}, checked={len(self._checked)})"
                    )
                self._queue_depth -= 1

        # 锁外执行可能阻塞的预算申请与握手
        try:
            conn = self._create_connection(tenant, deadline)
        except BaseException:
            with self._cond:
                self._creating -= 1
                self._cond.notify_all()
            raise

        with self._cond:
            self._creating -= 1
            if self.state is PoolState.CLOSED:
                self._close_conn_locked(conn)
                self._cond.notify_all()
                raise PoolClosedError(f"池 {self.name} 在建连期间被关闭")
            self._checked.add(conn)
            conn.tenant = tenant
            self.stats.checkouts += 1
            self._cond.notify_all()
        return conn

    def checkin(self, conn: Connection) -> bool:
        """归还连接到空闲队列。返回 False 表示该连接已被强制回收（幂等）。"""
        with self._cond:
            if conn not in self._checked:
                return False
            self._checked.discard(conn)
            conn.tenant = None
            self._idle.append(conn)
            self.stats.checkins += 1
            self._cond.notify_all()
            return True

    # ------------------------------------------------------------------
    # 退役 / 回收 / 关闭
    # ------------------------------------------------------------------
    def mark_retiring(self) -> None:
        with self._cond:
            if self.state is PoolState.RUNNING:
                self.state = PoolState.RETIRING
                self._cond.notify_all()

    def _close_conn_locked(self, conn: Connection) -> None:
        """调用方必须持有 ``self._cond``。"""
        self._all.discard(conn)
        try:
            self._idle.remove(conn)
        except ValueError:
            pass
        self._checked.discard(conn)
        self.factory.close(conn)
        token = conn.budget_token
        if token is not None:
            conn.budget_token = None
            token.release()
        self.stats.closed += 1

    def reap_idle(self) -> int:
        """立即关闭全部空闲连接，把总预算令牌还给全局闸。返回关闭条数。"""
        with self._cond:
            conns = list(self._idle)
            self._idle.clear()
            for conn in conns:
                self._close_conn_locked(conn)
            if conns:
                self._cond.notify_all()
            return len(conns)

    def drain(self, timeout: Optional[float] = None) -> None:
        """等待所有借出连接归还（长任务结束）。"""
        deadline = None if timeout is None else self.clock.now() + timeout
        with self._cond:
            while self._checked:
                remaining = self._remaining(deadline)
                if remaining is not None and remaining <= 0:
                    raise PoolDrainTimeout(
                        f"池 {self.name} 排空超时，仍有 {len(self._checked)} 条在途连接",
                        held_outstanding=len(self._checked),
                    )
                if not self._cond.wait(remaining):
                    raise PoolDrainTimeout(
                        f"池 {self.name} 排空超时，仍有 {len(self._checked)} 条在途连接",
                        held_outstanding=len(self._checked),
                    )

    def close(self, *, timeout: Optional[float] = None, force: bool = False) -> int:
        """关闭池。

        * 非 force：先 ``drain``（长任务不结束则抛 :class:`PoolDrainTimeout`，
          旧池保持可用 —— 这正是“优先保持会话”的语义）；
        * force=True：立即关闭所有连接（含在途），用于“优先释放容量”。
        """
        if timeout is not None and not force:
            self.drain(timeout)
        with self._cond:
            self.state = PoolState.CLOSED
            conns = list(self._all)
            for conn in conns:
                self._close_conn_locked(conn)
            self._idle.clear()
            self._checked.clear()
            self._cond.notify_all()
            return len(conns)

    def __repr__(self) -> str:  # pragma: no cover
        return (
            f"<Pool {self.name} {self.version} state={self.state.value} "
            f"open={self.open_count} checked={self.checked_out_count}>"
        )
