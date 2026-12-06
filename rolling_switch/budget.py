"""过渡期全局连接预算：跨新旧池限制同时打开的物理连接总数。

为什么需要它：滚动切换期间两个池并存，若各自按自己的 ``max_size`` 扩张，
数据库侧总连接数会接近两倍容量。``ConnectionBudget`` 是唯一的总闸：

* 建连前必须 ``acquire`` 一个令牌，连接关闭时 ``release``；
* 令牌用尽时请求进入 FIFO 等待队列 —— 这个队列正是推断“旧池是否仍占着
  容量、何时该关闭旧池”的信号来源之一；
* 记录等待次数/总等待时长/最大等待，用于量化两种切换策略的代价。
"""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

from .clock import Clock
from .errors import AdmissionTimeout


@dataclass
class _Waiter:
    event: threading.Event
    enqueued_at: float
    deadline: Optional[float]
    granted: bool = False
    wait_seconds: float = 0.0
    token_id: Optional[int] = None


@dataclass
class BudgetLease:
    """一次预算占用；``release()`` 幂等。"""

    budget: "ConnectionBudget"
    token_id: int
    released: bool = False

    def release(self) -> None:
        if not self.released:
            self.released = True
            self.budget._release_token(self.token_id)

    def __enter__(self) -> "BudgetLease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


class ConnectionBudget:
    def __init__(self, cap: int, clock: Optional[Clock] = None):
        if cap <= 0:
            raise ValueError("total_cap 必须为正整数")
        self.cap = cap
        self.clock = clock or Clock()
        self._lock = threading.Lock()
        self._held = 0
        self._next_token = 1
        self._waiters: deque[_Waiter] = deque()

        # ---- 统计（代价度量） ----
        self.peak_held = 0
        self.total_granted = 0
        self.wait_count = 0
        self.timeout_count = 0
        self.total_wait_time = 0.0
        self.max_wait = 0.0

    # ------------------------------------------------------------------
    @property
    def held(self) -> int:
        with self._lock:
            return self._held

    @property
    def available(self) -> int:
        with self._lock:
            return self.cap - self._held

    @property
    def queued(self) -> int:
        """正在等待总连接预算的请求数（等待队列快照）。"""
        with self._lock:
            return len(self._waiters)

    def wait_ages(self) -> list[float]:
        """各等待者已等待时长（秒），用于压力推断。"""
        now = self.clock.now()
        with self._lock:
            return [now - w.enqueued_at for w in self._waiters if not w.granted]

    # ------------------------------------------------------------------
    def acquire(self, timeout: Optional[float] = None) -> BudgetLease:
        """占用一个总连接令牌；容量不足时 FIFO 等待。

        ``timeout=None`` 表示无限等待；超时抛 :class:`AdmissionTimeout`。
        """
        deadline = None if timeout is None else self.clock.now() + timeout
        waiter: Optional[_Waiter] = None

        with self._lock:
            # 快路径：没有排队者且还有容量（保证 FIFO，避免插队）
            if not self._waiters and self._held < self.cap:
                return self._grant_locked()
            waiter = _Waiter(
                event=threading.Event(),
                enqueued_at=self.clock.now(),
                deadline=deadline,
            )
            self._waiters.append(waiter)
            self.wait_count += 1

        # 在锁外等待授权事件
        remaining = None if deadline is None else max(0.0, deadline - self.clock.now())
        if not waiter.event.wait(remaining):
            with self._lock:
                # 超时与授权竞态：若恰好已被授权，按成功处理
                if waiter.granted and waiter.token_id is not None:
                    self._record_wait_locked(waiter)
                    return BudgetLease(self, waiter.token_id)
                try:
                    self._waiters.remove(waiter)
                except ValueError:
                    pass
                self.timeout_count += 1
            raise AdmissionTimeout(
                f"等待总连接预算超时 (cap={self.cap}, held={self.held})"
            )

        with self._lock:
            self._record_wait_locked(waiter)
            if waiter.token_id is None:  # 理论上不会发生
                raise AdmissionTimeout("预算授权状态异常")
            return BudgetLease(self, waiter.token_id)

    def try_acquire(self) -> Optional[BudgetLease]:
        with self._lock:
            if not self._waiters and self._held < self.cap:
                return self._grant_locked()
            return None

    # ------------------------------------------------------------------
    def _grant_locked(self) -> BudgetLease:
        token_id = self._next_token
        self._next_token += 1
        self._held += 1
        self.total_granted += 1
        self.peak_held = max(self.peak_held, self._held)
        return BudgetLease(self, token_id)

    def _pump_locked(self) -> None:
        """按 FIFO 把空余容量授予队首等待者。"""
        while self._waiters and self._held < self.cap:
            waiter = self._waiters[0]
            if waiter.granted:
                self._waiters.popleft()
                continue
            token = self._grant_locked()
            waiter.granted = True
            waiter.token_id = token.token_id  # type: ignore[attr-defined]
            self._waiters.popleft()
            waiter.event.set()

    def _record_wait_locked(self, waiter: _Waiter) -> None:
        waited = self.clock.now() - waiter.enqueued_at
        waiter.wait_seconds = waited
        self.total_wait_time += waited
        self.max_wait = max(self.max_wait, waited)

    def _release_token(self, token_id: int) -> None:
        with self._lock:
            if self._held <= 0:
                # 双重释放属于编程错误，但不应拖垮进程
                return
            self._held -= 1
            self._pump_locked()

    # ------------------------------------------------------------------
    def stats(self) -> dict:
        with self._lock:
            return {
                "cap": self.cap,
                "held": self._held,
                "peak_held": self.peak_held,
                "queued": len(self._waiters),
                "total_granted": self.total_granted,
                "wait_count": self.wait_count,
                "timeout_count": self.timeout_count,
                "total_wait_time": round(self.total_wait_time, 6),
                "max_wait": round(self.max_wait, 6),
            }
