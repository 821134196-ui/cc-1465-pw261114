"""并发负载生成与状态采样工具（测试 / demo 共用）。"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Optional

from .switch import CallKind, RollingSwitchover


@dataclass
class CallOutcome:
    tenant: str
    ok: bool
    acquire_seconds: float
    total_seconds: float
    version: str = ""
    error: str = ""


@dataclass
class WorkloadResult:
    outcomes: list[CallOutcome] = field(default_factory=list)

    @property
    def successes(self) -> list[CallOutcome]:
        return [o for o in self.outcomes if o.ok]

    @property
    def failures(self) -> list[CallOutcome]:
        return [o for o in self.outcomes if not o.ok]

    def acquire_wait_stats(self) -> dict:
        waits = sorted(o.acquire_seconds for o in self.successes)
        if not waits:
            return {"count": 0, "total": 0.0, "max": 0.0, "p50": 0.0}
        return {
            "count": len(waits),
            "total": round(sum(waits), 6),
            "max": round(waits[-1], 6),
            "p50": round(waits[len(waits) // 2], 6),
        }

    def summary(self) -> dict:
        by_version: dict[str, int] = {}
        for o in self.successes:
            by_version[o.version] = by_version.get(o.version, 0) + 1
        return {
            "total": len(self.outcomes),
            "success": len(self.successes),
            "failed": len(self.failures),
            "routed_by_version": by_version,
            "acquire_wait": self.acquire_wait_stats(),
            "errors": [o.error for o in self.failures],
        }


def run_short_calls(
    sw: RollingSwitchover,
    tenants: list[str],
    *,
    calls_per_tenant: int = 1,
    hold: float = 0.02,
    concurrency: Optional[int] = None,
    timeout: float = 2.0,
    start_barrier: Optional[threading.Barrier] = None,
) -> WorkloadResult:
    """并发发起短调用：每次调用取连接、占用 ``hold`` 秒模拟短查询、归还。"""
    tasks = [t for t in tenants for _ in range(calls_per_tenant)]
    concurrency = concurrency or min(8, len(tasks))
    result = WorkloadResult()
    result_lock = threading.Lock()

    def one(tenant: str) -> None:
        if start_barrier is not None:
            start_barrier.wait()
        t0 = sw.clock.now()
        try:
            lease = sw.acquire(tenant, CallKind.SHORT, timeout=timeout)
            t_acq = sw.clock.now()
            try:
                if hold:
                    sw.clock.sleep(hold)
                version = lease.version
            finally:
                lease.release()
            with result_lock:
                result.outcomes.append(
                    CallOutcome(
                        tenant=tenant,
                        ok=True,
                        acquire_seconds=t_acq - t0,
                        total_seconds=sw.clock.now() - t0,
                        version=version,
                    )
                )
        except Exception as exc:  # 代价度量：失败本身就是结果
            with result_lock:
                result.outcomes.append(
                    CallOutcome(
                        tenant=tenant,
                        ok=False,
                        acquire_seconds=sw.clock.now() - t0,
                        total_seconds=sw.clock.now() - t0,
                        error=f"{type(exc).__name__}: {exc}",
                    )
                )

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        list(pool.map(one, tasks))
    return result


class StateSampler:
    """后台高频采样切换状态，记录队列峰值与容量违约。"""

    def __init__(self, sw: RollingSwitchover, interval: float = 0.005):
        self.sw = sw
        self.interval = interval
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.samples = 0
        self.max_budget_queued = 0
        self.max_old_queue_depth = 0
        self.max_budget_held = 0
        self.max_pressure = 0.0
        self.cap_violations: list[dict] = []
        self.old_open_peak = 0
        self.new_open_peak = 0

    def start(self) -> "StateSampler":
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, name="state-sampler", daemon=True)
        self._thread.start()
        return self

    def _loop(self) -> None:
        while not self._stop.wait(self.interval):
            snap = self.sw.snapshot()
            self.samples += 1
            self.max_budget_queued = max(self.max_budget_queued, snap.budget_queued)
            self.max_old_queue_depth = max(self.max_old_queue_depth, snap.old_queue_depth)
            self.max_budget_held = max(self.max_budget_held, snap.budget_held)
            self.max_pressure = max(self.max_pressure, snap.pressure)
            self.old_open_peak = max(self.old_open_peak, snap.old_open)
            self.new_open_peak = max(self.new_open_peak, snap.new_open)
            if snap.budget_held > snap.budget_cap:
                self.cap_violations.append(
                    {"t": self.sw.clock.now(), "held": snap.budget_held, "cap": snap.budget_cap}
                )

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(2.0)

    def report(self) -> dict:
        return {
            "samples": self.samples,
            "max_budget_queued": self.max_budget_queued,
            "max_old_queue_depth": self.max_old_queue_depth,
            "max_budget_held": self.max_budget_held,
            "max_pressure": round(self.max_pressure, 3),
            "old_open_peak": self.old_open_peak,
            "new_open_peak": self.new_open_peak,
            "cap_violations": self.cap_violations,
        }


def wait_until(predicate, timeout: float = 5.0, interval: float = 0.01) -> bool:
    """轮询等待条件成立（测试同步用，避免固定 sleep）。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()
