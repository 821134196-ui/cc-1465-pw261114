"""以租户为单位的并发准入与归还台账。

切换路由以租户为单位，资源记账同样以租户为单位：

* ``admit(tenant)`` 在该租户的并发调用名额内准入（可配 ``max_per_tenant``）；
* 调用结束通过 :class:`TenantLease.release` 归还名额；
* 台账同时按“租户 × 连接版本”统计持有数，供路由推断与代价分析使用。
"""

from __future__ import annotations

import threading
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Optional

from .clock import Clock
from .errors import AdmissionTimeout


@dataclass
class TenantStats:
    admitted: int = 0
    released: int = 0
    peak_held: int = 0
    wait_count: int = 0
    timeout_count: int = 0
    total_wait_time: float = 0.0
    max_wait: float = 0.0


class TenantLease:
    """租户并发名额租约，幂等归还。"""

    def __init__(self, ledger: "TenantLedger", tenant: str):
        self.ledger = ledger
        self.tenant = tenant
        self.released = False

    def release(self) -> None:
        if not self.released:
            self.released = True
            self.ledger._release(self.tenant)

    def __enter__(self) -> "TenantLease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


class TenantLedger:
    def __init__(
        self,
        max_per_tenant: Optional[int] = None,
        clock: Optional[Clock] = None,
    ):
        self.max_per_tenant = max_per_tenant
        self.clock = clock or Clock()
        self._cond = threading.Condition()
        #: 租户 -> 当前在途调用数（已准入未归还）
        self._held: dict[str, int] = defaultdict(int)
        #: 租户 -> 版本(v1/v2) -> 当前持有的连接数
        self._held_by_version: dict[str, dict[str, int]] = defaultdict(
            lambda: defaultdict(int)
        )
        self._stats: dict[str, TenantStats] = defaultdict(TenantStats)

    # ------------------------------------------------------------------
    def admit(self, tenant: str, timeout: Optional[float] = None) -> TenantLease:
        """为租户的一次调用获取并发名额。"""
        deadline = None if timeout is None else self.clock.now() + timeout
        st = self._stats[tenant]

        with self._cond:
            while self.max_per_tenant is not None and self._held[tenant] >= self.max_per_tenant:
                st.wait_count += 1
                remaining = None if deadline is None else deadline - self.clock.now()
                if remaining is not None and remaining <= 0:
                    st.timeout_count += 1
                    raise AdmissionTimeout(
                        f"租户 {tenant!r} 并发准入超时 "
                        f"(max={self.max_per_tenant}, held={self._held[tenant]})"
                    )
                if not self._cond.wait(remaining):
                    st.timeout_count += 1
                    raise AdmissionTimeout(
                        f"租户 {tenant!r} 并发准入超时 "
                        f"(max={self.max_per_tenant}, held={self._held[tenant]})"
                    )
                # 被唤醒后重新统计等待时长（近似）
            self._held[tenant] += 1
            st.admitted += 1
            st.peak_held = max(st.peak_held, self._held[tenant])
            return TenantLease(self, tenant)

    def note_connection(self, tenant: str, version: str, delta: int) -> None:
        """连接从池中取出/归还时，按租户 × 版本记账。"""
        with self._cond:
            bucket = self._held_by_version[tenant]
            bucket[version] += delta
            if bucket[version] < 0:
                bucket[version] = 0

    def _release(self, tenant: str) -> None:
        with self._cond:
            if self._held[tenant] > 0:
                self._held[tenant] -= 1
            self._stats[tenant].released += 1
            self._cond.notify_all()

    # ------------------------------------------------------------------
    def held(self, tenant: str) -> int:
        with self._cond:
            return self._held[tenant]

    def held_on_version(self, tenant: str, version: str) -> int:
        with self._cond:
            return self._held_by_version[tenant].get(version, 0)

    def tenants_on_version(self, version: str) -> dict[str, int]:
        """当前在指定版本池上仍持有连接的租户 -> 连接数。"""
        with self._cond:
            return {
                t: counts[version]
                for t, counts in self._held_by_version.items()
                if counts.get(version, 0) > 0
            }

    def total_held(self) -> int:
        with self._cond:
            return sum(self._held.values())

    def stats(self, tenant: str) -> TenantStats:
        return self._stats[tenant]

    def snapshot(self) -> dict:
        with self._cond:
            return {
                "max_per_tenant": self.max_per_tenant,
                "held": dict(self._held),
                "held_by_version": {t: dict(v) for t, v in self._held_by_version.items()},
                "stats": {
                    t: {
                        "admitted": s.admitted,
                        "released": s.released,
                        "peak_held": s.peak_held,
                        "wait_count": s.wait_count,
                        "timeout_count": s.timeout_count,
                    }
                    for t, s in self._stats.items()
                },
            }
