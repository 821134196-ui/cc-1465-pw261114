"""可注入的时钟，便于测试与演示统一计时。"""

from __future__ import annotations

import time


class Clock:
    """真实单调时钟。"""

    def now(self) -> float:
        return time.monotonic()

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            time.sleep(seconds)


class FakeClock:
    """虚拟时钟：``sleep`` 直接推进时间，不挂起线程。

    主要用于纯逻辑推演；并发集成测试使用真实 :class:`Clock`。
    """

    def __init__(self, start: float = 1000.0):
        self._t = start

    def now(self) -> float:
        return self._t

    def sleep(self, seconds: float) -> None:
        self._t += max(0.0, seconds)
