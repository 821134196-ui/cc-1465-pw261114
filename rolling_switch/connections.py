"""连接参数与模拟连接/工厂。

真实系统里 ``ConnParams`` 对应两套 DSN/驱动参数（例如旧主库地址 v1 与
新连接串 v2），``ConnectionFactory.open`` 负责真正的握手建连。这里用
``FakeConnectionFactory`` 以确定性的方式模拟：

* 建连延迟（``handshake_delay``）；
* 新版本参数初始化失败（``fail_init=True``，握手抛 ``ConnectionInitError``）；
* 全局存活连接计数，供测试核对物理连接数。
"""

from __future__ import annotations

import itertools
import threading
from dataclasses import dataclass, field
from typing import Optional

from .clock import Clock
from .errors import ConnectionInitError


@dataclass(frozen=True)
class ConnParams:
    """一个版本的连接参数。"""

    version: str
    dsn: str
    #: 每次建连（握手）模拟耗时（秒）
    handshake_delay: float = 0.0
    #: 为 True 时所有建连都失败 —— 用于模拟“新池初始化失败”
    fail_init: bool = False
    #: 初始化失败时返回给上层的错误信息
    init_error: str = "connection handshake rejected"

    def describe(self) -> str:
        return f"{self.version}({self.dsn})"


class Connection:
    """一条已建立的物理连接（模拟）。"""

    _ids = itertools.count(1)

    def __init__(self, params: ConnParams, tenant: Optional[str], opened_at: float):
        self.id = next(Connection._ids)
        self.params = params
        self.version = params.version
        self.tenant = tenant
        self.opened_at = opened_at
        self.closed = False
        self.close_count = 0
        #: 由 Pool 挂载的预算令牌，关闭时归还总连接预算
        self.budget_token: Optional[object] = None
        self._lock = threading.Lock()

    def mark_closed(self) -> None:
        with self._lock:
            self.closed = True
            self.close_count += 1

    def __repr__(self) -> str:  # pragma: no cover - 调试用
        state = "closed" if self.closed else "open"
        return f"<Connection #{self.id} {self.version} tenant={self.tenant!r} {state}>"


class FakeConnectionFactory:
    """按 :class:`ConnParams` 脚本化建连的工厂。"""

    def __init__(self, clock: Optional[Clock] = None):
        self.clock = clock or Clock()
        self._id = itertools.count(1)
        self._lock = threading.Lock()
        #: 每次 open 的记录：(version, tenant, 时间戳)
        self.open_log: list[tuple[str, Optional[str], float]] = []
        self.close_log: list[int] = []
        self.live = 0
        self.peak_live = 0
        self.total_opened = 0
        self.total_failed = 0

    def open(self, params: ConnParams, tenant: Optional[str] = None) -> Connection:
        # 握手延迟在失败前也会发生（初始化失败同样耗时，这是代价的一部分）
        if params.handshake_delay:
            self.clock.sleep(params.handshake_delay)

        with self._lock:
            self.open_log.append((params.version, tenant, self.clock.now()))

        if params.fail_init:
            with self._lock:
                self.total_failed += 1
            raise ConnectionInitError(
                f"[{params.version}] 初始化连接失败: {params.init_error} "
                f"(dsn={params.dsn})"
            )

        conn = Connection(params, tenant, self.clock.now())
        with self._lock:
            self.total_opened += 1
            self.live += 1
            self.peak_live = max(self.peak_live, self.live)
        return conn

    def close(self, conn: Connection) -> None:
        if conn.closed:
            return
        conn.mark_closed()
        with self._lock:
            self.close_log.append(conn.id)
            self.live = max(0, self.live - 1)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "live": self.live,
                "peak_live": self.peak_live,
                "total_opened": self.total_opened,
                "total_failed": self.total_failed,
                "open_by_version": {
                    v: sum(1 for ver, _, _ in self.open_log if ver == v)
                    for v in ("v1", "v2")
                },
            }
