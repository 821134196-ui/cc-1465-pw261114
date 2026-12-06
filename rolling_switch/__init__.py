"""滚动连接参数切换（rolling switchover）核心包。

两个版本的连接参数对应两个连接池（old=v1 / new=v2）。切换期间：

* 路由以租户为单位：已迁移租户的短调用优先走新池；
  租户已持有的长会话做版本粘滞，继续留在旧池直到结束；
* ``ConnectionBudget`` 限定过渡期两个池合计打开的物理连接总数；
* ``TenantLedger`` 以租户为单位做并发准入，调用结束按租户归还；
* 旧池何时关闭由 ``RetirementPolicy`` 结合各等待队列/在途会话推断。

仅依赖 Python 标准库。
"""

from .errors import (
    AdmissionTimeout,
    ConnectionInitError,
    PoolClosedError,
    PoolDrainTimeout,
    SwitchUnavailable,
)
from .connections import ConnParams, Connection, FakeConnectionFactory
from .budget import ConnectionBudget, BudgetLease
from .ledger import TenantLedger, TenantLease
from .pool import Pool, PoolState
from .policy import (
    RetirementAction,
    RetirementDecision,
    RetirementSnapshot,
    SessionRetentionPolicy,
    CapacityReleasePolicy,
    infer_retirement,
)
from .switch import CallLease, CallKind, RollingSwitchover, SwitchPhase

__all__ = [
    "AdmissionTimeout",
    "ConnectionInitError",
    "PoolClosedError",
    "PoolDrainTimeout",
    "SwitchUnavailable",
    "ConnParams",
    "Connection",
    "FakeConnectionFactory",
    "ConnectionBudget",
    "BudgetLease",
    "TenantLedger",
    "TenantLease",
    "Pool",
    "PoolState",
    "RetirementAction",
    "RetirementDecision",
    "RetirementSnapshot",
    "SessionRetentionPolicy",
    "CapacityReleasePolicy",
    "infer_retirement",
    "CallLease",
    "CallKind",
    "RollingSwitchover",
    "SwitchPhase",
]

__version__ = "1.0.0"
