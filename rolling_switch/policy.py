"""旧池退役决策：从等待队列与在途状态推断何时关闭旧池。

核心是纯函数 :func:`infer_retirement`：输入一份
:class:`RetirementSnapshot`（旧池在途/队列、新池就绪、全局预算等待队列、
租户长会话分布），输出 :class:`RetirementDecision`。两种策略只改变
“在压力下是否提前回收/强退旧容量”的取向：

* :class:`SessionRetentionPolicy` —— 优先保持会话：只要旧池还有在途连接
  （租户长会话）或旧池自己的等待队列非空，就绝不关闭旧池，等待自然排空；
* :class:`CapacityReleasePolicy` —— 优先释放容量：当正在等待的请求堆积到
  阈值（或最老等待超时），先回收旧池空闲连接，必要时把旧池标记退役，
  把总预算让给新池。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from .switch import RollingSwitchover


class RetirementAction(str, Enum):
    WAIT = "wait"                 # 旧池保持原样
    RECLAIM_IDLE = "reclaim_idle"  # 关闭旧池空闲连接，回收总连接预算
    RETIRE_OLD = "retire_old"     # 标记旧池退役并回收空闲（不再承接新路由）
    CLOSE_OLD = "close_old"       # 排空完成，关闭旧池
    ROLLBACK = "rollback"         # 新池失败，回到旧池兜底


@dataclass
class RetirementSnapshot:
    phase: str
    old_state: str
    new_state: str
    old_checked_out: int
    old_idle: int
    old_open: int
    old_queue_depth: int
    new_ready: bool
    new_failed: bool
    new_open: int = 0
    new_queue_depth: int = 0
    budget_cap: int = 0
    budget_held: int = 0
    budget_queued: int = 0
    budget_wait_ages: list[float] = field(default_factory=list)
    pinned_tenants: dict[str, int] = field(default_factory=dict)
    migrated_count: int = 0

    @property
    def oldest_budget_wait(self) -> float:
        return max(self.budget_wait_ages, default=0.0)

    @property
    def pressure(self) -> float:
        """0~1 的等待压力分：等待请求数与等待时长的归一化组合。"""
        count_pressure = min(1.0, max(self.budget_queued, self.old_queue_depth) / 4.0)
        age_pressure = min(1.0, self.oldest_budget_wait / 0.5)
        return max(count_pressure, age_pressure)


@dataclass
class RetirementDecision:
    action: RetirementAction
    reason: str
    pressure: float = 0.0


def infer_retirement(
    snap: RetirementSnapshot,
    *,
    mode: str = "retain_sessions",
    pressure_waiters: int = 2,
    pressure_age: float = 0.1,
    allow_force_retire: bool = False,
) -> RetirementDecision:
    """根据等待请求推断旧池关闭时机（纯逻辑，便于单测）。

    决策优先级：

    1. 旧池已关 / 新池失败回滚 —— 终态；
    2. 新池就绪且旧池“无在途 + 无等待者” —— 两种策略都直接 CLOSE_OLD；
    3. 容量优先策略：等待压力超阈值时，先回收旧池空闲连接（RECLAIM_IDLE），
       必要时标记旧池退役（RETIRE_OLD）；
    4. 其余情况按“旧池等待队列 → 在途长会话 → 新池未就绪 → 预算压力”
       给出 WAIT 原因。保留会话策略永远停在这一层，绝不提前回收。
    """
    # 旧池已经关了，无需动作
    if snap.old_state == "closed":
        return RetirementDecision(RetirementAction.WAIT, "旧池已关闭", snap.pressure)

    # 新池初始化失败：是否回滚由 Coordinator 的失败钩子处理
    if snap.new_failed:
        return RetirementDecision(
            RetirementAction.ROLLBACK,
            "新池不可用，维持/重建旧池兜底",
            snap.pressure,
        )

    drained = snap.old_checked_out == 0 and snap.old_queue_depth == 0

    # 关闭旧池的硬条件：新池已就绪 + 旧池没有在途连接 + 旧池等待队列为空。
    # 最后一条直接来自“正在等待的请求”：只要还有请求在等旧池容量，
    # 就说明旧池仍被需要，不能关闭。
    if snap.new_ready and drained:
        return RetirementDecision(
            RetirementAction.CLOSE_OLD,
            "新池就绪；旧池在途为 0 且旧池等待队列已空"
            "（没有仍在等待旧容量的请求），可以关闭旧池",
            snap.pressure,
        )

    under_pressure = (
        snap.budget_queued >= pressure_waiters
        or snap.old_queue_depth >= pressure_waiters
        or snap.oldest_budget_wait >= pressure_age
    )

    # 容量优先：从正在等待的请求推断压力，提前释放旧池容量
    if mode == "release_capacity" and under_pressure:
        if snap.old_state == "running" and snap.old_idle > 0:
            return RetirementDecision(
                RetirementAction.RECLAIM_IDLE,
                f"等待压力过高（预算等待={snap.budget_queued}, "
                f"旧池等待={snap.old_queue_depth}, "
                f"最老等待={snap.oldest_budget_wait:.3f}s），"
                f"先回收旧池 {snap.old_idle} 条空闲连接释放总容量",
                snap.pressure,
            )
        if allow_force_retire and snap.old_state == "running":
            return RetirementDecision(
                RetirementAction.RETIRE_OLD,
                "压力持续且旧池已无空闲可回收，标记旧池退役并停止承接新调用"
                "（在途长会话仍等待其自然归还）",
                snap.pressure,
            )

    # ---- 不能关 / 不应激进释放的具体原因，等待队列是核心信号 ----
    if snap.old_queue_depth > 0:
        return RetirementDecision(
            RetirementAction.WAIT,
            f"旧池队列仍有 {snap.old_queue_depth} 个请求正在等待连接，"
            "关闭会切断它们",
            snap.pressure,
        )
    if snap.old_checked_out > 0:
        tenants = ", ".join(f"{t}×{n}" for t, n in sorted(snap.pinned_tenants.items()))
        return RetirementDecision(
            RetirementAction.WAIT,
            f"旧池仍有 {snap.old_checked_out} 条在途连接"
            f"（租户长会话/在途调用：{tenants or '?'}），等待自然归还",
            snap.pressure,
        )
    if not snap.new_ready:
        return RetirementDecision(
            RetirementAction.WAIT,
            "新池尚未就绪，旧池继续作为兜底容量",
            snap.pressure,
        )

    if snap.budget_queued > 0:
        return RetirementDecision(
            RetirementAction.WAIT,
            f"{snap.budget_queued} 个请求在总预算队列等待，"
            "容量被过渡期旧池占用；当前策略下不抢占在途会话，继续等待",
            snap.pressure,
        )

    return RetirementDecision(
        RetirementAction.WAIT,
        "切换进行中，继续观察等待队列与在途状态",
        snap.pressure,
    )


class SwitchPolicy:
    """策略基类：定义切换开始/新池就绪/新池失败/周期决策四个钩子。"""

    name = "base"

    def on_begin(self, sw: "RollingSwitchover") -> None:  # pragma: no cover
        pass

    def on_new_ready(self, sw: "RollingSwitchover") -> None:  # pragma: no cover
        pass

    def on_new_init_failed(self, sw: "RollingSwitchover", exc: BaseException) -> None:
        pass

    def evaluate(self, snap: RetirementSnapshot) -> RetirementDecision:
        raise NotImplementedError


class SessionRetentionPolicy(SwitchPolicy):
    """优先保持会话（验证优先 + 自然排空）。

    * 切换开始时不释放旧池任何容量；
    * 必须先确认新池初始化成功，才把迁移租户的短调用切到新池；
    * 旧池等所有长会话/在途调用归还、且旧等待队列清空后才关闭。

    代价：旧池的长任务不结束，总连接预算就一直被占用，新侧请求排队、
    切换完成时间被最长的长会话拖住。
    """

    name = "session-retention"

    def evaluate(self, snap: RetirementSnapshot) -> RetirementDecision:
        return infer_retirement(snap, mode="retain_sessions")

    def on_new_init_failed(self, sw: "RollingSwitchover", exc: BaseException) -> None:
        # 旧池原封不动，直接回滚路由，零请求损失
        sw.rollback_to_old(reason=f"新池初始化失败，保持旧池服务: {exc}")


class CapacityReleasePolicy(SwitchPolicy):
    """优先释放容量（激进腾挪）。

    * ``release_before_verify=True`` 时，切换一开始就把旧池标记退役并
      回收全部空闲连接，把总预算让给新池 —— 此时尚未验证新池能否初始化；
    * 周期决策中等待压力达到阈值会触发空闲回收/强制退役；
    * 新池初始化失败后只能重建旧池，重建窗口内请求快速失败。

    代价：若新参数确实不可用，旧容量已经释放，失败窗口内没有旧池兜底，
    产生失败调用并承担旧池重建延迟。
    """

    name = "capacity-release"

    def __init__(
        self,
        *,
        release_before_verify: bool = True,
        pressure_waiters: int = 2,
        pressure_age: float = 0.1,
        allow_force_retire: bool = True,
        rebuild_delay: float = 0.3,
    ):
        self.release_before_verify = release_before_verify
        self.pressure_waiters = pressure_waiters
        self.pressure_age = pressure_age
        self.allow_force_retire = allow_force_retire
        self.rebuild_delay = rebuild_delay

    def on_begin(self, sw: "RollingSwitchover") -> None:
        if self.release_before_verify:
            sw.retire_old(
                reason="容量优先：新池验证前即释放旧池空闲连接与退役标记"
            )

    def evaluate(self, snap: RetirementSnapshot) -> RetirementDecision:
        return infer_retirement(
            snap,
            mode="release_capacity",
            pressure_waiters=self.pressure_waiters,
            pressure_age=self.pressure_age,
            allow_force_retire=self.allow_force_retire,
        )

    def on_new_init_failed(self, sw: "RollingSwitchover", exc: BaseException) -> None:
        # 旧容量已在 on_begin 释放：只能异步重建旧池，窗口内请求失败
        sw.rebuild_old_async(
            delay=self.rebuild_delay,
            reason=f"新池初始化失败且旧池已释放，重建旧池: {exc}",
        )
