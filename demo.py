#!/usr/bin/env python3
"""滚动连接参数切换 —— 双策略代价演练与演示。

直接运行（仅依赖标准库）：

    python3 demo.py

脚本会依次演示：

* 场景 0：正常滚动切换（短调用先迁新池，等待队列排空后推断关闭旧池）；
* 场景 A：旧池长任务不可释放 —— ``SessionRetentionPolicy`` 优先保持会话的代价
  （旧池关闭被长会话拖住、新侧请求在总预算队列排队）；
* 场景 B：新池初始化失败 —— ``CapacityReleasePolicy`` 优先释放容量的代价
  （旧容量已提前回收 → 失败窗口请求快速失败 + 旧池重建延迟）；
* 对照 B'：同样的新池失败，验证优先的保留策略零请求损失。

末尾打印代价对照汇总；任一不变量（总连接上限、场景预期代价信号）不满足时
以非零码退出。
"""

from __future__ import annotations

import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from rolling_switch import (  # noqa: E402
    CallKind,
    CapacityReleasePolicy,
    ConnParams,
    FakeConnectionFactory,
    PoolState,
    RollingSwitchover,
    SessionRetentionPolicy,
    SwitchPhase,
)
from rolling_switch.workload import (  # noqa: E402
    StateSampler,
    run_short_calls,
    wait_until,
)

GREEN = "\033[32m"
RED = "\033[31m"
YELLOW = "\033[33m"
BOLD = "\033[1m"
RESET = "\033[0m"

checks: list[tuple[bool, str]] = []


def check(cond: bool, msg: str) -> None:
    checks.append((cond, msg))
    print(f"  {GREEN if cond else RED}{'✓' if cond else '✗'} {msg}{RESET}")


def section(title: str) -> None:
    print("\n" + "=" * 78)
    print(f"{BOLD}{title}{RESET}")
    print("=" * 78)


def fmt_t(sw: RollingSwitchover, event: str) -> str:
    evs = sw.events(event)
    if not evs or sw.metrics.begin_at is None:
        return "  -  "
    return f"{evs[0]['t'] - sw.metrics.begin_at:+.3f}s"


# ----------------------------------------------------------------------
# 场景 0：正常滚动切换
# ----------------------------------------------------------------------
def scenario_happy_path() -> None:
    section("场景 0｜正常滚动切换：短调用先迁，旧池按等待队列推断关闭")
    old_p = ConnParams("v1", "pg://old-primary:5432/app?params=legacy")
    new_p = ConnParams("v2", "pg://new-primary:5432/app?params=modern")
    sw = RollingSwitchover(
        old_p, new_p, FakeConnectionFactory(),
        total_cap=6, old_pool_max=4, new_pool_max=4,
        policy=SessionRetentionPolicy(), supervisor_interval=0.01,
    )
    sw.start_old(warm=2)
    sampler = StateSampler(sw, 0.005).start()
    sw.begin()
    for t in ("tenant-alpha", "tenant-beta", "tenant-gamma"):
        sw.migrate_tenant(t)
    sw.start_supervisor()

    result = run_short_calls(
        sw, ["tenant-alpha", "tenant-beta", "tenant-gamma"],
        calls_per_tenant=3, hold=0.01, concurrency=6, timeout=3,
    )
    done = wait_until(lambda: sw.phase is SwitchPhase.COMPLETED, 5)
    sw.stop_supervisor()
    sampler.stop()

    print(f"  调用结果: {result.summary()}")
    print(f"  阶段: {sw.phase.value} | 旧池状态: {sw.old.state.value} | "
          f"新池打开连接: {sw.new.open_count}")
    print(f"  时间线: switch_begin@0.000  new_ready@{fmt_t(sw, 'new_pool_ready')}  "
          f"old_closed@{fmt_t(sw, 'old_pool_closed')}")
    print(f"  预算峰值/上限: {sw.budget.peak_held}/{sw.budget.cap} | "
          f"采样峰值队列: 预算 {sampler.max_budget_queued}, "
          f"旧池 {sampler.max_old_queue_depth}")
    check(len(result.failures) == 0, "全部短调用成功")
    check(done and sw.old.state is PoolState.CLOSED, "旧池在排空且队列清空后自动关闭")
    check(all(o.version == "v2" for o in result.successes), "迁移租户的短调用全部走新池 v2")
    check(not sampler.cap_violations and sw.budget.peak_held <= 6, "过渡期总连接数始终 ≤ 6")
    check(not [e for e in sw.events() if e["event"] == "supervisor_error"], "监督循环无异常")


# ----------------------------------------------------------------------
# 场景 A：优先保持会话的代价（旧池长任务不可释放）
# ----------------------------------------------------------------------
def scenario_a_retention_cost() -> None:
    section("场景 A｜旧池长任务不可释放 → 优先保持会话的代价")
    long_hold = 0.8
    cap = 4
    print(
        f"  编排: total_cap={cap}；租户 long-a/long-b 在切换前各持有 1 条 v1 长会话"
        f"（持续 {long_hold:.2f}s，版本粘滞不可迁移）；\n"
        f"        short-1/2/3 已准入新池，发起 6 个并发短调用（单次占用 0.10s）。"
    )

    sw = RollingSwitchover(
        ConnParams("v1", "pg://old-primary:5432/app"),
        ConnParams("v2", "pg://new-primary:5432/app"),
        FakeConnectionFactory(),
        total_cap=cap, old_pool_max=4, new_pool_max=4,
        policy=SessionRetentionPolicy(), supervisor_interval=0.01,
    )
    sw.start_old(warm=2)
    sampler = StateSampler(sw, 0.005).start()

    leases = []
    releasers = []
    for tenant in ("long-a", "long-b"):
        lease = sw.acquire(tenant, CallKind.LONG_SESSION, timeout=2)
        leases.append(lease)
        th = threading.Thread(
            target=lambda l=lease: (time.sleep(long_hold), l.release()), daemon=True
        )
        th.start()
        releasers.append(th)

    sw.begin()
    for t in ("short-1", "short-2", "short-3"):
        sw.migrate_tenant(t)
    sw.start_supervisor()

    box: dict = {}

    def workload() -> None:
        box["result"] = run_short_calls(
            sw, ["short-1", "short-2", "short-3"],
            calls_per_tenant=2, hold=0.10, concurrency=6, timeout=5,
        )

    wt = threading.Thread(target=workload, daemon=True)
    wt.start()
    time.sleep(0.18)
    mid_checked = sw.old.checked_out_count
    mid_state = sw.old.state
    wt.join(10)
    result = box["result"]
    completed = wait_until(lambda: sw.phase is SwitchPhase.COMPLETED, 6)
    sw.stop_supervisor()
    sampler.stop()
    for th in releasers:
        th.join(2)

    span_close = sw.span("switch_begin", "old_pool_closed") or 0.0
    long_release_ts = max(
        e["t"] for e in sw.events("call_released") if e.get("kind") == "long_session"
    )
    close_ts = sw.events("old_pool_closed")[0]["t"]
    rel_offset = long_release_ts - (sw.metrics.begin_at or long_release_ts)
    waits = result.acquire_wait_stats()

    print(f"  切换中(+0.18s)快照: 旧池在途连接={mid_checked}, 旧池状态={mid_state.value}")
    print(f"  调用结果: {result.summary()}")
    print(f"  关键时间点(相对 switch_begin):")
    print(f"    长会话最后归还        : {rel_offset:+.3f}s")
    print(f"    旧池关闭              : {fmt_t(sw, 'old_pool_closed')}")
    print(f"    begin→旧池关闭 跨度   : {span_close:.3f}s  (长会话时长 {long_hold:.2f}s)")
    print(f"  等待代价: 预算队列峰值={sampler.max_budget_queued}, "
          f"预算等待次数={sw.budget.wait_count}, "
          f"等待总时长={sw.budget.total_wait_time:.3f}s, "
          f"单次最大准入等待={waits['max']:.3f}s")
    print(f"  容量观测: 聚合预算峰值 {sw.budget.peak_held}/{cap}（权威上限）；"
          f"旧连接各自峰值 {sampler.old_open_peak}、新连接各自峰值 {sampler.new_open_peak}"
          f"（二者出现在不同时刻）；违约 {len(sampler.cap_violations)} 次")
    print(f"  {YELLOW}代价解读: 长会话全程未被强杀（会话保持优先），但两条旧连接一直占用"
          f" {cap} 总预算中的 2 个；新池只能开 2 条连接，\n"
          f"        并发短调用在总预算队列等待约 {waits['max']:.2f}s，"
          f"旧池直到 begin+{span_close:.2f}s（≈ 最长长会话）才关闭，切换完成被拖住。{RESET}")

    check(mid_checked == 2 and mid_state is PoolState.RUNNING,
          "长会话存续期间旧池 2 条连接在途且未被关闭")
    check(len(result.failures) == 0 and completed, "短调用最终全部成功且切换完成")
    check(span_close >= long_hold - 0.15,
          f"旧池关闭被长任务拖到 {span_close:.3f}s ≈ 长会话 {long_hold}s")
    check(close_ts + 0.05 >= long_release_ts, "旧池关闭不早于最后一个长会话归还")
    check(waits["max"] >= long_hold * 0.4, f"排队短调用承担了显著等待（max={waits['max']:.3f}s）")
    check(not sampler.cap_violations and sw.budget.peak_held <= cap, "总连接数始终 ≤ cap")
    check(all(o.version == "v2" for o in result.successes), "短调用最终由新池服务")


# ----------------------------------------------------------------------
# 场景 B：优先释放容量的代价（新池初始化失败）+ 对照
# ----------------------------------------------------------------------
def scenario_b_capacity_release_cost() -> None:
    section("场景 B｜新池初始化失败 → 优先释放容量的代价")
    rebuild_delay = 0.6
    cap = 4
    print(
        f"  编排: CapacityReleasePolicy(release_before_verify=True, "
        f"rebuild_delay={rebuild_delay:.2f}s)；\n"
        f"        旧池预热 3 条空闲连接；新参数 v2 配置为握手必失败"
        f"（模拟新版本连接参数不可用）。"
    )

    factory = FakeConnectionFactory()
    sw = RollingSwitchover(
        ConnParams("v1", "pg://old-primary:5432/app"),
        ConnParams("v2", "pg://new-bad:5432/app", fail_init=True,
                   handshake_delay=0.02, init_error="endpoint handshake reset"),
        factory,
        total_cap=cap, old_pool_max=4, new_pool_max=4,
        policy=CapacityReleasePolicy(release_before_verify=True,
                                     rebuild_delay=rebuild_delay),
        supervisor_interval=0.02,
    )
    sw.start_old(warm=3)
    sampler = StateSampler(sw, 0.005).start()

    phase = sw.begin()
    print(f"  begin 后阶段: {phase.value}；旧池状态: {sw.old.state.value}；"
          f"旧池打开连接: {sw.old.open_count}；预算占用: {sw.budget.held}")
    print("  时间线:")
    for e in sw.events():
        extra = ""
        if e["event"] == "old_retired":
            extra = f"reaped_idle={e['reaped_idle']}"
        elif e["event"] == "new_pool_init_failed":
            extra = f"{e['error_type']}: {e['error'][:60]}"
        elif e["event"] == "old_rebuild_start":
            extra = f"delay={e['delay']}s"
        print(f"    {fmt_t(sw, e['event']) if e['event'] in ('old_retired','new_pool_init_failed','old_rebuild_start','old_rebuilt') else '       '}  "
              f"{e['event']} {extra}")

    barrier = threading.Barrier(6)
    wave1 = run_short_calls(
        sw, [f"burst-{i}" for i in range(6)],
        hold=0.01, concurrency=6, timeout=1.0, start_barrier=barrier,
    )
    print(f"  失败窗口波次（6 并发）: {wave1.summary()}")

    recovered = wait_until(lambda: sw.phase is SwitchPhase.ROLLED_BACK, 5)
    rebuild_cost = sw.span("old_rebuild_start", "old_rebuilt") or 0.0

    wave2 = run_short_calls(
        sw, [f"recover-{i}" for i in range(4)],
        hold=0.01, concurrency=4, timeout=2.0,
    )
    sampler.stop()
    sw.stop_supervisor()
    print(f"  旧池重建耗时: {rebuild_cost:.3f}s；恢复后波次（4 并发）: {wave2.summary()}")
    print(f"  容量观测: 预算峰值 {sw.budget.peak_held}/{cap}, 违约 {len(sampler.cap_violations)} 次；"
          f"工厂记录新池建连失败 {factory.total_failed} 次")
    print(f"  {RED}代价解读: 策略在新池被验证之前就回收了旧池 3 条空闲连接（预算 3→0）；"
          f"新池握手失败后旧容量已不存在，\n"
          f"        恢复窗口内 {len(wave1.failures)} 个并发请求直接收到 SwitchUnavailable，"
          f"并需承担约 {rebuild_cost:.2f}s 的旧池重建。优先释放容量换来的腾挪空间，"
          f"在初始化失败时变成了真实的请求失败与不可用窗口。{RESET}")

    check(sw.events("old_retired") and sw.events("new_pool_init_failed"),
          "时间线包含『先释放旧池 → 后新池失败』的危险顺序")
    check(len(wave1.failures) >= 5 and all("SwitchUnavailable" in o.error for o in wave1.failures),
          f"失败窗口内 ≥5 个请求快速失败（实际 {len(wave1.failures)}）")
    check(recovered and rebuild_cost >= rebuild_delay - 0.15,
          f"旧池异步重建完成，重建耗时 {rebuild_cost:.3f}s")
    check(len(wave2.failures) == 0 and all(o.version == "v1" for o in wave2.successes),
          "重建后流量恢复并全部由旧版本 v1 服务")
    check(not sampler.cap_violations and sw.budget.peak_held <= cap, "恢复过程总连接数仍 ≤ cap")

    # ---- 对照 B'：验证优先（保留会话/旧池）遇到同样失败 ----
    section("对照 B'｜同样的新池初始化失败，SessionRetentionPolicy（验证优先）")
    sw2 = RollingSwitchover(
        ConnParams("v1", "pg://old-primary:5432/app"),
        ConnParams("v2", "pg://new-bad:5432/app", fail_init=True),
        FakeConnectionFactory(),
        total_cap=cap, old_pool_max=4, new_pool_max=4,
        policy=SessionRetentionPolicy(),
    )
    sw2.start_old(warm=3)
    sampler2 = StateSampler(sw2, 0.005).start()
    phase2 = sw2.begin()
    result2 = run_short_calls(
        sw2, [f"safe-{i}" for i in range(8)],
        hold=0.02, concurrency=8, timeout=2.0,
    )
    sampler2.stop()
    sw2.stop_supervisor()
    print(f"  begin 后阶段: {phase2.value}；旧池状态: {sw2.old.state.value}；"
          f"旧池连接数: {sw2.old.open_count}")
    print(f"  8 并发调用: {result2.summary()}")
    print(f"  {GREEN}对照结论: 新池先初始化、失败即回滚；旧池 3 条连接原封不动，"
          f"8 个请求全部由 v1 成功服务，零失败。\n"
          f"        代价仅是切换不前进（迁移暂停），不产生请求级损失。{RESET}")
    check(phase2 is SwitchPhase.ROLLED_BACK, "验证优先策略在新池失败后回滚")
    check(sw2.old.state is PoolState.RUNNING and sw2.old.open_count >= 3,
          f"旧池始终 RUNNING、容量完好（突发后打开 {sw2.old.open_count} 条，均在 cap 内）")
    check(sw2.budget.peak_held <= cap, f"对照路径聚合连接峰值 {sw2.budget.peak_held} ≤ {cap}")
    check(sw2.events("old_retired") == [] and sw2.events("old_pool_closed") == [], "旧池未发生退役/关闭")
    check(len(result2.failures) == 0 and all(o.version == "v1" for o in result2.successes),
          "对照路径 8 个请求零失败且全部走 v1")


# ----------------------------------------------------------------------
# 汇总
# ----------------------------------------------------------------------
def summary_table() -> None:
    section("代价对照汇总")
    rows = [
        ("策略", "演练场景", "请求结果", "时间代价", "会话/容量"),
        ("SessionRetention", "A: 旧池长任务不可释放",
         "0 失败（2 个调用排队 ≈ 0.8s）", "切换完成 ≈ 最长长会话 0.8s", "长会话完整保持"),
        ("CapacityRelease", "B: 新池初始化失败（先释放）",
         f"6 并发中 ≥5 快速失败", f"旧池重建 ~0.6s 不可用窗口", "旧容量已提前释放"),
        ("SessionRetention", "B': 新池初始化失败（先验证）",
         "8 并发全部成功", "即时回滚，切换暂停", "旧池 3 连接完好"),
    ]
    widths = [18, 34, 30, 34, 22]
    for r_idx, row in enumerate(rows):
        line = "  ".join(cell.ljust(w) for cell, w in zip(row, widths))
        if r_idx == 0:
            print(f"  {BOLD}{line}{RESET}")
            print("  " + "-" * (sum(widths) + 2 * (len(widths) - 1)))
        else:
            print(line)
    print()
    print("  机制对应关系:")
    print("   - 租户为单位准入: RollingSwitchover.acquire(tenant, kind) + TenantLedger")
    print("   - 租户为单位归还: CallLease.release() → Pool.checkin + 台账/预算回退")
    print("   - 过渡期总连接上限: ConnectionBudget(total_cap) 跨 v1/v2 两池 FIFO 授权")
    print("   - 等待队列推断关旧池: infer_retirement(snapshot) 综合旧池队列/在途长会话/")
    print("     全局预算等待/新池就绪，supervisor 周期执行 CLOSE_OLD/RECLAIM/RETIRE")


def main() -> int:
    print(f"{BOLD}滚动连接参数双版本切换 · 实现与代价演练{RESET}")
    print("仅依赖 Python 标准库；连接与握手由 FakeConnectionFactory 脚本化模拟。")
    try:
        scenario_happy_path()
        scenario_a_retention_cost()
        scenario_b_capacity_release_cost()
        summary_table()
    except Exception as exc:  # 演示脚本自身的编排异常
        print(f"\n{RED}演示运行异常: {type(exc).__name__}: {exc}{RESET}")
        import traceback
        traceback.print_exc()
        return 2

    failed = [m for ok, m in checks if not ok]
    print("\n" + "=" * 78)
    if failed:
        print(f"{RED}演示检查未通过 {len(failed)}/{len(checks)}:{RESET}")
        for m in failed:
            print(f"  - {m}")
        return 1
    print(f"{GREEN}{BOLD}全部 {len(checks)} 项检查通过：不变量成立，两种策略的代价均已被量化复现。{RESET}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
