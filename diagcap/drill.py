"""演练与审计：可控慢采集、超时、取消、预算核对。

``run_drill`` 在虚拟时钟上跑一个可复现的场景，返回 ``DrillReport``。
``audit_budget`` 独立于调度器内部状态，从**审计流水**重算每台主机的累计暂停，
并核对不超过其预算——这样即使调度器自身记账有 bug，也能被发现。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable, Sequence

from .clock import VirtualClock
from .collector import LocalCollector, ScriptedCollector, Step
from .models import (
    NS_MS,
    NS_S,
    Admission,
    BudgetLedger,
    CaptureRequest,
    CaptureResult,
    Outcome,
    Priority,
    SchedulerConfig,
    SnapshotKind,
    Source,
    Window,
    union_length,
)
from .scheduler import Scheduler


@dataclass
class PlannedAction:
    """在演练时间线上的一个动作。"""

    at_ns: int
    action: str  # submit | cancel | freeze
    request: CaptureRequest | None = None
    request_id: str | None = None
    reason: str = ""


@dataclass
class DrillReport:
    scheduler: Scheduler
    started_ns: int
    ended_ns: int
    budget_audit: dict
    violations: list[str] = field(default_factory=list)
    duplicate_requests: int = 0
    merged_groups: int = 0
    timeouts: int = 0
    cancellations: int = 0
    overruns: int = 0
    artifacts_kept: int = 0
    rejected_requests: int = 0
    expected_overruns: set[str] = field(default_factory=set)

    @property
    def results(self) -> list[CaptureResult]:
        return self.scheduler.results

    @property
    def ok(self) -> bool:
        return not self.violations

    def summary(self) -> dict:
        return {
            "started_ns": self.started_ns,
            "ended_ns": self.ended_ns,
            "elapsed_ns": self.ended_ns - self.started_ns,
            "ok": self.ok,
            "violations": list(self.violations),
            "budget": self.budget_audit,
            "counts": {
                "groups": len(self.results),
                "duplicates": self.duplicate_requests,
                "merged_groups": self.merged_groups,
                "timeouts": self.timeouts,
                "cancellations": self.cancellations,
                "overruns": self.overruns,
                "partial_artifacts": self.artifacts_kept,
                "rejected_requests": self.rejected_requests,
            },
        }


def run_drill(
    config: SchedulerConfig,
    *,
    collectors: dict[SnapshotKind, LocalCollector] | LocalCollector,
    actions: Sequence[PlannedAction],
    expect_overrun_hosts: Iterable[str] = (),
) -> DrillReport:
    clock = VirtualClock(0)
    scheduler = Scheduler(config, clock=clock, collectors=collectors)
    queue = sorted(actions, key=lambda a: (a.at_ns, a.action))
    for planned in queue:
        clock.at(planned.at_ns, _bind(scheduler, planned), name=f"{planned.action}@{planned.at_ns}")
    clock.advance_to(queue[0].at_ns if queue else 0)
    start = clock.now_ns()
    scheduler.settle()
    end = clock.now_ns()
    clock.advance_until_idle()

    expected = set(expect_overrun_hosts)
    audit = audit_budget(scheduler.budget, config, expect_overrun_hosts=expected)
    report = DrillReport(
        scheduler=scheduler,
        started_ns=start,
        ended_ns=end,
        budget_audit=audit,
        violations=list(audit["violations"]),
        expected_overruns=expected,
    )
    for result in scheduler.results:
        if result.outcome is Outcome.TIMEOUT:
            report.timeouts += 1
        if result.outcome is Outcome.CANCELLED:
            report.cancellations += 1
        if result.overrun_ns > 0:
            report.overruns += 1
        if result.artifact is not None and not result.artifact.complete and result.artifact.payload:
            report.artifacts_kept += 1
        if len(result.members) > 1:
            report.merged_groups += 1
    report.duplicate_requests = sum(
        1 for m in scheduler.member_results.values() if m.admission is Admission.DUPLICATE
    )
    report.rejected_requests = sum(
        1 for m in scheduler.member_results.values() if m.outcome is Outcome.REJECTED
    )
    return report


def _bind(scheduler: Scheduler, planned: PlannedAction):
    if planned.action == "submit":
        assert planned.request is not None

        def _do() -> None:
            scheduler.submit(planned.request)  # type: ignore[arg-type]

        return _do
    if planned.action == "cancel":
        assert planned.request_id is not None

        def _do() -> None:
            scheduler.cancel(planned.request_id, planned.reason or "演练取消")  # type: ignore[arg-type]

        return _do
    if planned.action == "freeze":

        def _do() -> None:
            scheduler.budget.freeze(planned.request_id or "")  # type: ignore[arg-type]

        return _do
    raise ValueError(f"未知动作 {planned.action}")


def audit_budget(
    ledger: BudgetLedger,
    config: SchedulerConfig,
    *,
    expect_overrun_hosts: Iterable[str] = (),
) -> dict:
    """从审计流水逐条重算，核对每台主机累计暂停不超过预算。

    不使用 ``HostBudget.granted_ns`` 作为唯一依据：流水里的 ``actual_ns`` 求和才是
    独立证据。两者不一致本身即视为异常。
    """
    expected = set(expect_overrun_hosts)
    per_host: dict[str, int] = {}
    per_host_groups: dict[str, int] = {}
    per_host_overrun: dict[str, int] = {}
    violations: list[str] = []
    for entry in ledger.entries:
        host = entry["host"]
        actual = int(entry["actual_ns"])
        per_host[host] = per_host.get(host, 0) + actual
        per_host_groups[host] = per_host_groups.get(host, 0) + 1
        if entry["overrun_ns"]:
            per_host_overrun[host] = per_host_overrun.get(host, 0) + int(entry["overrun_ns"])

    snapshot = ledger.snapshot()
    hosts = sorted(set(per_host) | set(snapshot))
    report: dict[str, dict] = {}
    for host in hosts:
        limit = snapshot.get(host, {}).get("limit_ns", config.budget_for(host))
        granted = snapshot.get(host, {}).get("granted_ns", 0)
        audit_total = per_host.get(host, 0)
        within = audit_total <= limit
        is_expected = host in expected
        report[host] = {
            "limit_ns": limit,
            "audited_pause_ns": audit_total,
            "ledger_granted_ns": granted,
            "remaining_ns": limit - audit_total,
            "groups": per_host_groups.get(host, 0),
            "overrun_ns": per_host_overrun.get(host, 0),
            "within_budget": within,
            "expected_overrun": is_expected,
        }
        if audit_total != granted:
            violations.append(
                f"{host}: 审计暂停 {audit_total}ns 与台账 {granted}ns 不一致"
            )
        if not within and not is_expected:
            violations.append(
                f"{host}: 累计暂停 {audit_total / NS_MS:.0f}ms 超出预算 "
                f"{limit / NS_MS:.0f}ms"
            )
    return {"hosts": report, "violations": violations}


# --------------------------------------------------------------------- 预设场景
def scenario_concurrent_incidents(
    *,
    host: str = "db-01",
    window_a: Window | None = None,
    window_b: Window | None = None,
) -> tuple[SchedulerConfig, dict[SnapshotKind, LocalCollector], list[PlannedAction]]:
    """两个事故同时请求同一主机：一次物理采集，两份时间窗口。"""
    window_a = window_a or Window(0, 30 * NS_S)
    window_b = window_b or Window(45 * NS_S, 90 * NS_S)
    config = SchedulerConfig(
        global_concurrency=1,
        host_budget_ns=60 * NS_S,
        kind_max_duration_ns={k: 10 * NS_S for k in SnapshotKind},
        priority_max_duration_ns={p: 10 * NS_S for p in Priority},
        per_host_cooldown_ns=1 * NS_S,
        join_grace_ns=5 * NS_S,
    )
    collectors = {
        k: ScriptedCollector(
            [Step("scan", 4 * NS_S, {"kind": k.value}), Step("stack", 2 * NS_S)],
            name=f"{k.value}-collector",
        )
        for k in SnapshotKind
    }
    actions = [
        PlannedAction(
            0,
            "submit",
            request=CaptureRequest(
                "inc-A", host, SnapshotKind.THREADS, Priority.P0, window_a, 0, Source.ALERT, "alert-A"
            ),
        ),
        PlannedAction(
            1 * NS_S,
            "submit",
            request=CaptureRequest(
                "inc-B", host, SnapshotKind.THREADS, Priority.P1, window_b, 1 * NS_S, Source.TICKET, "ticket-B"
            ),
        ),
    ]
    return config, collectors, actions


def scenario_slow_timeout_cancel(
    *,
    host: str = "api-07",
    budget_ns: int = 20 * NS_S,
) -> tuple[SchedulerConfig, dict[SnapshotKind, LocalCollector], list[PlannedAction]]:
    """慢采集 + 超时 + 取消：验证部分结果保留与预算不被突破（合作式采集器）。"""
    config = SchedulerConfig(
        global_concurrency=1,
        host_budget_ns=budget_ns,
        kind_max_duration_ns={k: 5 * NS_S for k in SnapshotKind},
        priority_max_duration_ns={p: 5 * NS_S for p in Priority},
        per_host_cooldown_ns=0,
        priority_start_delay_ns={Priority.P0: 0, Priority.P1: 0, Priority.P2: 0, Priority.P3: 0},
    )
    collectors = {
        k: ScriptedCollector(
            [
                Step("threads_top", 1 * NS_S, {"threads": 128}),
                Step("thread_stacks", 6 * NS_S),
                Step("done", 1 * NS_S),
            ],
            name=f"{k.value}-slow",
        )
        for k in SnapshotKind
    }
    actions = [
        PlannedAction(
            0,
            "submit",
            request=CaptureRequest(
                "slow-1", host, SnapshotKind.THREADS, Priority.P2, Window(0, 30 * NS_S), 0
            ),
        ),
        PlannedAction(
            0,
            "submit",
            request=CaptureRequest(
                "slow-2", host, SnapshotKind.THREADS, Priority.P1, Window(0, 30 * NS_S), 0
            ),
        ),
    ]
    return config, collectors, actions


def scenario_noncooperative_overrun(
    *,
    host: str = "batch-03",
) -> tuple[SchedulerConfig, dict[SnapshotKind, LocalCollector], list[PlannedAction]]:
    """不配合取消的慢采集：验证 overrun 被记录、主机被冻结、后续请求被拒。"""
    config = SchedulerConfig(
        global_concurrency=1,
        host_budget_ns=10 * NS_S,
        kind_max_duration_ns={k: 3 * NS_S for k in SnapshotKind},
        priority_max_duration_ns={p: 3 * NS_S for p in Priority},
        per_host_cooldown_ns=0,
        priority_start_delay_ns={Priority.P0: 0, Priority.P1: 0, Priority.P2: 0, Priority.P3: 0},
    )
    collectors = {
        k: ScriptedCollector([Step("uninterruptible", 15 * NS_S)], cooperative=False)
        for k in SnapshotKind
    }
    actions = [
        PlannedAction(
            0,
            "submit",
            request=CaptureRequest(
                "nc-1", host, SnapshotKind.DISK, Priority.P0, Window(0, 30 * NS_S), 0
            ),
        ),
        PlannedAction(
            20 * NS_S,
            "submit",
            request=CaptureRequest(
                "nc-2", host, SnapshotKind.THREADS, Priority.P0, Window(30 * NS_S, 60 * NS_S), 20 * NS_S
            ),
        ),
    ]
    return config, collectors, actions


__all__ = [
    "DrillReport",
    "PlannedAction",
    "audit_budget",
    "run_drill",
    "scenario_concurrent_incidents",
    "scenario_noncooperative_overrun",
    "scenario_slow_timeout_cancel",
]