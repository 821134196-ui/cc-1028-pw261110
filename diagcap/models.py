"""核心数据模型：请求、时间窗口、优先级、配置、预算台账与报表。

时间统一使用整数纳秒（虚拟时钟或 ``time.monotonic_ns``），避免浮点漂移。
本模块不依赖任何第三方库，也不启动线程。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from enum import Enum
from typing import Iterable, Sequence

NS_MS = 1_000_000
NS_S = 1_000 * NS_MS


class Priority(Enum):
    """事件优先级。数值越小越紧急。"""

    P0 = 0  # 大面积不可用 / 数据丢失风险
    P1 = 1  # 严重降级，用户可感知
    P2 = 2  # 局部异常，有临时绕过手段
    P3 = 3  # 例行排查，可以等

    def __str__(self) -> str:  # pragma: no cover - 便于日志
        return self.name

    @classmethod
    def parse(cls, value: str | int | "Priority") -> "Priority":
        if isinstance(value, Priority):
            return value
        if isinstance(value, int):
            return cls(value)
        text = str(value).strip().upper()
        if text.isdigit():
            return cls(int(text))
        return cls[text]


class SnapshotKind(Enum):
    """三类快照，共用同一条主机预算。"""

    THREADS = "threads"
    PROCESSES = "processes"
    DISK = "disk"

    @classmethod
    def parse(cls, value: str | "SnapshotKind") -> "SnapshotKind":
        if isinstance(value, SnapshotKind):
            return value
        return cls[str(value).strip().upper()]


class Source(Enum):
    """采集请求来源，仅用于可观测性与去重策略。"""

    ALERT = "alert"
    TICKET = "ticket"
    OPERATOR = "operator"
    SCHEDULED = "scheduled"


class Outcome(Enum):
    SUCCESS = "success"
    FAILED = "failed"
    TIMEOUT = "timeout"
    CANCELLED = "cancelled"
    REJECTED = "rejected"
    DUPLICATE = "duplicate"
    EXPIRED = "expired"


#: 这些终态意味着"没有拿到可用快照"，同 dedupe_key 的后续请求可以重试。
RETRYABLE_OUTCOMES = frozenset(
    {Outcome.FAILED, Outcome.TIMEOUT, Outcome.CANCELLED, Outcome.REJECTED, Outcome.EXPIRED}
)


class Admission(Enum):
    ACCEPTED = "accepted"  # 新建采集组
    MERGED = "merged"      # 并入已有采集组（同一物理快照）
    DUPLICATE = "duplicate"  # 同一事故的重复请求，不再产生额外暂停
    REJECTED = "rejected"    # 预算已冻结 / 请求非法


@dataclass(frozen=True)
class Window:
    """事故关注的时间窗口 [start, end]。"""

    start_ns: int
    end_ns: int

    def __post_init__(self) -> None:
        if self.end_ns < self.start_ns:
            raise ValueError("窗口结束时间不能早于开始时间")

    @property
    def length_ns(self) -> int:
        return self.end_ns - self.start_ns

    def overlap_ns(self, other: "Window") -> int:
        return max(0, min(self.end_ns, other.end_ns) - max(self.start_ns, other.start_ns))

    def contains(self, ts_ns: int) -> bool:
        return self.start_ns <= ts_ns <= self.end_ns

    def as_dict(self) -> dict:
        return {"start_ns": self.start_ns, "end_ns": self.end_ns, "length_ns": self.length_ns}


@dataclass(frozen=True)
class CaptureRequest:
    """一次采集请求。

    ``dedupe_key`` 标识"同一事故"（例如告警指纹）；相同 dedupe_key 在抑制窗口
    内的重复请求不会再暂停服务。不同事故即使 dedupe_key 不同，只要落在同一
    主机 + 同一快照类型上，也会被合并进一次物理采集——但每个请求保留自己的
    ``window``，报表里分别计算时间归属。
    """

    request_id: str
    host: str
    kind: SnapshotKind
    priority: Priority
    window: Window
    requested_at_ns: int
    source: Source = Source.OPERATOR
    dedupe_key: str | None = None

    def __post_init__(self) -> None:
        if not self.request_id:
            raise ValueError("request_id 不能为空")
        if not self.host:
            raise ValueError("host 不能为空")


@dataclass
class Member:
    """合并组里的一位成员：保留它自己的时间窗口与优先级。"""

    request_id: str
    host: str
    kind: SnapshotKind
    priority: Priority
    window: Window
    requested_at_ns: int
    source: Source
    dedupe_key: str | None
    deadline_ns: int  # 等待上限，超时则拒绝（避免无限期占用队列）
    joined_running: bool = False
    cancelled: bool = False
    expired: bool = False
    cancel_reason: str | None = None
    served_by_group_id: str | None = None

    @property
    def active(self) -> bool:
        return not (self.cancelled or self.expired)

    def clone(self) -> "Member":
        return Member(
            request_id=self.request_id,
            host=self.host,
            kind=self.kind,
            priority=self.priority,
            window=self.window,
            requested_at_ns=self.requested_at_ns,
            source=self.source,
            dedupe_key=self.dedupe_key,
            deadline_ns=self.deadline_ns,
            expired=self.expired,
            served_by_group_id=self.served_by_group_id,
        )


@dataclass
class Group:
    """合并后的采集组：一次物理采集同时服务多个请求。

    每个成员各自保留窗口；``GroupWindow`` 只是调度用的合并视图，不会写回成员。
    """

    group_id: str
    seq: int
    host: str
    kind: SnapshotKind
    created_ns: int
    eligible_at_ns: int
    members: list[Member] = field(default_factory=list)
    state: str = "pending"  # pending | running | done
    started_ns: int | None = None
    ended_ns: int | None = None
    cap_ns: int | None = None
    reserved_ns: int = 0
    cancel_requested: bool = False
    timed_out: bool = False
    stuck: bool = False
    artifact_id: str | None = None
    outcome: Outcome | None = None
    notes: list[str] = field(default_factory=list)

    @property
    def priority(self) -> Priority:
        active = self.active_members or self.members
        return min((m.priority for m in active), key=lambda p: p.value)

    @property
    def active_members(self) -> list[Member]:
        return [m for m in self.members if m.active]

    @property
    def request_ids(self) -> tuple[str, ...]:
        return tuple(m.request_id for m in self.members)

    @property
    def deadline_ns(self) -> int:
        active = self.active_members or self.members
        return min(m.deadline_ns for m in active)

    def merged_window(self) -> Window:
        return Window(
            min(m.window.start_ns for m in self.members),
            max(m.window.end_ns for m in self.members),
        )



@dataclass(frozen=True)
class CaptureArtifact:
    """一次采集的结果。超时/取消时 ``complete=False``，但仍保留部分诊断信息。"""

    started_ns: int
    ended_ns: int
    payload: dict = field(default_factory=dict)
    complete: bool = True
    notes: tuple[str, ...] = ()

    @property
    def duration_ns(self) -> int:
        return max(0, self.ended_ns - self.started_ns)


class CaptureError(Exception):
    """采集器异常基类。可携带已经采到的部分结果。"""

    def __init__(self, message: str, artifact: CaptureArtifact | None = None) -> None:
        super().__init__(message)
        self.artifact = artifact


class CaptureCancelled(CaptureError):
    """采集器观察到取消信号并提前退出。"""


class CaptureFailed(CaptureError):
    """采集器自身失败。"""


class CaptureTimeout(CaptureError):
    """超出单次采集耗时上限。"""


@dataclass
class HostBudget:
    limit_ns: int
    granted_ns: int = 0
    reserved_ns: int = 0
    by_priority_granted: dict[Priority, int] = field(default_factory=dict)
    frozen: bool = False
    overrun_ns: int = 0

    @property
    def committed_ns(self) -> int:
        return self.granted_ns + self.reserved_ns

    @property
    def remainder_ns(self) -> int:
        return self.limit_ns - self.committed_ns

    def can_afford(self, amount_ns: int) -> bool:
        return not self.frozen and self.committed_ns + amount_ns <= self.limit_ns


class BudgetLedger:
    """每台机器累计暂停时间台账。

    * 预算以主机为口径——同一秒内无论几个事故，服务只被暂停一次。
    * 申请时预留本次上限，结束时按实际暂停"多退少补"。
    * 实际暂停超过总额度即记录 overrun 并冻结该主机（硬护栏），后续请求拒绝。
    """

    def __init__(self, config: "SchedulerConfig", limits: dict[str, int] | None = None) -> None:
        self._config = config
        self._limits = dict(limits or {})
        self._states: dict[str, HostBudget] = {}
        self.entries: list[dict] = []

    def set_limit(self, host: str, limit_ns: int) -> None:
        self._limits[host] = limit_ns
        if host in self._states:
            self._states[host].limit_ns = limit_ns

    def state(self, host: str) -> HostBudget:
        if host not in self._states:
            limit = self._limits.get(host, self._config.host_budget_ns)
            self._states[host] = HostBudget(limit_ns=limit)
        return self._states[host]

    def freeze(self, host: str) -> None:
        self.state(host).frozen = True

    def unfreeze(self, host: str) -> None:
        self.state(host).frozen = False

    def try_reserve(self, host: str, amount_ns: int) -> bool:
        st = self.state(host)
        if not st.can_afford(amount_ns):
            return False
        st.reserved_ns += amount_ns
        return True

    def release(self, host: str, amount_ns: int) -> None:
        st = self.state(host)
        st.reserved_ns = max(0, st.reserved_ns - amount_ns)

    def settle(
        self,
        host: str,
        priority: Priority,
        reserved_ns: int,
        actual_ns: int,
        *,
        group_id: str,
        request_ids: Iterable[str],
        outcome: Outcome,
    ) -> int:
        """把预留换成实际用量，返回本次造成的总超支（0 表示未超支）。"""
        st = self.state(host)
        actual_ns = max(0, actual_ns)
        self.release(host, reserved_ns)
        st.granted_ns += actual_ns
        st.by_priority_granted[priority] = st.by_priority_granted.get(priority, 0) + actual_ns
        overrun = max(0, st.committed_ns - st.limit_ns)
        if overrun:
            st.overrun_ns = max(st.overrun_ns, overrun)
        self.entries.append(
            {
                "host": host,
                "group_id": group_id,
                "request_ids": tuple(request_ids),
                "priority": priority.name,
                "reserved_ns": reserved_ns,
                "actual_ns": actual_ns,
                "granted_ns": st.granted_ns,
                "limit_ns": st.limit_ns,
                "remainder_ns": st.remainder_ns,
                "overrun_ns": overrun,
                "outcome": outcome.value,
            }
        )
        return overrun

    def snapshot(self) -> dict[str, dict]:
        out = {}
        for host, st in sorted(self._states.items()):
            out[host] = {
                "limit_ns": st.limit_ns,
                "granted_ns": st.granted_ns,
                "reserved_ns": st.reserved_ns,
                "remaining_ns": st.remainder_ns,
                "frozen": st.frozen,
                "overrun_ns": st.overrun_ns,
                "by_priority_granted_ns": {
                    p.name: v for p, v in sorted(st.by_priority_granted.items(), key=lambda kv: kv[0].value)
                },
                "within_budget": st.granted_ns <= st.limit_ns,
            }
        return out


@dataclass(frozen=True)
class SchedulerConfig:
    """调度策略参数。全部显式，方便演练时收窄/放宽。"""

    global_concurrency: int = 1
    priority_max_duration_ns: dict[Priority, int] = field(
        default_factory=lambda: {
            Priority.P0: 30 * NS_S,
            Priority.P1: 20 * NS_S,
            Priority.P2: 10 * NS_S,
            Priority.P3: 5 * NS_S,
        }
    )
    kind_max_duration_ns: dict[SnapshotKind, int] = field(
        default_factory=lambda: {
            SnapshotKind.THREADS: 2 * NS_S,
            SnapshotKind.PROCESSES: 4 * NS_S,
            SnapshotKind.DISK: 15 * NS_S,
        }
    )
    priority_start_delay_ns: dict[Priority, int] = field(
        default_factory=lambda: {
            Priority.P0: 0,
            Priority.P1: 1 * NS_S,
            Priority.P2: 3 * NS_S,
            Priority.P3: 10 * NS_S,
        }
    )
    priority_ttl_ns: dict[Priority, int] = field(
        default_factory=lambda: {
            Priority.P0: 5 * 60 * NS_S,
            Priority.P1: 10 * 60 * NS_S,
            Priority.P2: 20 * 60 * NS_S,
            Priority.P3: 30 * 60 * NS_S,
        }
    )
    host_budget_ns: int = 120 * NS_S
    host_budget_overrides: dict[str, int] = field(default_factory=dict)
    per_host_cooldown_ns: int = 5 * NS_S
    duplicate_suppression_ns: int = 120 * NS_S
    join_grace_ns: int = 2 * NS_S
    jitter_max_ns: int = 0
    # 等待越久，有效优先级每 aging_step_ns 提升一级，防止低优先级永久饥饿
    aging_step_ns: int = 120 * NS_S
    min_useful_duration_ns: int = 200 * NS_MS
    max_relevance_lag_ns: int = 5 * 60 * NS_S
    stuck_grace_ns: int = 10 * NS_S
    # 允许高优先级抢占同主机上低优先级正在进行的采集；None 表示不抢占。
    # 1 表示任意更高优先级都可抢占；2 表示 P0 可抢占 P2/P3、P1 可抢占 P3。
    preempt_priority_gap: int | None = None
    # 抢占后是否把原组未完成的成员放回队列
    requeue_preempted: bool = True

    def __post_init__(self) -> None:
        if self.global_concurrency < 1:
            raise ValueError("global_concurrency 至少为 1")
        if self.host_budget_ns < 0:
            raise ValueError("host_budget_ns 不能为负")
        if not 0 <= self.jitter_max_ns:
            raise ValueError("jitter_max_ns 不能为负")
        if self.aging_step_ns < 0:
            raise ValueError("aging_step_ns 不能为负")
        for table, name in (
            (self.priority_max_duration_ns, "priority_max_duration_ns"),
            (self.priority_start_delay_ns, "priority_start_delay_ns"),
            (self.priority_ttl_ns, "priority_ttl_ns"),
        ):
            if set(table) != set(Priority):
                raise ValueError(f"{name} 必须覆盖全部优先级")
        if set(self.kind_max_duration_ns) != set(SnapshotKind):
            raise ValueError("kind_max_duration_ns 必须覆盖全部快照类型")

    def max_duration_for(self, host: str, kind: SnapshotKind, priority: Priority) -> int:
        return min(
            self.priority_max_duration_ns[priority],
            self.kind_max_duration_ns[kind],
        )

    def start_delay_for(self, priority: Priority) -> int:
        return self.priority_start_delay_ns[priority]

    def ttl_for(self, priority: Priority) -> int:
        return self.priority_ttl_ns[priority]

    def budget_for(self, host: str) -> int:
        return self.host_budget_overrides.get(host, self.host_budget_ns)

    def jitter_for(self, host: str, seq: int) -> int:
        """稳定、可复现的主机抖动：同一 host/seq 永远得到同一偏移。"""
        if self.jitter_max_ns <= 0:
            return 0
        digest = hashlib.blake2b(f"{host}:{seq}".encode("utf-8"), digest_size=8).digest()
        return int.from_bytes(digest, "big") % (self.jitter_max_ns + 1)


def window_attribution(window: Window, interval: tuple[int, int] | None, max_lag_ns: int) -> dict:
    """计算某成员窗口相对快照区间的归属，绝不修改窗口本身。

    * ``within``：快照区间与窗口有交集，直接可用。
    * ``capture_after_window``：快照发生在窗口结束之后，staleness = 延迟。
    * ``capture_before_window``：快照发生在窗口开始之前，staleness = 提前量。
    * ``relevant``：仍可作为诊断依据（窗口外但在允许滞后内）。
    """
    if interval is None:
        return {
            "capture_interval_ns": None,
            "overlap_ns": None,
            "staleness_ns": None,
            "direction": None,
            "relevant": None,
        }
    start, end = interval
    overlap = window.overlap_ns(Window(start, end))
    if window.end_ns < start:
        # 快照晚于窗口：补采，追不上事故发生时刻
        direction, staleness = "capture_after_window", start - window.end_ns
    elif window.start_ns > end:
        # 快照早于窗口：窗口在未来，快照只能作为基线
        direction, staleness = "capture_before_window", window.start_ns - end
    else:
        direction, staleness = "within", 0
    relevant = direction == "within" or staleness <= max_lag_ns
    return {
        "capture_interval_ns": [start, end],
        "overlap_ns": overlap,
        "staleness_ns": staleness,
        "direction": direction,
        "relevant": relevant,
    }


@dataclass
class MemberResult:
    """单个请求的最终归属。窗口保持请求原样，另附快照区间与陈旧度。"""

    request_id: str
    host: str
    kind: SnapshotKind
    priority: Priority
    window: Window
    admission: Admission
    outcome: Outcome
    served_by_group_id: str | None
    joined_running: bool
    attribution: dict
    reason: str | None = None
    cancelled: bool = False

    @property
    def served(self) -> bool:
        return self.outcome in (Outcome.SUCCESS, Outcome.DUPLICATE)

    def as_dict(self) -> dict:
        return {
            "request_id": self.request_id,
            "host": self.host,
            "kind": self.kind.value,
            "priority": self.priority.name,
            "window": self.window.as_dict(),
            "admission": self.admission.value,
            "outcome": self.outcome.value,
            "served_by_group_id": self.served_by_group_id,
            "joined_running": self.joined_running,
            "attribution": self.attribution,
            "reason": self.reason,
            "served": self.served,
        }


@dataclass
class CaptureResult:
    """一次物理采集的执行结果（可能服务多个成员请求）。"""

    group_id: str
    host: str
    kind: SnapshotKind
    priority: Priority
    outcome: Outcome
    members: list[MemberResult]
    started_ns: int | None
    ended_ns: int | None
    actual_pause_ns: int
    reserved_ns: int
    overrun_ns: int
    artifact: CaptureArtifact | None = None
    notes: list[str] = field(default_factory=list)
    preempted_by: str | None = None

    @property
    def pause_interval(self) -> tuple[int, int] | None:
        if self.started_ns is None or self.ended_ns is None:
            return None
        return (self.started_ns, self.ended_ns)

    def as_dict(self) -> dict:
        data = {
            "group_id": self.group_id,
            "host": self.host,
            "kind": self.kind.value,
            "priority": self.priority.name,
            "outcome": self.outcome.value,
            "started_ns": self.started_ns,
            "ended_ns": self.ended_ns,
            "actual_pause_ns": self.actual_pause_ns,
            "reserved_ns": self.reserved_ns,
            "overrun_ns": self.overrun_ns,
            "pause_interval_ns": list(self.pause_interval) if self.pause_interval else None,
            "member_count": len(self.members),
            "members": [m.as_dict() for m in self.members],
            "notes": list(self.notes),
            "preempted_by": self.preempted_by,
        }
        if self.artifact is not None:
            data["artifact"] = {
                "complete": self.artifact.complete,
                "duration_ns": self.artifact.duration_ns,
                "payload": self.artifact.payload,
                "notes": list(self.artifact.notes),
            }
        return data


def union_length(windows: Sequence[Window]) -> int:
    spans = sorted((w.start_ns, w.end_ns) for w in windows)
    total = 0
    cur_start = cur_end = None
    for s, e in spans:
        if cur_end is None or s > cur_end:
            if cur_start is not None:
                total += cur_end - cur_start
            cur_start, cur_end = s, e
        else:
            cur_end = max(cur_end, e)
    if cur_start is not None:
        total += cur_end - cur_start
    return total


__all__ = [
    "NS_MS",
    "NS_S",
    "Admission",
    "BudgetLedger",
    "CaptureArtifact",
    "CaptureCancelled",
    "CaptureError",
    "CaptureFailed",
    "CaptureTimeout",
    "CaptureRequest",
    "CaptureResult",
    "Group",
    "HostBudget",
    "Member",
    "MemberResult",
    "Outcome",
    "Priority",
    "RETRYABLE_OUTCOMES",
    "SchedulerConfig",
    "SnapshotKind",
    "Source",
    "Window",
    "union_length",
    "window_attribution",
]