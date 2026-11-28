"""测试辅助：构造请求、跑虚拟时钟调度器。"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from diagcap import (  # noqa: E402
    CaptureRequest,
    LocalCollector,
    Priority,
    Scheduler,
    SchedulerConfig,
    SnapshotKind,
    Source,
    VirtualClock,
    Window,
)
from diagcap.models import NS_MS, NS_S  # noqa: E402

__all__ = [
    "NS_MS",
    "NS_S",
    "CaptureRequest",
    "LocalCollector",
    "Priority",
    "Scheduler",
    "SchedulerConfig",
    "SnapshotKind",
    "Source",
    "VirtualClock",
    "Window",
    "make_config",
    "make_scheduler",
    "request",
]


def make_config(**overrides) -> SchedulerConfig:
    base = dict(
        global_concurrency=1,
        host_budget_ns=60 * NS_S,
        priority_max_duration_ns={p: 10 * NS_S for p in Priority},
        kind_max_duration_ns={k: 10 * NS_S for k in SnapshotKind},
        priority_start_delay_ns={p: 0 for p in Priority},
        per_host_cooldown_ns=0,
        join_grace_ns=2 * NS_S,
        duplicate_suppression_ns=60 * NS_S,
        jitter_max_ns=0,
        aging_step_ns=0,
        min_useful_duration_ns=100 * NS_MS,
    )
    base.update(overrides)
    return SchedulerConfig(**base)


def make_scheduler(config=None, collector=None):
    clock = VirtualClock(0)
    scheduler = Scheduler(config or make_config(), clock=clock, collectors=collector)
    return scheduler, clock


def request(
    rid: str,
    *,
    host: str = "h1",
    kind: SnapshotKind = SnapshotKind.THREADS,
    priority: Priority = Priority.P2,
    window: Window | None = None,
    at_ns: int = 0,
    source: Source = Source.OPERATOR,
    dedupe_key: str | None = None,
) -> CaptureRequest:
    return CaptureRequest(
        request_id=rid,
        host=host,
        kind=kind,
        priority=priority,
        window=window or Window(0, 30 * NS_S),
        requested_at_ns=at_ns,
        source=source,
        dedupe_key=dedupe_key,
    )