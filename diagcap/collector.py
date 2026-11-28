"""采集器：可控慢采集、失败注入、对取消的配合程度。

采集器写成一个生成器 ``collector(ctx)``，通过 ``yield`` 表达"接下来要暂停服务
多久"或"记录一条已采到的信息"。调度器据此在虚拟时间或真实时间上统一驱动：

    def my_collector(ctx):
        yield Record("threads", thread_count=...)
        yield Pause(1_500 * NS_MS, label="抓取堆栈")
        return ctx.finish({"stacks": ...})

为什么用生成器而不是线程：采集本身就是"暂停服务"的模拟，生成器让每次暂停
可被精确截断到耗时上限、可被取消、可在虚拟时钟下完全复现，且并发采集只是
调度器里的交错推进。

超时与取消时，调度器会用 ``ctx.snapshot_progress()`` 构造部分结果，分配器无需
配合也能保留已经记录的信息。
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Callable, Generator, Iterable, Sequence

from .clock import Clock
from .models import (
    CaptureArtifact,
    CaptureCancelled,
    CaptureFailed,
    SnapshotKind,
    Window,
)

CollectorAction = "Pause | Record | Note | Fail"


@dataclass(frozen=True)
class Pause:
    """暂停服务 duration_ns。label 用于时间线与部分结果定位。"""

    duration_ns: int
    label: str = ""

    def __post_init__(self) -> None:
        if self.duration_ns < 0:
            raise ValueError("暂停时长不能为负")


@dataclass(frozen=True)
class Record:
    """记录一条已采集的信息，不消耗时间。"""

    label: str
    facts: dict = field(default_factory=dict)


@dataclass(frozen=True)
class Note:
    """给本次采集附加一条说明。"""

    text: str


@dataclass(frozen=True)
class Fail:
    """注入失败。"""

    message: str = "采集失败"
    partial: bool = True


@dataclass
class CaptureContext:
    """传给采集器的只读上下文与结果累加器。"""

    group_id: str
    host: str
    kind: SnapshotKind
    windows: tuple[Window, ...]
    clock: Clock
    started_ns: int
    deadline_ns: int
    _progress: dict = field(default_factory=dict)
    _notes: list[str] = field(default_factory=list)

    @property
    def now_ns(self) -> int:
        return self.clock.now_ns()

    @property
    def elapsed_ns(self) -> int:
        return max(0, self.clock.now_ns() - self.started_ns)

    @property
    def remaining_ns(self) -> int:
        return max(0, self.deadline_ns - self.clock.now_ns())

    def checkpoint(self, label: str, **facts) -> None:
        self._progress[label] = facts

    def note(self, text: str) -> None:
        self._notes.append(text)

    def snapshot_progress(self) -> dict:
        return dict(self._progress)

    def finish(self, payload: dict | None = None, complete: bool = True) -> CaptureArtifact:
        return CaptureArtifact(
            started_ns=self.started_ns,
            ended_ns=self.clock.now_ns(),
            payload={**self.snapshot_progress(), **(payload or {})},
            complete=complete,
            notes=tuple(self._notes),
        )


class LocalCollector:
    """采集器包装。``cooperative=False`` 用来演练不响应取消的采集器。"""

    def __init__(
        self,
        fn: Callable[[CaptureContext], Generator[object, None, CaptureArtifact]],
        *,
        cooperative: bool = True,
        name: str | None = None,
    ) -> None:
        self._fn = fn
        self.cooperative = cooperative
        self.name = name or getattr(fn, "__name__", "collector")

    def open(self, ctx: CaptureContext) -> Generator[object, None, CaptureArtifact]:
        gen = self._fn(ctx)
        if not hasattr(gen, "send"):
            raise TypeError("采集器必须是生成器函数（至少 yield 一次或直接 return artifact）")
        return gen

    def __call__(self, ctx: CaptureContext):
        return self._fn(ctx)


@dataclass(frozen=True)
class Step:
    """脚本采集的一段。duration_ns 是这一段暂停服务的时间。"""

    label: str
    duration_ns: int
    facts: dict = field(default_factory=dict)
    fail: bool = False


def ScriptedCollector(
    steps: Sequence[Step] | None = None,
    *,
    default_step_ns: int = 1_000_000_000,
    fail_after_labels: Iterable[str] = (),
    cooperative: bool = True,
    name: str = "scripted",
) -> LocalCollector:
    """按步骤执行的慢采集脚本，可注入失败。"""
    steps = tuple(steps or ())
    fail_labels = {s.label for s in steps if s.fail} | set(fail_after_labels)

    def _gen(ctx: CaptureContext):
        if not steps:
            yield Pause(default_step_ns, label="默认采集")
            return ctx.finish()
        for step in steps:
            if step.facts:
                yield Record(step.label, dict(step.facts))
            if step.duration_ns > 0:
                yield Pause(step.duration_ns, label=step.label)
            if step.label in fail_labels:
                yield Fail(f"采集在 {step.label} 失败")
        return ctx.finish()

    return LocalCollector(_gen, cooperative=cooperative, name=name)


def MachineProbeCollector(
    *,
    delay_ns: int = 0,
    probe_root: str = "/proc",
    fail: bool = False,
    cooperative: bool = True,
    name: str = "probe",
) -> LocalCollector:
    """真实读取 /proc 的采集器；delay_ns 用来制造慢采集。"""

    def _gen(ctx: CaptureContext):
        facts: dict
        root = probe_root
        if ctx.kind is SnapshotKind.THREADS:
            task_dir = os.path.join(probe_root, "self", "task")
            try:
                facts = {"thread_ids": sorted(int(t) for t in os.listdir(task_dir) if t.isdigit())}
            except OSError as exc:
                yield Fail(f"读取线程快照失败: {exc}")
                return ctx.finish(complete=False)
        elif ctx.kind is SnapshotKind.PROCESSES:
            try:
                pids = sorted(int(p) for p in os.listdir(probe_root) if p.isdigit())
            except OSError as exc:
                yield Fail(f"读取进程快照失败: {exc}")
                return ctx.finish(complete=False)
            facts = {"pid_count": len(pids), "pids_sample": pids[:100]}
        else:
            # /proc 的 statvfs 通常全为 0；磁盘快照默认看根文件系统
            disk_root = "/" if probe_root == "/proc" else probe_root
            try:
                stat = os.statvfs(disk_root)
            except OSError as exc:
                yield Fail(f"读取磁盘快照失败: {exc}")
                return ctx.finish(complete=False)
            facts = {
                "total_bytes": stat.f_blocks * stat.f_frsize,
                "free_bytes": stat.f_bavail * stat.f_frsize,
            }
        yield Record(f"{ctx.kind.value}_basic", facts)
        if delay_ns > 0:
            yield Pause(delay_ns, label=f"{ctx.kind.value}_slow")
        if fail:
            yield Fail("真实采集被注入失败")
        return ctx.finish(facts)

    return LocalCollector(_gen, cooperative=cooperative, name=name)


__all__ = [
    "CaptureContext",
    "Fail",
    "LocalCollector",
    "MachineProbeCollector",
    "Note",
    "Pause",
    "Record",
    "ScriptedCollector",
    "Step",
]