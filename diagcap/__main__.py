"""命令行：跑预设演练或真实 /proc 采集。

    python -m diagcap concurrent
    python -m diagcap slow
    python -m diagcap noncoop
    python -m diagcap probe --delay-ms 800 --host localhost
"""

from __future__ import annotations

import argparse
import json
import sys

from .collector import MachineProbeCollector, LocalCollector
from .drill import (
    PlannedAction,
    run_drill,
    scenario_concurrent_incidents,
    scenario_noncooperative_overrun,
    scenario_slow_timeout_cancel,
)
from .models import (
    NS_MS,
    CaptureRequest,
    Priority,
    SchedulerConfig,
    SnapshotKind,
    Window,
)
from .clock import RealClock
from .scheduler import Scheduler


def _print_report(report, as_json: bool) -> int:
    if as_json:
        payload = report.summary()
        payload["groups"] = [r.as_dict() for r in report.results]
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        s = report.summary()
        print(f"演练结果: {'通过' if s['ok'] else '失败'}")
        print(f"  虚拟耗时: {s['elapsed_ns'] / NS_MS:.0f} ms")
        for key, value in s["counts"].items():
            print(f"  {key}: {value}")
        for host, b in s["budget"]["hosts"].items():
            scope = "预算内" if b["within_budget"] else "超出预算(已预期)" if b["expected_overrun"] else "超出预算"
            print(
                f"  [{host}] 暂停 {b['audited_pause_ns'] / NS_MS:.0f}ms / "
                f"预算 {b['limit_ns'] / NS_MS:.0f}ms — {scope}"
            )
        for group in report.results:
            members = ", ".join(f"{m.request_id}:{m.outcome.value}" for m in group.members)
            print(
                f"  组 {group.group_id} {group.host}/{group.kind.value} "
                f"{group.outcome.value} 暂停 {group.actual_pause_ns / NS_MS:.0f}ms [{members}]"
            )
        for violation in s["violations"]:
            print(f"  ! {violation}")
    return 0 if report.ok else 1


def _scenario(name: str):
    if name == "concurrent":
        return scenario_concurrent_incidents(), ()
    if name == "slow":
        return scenario_slow_timeout_cancel(), ()
    if name == "noncoop":
        return scenario_noncooperative_overrun(), ("batch-03",)
    raise SystemExit(f"未知演练: {name}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="diagcap", description=__doc__)
    parser.add_argument("scenario", choices=["concurrent", "slow", "noncoop", "probe"])
    parser.add_argument("--json", action="store_true", help="输出 JSON")
    parser.add_argument("--delay-ms", type=int, default=800, help="probe 场景每次采集延迟")
    parser.add_argument("--host", default="localhost", help="probe 场景的目标主机名")
    args = parser.parse_args(argv)

    if args.scenario != "probe":
        (config, collectors, actions), expected = _scenario(args.scenario)
        report = run_drill(
            config, collectors=collectors, actions=actions, expect_overrun_hosts=expected
        )
        return _print_report(report, args.json)

    # 真实时钟 + 真实 /proc 采集
    config = SchedulerConfig(
        global_concurrency=2,
        host_budget_ns=60_000 * NS_MS,
        kind_max_duration_ns={k: 5_000 * NS_MS for k in SnapshotKind},
        priority_max_duration_ns={
            Priority.P0: 10_000 * NS_MS,
            Priority.P1: 8_000 * NS_MS,
            Priority.P2: 6_000 * NS_MS,
            Priority.P3: 4_000 * NS_MS,
        },
    )
    scheduler = Scheduler(
        config,
        clock=RealClock(),
        collectors={
            k: MachineProbeCollector(delay_ns=args.delay_ms * NS_MS, name=f"probe-{k.value}")
            for k in SnapshotKind
        },
    )
    for i, kind in enumerate((SnapshotKind.THREADS, SnapshotKind.PROCESSES, SnapshotKind.DISK)):
        scheduler.submit(
            CaptureRequest(
                f"probe-{kind.value}",
                args.host,
                kind,
                Priority.P1,
                Window(0, 60_000 * NS_MS),
                0,
            )
        )
    scheduler.run_until_idle(max_wait_s=60)
    for result in scheduler.results:
        print(
            json.dumps(
                {
                    "host": result.host,
                    "kind": result.kind.value,
                    "outcome": result.outcome.value,
                    "pause_ms": result.actual_pause_ns / NS_MS,
                    "payload": result.artifact.payload if result.artifact else None,
                },
                ensure_ascii=False,
            )
        )
    print(json.dumps(scheduler.budget.snapshot(), indent=2))
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())