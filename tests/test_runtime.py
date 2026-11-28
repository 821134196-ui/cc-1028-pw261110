"""真实时钟路径、并发提交、CLI 与模型边界。"""

from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
import unittest

from diagcap import (
    Admission,
    CaptureCancelled,
    CaptureContext,
    CaptureRequest,
    CaptureResult,
    Fail,
    LocalCollector,
    Outcome,
    Priority,
    Pause,
    Record,
    RealClock,
    Scheduler,
    SchedulerConfig,
    SnapshotKind,
    Source,
    Window,
)
from diagcap.models import NS_MS, NS_S
from tests.helpers import make_config, request


class RealClockTest(unittest.TestCase):
    def test_scheduler_thread_runs_capture(self):
        from diagcap import SchedulerThread

        config = make_config(
            host_budget_ns=10 * NS_S,
            priority_max_duration_ns={p: 2 * NS_S for p in Priority},
            kind_max_duration_ns={k: 2 * NS_S for k in SnapshotKind},
        )
        clock = RealClock(tick_ns=1 * NS_MS)

        def slow(ctx: CaptureContext):
            yield Record("start", {"alive": True})
            yield Pause(30 * NS_MS, label="short")
            return ctx.finish({"done": True})

        scheduler = Scheduler(config, clock=clock, collectors=LocalCollector(slow))
        scheduler.submit(request("A", host="real-1"))
        with SchedulerThread(scheduler, interval_ns=1 * NS_MS):
            results = scheduler.run_until_idle(max_wait_s=5)
        self.assertEqual(len(results), 1)
        self.assertIs(results[0].outcome, Outcome.SUCCESS)
        self.assertTrue(results[0].artifact.payload.get("done"))
        self.assertGreater(results[0].actual_pause_ns, 0)
        self.assertLessEqual(results[0].actual_pause_ns, 2 * NS_S)

    def test_real_clock_timeout(self):
        from diagcap import SchedulerThread

        config = make_config(
            priority_max_duration_ns={p: 40 * NS_MS for p in Priority},
            kind_max_duration_ns={k: 40 * NS_MS for k in SnapshotKind},
        )

        def very_slow(ctx: CaptureContext):
            yield Record("partial", {"value": 1})
            yield Pause(5 * NS_S, label="too-long")
            return ctx.finish()

        scheduler = Scheduler(config, clock=RealClock(), collectors=LocalCollector(very_slow))
        scheduler.submit(request("A", host="real-2"))
        with SchedulerThread(scheduler, interval_ns=1 * NS_MS):
            results = scheduler.run_until_idle(max_wait_s=5)
        result = results[0]
        self.assertIs(result.outcome, Outcome.TIMEOUT)
        self.assertLessEqual(result.actual_pause_ns, 40 * NS_MS + 10 * NS_MS, "超时应不晚于上限+一个 tick")
        self.assertFalse(result.artifact.complete)
        self.assertIn("partial", result.artifact.payload)

    def test_machine_probe_reads_proc(self):
        from diagcap import MachineProbeCollector

        config = make_config(host_budget_ns=10 * NS_S)
        scheduler = Scheduler(
            config,
            clock=RealClock(),
            collectors={
                k: MachineProbeCollector(delay_ns=0) for k in SnapshotKind
            },
        )
        for kind in SnapshotKind:
            scheduler.submit(request(f"p-{kind.value}", host="local", kind=kind))
        scheduler.run_until_idle(max_wait_s=10)
        self.assertEqual(len(scheduler.results), 3)
        for result in scheduler.results:
            self.assertIs(result.outcome, Outcome.SUCCESS, result.notes)
            self.assertTrue(result.artifact.payload, result.kind)


class ConcurrencyTest(unittest.TestCase):
    def test_multithreaded_submissions_are_consistent(self):
        from diagcap import ScriptedCollector, Step

        config = make_config(host_budget_ns=600 * NS_S, global_concurrency=4)
        scheduler = Scheduler(
            config,
            clock=RealClock(),
            collectors=ScriptedCollector([Step("scan", 2 * NS_MS)]),
        )
        admissions = []
        lock = threading.Lock()

        def submit(i):
            admission = scheduler.submit(
                request(f"r{i}", host=f"h{i % 5}", kind=list(SnapshotKind)[i % 3])
            )
            with lock:
                admissions.append(admission)

        threads = [threading.Thread(target=submit, args=(i,)) for i in range(40)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        scheduler.run_until_idle(max_wait_s=15)
        self.assertEqual(len(admissions), 40)
        self.assertEqual(len(scheduler.member_results), 40)
        state = scheduler.budget.snapshot()
        for host, data in state.items():
            self.assertLessEqual(data["granted_ns"], data["limit_ns"], host)
            self.assertFalse(data["frozen"], host)

    def test_duplicate_request_id_rejected(self):
        from diagcap import ScriptedCollector, Step

        scheduler = Scheduler(
            make_config(), clock=RealClock(), collectors=ScriptedCollector([Step("s", 1 * NS_MS)])
        )
        scheduler.submit(request("same"))
        with self.assertRaises(Exception):
            scheduler.submit(request("same"))


class CancelledCollectorTest(unittest.TestCase):
    def test_collector_can_raise_cancelled_with_partial(self):
        from diagcap import ScriptedCollector, Step, VirtualClock

        def collector(ctx: CaptureContext):
            yield Record("kept", {"n": 1})
            raise CaptureCancelled("主动中止", ctx.finish({"partial": True}, complete=False))

        clock = VirtualClock(0)
        scheduler = Scheduler(make_config(), clock=clock, collectors=LocalCollector(collector))
        scheduler.submit(request("A"))
        scheduler.settle()
        result = scheduler.results[-1]
        self.assertIs(result.outcome, Outcome.CANCELLED)
        self.assertEqual(result.artifact.payload["kept"], {"n": 1})

    def test_collector_crash_does_not_break_scheduler(self):
        from diagcap import VirtualClock

        def bad(ctx: CaptureContext):
            yield Record("before", {"ok": True})
            raise RuntimeError("boom")

        def good(ctx: CaptureContext):
            yield Record("ok", {"ok": True})
            return ctx.finish()

        scheduler = Scheduler(
            make_config(),
            clock=VirtualClock(0),
            collectors={
                SnapshotKind.THREADS: LocalCollector(bad),
                SnapshotKind.PROCESSES: LocalCollector(good),
                SnapshotKind.DISK: LocalCollector(good),
            },
        )
        scheduler.submit(request("A", host="h1", kind=SnapshotKind.THREADS))
        scheduler.submit(request("B", host="h2", kind=SnapshotKind.PROCESSES))
        scheduler.settle()
        self.assertEqual(len(scheduler.results), 2)
        self.assertIs(scheduler.member_result("A").outcome, Outcome.FAILED)
        self.assertIs(scheduler.member_result("B").outcome, Outcome.SUCCESS)


class CliTest(unittest.TestCase):
    def _run(self, scenario: str, expect_code: int = 0):
        proc = subprocess.run(
            [sys.executable, "-m", "diagcap", scenario],
            cwd=__file__.rsplit("/tests/", 1)[0],
            capture_output=True,
            text=True,
            timeout=60,
        )
        self.assertEqual(proc.returncode, expect_code, proc.stdout + proc.stderr)
        return proc

    def test_concurrent_cli(self):
        out = self._run("concurrent").stdout
        self.assertIn("通过", out)
        self.assertIn("预算内", out)

    def test_noncoop_cli_marks_expected_overrun(self):
        out = self._run("noncoop").stdout
        self.assertIn("超出预算(已预期)", out)

    def test_json_output_is_valid(self):
        proc = subprocess.run(
            [sys.executable, "-m", "diagcap", "slow", "--json"],
            cwd=__file__.rsplit("/tests/", 1)[0],
            capture_output=True,
            text=True,
            timeout=60,
        )
        payload = json.loads(proc.stdout)
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["counts"]["timeouts"], 1)


class ModelTest(unittest.TestCase):
    def test_window_validation(self):
        with self.assertRaises(ValueError):
            Window(10, 5)

    def test_attribution_directions(self):
        from diagcap import window_attribution

        w = Window(10 * NS_S, 20 * NS_S)
        self.assertEqual(window_attribution(w, (12 * NS_S, 22 * NS_S), NS_S)["direction"], "within")
        # 窗口 [10s,20s)
        self.assertEqual(
            window_attribution(w, (0, 5 * NS_S), NS_S)["direction"], "capture_before_window"
        )
        self.assertEqual(
            window_attribution(w, (30 * NS_S, 40 * NS_S), NS_S)["direction"],
            "capture_after_window",
        )
        far = window_attribution(w, (30 * NS_S, 40 * NS_S), 1 * NS_S)
        self.assertFalse(far["relevant"])

    def test_config_validation(self):
        with self.assertRaises(ValueError):
            SchedulerConfig(global_concurrency=0)
        with self.assertRaises(ValueError):
            SchedulerConfig(priority_max_duration_ns={Priority.P0: 1})


if __name__ == "__main__":
    unittest.main()