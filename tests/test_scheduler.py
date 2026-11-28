"""采集调度核心行为：合并、去重、超时、取消、预算。"""

from __future__ import annotations

import unittest

from diagcap import (
    Admission,
    Outcome,
    Priority,
    ScriptedCollector,
    SnapshotKind,
    Step,
    Window,
)
from diagcap.models import NS_MS, NS_S
from tests.helpers import make_config, make_scheduler, request


def collector(steps=None, **kwargs):
    return ScriptedCollector(steps or [Step("scan", 1 * NS_S, {"threads": 7})], **kwargs)


class MergeTest(unittest.TestCase):
    def test_two_incidents_share_one_physical_capture(self):
        scheduler, clock = make_scheduler(collector=collector([Step("scan", 3 * NS_S)]))
        a = request("A", priority=Priority.P0, window=Window(0, 10 * NS_S))
        b = request("B", priority=Priority.P1, window=Window(20 * NS_S, 40 * NS_S), at_ns=1 * NS_S)
        self.assertIs(scheduler.submit(a), Admission.ACCEPTED)
        self.assertIs(scheduler.submit(b), Admission.MERGED)
        scheduler.settle()

        self.assertEqual(len(scheduler.results), 1, "只应发生一次物理采集")
        result = scheduler.results[0]
        self.assertEqual(result.actual_pause_ns, 3 * NS_S)
        self.assertEqual(len(result.members), 2)

        # 两个请求各自保留自己的时间窗口，互不覆盖
        by_id = {m.request_id: m for m in result.members}
        self.assertEqual(by_id["A"].window, a.window)
        self.assertEqual(by_id["B"].window, b.window)
        self.assertNotEqual(by_id["A"].window, by_id["B"].window)

        # 归属按成员各自计算：A 在同一窗口内，B 的窗口晚于快照
        self.assertEqual(by_id["A"].attribution["direction"], "within")
        self.assertEqual(by_id["A"].attribution["overlap_ns"], 3 * NS_S)
        self.assertEqual(by_id["B"].attribution["direction"], "capture_before_window")
        self.assertEqual(by_id["B"].attribution["staleness_ns"], 20 * NS_S - 3 * NS_S)

    def test_merge_across_kinds_does_not_happen(self):
        scheduler, _ = make_scheduler(collector=collector())
        a = request("A", kind=SnapshotKind.THREADS)
        b = request("B", kind=SnapshotKind.DISK)
        self.assertIs(scheduler.submit(a), Admission.ACCEPTED)
        self.assertIs(scheduler.submit(b), Admission.ACCEPTED)
        scheduler.settle()
        self.assertEqual(len(scheduler.results), 2)

    def test_merge_across_hosts_does_not_happen(self):
        scheduler, _ = make_scheduler(collector=collector())
        a = request("A", host="h1")
        b = request("B", host="h2")
        self.assertIs(scheduler.submit(a), Admission.ACCEPTED)
        self.assertIs(scheduler.submit(b), Admission.ACCEPTED)
        scheduler.settle()
        self.assertEqual(len(scheduler.results), 2)

    def test_late_join_after_grace_builds_new_group(self):
        config = make_config(join_grace_ns=1 * NS_S)
        scheduler, clock = make_scheduler(config, collector=collector([Step("scan", 6 * NS_S)]))
        scheduler.submit(request("A", priority=Priority.P0))
        scheduler.tick()
        clock.advance_to(5 * NS_S)
        b = request("B", priority=Priority.P3, window=Window(30 * NS_S, 60 * NS_S), at_ns=5 * NS_S)
        self.assertIs(scheduler.submit(b), Admission.ACCEPTED, "超出 join grace 应新建组")
        scheduler.settle()
        self.assertIs(scheduler.member_result("B").outcome, Outcome.SUCCESS)
        self.assertNotEqual(
            scheduler.member_result("A").served_by_group_id,
            scheduler.member_result("B").served_by_group_id,
            "超窗口的请求应使用自己的采集组",
        )


class DedupeTest(unittest.TestCase):
    def test_same_incident_within_suppression_is_not_recaptured(self):
        scheduler, clock = make_scheduler(collector=collector([Step("scan", 1 * NS_S)]))
        first = request("A", dedupe_key="fp-1", source=__import__("diagcap").Source.ALERT)
        scheduler.submit(first)
        scheduler.settle()
        second = request("A2", dedupe_key="fp-1", source=__import__("diagcap").Source.ALERT)
        self.assertIs(scheduler.submit(second), Admission.DUPLICATE)
        self.assertEqual(len(scheduler.results), 1, "重复请求不应再暂停服务")
        mr = scheduler.member_result("A2")
        self.assertIs(mr.outcome, Outcome.DUPLICATE)
        self.assertEqual(mr.served_by_group_id, scheduler.results[0].group_id)
        # 仍然为它计算了自己的窗口归属
        self.assertIn("overlap_ns", mr.attribution)

    def test_retry_after_failure_is_not_suppressed(self):
        scheduler, clock = make_scheduler(collector=collector([Step("scan", 1 * NS_S, fail=True)]))
        scheduler.submit(request("A", dedupe_key="fp-2"))
        scheduler.settle()
        self.assertIs(scheduler.results[0].outcome, Outcome.FAILED)
        self.assertIs(scheduler.submit(request("A2", dedupe_key="fp-2")), Admission.ACCEPTED)

    def test_after_suppression_window_recaptures(self):
        config = make_config(duplicate_suppression_ns=5 * NS_S)
        scheduler, clock = make_scheduler(config, collector=collector([Step("scan", 1 * NS_S)]))
        scheduler.submit(request("A", dedupe_key="fp-3"))
        scheduler.settle()
        clock.advance_to(20 * NS_S)
        self.assertIs(scheduler.submit(request("A2", dedupe_key="fp-3")), Admission.ACCEPTED)


class TimeoutCancelTest(unittest.TestCase):
    def test_timeout_keeps_partial_info_and_charges_actual_pause(self):
        config = make_config(priority_max_duration_ns={p: 3 * NS_S for p in Priority})
        scheduler, _ = make_scheduler(
            config, collector=collector([Step("top", 1 * NS_S, {"threads": 99}), Step("stacks", 9 * NS_S)])
        )
        scheduler.submit(request("A", priority=Priority.P1))
        scheduler.settle()
        result = scheduler.results[-1]
        self.assertIs(result.outcome, Outcome.TIMEOUT)
        self.assertEqual(result.actual_pause_ns, 3 * NS_S)
        self.assertFalse(result.artifact.complete)
        self.assertIn("top", result.artifact.payload, "超时后应保留已采到的部分信息")
        self.assertEqual(result.artifact.payload["top"], {"threads": 99})
        self.assertLessEqual(result.actual_pause_ns, 3 * NS_S)
        self.assertEqual(result.overrun_ns, 0)
        self.assertFalse(scheduler.budget.state("h1").frozen)

    def test_cancel_stops_early_and_keeps_partial_info(self):
        scheduler, clock = make_scheduler(collector=collector([Step("scan", 10 * NS_S, {"threads": 5})]))
        scheduler.submit(request("A", priority=Priority.P1))
        scheduler.tick()
        clock.at(2 * NS_S, lambda: scheduler.cancel("A", "服务已恢复"))
        scheduler.settle()
        result = scheduler.results[-1]
        self.assertIs(result.outcome, Outcome.CANCELLED)
        self.assertEqual(result.actual_pause_ns, 2 * NS_S, "取消应立即停止暂停服务")
        self.assertIn("scan", result.artifact.payload)
        self.assertTrue(result.members[0].cancelled)
        self.assertEqual(result.members[0].reason, "服务已恢复")

    def test_cancel_pending_group_never_pauses(self):
        config = make_config(global_concurrency=1)
        scheduler, clock = make_scheduler(config, collector=collector([Step("scan", 5 * NS_S)]))
        scheduler.submit(request("A", host="h1", priority=Priority.P0))
        scheduler.submit(request("B", host="h2", priority=Priority.P3))
        scheduler.cancel("B", "误报")
        scheduler.settle()
        self.assertIs(scheduler.member_result("B").outcome, Outcome.CANCELLED)
        self.assertEqual(scheduler.budget.state("h2").granted_ns, 0)
        self.assertEqual(scheduler.budget.state("h2").reserved_ns, 0)
        for result in scheduler.results:
            if "B" in [m.request_id for m in result.members]:
                self.assertEqual(result.actual_pause_ns, 0, "取消的待执行组不得产生暂停")
                self.assertIs(result.started_ns, None)

    def test_cancel_only_one_member_keeps_capture_running(self):
        scheduler, clock = make_scheduler(collector=collector([Step("scan", 4 * NS_S)]))
        scheduler.submit(request("A", window=Window(0, 10 * NS_S)))
        scheduler.submit(request("B", window=Window(20 * NS_S, 30 * NS_S)))
        scheduler.cancel("A", "只撤 A")
        scheduler.settle()
        self.assertIs(scheduler.member_result("A").outcome, Outcome.CANCELLED)
        self.assertIs(scheduler.member_result("B").outcome, Outcome.SUCCESS)
        self.assertEqual(scheduler.budget.state("h1").granted_ns, 4 * NS_S)


class MidFlightTest(unittest.TestCase):
    def test_submit_during_pause_is_processed_at_submit_time(self):
        """暂停途中提交的新请求必须在提交时刻被处理，而不是等时钟走到暂停结束。"""
        from diagcap.models import NS_MS as _MS

        config = make_config(global_concurrency=2)
        scheduler, clock = make_scheduler(config, collector=collector([Step("scan", 6 * NS_S)]))
        scheduler.submit(request("A", host="h1", priority=Priority.P0))
        scheduler.tick()
        self.assertEqual(scheduler.running_groups[0].started_ns, 0)
        submitted_at = []
        clock.at(2 * NS_S, lambda: submitted_at.append((clock.now_ns(), scheduler.submit(
            request("B", host="h2", priority=Priority.P0)
        ))))
        scheduler.settle()
        self.assertEqual(submitted_at[0][0], 2 * NS_S)
        self.assertIs(scheduler.member_result("B").outcome, Outcome.SUCCESS)
        b_result = next(r for r in scheduler.results if "B" in [m.request_id for m in r.members])
        # B 在提交时刻（2s）就绪并启动，而不是等 A 在 6s 结束后
        self.assertEqual(b_result.started_ns, 2 * NS_S)


class AccountingInvariantTest(unittest.TestCase):
    def test_every_request_has_exactly_one_group_record(self):
        """任何被受理的请求，都必须恰好出现在一条 CaptureResult 里（含被拒的）。"""
        config = make_config(
            host_budget_ns=10 * NS_S,
            priority_max_duration_ns={p: 10 * NS_S for p in Priority},
            kind_max_duration_ns={k: 10 * NS_S for k in SnapshotKind},
        )
        scheduler, clock = make_scheduler(config, collector=collector([Step("scan", 10 * NS_S)]))
        scheduler.submit(request("first", host="h1", kind=SnapshotKind.THREADS))
        # 同一主机、不同类型 → 不合并；预算已被 first 吃光 → 第二组应在开始前被拒
        scheduler.submit(request("second", host="h1", kind=SnapshotKind.DISK))
        scheduler.settle()

        self.assertIs(scheduler.member_result("second").outcome, Outcome.REJECTED)
        referenced = [m.request_id for r in scheduler.results for m in r.members]
        self.assertIn("second", referenced, "被拒的请求也必须有对应的组记录")
        self.assertEqual(sorted(referenced), ["first", "second"])

    def test_rejected_group_has_no_pause(self):
        config = make_config(host_budget_ns=5 * NS_S)
        scheduler, clock = make_scheduler(config, collector=collector([Step("scan", 5 * NS_S)]))
        scheduler.submit(request("a", host="h1", kind=SnapshotKind.THREADS))
        scheduler.submit(request("b", host="h1", kind=SnapshotKind.DISK))
        scheduler.settle()
        for result in scheduler.results:
            if result.outcome is Outcome.REJECTED:
                self.assertEqual(result.actual_pause_ns, 0)
                self.assertIsNone(result.started_ns)


class BudgetTest(unittest.TestCase):
    def test_noncooperative_collector_overruns_and_freezes(self):
        config = make_config(
            host_budget_ns=10 * NS_S,
            priority_max_duration_ns={p: 3 * NS_S for p in Priority},
            kind_max_duration_ns={k: 3 * NS_S for k in SnapshotKind},
        )
        scheduler, _ = make_scheduler(
            config, collector=collector([Step("disk", 15 * NS_S)], cooperative=False)
        )
        scheduler.submit(request("A", priority=Priority.P0))
        scheduler.settle()
        result = scheduler.results[-1]
        self.assertIs(result.outcome, Outcome.TIMEOUT)
        self.assertEqual(result.actual_pause_ns, 15 * NS_S, "不合作采集器必须记录真实暂停")
        self.assertEqual(result.overrun_ns, 5 * NS_S)
        self.assertTrue(scheduler.budget.state("h1").frozen)
        self.assertIs(scheduler.submit(request("B")), Admission.REJECTED)
        self.assertIs(scheduler.member_result("B").outcome, Outcome.REJECTED)

    def test_concurrent_approvals_cannot_overdraw_host(self):
        config = make_config(
            host_budget_ns=12 * NS_S,
            global_concurrency=4,
            priority_max_duration_ns={p: 10 * NS_S for p in Priority},
            kind_max_duration_ns={k: 10 * NS_S for k in SnapshotKind},
            min_useful_duration_ns=200 * NS_MS,
        )
        scheduler, _ = make_scheduler(config, collector=collector([Step("scan", 1 * NS_S)]))
        # 同一主机、不同类型 → 不能合并，会各自申请预算
        for i, kind in enumerate(SnapshotKind):
            scheduler.submit(request(f"R{i}", kind=kind))
        # 同一主机串行执行，每轮都会释放预留；关键是不超过总额
        scheduler.settle()
        state = scheduler.budget.state("h1")
        self.assertLessEqual(state.granted_ns, state.limit_ns)
        self.assertFalse(state.frozen)

    def test_budget_is_per_host(self):
        scheduler, _ = make_scheduler(
            make_config(host_budget_ns=5 * NS_S), collector=collector([Step("scan", 3 * NS_S)])
        )
        scheduler.submit(request("A", host="h1"))
        scheduler.submit(request("B", host="h2"))
        scheduler.settle()
        self.assertEqual(scheduler.budget.state("h1").granted_ns, 3 * NS_S)
        self.assertEqual(scheduler.budget.state("h2").granted_ns, 3 * NS_S)

    def test_zero_budget_rejects_at_start(self):
        scheduler, _ = make_scheduler(make_config(host_budget_ns=0), collector=collector())
        # 准入时不占用预算，因此先被接受；执行前因不足最小采集片而被拒
        self.assertIs(scheduler.submit(request("A")), Admission.ACCEPTED)
        scheduler.settle()
        self.assertIs(scheduler.member_result("A").outcome, Outcome.REJECTED)
        self.assertEqual(scheduler.budget.state("h1").reserved_ns, 0)
        self.assertEqual(scheduler.budget.state("h1").granted_ns, 0)


if __name__ == "__main__":
    unittest.main()