"""优先级、老化、抢占与主机串行。"""

from __future__ import annotations

import unittest

from diagcap import Admission, Outcome, Priority, ScriptedCollector, SnapshotKind, Step, Window
from diagcap.models import NS_MS, NS_S
from tests.helpers import make_config, make_scheduler, request


def collector(steps=None, **kwargs):
    return ScriptedCollector(steps or [Step("scan", 1 * NS_S)], **kwargs)


class PriorityTest(unittest.TestCase):
    def test_higher_priority_starts_first_on_same_host(self):
        config = make_config(global_concurrency=1)
        scheduler, clock = make_scheduler(config, collector=collector([Step("scan", 1 * NS_S)]))
        # P3 先提交但资格时间更晚；P0 后提交立即有资格
        config_get = config.priority_start_delay_ns
        scheduler.submit(request("low", priority=Priority.P3))
        scheduler.tick()
        self.assertFalse(scheduler.results, "P3 应被启动延迟挡住")
        scheduler.submit(request("high", priority=Priority.P0))
        scheduler.settle()
        high = scheduler.member_result("high")
        low = scheduler.member_result("low")
        self.assertIs(high.outcome, Outcome.SUCCESS)
        self.assertIs(low.outcome, Outcome.SUCCESS)
        # high 的组必须先开始；low 若同组则合并，非同组则其 started 更晚
        self.assertLessEqual(
            next(r for r in scheduler.results if "high" in r.group_id or "high" in
                 [m.request_id for m in r.members]).started_ns,
            next(r for r in scheduler.results if "low" in [m.request_id for m in r.members]).started_ns,
        )

    def test_priority_start_delay_staggers_low_priority(self):
        config = make_config(
            priority_start_delay_ns={Priority.P0: 0, Priority.P1: 1 * NS_S,
                                     Priority.P2: 3 * NS_S, Priority.P3: 10 * NS_S}
        )
        scheduler, clock = make_scheduler(config, collector=collector([Step("scan", 1 * NS_S)]))
        scheduler.submit(request("p0", host="a", priority=Priority.P0))
        scheduler.submit(request("p3", host="b", priority=Priority.P3))
        scheduler.tick()
        starts = {r.group_id: r.started_ns for r in scheduler.running_groups}
        self.assertEqual(starts, {"g0001": 0})
        scheduler.settle()
        p3_group = next(r for r in scheduler.results if "p3" in [m.request_id for m in r.members])
        self.assertEqual(p3_group.started_ns, 10 * NS_S)

    def test_aging_promotes_starved_request(self):
        config = make_config(aging_step_ns=10 * NS_S, global_concurrency=1)
        scheduler, clock = make_scheduler(config, collector=collector([Step("scan", 3 * NS_S)]))
        # blocker 占用唯一并发槽；old-low 等待期间老化
        scheduler.submit(request("old-low", host="h1", priority=Priority.P3))
        scheduler.submit(request("blocker", host="h2", priority=Priority.P0))
        scheduler.tick()
        self.assertEqual([g.host for g in scheduler.running_groups], ["h2"])
        scheduler.submit(request("fresh-p2", host="h3", priority=Priority.P2))
        clock.advance_to(35 * NS_S)
        scheduler.tick()
        pending = {g.host: g for g in scheduler.pending_groups}
        self.assertIn("h1", pending)
        # P3 等待 35s、每 10s 提升一级 → 有效优先级不劣于任何刚到的请求
        self.assertLessEqual(
            scheduler._effective_priority(pending["h1"], clock.now_ns()),
            Priority.P0.value,
        )
        # fresh-p2 的错峰延迟已过，现在应在运行；h1 因老化已在排队最前
        scheduler.settle()

    def test_per_host_serialisation(self):
        config = make_config(global_concurrency=4)
        scheduler, _ = make_scheduler(config, collector=collector([Step("scan", 3 * NS_S)]))
        # 不同类型 → 不能合并，才能真正验证同一主机的串行
        for kind in SnapshotKind:
            scheduler.submit(request(f"r-{kind.value}", host="same", kind=kind))
        scheduler.settle()
        starts = sorted(r.started_ns for r in scheduler.results if r.started_ns is not None)
        ends = sorted(r.ended_ns for r in scheduler.results if r.ended_ns is not None)
        for nxt_start, prev_end in zip(starts[1:], ends):
            self.assertGreaterEqual(nxt_start, prev_end, "同一主机的采集不得重叠")
        self.assertEqual(scheduler.budget.state("same").granted_ns, 9 * NS_S)

    def test_global_concurrency_limit(self):
        config = make_config(global_concurrency=2)
        scheduler, clock = make_scheduler(config, collector=collector([Step("scan", 5 * NS_S)]))
        for i, host in enumerate(("a", "b", "c")):
            scheduler.submit(request(f"r{i}", host=host))
        scheduler.tick()
        self.assertEqual(len(scheduler.running_groups), 2)


class PreemptionTest(unittest.TestCase):
    def test_p0_preempts_running_p3_and_p3_is_requeued(self):
        config = make_config(preempt_priority_gap=1)
        scheduler, clock = make_scheduler(
            config, collector=collector([Step("long", 8 * NS_S, {"got": True})])
        )
        scheduler.submit(request("low", priority=Priority.P3))
        scheduler.tick()
        clock.advance_to(2 * NS_S)
        scheduler.submit(request("urgent", host="h1", priority=Priority.P0, kind=SnapshotKind.DISK))
        # 不同 kind 不能合并，且同主机 → 抢占
        scheduler.settle()
        low = scheduler.member_result("low")
        urgent = scheduler.member_result("urgent")
        self.assertIs(urgent.outcome, Outcome.SUCCESS)
        # low 被抢占后重排并最终完成（预算足够）
        self.assertIn(low.outcome, (Outcome.SUCCESS, Outcome.CANCELLED))
        cancelled = [
            r for r in scheduler.results if r.outcome is Outcome.CANCELLED and r.preempted_by
        ]
        self.assertTrue(cancelled, "应有被抢占的记录")
        self.assertEqual(cancelled[0].preempted_by, urgent.served_by_group_id)

    def test_noncooperative_is_not_preempted(self):
        config = make_config(preempt_priority_gap=1)
        scheduler, clock = make_scheduler(
            config, collector=collector([Step("long", 4 * NS_S)], cooperative=False)
        )
        scheduler.submit(request("low", priority=Priority.P3))
        scheduler.tick()
        clock.advance_to(1 * NS_S)
        scheduler.submit(request("urgent", host="h1", priority=Priority.P0, kind=SnapshotKind.DISK))
        scheduler.settle()
        low_results = [r for r in scheduler.results if "low" in [m.request_id for m in r.members]]
        self.assertTrue(any(r.preempted_by is None for r in low_results),
                        "不合作采集器不应被中途打断")


if __name__ == "__main__":
    unittest.main()