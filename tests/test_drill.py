"""演练报告与预算审计：每台机器累计暂停必须可核对、不超预算。"""

from __future__ import annotations

import unittest

from diagcap import (
    Outcome,
    Priority,
    ScriptedCollector,
    SnapshotKind,
    Step,
    Window,
    audit_budget,
    run_drill,
    scenario_concurrent_incidents,
    scenario_noncooperative_overrun,
    scenario_slow_timeout_cancel,
)
from diagcap.drill import PlannedAction
from diagcap.models import NS_MS, NS_S
from tests.helpers import make_config, make_scheduler, request


class DrillTest(unittest.TestCase):
    def test_concurrent_incidents_report_ok_and_merge(self):
        config, collectors, actions = scenario_concurrent_incidents()
        report = run_drill(config, collectors=collectors, actions=actions)
        self.assertTrue(report.ok, report.violations)
        self.assertEqual(report.merged_groups, 1)
        self.assertEqual(len(report.results), 1)
        host = report.budget_audit["hosts"]["db-01"]
        self.assertTrue(host["within_budget"])
        self.assertEqual(host["audited_pause_ns"], host["ledger_granted_ns"])
        # 每个成员都保留自己的窗口
        windows = [(m.request_id, m.window) for m in report.results[0].members]
        self.assertNotEqual(windows[0][1], windows[1][1])

    def test_slow_timeout_keeps_partial_and_stays_within_budget(self):
        config, collectors, actions = scenario_slow_timeout_cancel()
        report = run_drill(config, collectors=collectors, actions=actions)
        self.assertTrue(report.ok, report.violations)
        self.assertEqual(report.timeouts, 1)
        self.assertEqual(report.artifacts_kept, 1)
        host = report.budget_audit["hosts"]["api-07"]
        self.assertTrue(host["within_budget"])
        self.assertLessEqual(host["audited_pause_ns"], host["limit_ns"])

    def test_expected_overrun_is_not_a_violation(self):
        config, collectors, actions = scenario_noncooperative_overrun()
        report = run_drill(
            config, collectors=collectors, actions=actions, expect_overrun_hosts={"batch-03"}
        )
        self.assertTrue(report.ok, report.violations)
        host = report.budget_audit["hosts"]["batch-03"]
        self.assertFalse(host["within_budget"])
        self.assertTrue(host["expected_overrun"])
        self.assertGreater(host["overrun_ns"], 0)
        self.assertEqual(report.rejected_requests, 1)

    def test_unexpected_overrun_is_a_violation(self):
        config, collectors, actions = scenario_noncooperative_overrun()
        report = run_drill(config, collectors=collectors, actions=actions)  # 不声明预期
        self.assertFalse(report.ok)
        self.assertTrue(any("超出预算" in v for v in report.violations))

    def test_audit_detects_ledger_tampering(self):
        config, collectors, actions = scenario_concurrent_incidents()
        report = run_drill(config, collectors=collectors, actions=actions)
        # 模拟台账被写坏：账目与流水不一致必须被发现
        ledger = report.scheduler.budget
        ledger.state("db-01").granted_ns += 5 * NS_S
        audit = audit_budget(ledger, config)
        self.assertTrue(any("不一致" in v for v in audit["violations"]))

    def test_cancel_action_in_drill(self):
        config = make_config()
        collectors = {
            k: ScriptedCollector([Step("scan", 10 * NS_S, {"threads": 3})]) for k in SnapshotKind
        }
        actions = [
            PlannedAction(
                0,
                "submit",
                request=request("A", priority=Priority.P1),
            ),
            PlannedAction(2 * NS_S, "cancel", request_id="A", reason="已恢复"),
        ]
        report = run_drill(config, collectors=collectors, actions=actions)
        self.assertTrue(report.ok)
        self.assertEqual(report.cancellations, 1)
        self.assertEqual(report.results[-1].actual_pause_ns, 2 * NS_S)
        self.assertIn("scan", report.results[-1].artifact.payload)

    def test_all_hosts_within_budget_under_mixed_load(self):
        config = make_config(host_budget_ns=20 * NS_S, global_concurrency=2)
        collectors = {
            k: ScriptedCollector([Step("scan", 3 * NS_S)]) for k in SnapshotKind
        }
        actions = []
        for i in range(12):
            actions.append(
                PlannedAction(
                    i * 1 * NS_S,
                    "submit",
                    request=request(
                        f"r{i}",
                        host=f"host-{i % 3}",
                        kind=list(SnapshotKind)[i % 3],
                        priority=list(Priority)[i % 4],
                        window=Window(0, 60 * NS_S),
                        at_ns=i * NS_S,
                    ),
                )
            )
        report = run_drill(config, collectors=collectors, actions=actions)
        self.assertTrue(report.ok, report.violations)
        for host, data in report.budget_audit["hosts"].items():
            self.assertTrue(data["within_budget"], host)
            self.assertLessEqual(data["audited_pause_ns"], data["limit_ns"])


class ReportSerialisationTest(unittest.TestCase):
    def test_result_as_dict_roundtrips_windows(self):
        scheduler, _ = make_scheduler(
            collector=ScriptedCollector([Step("scan", 1 * NS_S)])
        )
        scheduler.submit(request("A", window=Window(5 * NS_S, 25 * NS_S)))
        scheduler.settle()
        data = scheduler.results[0].as_dict()
        self.assertEqual(data["members"][0]["window"]["start_ns"], 5 * NS_S)
        self.assertEqual(data["members"][0]["window"]["end_ns"], 25 * NS_S)
        self.assertEqual(data["pause_interval_ns"], [0, 1 * NS_S])


if __name__ == "__main__":
    unittest.main()