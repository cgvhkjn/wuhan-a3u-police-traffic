"""门禁本身的独立回归，不连接硬件或远端。"""

import json
import sys
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from .contract_gate import CheckResult, GateReport
from .contract_gate import checks_adapters as adapters
from .contract_gate.checks_perception_config import _strict_cli_error


class GateTests(unittest.TestCase):
    def test_only_complete_green_report_passes(self):
        rows = [CheckResult(f"C{i:02d}", "P0", "", (), "", True, "") for i in range(1, 15)]
        self.assertTrue(GateReport("test", 0, rows).passed)
        for invalid in (
            [],
            rows[1:],
            rows[1:] + [rows[1]],
            rows + [rows[0]],
            [replace(rows[0], passed=False), *rows[1:]],
        ):
            with self.subTest(ids=[r.check_id for r in invalid]):
                self.assertFalse(GateReport("test", 0, invalid).passed)

    def test_precall_recheck_is_not_mid_dispatch(self):
        problems = adapters._dispatch_order_issues(["读灯", "读灯", "动作", "音频"])
        self.assertEqual(len(problems), 1)
        self.assertIn("单步读灯", problems[0])

    def test_order_and_missing_calls(self):
        self.assertFalse(adapters._dispatch_order_issues(["读灯", "动作", "音频"]))
        for events in (["动作", "音频"], ["读灯", "音频", "动作"], ["读灯", "动作"]):
            self.assertTrue(adapters._dispatch_order_issues(events))
        issues = adapters._dispatch_order_issues(["读灯", "动作", "读灯", "音频"])
        self.assertTrue(any("之间" in e for e in issues))

    def _navigation(self, *, recovery=True, send=True, audit=True):
        orch = Mock()
        orch.scene.value = "FAULT"

        def recent(*, limit, category):
            if category == "recovery_blocked":
                return [{"summary": "模拟拒绝恢复"}]
            self.assertEqual(category, "unknown_nav_cleared")
            return [{"result": "CLEARED"}] if audit else []

        orch._audit.query_recent.side_effect = recent
        stages = []

        def build(root, db, rpc):
            def dispatch(**kw):
                target = kw["target_id"]
                stages.append(target)
                if target == 201 or send:
                    rpc("POST", "PlanningNaviToGoal", {"target_id": target}, 1)
                return (False, "") if target == 201 else (True, "9001")

            orch.dispatch_patrol_waypoint.side_effect = dispatch
            orch.stop_current_execution.side_effect = lambda **kw: stages.append("stop")
            orch.acknowledge_unknown_nav_cleared.side_effect = lambda **kw: stages.append("ack")
            orch.confirm_recovery.side_effect = lambda **kw: stages.append("recover") or recovery
            return orch

        with (
            patch.dict(sys.modules, {"adapters": SimpleNamespace(RpcResponse=Mock())}),
            patch.object(adapters, "_make_fake_hardware_orch", build),
        ):
            report = adapters._check_c08_real_nav_unknown_submission_recovery(Path("."))
        return report, stages

    def test_navigation_order(self):
        report, stages = self._navigation()
        self.assertTrue(report.passed)
        self.assertEqual(stages, [201, "stop", "ack", "recover", 202])

    def test_no_reissue_if_unconfirmed(self):
        report, stages = self._navigation(recovery=False)
        self.assertFalse(report.passed)
        self.assertNotIn(202, stages)
        self.assertIn("二次派发=未执行", report.detail)
        report, stages = self._navigation(audit=False)
        self.assertFalse(report.passed)
        self.assertNotIn("recover", stages)

    def test_false_receipt_does_not_replace_second_rpc(self):
        report, _ = self._navigation(send=False)
        self.assertFalse(report.passed)

    def test_cli_must_verify_strict_site_and_artifact(self):
        root = Path(".")
        kb = root / "kb.yaml"
        good = {
            "status": "PASS",
            "strict_production": True,
            "site_id": "A",
            "resolved_kb_path": str(kb),
            "approved_kb_docs_count": 1,
        }

        def check(**overrides):
            def main(argv):
                self.assertIn("--strict-production", argv)
                print(json.dumps({**good, **overrides}))
                return 0

            with patch.dict(
                sys.modules, {"orchestrator": SimpleNamespace(cli=SimpleNamespace(main=main))}
            ):
                return _strict_cli_error(root, root / "site.yaml", kb, "A")

        self.assertEqual(check(), "")
        for kwargs in (
            {"strict_production": False},
            {"site_id": "B"},
            {"resolved_kb_path": "other.yaml"},
            {"approved_kb_docs_count": 0},
            {"status": "FAIL"},
        ):
            self.assertTrue(check(**kwargs))
