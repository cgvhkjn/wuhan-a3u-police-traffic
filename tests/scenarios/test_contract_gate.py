"""门禁本身的独立回归，不连接硬件或远端。"""

import io
import json
import sys
import tarfile
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from . import check_cross_team_contracts as cli
from .contract_gate import CheckResult, GateReport, snapshot
from .contract_gate import checks_adapters as adapters
from .contract_gate import checks_hall_dashboard as dashboard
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

    def test_recovery_denial_requires_explicit_negative_response(self):
        for status, value, expected in (
            (200, False, True),
            (200, 0, False),
            (200, True, False),
            (200, None, False),
            (401, None, True),
            (409, None, True),
            (422, None, True),
            (404, None, False),
            (500, None, False),
        ):
            with self.subTest(status=status, value=value):
                response = Mock(status_code=status)
                response.json.return_value = {"recovered": value}
                self.assertIs(dashboard._recovery_denied(response), expected)

    def test_recovery_requires_single_authenticated_current_event(self):
        confirm = Mock()
        valid = {"event_id": "current", "operator_id": "staff_01", "now_ms": 100}
        for bad in (
            {"event_id": None},
            {"event_id": "old"},
            {"operator_id": "dashboard_operator"},
            {"now_ms": True},
        ):
            with self.subTest(bad=bad):
                confirm.reset_mock()
                confirm(**{**valid, **bad})
                self.assertFalse(dashboard._forwarded_once(confirm, "current", "staff_01"))
        confirm.reset_mock()
        confirm(**valid)
        self.assertTrue(dashboard._forwarded_once(confirm, "current", "staff_01"))
        confirm(**valid)
        self.assertFalse(dashboard._forwarded_once(confirm, "current", "staff_01"))

    def test_interruption_requires_real_preflight_and_silence(self):
        decision = SimpleNamespace(
            executed=False, receipt=SimpleNamespace(audio_accepted=False, motion_accepted=False)
        )

        def check(events):
            return adapters._interruption_ok("预检后", events, decision, "", [])

        self.assertTrue(check(["读灯", "预检后", "读灯"]))
        for events in (["读灯"], ["预检后", "动作"], ["预检后", "在线语音"], ["预检后", "音频"]):
            with self.subTest(events=events):
                self.assertFalse(check(events))

    def test_interruption_requires_actual_same_motion_compensation(self):
        receipt = SimpleNamespace(
            audio_accepted=False, motion_accepted=True, motion_id="m", compensation_reset_ok=True
        )
        decision = SimpleNamespace(executed=False, receipt=receipt)

        def check(resets, extra=()):
            return adapters._interruption_ok(
                "动作后", ["读灯", "动作", "动作后", *extra, "复位"], decision, "m", resets
            )

        ok = [("m", True)]
        self.assertTrue(check(ok))
        for resets in ([], [("other", True)], [("m", 1)], ok + ok):
            with self.subTest(resets=resets):
                self.assertFalse(check(resets))
        self.assertFalse(check(ok, ["音频"]))
        receipt.compensation_reset_ok = False
        self.assertFalse(check(ok))

    def _estop(self, defect="", reject=False):
        rpc = adapters._GateRPC()
        orch = Mock()
        orch.scene.value = "ESTOP"
        orch.control_owner.value = "HUMAN"
        orch.config.site_id = "site"
        orch.pending_recovery_event_id = "event"
        rpc.commands.append(True)
        rpc.hds.append(rpc.now)
        safety = orch._safety
        safety.get_emergency_state.return_value.is_triggered = True
        orch._audit.query_recent.return_value = []

        def release():
            if False in rpc.commands and defect != "duplicate":
                return False
            rpc.commands.append(False)
            if defect == "ack-only":
                safety.get_emergency_state.return_value.is_triggered = False
            return not rpc.reject_release

        def refresh():
            rpc.hds.append(rpc.now if defect != "poll" else 11)
            safety.get_emergency_state.return_value.is_triggered = reject and defect != "lost-lock"

        def recover(**kw):
            if safety.get_emergency_state.return_value.is_triggered:
                return False
            if (
                kw["event_id"] != "event" or not kw.get("authorized", True)
            ) and defect != "wrong-event":
                return False
            orch.scene.value = "IDLE"
            orch.control_owner.value = "AUTO"
            orch.pending_recovery_event_id = None
            if defect != "no-audit":
                orch._audit.query_recent.return_value = [
                    {
                        "timestamp_ms": kw["now_ms"],
                        "site_id": "site",
                        "result": "RECOVERED",
                        "human_annotation": "操作员 staff_01 现场确认恢复",
                    }
                ]
            return True

        safety.release_software_estop.side_effect = release
        safety.get_active_alerts.side_effect = refresh
        orch.confirm_recovery.side_effect = recover
        return adapters._software_recovery(orch, rpc, reject=reject)

    def test_estop_requires_new_evidence_and_explicit_authorization(self):
        self.assertEqual(self._estop(), "")
        for defect in ("duplicate", "ack-only", "poll", "wrong-event", "no-audit"):
            with self.subTest(defect=defect):
                self.assertTrue(self._estop(defect))

    def test_estop_rejected_release_never_unlocks(self):
        self.assertEqual(self._estop(reject=True), "")
        self.assertTrue(self._estop("lost-lock", reject=True))

    def _navigation(
        self, *, recovery=True, send=True, audit=True, defect="", clearance=True, prewarm=True
    ):
        orch = Mock()
        orch.scene.value = "FAULT"
        orch.pending_recovery_event_id = "event"
        orch.active_nav_task_id = None
        orch.config.site_id = "site"
        orch._nav.health_check.return_value = True
        orch._nav._unknown_submission = False
        stages = []
        self.probes = []
        rows = {"recovery_blocked": [{"summary": "模拟拒绝恢复"}]}

        def record(category, when, result, task=""):
            rows[category] = [
                {
                    "site_id": "site",
                    "timestamp_ms": when,
                    "result": result,
                    "human_annotation": "操作员 staff_01 现场确认",
                    "metadata": {"task_id": task},
                }
            ]

        orch._audit.query_recent.side_effect = lambda *, limit, category: rows.get(category, [])

        def build(root, db, rpc):
            def dispatch(**kw):
                target = kw["target_id"]
                payload = {"target_id": target, "map_id": kw["map_id"]}
                if target == 203:
                    self.probes.append(kw["now_ms"])
                    if defect == str(kw["now_ms"]):
                        rpc("POST", "PlanningNaviToGoal", payload, 1)
                        return False, ""
                    raise RuntimeError("模拟拦截重派")
                stages.append(target)
                if target == 201 or send:
                    rpc("POST", "PlanningNaviToGoal", payload, 1)
                if target == 201:
                    record("patrol_nav", 2000, "UNCONFIRMED")
                    return (0 if defect == "numeric" else False), ""
                orch.active_nav_task_id = "9001"
                record(
                    "patrol_nav",
                    10000,
                    "RUNNING" if defect == "early-running" else "ACCEPTED",
                    "wrong" if defect == "wrong-task" else "9001",
                )
                rows["patrol_nav"][0]["metadata"].update(
                    dispatch_state="RUNNING" if defect == "wrong-state" else "ACCEPTED",
                    running_confirmed=defect == "early-confirmation",
                )
                return True, "9001"

            def ack(**kw):
                stages.append("ack")
                if audit:
                    record("unknown_nav_cleared", 4000 if defect == "stale" else 5000, "CLEARED")
                if defect == "numeric-ack":
                    return 0

            def recover(**kw):
                stages.append("recover")
                if recovery:
                    orch.scene.value = "IDLE"
                    orch.control_owner.value = "AUTO"
                    orch.pending_recovery_event_id = None
                    orch._nav._unknown_submission = defect == "latched"
                    record("manual_recovery", 9000, "RECOVERED")
                return recovery

            orch.dispatch_patrol_waypoint.side_effect = dispatch
            orch.stop_current_execution.side_effect = lambda **kw: stages.append("stop")
            orch.acknowledge_unknown_nav_cleared.side_effect = ack
            orch.confirm_recovery.side_effect = recover
            return orch

        with (
            patch.dict(sys.modules, {"adapters": SimpleNamespace(RpcResponse=Mock())}),
            patch.object(adapters, "_make_fake_hardware_orch", build),
            patch.object(
                adapters,
                "_check_nav_prewarm",
                return_value=(prewarm, ["预热对照" if prewarm else "预热失败"]),
            ),
            patch.object(adapters, "check_nav_clearance", return_value=(clearance, ["核销对照"])),
        ):
            report = adapters._check_c08_real_nav_unknown_submission_recovery(Path("."))
        return report, stages

    def test_navigation_guard_rejects_rpc_even_with_negative_receipt(self):
        for when in (2500, 4000, 6000):
            with self.subTest(when=when):
                report, stages = self._navigation(defect=str(when))
                self.assertFalse(report.passed)
                self.assertNotIn(202, stages)

    def test_navigation_requires_fresh_audit_and_consistent_task(self):
        for defect in ("numeric", "stale", "numeric-ack", "latched", "wrong-task"):
            with self.subTest(defect=defect):
                report, stages = self._navigation(defect=defect)
                self.assertFalse(report.passed)
                if defect != "wrong-task":
                    self.assertNotIn(202, stages)

    def test_navigation_acceptance_does_not_confirm_running(self):
        for defect in ("early-running", "wrong-state", "early-confirmation"):
            with self.subTest(defect=defect):
                report, stages = self._navigation(defect=defect)
                self.assertIn(202, stages)
                self.assertFalse(report.passed)

    def test_navigation_order(self):
        report, stages = self._navigation()
        self.assertTrue(report.passed)
        self.assertEqual(stages, [201, "stop", "ack", "recover", 202])
        self.assertEqual(self.probes, [2500, 4000, 6000])

    def test_normal_navigation_cannot_override_clearance_failure(self):
        report, _ = self._navigation(clearance=False)
        self.assertFalse(report.passed)
        self.assertIn("核销对照", report.detail)

    def test_c08_prewarm_is_required_even_after_successful_clearance(self):
        report, stages = self._navigation(prewarm=False)
        self.assertIn(202, stages)
        self.assertFalse(report.passed)
        self.assertIn("预热失败", report.detail)

    def test_c08_prewarm_rejects_stale_queries_and_audit(self):
        from contracts.models import NavTaskState as State

        def trial(defect, final):
            rpc = adapters._GateRPC()
            orch = Mock()
            orch.config.site_id = "site"
            orch.config.patrol.map_id = 2
            rpc.goals.append((2, 201))
            orch.dispatch_patrol_waypoint.return_value = (True, "9001")
            rows = []

            def record(result):
                running = result == "RUNNING"
                idle = result == "IDLE_UNCONFIRMED"
                rows.insert(
                    0,
                    {
                        "result": result,
                        "site_id": "site",
                        "human_review_required": idle and defect != "no-review",
                        "metadata": {
                            "task_id": "9001",
                            "dispatch_state": result,
                            "running_confirmed": running,
                        },
                    },
                )
                orch.get_runtime_snapshot.return_value = {
                    "active_nav_task_ids": [] if idle else ["9001"],
                    "active_nav_task_id": None if idle else "9001",
                    "active_nav_task_state": None if idle else result,
                    "active_nav_running_confirmed": running,
                }

            record("ACCEPTED")
            orch._audit.query_recent.return_value = rows

            def read(task):
                if not rpc.task_polls:
                    rpc.task_polls.append(int(task))
                return State.RUNNING

            def poll(task, *, now_ms):
                if now_ms == 10200:
                    if defect == "extra-rpc":
                        rpc.task_polls.append(int(task))
                    if defect == "snapshot":
                        orch.get_runtime_snapshot.return_value.update(
                            active_nav_running_confirmed=True
                        )
                    return State.RUNNING if defect == "cache" else State.UNDEFINED
                if defect == "double-limit":
                    return State.UNDEFINED
                if defect != "no-rpc":
                    rpc.task_polls.append(int(task))
                record("RUNNING" if final is State.RUNNING else "IDLE_UNCONFIRMED")
                if defect == "duplicate":
                    rows.append(rows[0])
                if defect == "wrong-task":
                    rows[0]["metadata"]["task_id"] = "42"
                return final

            orch._nav.get_task_state.side_effect = read
            orch.poll_patrol_task_state.side_effect = poll
            return adapters._prewarm_trial(orch, rpc, orch._nav, 201, final)[0]

        for final in (State.IDLE, State.RUNNING):
            self.assertTrue(trial("", final))
            for defect in (
                "cache",
                "extra-rpc",
                "snapshot",
                "double-limit",
                "no-rpc",
                "duplicate",
                "wrong-task",
            ):
                with self.subTest(final=final, defect=defect):
                    self.assertFalse(trial(defect, final))
        self.assertFalse(trial("no-review", State.IDLE))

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
        kb = (root / "kb.yaml").resolve()
        good = {
            "status": "PASS",
            "strict_production": True,
            "site_id": "A",
            "resolved_kb_path": str(kb),
            "approved_kb_docs_count": 1,
            "compliance_verified": True,
            "approved_actions_count": 3,
            "offline_timing_plans_count": 2,
        }

        def check(**overrides):
            def main(argv):
                self.assertIn("--strict-production", argv)
                print(json.dumps({**good, **overrides}))
                return 0

            with patch.dict(
                sys.modules, {"orchestrator": SimpleNamespace(cli=SimpleNamespace(main=main))}
            ):
                return _strict_cli_error(root, root / "site.yaml", kb, "A", counts=(1, 3, 2))

        self.assertEqual(check(), "")
        for kwargs in (
            {"strict_production": False},
            {"site_id": "B"},
            {"resolved_kb_path": "other.yaml"},
            {"approved_kb_docs_count": 0},
            {"approved_kb_docs_count": True},
            {"approved_kb_docs_count": 2},
            {"approved_actions_count": 1},
            {"offline_timing_plans_count": 0},
            {"compliance_verified": 1},
            {"resolved_kb_path": "kb.yaml"},
            {"resolved_kb_path": 1},
            {"status": "FAIL"},
        ):
            self.assertTrue(check(**kwargs))


class SnapshotTests(unittest.TestCase):
    def test_refuse_unsafe_specs_before_export(self):
        for path in (
            "",
            ".",
            "..",
            "../outside",
            "C:/x",
            r"src\..\x",
            "/tmp",
            "src//x",
            "src/,",
            "*",
            ".git",
            "src/NUL",
            "a,",
        ):
            with self.subTest(path=path), self.assertRaises(ValueError):
                snapshot.parse_overlay_spec("ref:" + path)

    def test_overlap_including_qa_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(snapshot, "_export") as export:
            repo = Path(tmp)
            (repo / ".git").mkdir()
            for paths in (("a", "A"), ("src", "src/a"), ("tests",), ("configs/sites",)):
                with (
                    self.assertRaises(ValueError),
                    snapshot.prepare_snapshot(
                        repo, mode="joint-prs", overlays=(("other", paths),), qa_ref="qa"
                    ),
                ):
                    self.fail("目录冲突必须在导出前拒绝")
            export.assert_not_called()

    def test_all_sources_pinned_before_first_export_and_qa_is_additive(self):
        calls = []

        def resolve(repo, ref):
            calls.append(ref)
            return str(len(calls)) * 40

        def export(repo, source, dest, omit=()):
            self.assertEqual(len(calls), 6)
            self.assertEqual(source.sha, str(calls.index(source.ref) + 1) * 40)
            if not source.paths:
                self.assertIn("src/contracts", omit)
                self.assertIn("configs/sites", omit)

        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            (repo / ".git").mkdir()
            with (
                patch.object(snapshot, "_resolve", resolve),
                patch.object(snapshot, "_export", export),
                snapshot.prepare_snapshot(repo, mode="joint-prs", qa_ref="qa") as snap,
            ):
                self.assertEqual(snap.sources[-1].paths, snapshot.QA_PATHS)
                self.assertEqual(len(snap.sources), 6)
                self.assertNotEqual(repo, snap.root)
            self.assertFalse(snap.root.exists())

    def test_archive_replaces_whole_directory_and_rejects_links(self):
        def archive(cmd, *, stdout, **kwargs):
            with tarfile.open(fileobj=stdout, mode="w") as t:
                member = tarfile.TarInfo(name)
                member.type = kind
                member.linkname = "../outside" if kind == tarfile.SYMTYPE else ""
                t.addfile(member)

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(snapshot.subprocess, "run", archive),
        ):
            dest = Path(tmp).resolve()
            base = snapshot.Source("main", "1" * 40)
            overlay = snapshot.Source("qa", "2" * 40, ("configs/sites",))
            name, kind = "configs/sites/old.yaml", tarfile.REGTYPE
            snapshot._export(dest, base, dest, overlay.paths)
            self.assertFalse((dest / name).exists())
            name = "configs/sites/new.yaml"
            snapshot._export(dest, overlay, dest)
            self.assertTrue((dest / name).is_file())
            for name, kind in (("link", tarfile.SYMTYPE), ("../outside", tarfile.REGTYPE)):
                with self.assertRaises(ValueError):
                    snapshot._export(dest, base, dest)


class ReportTests(unittest.TestCase):
    def test_single_error_does_not_skip_next_check(self):
        checks = SimpleNamespace()
        for key, (_, name, _) in cli.CHECKS.items():
            result = CheckResult(key, "P0", "", (), "", True, "ok")
            setattr(checks, name, Mock(return_value=result))
        getattr(checks, cli.CHECKS["C07"][1]).side_effect = RuntimeError("模拟异常")
        with patch.object(cli, "import_module", return_value=checks):
            report = cli.run_all_checks(Path("."), "test")
        self.assertFalse(report.passed)
        self.assertEqual([r.check_id for r in report.failed_results], ["C07"])
        payload = json.loads(report.to_json())
        self.assertEqual(payload["results"][6]["status"], "ERROR")
        self.assertIn("模拟异常", payload["results"][6]["blocking_reason"])
        self.assertEqual(payload["results"][7]["status"], "PASS")

    def test_partial_success_never_passes_or_overwrites_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "run"
            args = ["--check", "C01", "--json", "--report-dir", str(dest)]
            row = CheckResult("C01", "P0", "", (), "", True, "ok")
            with (
                patch.object(cli, "_run_one", return_value=row) as run,
                patch("sys.stdout", io.StringIO()) as out,
            ):
                self.assertEqual(cli.main(args), 1)
                run.assert_called_once()
                data = json.loads(out.getvalue())
                self.assertEqual(data, json.loads((dest / "gate.json").read_text(encoding="utf-8")))
                self.assertFalse(data["passed"])
                self.assertEqual(data["results"][1]["status"], "NOT_RUN")
                self.assertIn("NOT_RUN", (dest / "gate.md").read_text(encoding="utf-8"))
            for extra in ([], ["--require-complete"], ["--check", "C01"]):
                with patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as ctx:
                    cli.main(args + extra)
                self.assertEqual(ctx.exception.code, 2)

    def test_invalid_source_blocks_all(self):
        with patch("sys.stdout", io.StringIO()) as out:
            self.assertEqual(cli.main(["--json", "--qa-ref", "ignored"]), 1)
            data = json.loads(out.getvalue())
            self.assertEqual(len(data["results"]), 14)
            self.assertEqual({r["status"] for r in data["results"]}, {"BLOCKED"})

    def test_contradictory_status_cannot_pass(self):
        for status in ("BLOCKED", "FAIL", "NOT_RUN", "ERROR", "oops"):
            with self.assertRaises(ValueError):
                CheckResult("C01", "P0", "", (), "", True, "", exception_status=status)
