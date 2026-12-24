"""验收工具自测。用可控替身验证判据，业务结果须另跑跨组门禁。"""

from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from .contract_gate import recovery_probes as probes
from .contract_gate.checks_adapters import _GateRPC


def _estop(defect):
    rpc = _GateRPC()
    orch = Mock()
    orch.scene.value = "ESTOP"
    orch.control_owner.value = "HUMAN"
    orch.pending_recovery_event_id = "E1"
    orch.trigger_estop.side_effect = lambda **kw: rpc.commands.append(True)
    safety = orch._safety
    rows = []
    orch._audit.query_recent.side_effect = lambda **kw: rows
    state = safety.get_emergency_state.return_value
    state.is_triggered = True
    state.software_emergency_stop = True

    def receive(payload):
        data = payload["data"]
        if data["software_emergency_stop"]:
            safety.software_estop_release_pending = defect == "pending"
            orch.pending_recovery_event_id = "E2"
            if "alarm" in data and defect != "accept-invalid":
                raise ValueError("非法告警")
        elif safety.software_estop_release_pending:
            state.is_triggered = False

    def confirm(event_id, **kwargs):
        if event_id != orch.pending_recovery_event_id:
            if defect == "second-rpc":
                rpc.commands.append(False)
            if defect == "unlock":
                orch.scene.value = "IDLE"
            return False
        if event_id == "E2" and defect == "always-deny":
            return False
        if state.is_triggered:
            rpc.commands.append(False)
            safety.software_estop_release_pending = True
            return False
        orch.scene.value = "IDLE"
        orch.control_owner.value = "AUTO"
        orch.pending_recovery_event_id = None
        rows.append({"result": "RECOVERED"})
        return True

    safety.update_ros_emergency_payload.side_effect = receive
    orch.confirm_recovery.side_effect = confirm
    return probes._estop_trial(orch, rpc, "software_emergency_stop", "alarm", 1)


def test_estop_new_authorization_and_fresh_readback():
    assert not _estop("")


@pytest.mark.parametrize(
    "defect", ["pending", "accept-invalid", "second-rpc", "unlock", "always-deny"]
)
def test_estop_does_not_trust_a_negative_return_alone(defect):
    assert _estop(defect)


def test_all_147_frames_run_even_after_failure(monkeypatch):
    from contracts import models

    fields = tuple(f"alarm{i}" for i in range(16))
    monkeypatch.setattr(models, "ANCILLARY_EMERGENCY_ALARM_FIELDS", fields, raising=False)
    seen = set()

    @contextmanager
    def case():
        yield None, _GateRPC()

    def trial(orch, rpc, stop, alarm, value):
        seen.add((stop, alarm, value))
        return "首例失败" if len(seen) == 1 else ""

    with patch.object(probes, "_estop_trial", trial):
        ok, evidence = probes.check_estop_replay(case)
    assert not ok and "首例失败" in evidence[0]
    assert len(seen) == 147 and len(evidence) == 6


@contextmanager
def _nav_case(defect=""):
    """模拟有原始事件绑定、可回滚的端口，逐项破坏其可见结果。"""
    rpc = _GateRPC()
    orch = Mock()
    orch.scene.value = "FAULT"
    orch.config.site_id = "site"
    orch.pending_recovery_event_id = "R"
    orch.active_nav_task_id = None
    orch.confirm_recovery.return_value = False
    nav = orch._nav
    goal = {"map_id": 2, "target_id": 201}
    original = dict(goal, event_id="A")
    pending = original
    snap = {"pending_unknown_nav_event_id": "O", "pending_unknown_nav": goal}
    orch.get_runtime_snapshot.side_effect = lambda: snap.copy()
    rows = []
    orch._audit.query_recent.side_effect = lambda category, **k: (
        rows if category == "unknown_nav_cleared" else []
    )
    stopped = False

    def dispatch(target_id, **kwargs):
        if target_id == 201 or defect == "silent-rpc":
            rpc.goals.append((2, target_id))
        return False, ""

    def stop(**kwargs):
        nonlocal stopped
        stopped = True

    def clear(**kwargs):
        nonlocal pending
        pending = None
        return True

    def submit(map_id, target_id):
        nonlocal pending
        assert pending is None
        pending = {"map_id": map_id, "target_id": target_id, "event_id": "B"}
        rpc.goals.append((map_id, target_id))
        return True, ""

    def append(entry):
        rows.append(vars(entry))
        if defect == "double":
            rows.append(vars(entry))
        return True

    def ack(event_id, now_ms, operator_id, evidence, **kwargs):
        nonlocal stopped, pending
        if not pending or pending != original or event_id != "O":
            return False
        stopped = False
        if defect == "no-injection":
            return False
        nav.acknowledge_unknown_submission_cleared(event_id="A")
        entry = SimpleNamespace(
            category="unknown_nav_cleared",
            result="CLEARED",
            timestamp_ms=now_ms,
            site_id="site",
            metadata={
                "operator_id": operator_id,
                "orchestrator_event_id": event_id,
                "target": goal,
                "adapter_event_id": "wrong" if defect == "misbound" else "A",
            },
        )
        try:
            success = not stopped and orch._audit.append_event(entry)
        except OSError:
            success = False
        if not success:
            if defect != "lost":
                pending = original
            return defect == "false-success"
        snap.update(pending_unknown_nav_event_id=None, pending_unknown_nav=None)
        return True

    nav.get_pending_unknown_nav.side_effect = lambda: pending
    nav.acknowledge_unknown_submission_cleared.side_effect = clear
    nav.navigate_to_goal.side_effect = submit
    orch.dispatch_patrol_waypoint.side_effect = dispatch
    orch.stop_current_execution.side_effect = stop
    orch.acknowledge_unknown_nav_cleared.side_effect = ack
    orch._audit.append_event.side_effect = append
    yield orch, rpc


def test_nav_accepts_only_bound_retry_and_exactly_one_audit():
    ok, evidence = probes.check_nav_clearance(_nav_case)
    assert ok and len(evidence) == 8, evidence


@pytest.mark.parametrize(
    "fault, defect",
    [
        ("stop", "lost"),
        ("stop", "no-injection"),
        ("mismatch", "silent-rpc"),
        ("raise", "false-success"),
        ("false", "double"),
        ("false", "misbound"),
    ],
)
def test_nav_defects_cannot_be_masked_by_retry(fault, defect):
    with _nav_case(defect) as (orch, rpc):
        assert probes._nav_trial(orch, rpc, fault)
