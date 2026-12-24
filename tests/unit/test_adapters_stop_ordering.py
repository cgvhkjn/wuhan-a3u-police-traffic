"""#43 离线反例。只有假传输记录的命令才算实际派发。"""

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from adapters import (
    A3UAudioAdapter, A3UMotionAdapter, A3UNavAdapter, A3USafetyAdapter, AimDKRpcClient,
    MotionUnconfirmedError, NavLocalizationProof, Ros2EmergencySubscriber, RpcResponse, rpc_client,
)
from contracts.models import EmergencyState, NavTaskState, SceneMode
from tests.scenarios.helpers import build_scenario_orchestrator

OK = RpcResponse(True, 200, {"state": "CommonState_SUCCESS"})
CLEAR = RpcResponse(True, 200, {"data": {"alerts": []}})
LOST = RpcResponse(False, 0, error="timeout")


class Device:
    def __init__(self):
        self.now = 0
        self.hds = CLEAR
        self.calls = []
        self.block = None
        self.entered = threading.Event()
        self.resume = threading.Event()
        self.reply = OK
        self.client = AimDKRpcClient(transport=self.send)
        self.port = A3USafetyAdapter(rpc_client=self.client, monotonic_fn=lambda: self.now)

    def send(self, method, url, payload, timeout):
        command = url.rsplit("/", 1)[1]
        if command == "GetAlertList":
            self.calls.append((self.now, "HDS"))
            return self.hds
        assert command == "SetEmergencyCommand"
        flag = payload["cmd"]["software_emergency_stop"]
        self.calls.append((self.now, flag))
        if flag is self.block:
            self.entered.set()
            if not self.resume.wait(5):
                raise TimeoutError("test barrier")
        return self.reply


@pytest.mark.parametrize("confirm", ["ros", "hds"])
def test_release_flags_follow_device_confirmation(confirm):
    d = Device()
    port = d.port
    for name in ("software_estop_release_pending", "software_estop_release_failed"):
        assert getattr(port, name) is False
        with pytest.raises(AttributeError):
            setattr(port, name, True)
    assert d.calls == []
    assert port.trigger_software_estop()
    d.reply = RpcResponse(False, 503)
    assert not port.release_software_estop()
    assert port.software_estop_release_failed is True
    assert port.software_estop_release_pending is False
    port.update_ros_emergency_state(EmergencyState())
    assert port.software_estop_release_failed is True

    d.reply = OK
    assert port.release_software_estop()
    assert not port.release_software_estop()
    assert port.software_estop_release_pending is True
    assert port.software_estop_release_failed is True
    if confirm == "ros":
        port.update_ros_emergency_state(EmergencyState())
    else:
        d.now = 6
        port.get_active_alerts()
    assert port.software_estop_release_pending is False
    assert port.software_estop_release_failed is False
    assert not port.get_emergency_state().is_triggered


@pytest.mark.parametrize("source", ["command", "ros"])
@pytest.mark.parametrize("failure", ["hds", "rpc", "rejected"])
def test_release_failure_reset_only_on_new_software_stop(monkeypatch, source, failure):
    d = Device()
    port = d.port
    active = EmergencyState(software_emergency_stop=True)
    port.update_ros_emergency_state(active)

    def fail(*args, **kwargs):
        raise TimeoutError("offline")

    with monkeypatch.context() as patch:
        if failure == "rejected":
            d.reply = RpcResponse(True, 200, {"state": "CommonState_FAILED"})
        else:
            method = "post_json" if failure == "hds" else "post_guarded"
            patch.setattr(d.client, method, fail)
        assert not port.release_software_estop()
    port.update_ros_emergency_state(active)
    assert port.software_estop_release_failed is True
    assert port.software_estop_release_pending is False
    if source == "command":
        d.reply = OK
        assert port.trigger_software_estop()
    else:
        port.update_ros_emergency_state(EmergencyState())
        port.update_ros_emergency_state(active)
    assert port.software_estop_release_failed is False
    assert port.get_emergency_state().software_emergency_stop is True


@pytest.mark.parametrize("risk", ["wired", "software"])
def test_release_flags_late_reply_cannot_overwrite_new_stop(risk):
    d = Device()
    port = d.port
    assert port.trigger_software_estop()
    d.block = False
    with ThreadPoolExecutor(1) as pool:
        release = pool.submit(port.release_software_estop)
        try:
            assert d.entered.wait(2)
            assert not port.release_software_estop()
            assert port.software_estop_release_failed is False
            assert port.software_estop_release_pending is False
            state = EmergencyState(**{risk + "_emergency_stop": True})
            port.update_ros_emergency_state(state)
        finally:
            d.resume.set()
        assert release.result(2) is False
    assert port.software_estop_release_failed is (risk == "wired")
    assert port.software_estop_release_pending is False
    assert port.get_emergency_state().is_triggered
    assert [v for _, v in d.calls if type(v) is bool] == [True, False, True]


def test_release_pending_invalidated_by_hard_stop():
    d = Device()
    assert d.port.trigger_software_estop()
    assert d.port.release_software_estop()
    assert not d.port.release_software_estop()
    assert d.port.software_estop_release_failed is False
    d.port.update_ros_emergency_state(EmergencyState(wired_emergency_stop=True))
    assert d.port.software_estop_release_pending is False
    assert d.port.software_estop_release_failed is True
    assert d.port.get_emergency_state().wired_emergency_stop


def _clearance(event):
    return dict(event_id=event, operator_id="staff_01", evidence="已核实设备停止", now_ms=9000)


@pytest.mark.parametrize("pose", [False, True])
def test_nav_clearance_snapshot_and_replay(pose):
    nav = A3UNavAdapter(
        rpc_client=AimDKRpcClient(transport=lambda *_: LOST), monotonic_fn=lambda: 12.0,
    )
    assert nav.get_pending_unknown_nav() is None
    if pose:
        assert nav.navigate_to_pose2d(2, 1, -2, 0.5, 31) == (True, "")
    else:
        assert nav.navigate_to_goal(2, 201, 31) == (True, "")
    pending = nav.get_pending_unknown_nav()
    event = pending["event_id"]
    assert event and pending == {
        "event_id": event, "map_id": 2, "requested_task_id": 31, "submitted_at": 12.0,
        "reason": "rpc_failed", "target_id": None if pose else 201,
        "pose": (1.0, -2.0, 0.5) if pose else None,
    }
    pending.clear()
    assert nav.get_pending_unknown_nav()["event_id"] == event
    clear = nav.acknowledge_unknown_submission_cleared
    assert clear(**_clearance(event)) is True
    assert nav.get_pending_unknown_nav() is None
    assert clear(**_clearance(event)) is False
    assert nav.navigate_to_goal(2, 202) == (True, "")
    second = nav.get_pending_unknown_nav()
    assert second["target_id"] == 202 and second["event_id"] != event
    assert clear(**_clearance(event)) is False
    assert nav.get_pending_unknown_nav() == second


@pytest.mark.parametrize(("key", "bad"), [
    ("event_id", ""), ("event_id", "stale"), ("event_id", None),
    ("operator_id", " "), ("operator_id", 1), ("evidence", "\t"), ("evidence", None),
    ("now_ms", -1), ("now_ms", True),
    ("evidence", "仅编排侧确认"), ("evidence", "只完成看板确认"),
    ("evidence", "仅 软件侧 已确认"), ("evidence", "单纯核实审计记录"),
])
def test_nav_clearance_invalid_keeps_lock(key, bad):
    calls = []

    def send(method, url, data, timeout):
        calls.append(data["target_id"])
        return LOST

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    assert nav.navigate_to_goal(2, 201) == (True, "")
    pending = nav.get_pending_unknown_nav()
    args = _clearance(pending["event_id"])
    args[key] = bad
    assert nav.acknowledge_unknown_submission_cleared(**args) is False
    assert nav.get_pending_unknown_nav() == pending
    assert not nav.health_check() and not nav.resume_task("31")
    assert nav.navigate_to_goal(2, 202) == (True, "")
    assert calls == [201]


@pytest.mark.parametrize("evidence", [
    "本次仅编排侧确认", "尚未确认设备是否停止", "已确认机器人仍在运动", "未核实，请勿核销",
    "已核实设备停止，但又开始移动", "现场确认导航任务已停止？", "未确认缺号任务已停止",
    "已核实设备停止\n现场确认机器人仍在运动", "已核实设备停止\x00", "已核实设\u200b备停止",
    "已核实设备停止指令已发出", "已确认导航任务未停止", "现场确认机器人已停止或未受理",
    "现场确认目标202已停止", "现场核实目标２０１已停止", "核实中", "已发停止指令",
    "ok", "超时", "一次空闲状态", "not confirmed stopped", "备注：已核实设备停止",
    "确认设备停止", "现场核实设备停止", "模拟核实203已停止", "现场确认目标0201已停止",
])
def test_nav_clearance_requires_unambiguous_conclusion(evidence):
    calls = []

    def send(method, url, data, timeout):
        calls.append(data)
        return LOST

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    assert nav.navigate_to_goal(2, 201) == (True, "")
    pending = nav.get_pending_unknown_nav()
    args = _clearance(pending["event_id"])
    assert nav.acknowledge_unknown_submission_cleared(**{**args, "evidence": evidence}) is False
    assert not nav.health_check() and not nav.resume_task("31")
    assert nav.navigate_to_goal(2, 202) == (True, "")
    assert nav.navigate_to_pose2d(2, 1.5, -2, 0) == (True, "")
    assert nav.get_pending_unknown_nav() == pending
    assert nav.acknowledge_unknown_submission_cleared(**args) is True
    assert nav.acknowledge_unknown_submission_cleared(**args) is False
    assert len(calls) == 1 and calls[0]["target_id"] == 201


@pytest.mark.parametrize("operator", [
    " anonymous ", "UNKNOWN_OPERATOR", "Dashboard_Operator", "system", "guest", "auto",
    "\u200b", "staff_01\nadmin", "staff_01\x00",
])
def test_nav_clearance_rejects_placeholder_or_invisible_identity(operator):
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=lambda *_: LOST))
    assert nav.navigate_to_goal(2, 201) == (True, "")
    pending = nav.get_pending_unknown_nav()
    args = _clearance(pending["event_id"])
    args["operator_id"] = operator
    assert not nav.acknowledge_unknown_submission_cleared(**args)
    assert nav.get_pending_unknown_nav() == pending


@pytest.mark.parametrize("evidence", [
    "已核实设备停止", " 现场确认旧导航已停稳。 ", "人工核实导航任务未受理",
    "已确认机器人已停止", "现场核实目标201已停止", "模拟核实缺号任务已停止",
    "模拟核实201已停止", "现场核实导航已停止",
])
def test_nav_clearance_explicit_outcome(evidence):
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=lambda *_: LOST))
    assert nav.navigate_to_goal(2, 201) == (True, "")
    args = _clearance(nav.get_pending_unknown_nav()["event_id"])
    args["evidence"] = evidence
    assert nav.acknowledge_unknown_submission_cleared(**args) is True
    assert nav.get_pending_unknown_nav() is None


def _standard_nav_with_proof(client, map_id):
    """标准客户端仅替换 post_json，先通过真实准入路径再注入传输故障。"""
    proof = NavLocalizationProof(
        localized=True, map_id=map_id, site_id="test", source="memory_test", observed_at_ms=9000,
    )
    return A3UNavAdapter(
        rpc_client=client, site_id="test", expected_map_id=map_id,
        localization_provider=lambda: proof, localization_now_ms=lambda: 9000,
    )


def test_nav_clearance_simulation_note_rejected_on_standard_client(monkeypatch):
    client = AimDKRpcClient()
    monkeypatch.setattr(client, "post_json", lambda *_: LOST)
    nav = _standard_nav_with_proof(client, 2)
    assert nav.navigate_to_goal(2, 201) == (True, "")
    args = _clearance(nav.get_pending_unknown_nav()["event_id"])
    args["evidence"] = "模拟核实缺号任务已停止"
    assert nav.acknowledge_unknown_submission_cleared(**args) is False
    args["evidence"] = "现场核实缺号任务已停止"
    assert nav.acknowledge_unknown_submission_cleared(**args) is True


@pytest.mark.parametrize("pose", [False, True])
def test_nav_clearance_old_target_cannot_clear_replaced_event(pose):
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=lambda *_: LOST))
    assert nav.navigate_to_goal(2, 201) == (True, "")
    args = _clearance(nav.get_pending_unknown_nav()["event_id"])
    args["evidence"] = "现场确认目标201已停止"
    assert nav.acknowledge_unknown_submission_cleared(**args)
    if pose:
        assert nav.navigate_to_pose2d(2, 1, -2, 0.5) == (True, "")
    else:
        assert nav.navigate_to_goal(2, 203) == (True, "")
    pending = nav.get_pending_unknown_nav()
    assert not nav.acknowledge_unknown_submission_cleared(**args)
    args["event_id"] = pending["event_id"]
    assert not nav.acknowledge_unknown_submission_cleared(**args)
    assert nav.get_pending_unknown_nav() == pending
    args["evidence"] = "现场确认导航任务已停止" if pose else "现场确认目标203已停止"
    assert nav.acknowledge_unknown_submission_cleared(**args)


def test_nav_clearance_same_target_still_requires_current_event():
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=lambda *_: LOST))
    assert nav.navigate_to_goal(2, 201) == (True, "")
    args = _clearance(nav.get_pending_unknown_nav()["event_id"])
    args["evidence"] = "现场确认目标201已停止"
    assert nav.acknowledge_unknown_submission_cleared(**args)
    assert nav.navigate_to_goal(2, 201) == (True, "")
    second = nav.get_pending_unknown_nav()
    assert second["event_id"] != args["event_id"]
    assert not nav.acknowledge_unknown_submission_cleared(**args)
    assert nav.get_pending_unknown_nav() == second
    assert not nav.health_check() and not nav.resume_task("31")


@pytest.mark.parametrize("pose", [False, True])
def test_nav_rollback_restores_exact_record_once_and_allows_retry(pose):
    calls = []

    def send(method, url, data, timeout):
        calls.append(url)
        return LOST

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    rollback = nav.rollback_unknown_submission_clearance
    assert not rollback(event_id="missing")
    if pose:
        assert nav.navigate_to_pose2d(2, 1, -2, 0.5) == (True, "")
    else:
        assert nav.navigate_to_goal(2, 201) == (True, "")
    original = nav.get_pending_unknown_nav()
    event = original["event_id"]
    assert not rollback(event_id=event)
    assert nav.acknowledge_unknown_submission_cleared(**_clearance(event))
    for bad in ("", None, event + " ", "stale"):
        assert rollback(event_id=bad) is False
        assert nav.get_pending_unknown_nav() is None
    barrier = threading.Barrier(2)

    def restore():
        barrier.wait(2)
        return rollback(event_id=event, reason="audit_failed")

    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(restore) for _ in range(2)]
        assert sorted(f.result(3) for f in futures) == [False, True]
    assert not nav.health_check() and not nav.resume_task("31")
    assert nav.navigate_to_goal(2, 202) == (True, "")
    assert len(calls) == 1 and nav.get_pending_unknown_nav() == original
    assert nav.acknowledge_unknown_submission_cleared(**_clearance(event))
    assert nav.get_pending_unknown_nav() is None


@pytest.mark.parametrize("accepted", [False, True])
def test_nav_rollback_cannot_cross_new_submission(accepted):
    entered, release = threading.Event(), threading.Event()

    def send(method, url, data, timeout):
        if data["target_id"] == 201:
            return LOST
        entered.set()
        assert release.wait(5)
        return RpcResponse(True, 200, {**OK.data, "task_id": 31}) if accepted else LOST

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    assert nav.navigate_to_goal(2, 201) == (True, "")
    event = nav.get_pending_unknown_nav()["event_id"]
    assert nav.acknowledge_unknown_submission_cleared(**_clearance(event))
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(nav.navigate_to_goal, 2, 202)
        try:
            assert entered.wait(2)
            assert not nav.rollback_unknown_submission_clearance(event_id=event)
        finally:
            release.set()
        assert future.result(3) == (True, "31" if accepted else "")
    assert not nav.rollback_unknown_submission_clearance(event_id=event)
    pending = nav.get_pending_unknown_nav()
    if accepted:
        assert pending is None
    else:
        assert pending["target_id"] == 202
        current = pending["event_id"]
        assert nav.acknowledge_unknown_submission_cleared(**_clearance(current))
        assert not nav.rollback_unknown_submission_clearance(event_id=event)
        assert nav.rollback_unknown_submission_clearance(event_id=current)
        assert nav.get_pending_unknown_nav() == pending


def test_nav_clearance_racing_invalid_evidence_cannot_win():
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=lambda *_: LOST))
    assert nav.navigate_to_goal(2, 201) == (True, "")
    args = _clearance(nav.get_pending_unknown_nav()["event_id"])
    barrier = threading.Barrier(2)

    def clear(note):
        barrier.wait(2)
        return nav.acknowledge_unknown_submission_cleared(**{**args, "evidence": note})

    with ThreadPoolExecutor(2) as pool:
        invalid = pool.submit(clear, "尚未确认设备是否停止")
        valid = pool.submit(clear, "已核实设备停止")
        assert invalid.result(3) is False
        assert valid.result(3) is True
    assert nav.get_pending_unknown_nav() is None


def test_nav_clearance_atomic_and_requires_new_health():
    calls = []
    clock = [0.0]

    def send(method, url, data, timeout):
        calls.append(data.get("target_id"))
        if "target_id" not in data:
            return RpcResponse(True, 200, {"state": "PncServiceState_IDLE"})
        if data["target_id"] == 201:
            return LOST
        return RpcResponse(True, 200, {**OK.data, "task_id": 9001})

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send), monotonic_fn=lambda: clock[0])
    assert nav.health_check()
    assert nav.navigate_to_goal(2, 201) == (True, "")
    args = _clearance(nav.get_pending_unknown_nav()["event_id"])
    barrier = threading.Barrier(2)

    def clear():
        barrier.wait(2)
        return nav.acknowledge_unknown_submission_cleared(**args)

    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(clear) for _ in range(2)]
        assert sorted(f.result(3) for f in futures) == [False, True]
    assert not nav.health_check()
    clock[0] = 1.25
    assert nav.health_check()
    assert nav.navigate_to_goal(2, 202) == (True, "9001")
    assert calls == [None, 201, None, 202]


def test_nav_clearance_cannot_override_unsettled_cancel():
    replies = iter([LOST, LOST, RpcResponse(True, 200, {**OK.data, "task_id": 31})])
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=lambda *_: next(replies)))
    assert nav.navigate_to_goal(2, 201) == (True, "")
    pending = nav.get_pending_unknown_nav()
    args = _clearance(pending["event_id"])
    assert not nav.cancel_task("31")
    assert not nav.acknowledge_unknown_submission_cleared(**args)
    assert nav.get_pending_unknown_nav() == pending
    assert nav.cancel_task("31")
    assert nav.get_pending_unknown_nav() == pending
    assert nav.acknowledge_unknown_submission_cleared(**args)


def test_nav_clearance_ignores_earlier_health_reply():
    entered, resume = threading.Event(), threading.Event()

    def send(method, url, data, timeout):
        if "target_id" in data:
            return LOST
        entered.set()
        assert resume.wait(5)
        return RpcResponse(True, 200, {"state": "PncServiceState_IDLE"})

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send), monotonic_fn=lambda: 0)
    with ThreadPoolExecutor(1) as pool:
        old = pool.submit(nav.health_check)
        try:
            assert entered.wait(2)
            assert nav.navigate_to_goal(2, 201) == (True, "")
            args = _clearance(nav.get_pending_unknown_nav()["event_id"])
            assert nav.acknowledge_unknown_submission_cleared(**args)
        finally:
            resume.set()
        assert old.result(2) is False
    assert nav.health_check() is False


def test_release_failure_requires_an_actual_latch():
    d = Device()
    assert not d.port.release_software_estop()
    assert d.port.software_estop_release_failed is False
    assert d.port.trigger_software_estop()
    d.port.update_ros_emergency_state(EmergencyState(wireless_emergency_stop=True))
    assert not d.port.release_software_estop()
    assert d.port.software_estop_release_failed is True
    assert (0, False) not in d.calls


def test_invalid_alarm_cannot_confirm_pending_release():
    d = Device()
    assert d.port.trigger_software_estop()
    assert d.port.release_software_estop()
    with pytest.raises(ValueError, match="tray_limit_alarm"):
        d.port.update_ros_emergency_payload({**_CLEAR_FRAME, "tray_limit_alarm": 0})
    assert d.port.software_estop_release_pending is True
    assert d.port.get_emergency_state().software_emergency_stop
    d.port.update_ros_emergency_payload(_CLEAR_FRAME)
    assert d.port.software_estop_release_pending is False
    assert not d.port.get_emergency_state().is_triggered


_ROS_ALARMS = (
    "front_left_tof_alarm", "front_right_tof_alarm", "right_front_tof_alarm",
    "right_back_tof_alarm", "back_tof_alarm", "left_back_tof_alarm", "left_front_tof_alarm",
    "left_front_sensor_alarm", "right_front_sensor_alarm", "left_sensor_alarm",
    "right_sensor_alarm", "left_back_sensor_alarm", "right_back_sensor_alarm",
    "lift_upper_limit_alarm", "lift_lower_limit_alarm", "tray_limit_alarm",
)
_CLEAR_FRAME = {
    "wired_emergency_stop": False,
    "wireless_emergency_stop": False,
    "software_emergency_stop": False,
}


@pytest.mark.parametrize("stop", tuple(_CLEAR_FRAME))
@pytest.mark.parametrize("alarm", _ROS_ALARMS)
@pytest.mark.parametrize("bad", [0, "false", None], ids=["integer", "string", "null"])
def test_mixed_ros_stop_survives_invalid_alarm(stop, alarm, bad):
    """3 × 16 × 3，每组独立验证直接解码与订阅回调，不能复用已锁存的实例。"""
    data = {**_CLEAR_FRAME, stop: True, alarm: bad}
    for subscribed in (False, True):
        d = Device()
        d.port.update_ros_emergency_payload(_CLEAR_FRAME)
        before = d.port.get_safety_snapshot()
        assert before.healthy and not before.emergency_state.is_triggered
        if subscribed:
            Ros2EmergencySubscriber(d.port, decoder=lambda msg: msg)._on_message({"data": data})
        else:
            with pytest.raises(ValueError, match=alarm):
                d.port.update_ros_emergency_payload(data)
        after = d.port.peek_safety_snapshot()
        assert after.risk_version == before.risk_version + 1
        assert after.snapshot_seq > before.snapshot_seq
        assert [key for key in _CLEAR_FRAME if getattr(after.emergency_state, key)] == [stop]
        assert after.emergency_state.is_triggered
        assert bool(after.hw_event_id) == (stop != "software_emergency_stop")
        d.port.update_ros_emergency_payload(_CLEAR_FRAME)
        assert d.port.get_emergency_state().is_triggered
        assert d.calls == [(0, "HDS")]


def _mixed_stop(port, stop):
    data = {**_CLEAR_FRAME, stop: True, "tray_limit_alarm": 0}
    Ros2EmergencySubscriber(port, decoder=lambda msg: msg)._on_message(data)


@pytest.mark.parametrize("stop", tuple(_CLEAR_FRAME))
@pytest.mark.parametrize("confirm", ["ros", "hds"])
def test_mixed_ros_stop_revokes_accepted_release(stop, confirm):
    d = Device()
    assert d.port.trigger_software_estop()
    assert d.port.release_software_estop()
    assert d.port.software_estop_release_pending
    _mixed_stop(d.port, stop)
    assert not d.port.software_estop_release_pending
    assert d.port.software_estop_release_failed is (stop != "software_emergency_stop")
    if confirm == "ros":
        d.port.update_ros_emergency_payload(_CLEAR_FRAME)
    else:
        d.now = 6
        d.port.get_active_alerts()
    snap = d.port.peek_safety_snapshot()
    assert snap.emergency_state.software_emergency_stop
    assert bool(snap.hw_event_id) == (stop != "software_emergency_stop")
    assert [v for _, v in d.calls if type(v) is bool] == [True, False]
    if snap.hw_event_id:
        assert not d.port.release_software_estop()
        assert d.port.acknowledge_hardware_estop(snap.hw_event_id)
    assert d.port.release_software_estop()
    d.port.update_ros_emergency_payload(_CLEAR_FRAME)
    assert not d.port.get_emergency_state().is_triggered


@pytest.mark.parametrize("stop", tuple(_CLEAR_FRAME))
@pytest.mark.parametrize("sent", [False, True])
def test_mixed_ros_stop_preempts_release(monkeypatch, stop, sent):
    d = Device()
    assert d.port.trigger_software_estop()
    if sent:
        d.block = False
    else:
        original = d.port._send_estop_command

        def wait_before_send(enabled):
            if not enabled:
                d.entered.set()
                assert d.resume.wait(5)
            return original(enabled)

        monkeypatch.setattr(d.port, "_send_estop_command", wait_before_send)
    with ThreadPoolExecutor(2) as pool:
        release = pool.submit(d.port.release_software_estop)
        try:
            assert d.entered.wait(2)
            pool.submit(_mixed_stop, d.port, stop).result(2)
            assert getattr(d.port.peek_safety_snapshot().emergency_state, stop)
        finally:
            d.resume.set()
        assert release.result(2) is False
    assert [v for _, v in d.calls if type(v) is bool] == ([True, False, True] if sent else [True])
    d.port.update_ros_emergency_payload(_CLEAR_FRAME)
    assert not d.port.software_estop_release_pending
    assert d.port.get_emergency_state().software_emergency_stop


@pytest.mark.parametrize("phase", ["preflight", "rpc", "accepted"])
def test_mixed_ros_stop_repeated_high_invalidates_release(monkeypatch, phase):
    d = Device()
    active = {**_CLEAR_FRAME, "software_emergency_stop": True}
    d.port.update_ros_emergency_payload(active)
    version = d.port.peek_safety_snapshot().risk_version
    if phase == "accepted":
        assert d.port.release_software_estop()
        _mixed_stop(d.port, "software_emergency_stop")
    else:
        if phase == "preflight":
            original = d.port.get_active_alerts

            def during_check():
                result = original()
                _mixed_stop(d.port, "software_emergency_stop")
                return result

            monkeypatch.setattr(d.port, "get_active_alerts", during_check)
        else:
            original = d.port._send_estop_command

            def during_send(enabled):
                result = original(enabled)
                if not enabled:
                    _mixed_stop(d.port, "software_emergency_stop")
                return result

            monkeypatch.setattr(d.port, "_send_estop_command", during_send)
        assert not d.port.release_software_estop()
    assert not d.port.software_estop_release_pending
    assert d.port.software_estop_release_failed
    assert d.port.peek_safety_snapshot().risk_version == version
    d.port.update_ros_emergency_payload(_CLEAR_FRAME)
    assert d.port.peek_safety_snapshot().emergency_state.software_emergency_stop
    flags = [v for _, v in d.calls if type(v) is bool]
    assert flags == {"preflight": [], "rpc": [False, True], "accepted": [False]}[phase]


@pytest.mark.parametrize("stop", tuple(_CLEAR_FRAME))
def test_mixed_ros_stop_rejects_pre_stop_clear_frame_after_decode(stop):
    d = Device()
    assert d.port.trigger_software_estop() and d.port.release_software_estop()
    receipt = d.port._ros_receipt()
    d.now = 1
    _mixed_stop(d.port, stop)
    d.port.update_ros_emergency_payload(_CLEAR_FRAME, _receipt=receipt)
    snap = d.port.peek_safety_snapshot()
    assert getattr(snap.emergency_state, stop)
    assert not d.port.software_estop_release_pending
    assert snap.emergency_state.software_emergency_stop


def test_mixed_ros_stop_rejects_non_boolean_stop_bits_without_creating_risk():
    d = Device()
    assert d.port.health_check()
    before = d.port.peek_safety_snapshot()
    with pytest.raises(ValueError):
        d.port.update_ros_emergency_payload({
            "wired_emergency_stop": 1, "wireless_emergency_stop": "true",
            "software_emergency_stop": [True], "left_sensor_alarm": True,
        })
    assert d.port.peek_safety_snapshot() == before


def test_mixed_ros_stop_preserves_other_channels_without_refreshing_old_frame():
    d = Device()
    d.port.update_ros_emergency_payload({
        **_CLEAR_FRAME, "wired_emergency_stop": True, "lift_upper_limit_alarm": True,
    })
    old_event = d.port.pending_hardware_estop_id
    d.now = 4
    _mixed_stop(d.port, "wireless_emergency_stop")
    snap = d.port.peek_safety_snapshot()
    assert snap.hw_event_id and snap.hw_event_id != old_event
    assert snap.emergency_state.wired_emergency_stop
    assert snap.emergency_state.wireless_emergency_stop
    assert snap.emergency_state.active_ancillary_alarms == ("lift_upper_limit_alarm",)
    _mixed_stop(d.port, "wireless_emergency_stop")
    assert d.port.peek_safety_snapshot().risk_version == snap.risk_version
    assert not d.port.acknowledge_hardware_estop(old_event)
    d.now = 6
    current = d.port.get_emergency_state()
    assert current.wireless_emergency_stop and not current.wired_emergency_stop
    assert current.active_ancillary_alarms == ()
    assert d.port.pending_hardware_estop_id == snap.hw_event_id


@pytest.mark.parametrize("other", [None, 1, "true"])
def test_mixed_ros_stop_preserves_only_literal_positive_bits(other):
    d = Device()
    data = {"wired_emergency_stop": True, "software_emergency_stop": True}
    if other is not None:
        data["wireless_emergency_stop"] = other
    with pytest.raises(ValueError):
        d.port.update_ros_emergency_payload(data)
    snap = d.port.peek_safety_snapshot()
    assert snap.hw_event_id and snap.risk_version == 2
    state = snap.emergency_state
    assert state.wired_emergency_stop and state.software_emergency_stop
    assert not state.wireless_emergency_stop
    assert not d.port.release_software_estop()


def test_mixed_ros_stop_late_decode_cannot_clear_newer_risk():
    d = Device()

    def decode(msg):
        d.entered.set()
        assert d.resume.wait(5)
        return msg

    sub = Ros2EmergencySubscriber(d.port, decoder=decode)
    delayed = {**_CLEAR_FRAME, "wireless_emergency_stop": True, "tray_limit_alarm": 0}
    with ThreadPoolExecutor(1) as pool:
        old = pool.submit(sub._on_message, delayed)
        try:
            assert d.entered.wait(2)
            d.now = 1
            d.port.update_ros_emergency_payload({
                **_CLEAR_FRAME, "wired_emergency_stop": True, "left_sensor_alarm": True,
            })
        finally:
            d.resume.set()
        old.result(2)
    snap = d.port.peek_safety_snapshot()
    assert snap.risk_version == 2
    assert snap.emergency_state.wired_emergency_stop
    assert snap.emergency_state.wireless_emergency_stop
    assert snap.emergency_state.active_ancillary_alarms == ("left_sensor_alarm",)
    d.now = 5.5
    state = d.port.get_emergency_state()
    assert state.wired_emergency_stop and not state.wireless_emergency_stop


@pytest.mark.parametrize("field", _ROS_ALARMS)
def test_ros_alarm_isolated_and_strict(field):
    d = Device()
    decode = d.port.update_ros_emergency_payload
    single = decode({"data": {**_CLEAR_FRAME, field: True}})
    assert single.active_ancillary_alarms == (field,)
    assert not single.is_triggered
    assert all(single.model_dump()[key] is (key == field) for key in _ROS_ALARMS)
    assert decode({**_CLEAR_FRAME, field: False}).active_ancillary_alarms == ()
    decode({**_CLEAR_FRAME, field: True, "wired_emergency_stop": True})
    for bad in (0, 1, "false", None, [], {}):
        with pytest.raises(ValueError, match=field):
            decode({"data": {**_CLEAR_FRAME, field: bad}})
        observed = d.port.get_emergency_state()
        assert observed.wired_emergency_stop is True
        assert observed.active_ancillary_alarms == (field,)
    assert d.calls == []


def test_ros_alarms_preserved_during_latch_and_cleared_on_legacy_frame():
    d = Device()
    assert d.port.trigger_software_estop()
    frame = {**_CLEAR_FRAME, **dict.fromkeys(_ROS_ALARMS, True)}
    decoded = d.port.update_ros_emergency_payload(frame)
    assert not decoded.is_triggered and decoded.active_ancillary_alarms == _ROS_ALARMS
    decoded.tray_limit_alarm = False
    observed = d.port.get_emergency_state()
    assert observed.software_emergency_stop and observed.active_ancillary_alarms == _ROS_ALARMS
    assert d.port.peek_safety_snapshot().emergency_state.active_ancillary_alarms == _ROS_ALARMS
    assert d.port.update_ros_emergency_payload(_CLEAR_FRAME).active_ancillary_alarms == ()
    assert d.port.get_emergency_state().software_emergency_stop


@pytest.mark.parametrize("cause", ["supervisor", "expired", "green", "valid"])
def test_red_permission_at_handoff(monkeypatch, cause):
    revoked = threading.Event()
    log = []
    original = rpc_client._deliver

    def before_delivery(handoff):
        log.append("checked")
        if cause != "valid":
            revoked.set()
        return original(handoff)

    def send(method, url, payload, timeout):
        log.append((url.split("/")[-1], payload["trace_id"]))
        return RpcResponse(True, 200, {"is_sucess": True, "trace_id": "red_actual"})

    monkeypatch.setattr(rpc_client, "_deliver", before_delivery)
    audio = A3UAudioAdapter(rpc_client=AimDKRpcClient(transport=send), media_ready=lambda _: True)
    with audio.cancel_scope(revoked.is_set):
        result = audio.play_media_file("traffic_red_publicity.pcm", "red")
    print(cause, log, result)
    if cause == "valid":
        assert log == ["checked", ("PlayMediaFile", "red")]
        assert result == (True, "red_actual")
    else:
        assert log == ["checked"]
        assert result == (False, "CANCELLED")


@pytest.mark.parametrize("inflight", [False, True])
def test_release_loses_to_new_stop(monkeypatch, inflight):
    d = Device()
    assert d.port.trigger_software_estop()
    if inflight:
        d.block = False
    else:
        original = d.port._send_estop_command

        def pause(enabled, *args, **kwargs):
            if not enabled:
                d.entered.set()
                assert d.resume.wait(5)
            return original(enabled, *args, **kwargs)

        monkeypatch.setattr(d.port, "_send_estop_command", pause)
    with ThreadPoolExecutor(2) as pool:
        old = pool.submit(d.port.release_software_estop)
        try:
            assert d.entered.wait(2)
            assert pool.submit(d.port.trigger_software_estop).result(2)
            d.calls.append((0, "ESTOP_RETURN"))
        finally:
            d.resume.set()
        assert not old.result(2)
    print(d.calls)
    flags = [v for _, v in d.calls if type(v) is bool]
    assert flags == ([True, False, True, True] if inflight else [True, True])
    assert d.port.get_emergency_state().software_emergency_stop


@pytest.mark.parametrize("initial", ["cold", "clear", "hardware_only", "monitor_offline"])
def test_release_without_software_latch_sends_no_command(initial):
    d = Device()
    if initial == "hardware_only":
        d.port.update_ros_emergency_state(EmergencyState(wired_emergency_stop=True))
        d.port.update_ros_emergency_state(EmergencyState())
        assert d.port.acknowledge_hardware_estop(d.port.pending_hardware_estop_id)
    if initial == "monitor_offline":
        d.hds = LOST
        assert not d.port.health_check()
        assert d.port.get_emergency_state().software_emergency_stop
    elif initial != "cold":
        assert not d.port.get_emergency_state().is_triggered
    before = d.port.peek_safety_snapshot()
    assert d.port.release_software_estop() is False
    after = d.port.peek_safety_snapshot()
    if initial == "cold":
        assert after.healthy and not after.emergency_state.is_triggered
    else:
        assert after == before
    assert d.calls == [(0, "HDS")]


@pytest.mark.parametrize("source", ["command", "ros"])
def test_failed_release_needs_new_evidence_after_successful_retry(source):
    d = Device()
    if source == "command":
        assert d.port.trigger_software_estop()
    else:
        d.port.update_ros_emergency_state(EmergencyState(software_emergency_stop=True))
    d.reply = LOST
    assert d.port.release_software_estop() is False
    d.port.update_ros_emergency_state(EmergencyState())
    assert d.port.get_emergency_state().software_emergency_stop
    d.reply = OK
    assert d.port.release_software_estop()
    assert d.port.get_emergency_state().software_emergency_stop
    d.port.update_ros_emergency_state(EmergencyState())
    assert not d.port.get_emergency_state().is_triggered
    assert not d.port.release_software_estop()
    expected = [(0, True)] if source == "command" else []
    assert d.calls == expected + [(0, "HDS"), (0, False), (0, False)]


@pytest.mark.parametrize("confirm", ["ros", "hds", "on_retry"])
def test_release_once_until_next_software_stop(confirm):
    d = Device()
    assert d.port.trigger_software_estop()
    assert d.port.release_software_estop()
    d.now = 1
    assert not d.port.release_software_estop()
    assert d.port.get_emergency_state().software_emergency_stop
    if confirm == "ros":
        d.port.update_ros_emergency_state(EmergencyState())
    else:
        d.now = 6
        if confirm == "hds":
            assert not d.port.get_emergency_state().is_triggered
    # 重试本身可能读到解除后的第一份新 HDS，不能再次发送解除并重新锁存。
    assert not d.port.release_software_estop()
    assert not d.port.peek_safety_snapshot().emergency_state.is_triggered
    assert [t for t, flag in d.calls if flag == "HDS"] == ([0] if confirm == "ros" else [0, 6])
    assert d.port.trigger_software_estop()
    assert d.port.release_software_estop()
    assert [v for _, v in d.calls if type(v) is bool] == [True, False, True, False]


def test_release_duplicate_during_rpc_and_after_ack():
    d = Device()
    assert d.port.trigger_software_estop()
    d.block = False
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(d.port.release_software_estop)
        try:
            assert d.entered.wait(2)
            assert not pool.submit(d.port.release_software_estop).result(2)
        finally:
            d.resume.set()
        assert first.result(2)
    assert not d.port.release_software_estop()
    assert d.calls == [(0, True), (0, "HDS"), (0, False)]
    assert d.port.get_emergency_state().is_triggered


def test_release_failed_receipt_allows_retry_but_new_stop_invalidates_old_ack():
    d = Device()
    assert d.port.trigger_software_estop()
    d.reply = LOST
    assert not d.port.release_software_estop()
    d.port.update_ros_emergency_state(EmergencyState())
    assert d.port.get_emergency_state().is_triggered
    d.reply = OK
    assert d.port.release_software_estop()
    assert d.port.trigger_software_estop()
    d.port.update_ros_emergency_state(EmergencyState())
    assert d.port.get_emergency_state().is_triggered
    assert d.port.release_software_estop()
    d.port.update_ros_emergency_state(EmergencyState())
    assert not d.port.get_emergency_state().is_triggered
    assert [v for _, v in d.calls if type(v) is bool] == [True, False, False, True, False]


@pytest.mark.parametrize("channel", ["wired", "wireless"])
def test_active_ros_forbids_release(channel):
    d = Device()
    assert d.port.trigger_software_estop()
    d.port.update_ros_emergency_state(EmergencyState(**{channel + "_emergency_stop": True}))
    assert not d.port.release_software_estop(), d.calls
    assert (0, False) not in d.calls


@pytest.mark.parametrize("channel", ["wired", "wireless", "software"])
def test_pulse_and_repeated_edge(channel):
    d = Device()
    assert d.port.health_check()
    pulse = EmergencyState(**{channel + "_emergency_stop": True})
    d.port.update_ros_emergency_state(pulse)
    d.port.update_ros_emergency_state(EmergencyState())
    assert d.port.get_emergency_state().is_triggered
    first = d.port.peek_safety_snapshot()
    d.port.update_ros_emergency_state(pulse)
    second = d.port.peek_safety_snapshot()
    assert second.risk_version > first.risk_version
    assert second.snapshot_seq > first.snapshot_seq
    assert d.port.peek_safety_snapshot() == second
    print(first, second)
    if channel != "software":
        assert first.hardware_event_id and second.hardware_event_id
        assert not d.port.acknowledge_hardware_estop(first.hardware_event_id)
        d.port.acknowledge_critical_alerts(first.snapshot_seq)
        assert d.port.pending_hardware_estop_id == second.hardware_event_id
        assert d.port.acknowledge_hardware_estop(second.hardware_event_id)
        assert d.port.get_emergency_state().is_triggered
    assert d.calls == [(0, "HDS")]


def test_one_retry_per_event():
    d = Device()
    d.hds = d.reply = LOST
    assert not d.port.health_check()
    event = d.port.pending_software_estop_id
    assert event and not d.port.trigger_software_estop()
    d.reply = OK
    d.block = True
    with ThreadPoolExecutor(2) as pool:
        retry = pool.submit(d.port.trigger_software_estop)
        try:
            assert d.entered.wait(2)
            assert not pool.submit(d.port.trigger_software_estop).result(2)
            assert d.port.pending_software_estop_id == event
        finally:
            d.resume.set()
        assert retry.result(2)
    print(event, d.calls)
    assert d.calls == [(0, "HDS"), (0, True), (0, True)]
    assert d.port.pending_software_estop_id is None


@pytest.mark.parametrize("reply", [
    LOST, TimeoutError(), OK, RpcResponse(True, 200, {"state": 1}),
    RpcResponse(True, 200, {"state": "CommonState_SUCCESS", "task_id": True}),
    RpcResponse(True, 200, {"state": "unknown"}), RpcResponse(1, 200, {"state": "CommonState_FAILED"}),
    RpcResponse(True, 200, None), None,
])
def test_nav_unknown_blocks_another_dispatch(reply):
    registered = []

    def send(method, url, payload, timeout):
        registered.append((101 + len(registered), payload["target_id"]))
        if isinstance(reply, Exception):
            raise reply
        return reply

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    orch, ports = build_scenario_orchestrator(port_overrides={"nav": nav})
    assert orch.dispatch_patrol_waypoint(1, 7, "op", 10000) == (False, "")
    entry = ports["audit"].order[-1]
    print(registered, entry.result, orch.scene)
    assert entry.result == "UNCONFIRMED" and orch.scene == SceneMode.FAULT
    assert not nav.last_task_id
    with pytest.raises(RuntimeError):
        orch.dispatch_patrol_waypoint(1, 8, "op", 10100)
    assert registered == [(101, 7)]


@pytest.mark.parametrize("pose", [False, True])
@pytest.mark.parametrize(("reply", "reason"), [
    (LOST, "rpc_failed"),
    (RpcResponse(True, 200, {"state": "unexpected"}), "invalid_state"),
    (OK, "invalid_task_id"),
    (RpcResponse(True, 200, {**OK.data, "task_id": 0}), "invalid_task_id"),
])
def test_unknown_nav_preserves_first_request(pose, reply, reason):
    calls = []
    clock = [11.0]

    def send(method, url, data, timeout):
        calls.append(url.rsplit("/", 1)[1])
        clock[0] += 3
        data["map_id"] = 99
        if "pose" in data:
            data["pose"]["position"]["x"] = 99
        else:
            data["target_id"] = 99
        return reply

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send), monotonic_fn=lambda: clock[0])
    if pose:
        assert nav.navigate_to_pose2d(2, 1.5, -2, 0.25, 31) == (True, "")
    else:
        assert nav.navigate_to_goal(2, 201, 31) == (True, "")
    pending = nav._pending_nav
    assert pending.event_id and pending.submitted_at == 11.0 and pending.reason == reason
    assert pending.map_id == 2 and pending.requested_task_id == 31
    assert pending.target_id == (None if pose else 201)
    assert pending.pose == ((1.5, -2, 0.25) if pose else None)
    with pytest.raises(AttributeError):
        pending.map_id = 3
    assert not nav.health_check() and not nav.resume_task("31")
    assert nav.navigate_to_goal(2, 202) == (True, "")
    assert nav.navigate_to_pose2d(2, 0, 0, 0) == (True, "")
    assert nav._pending_nav is pending and nav._unknown_submission is True
    assert calls == ["PlanningNaviToPose2D" if pose else "PlanningNaviToGoal"]


def test_unknown_nav_concurrent_submit_keeps_first_event(caplog):
    entered, finish = threading.Event(), threading.Event()
    calls = []

    def send(method, url, payload, timeout):
        calls.append(payload["target_id"])
        entered.set()
        assert finish.wait(5)
        return LOST

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(nav.navigate_to_goal, 2, 201)
        try:
            assert entered.wait(2)
            assert pool.submit(nav.navigate_to_goal, 2, 202).result(2) == (False, "")
            assert nav._pending_nav is None
        finally:
            finish.set()
        assert first.result(2) == (True, "")
    pending = nav._pending_nav
    assert pending.target_id == 201 and pending.event_id in caplog.text
    assert nav.navigate_to_goal(2, 202) == (True, "")
    assert nav._pending_nav is pending and calls == [201]


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("pose", [False, True])
def test_inflight_nav_blocks_health_resume_and_redispatch(warm, pose):
    entered, finish = threading.Event(), threading.Event()
    calls = []

    def send(method, url, payload, timeout):
        op = url.rsplit("/", 1)[1]
        calls.append(op)
        if op == "ActionGetState":
            return RpcResponse(True, 200, {"state": "PncServiceState_IDLE"})
        if op == "ActionResume":
            return RpcResponse(True, 200, {**OK.data, "task_id": payload["task_id"]})
        entered.set()
        assert finish.wait(5)
        return LOST

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send), monotonic_fn=lambda: 0)
    if warm:
        assert nav.health_check()
    with ThreadPoolExecutor(1) as pool:
        if pose:
            first = pool.submit(nav.navigate_to_pose2d, 2, 1.5, -2, 0.25)
        else:
            first = pool.submit(nav.navigate_to_goal, 2, 201)
        try:
            assert entered.wait(2)
            healthy = nav.health_check()
            resumed = nav.resume_task("31")
            assert nav.navigate_to_goal(2, 202) == (False, "")
        finally:
            finish.set()
        assert first.result(2) == (True, "")
    assert (healthy, resumed) == (False, False)
    pending = nav._pending_nav
    assert pending.map_id == 2 and pending.event_id and pending.reason == "rpc_failed"
    assert pending.target_id == (None if pose else 201)
    assert pending.pose == ((1.5, -2, 0.25) if pose else None)
    assert not nav.health_check() and not nav.resume_task("31")
    assert nav.navigate_to_goal(2, 202) == (True, "")
    assert nav._pending_nav is pending
    op = "PlanningNaviToPose2D" if pose else "PlanningNaviToGoal"
    assert calls == (["ActionGetState"] if warm else []) + [op]


class ResumeRig:
    """任务 31 已暂停。在传输前或设备回执前分别挂起恢复请求。"""

    def __init__(self, monkeypatch, stage):
        self.entered = threading.Event()
        self.finish = threading.Event()
        self.calls = []
        self.reply = RpcResponse(True, 200, {**OK.data, "task_id": "31"})
        self.resume_reply = self.reply
        self.pause_reply = self.reply
        self.stage = stage
        client = AimDKRpcClient(transport=self.send)
        self.nav = A3UNavAdapter(rpc_client=client, monotonic_fn=lambda: 0)
        assert self.nav.navigate_to_goal(2, 200) == (True, "31")
        assert self.nav.pause_task("31")
        assert self.nav.get_task_state("31") is NavTaskState.PAUSED
        self.calls.clear()
        request = client._request
        deliver = rpc_client._deliver

        def before_request(method, url, *args, **kwargs):
            if self.stage == "request" and url.endswith("/ActionResume"):
                self.wait()
            return request(method, url, *args, **kwargs)

        def before_delivery(handoff):
            if self.stage == "handoff":
                self.wait()
            return deliver(handoff)

        monkeypatch.setattr(client, "_request", before_request)
        monkeypatch.setattr(rpc_client, "_deliver", before_delivery)

    def wait(self):
        self.entered.set()
        assert self.finish.wait(5)

    def send(self, method, url, payload, timeout):
        op = url.rsplit("/", 1)[1]
        self.calls.append((op, payload.get("target_id", payload["task_id"])))
        if op == "ActionGetState":
            return RpcResponse(True, 200, {"task_id": 31, "state": NavTaskState.PAUSED.value})
        if op.startswith("PlanningNavi") and payload.get("target_id") != 200:
            return LOST
        if op == "ActionResume":
            if self.stage == "sent":
                self.wait()
            return self.resume_reply
        if op == "ActionCancel":
            return RpcResponse(True, 200, {**OK.data, "task_id": payload["task_id"]})
        if op == "ActionPause":
            return self.pause_reply
        return self.reply


@pytest.mark.parametrize("pose", [False, True])
def test_new_submission_revokes_unsent_resume(monkeypatch, pose):
    rig = ResumeRig(monkeypatch, "request")
    nav = rig.nav
    with ThreadPoolExecutor(2) as pool:
        old = pool.submit(nav.resume_task, "31")
        try:
            assert rig.entered.wait(2)
            if pose:
                new = pool.submit(nav.navigate_to_pose2d, 2, 1.5, -2, 0.25)
            else:
                new = pool.submit(nav.navigate_to_goal, 2, 201)
            assert new.result(2) == (True, "")
            pending = nav._pending_nav
            assert pending and not nav.health_check()
            assert not nav.resume_task("31")
        finally:
            rig.finish.set()
        assert old.result(2) is False
    assert nav._pending_nav is pending and nav.last_task_id == "31"
    assert nav.get_task_state("31") is NavTaskState.PAUSED
    assert rig.calls == ([("PlanningNaviToPose2D", 0)] if pose else [("PlanningNaviToGoal", 201)])


@pytest.mark.parametrize("stage", ["request", "handoff", "sent"])
@pytest.mark.parametrize("cancel", [False, True])
def test_stop_preempts_resume_without_waiting_for_rpc(monkeypatch, stage, cancel):
    rig = ResumeRig(monkeypatch, stage)
    nav = rig.nav
    with ThreadPoolExecutor(2) as pool:
        old = pool.submit(nav.resume_task, "31")
        try:
            assert rig.entered.wait(2)
            stop = nav.cancel_task if cancel else nav.pause_task
            assert pool.submit(stop, "31").result(2)
        finally:
            rig.finish.set()
        assert old.result(2) is False
    expected = [("ActionResume", 31)] if stage == "sent" else []
    expected.append(("ActionCancel" if cancel else "ActionPause", 31))
    assert nav.get_task_state("31") is (NavTaskState.IDLE if cancel else NavTaskState.PAUSED)
    assert nav.last_task_id == ("" if cancel else "31")
    assert rig.calls == expected


@pytest.mark.parametrize("stage", ["handoff", "sent"])
def test_resume_reserves_dispatch_until_settled(monkeypatch, stage):
    rig = ResumeRig(monkeypatch, stage)
    nav = rig.nav
    with ThreadPoolExecutor(2) as pool:
        old = pool.submit(nav.resume_task, "31")
        try:
            assert rig.entered.wait(2)
            assert not nav.health_check()
            assert pool.submit(nav.resume_task, "31").result(2) is False
            assert pool.submit(nav.navigate_to_goal, 2, 201).result(2) == (False, "")
            assert nav.navigate_to_pose2d(2, 1, 2, 0) == (False, "")
        finally:
            rig.finish.set()
        assert old.result(2) is True
    assert nav.get_task_state("31") is NavTaskState.UNDEFINED  # 尚无恢复后的同号查询
    assert nav.navigate_to_goal(2, 201) == (True, "")
    assert rig.calls == [("ActionResume", 31), ("PlanningNaviToGoal", 201)]


@pytest.mark.parametrize("reply", [
    LOST, OK, RpcResponse(True, 200, {**OK.data, "task_id": "32"}),
])
def test_unconfirmed_resume_needs_matching_cancel(monkeypatch, reply):
    rig = ResumeRig(monkeypatch, "direct")
    rig.resume_reply = reply
    nav = rig.nav
    assert not nav.resume_task("31")
    assert nav.last_task_id == "31" and not nav.health_check()
    assert nav.cancel_task("32")
    assert not nav.resume_task("31")
    assert nav.navigate_to_goal(2, 201) == (False, "")
    assert nav.cancel_task("31") and not nav.last_task_id
    assert nav.navigate_to_goal(2, 201) == (True, "")
    assert rig.calls == [
        ("ActionResume", 31), ("ActionCancel", 32), ("ActionCancel", 31),
        ("PlanningNaviToGoal", 201),
    ]


@pytest.mark.parametrize("control", ["pause_failed", "paused", "other_cancel"])
def test_only_matching_cancel_can_clear_resume_timeout(monkeypatch, control):
    rig = ResumeRig(monkeypatch, "sent")
    rig.resume_reply = LOST
    if control == "pause_failed":
        rig.pause_reply = LOST
    nav = rig.nav
    with ThreadPoolExecutor(2) as pool:
        old = pool.submit(nav.resume_task, "31")
        try:
            assert rig.entered.wait(2)
            if control == "other_cancel":
                assert pool.submit(nav.cancel_task, "32").result(2)
            else:
                assert pool.submit(nav.pause_task, "31").result(2) is (control == "paused")
        finally:
            rig.finish.set()
        assert old.result(2) is False
    assert not nav.health_check()
    assert nav.navigate_to_goal(2, 201) == (False, "")
    assert nav.cancel_task("31")
    assert nav.navigate_to_goal(2, 201) == (True, "")


def test_confirmed_cancel_before_late_resume_timeout_stays_settled(monkeypatch):
    rig = ResumeRig(monkeypatch, "sent")
    rig.resume_reply = LOST
    nav = rig.nav
    with ThreadPoolExecutor(2) as pool:
        old = pool.submit(nav.resume_task, "31")
        try:
            assert rig.entered.wait(2)
            assert pool.submit(nav.cancel_task, "31").result(2)
            assert nav.navigate_to_goal(2, 201) == (False, "")
        finally:
            rig.finish.set()
        assert old.result(2) is False
    assert not nav.last_task_id
    assert nav.navigate_to_goal(2, 201) == (True, "")
    assert rig.calls == [("ActionResume", 31), ("ActionCancel", 31), ("PlanningNaviToGoal", 201)]


def test_matching_explicit_resume_rejection_releases_dispatch(monkeypatch):
    rig = ResumeRig(monkeypatch, "direct")
    rig.resume_reply = RpcResponse(True, 200, {"state": "CommonState_FAILED", "task_id": 31})
    assert not rig.nav.resume_task("31")
    assert rig.nav.get_task_state("31") is NavTaskState.PAUSED
    assert rig.nav.navigate_to_goal(2, 201) == (True, "")
    assert rig.calls == [("ActionResume", 31), ("PlanningNaviToGoal", 201)]


def test_revoked_resume_cleanup_does_not_free_new_dispatch(monkeypatch):
    rig = ResumeRig(monkeypatch, "request")
    nav = rig.nav
    sent, finish = threading.Event(), threading.Event()

    def wait_for_reply():
        sent.set()
        assert finish.wait(5)

    with ThreadPoolExecutor(2) as pool:
        old = pool.submit(nav.resume_task, "31")
        try:
            assert rig.entered.wait(2)
            assert nav.pause_task("31")
            # 第一笔还卡在传输前，第二笔已经交付。旧线程退出不能释放第二笔。
            monkeypatch.setattr(rig, "wait", wait_for_reply)
            rig.stage = "sent"
            current = pool.submit(nav.resume_task, "31")
            assert sent.wait(2)
            rig.finish.set()
            assert old.result(2) is False
            assert not nav.health_check()
            assert nav.navigate_to_goal(2, 201) == (False, "")
        finally:
            rig.finish.set()
            finish.set()
        assert current.result(2) is True
    assert rig.calls == [("ActionPause", 31), ("ActionResume", 31)]


def test_health_reply_arriving_during_navigation_submission_is_not_ready():
    probing, submitting = threading.Event(), threading.Event()
    finish_probe, finish_submit = threading.Event(), threading.Event()
    calls = []

    def send(method, url, payload, timeout):
        calls.append(url.rsplit("/", 1)[1])
        if url.endswith("/ActionGetState"):
            probing.set()
            assert finish_probe.wait(5)
            return RpcResponse(True, 200, {"state": "PncServiceState_IDLE"})
        submitting.set()
        assert finish_submit.wait(5)
        return LOST

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    with ThreadPoolExecutor(2) as pool:
        probe = pool.submit(nav.health_check)
        try:
            assert probing.wait(2)
            first = pool.submit(nav.navigate_to_goal, 2, 201)
            assert submitting.wait(2)
            finish_probe.set()
            assert probe.result(2) is False
        finally:
            finish_probe.set()
            finish_submit.set()
        assert first.result(2) == (True, "")
    assert not nav.health_check()
    assert calls == ["ActionGetState", "PlanningNaviToGoal"]


@pytest.mark.parametrize("outcome", ["cancelled", "cancel_timeout", "wrong_id", "unknown"])
def test_takeover_settles_late_nav_without_reviving_patrol(outcome):
    entered, finish = threading.Event(), threading.Event()
    calls = []
    accepted = RpcResponse(True, 200, {**OK.data, "task_id": "9001"})

    def send(method, url, payload, timeout):
        op = url.rsplit("/", 1)[1]
        calls.append((op, payload.get("target_id", payload["task_id"])))
        if op == "PlanningNaviToGoal":
            entered.set()
            assert finish.wait(5)
            return LOST if outcome == "unknown" else accepted
        if op == "ActionCancel":
            if outcome == "wrong_id":
                return RpcResponse(True, 200, {**OK.data, "task_id": "9002"})
            return LOST if outcome == "cancel_timeout" else accepted
        if op == "ActionGetState":
            return RpcResponse(True, 200, {"state": "PncServiceState_IDLE"})
        return LOST

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send), monotonic_fn=lambda: 0)
    orch, ports = build_scenario_orchestrator(port_overrides={"nav": nav})
    with ThreadPoolExecutor(1) as pool:
        old = pool.submit(orch.dispatch_patrol_waypoint, 2, 201, "staff_01", 10000)
        try:
            assert entered.wait(2)
            orch.takeover_manual("staff_01", "接管", 10100)
            assert not nav.health_check()
            # #43 支持按事件复核。旧版编排没有在途登记和事件参数。
            if hasattr(orch, "pending_recovery_event_id"):
                event = orch.pending_recovery_event_id
                assert not orch.confirm_recovery("staff_01", "在途", 10200, event_id=event)
                assert orch.scene == SceneMode.MANUAL_OVERRIDE
        finally:
            finish.set()
        with pytest.raises(RuntimeError):
            old.result(2)
    assert not any(
        e.category == "patrol_nav" and e.result in ("ACCEPTED", "RUNNING")
        for e in ports["audit"].order
    )
    assert orch.scene != SceneMode.PATROL
    expected = [("PlanningNaviToGoal", 201)]
    if outcome == "unknown":
        assert nav._pending_nav.target_id == 201 and not nav.last_task_id
    else:
        expected.append(("ActionCancel", 9001))
        assert nav.last_task_id == ("" if outcome == "cancelled" else "9001")
    assert calls == expected
    if hasattr(orch, "pending_recovery_event_id"):
        recovered = orch.confirm_recovery(
            "staff_01", "结算复检", 11000, event_id=orch.pending_recovery_event_id,
        )
        assert recovered is (outcome == "cancelled")
        if recovered:
            assert orch.scene == SceneMode.IDLE and not orch.active_nav_task_id
    if outcome == "cancelled":
        assert nav.health_check()
        assert calls == expected + [("ActionGetState", 0)]
    else:
        assert not nav.health_check()
        assert not nav.resume_task("9001")
        assert nav.navigate_to_goal(2, 202) == (outcome == "unknown", "")
        assert calls == expected


def test_unknown_nav_independent_of_known_task_cancel():
    replies = iter([
        RpcResponse(True, 200, {"state": "CommonState_FAILED"}),
        RpcResponse(True, 200, {**OK.data, "task_id": 81}),
        LOST,
        RpcResponse(True, 200, {**OK.data, "task_id": 82}),
        RpcResponse(True, 200, {**OK.data, "task_id": 81}),
    ])
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=lambda *_: next(replies)))
    assert nav.navigate_to_goal(2, 199) == (False, "")
    assert nav.navigate_to_goal(2, 200) == (True, "81")
    assert nav._pending_nav is None
    assert nav.navigate_to_goal(2, 201) == (True, "")
    pending = nav._pending_nav
    assert pending.target_id == 201 and nav.last_task_id == "81"
    assert not nav.cancel_task("81")
    assert nav.cancel_task("81") and not nav.last_task_id
    assert nav._pending_nav is pending and not nav.health_check()
    assert nav.navigate_to_goal(2, 202) == (True, "")


def test_nav_cancel_per_id():
    calls = []
    replies = iter([
        RpcResponse(True, 200, {"state": "CommonState_FAILED"}),
        RpcResponse(True, 200, {**OK.data, "task_id": "101"}),
        LOST, None, RpcResponse(True, 200, {**OK.data, "task_id": "102"}),
        RpcResponse(True, 200, {**OK.data, "task_id": "101"}),
    ])

    def send(method, url, payload, timeout):
        calls.append((url.split("/")[-1], payload["task_id"]))
        return next(replies)

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    assert nav.navigate_to_goal(1, 1) == (False, "")
    assert nav.navigate_to_pose2d(1, 0, 0, 0) == (True, "101")
    assert not nav.cancel_task("101")
    assert not nav.cancel_task("101")
    assert nav.cancel_task("102")
    assert nav.last_task_id == "101"
    assert nav.navigate_to_goal(1, 3) == (False, "")
    assert not nav.resume_task("101")
    assert nav.cancel_task("101") and not nav.last_task_id
    print(calls)
    assert [v for _, v in calls] == [0, 0, 101, 101, 102, 101]


@pytest.mark.parametrize("reply", [
    LOST, RpcResponse(True, 200, {"state": 1, "is_sucess": 1}),
    RpcResponse(True, 200, {"is_sucess": True}), None,
    RpcResponse(True, 200, {"state": "CommonState_FAILED", "is_sucess": False}),
    RpcResponse(1, 200, {**OK.data, "is_sucess": True, "trace_id": "bad"}),
])
def test_strict_motion_and_voice(reply):
    calls = []

    def send(method, url, payload, timeout):
        calls.append(url.split("/")[-1])
        return reply

    client = AimDKRpcClient(transport=send)
    motion = A3UMotionAdapter(rpc_client=client)
    audio = A3UAudioAdapter(rpc_client=client)
    if reply is not None and reply.data.get("state") == "CommonState_FAILED":
        assert motion.play_motion("sample", 1000) is False
    else:
        with pytest.raises(MotionUnconfirmedError, match="动作.*未确认"):
            motion.play_motion("sample", 1000)
        assert motion.pending_motion_id == "sample"
    assert not motion.last_motion_id
    result = audio.play_tts("测试", "req")
    print(calls, result)
    rejected = reply and reply.data.get("is_sucess") is False
    assert result == (False, "req" if rejected else "UNCONFIRMED")
    assert calls == ["SendMotionCommand", "PlayTTS"]


def test_unknown_survives_successful_software_stop():
    registered = []

    def send(method, url, payload, timeout):
        registered.append((101 + len(registered), payload.get("target_id")))
        return LOST

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    assert nav.navigate_to_goal(1, 2) == (True, "")
    assert Device().port.trigger_software_estop()
    assert nav.navigate_to_pose2d(1, 0, 0, 0) == (True, "")
    assert registered == [(101, 2)]


def test_initial_snapshot_contract():
    from contracts import models

    d = Device()
    snap = d.port.peek_safety_snapshot()
    assert type(snap.snapshot_seq) is int and snap.snapshot_seq == 1
    assert not snap.healthy and not d.calls
    assert snap == d.port.peek_safety_snapshot()
    if hasattr(models, "SafetySnapshot"):
        assert isinstance(snap, models.SafetySnapshot)
        models.SafetySnapshot.model_validate(snap.model_dump())


def test_port_declares_hds_gate():
    d = Device()
    assert d.port.has_internal_rate_limit is True
    for d.now in (0, 4.999, 5):
        assert d.port.get_safety_snapshot().hds_rate_limited is True
    assert d.calls == [(0, "HDS"), (5, "HDS")]


@pytest.mark.parametrize("pose_first", [True, False])
def test_nav_post_exception_latches_unknown(monkeypatch, pose_first):
    client = AimDKRpcClient()
    calls = []

    def fail(url, payload):
        calls.append(url)
        raise RuntimeError("lost after send")

    monkeypatch.setattr(client, "post_json", fail)
    nav = _standard_nav_with_proof(client, 1)

    def goal():
        return nav.navigate_to_goal(1, 7)

    def pose():
        return nav.navigate_to_pose2d(1, 0, 0, 0)

    for submit in ((pose, goal) if pose_first else (goal, pose)):
        assert submit() == (True, "")
    assert len(calls) == 1 and not nav.last_task_id
    assert nav._pending_nav.reason == "rpc_exception"
    assert nav._pending_nav.target_id == (None if pose_first else 7)


@pytest.mark.parametrize("raises", [False, True])
def test_compensating_stop_blocks_ack(monkeypatch, raises):
    d = Device()
    assert d.port.trigger_software_estop()
    original = d.port._send_estop_command

    def send(enabled):
        if not enabled:
            assert original(False)
            d.port.update_ros_emergency_state(EmergencyState(wired_emergency_stop=True))
            return True
        d.entered.set()
        assert d.resume.wait(3)
        if raises:
            raise RuntimeError("lost stop response")
        return True

    monkeypatch.setattr(d.port, "_send_estop_command", send)
    with ThreadPoolExecutor(1) as pool:
        release = pool.submit(d.port.release_software_estop)
        try:
            assert d.entered.wait(2)
            event = d.port.pending_hardware_estop_id
            seq = d.port.peek_safety_snapshot().snapshot_seq
            assert event and d.port.acknowledge_hardware_estop(event) is False
            assert d.port.acknowledge_critical_alerts(seq) is False
        finally:
            d.resume.set()
        if raises:
            with pytest.raises(RuntimeError):
                release.result(2)
        else:
            assert release.result(2) is False
    assert d.port.pending_hardware_estop_id == event
    assert d.port.peek_safety_snapshot().emergency_state.software_emergency_stop
    monkeypatch.setattr(d.port, "_send_estop_command", original)
    assert d.port.trigger_software_estop()
    assert d.port.acknowledge_hardware_estop(event)


def test_cache_guard_and_hds_boundary():
    d = Device()
    orch, _ = build_scenario_orchestrator(port_overrides={"safety": d.port})
    assert not d.port.peek_safety_snapshot().healthy
    assert orch.run_self_check(10000, "op").passed
    for d.now in (4.999, 5):
        barrier = threading.Barrier(5)

        def run(reader):
            barrier.wait(3)
            return reader()

        readers = [
            d.port.health_check, d.port.get_safety_snapshot, d.port.get_active_alerts,
            lambda: orch.poll_safety_monitors(15000, force_consume=True),
            lambda: orch.run_self_check(15000, "op"),
        ]
        with ThreadPoolExecutor(5) as pool:
            tasks = [pool.submit(run, fn) for fn in readers]
            for task in tasks:
                task.result(4)
        expected = [0] if d.now < 5 else [0, 5]
        assert [t for t, op in d.calls if op == "HDS"] == expected
        snapshot = d.port.peek_safety_snapshot()
        assert snapshot.healthy and snapshot.hds_rate_limited
        assert snapshot == d.port.peek_safety_snapshot()
    d.now = 10
    before = d.port.peek_safety_snapshot()
    assert d.port.trigger_software_estop()
    assert d.port.trigger_software_estop()
    assert d.port.peek_safety_snapshot().risk_version > before.risk_version
    print(d.calls)
    assert d.calls == [(0, "HDS"), (5, "HDS"), (10, True), (10, True)]


def test_cache_detects_wire_during_audio_health():
    d = Device()
    orch, ports = build_scenario_orchestrator(port_overrides={"safety": d.port})

    def audio_health():
        d.entered.set()
        assert d.resume.wait(5)
        return True

    ports["audio"].health_check = audio_health
    with ThreadPoolExecutor(1) as pool:
        check = pool.submit(orch.run_self_check, 10000, "op")
        try:
            assert d.entered.wait(2)
            before = d.port.peek_safety_snapshot()
            d.port.update_ros_emergency_state(EmergencyState(wired_emergency_stop=True))
            after = d.port.peek_safety_snapshot()
            assert after.risk_version > before.risk_version
            assert after.emergency_state.wired_emergency_stop and after.hardware_event_id
            assert d.calls == [(0, "HDS")]
        finally:
            d.resume.set()
        print("self_check", check.result(2).passed, before, after)


def test_two_outages_have_distinct_ordered_ids():
    d = Device()
    ids = []
    for d.now, d.hds in [(0, LOST), (5, CLEAR), (10, LOST), (15, CLEAR)]:
        snap = d.port.get_safety_snapshot()
        print(d.now, snap.snapshot_seq, snap.risk_version, snap.software_event_id)
        if d.hds is LOST:
            assert snap.software_event_id and not snap.healthy
            ids.append((snap.software_event_id, snap.risk_version))
            assert d.port.trigger_software_estop()
        else:
            assert snap.healthy and not snap.software_event_id
    assert ids[0][0] != ids[1][0] and ids[0][1] < ids[1][1]
    assert d.calls == [(0, "HDS"), (0, True), (5, "HDS"), (10, "HDS"), (10, True), (15, "HDS")]


@pytest.mark.parametrize("phase", ["before_ack", "expired"])
def test_delayed_decoder_cannot_prove_release(phase):
    d = Device()
    assert d.port.trigger_software_estop()
    assert d.port.health_check()

    def decode(msg):
        d.entered.set()
        assert d.resume.wait(4)
        return msg

    bridge = Ros2EmergencySubscriber(d.port, decoder=decode)
    if phase == "expired":
        assert d.port.release_software_estop()
    with ThreadPoolExecutor(1) as pool:
        frame = pool.submit(bridge._on_message, EmergencyState().model_dump())
        try:
            assert d.entered.wait(2)
            if phase == "before_ack":
                assert d.port.release_software_estop()
            else:
                d.now = 6
        finally:
            d.resume.set()
        frame.result(2)
    assert d.port.peek_safety_snapshot().emergency_state.software_emergency_stop
    assert d.calls == [(0, True), (0, "HDS"), (0, False)]
    bridge._on_message(EmergencyState().model_dump())
    assert not d.port.peek_safety_snapshot().emergency_state.is_triggered
