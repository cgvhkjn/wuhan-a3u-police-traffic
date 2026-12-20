"""#43 离线反例。只有假传输记录的命令才算实际派发。"""

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from adapters import (
    A3UAudioAdapter, A3UMotionAdapter, A3UNavAdapter, A3USafetyAdapter, AimDKRpcClient,
    MotionUnconfirmedError, RpcResponse, rpc_client,
)
from contracts.models import EmergencyState, SceneMode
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
    nav = A3UNavAdapter(rpc_client=client)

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
    from adapters import Ros2EmergencySubscriber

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
