"""双站动作交付与核销。只使用内存传输，区分命令、复位和实际播音。"""

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from adapters import (
    A3UAudioAdapter, A3UMotionAdapter, A3UNavAdapter, AimDKRpcClient,
    OfflineSpeechAdapter, RpcResponse,
    MotionUnconfirmedError, SimMotionAdapter, build_adapters_from_site_config, rpc_client,
)
from contracts.models import NavTaskState, SceneMode
from orchestrator.sync_executor import SyncExecutionReceipt
from tests.scenarios.helpers import build_scenario_orchestrator
from tests.unit.test_adapters_offline_admission import RED, SITES, _config

OK = RpcResponse(True, 200, {"state": "CommonState_SUCCESS"})
REJECTED = RpcResponse(True, 200, {"state": "CommonState_FAILED"})
LOST = RpcResponse(False, 0, error="timeout")


class Station:
    def __init__(self, site, root, reply=OK):
        self.reply = reply
        self.calls = []
        self.entered = threading.Event()
        self.resume = threading.Event()
        self.block_sent = False
        self.reset_reply = OK
        (root / RED).write_bytes(bytes(16))
        self.bundle = build_adapters_from_site_config(
            _config(site), rpc_client=AimDKRpcClient(transport=self.send),
            offline_speech_port=OfflineSpeechAdapter(root, simulation_only=True),
        )
        self.motion = self.bundle.motion_port
        self.orch, self.ports = build_scenario_orchestrator(site, port_overrides={
            "motion": self.motion, "audio": self.bundle.audio_port,
        })

    def wait(self):
        self.entered.set()
        assert self.resume.wait(5)

    def send(self, method, url, payload, timeout):
        op = url.rsplit("/", 1)[1]
        if op == "SendMotionCommand":
            reset = payload["cmd_reset"]
            self.calls.append(("reset" if reset else "play", payload["motion_id"]))
            if reset:
                return self.reset_reply
            if self.block_sent:
                self.wait()
            if isinstance(self.reply, Exception):
                raise self.reply
            return self.reply
        self.calls.append((op, payload.get("trace_id")))
        if op == "StopPlay":
            return RpcResponse(True, 200, {"is_success": True})
        if op == "PlayMediaFile":
            return RpcResponse(True, 200, {"is_sucess": True, "trace_id": payload["trace_id"]})
        if op == "GetAction":
            info = {"current_action": "MotionControlAction_MOTION"}
            return RpcResponse(True, 200, {"info": info})
        if op == "GetAudioStatus":
            return RpcResponse(True, 200, {"tts_status": {"tts_status": "TTSStatusType_NOTInQue"}})
        return OK

    def stop(self, kind):
        if kind == "estop":
            self.orch.trigger_estop("test", 10100, "qa")
        elif kind == "manual":
            self.orch.takeover_manual("qa", "test", 10100)
        elif kind == "stop":
            self.orch.stop_current_execution("qa", 10100)
        self.calls.append(("returned", kind))


@pytest.mark.parametrize("site", SITES)
@pytest.mark.parametrize("kind", ["stop", "manual", "estop", "control"])
@pytest.mark.parametrize("stage", ["preflight", "guard", "handoff", "sent"])
def test_station_motion_boundary(tmp_path, monkeypatch, site, kind, stage):
    s = Station(site, tmp_path)
    if stage == "preflight":
        audio = s.bundle.audio_port
        ready = audio._media_ready

        def first_check(name):
            if not s.entered.is_set():
                s.wait()
            return ready(name)

        monkeypatch.setattr(audio, "_media_ready", first_check)
    elif stage == "guard":
        guard = s.motion._media_guard

        def after_guard(key):
            allowed = guard(key)
            s.wait()
            return allowed

        monkeypatch.setattr(s.motion, "_media_guard", after_guard)
    elif stage == "handoff":
        deliver = rpc_client._deliver

        def before_send(handoff):
            if not s.entered.is_set():
                s.wait()
            return deliver(handoff)

        monkeypatch.setattr(rpc_client, "_deliver", before_send)
    else:
        s.block_sent = True

    with ThreadPoolExecutor(2) as pool:
        result = pool.submit(s.orch.handle_traffic_publicity_step, 10000)
        try:
            assert s.entered.wait(2)
            pool.submit(s.stop, kind).result(timeout=2)
        finally:
            s.resume.set()
        if kind == "control":
            assert result.result(2).executed
        else:
            with pytest.raises(RuntimeError, match="急停|接管|控制状态|抢占|中止"):
                result.result(2)
    ops = [op for op, _ in s.calls]
    print(site.name, kind, stage, s.calls)
    assert ops.count("play") == int(kind == "control" or stage == "sent")
    assert ops.count("PlayMediaFile") == int(kind == "control")
    if kind != "control":
        assert "reset" in ops[:ops.index("returned")]
        if stage == "sent":
            assert ops.index("play") < ops.index("returned")
            assert ("reset", s.calls[ops.index("play")][1]) in s.calls[ops.index("returned") + 1:]


@pytest.mark.parametrize("site", SITES)
@pytest.mark.parametrize("reply", [TimeoutError(), LOST, RpcResponse(True, 200, {})])
def test_station_unconfirmed_no_voice_or_redispatch(tmp_path, site, reply):
    s = Station(site, tmp_path, reply)
    if hasattr(SyncExecutionReceipt, "motion_unknown"):
        decision = s.orch.handle_traffic_publicity_step(10000)
        assert not decision.executed and decision.receipt.motion_unknown
        assert s.orch.scene == SceneMode.FAULT
        assert s.ports["audit"].order[-1].result == "UNCONFIRMED"
    else:
        # 旧执行器没有未知回执字段，异常必须中断调用，禁止继续播音。
        with pytest.raises(MotionUnconfirmedError):
            s.orch.handle_traffic_publicity_step(10000)
    with pytest.raises(RuntimeError):
        s.orch.handle_traffic_publicity_step(10100)
    print(site.name, repr(reply), s.calls, [e.result for e in s.ports["audit"].order])
    assert [op for op, _ in s.calls if op in ("play", "PlayMediaFile", "PlayTTS")] == ["play"]
    target = s.motion.pending_motion_id
    assert target and not s.motion.health_check()
    s.reset_reply = LOST
    assert not s.motion.reset_motion(target)
    s.reset_reply = OK
    assert s.motion.reset_motion("other")
    assert s.motion.pending_motion_id == target
    assert s.motion.reset_motion(target)
    assert not s.motion.pending_motion_id and s.motion.health_check()
    s.reply = OK
    assert s.bundle.audio_port.media_ready(RED)
    assert s.motion.play_motion(target, 100)
    assert [op for op, _ in s.calls].count("play") == 2


@pytest.mark.parametrize("site", SITES)
def test_station_explicit_rejection_is_not_unknown(tmp_path, site):
    s = Station(site, tmp_path, REJECTED)
    decision = s.orch.handle_traffic_publicity_step(10000)
    assert decision.receipt.motion_accepted is False
    assert not getattr(decision.receipt, "motion_unknown", False)
    assert not s.motion.pending_motion_id
    assert [op for op, _ in s.calls].count("play") == 1
    print(site.name, "rejected", s.calls, [e.result for e in s.ports["audit"].order])
    s.reply = OK
    assert s.bundle.audio_port.media_ready(RED)
    assert s.motion.play_motion(decision.receipt.motion_id, 100)


@pytest.mark.parametrize("site", SITES)
def test_station_documented_failure_matches_legacy_rejection(tmp_path, site):
    outcomes = []
    for reply in (REJECTED, RpcResponse(True, 200, {"state": "CommonState_FAILURE"})):
        station = Station(site, tmp_path, reply)
        result = station.orch.handle_traffic_publicity_step(10000)
        assert result.receipt.motion_accepted is False
        assert not getattr(result.receipt, "motion_unknown", False)
        assert not station.motion.pending_motion_id
        ops = [op for op, _ in station.calls if op in ("play", "PlayMediaFile", "PlayTTS")]
        assert ops.count("play") == 1
        outcomes.append((ops, result.executed, [e.result for e in station.ports["audit"].order]))
    assert outcomes[0] == outcomes[1]


@pytest.mark.parametrize("state", ["CommonState_FAILURE", "CommonState_FAILED"])
def test_motion_rejection_allows_only_caller_initiated_retry(state):
    calls = []
    replies = iter([RpcResponse(True, 200, {"state": state}), OK])

    def send(method, url, payload, timeout):
        calls.append((payload["motion_id"], payload["cmd_reset"]))
        return next(replies)

    motion = A3UMotionAdapter(rpc_client=AimDKRpcClient(transport=send))
    assert motion.play_motion("first", 100) is False
    assert not motion.pending_motion_id and not motion.last_motion_id
    assert calls == [("first", False)]
    assert motion.play_motion("next", 100) is True
    assert motion.last_motion_id == "next"
    assert calls == [("first", False), ("next", False)]


@pytest.mark.parametrize(
    "ok, status, error", [(False, 504, ""), (True, 503, ""), (True, 200, "lost")],
)
def test_untrusted_motion_failure_keeps_pending_target(ok, status, error):
    calls = []

    def send(method, url, payload, timeout):
        calls.append((payload["motion_id"], payload["cmd_reset"]))
        if payload["cmd_reset"]:
            return OK
        return RpcResponse(ok, status, {"state": "CommonState_FAILURE"}, error=error)

    motion = A3UMotionAdapter(rpc_client=AimDKRpcClient(transport=send))
    with pytest.raises(MotionUnconfirmedError):
        motion.play_motion("first", 100)
    assert motion.reset_motion("other")
    assert motion.pending_motion_id == "first"
    with pytest.raises(MotionUnconfirmedError):
        motion.play_motion("next", 100)
    assert motion.reset_motion("first") and not motion.pending_motion_id
    assert calls == [("first", False), ("other", True), ("first", True)]


def test_failed_cancel_check_prevents_motion():
    calls = []
    port = A3UMotionAdapter(rpc_client=AimDKRpcClient(transport=lambda *args: calls.append(args)))

    def broken():
        raise RuntimeError("lost control")

    with port.cancel_scope(broken):
        assert not port.play_motion("old", 100)
    assert not calls and port.last_submission_ns is None and not port.pending_motion_id


@pytest.mark.parametrize("suffix", ["INVALID", "UNDEFINED", "IDLE_EXTRA"])
@pytest.mark.parametrize("task", [0, 17], ids=["probe", "task"])
def test_unknown_pnc_state_invalidates_health_without_extra_polls(suffix, task):
    now = 0.0
    calls = []
    invalid = "PncServiceState_" + suffix
    states = iter([invalid, NavTaskState.IDLE.value, invalid])

    def send(method, url, payload, timeout):
        if url.endswith("/PlanningNaviToGoal"):
            return RpcResponse(True, 200, {**OK.data, "task_id": 17})
        calls.append((now, payload["task_id"]))
        return RpcResponse(True, 200, {"state": next(states), "task_id": payload["task_id"]})

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send), monotonic_fn=lambda: now)
    if task:
        assert nav.navigate_to_goal(2, 201) == (True, "17")
    for now in (0.0, 1.25, 2.5):
        if now == 1.25:
            assert nav.health_check() is True
            continue
        if task:
            assert nav.get_task_state("17") is NavTaskState.UNDEFINED
            assert nav.last_task_id == "17"
        assert nav.health_check() is False
        now += 1.249
        assert nav.health_check() is False
        if task:
            assert nav.get_task_state("17") is NavTaskState.UNDEFINED
    assert calls == [(0.0, task), (1.25, 0), (2.5, task)]


@pytest.mark.parametrize("task", [False, True])
def test_nav_refresh_cannot_reuse_previous_health_while_waiting(task):
    entered, resume = threading.Event(), threading.Event()
    now = 0.0
    calls = []

    def send(method, url, payload, timeout):
        calls.append(payload["task_id"])
        if len(calls) == 1:
            return RpcResponse(True, 200, {"state": NavTaskState.IDLE.value})
        entered.set()
        assert resume.wait(5)
        return RpcResponse(True, 200, {"state": "PncServiceState_INVALID", "task_id": 17})

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send), monotonic_fn=lambda: now)
    assert nav.health_check()
    now = 1.25
    with ThreadPoolExecutor(1) as pool:
        check = pool.submit(nav.get_task_state, "17") if task else pool.submit(nav.health_check)
        try:
            assert entered.wait(2)
            assert nav.health_check() is False
        finally:
            resume.set()
        assert check.result(2) is (NavTaskState.UNDEFINED if task else False)
    assert nav.health_check() is False
    assert calls == [0, 17 if task else 0]


def test_late_probe_cannot_override_another_adapters_invalid_reading():
    entered, resume = threading.Event(), threading.Event()
    now = 0.0
    calls = []

    def send(method, url, payload, timeout):
        calls.append(now)
        if len(calls) == 1:
            entered.set()
            assert resume.wait(5)
            return RpcResponse(True, 200, {"state": NavTaskState.IDLE.value})
        return RpcResponse(True, 200, {"state": NavTaskState.UNDEFINED.value})

    client = AimDKRpcClient(transport=send)
    first = A3UNavAdapter(rpc_client=client, monotonic_fn=lambda: now)
    second = A3UNavAdapter(rpc_client=client, monotonic_fn=lambda: now)
    with ThreadPoolExecutor(1) as pool:
        old = pool.submit(first.health_check)
        try:
            assert entered.wait(2)
            now = 1.25
            assert second.health_check() is False
        finally:
            resume.set()
        assert old.result(2) is False
    assert not first.health_check() and not second.health_check()
    assert calls == [0.0, 1.25]


def test_nav_unknown_blocks_cached_health():
    calls = []

    def send(method, url, payload, timeout):
        calls.append(url)
        if url.endswith("ActionGetState"):
            return RpcResponse(True, 200, {"state": "PncServiceState_IDLE"})
        return LOST

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    assert nav.health_check()
    assert nav.navigate_to_goal(1, 2) == (True, "")
    assert not nav.health_check()
    assert len(calls) == 2


@pytest.mark.parametrize("status, error", [(503, ""), (200, "timeout")])
@pytest.mark.parametrize("accepted", [True, False])
def test_contradictory_transport_cannot_enable_retry(status, error, accepted):
    """注入传输的成功标记与状态码或错误冲突时，不能采信业务受理或拒绝。"""
    calls = []
    data = {
        "state": "CommonState_SUCCESS" if accepted else "CommonState_FAILED",
        "task_id": 17, "is_sucess": accepted, "trace_id": "req",
    }

    def send(method, url, payload, timeout):
        calls.append(url.rsplit("/", 1)[1])
        return RpcResponse(True, status, data, error=error)

    client = AimDKRpcClient(transport=send)
    motion = A3UMotionAdapter(rpc_client=client)
    with pytest.raises(MotionUnconfirmedError):
        motion.play_motion("old", 100)
    audio = A3UAudioAdapter(rpc_client=client, media_ready=lambda name: True)
    assert audio.play_tts("测试", "req") == (False, "UNCONFIRMED")
    assert audio.play_media_file(RED, "req") == (False, "UNCONFIRMED")
    nav = A3UNavAdapter(rpc_client=client)
    assert nav.navigate_to_goal(1, 1) == (True, "")
    assert not nav.health_check()
    assert nav.navigate_to_goal(1, 2) == (True, "")
    assert len(calls) == 3


@pytest.mark.parametrize("flag", [True, False])
def test_conflicting_audio_flags_never_enable_fallback(flag):
    calls = []

    def send(method, url, payload, timeout):
        calls.append(url)
        return RpcResponse(True, 200, {
            "is_sucess": flag, "is_success": not flag, "trace_id": payload["trace_id"],
        })

    audio = A3UAudioAdapter(
        rpc_client=AimDKRpcClient(transport=send), media_ready=lambda name: True,
    )
    assert audio.play_tts("测试", "req") == (False, "UNCONFIRMED")
    assert audio.play_media_file(RED, "req") == (False, "UNCONFIRMED")
    assert len(calls) == 1


def test_unconfirmed_cancel_blocks_nav_readiness_until_target_confirmed():
    replies = iter([LOST, RpcResponse(True, 200, {**OK.data, "task_id": 8}),
                    RpcResponse(True, 200, {**OK.data, "task_id": 7})])
    submitted = []

    def send(method, url, payload, timeout):
        if url.endswith("ActionGetState"):
            return RpcResponse(True, 200, {"state": "PncServiceState_IDLE"})
        if payload == {"task_id": 7}:
            return next(replies)
        submitted.append(payload)
        return RpcResponse(True, 200, {**OK.data, "task_id": 7})

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    assert nav.navigate_to_goal(1, 1) == (True, "7")
    assert nav.health_check()
    for _ in range(2):
        assert not nav.cancel_task("7")
        assert not nav.health_check()
        assert nav.navigate_to_goal(1, 2) == (False, "")
        assert len(submitted) == 1
    assert nav.cancel_task("7")
    assert nav.health_check()
    assert nav.navigate_to_goal(1, 2) == (True, "7")
    assert len(submitted) == 2


def test_nav_unknown_wins_over_inflight_health_reply():
    entered, resume = threading.Event(), threading.Event()

    def send(method, url, payload, timeout):
        if url.endswith("ActionGetState"):
            entered.set()
            assert resume.wait(5)
            return RpcResponse(True, 200, {"state": "PncServiceState_IDLE"})
        return LOST

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    with ThreadPoolExecutor(1) as pool:
        probe = pool.submit(nav.health_check)
        try:
            assert entered.wait(2)
            assert nav.navigate_to_goal(1, 1) == (True, "")
        finally:
            resume.set()
        assert not probe.result(2)
    assert not nav.health_check()


@pytest.mark.parametrize("site", SITES)
@pytest.mark.parametrize("reply", [LOST, RpcResponse(True, 200, {}), REJECTED])
def test_nav_recovery_cannot_clear_device_unknown(site, reply):
    submissions = []

    def send(method, url, payload, timeout):
        if url.endswith("ActionGetState"):
            return RpcResponse(True, 200, {"state": "PncServiceState_IDLE"})
        submissions.append(payload)
        if len(submissions) == 1:
            return reply
        return RpcResponse(True, 200, {"state": "CommonState_SUCCESS", "task_id": 123})

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=send))
    orch, _ = build_scenario_orchestrator(site, port_overrides={"nav": nav})
    assert orch.dispatch_patrol_waypoint(1, 7, "qa", 10000) == (False, "")
    if reply == REJECTED:
        assert orch.dispatch_patrol_waypoint(1, 8, "qa", 10100) == (True, "123")
        assert len(submissions) == 2
    else:
        orch.acknowledge_unknown_nav_cleared("qa", "仅编排侧确认", 10100)
        assert not nav.health_check()
        if hasattr(orch, "get_business_readiness"):
            assert not orch.confirm_recovery("qa", "缺设备证据", 10200)
            assert not orch.get_business_readiness()[0]
        assert nav.navigate_to_goal(1, 8) == (True, "")
        assert len(submissions) == 1


@pytest.mark.parametrize("sim", [False, True])
def test_motion_scope_cannot_be_reenabled_by_nested_call(sim):
    calls = []
    revoked = threading.Event()

    def check(key):
        revoked.set()
        return True

    def send(*args):
        calls.append(args)
        return OK

    port = SimMotionAdapter(media_guard=check) if sim else A3UMotionAdapter(
        rpc_client=AimDKRpcClient(transport=send), media_guard=check,
    )
    with port.cancel_scope(revoked.is_set), port.cancel_scope(lambda: False):
        assert port.play_motion("old", 100) is False
        revoked.clear()
        assert port.play_motion("old", 100) is False
    assert not (port.played_history if sim else calls)
    assert port.last_submission_ns is None
    assert port.play_motion("next", 100)
    assert len(port.played_history if sim else calls) == 1


def test_reset_before_late_timeout_cannot_clear_new_uncertainty():
    entered, resume = threading.Event(), threading.Event()
    calls = []

    def send(method, url, payload, timeout):
        calls.append(payload["motion_id"])
        if payload["cmd_reset"] or payload["motion_id"] == "next":
            return OK
        entered.set()
        assert resume.wait(5)
        return LOST

    port = A3UMotionAdapter(rpc_client=AimDKRpcClient(transport=send))
    with ThreadPoolExecutor(2) as pool:
        task = pool.submit(port.play_motion, "old", 100)
        try:
            assert entered.wait(2)
            assert pool.submit(port.reset_motion, "old").result(2)
        finally:
            resume.set()
        with pytest.raises(MotionUnconfirmedError):
            task.result(2)
    assert port.pending_motion_id == "old"
    with pytest.raises(MotionUnconfirmedError):
        port.play_motion("next", 100)
    assert calls == ["old", "old"]
    assert port.reset_motion("old")
    assert port.play_motion("next", 100)
    assert calls == ["old", "old", "old", "next"]


def test_submission_clock_includes_second_media_check(tmp_path, monkeypatch):
    s = Station(SITES[0], tmp_path)
    audio = s.bundle.audio_port
    original = audio._media_ready
    clock = [1000]
    checks = []

    def ready(name):
        checks.append(name)
        if len(checks) == 2:
            clock[0] += 620_000_000
        return original(name)

    monkeypatch.setattr(audio, "_media_ready", ready)
    monkeypatch.setattr(rpc_client.time, "monotonic_ns", lambda: clock[0])
    result = s.orch.handle_traffic_publicity_step(10000)
    assert result.executed and checks == [RED, RED]
    assert audio.last_submission_ns - s.motion.last_submission_ns == 620_000_000
    assert not s.motion.play_motion("", 1)
    assert s.motion.last_submission_ns is None


@pytest.mark.parametrize("site", SITES)
@pytest.mark.parametrize("mode", ["normal", "equal", "timeout"])
def test_submission_evidence_matches_transport(tmp_path, monkeypatch, site, mode):
    """按实际进入模拟传输的时间核对两个端口。交付时间不代表设备已受理。"""
    s = Station(site, tmp_path)
    audio = s.bundle.audio_port
    guard, ready = s.motion._media_guard, audio._media_ready
    ticks = [1_000_000_000]
    entries = []
    checks = []

    def motion_check(name):
        if mode == "equal":
            ticks[0] += 620_000_000
        return guard(name)

    def audio_check(name):
        checks.append(name)
        if len(checks) == 2 and mode != "normal":
            ticks[0] += 620_000_000
        return ready(name)

    def record(method, url, payload, timeout):
        if url.endswith("PlayMediaFile"):
            entries.append(ticks[0])
            if mode == "timeout":
                return LOST
        elif url.endswith("SendMotionCommand") and not payload["cmd_reset"]:
            entries.append(ticks[0])
        return s.send(method, url, payload, timeout)

    monkeypatch.setattr(s.motion._client, "_transport", record)
    monkeypatch.setattr(s.motion, "_media_guard", motion_check)
    monkeypatch.setattr(audio, "_media_ready", audio_check)
    monkeypatch.setattr(rpc_client.time, "monotonic_ns", lambda: ticks[0])
    result = s.orch.handle_traffic_publicity_step(10000)
    assert result.executed == (mode != "timeout")
    assert entries == [s.motion.last_submission_ns, audio.last_submission_ns]
    assert entries[1] - entries[0] == (0 if mode == "normal" else 620_000_000)
    assert not audio.play_media_file("", "invalid")[0]
    assert audio.last_submission_ns is None
