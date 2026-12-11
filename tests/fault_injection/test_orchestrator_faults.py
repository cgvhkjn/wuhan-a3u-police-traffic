"""队长核心模块故障注入测试（灯态超时、指令冲突、视觉失效、急停抢占、0.2Hz限流与人工确认恢复）。"""

from pathlib import Path
import threading
import time

import pytest

from contracts import (
    AlertLevel,
    AuthorizedCommand,
    ControlOwner,
    EmergencyState,
    HallQueryRequest,
    HallQueryResult,
    HDSAlert,
    LampPhase,
    QueueCallRecord,
    QueueSource,
    SceneMode,
    SignalLampState,
)
from orchestrator import (
    MissionOrchestrator,
    load_approved_actions,
    load_site_config,
)
from tests.fakes.in_memory_ports import (
    FakeAudioPort,
    FakeAuditLogPort,
    FakeMotionPort,
    FakeNavPort,
    FakePerceptionPort,
    FakeSafetyPort,
    FakeSignalSourcePort,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_orch():
    cfg = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml")
    actions = load_approved_actions(REPO_ROOT / "configs" / "approved_actions.yaml")
    ports = {
        "motion": FakeMotionPort(),
        "audio": FakeAudioPort(),
        "nav": FakeNavPort(),
        "safety": FakeSafetyPort(),
        "signal": FakeSignalSourcePort(SignalLampState(phase=LampPhase.RED, timestamp_ms=10_000)),
        "audit": FakeAuditLogPort(online=False),
        "perception": FakePerceptionPort(),
    }
    orch = MissionOrchestrator(
        config=cfg,
        approved_actions=actions,
        motion_port=ports["motion"],
        audio_port=ports["audio"],
        nav_port=ports["nav"],
        safety_port=ports["safety"],
        signal_port=ports["signal"],
        audit_port=ports["audit"],
        perception_port=ports["perception"],
    )
    return orch, ports


def test_stale_signal_stops_guidance_and_requires_human_recovery():
    orch, ports = _make_orch()
    # 先正常执行一次
    ok_dec = orch.handle_traffic_publicity_step(now_ms=10_500)
    assert ok_dec.executed is True

    # 注入 5 次灯态过期（超过 TTL=3.0s）
    for i in range(5):
        now = 20_000 + i * 5000
        ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=now - 4500)
        dec = orch.handle_traffic_publicity_step(now_ms=now)
        assert dec.executed is False
        assert orch.scene == SceneMode.FAULT
        assert orch.executor.active_trace_id is None
        # 未人工确认前再次执行应被拒绝
        with pytest.raises(RuntimeError):
            orch.handle_traffic_publicity_step(now_ms=now + 100)
        # 人工确认后恢复
        assert orch.confirm_recovery(operator_id="op_ryy", note="检查模拟灯态恢复", now_ms=now + 200)
        assert orch.scene == SceneMode.IDLE


def test_command_conflict_stops_wrong_guidance_5_times():
    orch, ports = _make_orch()
    for i in range(5):
        now = 10_000 + i * 2000
        ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=now - 100)
        conflict_cmd = AuthorizedCommand(
            command_id=f"conflict_{i}",
            operator_id="op_ryy",
            target_phase=LampPhase.GREEN,  # 与当前 RED 冲突
            issued_at_ms=now,
        )
        dec = orch.handle_traffic_publicity_step(now_ms=now, command=conflict_cmd)
        assert dec.executed is False
        assert orch.scene == SceneMode.PAUSED
        assert "冲突" in dec.reason
        assert ports["audit"].order[-1].category == "command_conflict"
        assert orch.confirm_recovery("op_ryy", "解除冲突", now_ms=now + 50)


def test_perception_unavailable_degrades_gracefully():
    orch, ports = _make_orch()
    ports["perception"].healthy = False
    events = orch.handle_vision_events(now_ms=15_000)
    assert events == []
    assert ports["audit"].order[-1].category == "perception_unavailable"
    assert ports["audit"].order[-1].human_review_required is True


def test_safety_poll_rate_limit_and_hardware_estop_preemption():
    orch, ports = _make_orch()
    ok, task_id = orch.dispatch_patrol_waypoint(map_id=1, target_id=3, operator_id="op_ryy", now_ms=10_000)
    assert ok is True and orch.active_nav_task_id == task_id

    # t=10_000 首次轮询（正常）
    assert orch.poll_safety_monitors(now_ms=10_000) is False
    assert ports["safety"].poll_calls == 1

    # 3 秒后再次调用应被 5.0s（0.2 Hz）限流跳过，不给底层发 RPC
    assert orch.poll_safety_monitors(now_ms=13_000) is False
    assert ports["safety"].poll_calls == 1

    # 5 秒后模拟急停拍下告警 A2000003
    ports["safety"].alerts = [
        HDSAlert(
            alert_id="a1",
            alert_code="A2000003",
            level=AlertLevel.H5_STATUS,
            description="急停拍下",
        )
    ]
    ports["safety"].emergency = EmergencyState(reason="Reason_ESTOP", wired_emergency_stop=True)

    assert orch.poll_safety_monitors(now_ms=15_500) is True
    assert orch.scene == SceneMode.ESTOP
    assert orch.control_owner == ControlOwner.HUMAN
    assert task_id in ports["nav"].cancelled_tasks
    assert orch.active_nav_task_id is None

    # 急停尚未物理复位前，即使人工调用恢复也必须拒绝
    assert orch.confirm_recovery("op_ryy", "尝试提前恢复", now_ms=16_000) is False
    assert orch.scene == SceneMode.ESTOP

    # 物理复位后再人工确认恢复
    ports["safety"].emergency = EmergencyState()
    ports["safety"].alerts = []
    assert orch.confirm_recovery("op_ryy", "现场确认急停旋钮复位", now_ms=17_000) is True
    assert orch.scene == SceneMode.IDLE
    assert orch.control_owner == ControlOwner.AUTO


def test_manual_takeover_and_offline_log_retry_dedup():
    orch, ports = _make_orch()
    orch.takeover_manual(operator_id="op_ryy", reason="现场群众靠近临时接管", now_ms=20_000)
    assert orch.scene == SceneMode.MANUAL_OVERRIDE
    assert orch.control_owner == ControlOwner.HUMAN
    with pytest.raises(RuntimeError):
        orch.start_scene(SceneMode.TRAFFIC_PUBLICITY, "op_ryy", now_ms=20_100)

    # 断网期间日志留存本地，复连后补传且幂等去重
    pending_before = ports["audit"].pending_count()
    assert pending_before >= 1
    first_entry = ports["audit"].order[0]
    assert ports["audit"].append_event(first_entry) is False  # 同 event_id 去重

    ports["audit"].online = True
    synced = ports["audit"].sync_pending()
    assert synced == pending_before
    assert ports["audit"].pending_count() == 0


def test_concurrent_estop_preempts_slow_queue_fetch_without_blocking_or_override():
    """慢速叫号接口拉取期间并发触发急停：急停不阻塞、ESTOP 不被覆写且零新增播报。"""
    cfg = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml")
    actions = load_approved_actions(REPO_ROOT / "configs" / "approved_actions.yaml")
    started = threading.Event()
    release = threading.Event()

    class SlowQueuePort:
        def fetch_next_call(self):
            started.set()
            release.wait(timeout=2.0)
            return QueueCallRecord(
                ticket_no="A099",
                window_id="W01",
                source=QueueSource.MANUAL,
                operator_id="op_desk",
                timestamp_ms=30_000,
            )

        def submit_manual_call(self, record):
            return True

    audio = FakeAudioPort()
    orch = MissionOrchestrator(
        config=cfg,
        approved_actions=actions,
        motion_port=FakeMotionPort(),
        audio_port=audio,
        nav_port=FakeNavPort(),
        safety_port=FakeSafetyPort(),
        signal_port=FakeSignalSourcePort(SignalLampState(phase=LampPhase.RED, timestamp_ms=30_000)),
        audit_port=FakeAuditLogPort(online=False),
        queue_port=SlowQueuePort(),
    )

    errors: list[Exception] = []

    def _worker():
        try:
            orch.handle_queue_call(now_ms=30_100)
        except Exception as exc:
            errors.append(exc)

    t = threading.Thread(target=_worker)
    t.start()
    assert started.wait(timeout=1.0)

    t0 = time.monotonic()
    orch.trigger_estop(reason="大屏并发急停测试", now_ms=30_200, operator_id="op_ryy")
    assert (time.monotonic() - t0) < 0.2
    assert orch.scene == SceneMode.ESTOP

    release.set()
    t.join(timeout=2.0)
    assert not t.is_alive()
    assert len(errors) == 1 and isinstance(errors[0], RuntimeError)
    assert orch.scene == SceneMode.ESTOP
    assert orch.control_owner == ControlOwner.HUMAN
    assert audio.tts_calls == [] and audio.media_calls == []


def test_concurrent_estop_preempts_slow_hall_kb_and_patrol_dispatch():
    """慢速知识库检索与巡逻导航下发期间触发急停：绝不覆写 ESTOP 并自动取消在途导航。"""
    cfg = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml")
    actions = load_approved_actions(REPO_ROOT / "configs" / "approved_actions.yaml")

    kb_started = threading.Event()
    kb_release = threading.Event()

    class SlowKBPort:
        def query_approved_kb(self, request, threshold):
            kb_started.set()
            kb_release.wait(timeout=2.0)
            return HallQueryResult(
                answer_text="请携带身份证原件至1号窗口办理。",
                confidence=0.95,
                matched_doc_ids=["KB-001"],
                needs_human_review=False,
            )

        def reload_kb(self):
            return 1

    nav_started = threading.Event()
    nav_release = threading.Event()
    nav_port = FakeNavPort()
    orig_nav = nav_port.navigate_to_goal

    def _slow_nav(map_id: int, target_id: int, task_id: int = 0):
        nav_started.set()
        nav_release.wait(timeout=2.0)
        return orig_nav(map_id=map_id, target_id=target_id, task_id=task_id)

    nav_port.navigate_to_goal = _slow_nav  # type: ignore[method-assign]
    audio = FakeAudioPort()
    safety_port = FakeSafetyPort()

    orch = MissionOrchestrator(
        config=cfg,
        approved_actions=actions,
        motion_port=FakeMotionPort(),
        audio_port=audio,
        nav_port=nav_port,
        safety_port=safety_port,
        signal_port=FakeSignalSourcePort(SignalLampState(phase=LampPhase.RED, timestamp_ms=40_000)),
        audit_port=FakeAuditLogPort(online=False),
        hall_kb_port=SlowKBPort(),
    )

    kb_errors: list[Exception] = []

    def _kb_worker():
        try:
            orch.handle_hall_query(
                HallQueryRequest(query_text="期满换证需要什么材料", timestamp_ms=40_100)
            )
        except Exception as exc:
            kb_errors.append(exc)

    t1 = threading.Thread(target=_kb_worker)
    t1.start()
    assert kb_started.wait(timeout=1.0)
    orch.trigger_estop(reason="大厅问答并发急停", now_ms=40_200, operator_id="op_ryy")
    kb_release.set()
    t1.join(timeout=2.0)
    assert len(kb_errors) == 1 and isinstance(kb_errors[0], RuntimeError)
    assert orch.scene == SceneMode.ESTOP
    assert audio.tts_calls == [] and audio.media_calls == []

    safety_port.emergency = EmergencyState()
    assert orch.confirm_recovery(operator_id="op_ryy", note="复位恢复", now_ms=40_300) is True
    nav_errors: list[Exception] = []

    def _nav_worker():
        try:
            orch.dispatch_patrol_waypoint(map_id=1, target_id=2, operator_id="op_ryy", now_ms=40_400)
        except Exception as exc:
            nav_errors.append(exc)

    t2 = threading.Thread(target=_nav_worker)
    t2.start()
    assert nav_started.wait(timeout=1.0)
    orch.trigger_estop(reason="巡逻下发并发急停", now_ms=40_500, operator_id="op_ryy")
    nav_release.set()
    t2.join(timeout=2.0)
    assert len(nav_errors) == 1 and isinstance(nav_errors[0], RuntimeError)
    assert orch.scene == SceneMode.ESTOP
    assert orch.active_nav_task_id is None
    assert len(nav_port.cancelled_tasks) == 1


def test_concurrent_estop_during_action_rpc_triggers_fallback_stop():
    """动作/播报下发窗口内并发触发急停：执行返回后立即兜底补停且维持 ESTOP。"""
    orch, ports = _make_orch()
    rpc_started = threading.Event()
    rpc_release = threading.Event()
    orig_play = ports["motion"].play_motion

    def _slow_play(motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
        rpc_started.set()
        rpc_release.wait(timeout=2.0)
        return orig_play(motion_id=motion_id, duration_ms=duration_ms, auto_reset=auto_reset)

    ports["motion"].play_motion = _slow_play  # type: ignore[method-assign]
    errors: list[Exception] = []

    def _pub_worker():
        try:
            orch.handle_traffic_publicity_step(now_ms=10_500)
        except Exception as exc:
            errors.append(exc)

    t = threading.Thread(target=_pub_worker)
    t.start()
    assert rpc_started.wait(timeout=1.0)
    orch.trigger_estop(reason="动作下发瞬间急停", now_ms=10_600, operator_id="op_ryy")
    rpc_release.set()
    t.join(timeout=2.0)

    assert len(errors) == 1 and isinstance(errors[0], RuntimeError)
    assert orch.scene == SceneMode.ESTOP
    assert orch.executor.active_trace_id is None
    assert orch.executor.active_motion_id is None
    assert ports["audio"].hal_stops >= 2  # trigger_estop 一次 + 兜底补停一次
