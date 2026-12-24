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
    EventType,
    HallQueryRequest,
    HallQueryResult,
    HDSAlert,
    LampPhase,
    QueueCallRecord,
    QueueSource,
    SceneMode,
    SignalLampState,
    TTSStatus,
    VisionEvent,
)
from orchestrator import (
    MissionOrchestrator,
    SyncActionAudioExecutor,
    load_approved_actions,
    load_site_config,
)
from orchestrator.cli import main as cli_main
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


def _make_orch(queue_port=None):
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
        queue_port=queue_port,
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
    # 既有 #1：动作等待中急停后，严禁再向音频通道发起任何新播放请求
    assert ports["audio"].media_calls == []
    assert ports["audio"].tts_calls == []


SITE_CONFIG_FILES = [
    REPO_ROOT / "configs" / "sites" / "jiangan_8f_hall_sim.yaml",
    REPO_ROOT / "configs" / "sites" / "jiangan_1f_ramp_junction_sim.yaml",
]


def _make_site_orch(site_yaml: Path):
    cfg = load_site_config(site_yaml)
    actions = load_approved_actions(REPO_ROOT / "configs" / "approved_actions.yaml")
    ports = {
        "motion": FakeMotionPort(),
        "audio": FakeAudioPort(),
        "nav": FakeNavPort(),
        "safety": FakeSafetyPort(),
        "signal": FakeSignalSourcePort(SignalLampState(phase=LampPhase.GREEN, timestamp_ms=10_000)),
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


@pytest.mark.parametrize("site_yaml", SITE_CONFIG_FILES)
def test_a01_stop_does_not_downgrade_fault_lock(site_yaml: Path):
    """A01：两站灯态无效进入 FAULT 后，普通停止不得降级为 PAUSED，恢复前拒绝新任务。"""
    orch, ports = _make_site_orch(site_yaml)
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=1_000)
    dec = orch.handle_traffic_publicity_step(now_ms=10_000)
    assert dec.executed is False
    assert orch.scene == SceneMode.FAULT

    orch.stop_current_execution(operator_id="op_ryy", now_ms=10_100)
    assert orch.scene == SceneMode.FAULT
    with pytest.raises(RuntimeError):
        orch.handle_traffic_publicity_step(now_ms=10_200)

    assert orch.confirm_recovery(operator_id="op_ryy", note="确认故障清除", now_ms=10_300) is True
    assert orch.scene == SceneMode.IDLE


def _assert_self_check_estop(orch, ports, now_ms):
    assert orch.scene == SceneMode.ESTOP
    assert orch.control_owner == ControlOwner.HUMAN
    assert ports["safety"].sw_estop_calls >= 1
    assert ports["safety"].emergency.software_emergency_stop is True
    before = ports["nav"].counter
    with pytest.raises(RuntimeError):
        orch.dispatch_patrol_waypoint(1, 1, "op_ryy", now_ms)
    assert ports["nav"].counter == before
    assert not orch.active_nav_task_ids


@pytest.mark.parametrize("site_yaml", SITE_CONFIG_FILES)
def test_a02_h1_fatal_alert_blocks_self_check_and_recovery(site_yaml: Path):
    """A02：非急停码 H1_FATAL 活跃告警存在时，两站自检与恢复均必须拒绝。"""
    orch, ports = _make_site_orch(site_yaml)
    ports["safety"].alerts = [
        HDSAlert(
            alert_id="fatal_1",
            alert_code="A9990001",
            level=AlertLevel.H1_FATAL,
            description="底盘致命故障",
        )
    ]
    report = orch.run_self_check(now_ms=10_000, operator_id="op_ryy")
    assert report.passed is False
    assert report.checks["safety_alerts_clear"] is False
    _assert_self_check_estop(orch, ports, 10_050)
    assert orch.confirm_recovery("op_ryy", "带致命告警尝试恢复", now_ms=10_100) is False
    assert orch.scene == SceneMode.ESTOP

    ports["safety"].alerts = []
    assert orch.confirm_recovery("op_ryy", "底层仍急停", now_ms=10_150) is False
    _assert_self_check_estop(orch, ports, 10_160)
    ports["safety"].emergency = EmergencyState()  # 模拟设备侧已解除急停
    assert orch.confirm_recovery(operator_id="op_ryy", note="致命告警已清除", now_ms=10_200) is True
    assert orch.scene == SceneMode.IDLE


@pytest.mark.parametrize("site_yaml", SITE_CONFIG_FILES)
def test_a03_a05_nav_tracking_cancel_receipt_and_empty_task_id(site_yaml: Path):
    """A03/A05：拒收空 task_id；连续两单均追踪；取消失败不丢 ID 且不报 STOPPED。"""
    orch, ports = _make_site_orch(site_yaml)
    orig_nav = ports["nav"].navigate_to_goal

    # A05：底层回报成功但 task_id 为空 -> 锁定 FAULT，普通停止报 STOP_INCOMPLETE 且禁止继续派发
    ports["nav"].navigate_to_goal = lambda map_id, target_id, task_id=0: (True, "  ")
    ok, tid = orch.dispatch_patrol_waypoint(map_id=1, target_id=1, operator_id="op_ryy", now_ms=10_000)
    assert ok is False and tid == ""
    assert orch.scene == SceneMode.FAULT
    assert orch.active_nav_task_id is None
    assert ports["audit"].order[-1].result == "UNCONFIRMED"
    assert "task_id" in orch.get_runtime_snapshot()["stop_unconfirmed_reason"]

    # 未核清旧任务前普通停止不报 STOPPED、不可恢复且不可再派发
    orch.stop_current_execution(operator_id="op_ryy", now_ms=10_020)
    assert ports["audit"].order[-1].result == "STOP_INCOMPLETE"
    assert orch.confirm_recovery(operator_id="op_ryy", note="未核清尝试恢复", now_ms=10_040) is False
    with pytest.raises(RuntimeError):
        orch.dispatch_patrol_waypoint(map_id=1, target_id=2, operator_id="op_ryy", now_ms=10_050)

    # 人工核清未知导航状态并确认恢复后，恢复 IDLE 并进入 A03 正常对照
    orch.acknowledge_unknown_nav_cleared(operator_id="op_ryy", note="现场确认旧导航已停稳", now_ms=10_060)
    assert orch.confirm_recovery(operator_id="op_ryy", note="核清后恢复", now_ms=10_070) is True
    assert orch.scene == SceneMode.IDLE

    # A03：连续派两单并让第一单取消失败，验证第一单不丢失且结果标 STOP_INCOMPLETE
    ports["nav"].navigate_to_goal = orig_nav
    ok1, tid1 = orch.dispatch_patrol_waypoint(map_id=1, target_id=1, operator_id="op_ryy", now_ms=10_100)
    ok2, tid2 = orch.dispatch_patrol_waypoint(map_id=1, target_id=2, operator_id="op_ryy", now_ms=10_200)
    assert ok1 and ok2 and orch.active_nav_task_ids == [tid1, tid2]

    orig_cancel = ports["nav"].cancel_task

    def _flaky_cancel(task_id: str) -> bool:
        if task_id == tid1:
            return False
        return orig_cancel(task_id)

    ports["nav"].cancel_task = _flaky_cancel
    orch.stop_current_execution(operator_id="op_ryy", now_ms=10_300)
    assert orch.active_nav_task_ids == [tid1]
    assert orch.active_nav_task_id == tid1
    assert ports["audit"].order[-1].result == "STOP_INCOMPLETE"

    # 再次取消全部成功则清空
    ports["nav"].cancel_task = orig_cancel
    orch.stop_current_execution(operator_id="op_ryy", now_ms=10_400)
    assert orch.active_nav_task_ids == []
    assert ports["audit"].order[-1].result == "STOPPED"


@pytest.mark.parametrize("site_yaml", SITE_CONFIG_FILES)
def test_a04_publicity_rejections_never_report_success(site_yaml: Path):
    """A04：动作拒绝、语音拒绝与双拒绝均不得报 executed=True，并保留正常对照。"""
    orch, ports = _make_site_orch(site_yaml)
    ports["signal"].lamp = SignalLampState(phase=LampPhase.GREEN, timestamp_ms=10_000)
    orig_play_motion = ports["motion"].play_motion
    orig_play_media = ports["audio"].play_media_file

    # 1. 动作拒绝
    ports["motion"].play_motion = lambda motion_id, duration_ms, auto_reset=True: False
    dec1 = orch.handle_traffic_publicity_step(now_ms=10_100)
    assert dec1.executed is False and ports["audit"].order[-1].result == "PARTIAL"
    assert orch.metrics.successful_executions == 0

    # 2. 语音拒绝
    ports["motion"].play_motion = orig_play_motion
    ports["audio"].play_media_file = lambda file_name, trace_id: (False, "")
    dec2 = orch.handle_traffic_publicity_step(now_ms=10_200)
    assert dec2.executed is False and ports["audit"].order[-1].result == "PARTIAL"

    # 3. 双拒绝
    ports["motion"].play_motion = lambda motion_id, duration_ms, auto_reset=True: False
    dec3 = orch.handle_traffic_publicity_step(now_ms=10_300)
    assert dec3.executed is False and ports["audit"].order[-1].result == "REJECTED"

    # 4. 正常对照组
    ports["motion"].play_motion = orig_play_motion
    ports["audio"].play_media_file = orig_play_media
    dec4 = orch.handle_traffic_publicity_step(now_ms=10_400)
    assert dec4.executed is True and ports["audit"].order[-1].result == "EXECUTED"


@pytest.mark.parametrize("site_yaml", SITE_CONFIG_FILES)
def test_a08_phase_mismatch_cancels_running_publicity_action(site_yaml: Path):
    """A08：绿灯活动后切黄灯无匹配动作，或红灯收到绿灯动作时，须撤销旧动作。"""
    orch, ports = _make_site_orch(site_yaml)
    ports["signal"].lamp = SignalLampState(phase=LampPhase.GREEN, timestamp_ms=10_000)
    ok_dec = orch.handle_traffic_publicity_step(now_ms=10_100)
    assert ok_dec.executed is True
    assert orch.executor.active_trace_id is not None

    # 切黄灯（无匹配动作）：应撤销原绿灯活动动作
    ports["signal"].lamp = SignalLampState(phase=LampPhase.YELLOW, timestamp_ms=10_200)
    dec_yellow = orch.handle_traffic_publicity_step(now_ms=10_300)
    assert dec_yellow.executed is False
    assert orch.executor.active_trace_id is None
    assert orch.executor.active_motion_id is None
    assert orch.scene == SceneMode.PAUSED

    # 重新绿灯执行后，切红灯但下发未填 target_phase 的绿灯 action_id
    ports["signal"].lamp = SignalLampState(phase=LampPhase.GREEN, timestamp_ms=10_400)
    assert orch.handle_traffic_publicity_step(now_ms=10_500).executed is True
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=10_600)
    mismatch_cmd = AuthorizedCommand(
        command_id="cmd_mismatch",
        operator_id="op_ryy",
        target_phase=None,
        action_id="traffic_go_publicity",
        issued_at_ms=10_650,
    )
    dec_red = orch.handle_traffic_publicity_step(now_ms=10_700, command=mismatch_cmd)
    assert dec_red.executed is False
    assert orch.executor.active_trace_id is None
    assert orch.scene == SceneMode.PAUSED


def test_s01_unwritable_audit_blocks_business_but_not_estop():
    """S01：审计不可写时自检落 FAULT、业务被拒且零播报，但急停仍正常锁定。"""
    orch, ports = _make_orch()
    ports["audit"].health_check = lambda: False

    rep = orch.run_self_check(now_ms=10_000, operator_id="op_ryy")
    assert rep.passed is False
    assert rep.checks["audit_log"] is False
    assert orch.scene == SceneMode.FAULT

    assert orch.confirm_recovery("op_ryy", "只读期间拒绝恢复", now_ms=10_050) is False
    assert orch.scene == SceneMode.FAULT
    ports["audit"].health_check = lambda: True
    assert orch.confirm_recovery("op_ryy", "审计可写后恢复", now_ms=10_100) is True
    assert orch.scene == SceneMode.IDLE

    # 恢复后再次注入只读，业务不得先播报再报错。
    ports["audit"].health_check = lambda: False
    with pytest.raises(RuntimeError, match="审计存储不可写"):
        orch.handle_traffic_publicity_step(now_ms=10_200)
    assert ports["audio"].media_calls == [] and ports["audio"].tts_calls == []

    # 即使 append_event 抛异常，trigger_estop 仍须锁定 ESTOP 并完成停机
    def _boom(_entry):
        raise OSError("readonly sqlite")

    ports["audit"].append_event = _boom
    orch.trigger_estop(reason="只读盘急停测试", now_ms=10_300, operator_id="op_ryy")
    assert orch.scene == SceneMode.ESTOP
    assert orch.control_owner == ControlOwner.HUMAN
    assert orch.metrics.estop_count == 1


def test_s03_offline_fallback_skew_measures_actual_accepted_channel():
    """S03：在线 TTS 耗时 760ms 失败后回退离线媒体，start_skew_ms 须反映真实 760ms。"""
    cfg = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml")
    actions = load_approved_actions(REPO_ROOT / "configs" / "approved_actions.yaml")
    now_clock = [1_000.0]

    class SlowFailTTSAudio(FakeAudioPort):
        def play_tts(self, text: str, trace_id: str):
            now_clock[0] += 760.0
            return False, ""

    executor = SyncActionAudioExecutor(
        motion_port=FakeMotionPort(),
        audio_port=SlowFailTTSAudio(),
        polling_guard=cfg.polling_guard,
        prefer_offline_audio=False,
        monotonic_ms_fn=lambda: now_clock[0],
    )
    receipt = executor.execute_unit(actions["traffic_stop_publicity"], network_online=True)
    assert receipt.audio_mode == "offline_media"
    assert receipt.audio_accepted is True
    assert receipt.start_skew_ms >= 760.0


def test_q04_cli_rejects_empty_tables_duplicate_ids_and_string_booleans(tmp_path: Path, capsys):
    """Q04：空动作/配时表、重复 action_id、字符串 'false'/'true' 均须非零退出并指出字段。"""
    base_site = (REPO_ROOT / "configs" / "scene_template.yaml").read_text(encoding="utf-8")
    bad_bool_site = tmp_path / "bad_bool_site.yaml"
    bad_bool_site.write_text(
        base_site.replace("allow_auto_enforcement: false", 'allow_auto_enforcement: "false"'),
        encoding="utf-8",
    )
    assert cli_main(["validate-config", str(bad_bool_site)]) == 1
    assert "allow_auto_enforcement" in capsys.readouterr().err

    empty_actions = tmp_path / "empty_actions.yaml"
    empty_actions.write_text("actions: []\n", encoding="utf-8")
    assert (
        cli_main(
            [
                "validate-config",
                str(REPO_ROOT / "configs" / "scene_template.yaml"),
                "--actions",
                str(empty_actions),
            ]
        )
        == 1
    )
    assert "actions" in capsys.readouterr().err

    dup_actions = tmp_path / "dup_actions.yaml"
    raw_act = (REPO_ROOT / "configs" / "approved_actions.yaml").read_text(encoding="utf-8")
    dup_actions.write_text(
        raw_act + "\n  - action_id: \"helmet_reminder\"\n    name: \"dup\"\n    lamp_phase: \"ANY\"\n"
        "    motion_id: \"m\"\n    duration_ms: 1000\n    tts_text: \"hi\"\n"
        "    offline_audio_file: \"a.pcm\"\n    approved_by: \"x\"\n",
        encoding="utf-8",
    )
    assert (
        cli_main(
            [
                "validate-config",
                str(REPO_ROOT / "configs" / "scene_template.yaml"),
                "--actions",
                str(dup_actions),
            ]
        )
        == 1
    )
    assert "helmet_reminder" in capsys.readouterr().err

    empty_plans = tmp_path / "empty_plans.yaml"
    empty_plans.write_text("simulation_only: true\nplans: []\n", encoding="utf-8")
    assert (
        cli_main(
            [
                "validate-config",
                str(REPO_ROOT / "configs" / "scene_template.yaml"),
                "--timing-plans",
                str(empty_plans),
            ]
        )
        == 1
    )
    assert "plans" in capsys.readouterr().err

    str_bool_plans = tmp_path / "str_bool_plans.yaml"
    str_bool_plans.write_text('simulation_only: "true"\nplans: []\n', encoding="utf-8")
    assert (
        cli_main(
            [
                "validate-config",
                str(REPO_ROOT / "configs" / "scene_template.yaml"),
                "--timing-plans",
                str(str_bool_plans),
            ]
        )
        == 1
    )
    assert "simulation_only" in capsys.readouterr().err


def test_stale_recovery_cannot_override_new_takeover_and_fast_recovery_blocks_old_requests():
    """既有 #2 + #3 + 评论 4 #1：旧恢复不得覆盖新接管；接管后快恢复须拦截旧叫号与旧导航。"""
    orch, ports = _make_orch()
    orch.takeover_manual(operator_id="op_a", reason="先接管", now_ms=10_000)

    # 1. 操作员 A 恢复读硬件状态期间，操作员 B 再次接管
    read_started = threading.Event()
    read_release = threading.Event()
    orig_get_emg = ports["safety"].get_emergency_state

    def _slow_emg():
        read_started.set()
        read_release.wait(timeout=2.0)
        return orig_get_emg()

    ports["safety"].get_emergency_state = _slow_emg
    rec_res: list[bool] = []
    t_rec = threading.Thread(
        target=lambda: rec_res.append(orch.confirm_recovery("op_a", "旧恢复", now_ms=10_100))
    )
    t_rec.start()
    assert read_started.wait(timeout=1.0)
    orch.takeover_manual(operator_id="op_b", reason="新接管覆盖", now_ms=10_200)
    read_release.set()
    t_rec.join(timeout=2.0)
    assert rec_res == [False]
    assert orch.control_owner == ControlOwner.HUMAN
    assert orch.scene == SceneMode.MANUAL_OVERRIDE

    # 恢复正常后测 2. 巡逻导航等待期间先接管再快恢复：迟到导航必须取消且不得登记为 PATROL
    ports["safety"].get_emergency_state = orig_get_emg
    assert orch.confirm_recovery("op_b", "恢复正常", now_ms=10_300) is True
    nav_started = threading.Event()
    nav_release = threading.Event()
    orig_nav = ports["nav"].navigate_to_goal

    def _slow_nav(map_id: int, target_id: int, task_id: int = 0):
        nav_started.set()
        nav_release.wait(timeout=2.0)
        return orig_nav(map_id=map_id, target_id=target_id, task_id=task_id)

    ports["nav"].navigate_to_goal = _slow_nav
    nav_errs: list[Exception] = []

    def _nav_worker():
        try:
            orch.dispatch_patrol_waypoint(map_id=1, target_id=9, operator_id="op_b", now_ms=10_400)
        except Exception as exc:
            nav_errs.append(exc)

    t_nav = threading.Thread(target=_nav_worker)
    t_nav.start()
    assert nav_started.wait(timeout=1.0)
    orch.takeover_manual(operator_id="op_b", reason="中途接管", now_ms=10_450)
    try:
        assert orch.confirm_recovery("op_b", "快速恢复", now_ms=10_500) is False
        assert orch.control_owner == ControlOwner.HUMAN
        assert orch.scene == SceneMode.MANUAL_OVERRIDE
    finally:
        nav_release.set()
        t_nav.join(timeout=2.0)

    assert not t_nav.is_alive()
    assert len(nav_errs) == 1 and isinstance(nav_errs[0], RuntimeError)
    assert ports["nav"].cancelled_tasks == [str(ports["nav"].counter)]
    assert not ports["nav"].active_tasks and not orch.active_nav_task_ids
    assert not any(
        e.category == "patrol_nav" and e.result in ("ACCEPTED", "RUNNING")
        for e in ports["audit"].order
    )
    assert orch.confirm_recovery("op_b", "迟到导航撤销已确认", now_ms=10_600) is True
    assert orch.scene == SceneMode.IDLE


def test_stop_channel_exception_does_not_abort_remaining_cleanup():
    """既有 #4：stop_tts 抛超时异常时，HAL 停音、动作复位、导航取消与急停计数仍全部执行。"""
    orch, ports = _make_orch()
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=10_000)
    assert orch.handle_traffic_publicity_step(now_ms=10_100).executed is True
    ok, nav_id = orch.dispatch_patrol_waypoint(map_id=1, target_id=5, operator_id="op_ryy", now_ms=10_200)
    assert ok and nav_id

    def _timeout_stop_tts(_trace_id: str) -> bool:
        raise TimeoutError("stop_tts RPC timeout")

    ports["audio"].stop_tts = _timeout_stop_tts
    orch.trigger_estop(reason="单通道异常急停", now_ms=10_300, operator_id="op_ryy")

    assert orch.scene == SceneMode.ESTOP
    assert orch.metrics.estop_count == 1
    assert ports["audio"].hal_stops >= 1
    assert len(ports["motion"].resets) >= 1
    assert nav_id in ports["nav"].cancelled_tasks
    assert orch.active_nav_task_id is None
    assert ports["audit"].order[-1].metadata["tts_stopped"] is False
    assert ports["audit"].order[-1].metadata["hal_audio_stopped"] is True
    assert ports["audit"].order[-1].metadata["motion_reset"] is True


@pytest.mark.parametrize("site_yaml", SITE_CONFIG_FILES)
def test_vision_events_only_play_helmet_reminder_for_no_helmet(site_yaml: Path):
    """既有 #5：两站注入全部 8 类视觉事件，仅 NO_HELMET 播头盔提醒，其余 7 类不误播。"""
    orch, ports = _make_site_orch(site_yaml)
    all_types = list(EventType)
    ports["perception"].events = [
        VisionEvent(
            event_type=et,
            zone_id="zone_test",
            track_id=f"T{idx:03d}",
            confidence=0.92,
            timestamp_ms=20_000 + idx * 10,
        )
        for idx, et in enumerate(all_types)
    ]

    accepted = orch.handle_vision_events(now_ms=20_500)
    assert len(accepted) == len(all_types)
    assert len(ports["audio"].media_calls) == 1
    assert ports["audio"].media_calls[0][0] == "helmet_reminder.pcm"
    non_helmet_logs = [
        e for e in ports["audit"].order if e.category == "vision_event" and e.metadata["event_type"] != "NO_HELMET"
    ]
    assert len(non_helmet_logs) == len(all_types) - 1
    assert all(e.metadata["audio_triggered"] is False and e.trace_id == "" for e in non_helmet_logs)


def test_poll_audio_status_isolates_new_trace_from_previous_cache():
    """既有 #6：新播报启动后 100ms 内查状态不得沿用旧任务的 NOT_IN_QUE，超限流窗后正常更新。"""
    cfg = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml")
    audio = FakeAudioPort()
    status_map: dict[str, TTSStatus] = {}
    audio.get_audio_status = lambda tid: status_map.get(tid, TTSStatus.UNKNOWN)
    executor = SyncActionAudioExecutor(
        motion_port=FakeMotionPort(),
        audio_port=audio,
        polling_guard=cfg.polling_guard,
        prefer_offline_audio=True,
    )

    ok1, tid1, _ = executor.speak_only(text="第一条", offline_file="a.pcm", trace_prefix="q1")
    assert ok1 and tid1
    status_map[tid1] = TTSStatus.NOT_IN_QUE
    assert executor.poll_audio_status(now_ms=10_000.0) == TTSStatus.NOT_IN_QUE

    ok2, tid2, _ = executor.speak_only(text="第二条", offline_file="b.pcm", trace_prefix="q2")
    assert ok2 and tid2
    status_map[tid2] = TTSStatus.PLAYING
    # 100ms 后仍在 1.25s 限流窗内，绝不得返回上一条的 NOT_IN_QUE
    assert executor.poll_audio_status(now_ms=10_100.0) == TTSStatus.IN_QUE
    assert executor.active_trace_id == tid2
    # 超过 1.25s 限流窗后正常读到底层 PLAYING
    assert executor.poll_audio_status(now_ms=11_300.0) == TTSStatus.PLAYING


def test_p0_1_stop_in_flight_and_unconfirmed_stop_block_recovery_and_new_tasks():
    """P0 #1：停止仍在途或停机/导航取消未确认时，严禁恢复或下发新自动任务；重新确认停机后才可恢复。"""
    orch, ports = _make_orch()
    ok, tid = orch.dispatch_patrol_waypoint(map_id=1, target_id=4, operator_id="op_ryy", now_ms=10_000)
    assert ok and tid

    # 1. 停止仍在途（stop_hal_audio 阻塞）：并发恢复与新任务均必须被拒绝
    stop_entered = threading.Event()
    stop_release = threading.Event()
    orig_hal_stop = ports["audio"].stop_hal_audio

    def _slow_hal_stop() -> bool:
        stop_entered.set()
        stop_release.wait(timeout=2.0)
        return orig_hal_stop()

    ports["audio"].stop_hal_audio = _slow_hal_stop
    t_stop = threading.Thread(
        target=lambda: orch.stop_current_execution(operator_id="op_ryy", now_ms=10_100)
    )
    t_stop.start()
    assert stop_entered.wait(timeout=1.0)
    assert orch.get_runtime_snapshot()["stop_in_flight"] == 1
    assert orch.confirm_recovery(operator_id="op_ryy", note="停机在途尝试恢复", now_ms=10_150) is False
    with pytest.raises(RuntimeError, match="停机指令仍在执行中"):
        orch.handle_traffic_publicity_step(now_ms=10_160)
    stop_release.set()
    t_stop.join(timeout=2.0)
    assert orch.get_runtime_snapshot()["stop_in_flight"] == 0

    # 2. 普通停止遇导航取消失败：不得停在 PAUSED 放行新任务，必须锁 FAULT 并拒恢复；再次停机全部确认后方可恢复
    ports["audio"].stop_hal_audio = orig_hal_stop
    ok2, tid2 = orch.dispatch_patrol_waypoint(map_id=1, target_id=5, operator_id="op_ryy", now_ms=10_200)
    assert ok2 and tid2
    orig_cancel = ports["nav"].cancel_task
    ports["nav"].cancel_task = lambda _tid: False
    orch.stop_current_execution(operator_id="op_ryy", now_ms=10_300)
    assert orch.scene == SceneMode.FAULT
    assert orch.active_nav_task_ids == [tid2]
    assert orch.get_runtime_snapshot()["stop_unconfirmed_reason"] != ""
    assert orch.confirm_recovery(operator_id="op_ryy", note="导航未取消尝试恢复", now_ms=10_350) is False
    with pytest.raises(RuntimeError):
        orch.handle_traffic_publicity_step(now_ms=10_360)

    # 恢复取消通道并重新执行停机全部确认后，允许人工恢复
    ports["nav"].cancel_task = orig_cancel
    orch.stop_current_execution(operator_id="op_ryy", now_ms=10_400)
    assert orch.active_nav_task_ids == []
    assert orch.get_runtime_snapshot()["stop_unconfirmed_reason"] == ""
    assert orch.confirm_recovery(operator_id="op_ryy", note="停机确认后恢复", now_ms=10_450) is True
    assert orch.scene == SceneMode.IDLE


def test_p0_2_nav_receipt_late_cancel_failure_retains_id_and_blocks_recovery():
    """P0 #2：导航在途期间并发停机且迟到回执取消失败时，保留任务 ID、标记停止未确认并阻断恢复。"""
    orch, ports = _make_orch()
    nav_started = threading.Event()
    nav_release = threading.Event()
    orig_nav = ports["nav"].navigate_to_goal
    orig_cancel = ports["nav"].cancel_task

    def _slow_nav(map_id: int, target_id: int, task_id: int = 0):
        nav_started.set()
        nav_release.wait(timeout=2.0)
        return orig_nav(map_id=map_id, target_id=target_id, task_id=task_id)

    ports["nav"].navigate_to_goal = _slow_nav
    ports["nav"].cancel_task = lambda _tid: False  # 迟到回执取消失败
    errs: list[Exception] = []

    def _worker():
        try:
            orch.dispatch_patrol_waypoint(map_id=1, target_id=6, operator_id="op_ryy", now_ms=20_000)
        except Exception as exc:
            errs.append(exc)

    t = threading.Thread(target=_worker)
    t.start()
    assert nav_started.wait(timeout=1.0)
    orch.takeover_manual(operator_id="op_ryy", reason="导航在途人工接管", now_ms=20_100)
    nav_release.set()
    t.join(timeout=2.0)

    assert len(errs) == 1 and isinstance(errs[0], RuntimeError)
    assert len(orch.active_nav_task_ids) == 1  # 未确认取消的迟到任务被完整保留追踪
    assert orch.confirm_recovery(operator_id="op_ryy", note="存在未取消迟到导航尝试恢复", now_ms=20_200) is False

    # 恢复取消通道并重新停机清空后允许恢复
    ports["nav"].cancel_task = orig_cancel
    orch.stop_current_execution(operator_id="op_ryy", now_ms=20_300)
    assert orch.active_nav_task_ids == []
    assert orch.confirm_recovery(operator_id="op_ryy", note="清空迟到导航后恢复", now_ms=20_400) is True


def test_p0_3_unhealthy_safety_monitor_with_empty_alerts_fails_closed():
    """P0 #3（编排层双保险）：ROS 正常且告警列表为空，但 safety.health_check() 为 False 时自检与恢复必须拒绝。"""
    orch, ports = _make_orch()
    ports["safety"].emergency = EmergencyState()
    ports["safety"].alerts = []
    hds_online = [False]
    ports["safety"].health_check = lambda: hds_online[0]

    rep = orch.run_self_check(now_ms=30_000, operator_id="op_ryy")
    assert rep.passed is False
    assert rep.checks["estop_clear"] is False
    assert rep.checks["safety_alerts_clear"] is False
    _assert_self_check_estop(orch, ports, 30_050)
    assert orch.confirm_recovery("op_ryy", "HDS 离线尝试恢复", now_ms=30_100) is False
    assert orch.scene == SceneMode.ESTOP

    hds_online[0] = True
    assert orch.confirm_recovery("op_ryy", "底层仍急停", now_ms=30_150) is False
    _assert_self_check_estop(orch, ports, 30_160)
    ports["safety"].emergency = EmergencyState()  # 模拟设备侧已解除急停
    assert orch.confirm_recovery(operator_id="op_ryy", note="HDS 恢复在线后确认", now_ms=30_200) is True
    assert orch.scene == SceneMode.IDLE


def test_h02_queue_call_takeover_after_audio_accepted_settles_unconfirmed_and_resolvable():
    """H02 编排边界：音频端已受理播报（ok=True）但写回执前发生人工接管时，结算为 UNCONFIRMED 且可人工结案去重。"""
    from hall_service.queue_service import DualSourceQueueService

    queue = DualSourceQueueService(allowed_windows={"1", "2"}, dedup_window_ms=300_000, clock=lambda: 40_000)
    queue.submit_manual_call(ticket_no="A109", window_id="1", operator_id="op_ryy", timestamp_ms=40_000)

    orch, ports = _make_orch(queue_port=queue)
    orig_tts = ports["audio"].play_tts

    def _tts_then_takeover(text: str, trace_id: str):
        # 模拟语音端已受理播报，但编排写回执前执勤人员立即接管控制权
        res = orig_tts(text, trace_id)
        orch.takeover_manual(operator_id="op_ryy", reason="播报已受理后突发接管", now_ms=40_050)
        return res

    ports["audio"].play_tts = _tts_then_takeover
    with queue.track_attempt(require_receipt=True) as attempt:
        with pytest.raises(RuntimeError, match="人工接管"):
            orch.handle_queue_call(now_ms=40_000)
        assert attempt.settled_retry_reason == "UNCONFIRMED"

    retries = queue.pending_retries()
    assert len(retries) == 1
    assert retries[0][0].ticket_no == "A109"
    assert retries[0][1] == "UNCONFIRMED"

    resolved_tickets: list[str] = []
    resolved = queue.resolve_retry("A109", lambda rec: resolved_tickets.append(rec.ticket_no))
    assert resolved is not None and resolved.ticket_no == "A109"
    assert resolved_tickets == ["A109"]
    assert queue.pending_retries() == []
    # 已人工结案后纳入去重，不再重复录单
    with pytest.raises(Exception):
        queue.submit_manual_call(ticket_no="A109", window_id="1", operator_id="op_ryy", timestamp_ms=40_100)


def test_h02_queue_call_takeover_after_audio_rejected_stays_interrupted():
    """H02 对照：音频未受理（ok=False）后发生接管，应结算为 INTERRUPTED（不可走未确认人工结案）。"""
    from hall_service.queue_service import DualSourceQueueService

    queue = DualSourceQueueService(allowed_windows={"1", "2"}, dedup_window_ms=300_000, clock=lambda: 41_000)
    queue.submit_manual_call(ticket_no="A110", window_id="1", operator_id="op_ryy", timestamp_ms=41_000)

    orch, ports = _make_orch(queue_port=queue)

    def _reject_tts_then_takeover(text: str, trace_id: str):
        orch.takeover_manual(operator_id="op_ryy", reason="音频未受理后接管", now_ms=41_050)
        return False, trace_id

    ports["audio"].play_tts = _reject_tts_then_takeover
    with queue.track_attempt(require_receipt=True) as attempt:
        with pytest.raises(RuntimeError, match="人工接管"):
            orch.handle_queue_call(now_ms=41_000)
        assert attempt.settled_retry_reason == "INTERRUPTED"

    retries = queue.pending_retries()
    assert len(retries) == 1 and retries[0][1] == "INTERRUPTED"


def test_s02_early_stop_deducts_unused_worken_and_tracks_unknown_duration():
    """S02：动作受理后提前停止仅累计实际执行时长；时钟倒退或停机未确认时未知区间转入 unknown_duration_ms 单列。"""
    # 1. 计划 6000ms，受理后 120ms 手动停止 -> 实际累计 120ms，unknown_duration_ms == 0
    orch, ports = _make_orch()
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=50_000)
    d1 = orch.handle_traffic_publicity_step(now_ms=50_000)
    assert d1.executed is True
    assert orch.get_runtime_snapshot()["metrics"]["worken_active_ms"] == 6_000

    orch.stop_current_execution(operator_id="op_ryy", now_ms=50_120, reason="提前停止")
    m1 = orch.get_runtime_snapshot()["metrics"]
    assert m1["worken_active_ms"] == 120
    assert m1["unknown_duration_ms"] == 0

    # 2. 计划 6000ms，受理后立即急停（0ms）-> 扣回完整 6000ms，累计保持 120ms
    assert orch.confirm_recovery(operator_id="op_ryy", note="恢复", now_ms=50_200) is True
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=51_000)
    assert orch.handle_traffic_publicity_step(now_ms=51_000).executed is True
    orch.trigger_estop(reason="受理即急停", now_ms=51_000, operator_id="op_ryy")
    m2 = orch.get_runtime_snapshot()["metrics"]
    assert m2["worken_active_ms"] == 120
    assert m2["unknown_duration_ms"] == 0

    # 3. 时钟倒退（now_ms < start_ms）导致实际区间不可确认 -> 扣回计划时长并单列 unknown_duration_ms
    ports["safety"].emergency = EmergencyState()
    assert orch.confirm_recovery(operator_id="op_ryy", note="解除急停", now_ms=52_000) is True
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=53_000)
    assert orch.handle_traffic_publicity_step(now_ms=53_000).executed is True
    orch.takeover_manual(operator_id="op_ryy", reason="时钟回退接管", now_ms=52_500)
    m3 = orch.get_runtime_snapshot()["metrics"]
    assert m3["worken_active_ms"] == 120
    assert m3["unknown_duration_ms"] == 6_000

    # 4. 停机回执失败（无法确认底层是否停下）-> 扣回计划时长并单列 unknown_duration_ms
    assert orch.confirm_recovery(operator_id="op_ryy", note="接管恢复", now_ms=54_000) is True
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=55_000)
    assert orch.handle_traffic_publicity_step(now_ms=55_000).executed is True
    orig_stop_tts = ports["audio"].stop_tts
    ports["audio"].stop_tts = lambda _tid=None: False
    orch.stop_current_execution(operator_id="op_ryy", now_ms=55_200, reason="停机通道故障")
    ports["audio"].stop_tts = orig_stop_tts
    m4 = orch.get_runtime_snapshot()["metrics"]
    assert m4["worken_active_ms"] == 120
    assert m4["unknown_duration_ms"] == 12_000


def test_s02_delayed_motion_start_excludes_wait_time_across_clock_modes():
    """S02 边界 1：动作端延迟 750ms 才受理并启动、启动后 120ms 确认停止，仅计 120ms（不把等待时间计为执行时长）。"""
    from orchestrator.sync_executor import SyncActionAudioExecutor

    # 1. 同一虚拟时基（executor monotonic_ms_fn）：动作端调用后推进 750ms 受理，再过 120ms 停止 -> 精确 120ms
    sim_clock = [10_000]
    orch, ports = _make_orch()
    orch.executor = SyncActionAudioExecutor(
        motion_port=ports["motion"],
        audio_port=ports["audio"],
        polling_guard=orch.config.polling_guard,
        prefer_offline_audio=orch.config.prefer_offline_audio,
        monotonic_ms_fn=lambda: float(sim_clock[0]),
    )
    orig_play = ports["motion"].play_motion

    def _delayed_play(motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
        sim_clock[0] += 750
        return orig_play(motion_id, duration_ms, auto_reset)

    ports["motion"].play_motion = _delayed_play
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=sim_clock[0])
    assert orch.handle_traffic_publicity_step(now_ms=sim_clock[0]).executed is True
    assert sim_clock[0] == 10_750

    sim_clock[0] += 120  # 10_870
    orch.stop_current_execution(operator_id="op_ryy", now_ms=sim_clock[0], reason="启动后120ms停机")
    m1 = orch.get_runtime_snapshot()["metrics"]
    assert m1["worken_active_ms"] == 120
    assert m1["unknown_duration_ms"] == 0

    # 2. 注入同源 clock_ms_fn：即使音频/动作端共同耗时 750ms，受理后采样确认启动时点 -> 精确 120ms
    sim_clock2 = [20_000]
    orch2, ports2 = _make_orch()
    orch2._clock_ms_fn = lambda: sim_clock2[0]
    orig_media = ports2["audio"].play_media_file

    def _delayed_media(file_name: str, trace_id: str, domain: str = "wuhan_traffic"):
        sim_clock2[0] += 750
        return orig_media(file_name, trace_id, domain)

    ports2["audio"].play_media_file = _delayed_media
    ports2["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=sim_clock2[0])
    assert orch2.handle_traffic_publicity_step(now_ms=sim_clock2[0]).executed is True
    sim_clock2[0] += 120
    orch2.stop_current_execution(operator_id="op_ryy", now_ms=sim_clock2[0], reason="音频延迟后120ms停机")
    m2 = orch2.get_runtime_snapshot()["metrics"]
    assert m2["worken_active_ms"] == 120
    assert m2["unknown_duration_ms"] == 0

    # 3. 受理期间时钟倒退（无法确认启动时点）-> 不把等待时间计入 worken_active_ms，直接单列 unknown_duration_ms
    sim_clock3 = [30_000]
    orch3, ports3 = _make_orch()
    orch3._clock_ms_fn = lambda: sim_clock3[0]
    orig_play3 = ports3["motion"].play_motion

    def _backwards_play(motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
        sim_clock3[0] -= 200
        return orig_play3(motion_id, duration_ms, auto_reset)

    ports3["motion"].play_motion = _backwards_play
    ports3["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=30_000)
    assert orch3.handle_traffic_publicity_step(now_ms=30_000).executed is True
    m3 = orch3.get_runtime_snapshot()["metrics"]
    assert m3["worken_active_ms"] == 0
    assert m3["unknown_duration_ms"] == 6_000


def test_s02_consecutive_direct_calls_settle_previous_worken_before_replace_or_partial():
    """S02 边界 2：编排直调连续受理（0ms/100ms 受理 + 200ms 停机）与第二次拒绝时，首笔计划时长均须正确扣回。"""
    # 1. 0ms、100ms 连续直调均受理，200ms 确认停机 -> 总计 200ms（非 6100ms），unknown_duration_ms == 0
    orch, ports = _make_orch()
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=0)
    assert orch.handle_traffic_publicity_step(now_ms=0).executed is True
    assert orch.get_runtime_snapshot()["metrics"]["worken_active_ms"] == 6_000

    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=100)
    assert orch.handle_traffic_publicity_step(now_ms=100).executed is True
    orch.stop_current_execution(operator_id="op_ryy", now_ms=200, reason="二次直调后200ms停机")
    m1 = orch.get_runtime_snapshot()["metrics"]
    assert m1["worken_active_ms"] == 200
    assert m1["unknown_duration_ms"] == 0

    # 2. 0ms 受理，100ms 第二次音频拒绝（PARTIAL：动作覆盖旧通道）+ 200ms 停机 -> 首笔结算为 100ms（非 6000ms）
    orch2, ports2 = _make_orch()
    ports2["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=0)
    assert orch2.handle_traffic_publicity_step(now_ms=0).executed is True

    ports2["audio"].play_media_file = lambda _f, tid, _d="wuhan_traffic": (False, tid)
    ports2["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=100)
    d_partial = orch2.handle_traffic_publicity_step(now_ms=100)
    assert d_partial.executed is False
    orch2.stop_current_execution(operator_id="op_ryy", now_ms=200, reason="部分失败后停机")
    m2 = orch2.get_runtime_snapshot()["metrics"]
    assert m2["worken_active_ms"] == 100
    assert m2["unknown_duration_ms"] == 0

    # 3. 0ms 受理，100ms 第二次动作与语音均拒绝（REJECTED：未覆盖旧通道）+ 200ms 停机 -> 保留追踪并结算为 200ms
    orch3, ports3 = _make_orch()
    ports3["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=0)
    assert orch3.handle_traffic_publicity_step(now_ms=0).executed is True

    ports3["motion"].play_motion = lambda *_a, **_kw: False
    ports3["audio"].play_media_file = lambda _f, tid, _d="wuhan_traffic": (False, tid)
    ports3["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=100)
    d_rej = orch3.handle_traffic_publicity_step(now_ms=100)
    assert d_rej.executed is False
    orch3.stop_current_execution(operator_id="op_ryy", now_ms=200, reason="双拒后停机")
    m3 = orch3.get_runtime_snapshot()["metrics"]
    assert m3["worken_active_ms"] == 200
    assert m3["unknown_duration_ms"] == 0


def test_s02_delayed_takeover_settles_previous_task_at_actual_handover_time():
    """S02 组合时序：旧任务 0ms 启动，100ms 发新请求延迟至 850ms 接替，970ms 停止 -> 850+120=970ms；边界不确定则入未知时长。"""
    from orchestrator.sync_executor import SyncActionAudioExecutor

    # 1. 同源时基（executor monotonic_ms_fn）：0ms 启动，100ms 请求、850ms 受理接替，970ms 停止 -> 970ms
    sim_clock = [0]
    orch, ports = _make_orch()
    orch.executor = SyncActionAudioExecutor(
        motion_port=ports["motion"],
        audio_port=ports["audio"],
        polling_guard=orch.config.polling_guard,
        prefer_offline_audio=orch.config.prefer_offline_audio,
        monotonic_ms_fn=lambda: float(sim_clock[0]),
    )
    orig_play = ports["motion"].play_motion
    delay_next = [0]

    def _maybe_delayed_play(motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
        if delay_next[0]:
            sim_clock[0] += delay_next[0]
        return orig_play(motion_id, duration_ms, auto_reset)

    ports["motion"].play_motion = _maybe_delayed_play
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=0)
    assert orch.handle_traffic_publicity_step(now_ms=sim_clock[0]).executed is True

    sim_clock[0] = 100
    delay_next[0] = 750  # 100ms 请求，850ms 实际受理接替
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=100)
    assert orch.handle_traffic_publicity_step(now_ms=sim_clock[0]).executed is True
    assert sim_clock[0] == 850

    sim_clock[0] = 970  # 接替后 120ms 停止
    orch.stop_current_execution(operator_id="op_ryy", now_ms=sim_clock[0], reason="延迟接替后120ms停机")
    m1 = orch.get_runtime_snapshot()["metrics"]
    assert m1["worken_active_ms"] == 970
    assert m1["unknown_duration_ms"] == 0

    # 2. 延迟接替但二次音频被拒（PARTIAL）：旧任务持续到 850ms 才被动作覆盖 -> 旧任务结算 850ms
    sim_clock2 = [0]
    orch2, ports2 = _make_orch()
    orch2._clock_ms_fn = lambda: sim_clock2[0]
    orig_play2 = ports2["motion"].play_motion
    delay_next2 = [0]

    def _maybe_delayed_play2(motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
        if delay_next2[0]:
            sim_clock2[0] += delay_next2[0]
        return orig_play2(motion_id, duration_ms, auto_reset)

    ports2["motion"].play_motion = _maybe_delayed_play2
    ports2["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=0)
    assert orch2.handle_traffic_publicity_step(now_ms=0).executed is True

    sim_clock2[0] = 100
    delay_next2[0] = 750
    ports2["audio"].play_media_file = lambda _f, tid, _d="wuhan_traffic": (False, tid)
    ports2["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=100)
    assert orch2.handle_traffic_publicity_step(now_ms=100).executed is False
    orch2.stop_current_execution(operator_id="op_ryy", now_ms=970, reason="延迟部分失败后停机")
    m2 = orch2.get_runtime_snapshot()["metrics"]
    assert m2["worken_active_ms"] == 850
    assert m2["unknown_duration_ms"] == 0

    # 3. 接替期间时钟倒退（接替边界不确定）-> 旧任务与新任务均不计入已知时长，全部单列 unknown_duration_ms
    sim_clock3 = [0]
    orch3, ports3 = _make_orch()
    orch3._clock_ms_fn = lambda: sim_clock3[0]
    orig_play3 = ports3["motion"].play_motion
    backwards_next = [False]

    def _maybe_backwards_play3(motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
        if backwards_next[0]:
            sim_clock3[0] -= 50
        return orig_play3(motion_id, duration_ms, auto_reset)

    ports3["motion"].play_motion = _maybe_backwards_play3
    ports3["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=0)
    assert orch3.handle_traffic_publicity_step(now_ms=0).executed is True

    sim_clock3[0] = 100
    backwards_next[0] = True
    ports3["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=100)
    assert orch3.handle_traffic_publicity_step(now_ms=100).executed is True
    m3 = orch3.get_runtime_snapshot()["metrics"]
    assert m3["worken_active_ms"] == 0
    assert m3["unknown_duration_ms"] == 12_000


def test_p1_01_rerun_self_check_does_not_clear_fault_or_manual_lock():
    """P1-01：运行中进入 FAULT / MANUAL_OVERRIDE 锁定态后，重跑自检不得解除锁定，必须人工 confirm_recovery。"""
    orch, ports = _make_orch()
    assert orch.run_self_check(now_ms=10_000, operator_id="op_ryy").passed is True

    # 过期灯态触发 FAULT
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=10_000)
    dec = orch.handle_traffic_publicity_step(now_ms=20_000)
    assert dec.executed is False
    assert orch.scene == SceneMode.FAULT

    # 即使恢复灯态输入，重跑自检不得解除 FAULT，且依然阻断业务入口
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=20_100)
    rep = orch.run_self_check(now_ms=20_100, operator_id="op_ryy")
    assert rep.passed is False
    assert rep.checks.get("recovery_lock_clear") is False
    assert orch.scene == SceneMode.FAULT
    with pytest.raises(RuntimeError):
        orch.handle_traffic_publicity_step(now_ms=20_200)

    # 经人工确认恢复后，恢复 IDLE 且可正常自检与执行
    assert orch.confirm_recovery(operator_id="op_ryy", note="人工确认解除故障锁", now_ms=20_300) is True
    assert orch.scene == SceneMode.IDLE
    assert orch.run_self_check(now_ms=20_350, operator_id="op_ryy").passed is True


def test_p1_02_unconfirmed_tts_stop_and_sw_estop_persist_across_retries():
    """P1-02：TTS 停止持续失败时重复停止不得丢失原 trace 并报 STOPPED；普通停止不得清除未确认软件急停；冲突/过期停机失败须记 STOP_INCOMPLETE。"""
    orch, ports = _make_orch()
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=10_000)
    dec = orch.handle_traffic_publicity_step(now_ms=10_000)
    assert dec.executed is True
    orig_trace = orch.executor.active_trace_id
    assert orig_trace

    # 1. 原 TTS 停止持续失败：首次与再次停止均须继续点名原 trace、记 STOP_INCOMPLETE 且阻断恢复
    stop_calls: list[str] = []
    orig_stop_tts = ports["audio"].stop_tts

    def _fail_stop_tts(tid: str) -> bool:
        stop_calls.append(tid)
        return False

    ports["audio"].stop_tts = _fail_stop_tts
    orch.stop_current_execution(operator_id="op_ryy", now_ms=10_100, reason="首次停机")
    assert ports["audit"].order[-1].result == "STOP_INCOMPLETE"
    assert orch.executor.active_trace_id == orig_trace
    assert orch.confirm_recovery(operator_id="op_ryy", note="首次停机失败后尝试恢复", now_ms=10_150) is False

    orch.stop_current_execution(operator_id="op_ryy", now_ms=10_200, reason="再次停机仍失败")
    assert stop_calls == [orig_trace, orig_trace]
    assert ports["audit"].order[-1].result == "STOP_INCOMPLETE"
    assert orch.confirm_recovery(operator_id="op_ryy", note="二次停机失败仍不可恢复", now_ms=10_250) is False

    # 恢复 stop_tts 后重停，原 trace 确认停止并允许恢复
    ports["audio"].stop_tts = orig_stop_tts
    orch.stop_current_execution(operator_id="op_ryy", now_ms=10_300, reason="通道恢复后重停")
    assert ports["audit"].order[-1].result == "STOPPED"
    assert orch.executor.active_trace_id is None
    assert orch.confirm_recovery(operator_id="op_ryy", note="确认停机后恢复", now_ms=10_350) is True

    # 2. 软件急停未确认时，普通停止绝不能清除软件急停未确认态
    orig_sw = ports["safety"].trigger_software_estop
    ports["safety"].trigger_software_estop = lambda: False
    orch.trigger_estop(reason="软件急停RPC失败", now_ms=11_000, operator_id="op_ryy", trigger_software=True)
    assert "软件急停未确认" in orch.get_runtime_snapshot()["stop_unconfirmed_reason"]

    orch.stop_current_execution(operator_id="op_ryy", now_ms=11_100, reason="尝试普通停止覆盖")
    assert "软件急停未确认" in orch.get_runtime_snapshot()["stop_unconfirmed_reason"]
    assert ports["audit"].order[-1].result == "STOP_INCOMPLETE"
    assert orch.confirm_recovery(operator_id="op_ryy", note="软件急停未确认不可恢复", now_ms=11_150) is False

    # 重新成功触发软件急停并复位急停状态后方可恢复
    ports["safety"].trigger_software_estop = orig_sw
    orch.trigger_estop(reason="重发软件急停确认", now_ms=11_200, operator_id="op_ryy", trigger_software=True)
    assert orch.get_runtime_snapshot()["stop_unconfirmed_reason"] == ""
    ports["safety"].emergency = EmergencyState()
    assert orch.confirm_recovery(operator_id="op_ryy", note="重发确认并解除后恢复", now_ms=11_250) is True

    # 3. 灯态冲突分支停机失败时，日志记 STOP_INCOMPLETE 且升级 FAULT 阻断恢复
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=12_000)
    assert orch.handle_traffic_publicity_step(now_ms=12_000).executed is True
    ports["audio"].stop_tts = _fail_stop_tts
    conflict_cmd = AuthorizedCommand(
        command_id="cmd_p1_02_conflict",
        operator_id="op_ryy",
        target_phase=LampPhase.GREEN,
        issued_at_ms=12_100,
    )
    dec_conflict = orch.handle_traffic_publicity_step(now_ms=12_100, command=conflict_cmd)
    assert dec_conflict.executed is False
    assert orch.scene == SceneMode.FAULT
    assert ports["audit"].order[-1].result == "STOP_INCOMPLETE"
    assert orch.confirm_recovery(operator_id="op_ryy", note="冲突停机未确认不可恢复", now_ms=12_150) is False


def test_p1_03_dual_rejection_preserves_previous_active_session_ids():
    """P1-03：首笔成功、第二笔动作与语音双拒时，不得覆盖或清空旧任务的 trace_id 与 motion_id。"""
    orch, ports = _make_orch()
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=10_000)
    d1 = orch.handle_traffic_publicity_step(now_ms=10_000)
    assert d1.executed is True
    prev_trace = orch.executor.active_trace_id
    prev_motion = orch.executor.active_motion_id
    assert prev_trace and prev_motion

    ports["motion"].play_motion = lambda *_a, **_kw: False
    ports["audio"].play_media_file = lambda _f, tid, _d="wuhan_traffic": (False, tid)
    d2 = orch.handle_traffic_publicity_step(now_ms=10_100)
    assert d2.executed is False
    assert orch.executor.active_trace_id == prev_trace
    assert orch.executor.active_motion_id == prev_motion

    stopped_traces: list[str] = []
    orig_stop_tts = ports["audio"].stop_tts

    def _spy_stop(tid: str) -> bool:
        stopped_traces.append(tid)
        return orig_stop_tts(tid)

    ports["audio"].stop_tts = _spy_stop
    orch.stop_current_execution(operator_id="op_ryy", now_ms=10_200, reason="停原任务")
    assert stopped_traces == [prev_trace]


def test_p1_04_takeover_during_audit_check_prevents_nav_dispatch():
    """P1-04：导航入口查审计可写性期间发生人工接管，检查返回后必须二次核验代次，新增导航派发为 0。"""
    orch, ports = _make_orch()
    nav_calls: list[tuple[int, int]] = []
    orig_nav = ports["nav"].navigate_to_goal

    def _spy_nav(map_id: int, target_id: int, task_id: int = 0):
        nav_calls.append((map_id, target_id))
        return orig_nav(map_id=map_id, target_id=target_id, task_id=task_id)

    ports["nav"].navigate_to_goal = _spy_nav

    def _audit_check_with_takeover() -> bool:
        orch.takeover_manual(operator_id="op_ryy", reason="审计检查期间完成人工接管", now_ms=20_050)
        return True

    ports["audit"].health_check = _audit_check_with_takeover
    with pytest.raises(RuntimeError, match="人工接管"):
        orch.dispatch_patrol_waypoint(map_id=1, target_id=9, operator_id="op_ryy", now_ms=20_000)
    assert nav_calls == []
    assert orch.active_nav_task_ids == []


def test_p1_06_unconfirmed_audio_receipt_never_retries_and_allows_resolution():
    """P1-06：在线优先无离线文件时，TTS 受理但缺 trace（或拒收）绝不重复发起第二次请求；受理不明按 UNCONFIRMED 结算支持人工结案。"""
    from hall_service.queue_service import DualSourceQueueService

    queue = DualSourceQueueService(allowed_windows={"1"}, dedup_window_ms=300_000, clock=lambda: 30_000)
    queue.submit_manual_call(ticket_no="U101", window_id="1", operator_id="op_ryy", timestamp_ms=30_000)

    orch, ports = _make_orch(queue_port=queue)
    orch.config.network_mode = "online_lan"
    orch.config.prefer_offline_audio = False
    orch.executor._prefer_offline = False

    tts_calls: list[str] = []

    def _accept_missing_trace(text: str, trace_id: str, domain: str = "wuhan_traffic"):
        tts_calls.append(text)
        return True, ""  # 模拟底层受理但回执缺 trace

    ports["audio"].play_tts = _accept_missing_trace
    with queue.track_attempt(require_receipt=True) as attempt:
        rec = orch.handle_queue_call(now_ms=30_000)
        assert rec is not None and rec.ticket_no == "U101"
        assert attempt.settled_retry_reason == "UNCONFIRMED"

    assert len(tts_calls) == 1  # 绝不重复发第二遍请求
    assert ports["audit"].order[-1].result == "UNCONFIRMED"
    assert queue.pending_retries()[0][1] == "UNCONFIRMED"
    assert queue.resolve_retry("U101", lambda _r: None) is not None


def test_p1_07_nested_track_attempt_blocks_cross_ticket_and_duplicate_dispatch():
    """P1-07：同一外层 track_attempt 作用域内禁止传入不同票据串票，且禁止对同一认领重复派发二次播报。"""
    from contracts.models import QueueCallRecord, QueueSource
    from hall_service.queue_service import DualSourceQueueService

    queue = DualSourceQueueService(allowed_windows={"1", "2"}, dedup_window_ms=300_000, clock=lambda: 40_000)
    orch, ports = _make_orch(queue_port=queue)
    rec_a = QueueCallRecord(ticket_no="T001", window_id="1", source=QueueSource.MANUAL, timestamp_ms=40_000, operator_id="op_ryy")
    rec_b = QueueCallRecord(ticket_no="T002", window_id="1", source=QueueSource.MANUAL, timestamp_ms=40_000, operator_id="op_ryy")

    # 1. 已认领 A 后传 B -> 拒绝串票，且 B 不得播报
    with queue.track_attempt() as attempt:
        claimed = queue.claim_manual_call(rec_a)
        assert claimed is not None and attempt.record.ticket_no == "T001"
        with pytest.raises(ValueError, match="拒绝串票"):
            orch.handle_queue_call(now_ms=40_000, manual_call=rec_b)
        assert len(ports["audio"].tts_calls) == 0

    # 2. 同一作用域内先正常派发 A，再次调 handle_queue_call 传 A -> 禁止二次播报
    rec_c = QueueCallRecord(ticket_no="T003", window_id="1", source=QueueSource.MANUAL, timestamp_ms=40_100, operator_id="op_ryy")
    with queue.track_attempt():
        first = orch.handle_queue_call(now_ms=40_100, manual_call=rec_c)
        assert first is not None and first.ticket_no == "T003"
        assert len(ports["audio"].tts_calls) == 1
        with pytest.raises(RuntimeError, match="禁止重复派发"):
            orch.handle_queue_call(now_ms=40_110, manual_call=rec_c)
        assert len(ports["audio"].tts_calls) == 1


def test_p2_contract_validation_and_vision_dedup_pruning():
    """契约与运行态加固：拒绝非法站点 mode 与超周期配时方案，并验证视觉去重表过期清理避免内存无限增长。"""
    from pydantic import ValidationError
    from contracts.models import SiteConfig, TimingPlanOption, VisionEvent

    with pytest.raises(ValidationError):
        SiteConfig(site_id="bad_mode", site_name="错拼模式", mode="simulaton")

    with pytest.raises(ValidationError, match="超过周期"):
        TimingPlanOption(
            plan_id="BAD_OVER_CYCLE",
            name="超周期方案",
            cycle_sec=60,
            main_green_sec=30,
            branch_green_sec=25,
            pedestrian_green_sec=20,
        )

    # 视觉去重表两批各 200 条分隔 400 秒（远超 dedup_window_sec=10s）-> 旧批应被淘汰，仅留 200 键
    orch, ports = _make_orch()
    ports["perception"].events = [
        VisionEvent(event_type=EventType.NO_HELMET, zone_id="z1", track_id=f"T{i:04d}", confidence=0.9, timestamp_ms=10_000)
        for i in range(200)
    ]
    assert len(orch.handle_vision_events(now_ms=10_000)) == 200
    assert len(orch._recent_vision_keys) == 200

    ports["perception"].events = [
        VisionEvent(event_type=EventType.NO_HELMET, zone_id="z1", track_id=f"T{i + 200:04d}", confidence=0.9, timestamp_ms=410_000)
        for i in range(200)
    ]
    assert len(orch.handle_vision_events(now_ms=410_000)) == 200
    assert len(orch._recent_vision_keys) == 200


def test_v03_timing_plan_intersection_ownership_rejects_mismatch():
    """V03 路口归属：方案库声明 jiangan_sim_t_junction_01 时，传入 outside_qa_99 必须降级转人工；同路口对照正常推荐。"""
    from orchestrator.config_loader import load_offline_timing_plans
    from perception.timing import OfflineTimingAdvisor

    plans = load_offline_timing_plans(REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml")
    assert all(p.intersection_id == "jiangan_sim_t_junction_01" for p in plans)

    orch, ports = _make_orch()
    now_ms = 60_000
    orch._timing_advisor = OfflineTimingAdvisor(clock_ms_fn=lambda: now_ms)
    orch._timing_plans = plans
    # 从采集侧预置本站快照，不从当前请求推断来源。
    snapshot = ports["perception"].snapshot
    snapshot.source_site_id = "wuhan_jiangan_template"
    snapshot.timestamp_ms = now_ms

    # 1. 错配路口 outside_qa_99 -> 降级 NO_VALID_DATA 转人工，不输出 PLAN_OFF_PEAK
    rec_bad = orch.handle_traffic_timing_step(
        intersection_id="outside_qa_99",
        period_label="10:00-11:00",
        now_ms=now_ms,
    )
    assert rec_bad.recommended_plan_id == "NO_VALID_DATA"
    assert rec_bad.simulation_only is True
    assert rec_bad.estimated_queue_reduction_pct == 0.0
    assert "人工复核" in rec_bad.rationale
    assert ports["audit"].order[-1].result == "INTERSECTION_MISMATCH"
    assert ports["audit"].order[-1].human_review_required is True

    # 2. 对照：匹配路口 jiangan_sim_t_junction_01 -> 正常输出模拟推荐
    now_ms += 500
    snapshot.timestamp_ms = now_ms
    rec_ok = orch.handle_traffic_timing_step(
        intersection_id="jiangan_sim_t_junction_01",
        period_label="10:00-11:00",
        now_ms=now_ms,
    )
    assert rec_ok.recommended_plan_id != "NO_VALID_DATA"
    assert rec_ok.simulation_only is True
    assert ports["audit"].order[-1].result == "SIMULATION_ONLY"


def test_late_hall_query_stop_failure_and_non_bool_stop_acks_block_recovery():
    """迟到问答播报补停失败或停机通道返回非布尔值时，均必须锁定未确认态并阻断 confirm_recovery。"""
    from contracts.models import HallQueryRequest, HallQueryResult

    class _SimpleKB:
        def query_approved_kb(self, req: HallQueryRequest, threshold: float) -> HallQueryResult:
            return HallQueryResult(
                answer_text="请携带身份证原件前往综合窗口办理。",
                confidence=0.95,
                matched_doc_ids=["doc_1"],
                needs_human_review=False,
            )

    orch, ports = _make_orch()
    orch._hall_kb = _SimpleKB()

    # 1. 问答播报在途被接管，迟到回执触发补停但 stop_tts 返回非布尔 "UNCONFIRMED" -> 阻断恢复
    orig_tts = ports["audio"].play_tts

    def _tts_during_takeover(text: str, trace_id: str):
        res = orig_tts(text, trace_id)
        orch.takeover_manual(operator_id="op_ryy", reason="问答在途接管", now_ms=70_050)
        return res

    ports["audio"].play_tts = _tts_during_takeover
    ports["audio"].stop_tts = lambda _tid: "UNCONFIRMED"  # 非布尔真不得视为确认停机
    with pytest.raises(RuntimeError, match="人工接管"):
        orch.handle_hall_query(HallQueryRequest(query_text="换证需要什么材料", timestamp_ms=70_000))
    assert orch.get_runtime_snapshot()["stop_unconfirmed_reason"] != ""
    assert orch.confirm_recovery(operator_id="op_ryy", note="迟到补停失败尝试恢复", now_ms=70_100) is False

    # 2. 三路停止返回非布尔值（"ok"/1）均记 STOP_INCOMPLETE 且阻断恢复，仅字面 True 才放行
    ports["audio"].stop_tts = lambda _tid: True
    ports["audio"].stop_hal_audio = lambda: 1  # 非布尔 True
    orch.stop_current_execution(operator_id="op_ryy", now_ms=70_200)
    assert ports["audit"].order[-1].result == "STOP_INCOMPLETE"
    assert orch.confirm_recovery(operator_id="op_ryy", note="非布尔停音尝试恢复", now_ms=70_250) is False

    ports["audio"].stop_hal_audio = lambda: True
    ports["motion"].reset_motion = lambda _mid="": "OK"  # 非布尔 True
    orch.stop_current_execution(operator_id="op_ryy", now_ms=70_300)
    assert ports["audit"].order[-1].result == "STOP_INCOMPLETE"
    assert orch.confirm_recovery(operator_id="op_ryy", note="非布尔复位尝试恢复", now_ms=70_350) is False

    ports["motion"].reset_motion = lambda _mid="": True
    orch.stop_current_execution(operator_id="op_ryy", now_ms=70_400)
    assert ports["audit"].order[-1].result == "STOPPED"
    assert orch.confirm_recovery(operator_id="op_ryy", note="全字面True确认后恢复", now_ms=70_450) is True


def test_phase_switch_rejection_clears_old_phase_and_escalates_on_stop_failure():
    """灯态切换（绿转红）：新指令部分或全被拒时必须核清旧绿灯动作与语音；停不下来则锁定 FAULT 转人工。"""
    # 1. 绿灯先执行成功 -> 切红灯且新动作与语音双拒 -> 必须立刻核清旧绿灯动作与语音并暂停
    orch, ports = _make_orch()
    ports["signal"].lamp = SignalLampState(phase=LampPhase.GREEN, timestamp_ms=80_000)
    assert orch.handle_traffic_publicity_step(now_ms=80_000).executed is True
    assert orch.executor.active_trace_id is not None and orch.executor.active_motion_id is not None

    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=80_200)
    ports["motion"].play_motion = lambda *_a, **_kw: False
    ports["audio"].play_media_file = lambda _f, tid, _d="wuhan_traffic": (False, tid)
    dec = orch.handle_traffic_publicity_step(now_ms=80_200)
    assert dec.executed is False
    assert orch.scene == SceneMode.PAUSED
    assert orch.executor.active_trace_id is None
    assert orch.executor.active_motion_id is None
    assert orch.get_runtime_snapshot()["metrics"]["worken_active_ms"] == 200

    # 2. 绿灯先执行成功 -> 切红灯新语音被拒且清理旧绿灯时停音失败 -> 锁定 FAULT + STOP_INCOMPLETE 阻断恢复
    orch2, ports2 = _make_orch()
    ports2["signal"].lamp = SignalLampState(phase=LampPhase.GREEN, timestamp_ms=81_000)
    assert orch2.handle_traffic_publicity_step(now_ms=81_000).executed is True
    ports2["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=81_200)
    ports2["audio"].play_media_file = lambda _f, tid, _d="wuhan_traffic": (False, tid)
    ports2["audio"].stop_tts = lambda _tid: False
    dec2 = orch2.handle_traffic_publicity_step(now_ms=81_200)
    assert dec2.executed is False
    assert orch2.scene == SceneMode.FAULT
    assert ports2["audit"].order[-1].result == "STOP_INCOMPLETE"
    assert orch2.confirm_recovery(operator_id="op_ryy", note="跨相位停不下来不可恢复", now_ms=81_300) is False


def test_tts_timeout_never_falls_back_and_hall_query_respects_1024_byte_limit():
    """播报超时禁重发离线音频 + 问答播报按 1024 字节上限完整送播不截断 200 字，超 1024B 拒绝谎报 ANSWERED。"""
    from contracts.models import HallQueryRequest, HallQueryResult

    # 1. 在线宣传 TTS 超时抛异常 -> 绝不回退离线媒体，receipt.audio_mode == "unconfirmed"
    orch, ports = _make_orch()
    orch.config.network_mode = "online_lan"
    orch.config.prefer_offline_audio = False
    orch.executor._prefer_offline = False

    def _timeout_tts(*_a, **_kw):
        raise TimeoutError("tts rpc timeout")

    ports["audio"].play_tts = _timeout_tts
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=90_000)
    dec = orch.handle_traffic_publicity_step(now_ms=90_000)
    assert dec.executed is False
    assert dec.receipt is not None and dec.receipt.audio_mode == "unconfirmed"
    assert len(ports["audio"].media_calls) == 0

    # 2. 合法 260 字中文问答（780B <= 1024B）必须完整送播不截断 200 字；超过 1024B 不静默截断且不记 ANSWERED
    long_valid_answer = "请携带身份证原件与驾驶证办理。" * 18  # 270 字 / 810 字节 <= 1024B
    too_long_answer = "超长业务说明材料清单。" * 40  # 440 字 / 1320 字节 > 1024B
    sent_texts: list[str] = []

    class _LongKB:
        def __init__(self, text: str) -> None:
            self.text = text

        def query_approved_kb(self, req: HallQueryRequest, threshold: float) -> HallQueryResult:
            return HallQueryResult(
                answer_text=self.text,
                confidence=0.92,
                matched_doc_ids=["doc_long"],
                needs_human_review=False,
            )

    orch2, ports2 = _make_orch()
    orig_tts2 = ports2["audio"].play_tts

    def _spy_tts(text: str, trace_id: str):
        sent_texts.append(text)
        return orig_tts2(text, trace_id)

    ports2["audio"].play_tts = _spy_tts
    orch2._hall_kb = _LongKB(long_valid_answer)
    orch2.handle_hall_query(HallQueryRequest(query_text="详细办理流程", timestamp_ms=91_000))
    assert sent_texts == [long_valid_answer]
    assert ports2["audit"].order[-1].result == "ANSWERED"

    orch2._hall_kb = _LongKB(too_long_answer)
    orch2.handle_hall_query(HallQueryRequest(query_text="超长办理流程", timestamp_ms=92_000))
    assert len(sent_texts) == 1  # 未截断强发
    assert ports2["audit"].order[-1].result == "AUDIO_TOO_LONG"
    assert ports2["audit"].order[-1].human_review_required is True


def test_offline_hall_qa_audio_resolution_and_low_conf_isolation():
    """方案 A1：离线无网下大厅问答按审核音频/站点映射走 PlayMediaFile，低分转人工绝不误播文档音频。"""
    from contracts.models import HallQueryRequest, HallQueryResult

    orch, ports = _make_orch()
    orch.config.network_mode = "offline_lan"
    orch.config.prefer_offline_audio = True
    orch.config.hall_fallback_audio_file = "hall/fallback_human.wav"
    orch.config.hall_doc_audio_map = {"doc_renew": "hall/doc_renew.wav"}

    # 模拟纯离线现场：play_tts 不可用
    ports["audio"].play_tts = lambda text, trace_id, domain="wuhan_traffic": (False, trace_id)

    class _DynamicKB:
        def __init__(self) -> None:
            self.next_res: HallQueryResult | None = None

        def query_approved_kb(self, req: HallQueryRequest, threshold: float) -> HallQueryResult:
            assert self.next_res is not None
            return self.next_res

    kb = _DynamicKB()
    orch._hall_kb = kb

    # 1. 结果直接带 offline_audio_file -> 直接走 PlayMediaFile 成功
    kb.next_res = HallQueryResult(
        answer_text="期满换证请带身份证和体检证明。",
        confidence=0.95,
        matched_doc_ids=["doc_direct"],
        needs_human_review=False,
        offline_audio_file="hall/doc_direct.wav",
    )
    orch.handle_hall_query(HallQueryRequest(query_text="期满换证", timestamp_ms=100_000))
    assert ports["audio"].media_calls[-1][0] == "hall/doc_direct.wav"
    assert ports["audit"].order[-1].result == "ANSWERED"
    assert ports["audit"].order[-1].metadata["audio_mode"] == "offline_media"
    assert ports["audit"].order[-1].metadata["offline_file"] == "hall/doc_direct.wav"

    # 2. 结果未带 offline_audio_file 但唯一 doc_id 在站点 hall_doc_audio_map 中 -> 走站点映射离线音频
    kb.next_res = HallQueryResult(
        answer_text="换证请前往1号窗口。",
        confidence=0.90,
        matched_doc_ids=["doc_renew"],
        needs_human_review=False,
    )
    orch.handle_hall_query(HallQueryRequest(query_text="换证窗口", timestamp_ms=101_000))
    assert ports["audio"].media_calls[-1][0] == "hall/doc_renew.wav"
    assert ports["audit"].order[-1].result == "ANSWERED"

    # 3. 命中低分文档（含 offline_audio_file）被编排转人工 -> 绝不误播文档音频，改播统一兜底音频
    kb.next_res = HallQueryResult(
        answer_text="不确定的答复",
        confidence=0.20,
        matched_doc_ids=["doc_renew"],
        needs_human_review=False,
        offline_audio_file="hall/doc_renew.wav",
    )
    res_low = orch.handle_hall_query(HallQueryRequest(query_text="特殊行政复议", timestamp_ms=102_000))
    assert res_low.needs_human_review is True
    assert res_low.offline_audio_file == "hall/fallback_human.wav"
    assert ports["audio"].media_calls[-1][0] == "hall/fallback_human.wav"
    assert ports["audit"].order[-1].result == "FALLBACK_HUMAN"

    # 4. OfflineSpeechAssetPort 抛异常 -> 安全降级，无音频时记 AUDIO_FAIL 而不崩状态机
    class _BrokenAssetPort:
        def resolve_hall_answer_audio(self, result: HallQueryResult) -> str:
            raise RuntimeError("hdu storage timeout")

        def prepare_queue_call_audio(self, record, window_label: str, direction_hint: str, speech_text: str) -> str:
            raise RuntimeError("hdu storage timeout")

        def health_check(self) -> bool:
            return True

    orch._offline_speech = _BrokenAssetPort()
    kb.next_res = HallQueryResult(
        answer_text="未预录音频的新增问答。",
        confidence=0.92,
        matched_doc_ids=["doc_unmapped"],
        needs_human_review=False,
    )
    orch.handle_hall_query(HallQueryRequest(query_text="新增业务", timestamp_ms=103_000))
    assert ports["audit"].order[-1].result == "AUDIO_FAIL"


def test_offline_queue_call_asset_preparation_h02_and_preemption():
    """方案 B2/B1：离线叫号通过 OfflineSpeechAssetPort 制备单文件走 PlayMediaFile，制备期间急停按 INTERRUPTED 拦截。"""
    from contextlib import contextmanager
    from dataclasses import dataclass

    @dataclass
    class _Attempt:
        record: QueueCallRecord | None = None
        settled_retry_reason: str | None = None

    class _TrackQueue:
        def __init__(self, items: list[QueueCallRecord]) -> None:
            self.items = list(items)
            self.finished: list[str | None] = []

        @contextmanager
        def track_attempt(self):
            yield _Attempt()

        def claim_manual_call(self, record: QueueCallRecord) -> QueueCallRecord:
            return record

        def fetch_next_call(self) -> QueueCallRecord | None:
            return self.items.pop(0) if self.items else None

        def submit_manual_call(self, ticket_no: str, window_id: str, operator_id: str, timestamp_ms: int) -> QueueCallRecord:
            return QueueCallRecord(ticket_no=ticket_no, window_id=window_id, source=QueueSource.MANUAL, timestamp_ms=timestamp_ms, operator_id=operator_id)

        def finish_attempt(self, attempt: _Attempt, retry_reason: str | None = None) -> None:
            attempt.settled_retry_reason = retry_reason
            self.finished.append(retry_reason)

    orch, ports = _make_orch()
    orch.config.network_mode = "offline_lan"
    orch.config.prefer_offline_audio = True
    ports["audio"].play_tts = lambda text, trace_id, domain="wuhan_traffic": (False, trace_id)

    prepared_calls: list[tuple[str, str]] = []

    class _OfflineQueueAssetPort:
        def __init__(self) -> None:
            self.on_prepare = None

        def resolve_hall_answer_audio(self, result) -> str:
            return ""

        def prepare_queue_call_audio(self, record: QueueCallRecord, window_label: str, direction_hint: str, speech_text: str) -> str:
            prepared_calls.append((record.ticket_no, window_label))
            if self.on_prepare is not None:
                self.on_prepare()
            return f"queue/call_{record.ticket_no}.wav"

        def health_check(self) -> bool:
            return True

    asset_port = _OfflineQueueAssetPort()
    orch._offline_speech = asset_port
    rec1 = QueueCallRecord(ticket_no="A109", window_id="W01", source=QueueSource.MANUAL, timestamp_ms=110_000, operator_id="op1")
    rec2 = QueueCallRecord(ticket_no="A110", window_id="W01", source=QueueSource.MANUAL, timestamp_ms=111_000, operator_id="op1")
    queue = _TrackQueue([rec1, rec2])
    orch._queue = queue

    # 1. 正常离线叫号：单文件制备后单次调用 PlayMediaFile，成功结算
    got = orch.handle_queue_call(now_ms=110_100)
    assert got == rec1
    assert prepared_calls[-1][0] == "A109"
    assert ports["audio"].media_calls[-1][0] == "queue/call_A109.wav"
    assert ports["audit"].order[-1].result == "CALLED"
    assert ports["audit"].order[-1].metadata["audio_mode"] == "offline_media"
    assert ports["audit"].order[-1].metadata["offline_file"] == "queue/call_A109.wav"
    assert queue.finished == [None]

    # 2. 制备期间发生急停：临界区拦截按 INTERRUPTED 结算，绝不发 PlayMediaFile 也不误标 UNCONFIRMED
    media_before = len(ports["audio"].media_calls)
    asset_port.on_prepare = lambda: orch.trigger_estop(reason="制备期间急停", now_ms=111_050)
    with pytest.raises(RuntimeError):
        orch.handle_queue_call(now_ms=111_100)
    assert len(ports["audio"].media_calls) == media_before
    assert queue.finished[-1] == "INTERRUPTED"


def test_hall_audio_muted_display_only_mode():
    """方案 A3/B3：开启 hall_audio_muted 后大厅问答与叫号仅屏显留痕，零音频调用且兼容结算。"""
    from contracts.models import HallQueryRequest, HallQueryResult

    orch, ports = _make_orch()
    orch.config.hall_audio_muted = True

    tts_called = []
    ports["audio"].play_tts = lambda *a, **kw: (tts_called.append(a) or (True, "t"))
    asset_called = []

    class _SpyAssetPort:
        def resolve_hall_answer_audio(self, result) -> str:
            asset_called.append("hall")
            return "hall/a.wav"

        def prepare_queue_call_audio(self, record, window_label: str, direction_hint: str, speech_text: str) -> str:
            asset_called.append("queue")
            return "queue/q.wav"

        def health_check(self) -> bool:
            return True

    class _SimpleKB:
        def query_approved_kb(self, req: HallQueryRequest, threshold: float) -> HallQueryResult:
            return HallQueryResult(answer_text="请携带身份证。", confidence=0.95, matched_doc_ids=["d1"])

    orch._offline_speech = _SpyAssetPort()
    orch._hall_kb = _SimpleKB()

    orch.handle_hall_query(HallQueryRequest(query_text="换证", timestamp_ms=120_000))
    qa_entry = ports["audit"].order[-1]
    assert qa_entry.result == "ANSWERED"
    assert qa_entry.metadata["audio_mode"] == "muted_display_only"
    assert qa_entry.metadata["muted"] is True

    manual = QueueCallRecord(ticket_no="B023", window_id="W01", source=QueueSource.MANUAL, timestamp_ms=121_000, operator_id="op1")
    orch.handle_queue_call(now_ms=121_100, manual_call=manual)
    q_entry = ports["audit"].order[-1]
    assert q_entry.result == "CALLED"
    assert q_entry.metadata["audio_mode"] == "muted_display_only"
    assert q_entry.metadata["muted"] is True
    assert "静音避让" in q_entry.human_annotation
    assert len(ports["audio"].media_calls) == 0
    assert len(tts_called) == 0
    assert len(asset_called) == 0


@pytest.mark.parametrize("channel", ["stop_tts", "stop_hal_audio", "reset_motion"])
@pytest.mark.parametrize("interleave", ["recover", "estop", "takeover"])
def test_issue30_publicity_cleanup_all_stop_channels_and_first_success_receipt(
    channel: str, interleave: str
):
    """#30 增量回归：三停机通道阻塞期间均登记在途并拦截恢复/派发；首次成功回执被抢占时不覆盖急停/接管且不误记失败。"""
    from concurrent.futures import ThreadPoolExecutor

    orch, ports = _make_orch()
    assert orch.run_self_check(now_ms=9_000, operator_id="op_ryy").passed is True
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=10_000)
    assert orch.handle_traffic_publicity_step(now_ms=10_000).executed is True

    entered = threading.Event()
    release = threading.Event()
    target_port = ports["motion"] if channel == "reset_motion" else ports["audio"]
    orig_fn = getattr(target_port, channel)

    def _blocked_once(*args, **kwargs):
        if entered.is_set():
            return orig_fn(*args, **kwargs)
        entered.set()
        assert release.wait(5)
        return orig_fn(*args, **kwargs)

    setattr(target_port, channel, _blocked_once)
    nav_calls: list[tuple] = []
    orig_nav = ports["nav"].navigate_to_goal
    ports["nav"].navigate_to_goal = lambda **kw: (nav_calls.append((kw,)) or orig_nav(**kw))

    recovered = False
    dispatched = False
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(orch.handle_traffic_publicity_step, 19_000)
        try:
            assert entered.wait(3)
            snap_during = orch.get_runtime_snapshot()
            assert snap_during["stop_in_flight"] > 0
            if interleave == "recover":
                recovered = orch.confirm_recovery("op_ryy", "在途尝试恢复", 19_001)
                try:
                    dispatched, _ = orch.dispatch_patrol_waypoint(1, 2, "op_ryy", 19_002)
                except RuntimeError:
                    dispatched = False
            elif interleave == "estop":
                orch.trigger_estop("阻塞期急停", 19_001, operator_id="op_ryy")
            else:
                orch.takeover_manual("op_ryy", "阻塞期接管", 19_001)
            audit_start = len(ports["audit"].order)
        finally:
            release.set()
        if interleave == "recover":
            assert future.result(timeout=5).executed is False
        else:
            with pytest.raises(RuntimeError):
                future.result(timeout=5)

    snap_after = orch.get_runtime_snapshot()
    assert snap_after["stop_in_flight"] == 0
    assert recovered is False and dispatched is False and nav_calls == []
    late_results = [e.result for e in ports["audit"].order[audit_start:]]
    assert "STOP_INCOMPLETE" not in late_results
    if interleave == "estop":
        assert orch.scene == SceneMode.ESTOP and orch.control_owner == ControlOwner.HUMAN
    elif interleave == "takeover":
        assert orch.scene == SceneMode.MANUAL_OVERRIDE and orch.control_owner == ControlOwner.HUMAN
    else:
        assert orch.scene == SceneMode.FAULT


@pytest.mark.parametrize("risk_kind", ["A2000003", "H1_FATAL"])
def test_issue31_recovery_rejection_locks_immediately_and_dedups_repeated_polls(risk_kind: str):
    """#31 增量回归：IDLE/AUTO 下恢复检出告警立即锁定防新导航；持续告警重复巡检不虚增 estop_count；升级 H1 必补发软件急停。"""
    orch, ports = _make_orch()
    assert orch.run_self_check(now_ms=10_000, operator_id="op_ryy").passed is True

    sw_calls = 0
    orig_sw = ports["safety"].trigger_software_estop

    def _spy_sw() -> bool:
        nonlocal sw_calls
        sw_calls += 1
        return orig_sw()

    ports["safety"].trigger_software_estop = _spy_sw

    if risk_kind == "A2000003":
        ports["safety"].alerts = [
            HDSAlert(
                alert_id="a1",
                alert_code="A2000003",
                level=AlertLevel.H5_STATUS,
                description="物理急停拍下",
            )
        ]
    else:
        ports["safety"].alerts = [
            HDSAlert(
                alert_id="h1",
                alert_code="A9990001",
                level=AlertLevel.H1_FATAL,
                description="底盘致命故障",
            )
        ]

    # 1. 第 5 秒恢复被拒 -> 立即锁定 ESTOP/HUMAN，不再停留 IDLE/AUTO
    assert orch.confirm_recovery("op_ryy", "尝试恢复", now_ms=15_000) is False
    assert orch.scene == SceneMode.ESTOP
    assert orch.control_owner == ControlOwner.HUMAN
    assert orch.metrics.estop_count == 1
    assert sw_calls == (1 if risk_kind == "H1_FATAL" else 0)

    # 2. 第 5.1 秒紧接着派发导航必须被拒绝，模拟导航端口提交数为 0
    with pytest.raises(RuntimeError):
        orch.dispatch_patrol_waypoint(1, 101, "op_ryy", 15_100)
    assert ports["nav"].active_tasks == {}

    # 3. 持续同一告警多次巡检和重复恢复，estop_count 维持 1 不虚增
    assert orch.poll_safety_monitors(now_ms=20_500) is True
    assert orch.confirm_recovery("op_ryy", "重复恢复", now_ms=21_000) is False
    assert orch.metrics.estop_count == 1

    # 4. 原本为 A2000003（未发软件急停）锁定时，新出现 H1_FATAL 必须补发软件急停，绝不因去重漏发
    if risk_kind == "A2000003":
        ports["safety"].alerts.append(
            HDSAlert(
                alert_id="h2",
                alert_code="A9990002",
                level=AlertLevel.H1_FATAL,
                description="新增致命故障",
            )
        )
        assert orch.poll_safety_monitors(now_ms=26_000) is True
        assert sw_calls == 1
        assert orch.metrics.estop_count == 2


def test_issue32_late_nav_cancel_preserves_audio_stop_failure():
    """#32 增量回归：停音通道失败对照下，迟到导航取消失败不覆盖停音未确认原因。"""
    from concurrent.futures import ThreadPoolExecutor

    orch, ports = _make_orch()
    assert orch.run_self_check(now_ms=9_000, operator_id="op_ryy").passed is True

    entered = threading.Event()
    release = threading.Event()
    orig_nav = ports["nav"].navigate_to_goal
    orig_cancel = ports["nav"].cancel_task
    orig_hal = ports["audio"].stop_hal_audio

    def _delayed_nav(**kwargs):
        res = orig_nav(**kwargs)
        entered.set()
        assert release.wait(5)
        return res

    ports["nav"].navigate_to_goal = _delayed_nav
    ports["nav"].cancel_task = lambda task_id: False
    ports["audio"].stop_hal_audio = lambda: False

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(orch.dispatch_patrol_waypoint, 1, 2, "op_ryy", 10_000)
        try:
            assert entered.wait(3)
            orch.stop_current_execution("op_ryy", 10_100)
            orig_reason = orch.get_runtime_snapshot()["stop_unconfirmed_reason"]
            assert "停音或动作复位未确认" in orig_reason
        finally:
            release.set()
        with pytest.raises(RuntimeError):
            future.result(timeout=5)

    combined = orch.get_runtime_snapshot()["stop_unconfirmed_reason"]
    assert "停音或动作复位未确认" in combined
    assert "导航任务未确认取消:" in combined

    ports["nav"].cancel_task = orig_cancel
    orch.stop_current_execution("op_ryy", 10_200)
    assert orch.active_nav_task_ids == []
    assert "停音或动作复位未确认" in orch.get_runtime_snapshot()["stop_unconfirmed_reason"]
    assert orch.confirm_recovery("op_ryy", "停音未确认", 10_300) is False

    ports["audio"].stop_hal_audio = orig_hal
    orch.stop_current_execution("op_ryy", 10_400)
    assert orch.confirm_recovery("op_ryy", "全部核清", 10_500) is True


def test_issue33_offline_preflight_blocks_motion_and_unifies_hall_answer_source():
    """#33 增量回归：离线同步动作前实时预检缺素材/超时/被抢占不发动作（大厅静音不豁免）；大厅问答统一 selected_doc_id 来源且转人工只用本站兜底。"""
    from contracts.models import HallQueryRequest, HallQueryResult

    orch, ports = _make_orch()
    orch.config.network_mode = "offline_lan"
    orch.config.prefer_offline_audio = True
    orch.config.hall_audio_muted = True  # 大厅静音绝不豁免宣传素材预检
    assert orch.run_self_check(now_ms=9_000, operator_id="op_ryy").passed is True

    # 1. media_ready 返回 False 或抛超时异常 -> 动作和音频调用均为 0
    ports["audio"].media_ready = lambda name: False
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=10_000)
    dec1 = orch.handle_traffic_publicity_step(now_ms=10_000)
    assert dec1.executed is False
    assert len(ports["motion"].played) == 0
    assert len(ports["audio"].media_calls) == 0
    assert ports["audit"].order[-1].result == "REJECTED"

    def _timeout_ready(_name: str) -> bool:
        raise TimeoutError("hdu ready timeout")

    ports["audio"].media_ready = _timeout_ready
    dec2 = orch.handle_traffic_publicity_step(now_ms=10_100)
    assert dec2.executed is False
    assert len(ports["motion"].played) == 0

    # 2. 预检返回期间被急停抢占 -> 动作和音频调用均为 0
    def _estop_during_ready(_name: str) -> bool:
        orch.trigger_estop("预检期间急停", now_ms=10_200, operator_id="op_ryy")
        return True

    ports["audio"].media_ready = _estop_during_ready
    with pytest.raises(RuntimeError):
        orch.handle_traffic_publicity_step(now_ms=10_200)
    assert len(ports["motion"].played) == 0
    assert len(ports["audio"].media_calls) == 0

    # 3. 恢复后验证大厅问答多候选 selected_doc_id 与错配拦截、转人工仅用本站兜底
    ports["safety"].emergency = EmergencyState()
    assert orch.confirm_recovery("op_ryy", "恢复测试大厅问答", now_ms=10_300) is True
    orch.config.hall_audio_muted = False
    orch.config.hall_fallback_audio_file = "hall/fallback_site.wav"
    orch.config.hall_doc_audio_map = {"DOC_A": "hall/a.wav", "DOC_B": "hall/b.wav"}
    ports["audio"].media_ready = lambda name: True
    ports["audio"].play_tts = lambda *a, **kw: (False, "no_tts")

    class _MultiDocKB:
        def __init__(self) -> None:
            self.res: HallQueryResult | None = None

        def query_approved_kb(self, req: HallQueryRequest, threshold: float) -> HallQueryResult:
            assert self.res is not None
            return self.res

    kb = _MultiDocKB()
    orch._hall_kb = kb

    # 3a. 多候选带明确 selected_doc_id="DOC_A" -> 精准命中 hall/a.wav
    kb.res = HallQueryResult(
        answer_text="A业务答复",
        confidence=0.95,
        matched_doc_ids=["DOC_A", "DOC_B"],
        selected_doc_id="DOC_A",
    )
    orch.handle_hall_query(HallQueryRequest(query_text="咨询A", timestamp_ms=11_000))
    assert ports["audio"].media_calls[-1][0] == "hall/a.wav"
    assert ports["audit"].order[-1].result == "ANSWERED"

    # 3b. 返回 DOC_A 却携带 DOC_B 显式文件 -> 拒播不误播 B
    media_before = len(ports["audio"].media_calls)
    kb.res = HallQueryResult(
        answer_text="A业务答复",
        confidence=0.95,
        matched_doc_ids=["DOC_A", "DOC_B"],
        selected_doc_id="DOC_A",
        offline_audio_file="hall/b.wav",
    )
    tts_before = len(ports["audio"].tts_calls)
    mismatch = orch.handle_hall_query(HallQueryRequest(query_text="错配测试", timestamp_ms=11_100))
    assert len(ports["audio"].media_calls) == media_before
    assert len(ports["audio"].tts_calls) == tts_before
    assert mismatch.needs_human_review is True
    entry = ports["audit"].order[-1]
    assert entry.result == "FALLBACK_HUMAN" and entry.human_review_required is True
    assert entry.metadata["source_verified"] is False
    assert entry.metadata["block_reason"] == "source_unverified_blocked"
    assert entry.metadata["audio_accepted"] is False

    # 3c. 转人工结果即使携带 hall/b.wav 也绝不误播 B，只播本站兜底
    kb.res = HallQueryResult(
        answer_text="请人工复核",
        confidence=0.95,
        matched_doc_ids=["DOC_B"],
        needs_human_review=True,
        offline_audio_file="hall/b.wav",
    )
    res_human = orch.handle_hall_query(HallQueryRequest(query_text="转人工", timestamp_ms=11_200))
    assert res_human.offline_audio_file == "hall/fallback_site.wav"
    assert ports["audio"].media_calls[-1][0] == "hall/fallback_site.wav"
    assert ports["audit"].order[-1].result == "FALLBACK_HUMAN"


def test_issue34_timing_rejects_mismatched_perception_source_site():
    """#34 增量回归：快照或感知实例声明的站点与当前编排不符时，降级 NO_VALID_DATA 并双记录审计。"""
    from contracts.models import TimingPlanOption, TimingRecommendation, TrafficFlowSnapshot

    orch, ports = _make_orch()
    orch._timing_plans = [
        TimingPlanOption(
            plan_id="PLAN_OFF_PEAK",
            intersection_id="jiangan_sim_t_junction_01",
            name="平峰均衡方案",
            applicable_periods=["08:00-09:00"],
            cycle_sec=80,
            main_green_sec=36,
            branch_green_sec=22,
            pedestrian_green_sec=16,
        )
    ]

    class _StubAdvisor:
        def recommend_plan(self, snapshot, plans):
            return TimingRecommendation(
                intersection_id=snapshot.intersection_id,
                recommended_plan_id=plans[0].plan_id,
                recommended_plan_name=plans[0].name,
                rationale="stub",
                simulation_only=True,
                estimated_queue_reduction_pct=12.0,
            )

    orch._timing_advisor = _StubAdvisor()
    ports["perception"].snapshot = TrafficFlowSnapshot(
        intersection_id="jiangan_sim_t_junction_01",
        period_label="08:00-09:00",
        main_queue_len=5,
        branch_queue_len=2,
        pedestrian_count=3,
        timestamp_ms=10_000,
        source_site_id="wuhan_jiangan_8f_hall_sim",
    )
    rec = orch.handle_traffic_timing_step("jiangan_sim_t_junction_01", "08:00-09:00", 10_100)
    assert rec.recommended_plan_id == "NO_VALID_DATA"
    assert rec.estimated_queue_reduction_pct == 0.0
    entry = ports["audit"].order[-1]
    assert entry.result == "SITE_SOURCE_MISMATCH"
    assert entry.metadata["expected_site_id"] == orch.config.site_id
    assert entry.metadata["source_site_id"] == "wuhan_jiangan_8f_hall_sim"


def test_issue35_reminder_handover_followed_by_phase_switch_does_not_reclean_old_publicity():
    """#35 增量回归：视觉提醒接替旧宣传后切绿灯且部分受理，不因残留旧相位重复扣减或触发 phase_switch_cleanup。"""
    sim_now = [10_000]
    orch, ports = _make_orch()
    orch._clock_ms_fn = lambda: sim_now[0]
    assert orch.run_self_check(now_ms=9_000, operator_id="op_ryy").passed is True

    # 10,000ms 启动 6s 红灯宣传
    ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=10_000)
    assert orch.handle_traffic_publicity_step(now_ms=10_000).executed is True

    # 11,000ms 注入 NO_HELMET 提醒并双受理 -> 旧宣传一次性结算为 1,000ms 且清空旧相位
    sim_now[0] = 11_000
    ports["perception"].events.append(
        VisionEvent(
            event_type=EventType.NO_HELMET,
            zone_id="z1",
            track_id="T_handover_1",
            confidence=0.95,
            timestamp_ms=11_000,
        )
    )
    assert len(orch.handle_vision_events(now_ms=11_000)) == 1

    # 12,000ms 切绿灯且动作拒绝、音频受理 -> 不应触发旧相位 phase_switch_cleanup，旧宣传保持 1,000ms
    sim_now[0] = 12_000
    ports["signal"].lamp = SignalLampState(phase=LampPhase.GREEN, timestamp_ms=12_000)
    ports["motion"].healthy = False
    dec = orch.handle_traffic_publicity_step(now_ms=12_000)
    assert dec.executed is False
    entry = ports["audit"].order[-1]
    assert entry.result == "PARTIAL"
    assert "phase_switch_cleanup" not in entry.metadata

    ports["motion"].healthy = True
    sim_now[0] = 14_000
    orch.stop_current_execution("op_ryy", 14_000)
    snap = orch.get_runtime_snapshot()["metrics"]
    assert snap["worken_active_ms"] == 1_000
    assert snap["unknown_duration_ms"] == 0
