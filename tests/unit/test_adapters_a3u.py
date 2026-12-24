"""A3U AimDK V3.3 硬件适配器、模拟信号源与本地仿真驱动单元测试。

零第三方网络依赖（不依赖 httpx），可在 CI 最小依赖环境下直接通过。
"""

from __future__ import annotations

import http.client
import json
import sys
import threading
import types
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from adapters import (
    A3UAudioAdapter,
    A3UMotionAdapter,
    A3UNavAdapter,
    A3USafetyAdapter,
    AimDKRpcClient,
    HttpTestSignalSourceAdapter,
    MockSignalSourceAdapter,
    OfflineSpeechAdapter,
    Ros2EmergencySubscriber,
    RpcResponse,
    SimAudioAdapter,
    SimMotionAdapter,
    SimNavAdapter,
    SimSafetyAdapter,
    build_adapters_from_site_config,
)
from contracts import (
    AimDKEndpointsConfig,
    AlertLevel,
    EmergencyState,
    LampPhase,
    NavTaskState,
    PollingGuardConfig,
    RobotAudioPort,
    RobotMotionPort,
    RobotNavPort,
    RobotSafetyPort,
    SceneMode,
    SignalSourcePort,
    TTSStatus,
)
from contracts.models import HDSAlert
from orchestrator import (
    build_orchestrator_from_files,
    load_site_config,
    verify_port_bindings,
)
from tests.fakes.in_memory_ports import FakeAuditLogPort
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL, build_scenario_orchestrator

REPO_ROOT = Path(__file__).resolve().parents[2]


class _FakeClock:
    """可控单调时钟，用于精确验证 0.2 Hz 与 < 1 Hz 频控门控。"""

    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class _StubTransport:
    """可记录请求并按 URL 路由返回模拟 JSON 的测试传输层。"""

    def __init__(self, handler) -> None:
        self._handler = handler
        self.calls: list[tuple[str, str, dict[str, Any] | None]] = []

    def __call__(
        self,
        method: str,
        url: str,
        payload: dict[str, Any] | None,
        timeout: float,
    ) -> RpcResponse:
        self.calls.append((method, url, payload))
        return self._handler(method, url, payload)


@pytest.fixture
def assets(tmp_path):
    """为原有回执测试准备非空的本地模拟 HDU 资产。"""
    for stem in (
        "traffic_red_publicity", "traffic_green_publicity", "a", "b", "old", "new",
        "test", "fallback",
    ):
        (tmp_path / f"{stem}.pcm").write_bytes(bytes(32))
    return OfflineSpeechAdapter(tmp_path, synthesize=lambda _: bytes(32), simulation_only=True)


def test_all_adapters_satisfy_runtime_checkable_protocols():
    cfg_sim = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml")
    sim_bundle = build_adapters_from_site_config(cfg_sim)
    sim_statuses = verify_port_bindings(
        **sim_bundle.as_orchestrator_kwargs(),
        audit_port=FakeAuditLogPort(),
    )
    assert all(s.bound and s.compliant for s in sim_statuses if s.required)

    cfg_hw = cfg_sim.model_copy(update={"mode": "hardware"})
    hw_bundle = build_adapters_from_site_config(cfg_hw)
    hw_statuses = verify_port_bindings(
        **hw_bundle.as_orchestrator_kwargs(),
        audit_port=FakeAuditLogPort(),
    )
    assert all(s.bound and s.compliant for s in hw_statuses if s.required)
    assert isinstance(hw_bundle.motion_port, RobotMotionPort)
    assert isinstance(hw_bundle.audio_port, RobotAudioPort)
    assert isinstance(hw_bundle.nav_port, RobotNavPort)
    assert isinstance(hw_bundle.safety_port, RobotSafetyPort)
    assert isinstance(hw_bundle.signal_port, SignalSourcePort)


def test_a3u_motion_adapter_protocol_and_empty_reset():
    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
        if url.endswith("/rpc/aimdk.protocol.MotionCommandService/SendMotionCommand"):
            return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})
        if url.endswith("/rpc/aimdk.protocol.MotionControlActionService/GetAction"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"info": {"current_action": "MotionControlAction_MOTION"}},
            )
        return RpcResponse(ok=False, status_code=404)

    transport = _StubTransport(handler)
    client = AimDKRpcClient(transport=transport)
    motion = A3UMotionAdapter(
        endpoints=AimDKEndpointsConfig(),
        rpc_client=client,
        require_motion_mode_for_health=True,
    )

    # 非法入参应直接拦截，不发 RPC
    assert motion.play_motion("   ", 5000) is False
    assert motion.play_motion("/mcap/stop.mcap", 0) is False
    assert len(transport.calls) == 0

    assert motion.health_check() is True
    assert motion.play_motion("/agibot/data/stop.mcap", 6000, auto_reset=True) is True
    assert motion.pause_motion("") is True
    # 空 motion_id 复位时自动回退到最近一次播放的 motion_id
    assert motion.reset_motion("") is True
    assert motion.last_motion_id == ""

    send_calls = [c for c in transport.calls if c[1].endswith("SendMotionCommand")]
    assert len(send_calls) == 3
    assert send_calls[0][1] == (
        "http://10.42.10.12:56444/rpc/aimdk.protocol.MotionCommandService/SendMotionCommand"
    )
    assert send_calls[0][2] == {
        "motion_id": "/agibot/data/stop.mcap",
        "duration_ms": 6000,
        "cmd_end": True,
        "cmd_pause": False,
        "cmd_reset": False,
        "cmd_repeat": False,
    }
    assert send_calls[1][2]["cmd_pause"] is True
    assert send_calls[2][2]["cmd_reset"] is True
    assert send_calls[2][2]["motion_id"] == "/agibot/data/stop.mcap"


def test_a3u_audio_adapter_official_quirks_and_rate_limit(assets):
    clock = _FakeClock(10.0)
    status_seq = ["TTSStatusType_Playing", "TTSStatusType_NOTInQue"]
    status_idx = 0

    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
        nonlocal status_idx
        if url.endswith("/rpc/aimdk.protocol.TTSService/PlayTTS"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={
                    "is_sucess": True,  # 官方协议少一个 c
                    "trace_id": f"{payload['trace_id']}_rand99",
                },
            )
        if url.endswith("/rpc/aimdk.protocol.TTSService/PlayMediaFile"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={
                    "is_sucess": True,
                    "trace_id": payload["trace_id"],
                },
            )
        if url.endswith("/rpc/aimdk.protocol.TTSService/GetAudioStatus"):
            val = status_seq[min(status_idx, len(status_seq) - 1)]
            status_idx += 1
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"tts_status": {"tts_status": val}},
            )
        if url.endswith("/rpc/aimdk.protocol.TTSService/StopTTSTraceId"):
            # 官方协议：固定返回 CommonState_UNKNOWN，HTTP 200 即成功
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"state": "CommonState_UNKNOWN"},
            )
        if url.endswith("/rpc/aimdk.protocol.HalAudioService/PlayFile"):
            assert "channles" in payload  # 官方拼写
            return RpcResponse(ok=True, status_code=200, data={"is_success": True})
        if url.endswith("/rpc/aimdk.protocol.HalAudioService/StopPlay"):
            return RpcResponse(ok=True, status_code=200, data={"is_success": True})
        if url.endswith("/rpc/aimdk.protocol.RobotFunctionSettingService/ConfigControl"):
            if payload["operation"] == "ConfigControlOperation_GetConfig":
                return RpcResponse(
                    ok=True,
                    status_code=200,
                    data={"configs": {"key": "SystemVolume", "value": "80"}},
                )
            return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})
        return RpcResponse(ok=False, status_code=404)

    transport = _StubTransport(handler)
    audio = A3UAudioAdapter(
        media_ready=assets.media_ready,
        endpoints=AimDKEndpointsConfig(),
        polling_guard=PollingGuardConfig(audio_poll_interval_sec=1.25),
        rpc_client=AimDKRpcClient(transport=transport),
        monotonic_fn=clock,
    )

    # 1) PlayTTS > 1024 UTF-8 字节直接本地拦截
    ok_long, tid_long = audio.play_tts("测" * 400, "req_long")
    assert ok_long is False and tid_long == "req_long"
    assert len(transport.calls) == 0

    # 2) PlayTTS 正常返回服务端随机后缀 trace_id
    ok_tts, srv_trace = audio.play_tts("请规范佩戴安全头盔", "req_01")
    assert ok_tts is True and srv_trace == "req_01_rand99"

    # 3) PlayMediaFile 原样回传 ID，后续查询和打断均使用该 ID
    ok_media, media_trace = audio.play_media_file("traffic_red_publicity.pcm", "req_02")
    assert ok_media is True and media_trace == "req_02"

    # 4) GetAudioStatus 严格遵守 < 1 Hz（1.25 s）限流
    assert audio.get_audio_status(media_trace) == TTSStatus.PLAYING
    clock.advance(0.5)  # 未满 1.25 s，返回缓存不发新 RPC
    assert audio.get_audio_status(media_trace) == TTSStatus.PLAYING
    assert status_idx == 1
    clock.advance(0.8)  # 满 1.3 s，放行查询
    assert audio.get_audio_status(media_trace) == TTSStatus.NOT_IN_QUE
    assert status_idx == 2

    # 5) StopTTSTraceId 返回 CommonState_UNKNOWN 但 HTTP 200 仍判成功
    assert audio.stop_tts(media_trace) is True
    assert transport.calls[-1][2] == {"trace_id": "req_02"}
    assert audio.stop_hal_audio() is True

    # 6) HAL 音频 .pcm 缺声道/采样率应拦截，完整参数使用 channles 字段
    assert audio.play_hal_file("warn.pcm") is False
    assert audio.play_hal_file("warn.pcm", channels=1, samplerate=16000) is True
    assert audio.get_system_volume() == 80
    assert audio.set_system_volume(65) is True
    assert audio.health_check() is True


def test_a3u_nav_adapter_task_id_conversion_and_rate_limit():
    clock = _FakeClock(20.0)
    state_calls = 0

    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
        nonlocal state_calls
        if url.endswith("/rpc/aimdk.protocol.PncService/PlanningNaviToGoal"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"task_id": "9820900024371944166", "state": "CommonState_SUCCESS"},
            )
        if url.endswith("/rpc/aimdk.protocol.PncService/PlanningNaviToPose2D"):
            assert payload["pose"]["position"] == {"x": 1.5, "y": 2.5}
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"task_id": "9820900024371944167", "state": "CommonState_SUCCESS"},
            )
        if url.endswith("/rpc/aimdk.protocol.TTSService/GetAudioStatus"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"tts_status": {"tts_status": "TTSStatusType_NOTInQue"}},
            )
        if url.endswith("/rpc/aimdk.protocol.PncService/ActionGetState"):
            state_calls += 1
            assert isinstance(payload["task_id"], int)
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"task_id": str(payload["task_id"]), "state": "PncServiceState_RUNNING"},
            )
        if url.endswith(("/ActionPause", "/ActionResume", "/ActionCancel")):
            assert isinstance(payload["task_id"], int)
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"task_id": str(payload["task_id"]), "state": "CommonState_SUCCESS"},
            )
        return RpcResponse(ok=False, status_code=404)

    transport = _StubTransport(handler)
    nav = A3UNavAdapter(
        endpoints=AimDKEndpointsConfig(),
        polling_guard=PollingGuardConfig(nav_poll_interval_sec=1.25),
        rpc_client=AimDKRpcClient(transport=transport),
        monotonic_fn=clock,
    )

    ok_goal, tid = nav.navigate_to_goal(map_id=1, target_id=3)
    assert ok_goal is True and tid == "9820900024371944166"

    # 频控验证：1.25 s 内不重复请求 ActionGetState
    assert nav.get_task_state(tid) == NavTaskState.RUNNING
    clock.advance(0.5)
    assert nav.get_task_state(tid) == NavTaskState.RUNNING
    assert state_calls == 1
    clock.advance(0.8)
    assert nav.get_task_state(tid) == NavTaskState.RUNNING
    assert state_calls == 2

    assert nav.pause_task(tid) is True
    assert nav.resume_task(tid) is True
    assert nav.cancel_task(tid) is True

    ok_pose, tid2 = nav.navigate_to_pose2d(map_id=1, x=1.5, y=2.5, angle=1.57)
    assert ok_pose is True and tid2 == "9820900024371944167"
    assert nav.health_check() is True


def test_a3u_safety_adapter_hds_rate_limit_estop_and_ros_override():
    clock = _FakeClock(100.0)
    hds_calls = 0
    estop_active = True

    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
        nonlocal hds_calls
        if url.endswith("/rpc/aimdk.protocol.HalEmergencyService/SetEmergencyCommand"):
            return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})
        if url.endswith("/rpc/aimdk.protocol.HDSService/GetAlertList"):
            hds_calls += 1
            alerts = [
                {
                    "id": "101",
                    "appeared_timestamp": "1764000000000",
                    "alert_code": "A2000003",
                    "state": "AlertState_ACTIVE" if estop_active else "AlertState_CLEARED",
                    "level": "AlertLevel_H5_STATUS",
                    "description": "estop pressed",
                    "alert_text": {"zh_CN": "急停拍下"},
                },
                {
                    "id": "102",
                    "appeared_timestamp": "1764000001000",
                    "alert_code": "A1000001",
                    "state": "AlertState_CLEARED",
                    "level": "AlertLevel_H4_WARNING",
                    "description": "already cleared",
                },
            ]
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": alerts}})
        return RpcResponse(ok=False, status_code=404)

    transport = _StubTransport(handler)
    safety = A3USafetyAdapter(
        endpoints=AimDKEndpointsConfig(),
        polling_guard=PollingGuardConfig(alert_poll_interval_sec=5.0),
        rpc_client=AimDKRpcClient(transport=transport),
        monotonic_fn=clock,
    )

    # 1) 首次拉取：仅保留 ACTIVE 告警，正确识别 A2000003（level 为 H5_STATUS）及中文描述
    alerts = safety.get_active_alerts()
    assert len(alerts) == 1
    assert alerts[0].alert_code == "A2000003"
    assert alerts[0].level == AlertLevel.H5_STATUS
    assert alerts[0].description == "急停拍下"
    assert hds_calls == 1

    # 2) 无 ROS 2 时，在 5.0 s 内查询急停态复用缓存，不超 0.2 Hz 频控
    clock.advance(2.0)
    em_state = safety.get_emergency_state()
    assert em_state.is_triggered is True
    assert em_state.wired_emergency_stop is True
    assert hds_calls == 1

    # 3) 先确认已处置本次底层急停，物理复位后仍须等待 HDS 刷新
    assert safety.acknowledge_hardware_estop(safety.pending_hardware_estop_id)
    assert safety.get_emergency_state().wired_emergency_stop
    estop_active = False
    clock.advance(3.1)
    assert safety.get_emergency_state().is_triggered is False
    assert safety.get_active_alerts() == []
    assert hds_calls == 2

    # 4) 主动软件急停锁存与解除
    assert safety.trigger_software_estop() is True
    assert safety.get_emergency_state().software_emergency_stop is True
    assert safety.release_software_estop() is True
    assert safety.get_emergency_state().is_triggered is True  # 旧 HDS 缓存不能确认解除
    clock.advance(5)
    assert safety.get_emergency_state().is_triggered is False

    # 5) ROS 2 载荷注入实时覆盖
    ros_state = safety.update_ros_emergency_payload(
        {
            "data": {
                "reason": "Reason_WIRELESS",
                "wired_emergency_stop": False,
                "wireless_emergency_stop": True,
                "software_emergency_stop": False,
            }
        }
    )
    assert ros_state.wireless_emergency_stop is True
    assert safety.get_emergency_state().wireless_emergency_stop is True


def test_signal_observer_version_and_peek_do_not_poll(monkeypatch):
    signal = MockSignalSourceAdapter(now_ms_fn=lambda: 10_000)
    assert signal.get_signal_state_version() == 0
    first = signal.get_latest_lamp_state()
    monkeypatch.setattr(signal, "get_latest_lamp_state", lambda: pytest.fail("重复读灯"))
    assert signal.peek_cached_lamp_state() == first
    signal.set_phase(LampPhase.GREEN)
    signal.set_phase(LampPhase.RED)
    assert signal.peek_cached_lamp_state() == first
    assert signal.get_signal_state_version() == 2
    signal.set_phase(LampPhase.RED, timestamp_ms=100, is_valid=False)
    stale = signal.peek_cached_lamp_state()
    assert stale.timestamp_ms == 100 and not stale.is_valid
    assert signal.get_signal_state_version() == 3
    signal.clear_manual_timestamp()
    assert signal.peek_cached_lamp_state().timestamp_ms == 10_000
    assert signal.get_signal_state_version() == 4
    http = HttpTestSignalSourceAdapter("http://127.0.0.1/lamp")
    assert not hasattr(http, "get_signal_state_version")
    assert not hasattr(http, "peek_cached_lamp_state")


def test_signal_observer_peek_tracks_automatic_phase_boundaries():
    now = [10_000]
    signal = MockSignalSourceAdapter(
        cycle_schedule=[(LampPhase.RED, 2.0), (LampPhase.GREEN, 3.0)],
        now_ms_fn=lambda: now[0],
    )
    assert signal.peek_cached_lamp_state().phase == LampPhase.RED
    now[0] += 2000
    assert signal.peek_cached_lamp_state().phase == LampPhase.GREEN
    signal.set_phase(LampPhase.YELLOW, timestamp_ms=500)
    assert signal.peek_cached_lamp_state().phase == LampPhase.YELLOW
    signal.clear_manual_timestamp()
    assert signal.peek_cached_lamp_state().phase == LampPhase.GREEN
    now[0] += 3000
    assert signal.peek_cached_lamp_state().phase == LampPhase.RED


def test_signal_source_adapters_mock_cycle_and_compliance_guard():
    now_holder = [10_000]
    mock_sig = MockSignalSourceAdapter(
        cycle_schedule=[(LampPhase.RED, 2.0), (LampPhase.GREEN, 3.0)],
        now_ms_fn=lambda: now_holder[0],
    )
    assert mock_sig.get_latest_lamp_state().phase == LampPhase.RED
    now_holder[0] = 12_500
    assert mock_sig.get_latest_lamp_state().phase == LampPhase.GREEN

    # 合规红线：禁止接入公网/非私有地址的外部信控系统
    with pytest.raises(ValueError, match="合规红线拦截"):
        HttpTestSignalSourceAdapter("https://real-traffic-control.example.com/api/lamp")

    # 私有局域网测试地址正常解析，断连时安全降级为 UNKNOWN / is_valid=False
    online = True

    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
        if not online:
            return RpcResponse(ok=False, status_code=0, error="timeout")
        return RpcResponse(
            ok=True,
            status_code=200,
            data={"phase": "GREEN", "timestamp_ms": 15_000, "is_valid": True},
        )

    http_sig = HttpTestSignalSourceAdapter(
        "http://192.168.1.50:8090/test/lamp",
        rpc_client=AimDKRpcClient(transport=_StubTransport(handler)),
        now_ms_fn=lambda: 15_100,
    )
    lamp_ok = http_sig.get_latest_lamp_state()
    assert lamp_ok.phase == LampPhase.GREEN and lamp_ok.is_valid is True

    online = False
    lamp_fail = http_sig.get_latest_lamp_state()
    assert lamp_fail.phase == LampPhase.UNKNOWN and lamp_fail.is_valid is False


def test_sim_adapters_end_to_end_with_mission_orchestrator():
    cfg = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml")
    bundle = build_adapters_from_site_config(cfg)
    assert isinstance(bundle.motion_port, SimMotionAdapter)
    assert isinstance(bundle.audio_port, SimAudioAdapter)
    assert isinstance(bundle.nav_port, SimNavAdapter)
    assert isinstance(bundle.safety_port, SimSafetyAdapter)
    assert isinstance(bundle.signal_port, MockSignalSourceAdapter)

    audit = FakeAuditLogPort()
    orch = build_orchestrator_from_files(
        REPO_ROOT / "configs" / "scene_template.yaml",
        REPO_ROOT / "configs" / "approved_actions.yaml",
        REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml",
        **bundle.as_orchestrator_kwargs(),
        audit_port=audit,
    )

    # 1) 自检通过
    report = orch.run_self_check(now_ms=10_000, operator_id="op_wx")
    assert report.passed is True

    # 2) 隔离区红灯离线音频 + 动作同步执行
    bundle.signal_port.set_phase(LampPhase.RED, timestamp_ms=10_200)
    dec = orch.handle_traffic_publicity_step(now_ms=10_500)
    assert dec.executed is True
    assert dec.receipt is not None
    assert dec.receipt.audio_mode == "offline_media"
    assert len(bundle.motion_port.played_history) == 1
    assert len(bundle.audio_port.media_history) == 1

    # 3) 巡逻任务下发 + 注入硬件急停 A2000003 抢占取消导航
    ok_nav, task_id = orch.dispatch_patrol_waypoint(1, 2, operator_id="op_wx", now_ms=11_000)
    assert ok_nav is True and task_id

    bundle.safety_port.inject_hardware_estop(wireless=True)
    assert orch.poll_safety_monitors(now_ms=20_000) is True
    assert orch.scene == SceneMode.ESTOP
    assert task_id in bundle.nav_port.cancelled_tasks

    # 未物理复位前拒绝恢复
    assert orch.confirm_recovery("op_wx", "尚未复位", now_ms=21_000) is False
    assert orch.scene == SceneMode.ESTOP

    # 物理复位后人工确认恢复成功
    bundle.safety_port.reset_all_estop_and_alerts()
    assert orch.confirm_recovery("op_wx", "无线急停已复位", now_ms=22_000) is True
    assert orch.scene == SceneMode.IDLE


def test_hardware_adapters_end_to_end_with_mission_orchestrator(assets):
    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
        if url.endswith("/rpc/aimdk.protocol.MotionControlActionService/GetAction"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"info": {"current_action": "MotionControlAction_MOTION"}},
            )
        if url.endswith("/rpc/aimdk.protocol.MotionCommandService/SendMotionCommand"):
            return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})
        if url.endswith("/rpc/aimdk.protocol.RobotFunctionSettingService/ConfigControl"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"configs": {"key": "SystemVolume", "value": "70"}},
            )
        if url.endswith("/rpc/aimdk.protocol.TTSService/GetAudioStatus"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"tts_status": {"tts_status": "TTSStatusType_NOTInQue"}},
            )
        if url.endswith("/rpc/aimdk.protocol.TTSService/PlayMediaFile"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"is_sucess": True, "trace_id": f"{payload['trace_id']}_hw"},
            )
        if url.endswith("/rpc/aimdk.protocol.TTSService/StopTTSTraceId"):
            return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_UNKNOWN"})
        if url.endswith("/rpc/aimdk.protocol.HalAudioService/StopPlay"):
            return RpcResponse(ok=True, status_code=200, data={"is_success": True})
        if url.endswith("/rpc/aimdk.protocol.PncService/ActionGetState"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"task_id": "0", "state": "PncServiceState_IDLE"},
            )
        if url.endswith("/rpc/aimdk.protocol.HDSService/GetAlertList"):
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})
        if url.endswith("/rpc/aimdk.protocol.HalEmergencyService/SetEmergencyCommand"):
            return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})
        return RpcResponse(ok=False, status_code=404)

    cfg = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml").model_copy(
        update={"mode": "hardware"}
    )
    transport = _StubTransport(handler)
    bundle = build_adapters_from_site_config(
        cfg, offline_speech_port=assets,
        rpc_client=AimDKRpcClient(transport=transport),
    )
    orch = build_orchestrator_from_files(
        REPO_ROOT / "configs" / "scene_template.yaml",
        REPO_ROOT / "configs" / "approved_actions.yaml",
        REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml",
        **bundle.as_orchestrator_kwargs(),
        audit_port=FakeAuditLogPort(),
    )

    assert orch.run_self_check(now_ms=10_000, operator_id="op_wx").passed is True
    bundle.signal_port.set_phase(LampPhase.GREEN, timestamp_ms=10_100)
    dec = orch.handle_traffic_publicity_step(now_ms=10_300)
    assert dec.executed is True
    assert dec.receipt is not None and dec.receipt.trace_id.endswith("_hw")

    # 随时一键停止并复位动作
    orch.stop_current_execution(operator_id="op_wx", now_ms=10_800)
    assert orch.scene == SceneMode.PAUSED

    # 触发主动软件急停，并在解除软急停后人工确认恢复
    orch.trigger_estop(reason="演练急停", now_ms=11_000, operator_id="op_wx")
    assert orch.scene == SceneMode.ESTOP
    assert bundle.safety_port.get_emergency_state().software_emergency_stop is True
    assert orch.confirm_recovery("op_wx", "尚未解除软急停", now_ms=11_500) is False
    assert bundle.safety_port.release_software_estop() is True
    assert not orch.confirm_recovery("op_wx", "等待设备确认", now_ms=11_800)
    bundle.safety_port.update_ros_emergency_state(EmergencyState())
    assert orch.confirm_recovery("op_wx", "已解除软急停", now_ms=12_000) is True
    assert orch.scene == SceneMode.IDLE


def test_real_loopback_http_transport_and_first_audio_poll_gate():
    """启动真实 127.0.0.1 HTTP 服务，验证 urllib.request 真实网络收发与异常降级。"""
    received_bodies: list[dict[str, Any]] = []

    class _MockAimDKHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
            body = json.loads(raw) if raw else {}
            received_bodies.append(body)

            if self.path == "/rpc/aimdk.protocol.MotionCommandService/SendMotionCommand":
                self._send_json(200, {"state": "CommonState_SUCCESS"})
            elif self.path == "/rpc/aimdk.protocol.TTSService/GetAudioStatus":
                self._send_json(200, {"tts_status": {"tts_status": "TTSStatusType_Playing"}})
            elif self.path == "/rpc/aimdk.protocol.HalAudioService/StopPlay":
                self._send_json(500, {"error": "internal error"})
            else:
                self._send_json(404, {})

        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/lamp":
                self._send_json(200, {"phase": "RED", "timestamp_ms": 12_345, "is_valid": True})
            else:
                self._send_json(404, {})

        def _send_json(self, code: int, payload: dict[str, Any]) -> None:
            data = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _MockAimDKHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        endpoints = AimDKEndpointsConfig(
            hdu_ip="127.0.0.1",
            adu_ip="127.0.0.1",
            mdu_ip="127.0.0.1",
            motion_rpc_port=port,
            tts_rpc_port=port,
            hal_audio_rpc_port=port,
        )
        client = AimDKRpcClient(timeout_sec=1.5)
        clock = _FakeClock(50.0)

        motion = A3UMotionAdapter(endpoints=endpoints, rpc_client=client)
        assert motion.play_motion("/agibot/data/stop.mcap", 5000) is True
        assert received_bodies[-1]["motion_id"] == "/agibot/data/stop.mcap"

        # 首次直接调用未见过的 trace_id 也应立刻记录门控时间戳，0.2 s 内不重复发包
        audio = A3UAudioAdapter(
            endpoints=endpoints,
            polling_guard=PollingGuardConfig(audio_poll_interval_sec=1.25),
            rpc_client=client,
            monotonic_fn=clock,
        )
        before_count = len(received_bodies)
        assert audio.get_audio_status("unseen_trace_01") == TTSStatus.PLAYING
        clock.advance(0.2)
        assert audio.get_audio_status("unseen_trace_01") == TTSStatus.PLAYING
        assert len(received_bodies) == before_count + 1

        # HTTP 500 安全返回 False，不抛未捕获异常
        assert audio.stop_hal_audio() is False

        # 真实 GET 拉取局域网测试信号灯
        sig = HttpTestSignalSourceAdapter(f"http://127.0.0.1:{port}/lamp", rpc_client=client)
        lamp = sig.get_latest_lamp_state()
        assert lamp.phase == LampPhase.RED and lamp.timestamp_ms == 12_345
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)

    # 服务关闭后（连接被拒绝）应安全降级，不崩溃
    sig_down = HttpTestSignalSourceAdapter(
        f"http://127.0.0.1:{port}/lamp",
        rpc_client=AimDKRpcClient(timeout_sec=0.5),
    )
    lamp_down = sig_down.get_latest_lamp_state()
    assert lamp_down.phase == LampPhase.UNKNOWN and lamp_down.is_valid is False


def test_a3u_safety_fail_closed_on_hds_disconnect_blocks_self_check():
    """HDS 断连、其他服务全正常时，自检必须失败（fail-closed），绝不误判为安全。"""
    clock = _FakeClock(100.0)
    hds_online = False

    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
        # 新编排失联后立即停音和复位，单独确认两条通道，避免混入停机失败。
        if url.endswith("/SendMotionCommand") and payload.get("cmd_reset") is True:
            return RpcResponse(True, 200, {"state": "CommonState_SUCCESS"})
        if url.endswith("/StopPlay"):
            return RpcResponse(True, 200, {"is_success": True})
        if url.endswith("/SetEmergencyCommand"):
            return RpcResponse(True, 200, {"state": "CommonState_SUCCESS"})
        if url.endswith("/rpc/aimdk.protocol.MotionControlActionService/GetAction"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"info": {"current_action": "MotionControlAction_MOTION"}},
            )
        if url.endswith("/rpc/aimdk.protocol.RobotFunctionSettingService/ConfigControl"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"configs": {"key": "SystemVolume", "value": "70"}},
            )
        if url.endswith("/rpc/aimdk.protocol.TTSService/GetAudioStatus"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"tts_status": {"tts_status": "TTSStatusType_NOTInQue"}},
            )
        if url.endswith("/rpc/aimdk.protocol.PncService/ActionGetState"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"task_id": "0", "state": "PncServiceState_IDLE"},
            )
        if url.endswith("/rpc/aimdk.protocol.HDSService/GetAlertList"):
            if not hds_online:
                return RpcResponse(ok=False, status_code=0, error="connection refused")
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})
        return RpcResponse(ok=False, status_code=404)

    client = AimDKRpcClient(transport=_StubTransport(handler))
    cfg = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml").model_copy(
        update={"mode": "hardware"}
    )
    safety = A3USafetyAdapter(
        endpoints=cfg.aimdk,
        polling_guard=cfg.polling_guard,
        rpc_client=client,
        monotonic_fn=clock,
    )
    orch = build_orchestrator_from_files(
        REPO_ROOT / "configs" / "scene_template.yaml",
        REPO_ROOT / "configs" / "approved_actions.yaml",
        REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml",
        motion_port=A3UMotionAdapter(endpoints=cfg.aimdk, rpc_client=client),
        audio_port=A3UAudioAdapter(endpoints=cfg.aimdk, rpc_client=client),
        nav_port=A3UNavAdapter(endpoints=cfg.aimdk, rpc_client=client),
        safety_port=safety,
        signal_port=MockSignalSourceAdapter(),
        audit_port=FakeAuditLogPort(),
    )

    assert orch.config.mode == "simulation"
    # HDS 断连时，即使 motion/audio/nav 全健康，整体自检必须 FAIL
    em_down = safety.get_emergency_state()
    assert em_down.is_triggered is True
    assert em_down.reason == "Reason_SAFETY_MONITOR_UNAVAILABLE"
    assert safety.hds_available is False

    report_fail = orch.run_self_check(now_ms=10_000, operator_id="op_wx")
    assert report_fail.passed is False
    assert report_fail.checks["estop_clear"] is False
    if hasattr(orch, "get_business_readiness"):
        assert orch.scene == SceneMode.ESTOP
        assert orch.control_owner.name == "HUMAN"
    else:
        assert orch.scene == SceneMode.FAULT

    # 恢复 HDS 并推进满 5.0 s 门控后，人工恢复并重新自检通过
    hds_online = True
    clock.advance(5.1)
    assert not orch.confirm_recovery("op_wx", "仅恢复通信", now_ms=15_100)
    assert safety.trigger_software_estop()
    assert safety.release_software_estop()
    safety.update_ros_emergency_state(EmergencyState())
    recovery = {}
    if hasattr(orch, "pending_recovery_event_id"):
        assert orch.pending_recovery_event_id
        recovery["event_id"] = orch.pending_recovery_event_id
    assert orch.confirm_recovery("op_wx", "HDS 通信已恢复", now_ms=16_000, **recovery) is True
    report_ok = orch.run_self_check(now_ms=16_500, operator_id="op_wx")
    assert report_ok.passed is True
    assert safety.hds_available is True


def test_a3u_safety_rejects_malformed_ros_payload_and_preserves_estop_latch():
    """空/残缺 ROS 载荷不得清除已触发的软件急停锁存，且旧 ROS False 帧不得覆盖锁存。"""
    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
        if url.endswith("/rpc/aimdk.protocol.HalEmergencyService/SetEmergencyCommand"):
            return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})
        if url.endswith("/rpc/aimdk.protocol.HDSService/GetAlertList"):
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})
        return RpcResponse(ok=False, status_code=404)

    safety = A3USafetyAdapter(
        endpoints=AimDKEndpointsConfig(),
        rpc_client=AimDKRpcClient(transport=_StubTransport(handler)),
    )
    assert safety.trigger_software_estop() is True
    assert safety.get_emergency_state().software_emergency_stop is True

    # 1) 空载荷 {}、缺字段载荷、非布尔字段均应被拒绝，且不得清除软急停锁存
    with pytest.raises(ValueError, match="为空或格式非法"):
        safety.update_ros_emergency_payload({})
    with pytest.raises(ValueError, match="缺少必需字段"):
        safety.update_ros_emergency_payload({"reason": "Reason_OK"})
    with pytest.raises(ValueError, match="必须为 bool"):
        safety.update_ros_emergency_payload(
            {
                "wired_emergency_stop": "false",
                "wireless_emergency_stop": False,
                "software_emergency_stop": False,
            }
        )
    assert safety.get_emergency_state().software_emergency_stop is True

    # 2) 合法 ROS 帧报 software_emergency_stop=False 时，未显式解除前仍保留本地软急停锁存
    safety.update_ros_emergency_payload(
        {
            "reason": "Reason_UNDEFINED",
            "wired_emergency_stop": False,
            "wireless_emergency_stop": False,
            "software_emergency_stop": False,
        }
    )
    assert safety.get_emergency_state().software_emergency_stop is True

    # 3) 解除回执不能复用旧的正常帧，需等待新状态
    assert safety.release_software_estop() is True
    assert safety.get_emergency_state().software_emergency_stop
    safety.update_ros_emergency_state(EmergencyState())
    assert safety.get_emergency_state().is_triggered is False


def test_a3u_safety_stale_ros_state_falls_back_to_hds_and_fail_closed():
    """ROS 急停状态停更超过有效期后不得绕过失联保护，HDS 也断连时必须 fail-closed。"""
    clock = _FakeClock(100.0)
    hds_online = True

    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
        if url.endswith("/SetEmergencyCommand"):
            return RpcResponse(True, 200, {"state": "CommonState_SUCCESS"})
        if url.endswith("/rpc/aimdk.protocol.HDSService/GetAlertList"):
            if not hds_online:
                return RpcResponse(ok=False, status_code=0, error="timeout")
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})
        return RpcResponse(ok=False, status_code=404)

    safety = A3USafetyAdapter(
        endpoints=AimDKEndpointsConfig(),
        polling_guard=PollingGuardConfig(alert_poll_interval_sec=5.0),
        rpc_client=AimDKRpcClient(transport=_StubTransport(handler)),
        monotonic_fn=clock,
        ros_state_ttl_sec=5.0,
    )

    # 1) 正常 ROS 与在线 HDS 同时确认后才可放行
    safety.update_ros_emergency_payload(
        {
            "reason": "Reason_UNDEFINED",
            "wired_emergency_stop": False,
            "wireless_emergency_stop": False,
            "software_emergency_stop": False,
        }
    )
    assert safety.get_emergency_state().is_triggered is False

    # 2) ROS 停更 60 秒且 HDS 也断连：不得再用过期 ROS 缓存判安全，必须 fail-closed
    hds_online = False
    clock.advance(60.0)
    em_lost = safety.get_emergency_state()
    assert em_lost.is_triggered is True
    assert em_lost.reason == "Reason_SAFETY_MONITOR_UNAVAILABLE"

    # 3) 处置失联并恢复通信，ROS 仍未恢复时需用解除请求之后的新 HDS 快照确认。
    assert safety.trigger_software_estop()
    hds_online = True
    clock.advance(5.1)
    assert safety.release_software_estop()
    assert safety.get_emergency_state().is_triggered
    clock.advance(5)
    assert safety.get_emergency_state().is_triggered is False


def test_signal_source_hard_ssrf_guard_and_strict_response_parsing():
    """验证移除后门参数、拦截各类公网/特殊 IP 与畸形 .local，以及严格校验灯态响应字段。"""
    # 1) 不再存在 allow_non_private_host 后门参数
    with pytest.raises(TypeError):
        HttpTestSignalSourceAdapter(  # type: ignore[call-arg]
            "http://8.8.8.8/lamp",
            allow_non_private_host=True,
        )

    # 2) 严格拦截公网、IPv4-mapped IPv6、0.0.0.0、169.254.169.254 与畸形 .local
    blocked_urls = [
        "https://real-traffic-control.example.com/api/lamp",
        "http://8.8.8.8:8080/lamp",
        "http://[::ffff:8.8.8.8]:8080/lamp",
        "http://0.0.0.0:8080/lamp",
        "http://169.254.169.254/latest/meta-data",
        "http://[fe80::1]/lamp",
        "http://..local/lamp",
        "http://-.local/lamp",
        "http://a..b.local/lamp",
        "http://.local/lamp",
    ]
    for bad_url in blocked_urls:
        with pytest.raises(ValueError):
            HttpTestSignalSourceAdapter(bad_url)

    # 合法私有/回环/mDNS 地址应允许创建
    for good_url in [
        "http://10.42.10.99:8090/lamp",
        "http://172.16.1.10:8090/lamp",
        "http://192.168.1.50:8090/lamp",
        "http://127.0.0.1:8090/lamp",
        "http://[::1]:8090/lamp",
        "http://localhost:8090/lamp",
        "http://lamp-sim-01.local:8090/lamp",
    ]:
        assert HttpTestSignalSourceAdapter(good_url) is not None

    # 3) 响应字段严格解析：缺 timestamp_ms、布尔 timestamp、ANY、"false" 字符串一律判无效
    bad_payloads = [
        {"phase": "RED", "is_valid": True},  # 缺 timestamp_ms，不得静默填 now_ms
        {"phase": "RED", "timestamp_ms": True, "is_valid": True},  # 布尔非整型
        {"phase": "RED", "timestamp_ms": "12345", "is_valid": True},  # 字符串非整型
        {"phase": "ANY", "timestamp_ms": 12_345, "is_valid": True},  # 拒绝 ANY
        {"phase": "UNKNOWN", "timestamp_ms": 12_345, "is_valid": True},
        {"phase": "RED", "timestamp_ms": 12_345, "is_valid": "false"},  # 字符串不得判 True
        {"phase": "RED", "timestamp_ms": 12_345, "is_valid": 1},
        {"phase": None, "timestamp_ms": 12_345, "is_valid": True},
    ]
    for payload in bad_payloads:
        sig = HttpTestSignalSourceAdapter(
            "http://192.168.1.50:8090/lamp",
            rpc_client=AimDKRpcClient(
                transport=_StubTransport(
                    lambda _m, _u, _p, data=payload: RpcResponse(
                        ok=True, status_code=200, data=data
                    )
                )
            ),
        )
        state = sig.get_latest_lamp_state()
        assert state.phase == LampPhase.UNKNOWN and state.is_valid is False

    # 合法 YELLOW 灯态正常放行
    sig_ok = HttpTestSignalSourceAdapter(
        "http://192.168.1.50:8090/lamp",
        rpc_client=AimDKRpcClient(
            transport=_StubTransport(
                lambda _m, _u, _p: RpcResponse(
                    ok=True,
                    status_code=200,
                    data={"phase": "YELLOW", "timestamp_ms": 20_000, "is_valid": True},
                )
            )
        ),
    )
    lamp_ok = sig_ok.get_latest_lamp_state()
    assert lamp_ok.phase == LampPhase.YELLOW and lamp_ok.is_valid is True


def test_rpc_client_blocks_redirects_non_json_200_oversize_and_incomplete_read(monkeypatch):
    """验证禁止 302 重定向、非 JSON HTTP 200 置 ok=False、响应体大小上限与 IncompleteRead 捕获。"""

    class _EdgeHttpHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/redirect":
                self.send_response(302)
                self.send_header("Location", "http://8.8.8.8/real-signal")
                self.end_headers()
            elif self.path == "/html200":
                body = b"<html>not json</html>"
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/big":
                body = b'{"pad":"' + (b"a" * 2048) + b'"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            if length > 0:
                self.rfile.read(length)
            if self.path == "/rpc/aimdk.protocol.TTSService/StopTTSTraceId":
                body = b"plain-ok-text"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _EdgeHttpHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = AimDKRpcClient(timeout_sec=1.5, max_response_bytes=1024)

        # 1) 302 重定向必须被拦截，不得跟随到公网
        r_redir = client.get_json(f"http://127.0.0.1:{port}/redirect")
        assert r_redir.ok is False and r_redir.status_code == 302

        # 2) 非 JSON 对象的 HTTP 200 置 ok=False，但保留 status_code=200
        r_html = client.get_json(f"http://127.0.0.1:{port}/html200")
        assert r_html.ok is False and r_html.status_code == 200

        # 3) StopTTSTraceId 仍可按 status_code == 200 判定成功
        audio = A3UAudioAdapter(
            endpoints=AimDKEndpointsConfig(hdu_ip="127.0.0.1", tts_rpc_port=port),
            rpc_client=client,
        )
        assert audio.stop_tts("trace_01") is True

        # 4) 超出 max_response_bytes 上限返回 ok=False
        r_big = client.get_json(f"http://127.0.0.1:{port}/big")
        assert r_big.ok is False and "上限" in r_big.error
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)

    # 5) 模拟 http.client.IncompleteRead 异常被安全捕获不逃逸
    client_err = AimDKRpcClient(timeout_sec=1.0)

    def _raise_incomplete(*_args: Any, **_kwargs: Any) -> Any:
        raise http.client.IncompleteRead(b"partial")

    monkeypatch.setattr(client_err._opener, "open", _raise_incomplete)
    r_inc = client_err.post_json("http://127.0.0.1:59301/test", {})
    assert r_inc.ok is False and r_inc.status_code == 0

    # 6) httpx 路径显式传 follow_redirects=False
    captured_kwargs: dict[str, Any] = {}

    class _FakeHttpxResp:
        status_code = 200
        content = b'{"ok": true}'

    class _FakeHttpxClient:
        def request(self, method: str, url: str, **kwargs: Any) -> Any:
            captured_kwargs.update(kwargs)
            return _FakeHttpxResp()

    httpx_rpc = AimDKRpcClient(httpx_client=_FakeHttpxClient())
    assert httpx_rpc.get_json("http://127.0.0.1:8080/ping").ok is True
    assert captured_kwargs.get("follow_redirects") is False


def test_safety_expired_ros_estop_hands_off_to_hds_and_health_check_no_tcp_leak(monkeypatch):
    """验证过期 ROS 急停不死锁恢复、HDS 畸形 JSON fail-closed、以及 health_check 不穿透裸 TCP。"""
    clock = _FakeClock(200.0)
    hds_mode = "malformed"  # malformed | healthy | offline

    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
        if url.endswith("/rpc/aimdk.protocol.HalEmergencyService/SetEmergencyCommand"):
            return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})
        if url.endswith("/rpc/aimdk.protocol.HDSService/GetAlertList"):
            if hds_mode == "malformed":
                return RpcResponse(ok=True, status_code=200, data={"unexpected": 1})
            if hds_mode == "offline":
                return RpcResponse(ok=False, status_code=0, error="down")
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})
        return RpcResponse(ok=False, status_code=404)

    client = AimDKRpcClient(transport=_StubTransport(handler))

    def _forbid_tcp(*_args: Any, **_kwargs: Any) -> bool:
        raise AssertionError("冷却期内禁止穿透真实 TCP 探测")

    monkeypatch.setattr(client, "check_tcp_reachable", _forbid_tcp)

    safety = A3USafetyAdapter(
        endpoints=AimDKEndpointsConfig(),
        polling_guard=PollingGuardConfig(alert_poll_interval_sec=5.0),
        rpc_client=client,
        monotonic_fn=clock,
        ros_state_ttl_sec=5.0,
    )

    # 1) HDS 返回畸形 JSON 必须 fail-closed，且冷却期内 health_check 不穿透 TCP 直接返回 False
    assert safety.health_check() is False
    clock.advance(1.0)
    assert safety.health_check() is False
    assert safety.get_emergency_state().reason == "Reason_SAFETY_MONITOR_UNAVAILABLE"

    # 2) ROS 曾报硬件急停后断链超过 TTL：HDS 健康在线且无 A2000003 时交由 HDS 校验，不再死锁
    safety.update_ros_emergency_payload(
        {
            "reason": "Reason_WIRED",
            "wired_emergency_stop": True,
            "wireless_emergency_stop": False,
            "software_emergency_stop": False,
        }
    )
    assert safety.get_emergency_state().wired_emergency_stop is True

    assert safety.trigger_software_estop()
    hds_mode = "healthy"
    clock.advance(6.0)
    # ROS 过期后由 HDS 核验当前状态，但不能丢弃此前未交付的上升沿。
    assert not safety.release_software_estop()
    assert safety.acknowledge_hardware_estop(safety.pending_hardware_estop_id)
    assert safety.release_software_estop()
    assert safety.get_emergency_state().software_emergency_stop
    clock.advance(5)
    assert safety.get_emergency_state().is_triggered is False
    assert safety.health_check() is True

    # 3) 若同时存在软件急停锁存，ROS 过期交接给健康 HDS 后仍须保留软急停锁存
    assert safety.trigger_software_estop() is True
    assert safety.get_emergency_state().software_emergency_stop is True
    assert safety.release_software_estop() is True
    assert safety.get_emergency_state().software_emergency_stop
    clock.advance(5)
    assert safety.get_emergency_state().is_triggered is False


def test_nav_and_audio_health_check_rate_limit_ascii_task_id_and_cache_cap(monkeypatch):
    """验证导航/音频 health_check 频控、不穿透裸 TCP、ASCII task_id 与缓存上限。"""
    clock = _FakeClock(300.0)
    nav_calls = 0
    audio_calls = 0

    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
        nonlocal nav_calls, audio_calls
        if url.endswith("/rpc/aimdk.protocol.PncService/ActionGetState"):
            nav_calls += 1
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"task_id": "0", "state": "PncServiceState_IDLE"},
            )
        if url.endswith("/rpc/aimdk.protocol.TTSService/GetAudioStatus"):
            audio_calls += 1
            assert ":59301/" in url
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"tts_status": {"tts_status": "TTSStatusType_NOTInQue"}},
            )
        if url.endswith("/rpc/aimdk.protocol.PncService/PlanningNaviToGoal"):
            return RpcResponse(
                ok=True,
                status_code=200,
                data={"task_id": str(payload["task_id"]), "state": "CommonState_SUCCESS"},
            )
        return RpcResponse(ok=False, status_code=404)

    client = AimDKRpcClient(transport=_StubTransport(handler))
    monkeypatch.setattr(
        client,
        "check_tcp_reachable",
        lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("单测 stub 不得穿透 TCP")),
    )

    nav = A3UNavAdapter(
        endpoints=AimDKEndpointsConfig(),
        polling_guard=PollingGuardConfig(nav_poll_interval_sec=1.25),
        rpc_client=client,
        monotonic_fn=clock,
        max_cached_tasks=2,
    )
    assert nav.health_check() is True
    clock.advance(0.5)  # 冷却期内复用健康状态，不发第二次 RPC
    assert nav.health_check() is True
    assert nav_calls == 1
    clock.advance(1.0)
    assert nav.health_check() is True
    assert nav_calls == 2

    # ASCII 数字转 int，非 ASCII Unicode 数字保留原字符串
    assert nav._encode_task_id("12345") == 12345
    assert nav._encode_task_id("١٢٣") == "١٢٣"

    # 缓存容量上限验证（max_cached_tasks=2）
    assert nav.navigate_to_goal(1, 1, task_id=101) == (True, "101")
    assert nav.navigate_to_goal(1, 2, task_id=102) == (True, "102")
    assert nav.navigate_to_goal(1, 3, task_id=103) == (True, "103")
    assert list(nav._cached_states.keys()) == ["102", "103"]

    # A3UAudioAdapter.health_check 实际校验 59301 且受 < 1 Hz 门控保护
    audio = A3UAudioAdapter(
        endpoints=AimDKEndpointsConfig(),
        polling_guard=PollingGuardConfig(audio_poll_interval_sec=1.25),
        rpc_client=client,
        monotonic_fn=clock,
    )
    assert audio.health_check() is True
    clock.advance(0.4)
    assert audio.health_check() is True
    assert audio_calls == 1


def test_ros2_emergency_subscriber_normal_error_and_attach_paths(monkeypatch):
    """验证 Ros2EmergencySubscriber 正常解码、异常隔离与 QoS 挂载。"""
    clock = _FakeClock(400.0)
    safety = A3USafetyAdapter(
        endpoints=AimDKEndpointsConfig(),
        rpc_client=AimDKRpcClient(
            transport=_StubTransport(
                lambda _m, _u, _p: RpcResponse(
                    ok=True, status_code=200, data={"data": {"alerts": []}}
                )
            )
        ),
        monotonic_fn=clock,
    )

    # 1) 正常消息更新急停状态
    sub = Ros2EmergencySubscriber(
        safety,
        decoder=lambda msg: msg if isinstance(msg, dict) else None,
    )
    sub._on_message(
        {
            "reason": "Reason_WIRELESS",
            "wired_emergency_stop": False,
            "wireless_emergency_stop": True,
            "software_emergency_stop": False,
        }
    )
    assert safety.get_emergency_state().wireless_emergency_stop is True

    # 2) 畸形消息与 decoder 异常均被安全吞掉，不崩溃且不清除现有状态
    sub._on_message({})
    sub_err = Ros2EmergencySubscriber(
        safety,
        decoder=lambda _msg: (_ for _ in ()).throw(RuntimeError("pb decode failed")),
    )
    sub_err._on_message(object())
    assert safety.get_emergency_state().wireless_emergency_stop is True

    # 3) 注入假 rclpy.qos 验证 QoS 配置为 KEEP_LAST(10) + BEST_EFFORT
    created: dict[str, Any] = {}

    class _FakeNode:
        def create_subscription(self, msg_type: Any, topic: str, cb: Any, qos: Any) -> str:
            created["msg_type"] = msg_type
            created["topic"] = topic
            created["cb"] = cb
            created["qos"] = qos
            return "sub_handle"

    fake_rclpy = types.ModuleType("rclpy")
    fake_qos = types.ModuleType("rclpy.qos")

    class _HistoryPolicy:
        KEEP_LAST = "KEEP_LAST"

    class _ReliabilityPolicy:
        BEST_EFFORT = "BEST_EFFORT"

    class _QoSProfile:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    fake_qos.HistoryPolicy = _HistoryPolicy  # type: ignore[attr-defined]
    fake_qos.ReliabilityPolicy = _ReliabilityPolicy  # type: ignore[attr-defined]
    fake_qos.QoSProfile = _QoSProfile  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "rclpy", fake_rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", fake_qos)

    # 没有解码器时不能宣称已在接收急停状态。
    assert not Ros2EmergencySubscriber(safety).attach_to_node(_FakeNode(), "RosMsgWrapper")
    assert not created
    assert sub.attach_to_node(_FakeNode(), "RosMsgWrapper") is True
    assert created["qos"].kwargs == {
        "history": "KEEP_LAST",
        "depth": 10,
        "reliability": "BEST_EFFORT",
    }


def test_hds_alert_state_undefined_compatible_and_truncated_http_body_rejected(monkeypatch):
    """验证官方 AlertState_UNDEFINED 合法跳过、非法条目仍 fail-closed，及截断响应体被拒。"""
    clock = _FakeClock(500.0)
    payload_holder: list[dict[str, Any]] = [
        {
            "data": {
                "alerts": [
                    {
                        "id": "201",
                        "alert_code": "A1000099",
                        "state": "AlertState_UNDEFINED",
                        "level": "AlertLevel_UNDEFINED",
                        "description": "legacy undefined record",
                    },
                    {
                        "id": "202",
                        "alert_code": "A2000003",
                        "state": "AlertState_ACTIVE",
                        "level": "AlertLevel_H5_STATUS",
                        "alert_text": {"zh_CN": "急停拍下"},
                    },
                ]
            }
        }
    ]

    safety = A3USafetyAdapter(
        endpoints=AimDKEndpointsConfig(),
        polling_guard=PollingGuardConfig(alert_poll_interval_sec=5.0),
        rpc_client=AimDKRpcClient(
            transport=_StubTransport(
                lambda _m, _u, _p: RpcResponse(ok=True, status_code=200, data=payload_holder[0])
            )
        ),
        monotonic_fn=clock,
    )

    # 1) 含官方 AlertState_UNDEFINED 时不误判整批畸形，且正常保留 ACTIVE 告警
    alerts = safety.get_active_alerts()
    assert safety.hds_available is True
    assert len(alerts) == 1 and alerts[0].alert_code == "A2000003"

    # 2) 含非法 state / 缺 alert_code / 非法 level 时整批拒绝并走 fail-closed
    for bad_item in [
        {
            "id": "301",
            "alert_code": "A1",
            "state": "AlertState_BOGUS",
            "level": "AlertLevel_H3_ERROR",
        },
        {
            "id": "302",
            "alert_code": "",
            "state": "AlertState_ACTIVE",
            "level": "AlertLevel_H3_ERROR",
        },
        {
            "id": "303",
            "alert_code": "A1",
            "state": "AlertState_ACTIVE",
            "level": "AlertLevel_BOGUS",
        },
    ]:
        clock.advance(5.1)
        payload_holder[0] = {"data": {"alerts": [bad_item]}}
        assert safety.health_check() is False
        assert safety.hds_available is False

    # 3) 有界 read() 返回少于 Content-Length 的截断字节时按 IncompleteRead 安全拒收
    class _TruncatedResp:
        status = 200
        length = 20

        def __enter__(self) -> "_TruncatedResp":
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def read(self, _amt: int) -> bytes:
            return b'{"ok":'

    client = AimDKRpcClient(timeout_sec=1.0)
    monkeypatch.setattr(client._opener, "open", lambda *_a, **_kw: _TruncatedResp())
    resp = client.get_json("http://127.0.0.1:59301/truncated")
    assert resp.ok is False and resp.status_code == 0


@pytest.mark.parametrize(
    ("code", "level"),
    [("A2000003", AlertLevel.H5_STATUS), ("A1000123", AlertLevel.H1_FATAL)],
)
def test_critical_unknown_preserves_alert_and_blocks_recovery(code, level):
    """关键告警转未知时保留上次告警，普通 ROS 正常帧不能抵消这次异常。"""
    clock = _FakeClock()
    alert = {"alert_code": code, "state": "AlertState_ACTIVE", "level": level.value}

    def handler(method, url, payload):
        if url.endswith("/SetEmergencyCommand"):
            return RpcResponse(True, 200, {"state": "CommonState_SUCCESS"})
        return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": [alert]}})

    safety = A3USafetyAdapter(
        rpc_client=AimDKRpcClient(transport=_StubTransport(handler)), monotonic_fn=clock
    )
    active = safety.get_active_alerts()
    assert len(active) == 1
    clock.advance(5)
    alert["state"] = "AlertState_UNDEFINED"
    assert not safety.health_check()
    assert safety.get_active_alerts() == active
    safety.update_ros_emergency_state(EmergencyState())
    assert safety.get_emergency_state().is_triggered
    alert["state"] = "AlertState_CLEARED"
    clock.advance(5)
    assert not safety.health_check()
    assert safety.trigger_software_estop()
    if code == "A2000003":
        assert not safety.release_software_estop()
        assert safety.acknowledge_hardware_estop(safety.pending_hardware_estop_id)
    assert safety.release_software_estop()
    safety.update_ros_emergency_state(EmergencyState())
    assert not safety.get_emergency_state().is_triggered
    assert safety.get_active_alerts() == []


def test_release_keeps_reported_state_and_rejects_late_ack():
    """解除回执不能改写设备原始帧，也不能解除请求期间新触发的软件急停。"""
    reenter = False

    def handler(method, url, payload):
        if url.endswith("/GetAlertList"):
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})
        if reenter and not payload["cmd"]["software_emergency_stop"]:
            assert safety.trigger_software_estop()
        return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})

    safety = A3USafetyAdapter(rpc_client=AimDKRpcClient(transport=_StubTransport(handler)))
    state = EmergencyState(reason="from_ros", software_emergency_stop=True)
    safety.update_ros_emergency_state(state)
    assert safety.release_software_estop()
    assert safety.get_emergency_state() == state
    safety.update_ros_emergency_state(EmergencyState())
    assert not safety.get_emergency_state().is_triggered
    assert safety.trigger_software_estop()
    reenter = True
    assert not safety.release_software_estop()
    safety.update_ros_emergency_state(EmergencyState())
    assert safety.get_emergency_state().software_emergency_stop


def test_release_does_not_accept_pre_ack_hds_query():
    """解除前已发出的健康查询即使晚到，也不能确认此次解除。"""
    clock = _FakeClock()
    released = []

    def handler(method, url, payload):
        if url.endswith("/GetAlertList"):
            if not released:
                released.append(safety.release_software_estop())
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})
        return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})

    safety = A3USafetyAdapter(
        rpc_client=AimDKRpcClient(transport=_StubTransport(handler)), monotonic_fn=clock
    )
    assert safety.trigger_software_estop()
    assert safety.get_emergency_state().software_emergency_stop
    assert released == [False]  # HDS 查询尚未完成，不能先提交解除
    assert safety.release_software_estop()
    assert safety.get_emergency_state().software_emergency_stop  # 禁止复用受理前的快照
    clock.advance(5)
    assert not safety.get_emergency_state().is_triggered


def test_nav_requires_valid_server_task_id_without_retry():
    """已受理但缺有效编号时保留受理标记，不登记、不重发、不覆盖已知任务。"""
    maximum = 2**64 - 1
    # 每个无效回执使用独立设备，保证每一项都真正经过传输和解析。
    bad_ids = [None, False, True, -1, 0, "0", " ", "١٢", "+3", 4.2, [], {}, 2**64, "7" * 5000]
    for index, bad in enumerate([None, None, *bad_ids]):
        data = {"state": "CommonState_SUCCESS", "task_id": maximum}
        transport = _StubTransport(lambda *_: RpcResponse(ok=True, status_code=200, data=data))
        nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=transport))
        assert nav.navigate_to_goal(1, 2) == (True, str(maximum))
        if index < 2:
            del data["task_id"]
            assert nav.navigate_to_goal(1, 2, task_id=42 if index else 0) == (True, "")
        else:
            data["task_id"] = bad
            assert nav.navigate_to_pose2d(1, 0, 0, 0) == (True, "")
        assert nav.last_task_id == str(maximum)
        assert len(transport.calls) == 2
        assert nav.navigate_to_goal(1, 3) == (True, "")
        assert len(transport.calls) == 2


def test_audio_rejects_non_boolean_flags_and_preserves_unconfirmed_receipts(assets):
    """布尔真但缺 trace 属于受理未确认，其他非布尔回执不得视为受理。"""
    data = {"trace_id": "req_srv"}
    transport = _StubTransport(lambda *_: RpcResponse(ok=True, status_code=200, data=data))
    audio = A3UAudioAdapter(
        media_ready=assets.media_ready,
        rpc_client=AimDKRpcClient(transport=transport),
    )
    for flag in [False, None, "false", "0", "true", 1, [], {}]:
        data["is_success"] = flag
        assert not audio.play_tts("测试", "req")[0]
        assert not audio.play_hal_file("test.wav")
        assert not audio.stop_hal_audio()
        data["is_sucess"] = flag
        data["is_success"] = True
        assert not audio.play_media_file("test.pcm", "media")[0]
        del data["is_sucess"]
    assert audio.play_tts("测试", "req") == (True, "req_srv")
    del data["trace_id"]
    assert audio.play_media_file("test.pcm", "media") == (False, "UNCONFIRMED")
    for invalid in [None, "", " ", 42, False, {}, []]:
        data["trace_id"] = invalid
        assert audio.play_tts("测试", "req") == (False, "UNCONFIRMED")
        assert audio.play_media_file("test.pcm", "media") == (False, "UNCONFIRMED")


@pytest.mark.parametrize("online", [False, True])
def test_echoed_audio_id_remains_healthy_and_stoppable(assets, online):
    """设备原样回传 ID 时不重复播放，健康检查和按 ID 打断保持可用。"""
    from orchestrator.sync_executor import SyncActionAudioExecutor

    def handler(method, url, payload):
        if url.endswith("/GetAudioStatus"):
            data = {"tts_status": {"tts_status": "TTSStatusType_Playing"}}
        elif url.endswith(("/PlayTTS", "/PlayMediaFile")):
            data = {"is_sucess": True, "trace_id": payload["trace_id"]}
        else:
            data = {"is_success": True}
        return RpcResponse(ok=True, status_code=200, data=data)

    clock = _FakeClock()
    transport = _StubTransport(handler)
    audio = A3UAudioAdapter(
        media_ready=assets.media_ready,
        rpc_client=AimDKRpcClient(transport=transport), monotonic_fn=clock,
    )
    executor = SyncActionAudioExecutor(
        SimMotionAdapter(), audio, PollingGuardConfig(), prefer_offline_audio=not online
    )
    assert audio.health_check()
    ok, trace, _ = executor.speak_only("测试", offline_file="test.pcm", network_online=online)
    assert ok and trace and executor.active_trace_id == trace
    assert audio.health_check()
    assert audio.get_audio_status(trace) == TTSStatus.IN_QUE
    clock.advance(1.25)
    assert audio.get_audio_status(trace) == TTSStatus.PLAYING
    executor.stop_immediately()
    assert [url.rsplit("/", 1)[-1] for _, url, _ in transport.calls] == [
        "GetAudioStatus",
        "PlayTTS" if online else "PlayMediaFile",
        "GetAudioStatus",
        "StopTTSTraceId",
        "StopPlay",
    ]
    for _, _, payload in transport.calls[1:4]:
        assert payload["trace_id"] == trace


def test_sim_media_echoes_id_and_tracks_stop():
    """离线仿真和真实接口使用相同的追踪号规则。"""
    audio = SimAudioAdapter()
    assert audio.play_media_file("test.pcm", "sample") == (True, "sample")
    assert audio.get_audio_status("sample") == TTSStatus.PLAYING
    assert audio.stop_tts("sample")
    assert audio.get_audio_status("sample") == TTSStatus.STOP


def test_hds_release_notice_uses_configured_interval_and_waits_for_success(caplog):
    """提示显示实际查询间隔。时间到了但查询失败时仍禁止恢复。"""
    clock = _FakeClock()
    healthy = True

    def handler(method, url, payload):
        if url.endswith("/GetAlertList"):
            if not healthy:
                return RpcResponse(ok=False, status_code=0, error="timeout")
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})
        return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})

    safety = A3USafetyAdapter(
        polling_guard=PollingGuardConfig(alert_poll_interval_sec=8.0),
        rpc_client=AimDKRpcClient(transport=_StubTransport(handler)),
        monotonic_fn=clock,
    )
    assert safety.health_check()
    assert safety.trigger_software_estop()
    with caplog.at_level("INFO", logger="adapters.a3u_safety"):
        assert safety.release_software_estop()
    assert "等待设备状态确认" in caplog.text and "最小查询间隔 8 秒" in caplog.text
    clock.advance(5)
    assert safety.get_emergency_state().is_triggered
    healthy = False
    clock.advance(3)
    assert safety.get_emergency_state().is_triggered
    healthy = True
    clock.advance(8)
    assert safety.get_emergency_state().is_triggered
    assert not safety.release_software_estop()
    assert safety.trigger_software_estop()
    assert safety.release_software_estop()
    clock.advance(8)
    assert not safety.get_emergency_state().is_triggered


def test_stop_timeouts_and_nav_rejection_are_contained():
    """模拟停止接口传输超时及取消被拒，保持导航跟踪，禁止误报成功。"""
    def handler(method, url, payload):
        if url.endswith("/PlanningNaviToGoal"):
            data = {"state": "CommonState_SUCCESS", "task_id": "42"}
            return RpcResponse(ok=True, status_code=200, data=data)
        if reject:
            return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_FAILED"})
        raise TimeoutError("mock")

    reject = False
    client = AimDKRpcClient(transport=_StubTransport(handler))
    nav = A3UNavAdapter(rpc_client=client)
    audio = A3UAudioAdapter(rpc_client=client)
    assert nav.navigate_to_goal(1, 2) == (True, "42")
    assert not audio.stop_tts("req_srv")
    assert not audio.stop_hal_audio()
    assert not A3UMotionAdapter(rpc_client=client).reset_motion()
    assert not nav.cancel_task("42")
    reject = True
    assert not nav.cancel_task("42")
    assert nav.last_task_id == "42"


def test_first_unknown_critical_alert_reaches_polling_with_healthy_ros():
    """ROS 正常时，首次轮询到的未知严重告警仍须进入编排层的告警列表。"""
    alert = {
        "alert_code": "A1000123",
        "state": "AlertState_UNDEFINED",
        "level": AlertLevel.H1_FATAL.value,
    }
    data = {"data": {"alerts": [alert]}}
    transport = _StubTransport(lambda *_: RpcResponse(ok=True, status_code=200, data=data))
    safety = A3USafetyAdapter(rpc_client=AimDKRpcClient(transport=transport))
    safety.update_ros_emergency_state(EmergencyState())
    first = safety.get_emergency_state()
    assert first.is_triggered and first.reason == "Reason_SAFETY_MONITOR_UNAVAILABLE"
    alerts = safety.get_active_alerts()
    assert [(a.state, a.level) for a in alerts] == [("AlertState_UNDEFINED", AlertLevel.H1_FATAL)]
    assert safety.get_emergency_state().is_triggered
    assert not safety.health_check()
    assert len(transport.calls) == 1


def test_ros_estop_arriving_during_release_invalidates_old_ack():
    """在解除 RPC 等待期间注入新急停，随后普通帧不得解除原有锁存。"""
    def handler(method, url, payload):
        if url.endswith("/GetAlertList"):
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})
        if not payload["cmd"]["software_emergency_stop"]:
            safety.update_ros_emergency_state(EmergencyState(software_emergency_stop=True))
        return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})

    safety = A3USafetyAdapter(rpc_client=AimDKRpcClient(transport=_StubTransport(handler)))
    safety.update_ros_emergency_state(EmergencyState())
    assert safety.trigger_software_estop()
    assert not safety.release_software_estop()
    assert safety.get_emergency_state().software_emergency_stop
    safety.update_ros_emergency_state(EmergencyState())
    assert safety.get_emergency_state().software_emergency_stop


def test_unknown_alert_cache_uses_only_last_confirmed_and_current_snapshots():
    """跨多个轮询周期保留可信快照，不累计每个周期出现的新未知告警编号。"""
    clock = _FakeClock()
    alert = {
        "id": "initial",
        "alert_code": "A2000003",
        "state": "AlertState_ACTIVE",
        "level": AlertLevel.H5_STATUS.value,
    }
    data = {"data": {"alerts": [alert]}}
    transport = _StubTransport(lambda *_: RpcResponse(ok=True, status_code=200, data=data))
    safety = A3USafetyAdapter(
        rpc_client=AimDKRpcClient(transport=transport), monotonic_fn=clock
    )
    assert safety.health_check()
    alert["state"] = "AlertState_UNDEFINED"
    for i in range(100):
        clock.advance(5)
        alert["id"] = str(i)
        alerts = safety.get_active_alerts()
        assert {a.alert_id for a in alerts} == {"initial", str(i)}
        assert safety.get_emergency_state().is_triggered
    assert len(transport.calls) == 101


@pytest.mark.parametrize("status", ["AlertState_ACTIVE", "AlertState_UNDEFINED"])
def test_fatal_hds_blocks_release_even_with_normal_ros(status):
    """非急停码的 H1 仍需拦截解除，也不能由外部修改告警副本来解除。"""
    clock = _FakeClock()
    alert = {
        "alert_code": "A1000123",
        "state": status,
        "level": AlertLevel.H1_FATAL.value,
    }
    commands = []

    def handler(method, url, payload):
        if url.endswith("/GetAlertList"):
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": [alert]}})
        commands.append(payload["cmd"]["software_emergency_stop"])
        return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})

    transport = _StubTransport(handler)
    safety = A3USafetyAdapter(
        rpc_client=AimDKRpcClient(transport=transport), monotonic_fn=clock
    )
    safety.update_ros_emergency_state(EmergencyState())
    assert safety.trigger_software_estop()
    assert not safety.release_software_estop()
    snapshot = safety.get_active_alerts()
    assert snapshot[0].state == status
    snapshot[0].state = "AlertState_CLEARED"
    assert not safety.release_software_estop()
    assert safety.get_emergency_state().is_triggered
    assert commands == [True]
    assert len(transport.calls) == 2

    alert["state"] = "AlertState_CLEARED"
    clock.advance(5)
    assert not safety.release_software_estop()
    assert commands == [True]
    assert safety.trigger_software_estop()
    assert safety.release_software_estop()
    assert commands == [True, True, False]
    assert safety.get_emergency_state().is_triggered
    safety.update_ros_emergency_state(EmergencyState())
    assert not safety.get_emergency_state().is_triggered


def test_fatal_during_release_prevents_clear_by_normal_ros():
    """解除期间有新 H1 告警时，迟到回执和正常 ROS 帧均不能清除本地锁存。"""
    clock = _FakeClock()
    alerts = []

    def handler(method, url, payload):
        if url.endswith("/GetAlertList"):
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": alerts}})
        if not payload["cmd"]["software_emergency_stop"]:
            clock.advance(5)
            alerts.append({
                "alert_code": "A1000123",
                "level": AlertLevel.H1_FATAL.value,
                "state": "AlertState_ACTIVE",
            })
            safety.get_active_alerts()
        return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})

    safety = A3USafetyAdapter(
        rpc_client=AimDKRpcClient(transport=_StubTransport(handler)), monotonic_fn=clock
    )
    assert safety.trigger_software_estop()
    assert not safety.release_software_estop()
    safety.update_ros_emergency_state(EmergencyState())
    assert safety.get_emergency_state().software_emergency_stop
    assert safety.get_active_alerts()[0].level == AlertLevel.H1_FATAL


def test_sim_critical_unknown_and_hal_stop():
    """模拟端上报未确认的关键告警，全局停音只更新活跃和排队的播报。"""
    safety = SimSafetyAdapter()
    for level in [AlertLevel.H1_FATAL, AlertLevel.H4_WARNING]:
        safety.inject_alert(HDSAlert(
            alert_id=level.value, alert_code="OTHER", level=level, state="AlertState_UNDEFINED"
        ))
    assert [a.level for a in safety.get_active_alerts()] == [AlertLevel.H1_FATAL]
    audio = SimAudioAdapter(tts_online=True)
    ok, tts = audio.play_tts("测试", "tts")
    assert ok
    assert audio.play_media_file("a.pcm", "a")[0]
    assert audio.play_media_file("b.pcm", "b")[0]
    audio.mark_finished("b")
    audio._statuses["queued"] = TTSStatus.IN_QUE
    audio.healthy = False
    assert not audio.stop_hal_audio()
    assert audio.get_audio_status(tts) == TTSStatus.PLAYING
    audio.healthy = True
    assert audio.stop_hal_audio()
    for trace in (tts, "a", "queued"):
        assert audio.get_audio_status(trace) == TTSStatus.STOP
    assert audio.get_audio_status("b") == TTSStatus.NOT_IN_QUE
    assert audio.hal_stop_count == 1


def test_failed_queries_replace_prior_status_without_extra_rpc(assets):
    """失败结果同样受频控，冷却期内不再返回之前的排队或运行状态。"""
    clock = _FakeClock()

    def handler(method, url, payload):
        if url.endswith(("/ActionGetState", "/GetAudioStatus")):
            return RpcResponse(ok=False, status_code=0, error="timeout")
        data = {
            "state": "CommonState_SUCCESS",
            "task_id": "101",
            "is_sucess": True,
            "trace_id": "a",
        }
        return RpcResponse(ok=True, status_code=200, data=data)

    transport = _StubTransport(handler)
    client = AimDKRpcClient(transport=transport)
    audio = A3UAudioAdapter(
        media_ready=assets.media_ready,
        rpc_client=client, monotonic_fn=clock,
    )
    nav = A3UNavAdapter(rpc_client=client, monotonic_fn=clock)
    assert audio.play_media_file("a.pcm", "a")[0]
    assert nav.navigate_to_goal(1, 2)[0]
    for _ in range(2):
        assert audio.get_audio_status("a") == TTSStatus.ERROR
        assert nav.get_task_state("101") == NavTaskState.UNDEFINED
        assert not audio.health_check() and not nav.health_check()
        clock.advance(0.1)
    assert len(transport.calls) == 4


@pytest.mark.parametrize("late_failure", [False, True])
@pytest.mark.parametrize("control", ["stop", "hal", "pause", "resume", "cancel", "new", "reuse"])
def test_late_status_cannot_overwrite_control(assets, control, late_failure):
    """精确阻塞查询，验证停止、切换及复用任务号后迟到的成功和失败回执。"""
    clock = _FakeClock()
    started = threading.Event()
    release = threading.Event()

    def handler(method, url, payload):
        if url.endswith(("/ActionGetState", "/GetAudioStatus")):
            started.set()
            if not release.wait(3):
                return RpcResponse(ok=False, status_code=0, error="test timeout")
            if late_failure:
                return RpcResponse(ok=False, status_code=0, error="offline")
            state = NavTaskState.PAUSED if control == "resume" else NavTaskState.RUNNING
            data = {"state": state.value, "tts_status": TTSStatus.PLAYING.value}
        else:
            data = {
                "state": "CommonState_SUCCESS",
                "task_id": "101",
                "is_sucess": True,
                "trace_id": payload.get("trace_id"),
                "is_success": True,
            }
        return RpcResponse(ok=True, status_code=200, data=data)

    transport = _StubTransport(handler)
    client = AimDKRpcClient(transport=transport)
    nav = A3UNavAdapter(rpc_client=client, monotonic_fn=clock)
    audio = A3UAudioAdapter(
        media_ready=assets.media_ready,
        rpc_client=client, monotonic_fn=clock,
    )
    if control in ("stop", "hal", "new", "reuse"):
        assert audio.play_media_file("a.pcm", "a")[0]
        query, key = audio.get_audio_status, "a"
    else:
        assert nav.navigate_to_goal(1, 2)[0]
        query, key = nav.get_task_state, "101"

    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(query, key)
        try:
            assert started.wait(2)
            if control == "stop":
                assert audio.stop_tts("a")
                expected = TTSStatus.STOP
            elif control == "hal":
                assert audio.stop_hal_audio()
                expected = TTSStatus.UNKNOWN
            elif control in ("new", "reuse"):
                second = "b" if control == "new" else "a"
                assert audio.play_media_file("b.pcm", second)[0]
                expected = TTSStatus.IN_QUE
            elif control == "pause":
                assert nav.pause_task(key)
                expected = NavTaskState.PAUSED
            elif control == "resume":
                assert nav.resume_task(key)
                expected = NavTaskState.UNDEFINED  # 恢复受理不能证明运行，旧查询也不能覆盖
            else:
                assert nav.cancel_task(key)
                expected = NavTaskState.IDLE
        finally:
            release.set()
        result = pending.result(timeout=2)

    if control == "new":
        assert query("b") == expected
        assert result == (TTSStatus.ERROR if late_failure else TTSStatus.PLAYING)
        assert audio.health_check()
    else:
        assert result == expected
        assert query(key) == expected
    assert len(transport.calls) == 3


def test_active_fatal_alert_reaches_orchestrator_and_requests_software_stop():
    """保留 H1 与已触发急停的区别，巡检时仍须下发一次软件急停。"""
    calls = []

    def handler(method, url, payload):
        if url.endswith("/GetAlertList"):
            alert = {
                "alert_code": "A1000123",
                "state": "AlertState_ACTIVE",
                "level": AlertLevel.H1_FATAL.value,
            }
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": [alert]}})
        calls.append(payload["cmd"]["software_emergency_stop"])
        return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})

    safety = A3USafetyAdapter(rpc_client=AimDKRpcClient(transport=_StubTransport(handler)))
    config = REPO_ROOT / "configs" / "scene_template.yaml"
    ports = build_adapters_from_site_config(load_site_config(config)).as_orchestrator_kwargs()
    ports["safety_port"] = safety
    orch = build_orchestrator_from_files(
        config, REPO_ROOT / "configs" / "approved_actions.yaml",
        audit_port=FakeAuditLogPort(), **ports,
    )
    safety.update_ros_emergency_state(EmergencyState())
    assert orch.poll_safety_monitors(10000)
    assert orch.scene == SceneMode.ESTOP
    assert not safety.release_software_estop()
    assert not orch.confirm_recovery("mock", "告警仍在", 10100)
    assert calls == [True]


def test_release_rejected_when_hds_unavailable_before_request():
    """无可信 HDS 回执时不能仅凭 ROS 正常就放行软件解除请求。"""
    transport = _StubTransport(lambda *_: RpcResponse(ok=False, status_code=0, error="timeout"))
    safety = A3USafetyAdapter(rpc_client=AimDKRpcClient(transport=transport))
    safety.update_ros_emergency_state(EmergencyState())
    assert not safety.release_software_estop()
    assert [url.rsplit("/", 1)[-1] for _, url, _ in transport.calls] == ["GetAlertList"]


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
@pytest.mark.parametrize("startup", [True, False], ids=["self_check", "recovery"])
def test_normal_ros_cannot_mask_offline_hds(site, startup):
    """正常 ROS 不能替代首次 HDS 核验，也不能让恢复操作沿用过期的在线快照。"""
    clock = _FakeClock()
    online = not startup
    polls = []

    def handler(method, url, payload):
        if url.endswith("/SetEmergencyCommand"):
            return RpcResponse(True, 200, {"state": "CommonState_SUCCESS"})
        if not url.endswith("/GetAlertList"):
            return RpcResponse(ok=False, status_code=404)
        polls.append(clock())
        if not online:
            return RpcResponse(ok=False, status_code=0, error="timeout")
        return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})

    safety = A3USafetyAdapter(
        rpc_client=AimDKRpcClient(transport=_StubTransport(handler)), monotonic_fn=clock
    )
    orch, _ = build_scenario_orchestrator(site, port_overrides={"safety": safety})
    if not startup:
        assert safety.health_check()
        orch.takeover_manual("op", "人工接管", 10000)
        online = False
        clock.advance(5)

    safety.update_ros_emergency_state(EmergencyState())
    if startup:
        assert not orch.run_self_check(10000, "op").passed
        if hasattr(orch, "get_business_readiness"):
            assert orch.scene == SceneMode.ESTOP
            assert orch.control_owner.name == "HUMAN"
        else:
            assert orch.scene == SceneMode.FAULT
    else:
        assert not orch.confirm_recovery("op", "核验离线", 15000)
        assert orch.control_owner.name == "HUMAN"

    assert safety.hds_available is False
    assert safety.get_emergency_state().reason == "Reason_SAFETY_MONITOR_UNAVAILABLE"
    assert not safety.health_check()
    assert polls == ([100] if startup else [100, 105])
    online = True
    clock.advance(5)
    safety.update_ros_emergency_state(EmergencyState())
    assert safety.get_emergency_state().is_triggered
    if startup:
        assert safety.trigger_software_estop()
    assert safety.release_software_estop()
    safety.update_ros_emergency_state(EmergencyState())
    assert not safety.get_emergency_state().is_triggered
    assert polls[-1] == clock()


def test_hds_refresh_in_flight_cannot_reuse_old_success():
    """HDS 仍在刷新时不得复用旧成功，等待期间到达的 ROS 急停也不能丢失。"""
    clock = _FakeClock()
    started = threading.Event()
    finish = threading.Event()

    def handler(method, url, payload):
        if clock() > 100:
            started.set()
            if not finish.wait(3):
                return RpcResponse(ok=False, status_code=0, error="timeout")
        return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})

    transport = _StubTransport(handler)
    safety = A3USafetyAdapter(rpc_client=AimDKRpcClient(transport=transport), monotonic_fn=clock)
    assert safety.health_check()
    clock.advance(5)
    safety.update_ros_emergency_state(EmergencyState())
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(safety.get_emergency_state)
        try:
            assert started.wait(2)
            assert safety.get_emergency_state().reason == "Reason_SAFETY_MONITOR_UNAVAILABLE"
            assert not safety.health_check()
            safety.update_ros_emergency_state(EmergencyState(wired_emergency_stop=True))
        finally:
            finish.set()
        assert pending.result(timeout=2).wired_emergency_stop
    assert len(transport.calls) == 2


@pytest.mark.parametrize("elapsed,accepted", [(5.0, True), (5.1, False)])
def test_ros_software_stop_edge_respects_ttl_during_release(elapsed, accepted):
    """同一急停持续上报不打断解除，前一帧已过期时则按新急停处理。"""
    clock = _FakeClock()
    stopped = EmergencyState(software_emergency_stop=True)

    def handler(method, url, payload):
        if url.endswith("/GetAlertList"):
            return RpcResponse(ok=True, status_code=200, data={"data": {"alerts": []}})
        clock.advance(elapsed)
        safety.update_ros_emergency_state(stopped)
        return RpcResponse(ok=True, status_code=200, data={"state": "CommonState_SUCCESS"})

    safety = A3USafetyAdapter(
        rpc_client=AimDKRpcClient(transport=_StubTransport(handler)), monotonic_fn=clock
    )
    safety.update_ros_emergency_state(stopped)
    assert safety.release_software_estop() is accepted
    assert safety.get_emergency_state().software_emergency_stop


@pytest.mark.parametrize("raw", [None, False, 1, [], "TTSStatusType_Playing", {"tts_status": "x"}])
def test_audio_status_and_health_share_response_validation(raw):
    """状态查询和健康探测对同一响应的判断一致，冷却期不重发。"""
    clock = _FakeClock()
    response = RpcResponse(ok=True, status_code=200, data={"tts_status": raw})
    transport = _StubTransport(lambda *_: response)
    audio = A3UAudioAdapter(rpc_client=AimDKRpcClient(transport=transport), monotonic_fn=clock)
    audio.get_audio_status("probe")
    expected = isinstance(raw, (dict, str))
    assert audio.health_check() is expected
    assert len(transport.calls) == 1
    clock.advance(1.25)
    assert audio.health_check() is expected
    assert len(transport.calls) == 2


def test_encode_task_id_limits_decimal_conversion():
    """最长 uint64 可正常转换，超长数字串不能触发大整数转换。"""
    assert A3UNavAdapter._encode_task_id(str(2**64 - 1)) == 2**64 - 1
    for value in ("9" * 21, "9" * 5000):
        assert A3UNavAdapter._encode_task_id(value) == value


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def test_p1_05_wrong_cancel_id_keeps_original_task_until_matching_ack(site):
    """取消回执串号时，编排层保留原任务，只有后续同号回执才能确认停止。"""
    reply_id = "202"

    def handler(method, url, payload):
        if url.endswith("/PlanningNaviToGoal"):
            data = {"state": "CommonState_SUCCESS", "task_id": "101"}
        elif url.endswith("/ActionGetState"):
            data = {"state": NavTaskState.RUNNING.value, "task_id": 101}
        elif url.endswith("/ActionCancel"):
            data = {"state": "CommonState_SUCCESS", "task_id": reply_id}
        else:
            return RpcResponse(ok=False, status_code=404)
        return RpcResponse(ok=True, status_code=200, data=data)

    transport = _StubTransport(handler)
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=transport), monotonic_fn=_FakeClock())
    orch, ports = build_scenario_orchestrator(site, port_overrides={"nav": nav})
    assert orch.dispatch_patrol_waypoint(1, 2, "op", 10000) == (True, "101")
    assert nav.get_task_state("101") == NavTaskState.RUNNING
    orch.stop_current_execution("op", 10100)
    assert ports["audit"].order[-1].result == "STOP_INCOMPLETE"
    assert orch.active_nav_task_ids == ["101"]
    assert nav.last_task_id == "101"
    assert nav.get_task_state("101") == NavTaskState.RUNNING
    reply_id = 101
    orch.stop_current_execution("op", 10200)
    assert ports["audit"].order[-1].result == "STOPPED"
    assert not orch.active_nav_task_ids and not nav.last_task_id
    assert nav.get_task_state("101") == NavTaskState.IDLE
    assert [p for _, u, p in transport.calls if u.endswith("/ActionCancel")] == [
        {"task_id": 101}, {"task_id": 101}
    ]


def test_p1_05_nav_control_requires_valid_matching_task_id():
    """控制回执拒绝缺失、非法和错号，兼容同一 uint64 的整数及字符串格式。"""
    data = {"state": "CommonState_SUCCESS"}
    transport = _StubTransport(lambda *_: RpcResponse(ok=True, status_code=200, data=data))
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=transport))
    assert not nav.cancel_task("1")
    for value in (True, 0, None, "", "１", 1.0, "9" * 5000, 2**64, "2"):
        data["task_id"] = value
        assert not nav.cancel_task("1")
    assert not nav.pause_task("1")
    assert not nav.resume_task("1")
    data["task_id"] = "0001"
    assert nav.cancel_task("1")
    count = len(transport.calls)
    for invalid in ("", "0", "-1", "bad", "9" * 5000):
        assert not nav.cancel_task(invalid)
    assert len(transport.calls) == count


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def test_p1_nav_missing_id_is_unconfirmed_and_rejection_is_failed(site):
    """明确拒绝记 FAILED 且保持 IDLE；已受理但缺任务号记 UNCONFIRMED 并锁定 FAULT 阻断继续派发，两者均不自动重发。"""
    data = {"state": "CommonState_FAILED"}
    transport = _StubTransport(lambda *_: RpcResponse(ok=True, status_code=200, data=data))
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=transport))
    orch, ports = build_scenario_orchestrator(site, port_overrides={"nav": nav})

    # 1. 明确拒绝：记 FAILED，保持 IDLE，不锁故障
    assert orch.dispatch_patrol_waypoint(1, 2, "op", 10000) == (False, "")
    entry_fail = ports["audit"].order[-1]
    assert entry_fail.result == "FAILED" and entry_fail.human_review_required
    assert orch.scene == SceneMode.IDLE
    assert not orch.active_nav_task_ids and not nav.last_task_id

    # 2. 受理但缺 task_id：记 UNCONFIRMED 并锁定 FAULT，普通停止报 STOP_INCOMPLETE 且禁止继续派发
    data["state"] = "CommonState_SUCCESS"
    assert orch.dispatch_patrol_waypoint(1, 2, "op", 10100) == (False, "")
    entry_unconf = ports["audit"].order[-1]
    assert entry_unconf.result == "UNCONFIRMED" and entry_unconf.human_review_required
    assert orch.scene == SceneMode.FAULT
    assert not orch.active_nav_task_ids and not nav.last_task_id
    orch.stop_current_execution("op", 10150)
    assert ports["audit"].order[-1].result == "STOP_INCOMPLETE"
    with pytest.raises(RuntimeError):
        orch.dispatch_patrol_waypoint(1, 3, "op", 10200)
    assert len(transport.calls) == 2


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
@pytest.mark.parametrize("timeout", [False, True], ids=["missing_trace", "timeout"])
def test_p1_06_queue_unknown_receipt_needs_manual_resolution(site, timeout):
    """叫号缺号或超时时只发一次，审计和票据都留待人工核对。"""
    from hall_service.queue_service import DualSourceQueueService

    queue = DualSourceQueueService(allowed_windows={"1"}, clock=lambda: 30000)
    queue.submit_manual_call(ticket_no="U101", window_id="1", operator_id="op", timestamp_ms=30000)
    response = (
        RpcResponse(ok=False, status_code=0, error="timeout")
        if timeout
        else RpcResponse(ok=True, status_code=200, data={"is_sucess": True})
    )
    transport = _StubTransport(lambda *_: response)
    audio = A3UAudioAdapter(rpc_client=AimDKRpcClient(transport=transport))
    orch, ports = build_scenario_orchestrator(site, port_overrides={"audio": audio, "queue": queue})
    with queue.track_attempt(require_receipt=True) as attempt:
        record = orch.handle_queue_call(now_ms=30000)
        assert record is not None and record.ticket_no == "U101"
        assert attempt.settled_retry_reason == "UNCONFIRMED"
    assert ports["audit"].order[-1].result == "UNCONFIRMED"
    assert queue.pending_retries()[0][1] == "UNCONFIRMED"
    assert queue.resolve_retry("U101", lambda _: None) is not None
    assert len(transport.calls) == 1 and transport.calls[0][1].endswith("/PlayTTS")


@pytest.mark.parametrize("online", [True, False])
def test_p1_06_missing_trace_never_replays_or_replaces_previous_speech(assets, online):
    """在线与离线均不重发未确认播报，旧会话仍可追踪，明确拒绝才允许降级。"""
    from orchestrator.sync_executor import SyncActionAudioExecutor

    data = {"is_success": True, "trace_id": "previous"}
    transport = _StubTransport(lambda *_: RpcResponse(ok=True, status_code=200, data=data))
    audio = A3UAudioAdapter(
        media_ready=assets.media_ready,
        rpc_client=AimDKRpcClient(transport=transport),
    )
    executor = SyncActionAudioExecutor(
        SimMotionAdapter(), audio, PollingGuardConfig(), prefer_offline_audio=False
    )
    assert executor.speak_only("上一条", "old.pcm")[0]
    data["trace_id"] = " "
    assert executor.speak_only("新播报", "new.pcm", online) == (False, "", "unconfirmed")
    assert executor.active_trace_id == "previous"
    assert len(transport.calls) == 2
    assert transport.calls[-1][1].endswith("/PlayTTS" if online else "/PlayMediaFile")
    data["is_success"] = False
    assert executor.speak_only("明确拒绝", "fallback.pcm", True)[2] == "offline_media"
    assert [url.rsplit("/", 1)[1] for _, url, _ in transport.calls[2:]] == [
        "PlayTTS", "PlayMediaFile"
    ]


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
@pytest.mark.parametrize("online", [False, True])
@pytest.mark.parametrize("timeout", [False, True], ids=["missing_trace", "timeout"])
def test_p1_06_publicity_unknown_receipt_never_replays(assets, site, online, timeout):
    """联动播报缺号或超时时保留旧会话，即使离线可用也不重复派发。"""
    data = {"is_sucess": True, "trace_id": "previous"}

    def handler(method, url, payload):
        if timeout and "trace_id" not in data:
            if online and url.endswith("/PlayMediaFile"):
                return RpcResponse(ok=True, status_code=200, data={**data, "trace_id": "replay"})
            raise TimeoutError("等待播报回执超时")
        return RpcResponse(ok=True, status_code=200, data=data)

    transport = _StubTransport(handler)
    audio = A3UAudioAdapter(
        media_ready=assets.media_ready,
        rpc_client=AimDKRpcClient(transport=transport),
    )
    orch, ports = build_scenario_orchestrator(site, port_overrides={"audio": audio})
    assert orch.executor.speak_only("旧会话", "old.pcm")[0]
    if online:
        orch.config.network_mode = "online_lan"
        orch.executor._prefer_offline = False
    del data["trace_id"]
    result = orch.handle_traffic_publicity_step(10000)
    assert not result.executed
    assert result.receipt.motion_accepted and not result.receipt.audio_accepted
    # #43 为缺号与超时单独记录 UNCONFIRMED，旧编排仅区分部分受理。
    expected = "UNCONFIRMED" if hasattr(orch, "pending_recovery_event_id") else "PARTIAL"
    assert ports["audit"].order[-1].result == expected
    assert orch.executor.active_trace_id == "previous"
    assert len(transport.calls) == 2
    assert transport.calls[-1][1].endswith("/PlayTTS" if online else "/PlayMediaFile")
    data["trace_id"] = "next"
    assert audio.play_media_file("new.pcm", "new") == (True, "next")


@pytest.mark.parametrize("bad_id", [202, None, "", True, 0, "１０１", 2**64])
def test_nav_query_ignores_invalid_receipt_and_recovers(bad_id):
    """错号与缺号不能污染缓存，同号回执在冷却结束后仍能刷新。"""
    clock = _FakeClock()
    data = {"state": NavTaskState.RUNNING.value}
    if bad_id is not None:
        data["task_id"] = bad_id
    transport = _StubTransport(lambda *_: RpcResponse(ok=True, status_code=200, data=data))
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=transport), monotonic_fn=clock)
    assert nav.get_task_state("101") == NavTaskState.UNDEFINED
    assert nav.get_task_state("101") == NavTaskState.UNDEFINED
    assert not nav.health_check()
    assert len(transport.calls) == 1

    clock.advance(2)
    data.update(task_id=101, state=NavTaskState.PAUSED.value)
    assert nav.get_task_state("101") == NavTaskState.PAUSED
    clock.advance(2)
    data.update(task_id="202", state=NavTaskState.RUNNING.value)
    assert nav.get_task_state("101") == NavTaskState.UNDEFINED
    assert nav.get_task_state("101") == NavTaskState.PAUSED
    clock.advance(2)
    data["task_id"] = "101"
    assert nav.get_task_state("101") == NavTaskState.RUNNING
    assert len(transport.calls) == 4


def test_audio_fallback_requires_explicit_rejection(assets):
    """网关超时、回执畸形不等于明确拒绝，只有布尔假允许同请求降级。"""
    transport = _StubTransport(lambda *_: response)
    audio = A3UAudioAdapter(
        media_ready=assets.media_ready,
        rpc_client=AimDKRpcClient(transport=transport),
    )
    for index, response in enumerate([
        RpcResponse(ok=False, status_code=504),
        RpcResponse(ok=True, status_code=200, data={"is_success": "false"}),
        RpcResponse(ok=True, status_code=200, data={}),
    ]):
        trace = f"test_{index}"
        assert audio.play_tts("测试", trace) == (False, "UNCONFIRMED")
        assert audio.play_media_file("test.pcm", trace) == (False, "UNCONFIRMED")
    assert len(transport.calls) == 3
    response = RpcResponse(ok=True, status_code=200, data={"is_success": False})
    assert audio.play_tts("测试", "new") == (False, "new")
    response = RpcResponse(ok=True, status_code=200, data={"is_success": True, "trace_id": "new"})
    assert audio.play_media_file("test.pcm", "new") == (True, "new")
    assert len(transport.calls) == 5


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def test_hardware_factory_requires_motion_mode_by_default(site, monkeypatch):
    """默认硬件装配不能将仅可通信的非 MOTION 状态当作自检通过。"""
    cfg = load_site_config(site).model_copy(update={"mode": "hardware"})
    data = {"info": {"current_action": "MotionControlAction_IDLE"}}
    clock = _FakeClock()
    monkeypatch.setattr("adapters.a3u_motion.time", types.SimpleNamespace(monotonic=clock))
    transport = _StubTransport(lambda *_: RpcResponse(ok=True, status_code=200, data=data))
    bundle = build_adapters_from_site_config(cfg, rpc_client=AimDKRpcClient(transport=transport))
    assert not bundle.motion_port.health_check()
    data["info"]["current_action"] = "MotionControlAction_MOTION"
    assert not bundle.motion_port.health_check()
    assert len(transport.calls) == 1
    clock.advance(5)
    assert bundle.motion_port.health_check()
    assert len(transport.calls) == 2
