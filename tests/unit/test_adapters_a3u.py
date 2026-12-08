"""A3U AimDK V3.3 硬件适配器、模拟信号源与本地仿真驱动单元测试。

零第三方网络依赖（不依赖 httpx），可在 CI 最小依赖环境下直接通过。
"""

from __future__ import annotations

import json
import threading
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
from orchestrator import (
    build_orchestrator_from_files,
    load_site_config,
    verify_port_bindings,
)
from tests.fakes.in_memory_ports import FakeAuditLogPort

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


def test_a3u_audio_adapter_official_quirks_and_rate_limit():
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
                    "trace_id": f"{payload['trace_id']}_pcm77",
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

    # 3) PlayMediaFile 离线音频返回服务端新 trace_id
    ok_media, media_trace = audio.play_media_file("traffic_red_publicity.pcm", "req_02")
    assert ok_media is True and media_trace == "req_02_pcm77"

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

    # 3) 物理复位并推进满 5.0 s 后，HDS 刷新清除急停态
    estop_active = False
    clock.advance(3.1)
    assert safety.get_emergency_state().is_triggered is False
    assert safety.get_active_alerts() == []
    assert hds_calls == 2

    # 4) 主动软件急停锁存与解除
    assert safety.trigger_software_estop() is True
    assert safety.get_emergency_state().software_emergency_stop is True
    assert safety.release_software_estop() is True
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


def test_hardware_adapters_end_to_end_with_mission_orchestrator():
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
        cfg,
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

    # HDS 断连时，即使 motion/audio/nav 全健康，整体自检必须 FAIL
    em_down = safety.get_emergency_state()
    assert em_down.is_triggered is True
    assert em_down.reason == "Reason_SAFETY_MONITOR_UNAVAILABLE"
    assert safety.hds_available is False

    report_fail = orch.run_self_check(now_ms=10_000, operator_id="op_wx")
    assert report_fail.passed is False
    assert report_fail.checks["estop_clear"] is False
    assert orch.scene == SceneMode.FAULT

    # 恢复 HDS 并推进满 5.0 s 门控后，人工恢复并重新自检通过
    hds_online = True
    clock.advance(5.1)
    assert orch.confirm_recovery("op_wx", "HDS 通信已恢复", now_ms=16_000) is True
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

    # 3) 仅当显式调用 release_software_estop() 成功后，软急停才真正解除
    assert safety.release_software_estop() is True
    assert safety.get_emergency_state().is_triggered is False


def test_a3u_safety_stale_ros_state_falls_back_to_hds_and_fail_closed():
    """ROS 急停状态停更超过有效期后不得绕过失联保护，HDS 也断连时必须 fail-closed。"""
    clock = _FakeClock(100.0)
    hds_online = False

    def handler(method: str, url: str, payload: dict[str, Any] | None) -> RpcResponse:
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

    # 1) 注入一次“未急停”的 ROS 状态：有效期内应判定正常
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
    clock.advance(60.0)
    em_lost = safety.get_emergency_state()
    assert em_lost.is_triggered is True
    assert em_lost.reason == "Reason_SAFETY_MONITOR_UNAVAILABLE"

    # 3) HDS 恢复通信且满 5 s 门控后，即使 ROS 仍未恢复也能通过 HDS 安全校验
    hds_online = True
    clock.advance(5.1)
    assert safety.get_emergency_state().is_triggered is False




