"""契约门禁组 B：编排契约层 (src/contracts, src/orchestrator) ↔ 硬件与离线语音适配层 (src/adapters)。"""

from __future__ import annotations

import inspect
from pathlib import Path
import tempfile
import time
from typing import Any

from .models import CheckResult


def run_adapter_checks(root: Path) -> list[CheckResult]:
    return [
        _check_c07_real_safety_software_estop_recovery(root),
        _check_c08_real_nav_unknown_submission_recovery(root),
        _check_c09_custom_approved_action_dispatch(root),
        _check_c10_offline_speech_config_contract(),
        _check_c11_sync_executor_signal_poll_and_audio_attr(root),
    ]


def _make_fake_hardware_orch(root: Path, db_path: Path, rpc_handler: Any) -> Any:
    from adapters import (
        A3UAudioAdapter,
        A3UMotionAdapter,
        A3UNavAdapter,
        A3USafetyAdapter,
        AimDKRpcClient,
        MockSignalSourceAdapter,
    )
    from contracts.models import LampPhase
    from dashboard.audit_store import SQLiteAuditLogStore
    from orchestrator import MissionOrchestrator, load_approved_actions, load_site_config

    site_cfg = load_site_config(root / "configs" / "sites" / "jiangan_1f_ramp_junction_sim.yaml")
    actions = load_approved_actions(root / "configs" / "approved_actions.yaml")
    client = AimDKRpcClient(transport=rpc_handler)
    store = SQLiteAuditLogStore(db_path)
    return MissionOrchestrator(
        config=site_cfg,
        approved_actions=actions,
        motion_port=A3UMotionAdapter(endpoints=site_cfg.aimdk, rpc_client=client),
        audio_port=A3UAudioAdapter(endpoints=site_cfg.aimdk, polling_guard=site_cfg.polling_guard, rpc_client=client),
        nav_port=A3UNavAdapter(endpoints=site_cfg.aimdk, polling_guard=site_cfg.polling_guard, rpc_client=client),
        safety_port=A3USafetyAdapter(
            endpoints=site_cfg.aimdk,
            polling_guard=site_cfg.polling_guard,
            rpc_client=client,
            monotonic_fn=lambda: 100.0,
        ),
        signal_port=MockSignalSourceAdapter(initial_phase=LampPhase.RED, now_ms_fn=lambda: 2000),
        audit_port=store,
    )


def _check_c07_real_safety_software_estop_recovery(root: Path) -> CheckResult:
    """C07: A3USafetyAdapter 触发软件急停后，通过编排器标准恢复流程能否解锁恢复到 IDLE。"""
    from adapters import RpcResponse
    from contracts.models import SceneMode

    clock = [10.0]

    def rpc(_method: str, url: str, _payload: dict, _timeout: float) -> Any:
        clock[0] += 6.0
        route = url.rsplit("/", 1)[-1]
        table = {
            "SetEmergencyCommand": {"state": "CommonState_SUCCESS"},
            "GetAlertList": {"data": {"alerts": []}},
            "GetAction": {"info": {"current_action": "MotionControlAction_MOTION"}},
            "ActionGetState": {"state": "PncServiceState_IDLE"},
            "GetAudioStatus": {"tts_status": "TTSStatusType_Stop"},
            "StopPlay": {"is_success": True},
            "SendMotionCommand": {"state": "CommonState_SUCCESS"},
        }
        return RpcResponse(True, 200, table.get(route, {"state": "CommonState_SUCCESS"}))

    with tempfile.TemporaryDirectory(prefix="gate_c07_") as tmp_dir:
        orch = _make_fake_hardware_orch(root, Path(tmp_dir) / "audit.db", rpc)
        orch._safety._monotonic = lambda: clock[0]
        orch._safety._hds_gate._monotonic = lambda: clock[0]
        try:
            orch.trigger_estop(reason="门禁演练软急停", now_ms=2000, operator_id="staff_01", trigger_software=True)
            evt_id = getattr(orch, "pending_recovery_event_id", None)
            sig = inspect.signature(orch.confirm_recovery)
            kwargs = {"event_id": evt_id} if "event_id" in sig.parameters and evt_id else {}
            recovered = orch.confirm_recovery(operator_id="staff_01", note="现场已确认安全", now_ms=9000, **kwargs)
            ok = recovered is True and orch.scene == SceneMode.IDLE
            return CheckResult(
                check_id="C07",
                severity="P0",
                boundary="Orchestrator ↔ A3USafetyAdapter",
                owners=("吴鑫", "任玉印"),
                title="A3USafetyAdapter 软件急停触发后的人工恢复解锁协议闭环",
                passed=ok,
                detail=(
                    "软件急停触发后经 confirm_recovery 成功解除锁存并恢复 IDLE"
                    if ok
                    else f"trigger_estop 后调用 confirm_recovery 返回 {recovered}（scene={orch.scene.value}）：A3USafetyAdapter._software_estop_latched 无跨组 release_software_estop 解锁协议"
                ),
                files=("src/adapters/a3u_safety.py", "src/contracts/ports.py", "src/orchestrator/state_machine.py"),
            )
        finally:
            orch._audit.close()


def _check_c08_real_nav_unknown_submission_recovery(root: Path) -> CheckResult:
    """C08: A3UNavAdapter 单次导航 RPC 超时出现结果未知后，经停机+人工确认恢复能否重新派发新导航。"""
    from adapters import RpcResponse

    fail_once = [True]
    clock = [10.0]

    def rpc(_method: str, url: str, _payload: dict, _timeout: float) -> Any:
        clock[0] += 6.0
        route = url.rsplit("/", 1)[-1]
        if route == "PlanningNaviToGoal":
            if fail_once[0]:
                fail_once[0] = False
                return RpcResponse(False, 504, {}, error="timeout")
            return RpcResponse(True, 200, {"state": "CommonState_SUCCESS", "task_id": "9001"})
        table = {
            "SetEmergencyCommand": {"state": "CommonState_SUCCESS"},
            "GetAlertList": {"data": {"alerts": []}},
            "GetAction": {"info": {"current_action": "MotionControlAction_MOTION"}},
            "ActionGetState": {"state": "PncServiceState_IDLE"},
            "ActionCancel": {"state": "CommonState_SUCCESS", "task_id": "9001"},
            "GetAudioStatus": {"tts_status": "TTSStatusType_Stop"},
            "StopPlay": {"is_success": True},
            "SendMotionCommand": {"state": "CommonState_SUCCESS"},
        }
        return RpcResponse(True, 200, table.get(route, {"state": "CommonState_SUCCESS"}))

    with tempfile.TemporaryDirectory(prefix="gate_c08_") as tmp_dir:
        orch = _make_fake_hardware_orch(root, Path(tmp_dir) / "audit.db", rpc)
        orch._safety._monotonic = lambda: clock[0]
        orch._safety._hds_gate._monotonic = lambda: clock[0]
        try:
            orch.dispatch_patrol_waypoint(map_id=2, target_id=201, operator_id="staff_01", now_ms=2000)
            orch.stop_current_execution(operator_id="staff_01", now_ms=3000, reason="人工现场核清未知导航")
            evt_id = getattr(orch, "pending_recovery_event_id", None)
            sig = inspect.signature(orch.confirm_recovery)
            kwargs = {"event_id": evt_id} if "event_id" in sig.parameters and evt_id else {}
            rec_ok = orch.confirm_recovery(operator_id="staff_01", note="现场已确认无在途导航", now_ms=9000, **kwargs)
            second_ok = False
            second_tid = ""
            if rec_ok:
                second_ok, second_tid = orch.dispatch_patrol_waypoint(
                    map_id=2, target_id=202, operator_id="staff_01", now_ms=10000
                )
            passed = rec_ok and second_ok and second_tid == "9001"
            return CheckResult(
                check_id="C08",
                severity="P0",
                boundary="Orchestrator ↔ A3UNavAdapter",
                owners=("吴鑫", "任玉印"),
                title="A3UNavAdapter 单次提交超时 (_unknown_submission) 后的人工核销恢复协议",
                passed=passed,
                detail=(
                    "未知导航经人工核清恢复后成功派发新任务 9001"
                    if passed
                    else f"单次超时后无法恢复后续导航（rec_ok={rec_ok}, second_ok={second_ok}, tid={second_tid!r}，A3UNavAdapter._unknown_submission={getattr(orch._nav, '_unknown_submission', None)} 无重置接口）"
                ),
                files=("src/adapters/a3u_nav.py", "src/contracts/ports.py", "src/orchestrator/state_machine.py"),
            )
        finally:
            orch._audit.close()


def _check_c09_custom_approved_action_dispatch(root: Path) -> CheckResult:
    """C09: 非模板硬编码路径的正式 ApprovedActionUnit 经 build_adapters_from_site_config 装配后能否派发。"""
    from adapters import build_adapters_from_site_config
    from contracts.models import ApprovedActionUnit, LampPhase
    from dashboard.audit_store import SQLiteAuditLogStore
    from orchestrator import MissionOrchestrator, load_site_config

    site_cfg = load_site_config(root / "configs" / "sites" / "jiangan_1f_ramp_junction_sim.yaml")
    custom_unit = ApprovedActionUnit(
        action_id="wrong_way_formal_2026",
        name="逆行劝导正式审核动作",
        lamp_phase=LampPhase.RED,
        motion_id="/agibot/data/resources/jiangan_approved/wrong_way_stop_v2.mcap",
        duration_ms=5000,
        tts_text="交通安全提醒：前方禁止逆行，请推行至非机动车道。",
        offline_audio_file="wrong_way_formal_v2.pcm",
        approved_by="江岸交警秩序科陈警官",
    )
    actions = {custom_unit.action_id: custom_unit}
    sig = inspect.signature(build_adapters_from_site_config)
    extra_kw = {"approved_actions": actions} if "approved_actions" in sig.parameters else {}
    bundle = build_adapters_from_site_config(site_cfg, **extra_kw)
    now_ms = int(time.time() * 1000)
    if hasattr(bundle.signal_port, "set_phase"):
        bundle.signal_port.set_phase(LampPhase.RED, timestamp_ms=now_ms)
    with tempfile.TemporaryDirectory(prefix="gate_c09_") as tmp_dir:
        store = SQLiteAuditLogStore(Path(tmp_dir) / "audit.db")
        try:
            orch = MissionOrchestrator(
                config=site_cfg,
                approved_actions=actions,
                **bundle.as_orchestrator_kwargs(),
                audit_port=store,
            )
            decision = orch.handle_traffic_publicity_step(now_ms=now_ms)
            ok = bool(
                decision.executed
                and decision.receipt
                and decision.receipt.motion_accepted
                and decision.receipt.audio_accepted
            )
            return CheckResult(
                check_id="C09",
                severity="P0",
                boundary="Orchestrator/Config ↔ Adapters",
                owners=("吴鑫", "任玉印"),
                title="非模板自定义 ApprovedActionUnit (.mcap/.pcm) 的跨组装配与派发准入",
                passed=ok,
                detail=(
                    "自定义审核动作与离线语音均正常受理"
                    if ok
                    else f"自定义审核动作被适配层硬编码 _DEFAULT_MOTIONS/_DEFAULT_ACTION_AUDIO 静默拒发: executed={decision.executed}, receipt={decision.receipt}"
                ),
                files=("src/adapters/offline_speech.py", "src/adapters/__init__.py"),
            )
        finally:
            store.close()


def _check_c10_offline_speech_config_contract() -> CheckResult:
    """C10: OfflineSpeechAdapter 离线审核清单参数与 SiteConfig / 配置文件协议对齐。"""
    from adapters.offline_speech import OfflineSpeechAdapter
    from contracts.models import SiteConfig

    sig = inspect.signature(OfflineSpeechAdapter.__init__)
    requires_sha = "reviewed_sha256" in sig.parameters
    if not requires_sha:
        return CheckResult(
            check_id="C10",
            severity="P1",
            boundary="Contracts/Config ↔ OfflineSpeechAdapter",
            owners=("吴鑫", "任玉印"),
            title="离线语音 SHA-256 审批清单与 SiteConfig 配置承载对齐",
            passed=True,
            detail="当前 OfflineSpeechAdapter 未开启无配置承载的强制 SHA-256 门禁",
            files=("src/adapters/offline_speech.py", "src/contracts/models.py"),
        )

    with tempfile.TemporaryDirectory(prefix="gate_c10_") as tmp:
        adapter = OfflineSpeechAdapter(root=tmp)
        site_fields = set(SiteConfig.model_fields.keys())
        has_config_carrier = bool(
            {"audio_inventory_path", "offline_audio_manifest", "reviewed_sha256"} & site_fields
        ) or hasattr(OfflineSpeechAdapter, "from_manifest_file")
        default_approved = getattr(adapter, "_approved", True) is True
        ok = has_config_carrier or default_approved
        return CheckResult(
            check_id="C10",
            severity="P1",
            boundary="Contracts/Config ↔ OfflineSpeechAdapter",
            owners=("吴鑫", "任玉印"),
            title="离线语音 SHA-256 审批清单门禁与 SiteConfig / 清单加载器协议对齐",
            passed=ok,
            detail=(
                "已提供离线语音清单配置承载或标准清单加载器"
                if ok
                else "OfflineSpeechAdapter 默认 _approved=False 强制要求 reviewed_sha256/expected_version/inventory_site，但 SiteConfig 与适配器均无清单文件加载协议，默认装配 100% 拒播"
            ),
            files=("src/adapters/offline_speech.py", "src/contracts/models.py"),
        )


def _check_c11_sync_executor_signal_poll_and_audio_attr(root: Path) -> CheckResult:
    """C11: SyncActionAudioExecutor 公开属性对齐，且不在动作与音频之间插播额外 SignalSourcePort 拉取。"""
    from adapters.a3u_audio import A3UAudioAdapter
    from adapters.mock_adapters import SimAudioAdapter, SimMotionAdapter, SimNavAdapter, SimSafetyAdapter
    from contracts.models import LampPhase, SignalLampState
    from dashboard.audit_store import SQLiteAuditLogStore
    from orchestrator import MissionOrchestrator, load_approved_actions, load_site_config

    sim_audio = SimAudioAdapter(tts_online=False)
    a3u_audio = A3UAudioAdapter(tts_online=False)
    issues: list[str] = []

    has_unified_attr = (
        hasattr(sim_audio, "tts_online") and hasattr(a3u_audio, "tts_online")
    ) or (
        hasattr(sim_audio, "_tts_online") and hasattr(a3u_audio, "_tts_online")
    )
    if not has_unified_attr:
        issues.append(
            "SimAudioAdapter 暴露公开 tts_online 而 A3UAudioAdapter 仅暴露私有 _tts_online，SyncActionAudioExecutor 读取 _tts_online 导致两组不一致"
        )

    class AdvancingSignalPort:
        def __init__(self) -> None:
            self.calls = 0
            self.now = 1_000_000

        def get_latest_lamp_state(self) -> SignalLampState:
            self.calls += 1
            self.now += 10_000
            return SignalLampState(phase=LampPhase.GREEN, timestamp_ms=self.now - 100)

    site_cfg = load_site_config(root / "configs" / "sites" / "jiangan_1f_ramp_junction_sim.yaml")
    actions = load_approved_actions(root / "configs" / "approved_actions.yaml")
    sig_port = AdvancingSignalPort()
    with tempfile.TemporaryDirectory(prefix="gate_c11_") as tmp_dir:
        store = SQLiteAuditLogStore(Path(tmp_dir) / "audit.db")
        try:
            orch = MissionOrchestrator(
                config=site_cfg,
                approved_actions=actions,
                motion_port=SimMotionAdapter(),
                audio_port=SimAudioAdapter(tts_online=False),
                nav_port=SimNavAdapter(),
                safety_port=SimSafetyAdapter(),
                signal_port=sig_port,
                audit_port=store,
            )
            decision = orch.handle_traffic_publicity_step(now_ms=1_010_000)
            if sig_port.calls > 1 or not decision.executed:
                issues.append(
                    f"单步 handle_traffic_publicity_step 调用了 {sig_port.calls} 次 get_latest_lamp_state()（在 play_motion 与 play_media_file 之间插播拉灯），导致 executed={decision.executed}"
                )
        finally:
            store.close()

    passed = len(issues) == 0
    return CheckResult(
        check_id="C11",
        severity="P1",
        boundary="SyncExecutor ↔ AudioPort/SignalSourcePort",
        owners=("任玉印", "吴鑫"),
        title="动作-语音同步窗口零额外拉灯及音频在线开关属性一致性",
        passed=passed,
        detail="同步窗口单次拉灯且音频属性一致" if passed else "；".join(issues),
        files=("src/orchestrator/sync_executor.py", "src/orchestrator/state_machine.py", "src/adapters/mock_adapters.py"),
    )
