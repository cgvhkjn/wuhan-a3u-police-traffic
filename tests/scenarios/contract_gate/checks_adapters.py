"""契约门禁组 B：编排契约层 (src/contracts, src/orchestrator) ↔ 硬件与离线语音适配层 (src/adapters)。"""

from __future__ import annotations

import hashlib
import inspect
import tempfile
import time
from pathlib import Path
from typing import Any

from .models import CheckResult


def run_adapter_checks(root: Path) -> list[CheckResult]:
    return [
        _check_c07_real_safety_software_estop_recovery(root),
        _check_c08_real_nav_unknown_submission_recovery(root),
        _check_c09_custom_approved_action_dispatch(root),
        _check_c10_offline_speech_config_contract(root),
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
        audio_port=A3UAudioAdapter(
            endpoints=site_cfg.aimdk, polling_guard=site_cfg.polling_guard, rpc_client=client
        ),
        nav_port=A3UNavAdapter(
            endpoints=site_cfg.aimdk, polling_guard=site_cfg.polling_guard, rpc_client=client
        ),
        safety_port=A3USafetyAdapter(
            endpoints=site_cfg.aimdk,
            polling_guard=site_cfg.polling_guard,
            rpc_client=client,
            monotonic_fn=lambda: 100.0,
        ),
        signal_port=MockSignalSourceAdapter(initial_phase=LampPhase.RED, now_ms_fn=lambda: 2000),
        audit_port=store,
    )


def _recovery_reason(orch: Any) -> str:
    rows = orch._audit.query_recent(limit=1, category="recovery_blocked")
    return rows[0].get("summary", "拒绝记录缺少摘要") if rows else "无拒绝记录"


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
            orch.trigger_estop(
                reason="门禁演练软急停", now_ms=2000, operator_id="staff_01", trigger_software=True
            )
            entered_estop = orch.scene == SceneMode.ESTOP
            evt_id = getattr(orch, "pending_recovery_event_id", None)
            sig = inspect.signature(orch.confirm_recovery)
            kwargs = {"event_id": evt_id} if "event_id" in sig.parameters and evt_id else {}
            recovered = orch.confirm_recovery(
                operator_id="staff_01", note="现场已确认安全", now_ms=9000, **kwargs
            )
            ok = entered_estop and recovered is True and orch.scene == SceneMode.IDLE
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
                    else f"进入软急停={entered_estop}，confirm_recovery={recovered}，scene={orch.scene.value}，"
                    f"软急停锁存={getattr(orch._safety, '_software_estop_latched', '未暴露')}，"
                    f"恢复审计={_recovery_reason(orch)}"
                ),
                files=(
                    "src/adapters/a3u_safety.py",
                    "src/contracts/ports.py",
                    "src/orchestrator/state_machine.py",
                ),
            )
        finally:
            orch._audit.close()


def _check_c08_real_nav_unknown_submission_recovery(root: Path) -> CheckResult:
    """C08: A3UNavAdapter 单次导航 RPC 超时出现结果未知后，经停机+人工确认恢复能否重新派发新导航。"""
    from adapters import RpcResponse

    targets = []
    clock = [10.0]

    def rpc(_method: str, url: str, _payload: dict, _timeout: float) -> Any:
        clock[0] += 6.0
        route = url.rsplit("/", 1)[-1]
        if route == "PlanningNaviToGoal":
            targets.append(_payload.get("target_id"))
            if targets == [201]:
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
            first = orch.dispatch_patrol_waypoint(
                map_id=2, target_id=201, operator_id="staff_01", now_ms=2000
            )
            first_ok = targets == [201] and first == (False, "") and orch.scene.value == "FAULT"
            orch.stop_current_execution(operator_id="staff_01", now_ms=3000, reason="停止并待核清")
            # 仅在模拟设备上核销，无权直接清理适配器锁存或伪造恢复成功。
            ack = getattr(orch, "acknowledge_unknown_nav_cleared", None)
            ack_ok = None
            if first_ok and callable(ack):
                result = ack(operator_id="staff_01", note="模拟核实缺号任务已停止", now_ms=5000)
                records = orch._audit.query_recent(limit=1, category="unknown_nav_cleared")
                ack_ok = (
                    result is not False and bool(records) and records[0].get("result") == "CLEARED"
                )
            recovery = None
            second = None
            if ack_ok and targets == [201]:
                event = getattr(orch, "pending_recovery_event_id", None)
                kwargs = {"event_id": event} if event else {}
                recovery = orch.confirm_recovery(
                    operator_id="staff_01", note="模拟核清无在途导航", now_ms=9000, **kwargs
                )
                if recovery is True and targets == [201]:
                    second = orch.dispatch_patrol_waypoint(
                        map_id=2, target_id=202, operator_id="staff_01", now_ms=10000
                    )
            passed = (
                second is not None
                and second[0] is True
                and second[1] == "9001"
                and targets == [201, 202]
            )
            ack_status = "无接口" if not callable(ack) else "未执行"
            detail = (
                f"首次超时进入故障={first_ok}，核销及审计={ack_ok if ack_ok is not None else ack_status}，"
                f"恢复={recovery if recovery is not None else '未执行'}，"
                f"二次派发={second if second is not None else '未执行'}，导航 RPC 目标={targets}，"
                f"适配器未知锁={getattr(orch._nav, '_unknown_submission', '未暴露')}"
            )
            if recovery is False:
                detail += f"，恢复审计={_recovery_reason(orch)}"
            return CheckResult(
                check_id="C08",
                severity="P0",
                boundary="Orchestrator ↔ A3UNavAdapter",
                owners=("吴鑫", "任玉印"),
                title="A3UNavAdapter 单次提交超时 (_unknown_submission) 后的人工核销恢复协议",
                passed=passed,
                detail=detail,
                files=(
                    "src/adapters/a3u_nav.py",
                    "src/contracts/ports.py",
                    "src/orchestrator/state_machine.py",
                ),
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
                    else f"自定义动作未完整派发，工厂接收 approved_actions={bool(extra_kw)}，"
                    f"原因={decision.reason}，音频状态={getattr(decision.receipt, 'audio_mode', '无回执')}，"
                    f"动作受理={getattr(decision.receipt, 'motion_accepted', None)}，"
                    f"语音受理={getattr(decision.receipt, 'audio_accepted', None)}"
                ),
                files=("src/adapters/offline_speech.py", "src/adapters/__init__.py"),
            )
        finally:
            store.close()


def _check_c10_offline_speech_config_contract(root: Path) -> CheckResult:
    """分别验证配置承载与合成 PCM 的准入，缺审批不得默认放行。"""
    from adapters.offline_speech import OfflineSpeechAdapter
    from contracts.models import SiteConfig
    from orchestrator import load_site_config

    cfg = load_site_config(root / "configs/sites/jiangan_1f_ramp_junction_sim.yaml")
    fields = {"audio_inventory_path", "offline_audio_manifest", "reviewed_sha256"}
    carrier = bool(fields.intersection(SiteConfig.model_fields)) or callable(
        getattr(OfflineSpeechAdapter, "from_manifest_file", None)
    )
    findings = []
    evidence = []
    if not carrier:
        findings.append("SiteConfig 未提供约定的清单字段，适配器也无 from_manifest_file")
    params = inspect.signature(OfflineSpeechAdapter).parameters
    required = {"reviewed_sha256", "expected_version", "inventory_version", "inventory_site"}
    if not required.issubset(params) or not callable(
        getattr(OfflineSpeechAdapter, "for_site", None)
    ):
        findings.append("缺少可验证摘要、版本、本站绑定的接口，素材准入未验证")
    else:
        with tempfile.TemporaryDirectory(prefix="gate_c10_") as tmp:
            name = "traffic_red_publicity.pcm"
            sample = b"\x01\x00" * 1600
            (Path(tmp) / name).write_bytes(sample)
            approved = {
                "reviewed_sha256": {name: hashlib.sha256(sample).hexdigest()},
                "inventory_version": "qa1",
                "expected_version": "qa1",
                "inventory_site": cfg.site_id,
            }
            cases = [
                ("同站有效", approved, True),
                ("缺审批", {}, False),
                ("错站", {**approved, "inventory_site": "other_site"}, False),
                ("错版本", {**approved, "inventory_version": "qa2"}, False),
                ("错摘要", {**approved, "reviewed_sha256": {name: "0" * 64}}, False),
            ]
            before = len(findings)
            for label, kwargs, expected in cases:
                try:
                    bound = OfflineSpeechAdapter(root=tmp, **kwargs).for_site(cfg)
                    ready = bound.media_ready(name)
                except ValueError:
                    ready = False  # 构造时拒绝非法清单也属于拒播。
                if ready is not expected:
                    findings.append(f"{label}素材就绪={ready}，预期={expected}")
            if len(findings) == before:
                evidence.append("合成 PCM 直注正例通过，缺审批、错站、错版本、错摘要均拒绝")

    return CheckResult(
        check_id="C10",
        severity="P1",
        boundary="Contracts/Config ↔ OfflineSpeechAdapter",
        owners=("吴鑫", "任玉印"),
        title="离线语音审核清单配置承载与素材准入",
        passed=not findings,
        detail="；".join([*findings, *evidence]),
        files=("src/adapters/offline_speech.py", "src/contracts/models.py"),
    )


def _check_c11_sync_executor_signal_poll_and_audio_attr(root: Path) -> CheckResult:
    """固定同一模拟时刻，区分派发前复核与动作、音频之间的额外拉灯。"""
    from adapters.a3u_audio import A3UAudioAdapter
    from adapters.mock_adapters import (
        SimAudioAdapter,
        SimMotionAdapter,
        SimNavAdapter,
        SimSafetyAdapter,
    )
    from contracts.models import LampPhase, SignalLampState
    from dashboard.audit_store import SQLiteAuditLogStore
    from orchestrator import MissionOrchestrator, load_approved_actions, load_site_config

    issues = []
    now_ms = 1_010_000
    events: list[str] = []

    class SignalPort:
        def get_latest_lamp_state(self) -> SignalLampState:
            events.append("读灯")
            return SignalLampState(phase=LampPhase.GREEN, timestamp_ms=now_ms - 100)

    class Motion(SimMotionAdapter):
        def play_motion(self, *args, **kwargs):
            events.append("动作")
            return super().play_motion(*args, **kwargs)

    class Audio(SimAudioAdapter):
        def play_media_file(self, *args, **kwargs):
            events.append("音频")
            return super().play_media_file(*args, **kwargs)

    audio = Audio(tts_online=False)
    real = A3UAudioAdapter(tts_online=False)
    if not any(
        getattr(audio, key, None) is False and getattr(real, key, None) is False
        for key in ("tts_online", "_tts_online")
    ):
        issues.append("两种音频适配器未暴露同名、值为 False 的在线开关")
    with tempfile.TemporaryDirectory(prefix="gate_c11_") as tmp:
        store = SQLiteAuditLogStore(Path(tmp) / "audit.db")
        try:
            orch = MissionOrchestrator(
                config=load_site_config(root / "configs/sites/jiangan_1f_ramp_junction_sim.yaml"),
                approved_actions=load_approved_actions(root / "configs/approved_actions.yaml"),
                motion_port=Motion(),
                audio_port=audio,
                nav_port=SimNavAdapter(),
                safety_port=SimSafetyAdapter(),
                signal_port=SignalPort(),
                audit_port=store,
            )
            decision = orch.handle_traffic_publicity_step(now_ms=now_ms)
            if not (
                decision.executed
                and decision.receipt
                and decision.receipt.motion_accepted
                and decision.receipt.audio_accepted
            ):
                issues.append(f"未完整派发（{decision.reason}）")
        finally:
            store.close()

    issues.extend(_dispatch_order_issues(events))
    return CheckResult(
        check_id="C11",
        severity="P1",
        boundary="SyncExecutor ↔ AudioPort/SignalSourcePort",
        owners=("任玉印", "吴鑫"),
        title="动作语音同步窗口、单步读灯次数与在线开关",
        passed=not issues,
        detail="；".join([*issues, "实测顺序 " + "→".join(events)]),
        files=(
            "src/orchestrator/sync_executor.py",
            "src/orchestrator/state_machine.py",
            "src/adapters/mock_adapters.py",
        ),
    )


def _dispatch_order_issues(events: list[str]) -> list[str]:
    issues = []
    if events.count("读灯") != 1:
        issues.append(f"单步读灯 {events.count('读灯')} 次，要求 1 次")
    if [e for e in events if e != "读灯"] != ["动作", "音频"]:
        issues.append("未按顺序各调用一次动作和离线音频")
    elif "读灯" in events[events.index("动作") + 1 : events.index("音频")]:
        issues.append("动作与音频之间发生读灯")
    if not events or events[0] != "读灯":
        issues.append("派发前缺少灯态")
    return issues
