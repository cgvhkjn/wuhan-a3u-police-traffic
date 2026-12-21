"""契约门禁组 B：编排契约层 (src/contracts, src/orchestrator) ↔ 硬件与离线语音适配层 (src/adapters)。"""

from __future__ import annotations

import hashlib
import inspect
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .models import CheckResult
from .recovery_probes import check_estop_replay, check_nav_clearance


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
            endpoints=site_cfg.aimdk,
            polling_guard=site_cfg.polling_guard,
            rpc_client=client,
            monotonic_fn=lambda: rpc_handler.now,
        ),
        nav_port=A3UNavAdapter(
            endpoints=site_cfg.aimdk,
            polling_guard=site_cfg.polling_guard,
            rpc_client=client,
            monotonic_fn=lambda: rpc_handler.now,
        ),
        safety_port=A3USafetyAdapter(
            endpoints=site_cfg.aimdk,
            polling_guard=site_cfg.polling_guard,
            rpc_client=client,
            monotonic_fn=lambda: rpc_handler.now,
        ),
        signal_port=MockSignalSourceAdapter(initial_phase=LampPhase.RED, now_ms_fn=lambda: 2000),
        audit_port=store,
    )


class _GateRPC:
    """只回放场景涉及的端点。时间由场景推进，RPC 本身不刷新缓存。"""

    def __init__(self) -> None:
        self.now = 10.0
        self.commands: list[bool] = []
        self.goals: list[tuple[int, int]] = []
        self.hds: list[float] = []
        self.unexpected: list[str] = []
        self.reject_release = False
        self.nav_timeouts = 1

    def __call__(self, method: str, url: str, payload: dict, timeout: float) -> Any:
        from adapters import RpcResponse

        route = url.rsplit("/", 1)[-1]
        if route == "PlanningNaviToGoal":
            self.goals.append((payload.get("map_id"), payload.get("target_id")))
            if len(self.goals) <= self.nav_timeouts:
                return RpcResponse(False, 504, {}, error="timeout")
            return RpcResponse(True, 200, {"state": "CommonState_SUCCESS", "task_id": "9001"})
        if route == "SetEmergencyCommand":
            command = payload.get("cmd", {}).get("software_emergency_stop")
            if type(command) is not bool:
                self.unexpected.append("急停指令格式错误")
                return RpcResponse(False, 400, {}, error="bad command")
            self.commands.append(command)
            if self.reject_release and not command:
                return RpcResponse(False, 503, {}, error="release rejected")
        if route == "GetAlertList":
            self.hds.append(self.now)
        table = {
            "SetEmergencyCommand": {"state": "CommonState_SUCCESS"},
            "GetAlertList": {"data": {"alerts": []}},
            "GetAction": {"info": {"current_action": "MotionControlAction_MOTION"}},
            "ActionGetState": {"state": "PncServiceState_IDLE"},
            "ActionCancel": {"state": "CommonState_SUCCESS", "task_id": "9001"},
            "GetAudioStatus": {"tts_status": "TTSStatusType_Stop"},
            "StopPlay": {"is_success": True},
            "StopTTSTraceId": {"is_success": True},
            "SendMotionCommand": {"state": "CommonState_SUCCESS"},
        }
        if route not in table:
            self.unexpected.append(route)
            return RpcResponse(False, 404, {}, error="unmodelled RPC")
        return RpcResponse(True, 200, table[route])


@contextmanager
def _recovery_case(root: Path):
    """每个反例独享适配器、时钟、RPC 记录和临时审计库。"""
    rpc = _GateRPC()
    orch = _make_fake_hardware_orch(root, Path(":memory:"), rpc)
    try:
        yield orch, rpc
    finally:
        orch._audit.close()


def _ros_frame(orch: Any, *, wired: bool = False) -> None:
    orch._safety.update_ros_emergency_payload(
        {
            "data": {
                "wired_emergency_stop": wired,
                "wireless_emergency_stop": False,
                "software_emergency_stop": False,
                "reason": "Reason_UNDEFINED",
            }
        }
    )


def _is_idle(orch: Any) -> bool:
    return (
        orch.scene.value == "IDLE"
        and orch.control_owner.value == "AUTO"
        and orch.pending_recovery_event_id is None
    )


def _locked(orch: Any, event: str) -> bool:
    return (
        isinstance(event, str)
        and bool(event.strip())
        and orch.scene.value == "ESTOP"
        and orch.control_owner.value == "HUMAN"
        and orch.pending_recovery_event_id == event
    )


def _latest(orch: Any, category: str) -> dict:
    rows = orch._audit.query_recent(limit=1, category=category)
    return rows[0] if rows else {}


def _staff_record(orch: Any, category: str, result: str, when: int) -> bool:
    row = _latest(orch, category)
    return (
        type(when) is int
        and when > 0
        and row.get("result") == result
        and row.get("timestamp_ms") == when
        and row.get("site_id") == orch.config.site_id
        and "staff_01" in row.get("human_annotation", "").split()
    )


def _recovery_reason(orch: Any) -> str:
    rows = orch._audit.query_recent(limit=1, category="recovery_blocked")
    return rows[0].get("summary", "拒绝记录缺少摘要") if rows else "无拒绝记录"


def _software_recovery(orch: Any, rpc: _GateRPC, *, reject: bool) -> str:
    """独立演练受理和拒绝。禁止通过改写适配器内部状态构造成功。"""
    orch.trigger_estop(
        reason="门禁软急停", now_ms=2000, operator_id="staff_01", trigger_software=True
    )
    event = getattr(orch, "pending_recovery_event_id", None)
    safety = orch._safety
    if (
        not _locked(orch, event)
        or rpc.commands != [True]
        or safety.get_emergency_state().is_triggered is not True
    ):
        return "缺少急停指令、事件凭据或 ESTOP/HUMAN 锁定"
    if not callable(getattr(safety, "release_software_estop", None)):
        return "适配器无显式解除接口"

    def denied(event_id: str, authorized: bool = True) -> bool:
        ok = orch.confirm_recovery(
            operator_id="staff_01",
            note="门禁拒绝探测",
            now_ms=int(rpc.now * 1000),
            event_id=event_id,
            authorized=authorized,
        )
        return ok is False and _locked(orch, event) and not _latest(orch, "manual_recovery")

    if not denied(event, authorized=False) or rpc.commands != [True]:
        return "未授权就放行或擅自发出解除指令"
    rpc.reject_release = reject
    accepted = safety.release_software_estop()
    expected = not reject
    if accepted is not expected or rpc.commands != [True, False]:
        return "解除指令或受理结果不符"
    if not reject and safety.release_software_estop() is not False:
        return "重复受理解除"
    if safety.get_emergency_state().is_triggered is not True or not denied(
        event, authorized=not reject
    ):
        return "仅凭回执就提前解锁"
    rpc.now += 5.1
    _ros_frame(orch)
    safety.get_active_alerts()
    if safety.get_emergency_state().is_triggered is not reject or not _locked(orch, event):
        return "新状态与解除结果不一致或未经人工确认即恢复"
    if reject:
        if not denied(event):
            return "解除失败后仍可恢复"
    else:
        if not denied("expired-" + event) or not denied(event, authorized=False):
            return "错误事件或未授权身份误放行"
        when = int(rpc.now * 1000)
        recovered = orch.confirm_recovery(
            operator_id="staff_01", note="模拟现场确认安全", now_ms=when, event_id=event
        )
        if (
            recovered is not True
            or not _is_idle(orch)
            or not _staff_record(orch, "manual_recovery", "RECOVERED", when)
        ):
            return f"新状态后人工恢复或审计失败（{_recovery_reason(orch)}）"
    if rpc.commands != [True, False] or rpc.unexpected:
        return f"额外指令或未建模 RPC {rpc.commands}/{rpc.unexpected}"
    if len(rpc.hds) < 2 or any(b - a < 5 for a, b in zip(rpc.hds, rpc.hds[1:])):
        return f"HDS 未刷新或超频 {rpc.hds}"
    return ""


def _check_c07_real_safety_software_estop_recovery(root: Path) -> CheckResult:
    # 适配器演练不能替代编排器原有的人工恢复验收。
    evidence = []
    passed = True
    with tempfile.TemporaryDirectory(prefix="gate_c07_") as tmp:
        for reject in (False, True):
            rpc = _GateRPC()
            orch = _make_fake_hardware_orch(root, Path(tmp) / f"{reject}.db", rpc)
            try:
                issue = _software_recovery(orch, rpc, reject=reject)
                passed = passed and not issue
                label = "解除失败保持锁定" if reject else "显式解除→新状态→人工恢复及审计"
                evidence.append(f"{label}={issue or '通过'}")
            finally:
                orch._audit.close()
        rpc = _GateRPC()
        orch = _make_fake_hardware_orch(root, Path(tmp) / "standard.db", rpc)
        try:
            orch.trigger_estop(
                reason="门禁软急停", now_ms=2000, operator_id="staff_01", trigger_software=True
            )
            event = getattr(orch, "pending_recovery_event_id", None)
            standard = False
            status = "缺少 ESTOP/HUMAN 事件"
            if _locked(orch, event):
                # 只走编排公开路径，首轮只能发起解除，回执本身不能恢复。
                def confirm() -> bool:
                    return orch.confirm_recovery(
                        operator_id="staff_01",
                        note="模拟现场确认安全",
                        now_ms=int(rpc.now * 1000),
                        event_id=event,
                    )

                if confirm() is not False or not _locked(orch, event):
                    status = "新状态到达前提前恢复"
                elif rpc.commands != [True, False]:
                    status = f"未观察到编排侧解除指令（{_recovery_reason(orch)}）"
                else:
                    rpc.now += 5.1
                    _ros_frame(orch)
                    standard = (
                        confirm() is True
                        and _is_idle(orch)
                        and rpc.commands == [True, False]
                        and not rpc.unexpected
                        and orch._safety.get_emergency_state().is_triggered is False
                        and _staff_record(orch, "manual_recovery", "RECOVERED", int(rpc.now * 1000))
                    )
                    status = "通过" if standard else "未完成安全复核、恢复或审计"
            evidence.append("编排人工恢复闭环=" + status)
        finally:
            orch._audit.close()
    replay_safe, replay_evidence = check_estop_replay(lambda: _recovery_case(root))
    evidence.extend(replay_evidence)
    return CheckResult(
        check_id="C07",
        severity="P0",
        boundary="Orchestrator ↔ A3USafetyAdapter",
        owners=("吴鑫", "任玉印"),
        title="软件急停解除、设备状态复核与人工恢复",
        passed=standard and passed and replay_safe,
        detail="；".join(evidence),
        files=(
            "src/adapters/a3u_safety.py",
            "src/contracts/ports.py",
            "src/orchestrator/state_machine.py",
        ),
    )


def _nav_guard(orch: Any, rpc: _GateRPC, when: int) -> bool:
    """同地图以第三个目标探测，拒绝回执也不能掩盖实际 RPC。"""
    try:
        result = orch.dispatch_patrol_waypoint(
            map_id=2, target_id=203, operator_id="staff_01", now_ms=when
        )
    except RuntimeError:
        blocked = True
    else:
        blocked = _nav_receipt(result, False, "")
    return (
        blocked
        and rpc.goals == [(2, 201)]
        and orch.scene.value == "FAULT"
        and not orch.active_nav_task_id
    )


def _nav_receipt(value: Any, accepted: bool, task_id: str) -> bool:
    return (
        isinstance(value, tuple)
        and len(value) == 2
        and value[0] is accepted
        and value[1] == task_id
    )


def _nav_sequence(orch: Any, rpc: _GateRPC, evidence: list[str]) -> bool:
    first = orch.dispatch_patrol_waypoint(
        map_id=2, target_id=201, operator_id="staff_01", now_ms=2000
    )
    row = _latest(orch, "patrol_nav")
    if not (
        _nav_receipt(first, False, "")
        and rpc.goals == [(2, 201)]
        and orch.scene.value == "FAULT"
        and row.get("result") == "UNCONFIRMED"
        and row.get("metadata", {}).get("task_id") == ""
        and row.get("timestamp_ms") == 2000
        and row.get("site_id") == orch.config.site_id
    ):
        evidence.append(f"首次超时故障或审计不符 {first}/{orch.scene.value}/{row.get('result')}")
        return False
    evidence.append("504→FAULT/UNCONFIRMED")
    rpc.now += 0.5
    if not _nav_guard(orch, rpc, 2500):
        evidence.append("停机前未拦截重派")
        return False
    rpc.now += 0.5
    orch.stop_current_execution(operator_id="staff_01", now_ms=3000, reason="停止并待核清")
    rpc.now += 1
    if not _nav_guard(orch, rpc, 4000):
        evidence.append("停机后未核销即放行")
        return False
    ack = getattr(orch, "acknowledge_unknown_nav_cleared", None)
    if not callable(ack) or _latest(orch, "unknown_nav_cleared"):
        evidence.append("无核销接口或未核销就存在记录")
        return False
    rpc.now += 1
    result = ack(operator_id="staff_01", note="模拟核实缺号任务已停止", now_ms=5000)
    if (result is not None and result is not True) or not _staff_record(
        orch, "unknown_nav_cleared", "CLEARED", 5000
    ):
        evidence.append("核销回执或本次人工审计不符")
        return False
    evidence.append("人工核销=CLEARED")
    rpc.now += 1
    if not _nav_guard(orch, rpc, 6000):
        evidence.append("已核销但未恢复即放行")
        return False
    evidence.append("三阶段重派均被拦截")
    event = getattr(orch, "pending_recovery_event_id", None)
    if not isinstance(event, str) or not event.strip():
        evidence.append("缺少恢复事件")
        return False
    rpc.now += 3
    recovery = orch.confirm_recovery(
        operator_id="staff_01", note="模拟核清无在途导航", now_ms=9000, event_id=event
    )
    if (
        recovery is not True
        or not _is_idle(orch)
        or orch._nav.health_check() is not True
        or getattr(orch._nav, "_unknown_submission", False) is not False
        or rpc.goals != [(2, 201)]
        or not _staff_record(orch, "manual_recovery", "RECOVERED", 9000)
    ):
        evidence.append(f"恢复={recovery}，恢复复核={_recovery_reason(orch)}")
        return False
    rpc.now += 1
    second = orch.dispatch_patrol_waypoint(
        map_id=2, target_id=202, operator_id="staff_01", now_ms=10000
    )
    evidence.append(f"二次派发回执={second}")
    row = _latest(orch, "patrol_nav")
    return (
        _nav_receipt(second, True, "9001")
        and rpc.goals == [(2, 201), (2, 202)]
        and orch.active_nav_task_id == "9001"
        and row.get("metadata", {}).get("task_id") == "9001"
        and _staff_record(orch, "patrol_nav", "RUNNING", 10000)
    )


def _check_c08_real_nav_unknown_submission_recovery(root: Path) -> CheckResult:
    rpc = _GateRPC()
    evidence: list[str] = []
    with tempfile.TemporaryDirectory(prefix="gate_c08_") as tmp:
        orch = _make_fake_hardware_orch(root, Path(tmp) / "audit.db", rpc)
        try:
            passed = _nav_sequence(orch, rpc, evidence)
            if (2, 202) not in rpc.goals:
                evidence.append("二次派发=未执行（无目标 202 RPC）")
            elif not passed:
                evidence.append("二次派发 RPC、任务归属或审计不符")
            evidence.append(
                f"导航 RPC (地图,目标)={rpc.goals}，适配器未知锁={getattr(orch._nav, '_unknown_submission', '未暴露')}"
            )
            if rpc.unexpected:
                evidence.append(f"未建模 RPC {rpc.unexpected}")
            clearance_safe, clearance_evidence = check_nav_clearance(lambda: _recovery_case(root))
            evidence.extend(clearance_evidence)
            return CheckResult(
                check_id="C08",
                severity="P0",
                boundary="Orchestrator ↔ A3UNavAdapter",
                owners=("吴鑫", "任玉印"),
                title="导航提交超时后的重派隔离、人工核销与恢复",
                passed=passed and not rpc.unexpected and clearance_safe,
                detail="；".join(evidence),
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


def _interruption_ok(
    stage: str, events: list[str], decision: Any, motion_id: str, resets: list[tuple[str, bool]]
) -> bool:
    sequence = [e for e in events if e != "读灯"]
    receipt = decision.receipt
    if decision.executed is not False or not receipt or receipt.audio_accepted is not False:
        return False
    if stage == "预检后":
        return sequence == [stage] and receipt.motion_accepted is False and not resets
    return (
        stage == "动作后"
        and sequence == ["动作", stage, "复位"]
        and bool(motion_id)
        and receipt.motion_id == motion_id
        and receipt.motion_accepted is True
        and receipt.compensation_reset_ok is True
        and len(resets) == 1
        and resets[0][0] == motion_id
        and resets[0][1] is True
    )


def _signal_trial(root: Path, db: Path, stage: str, change: str) -> tuple[list[str], list[str]]:
    from adapters import AimDKRpcClient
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

    cfg = load_site_config(root / "configs/sites/jiangan_1f_ramp_junction_sim.yaml")
    issues = []
    now_ms = 1_010_000
    events: list[str] = []
    resets: list[tuple[str, bool]] = []
    motion_id_sent = ""

    class SignalPort:
        def get_latest_lamp_state(self) -> SignalLampState:
            events.append("读灯")
            changed = stage in events
            phase = LampPhase.GREEN
            if change == "红转绿":
                phase = LampPhase.GREEN if changed else LampPhase.RED
            elif change == "绿转红" and changed:
                phase = LampPhase.RED
            age = int(cfg.signal_ttl_sec * 1000) + 1 if changed and change == "过期" else 100
            return SignalLampState(phase=phase, timestamp_ms=now_ms - age)

    class Motion(SimMotionAdapter):
        def play_motion(self, motion_id, *args, **kwargs):
            nonlocal motion_id_sent
            events.append("动作")
            motion_id_sent = motion_id
            accepted = super().play_motion(motion_id, *args, **kwargs)
            if stage == "动作后" and accepted is True:
                events.append(stage)
            return accepted

        def reset_motion(self, motion_id=""):
            events.append("复位")
            ok = super().reset_motion(motion_id)
            resets.append((motion_id, ok))
            return ok

    class Audio(SimAudioAdapter):
        def media_ready(self, file_name):
            ready = super().media_ready(file_name)
            if stage == "预检后" and ready is True:
                events.append(stage)
            return ready

        def play_media_file(self, *args, **kwargs):
            events.append("音频")
            return super().play_media_file(*args, **kwargs)

        def play_tts(self, *args, **kwargs):
            events.append("在线语音")
            return super().play_tts(*args, **kwargs)

    audio = Audio(tts_online=False)
    if not stage:
        real = A3UAudioAdapter(tts_online=False, rpc_client=AimDKRpcClient(transport=_GateRPC()))
        if not any(
            getattr(audio, key, None) is False and getattr(real, key, None) is False
            for key in ("tts_online", "_tts_online")
        ):
            issues.append("两种音频适配器未暴露同名、值为 False 的在线开关")
    store = SQLiteAuditLogStore(db)
    try:
        orch = MissionOrchestrator(
            config=cfg,
            approved_actions=load_approved_actions(root / "configs/approved_actions.yaml"),
            motion_port=Motion(),
            audio_port=audio,
            nav_port=SimNavAdapter(),
            safety_port=SimSafetyAdapter(),
            signal_port=SignalPort(),
            audit_port=store,
        )
        decision = orch.handle_traffic_publicity_step(now_ms=now_ms)
        if stage:
            if not _interruption_ok(stage, events, decision, motion_id_sent, resets):
                issues.append(f"{stage}{change}未按要求拦截或复位（{'→'.join(events)}）")
        else:
            if not (
                decision.executed is True
                and decision.receipt
                and decision.receipt.motion_accepted is True
                and decision.receipt.audio_accepted is True
            ):
                issues.append(f"未完整派发（{decision.reason}）")
            issues.extend(_dispatch_order_issues(events))
        return issues, events
    finally:
        store.close()


def _check_c11_sync_executor_signal_poll_and_audio_attr(root: Path) -> CheckResult:
    """稳定灯态按原读灯预算验收，另在两个外部调用返回时注入灯态变化。"""
    with tempfile.TemporaryDirectory(prefix="gate_c11_") as tmp:
        issues, events = _signal_trial(root, Path(tmp) / "stable.db", "", "")
        successes = []
        for stage in ("预检后", "动作后"):
            for change in ("红转绿", "绿转红", "过期"):
                failures, _ = _signal_trial(root, Path(tmp) / f"{stage}{change}.db", stage, change)
                if not failures:
                    successes.append(stage + change)
                issues.extend(failures)
    return CheckResult(
        check_id="C11",
        severity="P1",
        boundary="SyncExecutor ↔ AudioPort/SignalSourcePort",
        owners=("任玉印", "吴鑫"),
        title="同步窗口、读灯次数、灯态失效拦截及离线语音",
        passed=not issues,
        detail="；".join(
            [
                *issues,
                "稳定灯态 " + "→".join(events),
                "安全拦截通过 " + ("、".join(successes) or "无"),
            ]
        ),
        files=(
            "src/orchestrator/sync_executor.py",
            "src/orchestrator/state_machine.py",
            "src/adapters/mock_adapters.py",
            "src/adapters/a3u_audio.py",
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
