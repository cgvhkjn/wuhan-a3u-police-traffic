"""队长核心模块：多场景任务状态机与安全仲裁引擎（MissionOrchestrator）。"""

from __future__ import annotations

from contextlib import nullcontext
import threading
import uuid
import weakref
from dataclasses import dataclass
from typing import Callable

from contracts.models import (
    AlertLevel,
    ApprovedActionUnit,
    AuditLogEntry,
    AuthorizedCommand,
    ControlOwner,
    EventType,
    HallQueryRequest,
    HallQueryResult,
    LampPhase,
    QueueCallRecord,
    QueueSource,
    SceneMode,
    SelfCheckReport,
    SiteConfig,
    TimingPlanOption,
    TimingRecommendation,
    VisionEvent,
)
from contracts.ports import (
    AuditLogPort,
    HallKnowledgePort,
    OfflineSpeechAssetPort,
    PerceptionPort,
    QueueCallPort,
    RobotAudioPort,
    RobotMotionPort,
    RobotNavPort,
    RobotSafetyPort,
    SignalSourcePort,
    TrafficTimingAdvisorPort,
)

from .compliance import (
    ComplianceViolationError,
    verify_authorized_command,
    verify_compliance_config,
    verify_timing_recommendation,
    verify_vision_event_anonymous,
)
from .metrics import WorkenMetricsSnapshot, WorkenMetricsTracker
from .sync_executor import SyncActionAudioExecutor, SyncExecutionReceipt


@dataclass(frozen=True)
class ArbitrationDecision:
    executed: bool
    reason: str
    scene_after: SceneMode
    receipt: SyncExecutionReceipt | None = None


DEFAULT_VISION_ACTION_MAP: dict[EventType, str] = {
    EventType.NO_HELMET: "helmet_reminder",
}


class MissionOrchestrator:
    """统一编排车管大厅、隔离区宣传劝导、违规警示、自主巡逻与模拟配时建议。

    依赖倒置设计：仅依赖 src/contracts/ports.py 的抽象接口，完全隔离队友模块内部实现。
    """

    def __init__(
        self,
        config: SiteConfig,
        approved_actions: dict[str, ApprovedActionUnit],
        motion_port: RobotMotionPort,
        audio_port: RobotAudioPort,
        nav_port: RobotNavPort,
        safety_port: RobotSafetyPort,
        signal_port: SignalSourcePort,
        audit_port: AuditLogPort,
        hall_kb_port: HallKnowledgePort | None = None,
        queue_port: QueueCallPort | None = None,
        perception_port: PerceptionPort | None = None,
        timing_advisor_port: TrafficTimingAdvisorPort | None = None,
        offline_speech_port: OfflineSpeechAssetPort | None = None,
        offline_timing_plans: list[TimingPlanOption] | None = None,
        vision_action_map: dict[EventType, str] | None = None,
        clock_ms_fn: Callable[[], int] | None = None,
    ) -> None:
        verify_compliance_config(config.compliance)
        self.config = config
        self._actions = dict(approved_actions)
        self._motion = motion_port
        self._audio = audio_port
        self._nav = nav_port
        self._safety = safety_port
        self._signal = signal_port
        self._audit = audit_port
        self._hall_kb = hall_kb_port
        self._queue = queue_port
        self._perception = perception_port
        self._timing_advisor = timing_advisor_port
        self._offline_speech = offline_speech_port
        self._timing_plans = list(offline_timing_plans or [])
        self._vision_action_map = (
            dict(vision_action_map) if vision_action_map is not None else dict(DEFAULT_VISION_ACTION_MAP)
        )
        self._clock_ms_fn = clock_ms_fn

        self.executor = SyncActionAudioExecutor(
            motion_port=motion_port,
            audio_port=audio_port,
            polling_guard=config.polling_guard,
            prefer_offline_audio=config.prefer_offline_audio,
        )

        self._lock = threading.RLock()
        self._state_epoch: int = 0
        self._stop_in_flight: int = 0
        self._stop_unconfirmed_reason: str = ""
        self._unconfirmed_sw_estop: bool = False
        self._unconfirmed_channels: bool = False
        self._unconfirmed_nav_tasks: set[str] = set()
        self._unconfirmed_unknown_nav: bool = False
        self._scene: SceneMode = SceneMode.IDLE
        self._owner: ControlOwner = ControlOwner.AUTO
        self._active_nav_tasks: list[str] = []
        self._active_publicity_phase: LampPhase | None = None
        self._active_worken_call_ms: int | None = None
        self._active_worken_start_ms: int | None = None
        self._active_worken_planned_ms: int = 0
        self._active_worken_start_unknown: bool = False
        self._last_safety_poll_ms: int | None = None
        self._latched_safety_signature: tuple[str, tuple[str, ...]] | None = None
        self._latched_sw_estop_sent: bool = False
        self._recent_vision_keys: dict[tuple[str, str, str], int] = {}
        self._max_vision_dedup_keys: int = 2048
        self._dispatched_queue_attempts: dict[int, weakref.ref] = {}
        self._windows = {w.window_id: w for w in config.windows}
        self.metrics = WorkenMetricsTracker()

    def get_runtime_snapshot(self) -> dict:
        """向看板（src/dashboard/）与 8 小时压测脚本提供统一运行态与 worken 指标快照。"""
        with self._lock:
            scene_val = self._scene.value
            owner_val = self._owner.value
            nav_task_id = self._active_nav_tasks[-1] if self._active_nav_tasks else None
            nav_tasks = list(self._active_nav_tasks)
            stop_in_flight = self._stop_in_flight
            stop_unconfirmed = self._stop_unconfirmed_reason
        pending_logs = self._audit.pending_count()
        snap: WorkenMetricsSnapshot = self.metrics.snapshot()
        return {
            "site_id": self.config.site_id,
            "robot_model": self.config.robot_model,
            "scene": scene_val,
            "control_owner": owner_val,
            "active_trace_id": self.executor.active_trace_id,
            "active_nav_task_id": nav_task_id,
            "active_nav_task_ids": nav_tasks,
            "stop_in_flight": stop_in_flight,
            "stop_unconfirmed_reason": stop_unconfirmed,
            "pending_audit_logs": pending_logs,
            "metrics": {
                "total_executions": snap.total_executions,
                "successful_executions": snap.successful_executions,
                "sync_skew_samples": snap.sync_skew_samples,
                "sync_skew_p95_ms": snap.sync_skew_p95_ms,
                "worken_active_ms": snap.worken_active_ms,
                "unknown_duration_ms": snap.unknown_duration_ms,
                "fault_count": snap.fault_count,
                "estop_count": snap.estop_count,
                "manual_takeover_count": snap.manual_takeover_count,
                "human_review_pending_count": snap.human_review_pending_count,
            },
        }

    @property
    def scene(self) -> SceneMode:
        with self._lock:
            return self._scene

    @property
    def control_owner(self) -> ControlOwner:
        with self._lock:
            return self._owner

    @property
    def active_nav_task_id(self) -> str | None:
        with self._lock:
            return self._active_nav_tasks[-1] if self._active_nav_tasks else None

    @property
    def active_nav_task_ids(self) -> list[str]:
        with self._lock:
            return list(self._active_nav_tasks)

    def _safe_log(
        self,
        now_ms: int,
        category: str,
        summary: str,
        result: str,
        trace_id: str = "",
        snapshot_ref: str = "",
        human_review_required: bool = False,
        human_annotation: str = "",
        metadata: dict | None = None,
        scene_override: SceneMode | None = None,
    ) -> AuditLogEntry | None:
        """安全停机/自检路径专用日志写入：审计异常绝不中断急停或破坏状态锁定。"""
        try:
            return self._log(
                now_ms=now_ms,
                category=category,
                summary=summary,
                result=result,
                trace_id=trace_id,
                snapshot_ref=snapshot_ref,
                human_review_required=human_review_required,
                human_annotation=human_annotation,
                metadata=metadata,
                scene_override=scene_override,
            )
        except Exception:
            return None

    def _log(
        self,
        now_ms: int,
        category: str,
        summary: str,
        result: str,
        trace_id: str = "",
        snapshot_ref: str = "",
        human_review_required: bool = False,
        human_annotation: str = "",
        metadata: dict | None = None,
        scene_override: SceneMode | None = None,
    ) -> AuditLogEntry:
        with self._lock:
            log_scene = scene_override if scene_override is not None else self._scene
        entry = AuditLogEntry(
            event_id=f"evt_{uuid.uuid4().hex[:12]}",
            timestamp_ms=now_ms,
            site_id=self.config.site_id,
            scene=log_scene,
            category=category,
            summary=summary,
            result=result,
            trace_id=trace_id,
            snapshot_ref=snapshot_ref,
            human_review_required=human_review_required,
            human_annotation=human_annotation,
            metadata=metadata or {},
        )
        self._audit.append_event(entry)
        if human_review_required:
            self.metrics.record_human_review_item()
        return entry

    def _assert_auto_ready_locked(self) -> None:
        if self._scene == SceneMode.ESTOP:
            raise RuntimeError("系统处于急停锁定状态，须先清除异常并经人工确认后恢复")
        if self._owner == ControlOwner.HUMAN or self._scene == SceneMode.MANUAL_OVERRIDE:
            raise RuntimeError("当前控制权由人工接管，自动任务已暂停")
        if self._scene == SceneMode.FAULT:
            raise RuntimeError("系统处于故障停机状态，须人工确认恢复")
        if self._stop_in_flight > 0:
            raise RuntimeError("停机指令仍在执行中，禁止下发新的自动任务")
        if self._stop_unconfirmed_reason:
            raise RuntimeError(
                f"上次停机未完全确认（{self._stop_unconfirmed_reason}），须重新确认停机清除后方可继续"
            )

    def _assert_auto_ready(self) -> None:
        with self._lock:
            self._assert_auto_ready_locked()

    def _assert_not_preempted_locked(self, expected_epoch: int) -> None:
        """在慢外部 IO 返回后严格核对控制版本，防止急停、接管或快恢复后旧请求继续改写状态。"""
        self._assert_auto_ready_locked()
        if self._state_epoch != expected_epoch:
            raise RuntimeError("执行期间发生控制状态切换（急停/接管/停止/恢复），当前旧请求已中止")

    def _is_preempted(self, expected_epoch: int) -> bool:
        with self._lock:
            return (
                self._state_epoch != expected_epoch
                or self._stop_in_flight > 0
                or bool(self._stop_unconfirmed_reason)
                or self._scene in (SceneMode.ESTOP, SceneMode.MANUAL_OVERRIDE, SceneMode.FAULT)
                or self._owner == ControlOwner.HUMAN
            )

    @staticmethod
    def _stop_info_confirmed(stop_info: dict[str, bool]) -> bool:
        """严格校验停机通道字典：非空且所有通道回执均为字面布尔 True。"""
        return bool(stop_info) and all(v is True for v in stop_info.values())

    def _settle_stop_locked(
        self,
        *,
        channels_ok: bool | None = None,
        remaining_nav: list[str],
        sw_ok: bool | None = None,
        clear_unknown_nav: bool = False,
        escalate_to_fault: bool = False,
    ) -> None:
        """按分维度未确认状态结算停止确认态（P0 #1 + P1-02 + #32 分通道保留 + 缺号导航未核清锁定）。"""
        if sw_ok is not None:
            self._unconfirmed_sw_estop = not sw_ok
            if sw_ok:
                # 整机软件急停已确认成功，可清除缺号导航未知运行锁定
                self._unconfirmed_unknown_nav = False
        if clear_unknown_nav:
            self._unconfirmed_unknown_nav = False
        if channels_ok is not None:
            self._unconfirmed_channels = not channels_ok
        if remaining_nav:
            self._unconfirmed_nav_tasks.update(remaining_nav)
        else:
            # 仅移除已经不在活跃列表中的历史未确认导航 ID
            active_set = set(self._active_nav_tasks)
            self._unconfirmed_nav_tasks.intersection_update(active_set)

        reasons: list[str] = []
        if self._unconfirmed_sw_estop:
            reasons.append("软件急停未确认")
        if self._unconfirmed_channels:
            reasons.append("停音或动作复位未确认")
        if self._unconfirmed_unknown_nav:
            reasons.append("导航已受理但缺少 task_id，旧任务状态未核清")
        if self._unconfirmed_nav_tasks:
            ordered_nav = sorted(self._unconfirmed_nav_tasks)
            reasons.append(f"导航任务未确认取消:{','.join(ordered_nav)}")

        self._stop_unconfirmed_reason = "；".join(reasons)
        if not reasons:
            return
        if escalate_to_fault and self._scene not in (SceneMode.ESTOP, SceneMode.MANUAL_OVERRIDE):
            self._scene = SceneMode.FAULT
            self._state_epoch += 1

    def _handle_preempted_late_stop(self, expected_epoch: int) -> None:
        """迟到回执补停统一入口：登记在途并在锁外停机，按严格布尔回执结算未确认态。"""
        with self._lock:
            self._stop_in_flight += 1
        channels_ok = False
        try:
            stop_info = self.executor.stop_immediately()
            channels_ok = self._stop_info_confirmed(stop_info)
        finally:
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                if not channels_ok:
                    self._settle_stop_locked(
                        channels_ok=False,
                        remaining_nav=[],
                        sw_ok=None,
                        escalate_to_fault=True,
                    )
        with self._lock:
            self._assert_not_preempted_locked(expected_epoch)

    def acknowledge_unknown_nav_cleared(self, operator_id: str, note: str, now_ms: int) -> None:
        """现场人工核实缺号导航任务已停止后显式清除未知导航锁，便于后续 confirm_recovery。"""
        if not operator_id.strip():
            raise ValueError("核清未知导航状态必须提供授权操作员编号")
        with self._lock:
            self._settle_stop_locked(
                channels_ok=None,
                remaining_nav=list(self._unconfirmed_nav_tasks),
                sw_ok=None,
                clear_unknown_nav=True,
                escalate_to_fault=False,
            )
            scene_now = self._scene
        self._safe_log(
            now_ms=now_ms,
            category="unknown_nav_cleared",
            summary=f"人工核清缺号导航状态：{note}",
            result="CLEARED",
            human_annotation=f"操作员 {operator_id} 现场确认未知导航任务已停止",
            scene_override=scene_now,
        )

    def _assert_audit_writable(self) -> None:
        """需审计留痕的业务动作前校验审计存储可写（S01）；绝不在急停/停机路径调用。"""
        try:
            ok = bool(self._audit.health_check())
        except Exception as exc:
            raise RuntimeError(f"本地审计存储健康检查异常，禁止执行须留痕业务操作：{exc}") from exc
        if not ok:
            raise RuntimeError("本地审计存储不可写，禁止执行须留痕业务操作")

    def _inspect_safety_state(
        self,
    ) -> tuple[bool, bool, str, str, tuple[str, ...], bool]:
        """统一核验安全通道健康、底层急停与 HDS 致命告警（A02 + P0 #3 + #31）。

        返回 (estop_clear, alerts_clear, reason, risk_kind, alert_signature, need_software_estop)。
        risk_kind 取值："clear" | "safety_unavailable" | "hardware_estop" | "h1_fatal"。
        """
        health_fn = getattr(self._safety, "health_check", None)
        if callable(health_fn):
            try:
                safety_healthy = bool(health_fn())
            except Exception as exc:
                return (
                    False,
                    False,
                    f"安全监控通道健康检查异常：{exc}",
                    "safety_unavailable",
                    ("safety_health_error",),
                    True,
                )
            if not safety_healthy:
                return (
                    False,
                    False,
                    "安全监控通道不可用或 HDS 离线（fail-closed）",
                    "safety_unavailable",
                    ("safety_unavailable",),
                    True,
                )

        try:
            estop_state = self._safety.get_emergency_state()
        except Exception as exc:
            return (
                False,
                False,
                f"底层急停状态未知：{exc}",
                "safety_unavailable",
                ("emergency_state_error",),
                True,
            )

        try:
            alerts = self._safety.get_active_alerts()
        except Exception as exc:
            return (
                not estop_state.is_triggered,
                False,
                f"HDS 告警状态未知：{exc}",
                "safety_unavailable",
                ("alerts_error",),
                True,
            )

        h1_alerts = [a for a in alerts if a.level == AlertLevel.H1_FATAL]
        estop_alerts = [a for a in alerts if a.alert_code == "A2000003"]
        monitor_unavailable = estop_state.reason == "Reason_SAFETY_MONITOR_UNAVAILABLE"

        if monitor_unavailable:
            return (
                False,
                False,
                f"底层安全监控不可用（{estop_state.reason}）",
                "safety_unavailable",
                ("Reason_SAFETY_MONITOR_UNAVAILABLE",),
                True,
            )

        if h1_alerts:
            codes = tuple(sorted({a.alert_code for a in h1_alerts + estop_alerts}))
            first = h1_alerts[0]
            return (
                (not estop_state.is_triggered) and (not estop_alerts),
                False,
                f"存在活跃致命告警：{first.alert_code} - {first.description}",
                "h1_fatal",
                codes,
                True,
            )

        if estop_state.is_triggered or estop_alerts:
            if estop_alerts:
                codes = tuple(sorted({a.alert_code for a in estop_alerts}))
                first = estop_alerts[0]
                reason = f"存在活跃急停告警：{first.alert_code} - {first.description}"
            else:
                codes = (estop_state.reason,)
                reason = f"底层急停仍处于触发状态（{estop_state.reason}）"
            return (
                False,
                not estop_alerts,
                reason,
                "hardware_estop",
                codes,
                False,
            )

        return True, True, "", "clear", (), False

    def _evaluate_safety_clear(self) -> tuple[bool, bool, str]:
        """兼容既有 3 元组签名：返回 (estop_clear, alerts_clear, reason)。"""
        estop_clear, alerts_clear, reason, _, _, _ = self._inspect_safety_state()
        return estop_clear, alerts_clear, reason

    def _lock_on_safety_risk(
        self,
        *,
        risk_kind: str,
        reason: str,
        alert_signature: tuple[str, ...],
        need_software_estop: bool,
        now_ms: int,
        operator_id: str = "",
    ) -> bool:
        """#31：确认阻断风险后立即锁定 ESTOP/HUMAN；对同一持续事件重复巡检去重，但新风险或需补发软件急停绝不漏发。"""
        full_sig = (risk_kind, alert_signature)
        with self._lock:
            already_estop = self._scene == SceneMode.ESTOP and self._owner == ControlOwner.HUMAN
            same_risk = already_estop and (self._latched_safety_signature == full_sig)
            need_retry_sw = need_software_estop and (
                (not self._latched_sw_estop_sent) or self._unconfirmed_sw_estop
            )
            has_residual = (
                bool(self._active_nav_tasks)
                or self._unconfirmed_channels
                or (self._active_worken_start_ms is not None)
            )
            if same_risk and not need_retry_sw and not has_residual:
                return True

        self.trigger_estop(
            reason=reason,
            now_ms=now_ms,
            operator_id=operator_id,
            trigger_software=need_software_estop,
            safety_signature=full_sig,
            count_metric=(not already_estop) or (not same_risk),
        )
        return True

    def _cancel_tracked_nav_tasks(self) -> tuple[bool, list[str]]:
        """逐个取消全部已登记活跃导航，仅移除明确返回 True 的任务 ID（A03）。"""
        with self._lock:
            candidates = list(self._active_nav_tasks)
        if not candidates:
            return True, []

        all_cancelled = True
        cancelled_ids: list[str] = []
        remaining: list[str] = []
        for tid in candidates:
            try:
                ok = self._nav.cancel_task(tid) is True
            except Exception:
                ok = False
            if ok:
                cancelled_ids.append(tid)
            else:
                all_cancelled = False
                remaining.append(tid)

        with self._lock:
            # 仅移除本次已确认取消的 ID，保留取消失败的 ID 及并发期间新登记的 ID
            cancelled_set = set(cancelled_ids)
            self._active_nav_tasks = [t for t in self._active_nav_tasks if t not in cancelled_set]
            self._unconfirmed_nav_tasks.difference_update(cancelled_set)
            for tid in remaining:
                if tid not in self._active_nav_tasks:
                    self._active_nav_tasks.append(tid)
                self._unconfirmed_nav_tasks.add(tid)
        return all_cancelled, remaining

    def run_self_check(self, now_ms: int, operator_id: str) -> SelfCheckReport:
        """启动前自检：核验硬件端口、安全告警、感知、可写审计存储与急停状态（P1-01：不得解除运行中故障/急停/接管锁）。"""
        with self._lock:
            if self._scene == SceneMode.ESTOP:
                return SelfCheckReport(
                    passed=False,
                    checks={"estop_clear": False, "recovery_lock_clear": False},
                    details={
                        "estop_clear": "急停未解除",
                        "recovery_lock_clear": "急停锁定状态须经人工 confirm_recovery 确认恢复",
                    },
                )
            if (
                self._scene in (SceneMode.FAULT, SceneMode.MANUAL_OVERRIDE)
                or self._owner == ControlOwner.HUMAN
                or self._stop_in_flight > 0
                or bool(self._stop_unconfirmed_reason)
            ):
                lock_reason = (
                    f"当前处于锁定态（scene={self._scene.value}, owner={self._owner.value}"
                    + (f", unconfirmed={self._stop_unconfirmed_reason}" if self._stop_unconfirmed_reason else "")
                    + "），复跑自检不得解除锁定，须由执勤人员调用 confirm_recovery 确认恢复"
                )
                locked_scene = self._scene
                report = SelfCheckReport(
                    passed=False,
                    checks={"recovery_lock_clear": False},
                    details={"recovery_lock_clear": lock_reason},
                )
            else:
                locked_scene = None
                self._scene = SceneMode.SELF_CHECK
                epoch = self._state_epoch

        if locked_scene is not None:
            self._safe_log(
                now_ms=now_ms,
                category="self_check",
                summary="系统自检被锁定态拦截（需人工确认恢复）",
                result="BLOCKED_LOCKED",
                human_review_required=True,
                human_annotation=f"操作员 {operator_id} 触发自检但当前存在未解除锁定",
                metadata={"checks": report.checks},
                scene_override=locked_scene,
            )
            return report

        def _safe_health(fn) -> bool:
            try:
                return bool(fn())
            except Exception:
                return False

        estop_clear, alerts_clear, safety_reason = self._evaluate_safety_clear()
        checks = {
            "compliance": True,
            "estop_clear": estop_clear,
            "safety_alerts_clear": alerts_clear,
            "motion": _safe_health(self._motion.health_check),
            "audio": _safe_health(self._audio.health_check),
            "nav": _safe_health(self._nav.health_check),
            "audit_log": _safe_health(self._audit.health_check),
            "perception": _safe_health(self._perception.health_check) if self._perception else True,
        }
        if self._offline_speech is not None:
            checks["offline_speech"] = _safe_health(self._offline_speech.health_check)
        details = {k: ("OK" if v else "FAILED") for k, v in checks.items()}
        if safety_reason:
            if not estop_clear:
                details["estop_clear"] = safety_reason
            if not alerts_clear:
                details["safety_alerts_clear"] = safety_reason
        passed = all(checks.values())
        with self._lock:
            if self._state_epoch != epoch or self._scene == SceneMode.ESTOP:
                checks["estop_clear"] = False
                details["estop_clear"] = "自检期间触发急停或状态变更"
                passed = False
            else:
                self._scene = SceneMode.IDLE if passed else SceneMode.FAULT
                if not passed:
                    self._state_epoch += 1
            scene_after = self._scene
        self._safe_log(
            now_ms=now_ms,
            category="self_check",
            summary="系统启动自检",
            result="PASS" if passed else "FAIL",
            human_review_required=not passed,
            human_annotation=f"操作员 {operator_id} 触发启动自检",
            metadata={"checks": checks},
            scene_override=scene_after,
        )
        return SelfCheckReport(passed=passed, checks=checks, details=details)

    def start_scene(self, target_scene: SceneMode, operator_id: str, now_ms: int) -> SceneMode:
        """由授权工作人员下发进入指定业务场景。"""
        with self._lock:
            self._assert_auto_ready_locked()
            if target_scene in (SceneMode.ESTOP, SceneMode.FAULT, SceneMode.MANUAL_OVERRIDE):
                raise ValueError("请通过专用安全/接管接口进入安全状态")
            epoch = self._state_epoch
        self._assert_audit_writable()
        with self._lock:
            self._assert_not_preempted_locked(epoch)
            if target_scene != SceneMode.TRAFFIC_PUBLICITY:
                self._active_publicity_phase = None
            self._scene = target_scene
            scene_after = self._scene
        self._log(
            now_ms=now_ms,
            category="scene_switch",
            summary=f"进入场景 {target_scene.value}",
            result="SUCCESS",
            human_annotation=f"操作员 {operator_id} 下发任务",
            scene_override=scene_after,
        )
        return scene_after

    def _pop_active_worken_locked(self) -> tuple[int, int, bool, int] | None:
        """原子取出当前在途宣传动作的确认启动时间戳、计划时长、启动未知标志与发起时刻，避免并发停机重复扣减。"""
        start_ms = self._active_worken_start_ms
        planned_ms = self._active_worken_planned_ms
        start_unknown = self._active_worken_start_unknown
        call_ms = self._active_worken_call_ms
        self._active_worken_call_ms = None
        self._active_worken_start_ms = None
        self._active_worken_planned_ms = 0
        self._active_worken_start_unknown = False
        if start_ms is None or planned_ms <= 0:
            return None
        return (start_ms, planned_ms, start_unknown, start_ms if call_ms is None else call_ms)

    def _finalize_worken_settlement(
        self,
        active_worken: tuple[int, int, bool, int] | None,
        now_ms: int,
        *,
        stop_confirmed: bool,
    ) -> None:
        """S02：按可确认的实际执行区间扣回提前中止或被替换的计划时长；无法确认区间时转入 unknown_duration_ms。"""
        if active_worken is None:
            return
        start_ms, planned_ms, start_unknown, _call_ms = active_worken
        if start_unknown:
            self.metrics.adjust_worken_duration(deduct_ms=planned_ms, unknown_ms=planned_ms)
            return
        elapsed_ms = int(now_ms) - int(start_ms)
        if elapsed_ms < 0:
            self.metrics.adjust_worken_duration(deduct_ms=planned_ms, unknown_ms=planned_ms)
            return
        if elapsed_ms >= planned_ms:
            return
        if stop_confirmed:
            self.metrics.adjust_worken_duration(deduct_ms=planned_ms - elapsed_ms, unknown_ms=0)
        else:
            self.metrics.adjust_worken_duration(deduct_ms=planned_ms, unknown_ms=planned_ms)

    def _resolve_worken_start(self, call_now_ms: int, receipt: SyncExecutionReceipt) -> tuple[int, bool]:
        """S02：在同一时基下确定动作实际启动时点，避免将受理等待耗时计入有效作业时长。"""
        if self._clock_ms_fn is not None:
            try:
                confirmed_ms = int(self._clock_ms_fn())
            except Exception:
                return int(call_now_ms), True
            if confirmed_ms < int(call_now_ms):
                return int(call_now_ms), True
            return confirmed_ms, False
        if receipt.clock_backwards:
            return int(call_now_ms), True
        delay_ms = int(round(max(0.0, float(receipt.dispatch_delay_ms))))
        return int(call_now_ms) + delay_ms, False

    def _settle_replaced_worken_locked(self, now_ms: int, receipt: SyncExecutionReceipt) -> None:
        """S02 / #35：按同一时基可确认的实际接替时点一次性结算旧宣传；边界未知时转入 unknown_duration_ms。"""
        replaced_worken = self._pop_active_worken_locked()
        if replaced_worken is None:
            return
        prev_start_ms, prev_planned_ms, prev_unknown, prev_call_ms = replaced_worken
        effective_start_ms, start_unknown = self._resolve_worken_start(now_ms, receipt)
        if start_unknown or int(now_ms) < int(prev_call_ms):
            already_finished = (
                (not prev_unknown)
                and (int(now_ms) - int(prev_start_ms) >= int(prev_planned_ms))
            )
            if not already_finished:
                self._finalize_worken_settlement(
                    replaced_worken,
                    int(now_ms),
                    stop_confirmed=False,
                )
        else:
            # 调用时钟正向推进且无时钟回拨时，若前次模拟受理偏斜略大于本轮偏移，则按 0ms 有效执行扣回计划时长
            settle_ms = max(int(prev_start_ms), int(effective_start_ms))
            self._finalize_worken_settlement(
                replaced_worken,
                settle_ms,
                stop_confirmed=True,
            )

    def _run_publicity_cleanup(
        self,
        *,
        epoch: int,
        now_ms: int,
        success_scene: SceneMode,
        category: str,
        failure_summary: str,
        human_annotation: str = "",
        already_registered: bool = False,
        active_worken: tuple[int, int, bool, int] | None = None,
    ) -> tuple[dict[str, bool], bool, SceneMode, bool]:
        """#30：宣传清理统一停机临界区，原子登记 stop_in_flight，锁外停机，回锁识别外部抢占并保留迟到失败。

        返回 (stop_info, channels_ok, scene_after, preempted)。
        若被外部抢占且停机失败，先在锁外补写本次 STOP_INCOMPLETE 人工复核审计，保护急停/接管优先级。
        """
        if not already_registered:
            with self._lock:
                self._assert_not_preempted_locked(epoch)
                self._stop_in_flight += 1
                active_worken = self._pop_active_worken_locked()
                self._active_publicity_phase = None

        stop_info: dict[str, bool] = {}
        channels_ok = False
        cleanup_exc: BaseException | None = None
        try:
            stop_info = self.executor.stop_immediately()
            channels_ok = self._stop_info_confirmed(stop_info)
        except BaseException as exc:
            cleanup_exc = exc
            channels_ok = False
        finally:
            self._finalize_worken_settlement(
                active_worken,
                now_ms,
                stop_confirmed=channels_ok,
            )
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                preempted = (
                    self._state_epoch != epoch
                    or self._scene in (SceneMode.ESTOP, SceneMode.MANUAL_OVERRIDE)
                    or self._owner == ControlOwner.HUMAN
                )
                if not channels_ok:
                    # 无论是否被抢占，迟到失败均须保留未确认通道原因；ESTOP/MANUAL_OVERRIDE 绝不降级。
                    self._settle_stop_locked(
                        channels_ok=False,
                        remaining_nav=[],
                        sw_ok=None,
                        escalate_to_fault=True,
                    )
                elif not preempted:
                    self._scene = success_scene
                    self._state_epoch += 1
                scene_after = self._scene

        if cleanup_exc is not None:
            self._safe_log(
                now_ms=now_ms,
                category=category,
                summary=f"{failure_summary}（停机调用异常：{type(cleanup_exc).__name__}）",
                result="STOP_INCOMPLETE",
                human_review_required=True,
                human_annotation=human_annotation,
                metadata={**stop_info, "stop_unconfirmed_reason": self._stop_unconfirmed_reason},
                scene_override=scene_after,
            )
            raise cleanup_exc

        if preempted:
            if not channels_ok:
                self._safe_log(
                    now_ms=now_ms,
                    category=category,
                    summary=failure_summary,
                    result="STOP_INCOMPLETE",
                    human_review_required=True,
                    human_annotation=human_annotation,
                    metadata={**stop_info, "stop_unconfirmed_reason": self._stop_unconfirmed_reason},
                    scene_override=scene_after,
                )
            with self._lock:
                self._assert_not_preempted_locked(epoch)
            raise RuntimeError("宣传清理期间发生控制状态切换，当前旧请求已中止")

        return stop_info, channels_ok, scene_after, False

    def stop_current_execution(self, operator_id: str, now_ms: int, reason: str = "手动停止") -> None:
        """随时停止当前动作、语音与活跃导航（A01 + P0 #1：停止未确认时锁定 FAULT 禁止放行新任务）。"""
        with self._lock:
            self._state_epoch += 1
            self._stop_in_flight += 1
            self._active_publicity_phase = None
            active_worken = self._pop_active_worken_locked()
            has_nav = bool(self._active_nav_tasks)
            if self._scene not in (SceneMode.ESTOP, SceneMode.MANUAL_OVERRIDE, SceneMode.FAULT):
                self._scene = SceneMode.PAUSED

        stop_info: dict[str, bool] = {}
        nav_all_cancelled = False
        remaining_nav: list[str] = []
        try:
            stop_info = self.executor.stop_immediately()
            nav_all_cancelled, remaining_nav = self._cancel_tracked_nav_tasks()
        finally:
            motion_audio_ok = self._stop_info_confirmed(stop_info)
            channels_ok = motion_audio_ok and (nav_all_cancelled if has_nav else True)
            self._finalize_worken_settlement(active_worken, now_ms, stop_confirmed=motion_audio_ok)
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                self._settle_stop_locked(
                    channels_ok=motion_audio_ok,
                    remaining_nav=remaining_nav,
                    sw_ok=None,
                    escalate_to_fault=True,
                )
                stop_confirmed = channels_ok and (not self._stop_unconfirmed_reason)
                scene_after = self._scene

        nav_cancelled = nav_all_cancelled if has_nav else False
        self._safe_log(
            now_ms=now_ms,
            category="manual_stop",
            summary=reason,
            result="STOPPED" if stop_confirmed else "STOP_INCOMPLETE",
            human_review_required=not stop_confirmed,
            human_annotation=f"操作员 {operator_id} 执行随时停止",
            metadata={
                **stop_info,
                "nav_cancelled": nav_cancelled,
                "remaining_nav_tasks": remaining_nav,
                "stop_unconfirmed_reason": self._stop_unconfirmed_reason,
            },
            scene_override=scene_after,
        )

    def handle_traffic_publicity_step(
        self,
        now_ms: int,
        command: AuthorizedCommand | None = None,
    ) -> ArbitrationDecision:
        """隔离区标准动作与文明劝导仲裁（灯态新鲜度校验 + 指令冲突检测 + 失败回执结算）。"""
        with self._lock:
            self._assert_auto_ready_locked()
            epoch = self._state_epoch
        self._assert_audit_writable()
        with self._lock:
            self._assert_not_preempted_locked(epoch)

        # 1. 校验人工指令合法性
        if command is not None:
            try:
                verify_authorized_command(command)
            except ComplianceViolationError as exc:
                stop_info, channels_ok, scene_after, _ = self._run_publicity_cleanup(
                    epoch=epoch,
                    now_ms=now_ms,
                    success_scene=SceneMode.PAUSED,
                    category="command_rejected",
                    failure_summary=f"{exc}（停机通道未确认）",
                )
                self._safe_log(
                    now_ms=now_ms,
                    category="command_rejected",
                    summary=str(exc) if channels_ok else f"{exc}（停机通道未确认）",
                    result="BLOCKED" if channels_ok else "STOP_INCOMPLETE",
                    human_review_required=True,
                    metadata={**stop_info},
                    scene_override=scene_after,
                )
                return ArbitrationDecision(False, str(exc), scene_after)

        # 2. 锁外读取并校验测试灯态新鲜度
        lamp = self._signal.get_latest_lamp_state()
        if not lamp.is_fresh(now_ms, self.config.signal_ttl_sec):
            reason_base = f"测试信号灯态失效或超时（phase={lamp.phase.value}, age_ms={now_ms - lamp.timestamp_ms}）"
            stop_info, channels_ok, scene_after, _ = self._run_publicity_cleanup(
                epoch=epoch,
                now_ms=now_ms,
                success_scene=SceneMode.FAULT,
                category="signal_stale",
                failure_summary=f"{reason_base}（停机通道未确认）",
            )
            self.metrics.record_fault()
            reason = reason_base if channels_ok else f"{reason_base}（停机通道未确认）"
            self._safe_log(
                now_ms=now_ms,
                category="signal_stale",
                summary=reason,
                result="STOPPED_AND_REPORTED" if channels_ok else "STOP_INCOMPLETE",
                human_review_required=True,
                metadata={**stop_info},
                scene_override=scene_after,
            )
            return ArbitrationDecision(False, reason, scene_after)

        # 3. 仲裁灯态与人工指令是否冲突
        if (
            command is not None
            and command.target_phase is not None
            and command.target_phase != LampPhase.ANY
            and command.target_phase != lamp.phase
        ):
            conflict_prefix = f"灯态与人工指令冲突：测试灯态={lamp.phase.value}，指令目标={command.target_phase.value}，"
            stop_info, channels_ok, scene_after, _ = self._run_publicity_cleanup(
                epoch=epoch,
                now_ms=now_ms,
                success_scene=SceneMode.PAUSED,
                category="command_conflict",
                failure_summary=f"{conflict_prefix}停机通道未确认，已锁定故障待核验",
                human_annotation=f"指令来源：{command.operator_id}",
            )
            reason = conflict_prefix + (
                "已停止错误引导" if channels_ok else "停机通道未确认，已锁定故障待核验"
            )
            self._safe_log(
                now_ms=now_ms,
                category="command_conflict",
                summary=reason,
                result="STOPPED_AND_REPORTED" if channels_ok else "STOP_INCOMPLETE",
                human_review_required=True,
                human_annotation=f"指令来源：{command.operator_id}",
                metadata={**stop_info},
                scene_override=scene_after,
            )
            return ArbitrationDecision(False, reason, scene_after)

        # 4. 匹配交警审核通过的动作话术单元；不匹配时须撤销与当前灯相不符的旧活动动作（A08）
        unit = self._resolve_action_unit(lamp.phase, command.action_id if command else None)
        if unit is None:
            stopped_old = False
            channels_ok = True
            stop_info = {}
            active_worken = None
            with self._lock:
                self._assert_not_preempted_locked(epoch)
                has_active_work = bool(
                    self.executor.active_trace_id
                    or self.executor.active_motion_id
                    or (self._active_publicity_phase is not None and self._active_publicity_phase != lamp.phase)
                )
                if has_active_work:
                    self._stop_in_flight += 1
                    active_worken = self._pop_active_worken_locked()
                    self._active_publicity_phase = None
                else:
                    scene_after = self._scene
            if has_active_work:
                stopped_old = True
                stop_info, channels_ok, scene_after, _ = self._run_publicity_cleanup(
                    epoch=epoch,
                    now_ms=now_ms,
                    success_scene=SceneMode.PAUSED,
                    category="action_missing",
                    failure_summary=f"未找到与灯态 {lamp.phase.value} 匹配的审核动作单元，但原活动动作停机未确认",
                    already_registered=True,
                    active_worken=active_worken,
                )
            reason = f"未找到与灯态 {lamp.phase.value} 匹配的审核动作单元"
            if stopped_old:
                reason += "，已停止原活动动作避免误引导" if channels_ok else "，但原活动动作停机未确认"
            result_code = (
                "STOP_INCOMPLETE"
                if (stopped_old and not channels_ok)
                else ("STOPPED_AND_SKIPPED" if stopped_old else "SKIPPED")
            )
            self._log(
                now_ms=now_ms,
                category="action_missing",
                summary=reason,
                result=result_code,
                human_review_required=True,
                metadata={**stop_info} if stop_info else {},
                scene_override=scene_after,
            )
            return ArbitrationDecision(False, reason, scene_after)

        with self._lock:
            self._assert_not_preempted_locked(epoch)
            prev_publicity_phase = self._active_publicity_phase
            self._scene = SceneMode.TRAFFIC_PUBLICITY

        network_online = self.config.network_mode == "online_lan"
        with self.executor.cancel_scope(lambda: self._is_preempted(epoch)):
            receipt = self.executor.execute_unit(unit, network_online=network_online)

        preempted = False
        need_phase_switch_cleanup = False
        phase_switch_worken: tuple[int, int, bool, int] | None = None
        with self._lock:
            if self._state_epoch != epoch:
                preempted = True
            else:
                both_ok = receipt.motion_accepted and receipt.audio_accepted
                any_accepted = receipt.motion_accepted or receipt.audio_accepted
                is_phase_switch = (
                    prev_publicity_phase is not None and prev_publicity_phase != lamp.phase
                )
                if both_ok:
                    # S02：按同一时基可确认的实际接替时点结算上一笔在途旧任务；
                    # 若接替边界因时钟异常不确定，且旧任务在请求前尚未自然结束，则转入 unknown_duration_ms，不默认为已知时长。
                    effective_start_ms, start_unknown = self._resolve_worken_start(now_ms, receipt)
                    replaced_worken = self._pop_active_worken_locked()
                    if replaced_worken is not None:
                        prev_start_ms, prev_planned_ms, prev_unknown, prev_call_ms = replaced_worken
                        if start_unknown or int(now_ms) < int(prev_call_ms):
                            already_finished = (
                                (not prev_unknown)
                                and (int(now_ms) - int(prev_start_ms) >= int(prev_planned_ms))
                            )
                            if not already_finished:
                                self._finalize_worken_settlement(
                                    replaced_worken,
                                    int(now_ms),
                                    stop_confirmed=False,
                                )
                        else:
                            self._finalize_worken_settlement(
                                replaced_worken,
                                max(int(prev_start_ms), int(effective_start_ms)),
                                stop_confirmed=True,
                            )
                    planned_ms = max(0, int(unit.duration_ms))
                    self._active_publicity_phase = lamp.phase
                    if planned_ms > 0 and not start_unknown:
                        self._active_worken_call_ms = int(now_ms)
                        self._active_worken_start_ms = effective_start_ms
                        self._active_worken_planned_ms = planned_ms
                        self._active_worken_start_unknown = False
                        self.metrics.record_execution(
                            success=True,
                            duration_ms=planned_ms,
                            skew_ms=receipt.start_skew_ms,
                        )
                    else:
                        # 启动时点无法在同一时基确认时，绝不把等待时间计入 worken_active_ms，直接单列 unknown_duration_ms
                        self._active_worken_call_ms = None
                        self._active_worken_start_ms = None
                        self._active_worken_planned_ms = 0
                        self._active_worken_start_unknown = False
                        self.metrics.record_execution(
                            success=True,
                            duration_ms=0,
                            skew_ms=receipt.start_skew_ms,
                        )
                        if planned_ms > 0 and start_unknown:
                            self.metrics.adjust_worken_duration(deduct_ms=0, unknown_ms=planned_ms)
                elif is_phase_switch:
                    # 跨相位切换（如绿灯转红灯）且新动作/语音部分或全部被拒：在同一临界区内原子登记在途并取出旧任务
                    need_phase_switch_cleanup = True
                    self._stop_in_flight += 1
                    phase_switch_worken = self._pop_active_worken_locked()
                    self._active_publicity_phase = None
                elif any_accepted:
                    # 同相位部分受理（如动作已下发但音频被拒）已覆盖/打断旧动作：按实际接替/打断时点结算旧任务
                    self._settle_replaced_worken_locked(now_ms, receipt)
                    self._active_publicity_phase = None
                else:
                    # 同相位动作与语音均被拒（REJECTED）：未覆盖底层旧动作，保留原活动记录供后续停机或自然结算
                    if self._active_worken_start_ms is None:
                        self._active_publicity_phase = None
                scene_after = self._scene
        if preempted:
            self._handle_preempted_late_stop(epoch)

        phase_cleanup_info: dict[str, bool] = {}
        phase_cleanup_ok = True
        if need_phase_switch_cleanup:
            phase_cleanup_info, phase_cleanup_ok, scene_after, _ = self._run_publicity_cleanup(
                epoch=epoch,
                now_ms=now_ms,
                success_scene=SceneMode.PAUSED,
                category="traffic_publicity",
                failure_summary=f"跨相位切换执行 {unit.name} 失败，且旧相位残留动作或语音停机未确认",
                human_annotation=(f"人工指令触发：{command.operator_id}" if command else ""),
                already_registered=True,
                active_worken=phase_switch_worken,
            )

        # A04：动作或语音任一被拒不得向调用方报成功；跨相位清理失败时记 STOP_INCOMPLETE 并锁定转人工
        if not both_ok:
            if need_phase_switch_cleanup and not phase_cleanup_ok:
                result_code = "STOP_INCOMPLETE"
                reason = "跨相位切换新指令被拒，且旧相位残留动作或语音停机未确认，已锁定转人工"
            elif receipt.motion_accepted or receipt.audio_accepted:
                result_code = "PARTIAL"
                reason = (
                    "跨相位新指令部分受理失败，已核清旧相位动作与语音"
                    if need_phase_switch_cleanup
                    else "动作或语音部分受理失败"
                )
            else:
                result_code = "REJECTED"
                reason = (
                    "跨相位新指令均被拒绝，已核清旧相位动作与语音"
                    if need_phase_switch_cleanup
                    else "动作与语音均被底层拒绝"
                )
            self.metrics.record_execution(
                success=False,
                duration_ms=0,
                skew_ms=receipt.start_skew_ms,
            )
            self._log(
                now_ms=now_ms,
                category="traffic_publicity",
                summary=f"隔离区执行 {unit.name} 失败（灯态 {lamp.phase.value}，{result_code}）",
                result=result_code,
                trace_id=receipt.trace_id,
                human_review_required=True,
                human_annotation=(f"人工指令触发：{command.operator_id}" if command else ""),
                metadata={
                    "action_id": unit.action_id,
                    "audio_mode": receipt.audio_mode,
                    "motion_accepted": receipt.motion_accepted,
                    "audio_accepted": receipt.audio_accepted,
                    "start_skew_ms": receipt.start_skew_ms,
                    **({"phase_switch_cleanup": phase_cleanup_info, "phase_switch_cleanup_ok": phase_cleanup_ok} if need_phase_switch_cleanup else {}),
                },
                scene_override=scene_after,
            )
            return ArbitrationDecision(False, reason, scene_after, receipt=receipt)

        self._log(
            now_ms=now_ms,
            category="traffic_publicity",
            summary=f"隔离区同步执行 {unit.name}（灯态 {lamp.phase.value}）",
            result="EXECUTED",
            trace_id=receipt.trace_id,
            human_annotation=(f"人工指令触发：{command.operator_id}" if command else ""),
            metadata={
                "action_id": unit.action_id,
                "audio_mode": receipt.audio_mode,
                "start_skew_ms": receipt.start_skew_ms,
            },
            scene_override=scene_after,
        )
        return ArbitrationDecision(True, "同步执行成功", scene_after, receipt=receipt)

    def _resolve_action_unit(
        self, lamp_phase: LampPhase, requested_action_id: str | None
    ) -> ApprovedActionUnit | None:
        if requested_action_id:
            unit = self._actions.get(requested_action_id)
            if unit and (unit.lamp_phase in (LampPhase.ANY, lamp_phase)):
                return unit
            return None
        for unit in self._actions.values():
            if unit.lamp_phase == lamp_phase:
                return unit
        return None

    def _resolve_hall_offline_audio(self, res: HallQueryResult) -> str:
        """按方案 A1 解析大厅问答 HDU 本地离线音频文件名（#33 统一最终来源与本站授权）。"""
        if self._offline_speech is not None:
            try:
                resolved = self._offline_speech.resolve_hall_answer_audio(res)
                if isinstance(resolved, str) and resolved.strip():
                    return resolved.strip()
            except Exception:
                return ""
            return ""

        if res.needs_human_review:
            return self.config.hall_fallback_audio_file.strip()

        ids = res.matched_doc_ids
        selected = (res.selected_doc_id or "").strip()
        if selected:
            if ids and selected not in ids:
                return ""
            source_doc = selected
        elif len(ids) == 1:
            source_doc = ids[0].strip()
        else:
            return ""

        if not source_doc:
            return ""
        mapped = self.config.hall_doc_audio_map.get(source_doc, "").strip()
        explicit = (res.offline_audio_file or "").strip()
        if mapped and explicit and mapped != explicit:
            return ""
        return mapped or explicit

    def handle_hall_query(self, req: HallQueryRequest) -> HallQueryResult:
        """车管大厅窗口业务辅助办理（WH-B1）：仅依据审核知识库答复，越界必转人工。"""
        with self._lock:
            self._assert_auto_ready_locked()
            if self._hall_kb is None:
                raise RuntimeError("未注入 HallKnowledgePort（由汪佩琦 src/hall_service/ 实现）")
            hall_kb = self._hall_kb
            epoch = self._state_epoch
        self._assert_audit_writable()
        with self._lock:
            self._assert_not_preempted_locked(epoch)

        # 慢检索/BGE 推理放在锁外，确保急停零阻塞
        res = hall_kb.query_approved_kb(req, threshold=self.config.fallback_threshold)
        if res.needs_human_review or res.confidence < self.config.fallback_threshold:
            fallback_text = "该事项涉及人工审核或超出当前审核知识库范围，请前往咨询台由工作人员为您办理确认。"
            # 转人工只允许使用本站统一兜底音频，绝不采信文档结果自带的业务音频
            fallback_audio = self.config.hall_fallback_audio_file.strip()
            res = HallQueryResult(
                answer_text=fallback_text,
                confidence=res.confidence,
                matched_doc_ids=res.matched_doc_ids,
                selected_doc_id="",
                checklist_items=res.checklist_items,
                needs_human_review=True,
                fallback_reason=res.fallback_reason or "置信度低于阈值或涉及人工审核边界",
                offline_audio_file=fallback_audio,
            )

        offline_file = "" if self.config.hall_audio_muted else self._resolve_hall_offline_audio(res)

        with self._lock:
            self._assert_not_preempted_locked(epoch)
            self._active_publicity_phase = None
            self._scene = SceneMode.HALL_SERVICE

        if self.config.hall_audio_muted:
            ok, trace_id, audio_mode = True, "", "muted_display_only"
        else:
            with self.executor.cancel_scope(lambda: self._is_preempted(epoch)):
                ok, trace_id, audio_mode = self.executor.speak_only(
                    text=res.answer_text,
                    offline_file=offline_file,
                    network_online=(self.config.network_mode == "online_lan"),
                    trace_prefix="hall_qa",
                )
        preempted = False
        with self._lock:
            if self._state_epoch != epoch:
                preempted = True
            else:
                scene_after = self._scene
        if preempted:
            self._handle_preempted_late_stop(epoch)

        if res.needs_human_review:
            hall_result = "FALLBACK_HUMAN"
        elif ok:
            hall_result = "ANSWERED"
        elif audio_mode == "text_too_long":
            hall_result = "AUDIO_TOO_LONG"
        elif audio_mode == "unconfirmed":
            hall_result = "UNCONFIRMED"
        else:
            hall_result = "AUDIO_FAIL"
        hall_meta: dict[str, object] = {
            "confidence": res.confidence,
            "audio_mode": audio_mode,
            "docs": res.matched_doc_ids,
            "muted": self.config.hall_audio_muted,
        }
        if offline_file:
            hall_meta["offline_file"] = offline_file
        self._log(
            now_ms=req.timestamp_ms,
            category="hall_query",
            summary=f"大厅咨询：{req.query_text[:60]}",
            result=hall_result,
            trace_id=trace_id,
            human_review_required=(res.needs_human_review or hall_result in ("AUDIO_TOO_LONG", "UNCONFIRMED")),
            metadata=hall_meta,
            scene_override=scene_after,
        )
        return res

    def handle_queue_call(
        self, now_ms: int, manual_call: QueueCallRecord | None = None
    ) -> QueueCallRecord | None:
        """车管所双源叫号服务（WH-B2）：支持授权接口或工作人员后台录入，并与队列服务统一结算。"""
        with self._lock:
            self._assert_auto_ready_locked()
            epoch = self._state_epoch
            queue_port = self._queue
            if manual_call is None and queue_port is None:
                raise RuntimeError("未注入 QueueCallPort（由汪佩琦 src/hall_service/ 实现）")
        self._assert_audit_writable()
        with self._lock:
            self._assert_not_preempted_locked(epoch)

        track_fn = getattr(queue_port, "track_attempt", None) if queue_port is not None else None
        claim_manual_fn = getattr(queue_port, "claim_manual_call", None) if queue_port is not None else None
        finish_fn = getattr(queue_port, "finish_attempt", None) if queue_port is not None else None
        # 仅当队列服务实现了支持嵌套的统一结算协议（含 claim_manual_call）时启用内层 track_attempt
        use_tracking = callable(track_fn) and callable(claim_manual_fn) and callable(finish_fn)
        ctx = track_fn() if use_tracking else nullcontext(None)

        with ctx as attempt:
            if use_tracking and attempt is not None:
                with self._lock:
                    aid = id(attempt)
                    existing_ref = self._dispatched_queue_attempts.get(aid)
                    already_dispatched = existing_ref is not None and existing_ref() is attempt
                    if getattr(attempt, "settled_retry_reason", None) is not None or already_dispatched:
                        raise RuntimeError("同一次叫号认领作用域内禁止重复派发播报（P1-07）")

            already_claimed = (
                use_tracking
                and attempt is not None
                and getattr(attempt, "record", None) is not None
            )
            if manual_call is not None:
                if already_claimed:
                    claimed = attempt.record
                    if (
                        claimed.ticket_no != manual_call.ticket_no
                        or claimed.window_id != manual_call.window_id
                    ):
                        raise ValueError(
                            f"直传票据 {manual_call.ticket_no}/{manual_call.window_id} "
                            f"与当前已认领票据 {claimed.ticket_no}/{claimed.window_id} 不一致，拒绝串票（P1-07）"
                        )
                    record = claimed
                elif use_tracking and callable(claim_manual_fn):
                    record = claim_manual_fn(manual_call)
                else:
                    record = manual_call
            else:
                # 外部叫号 HTTP 拉取放在锁外，避免阻塞急停
                assert queue_port is not None
                record = queue_port.fetch_next_call()
            if record is None:
                return None

            win = self._windows.get(record.window_id)
            hint = win.direction_hint if win else f"请前往 {record.window_id} 号窗口等候办理"
            win_label = win.label if win else f"{record.window_id}号窗口"
            speech = f"请 {record.ticket_no} 号办理人前往 {win_label}，{hint}。"

            # 离线叫号单文件制备（B2 字词拼接 / B1 轻量离线 TTS）放在锁外且位于派发登记前：
            # 制备期间若触发急停/接管，下方临界区将直接按 INTERRUPTED 拦截而不下发播报。
            offline_file = ""
            if (not self.config.hall_audio_muted) and self._offline_speech is not None:
                try:
                    prepared = self._offline_speech.prepare_queue_call_audio(
                        record, win_label, hint, speech
                    )
                    if isinstance(prepared, str) and prepared.strip():
                        offline_file = prepared.strip()
                except Exception:
                    offline_file = ""

            try:
                with self._lock:
                    self._assert_not_preempted_locked(epoch)
                    if use_tracking and attempt is not None:
                        aid = id(attempt)
                        existing_ref = self._dispatched_queue_attempts.get(aid)
                        if existing_ref is not None and existing_ref() is attempt:
                            raise RuntimeError("同一次叫号认领作用域内禁止重复派发播报（P1-07）")
                        self._dispatched_queue_attempts[aid] = weakref.ref(
                            attempt,
                            lambda _ref, k=aid: self._dispatched_queue_attempts.pop(k, None),
                        )
                    self._active_publicity_phase = None
                    self._scene = SceneMode.HALL_SERVICE
            except Exception:
                if use_tracking and attempt is not None:
                    finish_fn(attempt, retry_reason="INTERRUPTED")
                raise

            if self.config.hall_audio_muted:
                ok, trace_id, audio_mode = True, "", "muted_display_only"
            else:
                with self.executor.cancel_scope(lambda: self._is_preempted(epoch)):
                    ok, trace_id, audio_mode = self.executor.speak_only(
                        text=speech,
                        offline_file=offline_file,
                        network_online=(self.config.network_mode == "online_lan"),
                        trace_prefix=f"queue_{record.ticket_no}",
                    )
            audio_unconfirmed = (not ok) and (audio_mode == "unconfirmed")
            preempted = False
            try:
                with self._lock:
                    if self._state_epoch != epoch:
                        preempted = True
                    else:
                        scene_after = self._scene
                if preempted:
                    self._handle_preempted_late_stop(epoch)
            except Exception:
                if use_tracking and attempt is not None:
                    # H02 + P1-06：音频端已受理播报（ok=True）或受理不明（unconfirmed）后发生抢占，
                    # 必须按 UNCONFIRMED 结算以便现场经看板人工结案去重，而非按 INTERRUPTED 阻断结案。
                    finish_fn(
                        attempt,
                        retry_reason="UNCONFIRMED" if (ok or audio_unconfirmed) else "INTERRUPTED",
                    )
                raise

            annotation = (
                f"工作人员 {record.operator_id} 后台录入测试叫号"
                if record.source == QueueSource.MANUAL
                else "授权测试叫号接口推送"
            )
            if self.config.hall_audio_muted:
                annotation += "（现场静音避让，仅大屏展示）"
            result_code = "CALLED" if ok else ("UNCONFIRMED" if audio_unconfirmed else "AUDIO_FAIL")
            queue_meta: dict[str, object] = {
                "source": record.source.value,
                "window_id": record.window_id,
                "audio_mode": audio_mode,
                "muted": self.config.hall_audio_muted,
            }
            if offline_file:
                queue_meta["offline_file"] = offline_file
            entry = AuditLogEntry(
                event_id=f"evt_{uuid.uuid4().hex[:12]}",
                timestamp_ms=now_ms,
                site_id=self.config.site_id,
                scene=scene_after,
                category="queue_call",
                summary=f"叫号 {record.ticket_no} -> {win_label}",
                result=result_code,
                trace_id=trace_id,
                human_review_required=audio_unconfirmed,
                human_annotation=annotation,
                metadata=queue_meta,
            )
            persisted = bool(self._audit.append_event(entry))
            if use_tracking and attempt is not None and persisted:
                retry_reason = None if ok else ("UNCONFIRMED" if audio_unconfirmed else "AUDIO_FAIL")
                finish_fn(attempt, retry_reason=retry_reason)
            return record

    def handle_vision_events(self, now_ms: int) -> list[VisionEvent]:
        """处理隔离路口违规与巡逻感知事件（去重 + 过期清理 + 合规校验 + 按事件映射播报 + 推人工复核）。"""
        with self._lock:
            self._assert_auto_ready_locked()
            perception = self._perception
            epoch = self._state_epoch
        if perception is None:
            return []
        self._assert_audit_writable()
        with self._lock:
            self._assert_not_preempted_locked(epoch)

        if not perception.health_check():
            self._log(
                now_ms=now_ms,
                category="perception_unavailable",
                summary="摄像头或视觉感知模块不可用，已停发视觉提醒并上报检查",
                result="DEGRADED",
                human_review_required=True,
            )
            return []

        dedup_ms = int(self.config.dedup_window_sec * 1000)
        accepted: list[VisionEvent] = []
        raw_events = perception.poll_events()
        for event in raw_events:
            verify_vision_event_anonymous(event)
            dedup_key = (event.event_type.value, event.zone_id, event.track_id)
            with self._lock:
                self._assert_not_preempted_locked(epoch)
                # 定期淘汰过期去重键并限制缓存上界，防止 8 小时高目标流内存持续增长
                if self._recent_vision_keys:
                    expired = [
                        k for k, ts in self._recent_vision_keys.items()
                        if (now_ms - ts) >= dedup_ms or now_ms < ts
                    ]
                    for k in expired:
                        del self._recent_vision_keys[k]
                prev_ts = self._recent_vision_keys.get(dedup_key)
                if prev_ts is not None and (now_ms - prev_ts) < dedup_ms:
                    continue
                if len(self._recent_vision_keys) >= self._max_vision_dedup_keys:
                    oldest_key = min(self._recent_vision_keys, key=self._recent_vision_keys.__getitem__)
                    del self._recent_vision_keys[oldest_key]
                self._recent_vision_keys[dedup_key] = now_ms
                scene_after = self._scene
            accepted.append(event)

            mapped_action_id = self._vision_action_map.get(event.event_type)
            reminder_unit = self._actions.get(mapped_action_id) if mapped_action_id else None
            trace_id = ""
            audio_triggered = False
            motion_triggered = False
            if reminder_unit is not None:
                with self.executor.cancel_scope(lambda: self._is_preempted(epoch)):
                    receipt = self.executor.execute_unit(
                        reminder_unit,
                        network_online=(self.config.network_mode == "online_lan"),
                    )
                vision_preempted = False
                with self._lock:
                    if self._state_epoch != epoch:
                        vision_preempted = True
                    elif receipt.motion_accepted or receipt.audio_accepted:
                        # #35：视觉提醒已替换底层通道，一次性结算旧宣传工时并清空旧相位，避免后续重复扣减或错误切相清理
                        self._settle_replaced_worken_locked(now_ms, receipt)
                        self._active_publicity_phase = None
                if vision_preempted:
                    self._handle_preempted_late_stop(epoch)
                trace_id = receipt.trace_id
                audio_triggered = receipt.audio_accepted
                motion_triggered = receipt.motion_accepted

            reminder_delivered = audio_triggered or motion_triggered
            if reminder_unit is None:
                summary = f"识别模拟事件 {event.event_type.value}（区域 {event.zone_id}），未配置专属提醒素材仅登记人工复核"
            elif reminder_delivered:
                summary = f"识别模拟事件 {event.event_type.value}（区域 {event.zone_id}）并输出对应安全提醒"
            else:
                summary = f"识别模拟事件 {event.event_type.value}（区域 {event.zone_id}），安全提醒动作与语音均未受理，需人工关注"
            self._log(
                now_ms=now_ms,
                category="vision_event",
                summary=summary,
                result="PENDING_HUMAN_REVIEW",
                trace_id=trace_id,
                snapshot_ref=event.snapshot_ref,
                human_review_required=True,
                metadata={
                    "event_type": event.event_type.value,
                    "zone_id": event.zone_id,
                    "track_id": event.track_id,
                    "confidence": event.confidence,
                    "action_id": reminder_unit.action_id if reminder_unit else "",
                    "audio_triggered": audio_triggered,
                    "motion_triggered": motion_triggered,
                    "reminder_delivered": reminder_delivered,
                },
                scene_override=scene_after,
            )
        return accepted

    def dispatch_patrol_waypoint(
        self, map_id: int, target_id: int, operator_id: str, now_ms: int
    ) -> tuple[bool, str]:
        """下发单段自主巡逻导航目标点（A03/A05 + P0 #2 + P1-04：审计检查后二次核验控制代次，消除接管后仍派发窗口）。"""
        with self._lock:
            self._assert_auto_ready_locked()
            epoch = self._state_epoch
        self._assert_audit_writable()
        # P1-04：慢审计可写性检查返回后、派发导航前二次核验控制代次，确保接管完成后新增派发为 0
        with self._lock:
            self._assert_not_preempted_locked(epoch)

        ok, task_id = self._nav.navigate_to_goal(map_id=map_id, target_id=target_id, task_id=0)
        valid_task_id = isinstance(task_id, str) and bool(task_id.strip())
        normalized_id = task_id.strip() if valid_task_id else ""

        # P0 #2：单临界区原子完成“校验当前控制代次/停机态 + 登记任务”，杜绝未接管孤儿任务空窗
        need_cancel = False
        stale_preempted = False
        with self._lock:
            if (
                self._state_epoch != epoch
                or self._stop_in_flight > 0
                or bool(self._stop_unconfirmed_reason)
                or self._scene in (SceneMode.ESTOP, SceneMode.MANUAL_OVERRIDE, SceneMode.FAULT)
                or self._owner == ControlOwner.HUMAN
            ):
                stale_preempted = True
                need_cancel = bool(ok and normalized_id)
            elif ok and valid_task_id:
                self._active_publicity_phase = None
                self._scene = SceneMode.PATROL
                if normalized_id not in self._active_nav_tasks:
                    self._active_nav_tasks.append(normalized_id)
            scene_after = self._scene

        if stale_preempted:
            if ok and not valid_task_id:
                with self._lock:
                    self._unconfirmed_unknown_nav = True
                    self._settle_stop_locked(
                        channels_ok=None,
                        remaining_nav=list(self._unconfirmed_nav_tasks),
                        sw_ok=None,
                        escalate_to_fault=True,
                    )
            elif need_cancel:
                try:
                    cancelled = self._nav.cancel_task(normalized_id) is True
                except Exception:
                    cancelled = False
                if not cancelled:
                    with self._lock:
                        if normalized_id not in self._active_nav_tasks:
                            self._active_nav_tasks.append(normalized_id)
                        self._settle_stop_locked(
                            channels_ok=None,
                            remaining_nav=[normalized_id],
                            sw_ok=None,
                            escalate_to_fault=True,
                        )
            with self._lock:
                self._assert_not_preempted_locked(epoch)
            raise RuntimeError("执行期间发生控制状态切换或停机，迟到的导航回执已中止")

        if ok and not valid_task_id:
            # A05 + 导航缺号锁定：底层已受理但缺少有效 task_id，旧任务可能仍在设备运行，
            # 锁定 FAULT 并置 _unconfirmed_unknown_nav；未核清前禁止再派发新任务且普通停止不得报 STOPPED。
            with self._lock:
                self._unconfirmed_unknown_nav = True
                self._settle_stop_locked(
                    channels_ok=None,
                    remaining_nav=list(self._unconfirmed_nav_tasks),
                    sw_ok=None,
                    escalate_to_fault=True,
                )
                scene_after = self._scene
            self._log(
                now_ms=now_ms,
                category="patrol_nav",
                summary=f"巡逻导航回执缺少有效 task_id（map={map_id}, target={target_id}），已锁定故障待核清",
                result="UNCONFIRMED",
                human_review_required=True,
                human_annotation=f"操作员 {operator_id} 启动巡逻点位未确认",
                metadata={"task_id": "", "stop_unconfirmed_reason": self._stop_unconfirmed_reason},
                scene_override=scene_after,
            )
            return False, ""

        self._log(
            now_ms=now_ms,
            category="patrol_nav",
            summary=f"下发巡逻导航 map={map_id}, target={target_id}",
            result="RUNNING" if ok else "FAILED",
            human_review_required=not ok,
            human_annotation=f"操作员 {operator_id} 启动巡逻点位",
            metadata={"task_id": normalized_id},
            scene_override=scene_after,
        )
        return ok, normalized_id

    def handle_traffic_timing_step(
        self, intersection_id: str, period_label: str, now_ms: int
    ) -> TimingRecommendation:
        """武汉加分项 WH-P1：基于交警离线红绿灯方案与匿名车流输出模拟配时建议。"""
        with self._lock:
            self._assert_auto_ready_locked()
            if self._perception is None or self._timing_advisor is None:
                raise RuntimeError("未注入 PerceptionPort 或 TrafficTimingAdvisorPort（由尹文卓实现）")
            if not self._timing_plans:
                raise RuntimeError("离线红绿灯方案库为空，请先加载交警队离线方案文档")
            perception = self._perception
            timing_advisor = self._timing_advisor
            plans = list(self._timing_plans)
            epoch = self._state_epoch
        self._assert_audit_writable()
        with self._lock:
            self._assert_not_preempted_locked(epoch)

        req_intersection = intersection_id.strip() if isinstance(intersection_id, str) else ""
        snapshot = perception.get_flow_snapshot(intersection_id, period_label)
        snap_intersection = (snapshot.intersection_id or "").strip()
        # #34：核对感知标定/帧源独立归属站点，防止跨站复用旧感知实例或误接他站标定输出正常配时建议
        raw_snap_site = (getattr(snapshot, "source_site_id", "") or "").strip()
        raw_scene_site = (
            getattr(getattr(perception, "scene", None), "scene_id", "")
            or getattr(perception, "site_id", "")
            or ""
        ).strip()
        source_site_id = raw_snap_site or raw_scene_site
        site_source_mismatch = (
            (bool(raw_snap_site) and raw_snap_site != self.config.site_id)
            or (bool(raw_scene_site) and raw_scene_site != self.config.site_id)
        )
        matched_plans = [
            p
            for p in plans
            if (not p.intersection_id.strip()) or (p.intersection_id.strip() == req_intersection)
        ]
        # V03 + #34：核对请求路口、快照路口、感知来源站点与已加载离线方案库归属；错配时绝不输出正常方案，直接降级转人工
        if (
            site_source_mismatch
            or (not req_intersection)
            or (snap_intersection != req_intersection)
            or (not matched_plans)
        ):
            rec = TimingRecommendation(
                intersection_id=req_intersection or snap_intersection or "UNKNOWN",
                recommended_plan_id="NO_VALID_DATA",
                recommended_plan_name=(
                    "感知来源站点不匹配，暂不推荐"
                    if site_source_mismatch
                    else "路口与离线方案库不匹配，暂不推荐"
                ),
                rationale=(
                    (
                        f"感知标定/帧源站点（{source_site_id or '空'}）与当前编排站点（{self.config.site_id}）不一致，"
                        "已拒绝输出模拟配时建议与效果估计，请核对感知标定绑定后重试；"
                        "仅用于本地模拟验证，禁止接入真实信号控制系统。"
                    )
                    if site_source_mismatch
                    else (
                        f"请求或车流快照路口（{req_intersection or '空'}/{snap_intersection or '空'}）"
                        "与已加载离线配时方案库归属不一致，未生成配时建议与效果估计，请人工复核；"
                        "仅用于本地模拟验证，禁止接入真实信号控制系统。"
                    )
                ),
                simulation_only=True,
                estimated_queue_reduction_pct=0.0,
            )
            verify_timing_recommendation(rec)
            with self._lock:
                self._assert_not_preempted_locked(epoch)
                self._active_publicity_phase = None
                self._scene = SceneMode.TRAFFIC_TIMING
                scene_after = self._scene
            self._log(
                now_ms=now_ms,
                category="traffic_timing_recommendation",
                summary=(
                    f"感知来源站点不匹配，降级转人工（expected_site={self.config.site_id}, source_site={source_site_id}）"
                    if site_source_mismatch
                    else f"路口归属不匹配，降级转人工（request={req_intersection}, snapshot={snap_intersection}）"
                ),
                result="SITE_SOURCE_MISMATCH" if site_source_mismatch else "INTERSECTION_MISMATCH",
                human_review_required=True,
                metadata={
                    "intersection_id": req_intersection,
                    "snapshot_intersection_id": snap_intersection,
                    "expected_site_id": self.config.site_id,
                    "source_site_id": source_site_id,
                    "plan_id": rec.recommended_plan_id,
                    "simulation_only": rec.simulation_only,
                },
                scene_override=scene_after,
            )
            return rec

        rec = timing_advisor.recommend_plan(snapshot, matched_plans)
        verify_timing_recommendation(rec)

        with self._lock:
            self._assert_not_preempted_locked(epoch)
            self._active_publicity_phase = None
            self._scene = SceneMode.TRAFFIC_TIMING
            scene_after = self._scene

        self._log(
            now_ms=now_ms,
            category="traffic_timing_recommendation",
            summary=f"推荐模拟配时方案：{rec.recommended_plan_name}（{rec.recommended_plan_id}）",
            result="SIMULATION_ONLY",
            human_review_required=True,
            metadata={
                "intersection_id": intersection_id,
                "plan_id": rec.recommended_plan_id,
                "rationale": rec.rationale,
                "simulation_only": rec.simulation_only,
                "main_queue_len": snapshot.main_queue_len,
                "pedestrian_count": snapshot.pedestrian_count,
            },
            scene_override=scene_after,
        )
        return rec

    def poll_safety_monitors(self, now_ms: int, *, force_consume: bool = False) -> bool:
        """遵守 AimDK ≤ 0.2 Hz 轮询红线监控急停与 HDS 致命告警。返回 True 表示已锁定急停。

        - 若安全端口自身具备单调时钟限频（如 A3USafetyAdapter）或由监督器在当轮已完成探活（force_consume=True），
          直接消费底层受控快照，绝不因墙钟抖动（如 4999 ms）或墙钟回拨漏掉已读到的瞬时告警（#31）。
        - 纯内存无自限频端口在墙钟正常前进时保留 5 s 门控，遇墙钟回拨时重置基准避免永久跳过。
        """
        min_gap_ms = int(self.config.polling_guard.alert_poll_interval_sec * 1000)
        has_port_gate = hasattr(self._safety, "_hds_gate")
        with self._lock:
            if not force_consume and not has_port_gate and self._last_safety_poll_ms is not None:
                delta_ms = now_ms - self._last_safety_poll_ms
                if 0 <= delta_ms < min_gap_ms:
                    return self._scene == SceneMode.ESTOP
            self._last_safety_poll_ms = now_ms

        estop_clear, alerts_clear, reason, risk_kind, alert_sig, need_sw = self._inspect_safety_state()
        if not (estop_clear and alerts_clear):
            return self._lock_on_safety_risk(
                risk_kind=risk_kind,
                reason=reason,
                alert_signature=alert_sig,
                need_software_estop=need_sw,
                now_ms=now_ms,
            )
        return self._scene == SceneMode.ESTOP

    def trigger_estop(
        self,
        reason: str,
        now_ms: int,
        operator_id: str = "",
        trigger_software: bool = True,
        *,
        safety_signature: tuple[str, tuple[str, ...]] | None = None,
        count_metric: bool = True,
    ) -> None:
        """最高优先级急停：立即锁定状态并逐通道独立停止动作、语音与全部活跃导航。"""
        with self._lock:
            self._scene = SceneMode.ESTOP
            self._owner = ControlOwner.HUMAN
            self._active_publicity_phase = None
            active_worken = self._pop_active_worken_locked()
            self._state_epoch += 1
            self._stop_in_flight += 1
            has_nav = bool(self._active_nav_tasks)
            if safety_signature is not None:
                self._latched_safety_signature = safety_signature
            if trigger_software:
                self._latched_sw_estop_sent = True

        sw_ok = not trigger_software
        stop_info: dict[str, bool] = {}
        nav_all_cancelled = False
        remaining_nav: list[str] = []
        try:
            if trigger_software:
                try:
                    sw_ok = self._safety.trigger_software_estop() is True
                except Exception:
                    sw_ok = False
            stop_info = self.executor.stop_immediately()
            nav_all_cancelled, remaining_nav = self._cancel_tracked_nav_tasks()
        finally:
            motion_audio_ok = self._stop_info_confirmed(stop_info)
            self._finalize_worken_settlement(active_worken, now_ms, stop_confirmed=motion_audio_ok)
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                self._settle_stop_locked(
                    channels_ok=motion_audio_ok,
                    remaining_nav=remaining_nav,
                    sw_ok=sw_ok if trigger_software else None,
                    escalate_to_fault=False,
                )

        nav_cancelled = nav_all_cancelled if has_nav else False
        if count_metric:
            self.metrics.record_estop()
        self._safe_log(
            now_ms=now_ms,
            category="estop",
            summary=f"急停触发：{reason}",
            result="ESTOP_LOCKED",
            human_review_required=True,
            human_annotation=(f"人工触发急停：{operator_id}" if operator_id else "硬件/系统安全急停触发"),
            metadata={
                "software_estop_sent": trigger_software,
                "software_estop_ok": sw_ok,
                "nav_cancelled": nav_cancelled,
                "remaining_nav_tasks": remaining_nav,
                **stop_info,
            },
            scene_override=SceneMode.ESTOP,
        )

    def takeover_manual(self, operator_id: str, reason: str, now_ms: int) -> None:
        """人工接管控制权：立即停止自动执行并交由执勤人员接管。"""
        with self._lock:
            if self._scene == SceneMode.ESTOP:
                return
            self._owner = ControlOwner.HUMAN
            self._scene = SceneMode.MANUAL_OVERRIDE
            self._active_publicity_phase = None
            active_worken = self._pop_active_worken_locked()
            self._state_epoch += 1
            self._stop_in_flight += 1
            has_nav = bool(self._active_nav_tasks)

        stop_info: dict[str, bool] = {}
        nav_all_cancelled = False
        remaining_nav: list[str] = []
        try:
            stop_info = self.executor.stop_immediately()
            nav_all_cancelled, remaining_nav = self._cancel_tracked_nav_tasks()
        finally:
            motion_audio_ok = self._stop_info_confirmed(stop_info)
            self._finalize_worken_settlement(active_worken, now_ms, stop_confirmed=motion_audio_ok)
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                self._settle_stop_locked(
                    channels_ok=motion_audio_ok,
                    remaining_nav=remaining_nav,
                    sw_ok=None,
                    escalate_to_fault=False,
                )

        nav_cancelled = nav_all_cancelled if has_nav else False
        self.metrics.record_manual_takeover()
        self._safe_log(
            now_ms=now_ms,
            category="manual_takeover",
            summary=f"人工接管控制权：{reason}",
            result="HUMAN_IN_CONTROL",
            human_review_required=True,
            human_annotation=f"操作员 {operator_id} 接管控制权",
            metadata={
                "nav_cancelled": nav_cancelled,
                "remaining_nav_tasks": remaining_nav,
                **stop_info,
            },
            scene_override=SceneMode.MANUAL_OVERRIDE,
        )

    def confirm_recovery(self, operator_id: str, note: str, now_ms: int) -> bool:
        """人工确认恢复：核验停机已完全确认、底层安全健康与急停/致命告警已解除且未发生新切换。"""
        if not operator_id.strip():
            raise ValueError("恢复自动作业必须提供授权操作员编号")

        with self._lock:
            epoch_before = self._state_epoch
            stop_block_reason = ""
            if self._stop_in_flight > 0:
                stop_block_reason = "停机操作仍在执行中"
            elif self._stop_unconfirmed_reason:
                stop_block_reason = f"停机未完全确认（{self._stop_unconfirmed_reason}）"
            scene_now = self._scene

        if stop_block_reason:
            self._safe_log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary=f"恢复被拒绝：{stop_block_reason}",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {operator_id} 尝试恢复被停机确认门禁拦截",
                scene_override=scene_now,
            )
            return False

        estop_clear, alerts_clear, safety_reason, risk_kind, alert_sig, need_sw = (
            self._inspect_safety_state()
        )
        if not (estop_clear and alerts_clear):
            with self._lock:
                scene_before_lock = self._scene
                if scene_before_lock == SceneMode.FAULT:
                    # 启动前自检已锁定在 FAULT 时递增控制代次防止慢调用回写，同时保持 FAULT 锁定态兼容既有契约
                    self._state_epoch += 1
                    locked_scene = SceneMode.FAULT
                    should_escalate = False
                else:
                    should_escalate = True
                    locked_scene = SceneMode.ESTOP
            if should_escalate:
                # #31：当前处于未锁定态（如 IDLE/AUTO）或 MANUAL_OVERRIDE 时一经确认阻断风险即锁定 ESTOP/HUMAN，
                # 彻底杜绝恢复被拒后、下次监督巡检前仍可派发新导航的空窗。
                self._lock_on_safety_risk(
                    risk_kind=risk_kind,
                    reason=safety_reason,
                    alert_signature=alert_sig,
                    need_software_estop=need_sw,
                    now_ms=now_ms,
                    operator_id=operator_id,
                )
            self._safe_log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary=f"恢复被拒绝：{safety_reason}",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {operator_id} 尝试恢复失败",
                scene_override=locked_scene,
            )
            return False

        with self._lock:
            # 严格比较完整控制版本与停机确认态：核查期间发生任何新急停、新接管、停机在途或未确认停机均拒绝恢复
            if (
                self._state_epoch != epoch_before
                or self._stop_in_flight > 0
                or bool(self._stop_unconfirmed_reason)
            ):
                blocked = True
                scene_after = self._scene
            else:
                self._scene = SceneMode.IDLE
                self._owner = ControlOwner.AUTO
                self._active_publicity_phase = None
                self._latched_safety_signature = None
                self._latched_sw_estop_sent = False
                self._state_epoch += 1
                blocked = False
                scene_after = SceneMode.IDLE

        if blocked:
            self._safe_log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary="恢复被拒绝：核查期间发生了新的急停、人工接管或未确认停机",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {operator_id} 的旧恢复请求被控制版本/停机门禁拦截",
                scene_override=scene_after,
            )
            return False

        self._safe_log(
            now_ms=now_ms,
            category="manual_recovery",
            summary=f"人工确认清除异常并恢复待机：{note}",
            result="RECOVERED",
            human_annotation=f"操作员 {operator_id} 现场确认恢复",
            scene_override=SceneMode.IDLE,
        )
        return True
