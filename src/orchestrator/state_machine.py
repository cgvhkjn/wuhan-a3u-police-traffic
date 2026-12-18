"""队长核心模块：多场景任务状态机与安全仲裁引擎（MissionOrchestrator）。"""

from __future__ import annotations

from contextlib import nullcontext
import inspect
import threading
import uuid
import weakref
from dataclasses import dataclass
from typing import Any, Callable

from contracts.models import (
    AlertLevel,
    ApprovedActionUnit,
    AuditLogEntry,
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
    SafetySnapshot,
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
    find_placeholder_action_approvals,
    redact_audit_text,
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

        require_offline_media_check = (
            config.mode == "hardware"
            and (config.network_mode != "online_lan" or config.prefer_offline_audio)
        )
        self.executor = SyncActionAudioExecutor(
            motion_port=motion_port,
            audio_port=audio_port,
            polling_guard=config.polling_guard,
            prefer_offline_audio=config.prefer_offline_audio,
            require_media_ready=require_offline_media_check,
        )

        self._lock = threading.RLock()
        self._state_epoch: int = 0
        self._stop_in_flight: int = 0
        self._self_check_in_flight: int = 0
        self._recovery_in_flight: int = 0
        self._self_check_passed: bool = config.mode != "hardware"
        self._failed_self_check_ports: set[str] = set()
        self._supervisor_ref: weakref.ref | None = None
        self._nav_dispatch_seq: int = 0
        self._nav_dispatches_in_flight: dict[int, int] = {}
        self._stop_op_seq: int = 0
        self._stop_unconfirmed_reason: str = ""
        self._unconfirmed_sw_estop: bool = False
        self._sw_estop_fail_seq: int = 0
        self._unconfirmed_tts: bool = False
        self._tts_fail_seq: int = 0
        self._unconfirmed_hal_audio: bool = False
        self._hal_audio_fail_seq: int = 0
        self._unconfirmed_motion_reset: bool = False
        self._motion_reset_fail_seq: int = 0
        self._unconfirmed_channels: bool = False
        self._unconfirmed_nav_tasks: set[str] = set()
        self._unconfirmed_nav_task_seqs: dict[str, int] = {}
        self._unconfirmed_unknown_nav: bool = False
        self._unknown_nav_seq: int = 0
        self._scene: SceneMode = SceneMode.IDLE
        self._owner: ControlOwner = ControlOwner.AUTO
        self._active_nav_tasks: list[str] = []
        self._active_publicity_phase: LampPhase | None = None
        self._active_publicity_channels: set[str] = set()
        self._active_worken_call_ms: int | None = None
        self._active_worken_start_ms: int | None = None
        self._active_worken_planned_ms: int = 0
        self._active_worken_start_unknown: bool = False
        self._last_safety_poll_ms: int | None = None
        self._latched_safety_signature: tuple[str, tuple[str, ...]] | None = None
        self._latched_sw_estop_sent: bool = False
        self._latched_sw_event_id: str | None = None
        self._latched_hw_event_id: str | None = None
        self._safety_lock_in_progress: int = 0
        self._recent_vision_keys: dict[tuple[str, str, str], int] = {}
        self._max_vision_dedup_keys: int = 2048
        self._dispatched_queue_attempts: dict[int, weakref.ref] = {}
        self._windows = {w.window_id: w for w in config.windows}
        self.metrics = WorkenMetricsTracker()

        # 协作 P1-13（对接汪佩琦 PR #42）：直接装配真实队列与 SQLite 审计时自动绑定本站恢复存储，确保直调与 HTTP 共享同实例
        if (
            self._queue is not None
            and callable(getattr(self._queue, "bind_recovery_store", None))
            and callable(getattr(self._audit, "load_queue_recovery", None))
            and getattr(self._queue, "_recovery_store", None) is None
        ):
            self._queue.bind_recovery_store(self.config.site_id, self._audit)

    def attach_supervisor(self, supervisor: Any) -> None:
        """绑定后台安全监控器引用（P0-07 硬件模式用于核验监控就绪）。"""
        with self._lock:
            self._supervisor_ref = weakref.ref(supervisor)

    def detach_supervisor(self, supervisor: Any) -> None:
        with self._lock:
            if self._supervisor_ref is not None and self._supervisor_ref() is supervisor:
                self._supervisor_ref = None

    def _is_supervisor_ready_locked(self, *, allow_attached_prestart: bool = False) -> bool:
        sup = self._supervisor_ref() if self._supervisor_ref is not None else None
        if sup is None:
            return False
        if allow_attached_prestart:
            return True
        return bool(getattr(sup, "is_running", False))

    def _evaluate_hardware_readiness(self, *, allow_attached_prestart: bool = False) -> dict[str, str]:
        """P0-07 / P2-05：逐项隔离 hardware 模式下不允许放行自动业务的硬条件。返回 {项名: 失败原因}。"""
        if self.config.mode != "hardware":
            return {}
        issues: dict[str, str] = {}
        # 1. 动作审批不得为占位值
        if not self._actions:
            issues["approved_actions"] = "hardware 模式缺少审核动作表"
        else:
            bad_approvals = find_placeholder_action_approvals(self._actions)
            if bad_approvals:
                issues["approved_actions"] = (
                    f"hardware 模式禁止使用待确认审批占位动作：{', '.join(bad_approvals)}"
                )
        # 2. 正式审核知识库不得缺失或仅有演示数据
        if self._hall_kb is None:
            issues["formal_hall_kb"] = "hardware 模式缺少正式审核知识库端口（HallKnowledgePort）"
        else:
            is_demo = bool(
                getattr(self._hall_kb, "is_demo_only", False)
                or getattr(self._hall_kb, "_allow_unscoped", False)
            )
            doc_count = getattr(self._hall_kb, "doc_count", None)
            kb_site = (
                getattr(self._hall_kb, "site_id", None)
                or getattr(self._hall_kb, "_site_id", None)
                or ""
            )
            kb_site = str(kb_site).strip()
            kb_supports_fn = getattr(self._hall_kb, "supports_site", None)
            kb_supports_site: bool | None = None
            if callable(kb_supports_fn):
                try:
                    kb_supports_site = bool(kb_supports_fn(self.config.site_id))
                except Exception:
                    kb_supports_site = False
            kb_health_fn = getattr(self._hall_kb, "health_check", None)
            kb_healthy = True
            if callable(kb_health_fn):
                try:
                    kb_healthy = bool(kb_health_fn())
                except Exception:
                    kb_healthy = False
            if is_demo:
                issues["formal_hall_kb"] = "hardware 模式禁止使用 demo_only 演示知识库"
            elif kb_supports_site is False:
                issues["formal_hall_kb"] = (
                    f"hardware 模式知识库不支持当前站点（{self.config.site_id}）或缺少本站已审核条目"
                )
            elif kb_site and kb_site != "*" and kb_site != self.config.site_id:
                issues["formal_hall_kb"] = (
                    f"hardware 模式知识库绑定站点（{kb_site}）与当前站点（{self.config.site_id}）不一致"
                )
            elif (isinstance(doc_count, int) and doc_count <= 0) or (not kb_healthy):
                issues["formal_hall_kb"] = "hardware 模式当前站点无可用已审核正式知识库条目"
        # 3. 必需离线能力与 media_ready 预检能力
        need_offline = (
            self.config.network_mode != "online_lan" or self.config.prefer_offline_audio
        )
        if need_offline:
            if self._offline_speech is None:
                issues["offline_capability"] = "hardware 离线/首选离线模式缺少 OfflineSpeechAssetPort"
            elif not callable(getattr(self._audio, "media_ready", None)):
                issues["offline_capability"] = (
                    "hardware 离线/首选离线模式要求 audio_port.media_ready 可调用"
                )
        # 4. 安全监控能力与监控器就绪
        if not callable(getattr(self._safety, "health_check", None)) and not callable(
            getattr(self._safety, "get_safety_snapshot", None)
        ):
            issues["safety_monitor"] = "hardware 模式要求安全端口提供 health_check 或 get_safety_snapshot"
        elif not self._is_supervisor_ready_locked(allow_attached_prestart=allow_attached_prestart):
            issues["safety_monitor"] = (
                "hardware 模式要求 OrchestratorSupervisor 已绑定并运行持续安全监控"
            )
        return issues

    def _next_stop_seq_locked(self) -> int:
        self._stop_op_seq += 1
        return self._stop_op_seq

    def _has_stale_nav_dispatch_locked(self) -> bool:
        return any(ep != self._state_epoch for ep in self._nav_dispatches_in_flight.values())

    def _sync_unconfirmed_channels_locked(self) -> None:
        self._unconfirmed_channels = (
            self._unconfirmed_tts
            or self._unconfirmed_hal_audio
            or self._unconfirmed_motion_reset
        )

    def get_business_readiness(self) -> tuple[bool, dict[str, str]]:
        """协作 P2-08（对接汪佩琦 PR #42）：向看板与健康接口提供可信业务就绪状态与未就绪明细。"""
        with self._lock:
            issues: dict[str, str] = {}
            if self._scene in (SceneMode.ESTOP, SceneMode.FAULT, SceneMode.MANUAL_OVERRIDE, SceneMode.SELF_CHECK):
                issues["scene_state"] = f"当前处于非自动就绪态（{self._scene.value}）"
            if self._owner == ControlOwner.HUMAN:
                issues["control_owner"] = "当前控制权已由人工接管"
            if self._stop_in_flight > 0:
                issues["stop_in_flight"] = "停机操作仍在执行中"
            if self._self_check_in_flight > 0:
                issues["self_check_in_flight"] = "启动自检仍在执行中"
            if self._recovery_in_flight > 0:
                issues["recovery_in_flight"] = "恢复核查仍在执行中"
            if self._has_stale_nav_dispatch_locked():
                issues["stale_nav_dispatch"] = "存在归属未定的旧在途导航"
            if self._stop_unconfirmed_reason:
                issues["stop_unconfirmed"] = self._stop_unconfirmed_reason
            if self.config.mode == "hardware":
                issues.update(self._evaluate_hardware_readiness(allow_attached_prestart=False))
                if not self._self_check_passed:
                    issues["self_check"] = "hardware 模式尚未完成有效启动自检"
            return (len(issues) == 0), issues

    def get_runtime_snapshot(self) -> dict:
        """向看板（src/dashboard/）与 8 小时压测脚本提供统一运行态与 worken 指标快照。"""
        business_ready, readiness_issues = self.get_business_readiness()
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
            "business_ready": business_ready,
            "readiness_issues": readiness_issues,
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
        if self._scene == SceneMode.SELF_CHECK or self._self_check_in_flight > 0:
            raise RuntimeError("系统正在执行启动自检，禁止并发下发自动任务")
        if self._recovery_in_flight > 0:
            raise RuntimeError("系统正在执行人工恢复核查，禁止并发下发自动任务")
        if self._stop_in_flight > 0:
            raise RuntimeError("停机指令仍在执行中，禁止下发新的自动任务")
        if self._has_stale_nav_dispatch_locked():
            raise RuntimeError("存在尚未返回归属的旧导航提交，禁止下发新的自动任务")
        if self._stop_unconfirmed_reason:
            raise RuntimeError(
                f"上次停机未完全确认（{self._stop_unconfirmed_reason}），须重新确认停机清除后方可继续"
            )
        if self.config.mode == "hardware":
            hw_issues = self._evaluate_hardware_readiness(allow_attached_prestart=False)
            if hw_issues:
                summary = "；".join(f"{k}: {v}" for k, v in hw_issues.items())
                raise RuntimeError(f"hardware 模式启动门禁未通过（{summary}）")
            if not self._self_check_passed:
                raise RuntimeError("hardware 模式尚未完成有效启动自检，禁止下发自动业务任务")

    def _assert_auto_ready(self) -> None:
        with self._lock:
            self._assert_auto_ready_locked()

    def _assert_not_preempted_locked(self, expected_epoch: int) -> None:
        """在慢外部 IO 返回后严格核对控制版本，防止急停、接管或快恢复后旧请求继续改写状态。"""
        self._assert_auto_ready_locked()
        if self._state_epoch != expected_epoch:
            raise RuntimeError("执行期间发生控制状态切换（急停/接管/停止/恢复），当前旧请求已中止")

    def _is_preempted_locked(self, expected_epoch: int) -> bool:
        return (
            self._state_epoch != expected_epoch
            or self._stop_in_flight > 0
            or self._self_check_in_flight > 0
            or self._recovery_in_flight > 0
            or self._has_stale_nav_dispatch_locked()
            or bool(self._stop_unconfirmed_reason)
            or self._scene in (
                SceneMode.ESTOP,
                SceneMode.MANUAL_OVERRIDE,
                SceneMode.FAULT,
                SceneMode.SELF_CHECK,
            )
            or self._owner == ControlOwner.HUMAN
        )

    def _is_preempted(self, expected_epoch: int) -> bool:
        with self._lock:
            return self._is_preempted_locked(expected_epoch)

    @staticmethod
    def _stop_info_confirmed(stop_info: dict[str, bool]) -> bool:
        """严格校验停机通道字典：必须含全部三个核心停机通道且均为字面布尔 True。"""
        if not stop_info:
            return False
        required = ("tts_stopped", "hal_audio_stopped", "motion_reset")
        return all(stop_info.get(k) is True for k in required) and all(
            v is True for v in stop_info.values()
        )

    @staticmethod
    def _extract_channel_results(
        stop_info: dict[str, bool] | None,
        *,
        mark_missing_failed: bool = False,
    ) -> tuple[bool | None, bool | None, bool | None]:
        """从 stop_info 拆分三路独立回执：未检查键保持 None，异常/要求全检时缺键判 False。"""
        if not stop_info:
            if mark_missing_failed:
                return False, False, False
            return None, None, None

        def _val(key: str) -> bool | None:
            if key not in stop_info:
                return False if mark_missing_failed else None
            return stop_info[key] is True

        return _val("tts_stopped"), _val("hal_audio_stopped"), _val("motion_reset")

    def _settle_stop_locked(
        self,
        *,
        channels_ok: bool | None = None,
        remaining_nav: list[str],
        sw_ok: bool | None = None,
        clear_unknown_nav: bool = False,
        escalate_to_fault: bool = False,
        op_seq: int | None = None,
        sw_seq: int | None = None,
        tts_ok: bool | None = None,
        hal_ok: bool | None = None,
        motion_ok: bool | None = None,
        cancelled_nav: list[str] | None = None,
        nav_checked: bool = False,
        unknown_nav_added_seq: int | None = None,
    ) -> None:
        """P0-06：按单调操作序号 op_seq 分通道独立结算软件急停、TTS、HAL、复位、已知与缺号导航。

        - 旧操作（op_seq <= fail_seq）迟到成功绝不抹掉新操作失败；
        - 未检查的通道（None）绝不视作成功；
        - sw_ok=True 仅在 sw_seq > unknown_nav_seq 时才可清除缺号导航锁定。
        """
        seq = op_seq if op_seq is not None else self._next_stop_seq_locked()
        eff_sw_seq = sw_seq if sw_seq is not None else seq

        # 兼容仅传 channels_ok 的调用：仅当未细拆三通道且 channels_ok 非 None 时映射到三通道
        if tts_ok is None and hal_ok is None and motion_ok is None and channels_ok is not None:
            tts_ok = hal_ok = motion_ok = channels_ok

        if unknown_nav_added_seq is not None:
            self._unconfirmed_unknown_nav = True
            self._unknown_nav_seq = max(self._unknown_nav_seq, unknown_nav_added_seq)

        if sw_ok is False:
            self._unconfirmed_sw_estop = True
            self._sw_estop_fail_seq = max(self._sw_estop_fail_seq, eff_sw_seq)
        elif sw_ok is True:
            if eff_sw_seq > self._sw_estop_fail_seq:
                self._unconfirmed_sw_estop = False
            if self._unconfirmed_unknown_nav and eff_sw_seq > self._unknown_nav_seq:
                # 仅清除在本次软件急停发起之前登记的缺号导航；HAL 阻塞期间新增的缺号导航绝不误清
                self._unconfirmed_unknown_nav = False

        if clear_unknown_nav:
            self._unconfirmed_unknown_nav = False

        if tts_ok is False:
            self._unconfirmed_tts = True
            self._tts_fail_seq = max(self._tts_fail_seq, seq)
        elif tts_ok is True and seq > self._tts_fail_seq:
            self._unconfirmed_tts = False

        if hal_ok is False:
            self._unconfirmed_hal_audio = True
            self._hal_audio_fail_seq = max(self._hal_audio_fail_seq, seq)
        elif hal_ok is True and seq > self._hal_audio_fail_seq:
            self._unconfirmed_hal_audio = False

        if motion_ok is False:
            self._unconfirmed_motion_reset = True
            self._motion_reset_fail_seq = max(self._motion_reset_fail_seq, seq)
        elif motion_ok is True and seq > self._motion_reset_fail_seq:
            self._unconfirmed_motion_reset = False

        self._sync_unconfirmed_channels_locked()

        if cancelled_nav:
            for tid in cancelled_nav:
                fail_seq = self._unconfirmed_nav_task_seqs.get(tid, 0)
                if seq > fail_seq:
                    self._unconfirmed_nav_task_seqs.pop(tid, None)
                    self._unconfirmed_nav_tasks.discard(tid)

        if remaining_nav:
            for tid in remaining_nav:
                self._unconfirmed_nav_tasks.add(tid)
                self._unconfirmed_nav_task_seqs[tid] = max(
                    self._unconfirmed_nav_task_seqs.get(tid, 0), seq
                )
        elif nav_checked:
            active_set = set(self._active_nav_tasks)
            for tid in list(self._unconfirmed_nav_tasks):
                if tid not in active_set and seq > self._unconfirmed_nav_task_seqs.get(tid, 0):
                    self._unconfirmed_nav_tasks.discard(tid)
                    self._unconfirmed_nav_task_seqs.pop(tid, None)

        reasons: list[str] = []
        if self._unconfirmed_sw_estop:
            reasons.append("软件急停未确认")
        if self._unconfirmed_channels:
            failed_ch = [
                label
                for flag, label in (
                    (self._unconfirmed_tts, "tts"),
                    (self._unconfirmed_hal_audio, "hal_audio"),
                    (self._unconfirmed_motion_reset, "motion_reset"),
                )
                if flag
            ]
            reasons.append(f"停音或动作复位未确认({','.join(failed_ch)})")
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

    def _handle_preempted_late_stop(
        self,
        expected_epoch: int,
        *,
        now_ms: int = 0,
        category: str = "late_stop_cleanup",
        late_trace_id: str = "",
        late_motion_id: str = "",
    ) -> None:
        """P0-04 / P1-01：迟到回执补停统一入口。

        - 显式传入迟到的 trace_id / motion_id 补停，避免主清理读到空 trace 时留下无主播放；
        - 补停失败时按 op_seq 锁定对应通道并写入可人工处理的 STOP_INCOMPLETE 审计；
        - 补停成功时不误报 STOP_INCOMPLETE，随后统一抛出抢占中止异常。
        """
        with self._lock:
            self._stop_in_flight += 1
            op_seq = self._next_stop_seq_locked()
        stop_info: dict[str, bool] = {}
        channels_ok = False
        try:
            stop_info = self.executor.stop_immediately(
                extra_trace_id=late_trace_id,
                extra_motion_id=late_motion_id,
            )
            channels_ok = self._stop_info_confirmed(stop_info)
        except Exception:
            channels_ok = False
        finally:
            tts_ok, hal_ok, motion_ok = self._extract_channel_results(
                stop_info, mark_missing_failed=not channels_ok
            )
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                if not channels_ok:
                    self._settle_stop_locked(
                        remaining_nav=[],
                        sw_ok=None,
                        escalate_to_fault=True,
                        op_seq=op_seq,
                        tts_ok=tts_ok if tts_ok is False else None,
                        hal_ok=hal_ok if hal_ok is False else None,
                        motion_ok=motion_ok if motion_ok is False else None,
                    )
                scene_after = self._scene
                unconfirmed_reason = self._stop_unconfirmed_reason
        if not channels_ok:
            self._safe_log(
                now_ms=now_ms,
                category=category,
                summary="迟到回执补停未完全确认，已锁定待人工核清",
                result="STOP_INCOMPLETE",
                trace_id=late_trace_id,
                human_review_required=True,
                metadata={**stop_info, "stop_unconfirmed_reason": unconfirmed_reason},
                scene_override=scene_after,
            )
        with self._lock:
            self._assert_not_preempted_locked(expected_epoch)
        raise RuntimeError("执行期间发生控制状态切换或停机，迟到回执已中止并补停")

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

    def _read_pending_safety_event_ids(self) -> tuple[str | None, str | None]:
        """读取吴鑫 PR #41 A3USafetyAdapter 暴露的事件级未处置急停编号（无副作用、兼容旧端口）。"""
        raw_sw = getattr(self._safety, "pending_software_estop_id", None)
        raw_hw = getattr(self._safety, "pending_hardware_estop_id", None)
        sw_id = raw_sw.strip() if isinstance(raw_sw, str) and raw_sw.strip() else None
        hw_id = raw_hw.strip() if isinstance(raw_hw, str) and raw_hw.strip() else None
        return sw_id, hw_id

    def _inspect_safety_state(
        self,
    ) -> tuple[bool, bool, str, str, tuple[str, ...], bool, int | None, str | None, str | None]:
        """统一核验安全通道健康、底层急停与 HDS 致命告警（P0-01 / P0-02 / P1-02 / #31 / PR #41）。

        优先消费 SafetySnapshotPort，同时原生对接吴鑫 PR #41 的 pending_software_estop_id / pending_hardware_estop_id。
        返回 (estop_clear, alerts_clear, reason, risk_kind, alert_signature, need_software_estop, snapshot_seq, sw_event_id, hw_event_id)。
        """
        snapshot_seq: int | None = None
        snap_fn = getattr(self._safety, "get_safety_snapshot", None)
        if callable(snap_fn):
            try:
                snap = snap_fn()
                if not isinstance(snap, SafetySnapshot):
                    raise TypeError(f"无效的 SafetySnapshot 类型：{type(snap).__name__}")
            except Exception as exc:
                sw_id, hw_id = self._read_pending_safety_event_ids()
                return (
                    False,
                    False,
                    f"安全快照获取异常：{exc}",
                    "safety_unavailable",
                    ("safety_snapshot_error",),
                    True,
                    None,
                    sw_id,
                    hw_id,
                )
            snapshot_seq = int(snap.snapshot_seq)
            if not snap.healthy:
                sw_id, hw_id = self._read_pending_safety_event_ids()
                return (
                    False,
                    False,
                    "安全监控通道不可用或 HDS 离线（fail-closed）",
                    "safety_unavailable",
                    ("safety_unavailable",),
                    True,
                    snapshot_seq,
                    sw_id,
                    hw_id,
                )
            estop_state = snap.emergency_state
            alerts: list[HDSAlert] = list(snap.active_alerts) + list(snap.pending_critical_alerts)
        else:
            health_fn = getattr(self._safety, "health_check", None)
            if callable(health_fn):
                try:
                    safety_healthy = bool(health_fn())
                except Exception as exc:
                    sw_id, hw_id = self._read_pending_safety_event_ids()
                    return (
                        False,
                        False,
                        f"安全监控通道健康检查异常：{exc}",
                        "safety_unavailable",
                        ("safety_health_error",),
                        True,
                        None,
                        sw_id,
                        hw_id,
                    )
                if not safety_healthy:
                    sw_id, hw_id = self._read_pending_safety_event_ids()
                    return (
                        False,
                        False,
                        "安全监控通道不可用或 HDS 离线（fail-closed）",
                        "safety_unavailable",
                        ("safety_unavailable",),
                        True,
                        None,
                        sw_id,
                        hw_id,
                    )

            try:
                estop_state = self._safety.get_emergency_state()
            except Exception as exc:
                sw_id, hw_id = self._read_pending_safety_event_ids()
                return (
                    False,
                    False,
                    f"底层急停状态未知：{exc}",
                    "safety_unavailable",
                    ("emergency_state_error",),
                    True,
                    None,
                    sw_id,
                    hw_id,
                )

            try:
                alerts = list(self._safety.get_active_alerts())
            except Exception as exc:
                sw_id, hw_id = self._read_pending_safety_event_ids()
                return (
                    not estop_state.is_triggered,
                    False,
                    f"HDS 告警状态未知：{exc}",
                    "safety_unavailable",
                    ("alerts_error",),
                    True,
                    None,
                    sw_id,
                    hw_id,
                )

        sw_id, hw_id = self._read_pending_safety_event_ids()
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
                snapshot_seq,
                sw_id,
                hw_id,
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
                snapshot_seq,
                sw_id,
                hw_id,
            )

        if estop_state.is_triggered or estop_alerts or hw_id is not None:
            if estop_alerts:
                codes = tuple(sorted({a.alert_code for a in estop_alerts}))
                first = estop_alerts[0]
                reason = f"存在活跃急停告警：{first.alert_code} - {first.description}"
                risk_kind = "hardware_estop"
            elif hw_id is not None:
                codes = ("A2000003",)
                reason = "存在待确认处置的底层急停告警事件（A2000003）"
                risk_kind = "hardware_estop"
            elif (
                estop_state.software_emergency_stop
                and not estop_state.wired_emergency_stop
                and not estop_state.wireless_emergency_stop
            ):
                codes = (estop_state.reason or "software_estop",)
                reason = f"底层软件急停仍处于触发状态（{estop_state.reason or 'software_estop'}）"
                risk_kind = "software_estop"
            else:
                codes = (estop_state.reason,)
                reason = f"底层急停仍处于触发状态（{estop_state.reason}）"
                risk_kind = "hardware_estop"
            return (
                False,
                not estop_alerts and hw_id is None,
                reason,
                risk_kind,
                codes,
                False,
                snapshot_seq,
                sw_id,
                hw_id,
            )

        if sw_id is not None:
            return (
                False,
                False,
                "存在待确认处置的软件急停安全事件",
                "h1_fatal",
                ("pending_software_estop",),
                True,
                snapshot_seq,
                sw_id,
                hw_id,
            )

        return True, True, "", "clear", (), False, snapshot_seq, None, None

    def _acknowledge_safety_snapshot_if_supported(
        self, snapshot_seq: int | None, hw_event_id: str | None = None
    ) -> None:
        """P0-01 / P1-02 / PR #41：仅在编排完成风险锁定并核清停机处置责任后确认消费快照与底层急停事件。"""
        if snapshot_seq is not None:
            ack_fn = getattr(self._safety, "acknowledge_critical_alerts", None)
            if callable(ack_fn):
                try:
                    ack_fn(snapshot_seq)
                except Exception:
                    pass
        if hw_event_id:
            with self._lock:
                can_ack_hw = (
                    self._scene == SceneMode.ESTOP
                    and self._owner == ControlOwner.HUMAN
                    and not self._stop_unconfirmed_reason
                    and not self._active_nav_tasks
                )
            if can_ack_hw:
                ack_hw_fn = getattr(self._safety, "acknowledge_hardware_estop", None)
                if callable(ack_hw_fn):
                    try:
                        ack_hw_fn(hw_event_id)
                    except Exception:
                        pass

    def _evaluate_safety_clear(self) -> tuple[bool, bool, str]:
        """兼容既有 3 元组签名：返回 (estop_clear, alerts_clear, reason)。"""
        estop_clear, alerts_clear, reason, _, _, _, _, _, _ = self._inspect_safety_state()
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
        snapshot_seq: int | None = None,
        sw_event_id: str | None = None,
        hw_event_id: str | None = None,
    ) -> bool:
        """P1-02 / #31 / PR #41：确认阻断风险后立即锁定 ESTOP/HUMAN；持续告警去重，新事件号/升级/未确认必继续处置。"""
        full_sig = (risk_kind, alert_signature)
        with self._lock:
            already_estop = self._scene == SceneMode.ESTOP and self._owner == ControlOwner.HUMAN
            new_sw_event = bool(sw_event_id) and (sw_event_id != self._latched_sw_event_id)
            new_hw_event = bool(hw_event_id) and (hw_event_id != self._latched_hw_event_id)
            same_risk = (
                already_estop
                and (not new_sw_event)
                and (not new_hw_event)
                and (
                    self._latched_safety_signature == full_sig
                    or (risk_kind == "software_estop" and self._latched_sw_estop_sent)
                )
            )
            need_retry_sw = need_software_estop and (
                (not self._latched_sw_estop_sent) or self._unconfirmed_sw_estop or new_sw_event
            )
            has_residual = (
                bool(self._active_nav_tasks)
                or self._unconfirmed_channels
                or self._unconfirmed_unknown_nav
                or bool(self._unconfirmed_nav_tasks)
                or (self._active_worken_start_ms is not None)
            )
            if same_risk and not need_retry_sw and not has_residual:
                self._acknowledge_safety_snapshot_if_supported(snapshot_seq, hw_event_id)
                return True
            if self._safety_lock_in_progress > 0 and same_risk and not need_retry_sw:
                return True
            # 原子占位，阻止并发同风险双发 trigger_estop 与重复计次
            self._safety_lock_in_progress += 1
            self._scene = SceneMode.ESTOP
            self._owner = ControlOwner.HUMAN
            self._latched_safety_signature = full_sig
            if sw_event_id:
                self._latched_sw_event_id = sw_event_id
            if hw_event_id:
                self._latched_hw_event_id = hw_event_id
            if need_software_estop:
                self._latched_sw_estop_sent = True
            self._state_epoch += 1
            should_count = (not already_estop) or (not same_risk)

        try:
            self.trigger_estop(
                reason=reason,
                now_ms=now_ms,
                operator_id=operator_id,
                trigger_software=need_software_estop,
                safety_signature=full_sig,
                count_metric=should_count,
            )
            # 风险已锁定并完成处置登记（未确认通道已在 _unconfirmed_* 留痕待重试），此时才确认消费告警与事件号
            self._acknowledge_safety_snapshot_if_supported(snapshot_seq, hw_event_id)
        finally:
            with self._lock:
                self._safety_lock_in_progress = max(0, self._safety_lock_in_progress - 1)
        return True

    def _cancel_tracked_nav_tasks(self) -> tuple[bool, list[str], list[str]]:
        """逐个取消全部已登记活跃导航，返回 (all_cancelled, remaining, cancelled_ids)（A03 + P0-06）。"""
        with self._lock:
            candidates = list(self._active_nav_tasks)
        if not candidates:
            return True, [], []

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
            cancelled_set = set(cancelled_ids)
            self._active_nav_tasks = [t for t in self._active_nav_tasks if t not in cancelled_set]
            for tid in remaining:
                if tid not in self._active_nav_tasks:
                    self._active_nav_tasks.append(tid)
        return all_cancelled, remaining, cancelled_ids

    def run_self_check(self, now_ms: int, operator_id: str) -> SelfCheckReport:
        """启动前自检（P0-02 / P1-03 / P1-04 / P0-07）：开始即封锁自动入口；危险时不等慢 I/O 立即锁定并发软急停。"""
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
                or self._recovery_in_flight > 0
                or self._has_stale_nav_dispatch_locked()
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
                self._self_check_in_flight += 1
                self._self_check_passed = False
                self._scene = SceneMode.SELF_CHECK
                self._state_epoch += 1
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

        try:
            # 第一时间核验安全状态：一旦发现危险（H1_FATAL / 急停 / 失联），不等 motion/audio 等慢 I/O，立即锁定并取消旧任务
            estop_clear, alerts_clear, safety_reason, risk_kind, alert_sig, need_sw, snap_seq, sw_evt, hw_evt = (
                self._inspect_safety_state()
            )
            if not (estop_clear and alerts_clear):
                self._lock_on_safety_risk(
                    risk_kind=risk_kind,
                    reason=safety_reason,
                    alert_signature=alert_sig,
                    need_software_estop=need_sw,
                    now_ms=now_ms,
                    operator_id=operator_id,
                    snapshot_seq=snap_seq,
                    sw_event_id=sw_evt,
                    hw_event_id=hw_evt,
                )
                checks = {
                    "compliance": True,
                    "estop_clear": estop_clear,
                    "safety_alerts_clear": alerts_clear,
                }
                details = {
                    "compliance": "OK",
                    "estop_clear": "OK" if estop_clear else safety_reason,
                    "safety_alerts_clear": "OK" if alerts_clear else safety_reason,
                }
                self._safe_log(
                    now_ms=now_ms,
                    category="self_check",
                    summary=f"系统启动自检检出安全危险并立即锁定急停：{safety_reason}",
                    result="FAIL",
                    human_review_required=True,
                    human_annotation=f"操作员 {operator_id} 触发启动自检",
                    metadata={"checks": checks},
                    scene_override=SceneMode.ESTOP,
                )
                return SelfCheckReport(passed=False, checks=checks, details=details)

            with self._lock:
                hw_issues = self._evaluate_hardware_readiness(allow_attached_prestart=True)

            checks: dict[str, bool] = {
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
            for hw_key, hw_reason in hw_issues.items():
                checks[hw_key] = False
                details[hw_key] = hw_reason

            passed = all(checks.values())
            failed_ports = {
                k for k, ok in checks.items()
                if not ok and k not in ("compliance", "estop_clear", "safety_alerts_clear")
            }
            with self._lock:
                if self._state_epoch != epoch or self._scene == SceneMode.ESTOP:
                    checks["estop_clear"] = False
                    details["estop_clear"] = "自检期间触发急停或状态变更"
                    passed = False
                    self._self_check_passed = False
                else:
                    self._scene = SceneMode.IDLE if passed else SceneMode.FAULT
                    self._self_check_passed = passed
                    self._failed_self_check_ports = set() if passed else failed_ports
                    if not passed:
                        self._state_epoch += 1
                scene_after = self._scene
        finally:
            with self._lock:
                self._self_check_in_flight = max(0, self._self_check_in_flight - 1)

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
                self._active_publicity_channels.clear()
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
        """S02 / P1-07 / #35：按同一时基可确认的实际接替时点一次性结算旧宣传；严禁使用 max 钳位掩盖时钟回拨。"""
        replaced_worken = self._pop_active_worken_locked()
        if replaced_worken is None:
            return
        prev_start_ms, prev_planned_ms, prev_unknown, prev_call_ms = replaced_worken
        effective_start_ms, start_unknown = self._resolve_worken_start(now_ms, receipt)
        if (
            start_unknown
            or int(now_ms) < int(prev_call_ms)
            or int(effective_start_ms) < int(prev_start_ms)
        ):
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
                int(effective_start_ms),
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
        cleanup_epoch: int | None = None,
        op_seq: int | None = None,
        active_worken: tuple[int, int, bool, int] | None = None,
    ) -> tuple[dict[str, bool], bool, SceneMode, bool]:
        """P0-04 / #30：宣传清理统一停机临界区。

        - 开始清理时在同一临界区内原子递增 `_state_epoch` 作废全部旧在途播放/动作，并登记 `stop_in_flight` 与 `op_seq`；
        - 锁外停机，回锁按 `cleanup_epoch` 识别外部抢占（`stop`/`estop`/`takeover`），按 `op_seq` 分通道结算失败；
        - 保护急停/接管优先级，迟到失败补记本次 `STOP_INCOMPLETE` 人工复核审计，首次成功不误记失败。
        """
        if not already_registered:
            with self._lock:
                self._assert_not_preempted_locked(epoch)
                self._state_epoch += 1
                cleanup_epoch = self._state_epoch
                self._stop_in_flight += 1
                op_seq = self._next_stop_seq_locked()
                active_worken = self._pop_active_worken_locked()
                self._active_publicity_phase = None
                self._active_publicity_channels.clear()
        assert cleanup_epoch is not None and op_seq is not None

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
            tts_ok, hal_ok, motion_ok = self._extract_channel_results(
                stop_info, mark_missing_failed=not channels_ok
            )
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                preempted = (
                    self._state_epoch != cleanup_epoch
                    or self._scene in (SceneMode.ESTOP, SceneMode.MANUAL_OVERRIDE)
                    or self._owner == ControlOwner.HUMAN
                )
                if not channels_ok:
                    # 无论是否被抢占，迟到失败均按 op_seq 锁定对应失败通道；ESTOP/MANUAL_OVERRIDE 绝不降级。
                    self._settle_stop_locked(
                        remaining_nav=[],
                        sw_ok=None,
                        escalate_to_fault=True,
                        op_seq=op_seq,
                        tts_ok=tts_ok if tts_ok is False else None,
                        hal_ok=hal_ok if hal_ok is False else None,
                        motion_ok=motion_ok if motion_ok is False else None,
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
                self._assert_not_preempted_locked(cleanup_epoch)
            raise RuntimeError("宣传清理期间发生控制状态切换，当前旧请求已中止")

        return stop_info, channels_ok, scene_after, False

    def stop_current_execution(self, operator_id: str, now_ms: int, reason: str = "手动停止") -> None:
        """随时停止当前动作、语音与活跃导航（A01 + P0-06：按 op_seq 分通道结算，旧成功绝不抹新失败）。"""
        with self._lock:
            self._state_epoch += 1
            self._stop_in_flight += 1
            op_seq = self._next_stop_seq_locked()
            self._active_publicity_phase = None
            self._active_publicity_channels.clear()
            active_worken = self._pop_active_worken_locked()
            has_nav = bool(self._active_nav_tasks)
            if self._scene not in (SceneMode.ESTOP, SceneMode.MANUAL_OVERRIDE, SceneMode.FAULT):
                self._scene = SceneMode.PAUSED

        stop_info: dict[str, bool] = {}
        nav_all_cancelled = False
        remaining_nav: list[str] = []
        cancelled_nav: list[str] = []
        try:
            stop_info = self.executor.stop_immediately()
            nav_all_cancelled, remaining_nav, cancelled_nav = self._cancel_tracked_nav_tasks()
        finally:
            motion_audio_ok = self._stop_info_confirmed(stop_info)
            channels_ok = motion_audio_ok and (nav_all_cancelled if has_nav else True)
            self._finalize_worken_settlement(active_worken, now_ms, stop_confirmed=motion_audio_ok)
            tts_ok, hal_ok, motion_ok = self._extract_channel_results(
                stop_info, mark_missing_failed=not motion_audio_ok
            )
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                self._settle_stop_locked(
                    remaining_nav=remaining_nav,
                    cancelled_nav=cancelled_nav,
                    nav_checked=True,
                    sw_ok=None,
                    escalate_to_fault=True,
                    op_seq=op_seq,
                    tts_ok=tts_ok,
                    hal_ok=hal_ok,
                    motion_ok=motion_ok,
                )
                stop_confirmed = channels_ok and (not self._stop_unconfirmed_reason)
                scene_after = self._scene
                unconfirmed_reason = self._stop_unconfirmed_reason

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
                "stop_unconfirmed_reason": unconfirmed_reason,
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
            missing_cleanup_epoch: int | None = None
            missing_op_seq: int | None = None
            with self._lock:
                self._assert_not_preempted_locked(epoch)
                has_active_work = bool(
                    self.executor.active_trace_id
                    or self.executor.active_motion_id
                    or self._active_publicity_channels
                    or (self._active_publicity_phase is not None and self._active_publicity_phase != lamp.phase)
                )
                if has_active_work:
                    self._state_epoch += 1
                    missing_cleanup_epoch = self._state_epoch
                    self._stop_in_flight += 1
                    missing_op_seq = self._next_stop_seq_locked()
                    active_worken = self._pop_active_worken_locked()
                    self._active_publicity_phase = None
                    self._active_publicity_channels.clear()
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
                    cleanup_epoch=missing_cleanup_epoch,
                    op_seq=missing_op_seq,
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
            prev_publicity_channels = set(self._active_publicity_channels)
            self._scene = SceneMode.TRAFFIC_PUBLICITY

        network_online = self.config.network_mode == "online_lan"
        with self.executor.cancel_scope(lambda: self._is_preempted(epoch)):
            receipt = self.executor.execute_unit(unit, network_online=network_online)

        preempted = False
        need_phase_switch_cleanup = False
        phase_cleanup_epoch: int | None = None
        phase_op_seq: int | None = None
        phase_switch_worken: tuple[int, int, bool, int] | None = None
        compensation_failed = False
        with self._lock:
            if self._is_preempted_locked(epoch):
                preempted = True
            else:
                both_ok = receipt.motion_accepted and receipt.audio_accepted
                any_accepted = receipt.motion_accepted or receipt.audio_accepted
                is_phase_switch = (
                    prev_publicity_phase is not None
                    and prev_publicity_phase != lamp.phase
                    and (bool(prev_publicity_channels) or self._active_worken_start_ms is not None or bool(self.executor.active_trace_id) or bool(self.executor.active_motion_id))
                )
                if both_ok:
                    # S02 / P1-07：按同一时基可确认的实际接替时点结算上一笔在途旧任务；严禁 max 钳位掩盖回拨
                    effective_start_ms, start_unknown = self._resolve_worken_start(now_ms, receipt)
                    replaced_worken = self._pop_active_worken_locked()
                    if replaced_worken is not None:
                        prev_start_ms, prev_planned_ms, prev_unknown, prev_call_ms = replaced_worken
                        if (
                            start_unknown
                            or int(now_ms) < int(prev_call_ms)
                            or int(effective_start_ms) < int(prev_start_ms)
                        ):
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
                                int(effective_start_ms),
                                stop_confirmed=True,
                            )
                    planned_ms = max(0, int(unit.duration_ms))
                    self._active_publicity_phase = lamp.phase
                    self._active_publicity_channels = {"motion", "audio"}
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
                    # 跨相位切换且新动作/语音部分或全部被拒：同一临界区内原子作废旧代次并登记停机在途
                    need_phase_switch_cleanup = True
                    self._state_epoch += 1
                    phase_cleanup_epoch = self._state_epoch
                    self._stop_in_flight += 1
                    phase_op_seq = self._next_stop_seq_locked()
                    phase_switch_worken = self._pop_active_worken_locked()
                    self._active_publicity_phase = None
                    self._active_publicity_channels.clear()
                elif any_accepted:
                    self._settle_replaced_worken_locked(now_ms, receipt)
                    if receipt.motion_accepted:
                        self._active_publicity_channels.discard("motion")
                    if receipt.audio_accepted:
                        self._active_publicity_channels.discard("audio")
                    if not self._active_publicity_channels:
                        self._active_publicity_phase = None
                    if receipt.compensation_reset_ok is False:
                        compensation_failed = True
                        self._settle_stop_locked(
                            remaining_nav=[],
                            sw_ok=None,
                            escalate_to_fault=True,
                            motion_ok=False,
                        )
                else:
                    if self._active_worken_start_ms is None and not self._active_publicity_channels:
                        self._active_publicity_phase = None
                scene_after = self._scene
        if preempted:
            self._handle_preempted_late_stop(
                epoch,
                now_ms=now_ms,
                category="traffic_publicity",
                late_trace_id=receipt.trace_id if receipt.audio_accepted else "",
                late_motion_id=unit.motion_id if receipt.motion_accepted else "",
            )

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
                cleanup_epoch=phase_cleanup_epoch,
                op_seq=phase_op_seq,
                active_worken=phase_switch_worken,
            )

        # A04 / P1-05：动作或语音任一被拒不得向调用方报成功；跨相位清理失败或动作补偿复位失败记 STOP_INCOMPLETE 并锁定转人工
        if not both_ok:
            if (need_phase_switch_cleanup and not phase_cleanup_ok) or compensation_failed:
                result_code = "STOP_INCOMPLETE"
                reason = (
                    "动作已受理而音频失败，补偿复位动作未确认，已锁定转人工"
                    if compensation_failed
                    else "跨相位切换新指令被拒，且旧相位残留动作或语音停机未确认，已锁定转人工"
                )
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
                    "compensation_reset_ok": receipt.compensation_reset_ok,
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

    @staticmethod
    def _extract_kb_site_id(hall_kb: Any) -> str:
        raw = getattr(hall_kb, "site_id", None) or getattr(hall_kb, "_site_id", None) or ""
        return str(raw).strip()

    @staticmethod
    def _call_queue_finish(
        finish_fn: Callable[..., Any],
        attempt: Any,
        *,
        retry_reason: str | None,
        receipt_confirmed: bool,
        audit_event_id: str | None,
    ) -> Any:
        """兼容新旧 QueueAttemptSettlementPort.finish_attempt 签名（协作 P1-10 / P1-13）。"""
        try:
            sig = inspect.signature(finish_fn)
            params = sig.parameters
            accepts_varkw = any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
            )
            kwargs: dict[str, Any] = {"retry_reason": retry_reason}
            if accepts_varkw or "receipt_confirmed" in params:
                kwargs["receipt_confirmed"] = receipt_confirmed
            if accepts_varkw or "audit_event_id" in params:
                kwargs["audit_event_id"] = audit_event_id
            return finish_fn(attempt, **kwargs)
        except (TypeError, ValueError):
            return finish_fn(attempt, retry_reason=retry_reason)

    def _verify_hall_result_source(
        self, res: HallQueryResult, kb_site_id: str
    ) -> tuple[bool, str, str]:
        """协作 P1-06：核验大厅问答站点归属与文档来源；无法核验时必须拒播并转人工。

        返回 (verified, source_doc, failure_reason)。
        """
        if kb_site_id and kb_site_id != "*" and kb_site_id != self.config.site_id:
            return (
                False,
                "",
                f"知识库绑定站点（{kb_site_id}）与当前编排站点（{self.config.site_id}）不一致",
            )
        res_site = (getattr(res, "site_id", "") or "").strip()
        if res_site and res_site != "*" and res_site != self.config.site_id:
            return (
                False,
                "",
                f"问答结果站点（{res_site}）与当前编排站点（{self.config.site_id}）不一致",
            )
        ids = [d.strip() for d in (res.matched_doc_ids or []) if isinstance(d, str) and d.strip()]
        selected = (res.selected_doc_id or "").strip()
        if not ids:
            return False, "", "问答结果缺少已审核命中文档来源（matched_doc_ids 为空）"
        if selected:
            if selected not in ids:
                return (
                    False,
                    "",
                    f"问答结果 selected_doc_id（{selected}）不在命中文档集合内，来源无法核验",
                )
            source_doc = selected
        elif len(ids) == 1:
            source_doc = ids[0]
        else:
            return (
                False,
                "",
                "多候选命中但未提供明确的 selected_doc_id，来源无法核验",
            )
        mapped = self.config.hall_doc_audio_map.get(source_doc, "").strip()
        explicit = (res.offline_audio_file or "").strip()
        if mapped and explicit and mapped != explicit:
            return (
                False,
                "",
                f"文档 {source_doc} 的音频映射与返回音频文件冲突，来源无法核验",
            )
        return True, source_doc, ""

    def handle_hall_query(self, req: HallQueryRequest) -> HallQueryResult:
        """车管大厅窗口业务辅助办理（WH-B1 + 协作 P1-06）：直接调用即核验站点与来源，越界或无法核验必拒播转人工。"""
        with self._lock:
            self._assert_auto_ready_locked()
            if self._hall_kb is None:
                raise RuntimeError("未注入 HallKnowledgePort（由汪佩琦 src/hall_service/ 实现）")
            hall_kb = self._hall_kb
            epoch = self._state_epoch
        self._assert_audit_writable()
        with self._lock:
            self._assert_not_preempted_locked(epoch)

        kb_site_id = self._extract_kb_site_id(hall_kb)
        fallback_text = "该事项涉及人工审核或超出当前审核知识库范围，请前往咨询台由工作人员为您办理确认。"
        fallback_audio = self.config.hall_fallback_audio_file.strip()
        source_verified = True

        # 编排侧直接调用即检查知识库站点归属（协作 P1-10 对接汪佩琦 PR #42：优先 supports_site + query_approved_kb_for_site）
        supports_site_fn = getattr(hall_kb, "supports_site", None)
        site_supported = True
        if callable(supports_site_fn):
            try:
                site_supported = bool(supports_site_fn(self.config.site_id))
            except Exception:
                site_supported = False
        site_conflict = bool(kb_site_id and kb_site_id != "*" and kb_site_id != self.config.site_id)

        if site_conflict or not site_supported:
            source_verified = False
            res = HallQueryResult(
                answer_text=fallback_text,
                confidence=0.0,
                matched_doc_ids=[],
                selected_doc_id="",
                checklist_items=[],
                needs_human_review=True,
                fallback_reason=(
                    f"知识库绑定站点（{kb_site_id}）与当前站点（{self.config.site_id}）不一致，拒播转人工"
                    if site_conflict
                    else f"知识库不支持当前站点（{self.config.site_id}）或本站无已审核条目，拒播转人工"
                ),
                offline_audio_file="",
                site_id=self.config.site_id,
            )
        else:
            # 慢检索/BGE 推理放在锁外，确保急停零阻塞；优先使用带可信站点的受控检索入口
            query_for_site_fn = getattr(hall_kb, "query_approved_kb_for_site", None)
            if callable(query_for_site_fn):
                res = query_for_site_fn(
                    req, self.config.fallback_threshold, site_id=self.config.site_id
                )
            else:
                res = hall_kb.query_approved_kb(req, threshold=self.config.fallback_threshold)
            need_fallback = res.needs_human_review or res.confidence < self.config.fallback_threshold
            fallback_reason = res.fallback_reason or "置信度低于阈值或涉及人工审核边界"
            if not need_fallback:
                verified, _src_doc, verify_reason = self._verify_hall_result_source(res, kb_site_id)
                if not verified:
                    source_verified = False
                    need_fallback = True
                    fallback_reason = verify_reason
            if need_fallback:
                # 转人工只允许使用本站统一兜底音频，绝不采信文档结果自带的业务音频
                res = HallQueryResult(
                    answer_text=fallback_text,
                    confidence=res.confidence,
                    matched_doc_ids=res.matched_doc_ids,
                    selected_doc_id="",
                    checklist_items=res.checklist_items,
                    needs_human_review=True,
                    fallback_reason=fallback_reason,
                    offline_audio_file=("" if not source_verified else fallback_audio),
                    site_id=self.config.site_id,
                )

        offline_file = (
            ""
            if (self.config.hall_audio_muted or not source_verified)
            else self._resolve_hall_offline_audio(res)
        )

        with self._lock:
            self._assert_not_preempted_locked(epoch)
            self._active_publicity_phase = None
            self._active_publicity_channels.clear()
            self._scene = SceneMode.HALL_SERVICE

        if not source_verified:
            # 协作 P1-06：问答来源或站点归属无法核验时严格拒播并转人工（零语音派发）
            ok, trace_id, audio_mode = False, "", "source_unverified_blocked"
        elif self.config.hall_audio_muted:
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
            if self._is_preempted_locked(epoch):
                preempted = True
            else:
                scene_after = self._scene
        if preempted:
            self._handle_preempted_late_stop(
                epoch,
                now_ms=req.timestamp_ms,
                category="hall_query",
                late_trace_id=trace_id if ok else "",
            )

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
        audio_accepted_meta: bool | None
        if self.config.hall_audio_muted or audio_mode == "unconfirmed":
            audio_accepted_meta = None
        elif not source_verified:
            audio_accepted_meta = False
        else:
            audio_accepted_meta = bool(ok)
        hall_meta: dict[str, object] = {
            "confidence": res.confidence,
            "audio_mode": audio_mode,
            "audio_accepted": audio_accepted_meta,
            "docs": res.matched_doc_ids,
            "selected_doc_id": res.selected_doc_id,
            "source_verified": source_verified,
            "kb_site_id": redact_audit_text(kb_site_id),
            "result_site_id": redact_audit_text(getattr(res, "site_id", "") or ""),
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
            human_review_required=(
                res.needs_human_review or hall_result in ("AUDIO_TOO_LONG", "UNCONFIRMED")
            ),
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
                    self._active_publicity_channels.clear()
                    self._scene = SceneMode.HALL_SERVICE
            except Exception:
                if use_tracking and attempt is not None:
                    self._call_queue_finish(
                        finish_fn,
                        attempt,
                        retry_reason="INTERRUPTED",
                        receipt_confirmed=False,
                        audit_event_id=None,
                    )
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
                    if self._is_preempted_locked(epoch):
                        preempted = True
                    else:
                        scene_after = self._scene
                if preempted:
                    self._handle_preempted_late_stop(
                        epoch,
                        now_ms=now_ms,
                        category="queue_call",
                        late_trace_id=trace_id if ok else "",
                    )
            except Exception:
                if use_tracking and attempt is not None:
                    # H02 + P1-10/P1-13：音频端已受理播报（ok=True）或受理不明（unconfirmed）后发生抢占，
                    # 经唯一结算入口按 UNCONFIRMED 结算以便现场经看板人工结案去重，而非按 INTERRUPTED 阻断结案。
                    self._call_queue_finish(
                        finish_fn,
                        attempt,
                        retry_reason="UNCONFIRMED" if (ok or audio_unconfirmed) else "INTERRUPTED",
                        receipt_confirmed=False,
                        audit_event_id=None,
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
            if use_tracking and attempt is not None:
                if persisted:
                    retry_reason = None if ok else ("UNCONFIRMED" if audio_unconfirmed else "AUDIO_FAIL")
                    self._call_queue_finish(
                        finish_fn,
                        attempt,
                        retry_reason=retry_reason,
                        receipt_confirmed=ok,
                        audit_event_id=entry.event_id,
                    )
                else:
                    # 审计回执落盘失败：留票且标记未确认，绝不静默丢票或误标已确认
                    self._call_queue_finish(
                        finish_fn,
                        attempt,
                        retry_reason="UNCONFIRMED" if (ok or audio_unconfirmed) else "AUDIO_FAIL",
                        receipt_confirmed=False,
                        audit_event_id=None,
                    )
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
            compensation_failed = False
            compensation_reset_ok: bool | None = None
            if reminder_unit is not None:
                with self.executor.cancel_scope(lambda: self._is_preempted(epoch)):
                    receipt = self.executor.execute_unit(
                        reminder_unit,
                        network_online=(self.config.network_mode == "online_lan"),
                    )
                vision_preempted = False
                with self._lock:
                    if self._is_preempted_locked(epoch):
                        vision_preempted = True
                    elif receipt.motion_accepted or receipt.audio_accepted:
                        # P1-07 / P1-08 / #35：视觉提醒已替换底层通道，一次性结算旧宣传工时（不重复计时）；
                        # 单通道接替仅移除对应旧通道，保留另一通道与旧相位以便切相双拒仍触发 phase_switch_cleanup。
                        self._settle_replaced_worken_locked(now_ms, receipt)
                        if receipt.motion_accepted:
                            self._active_publicity_channels.discard("motion")
                        if receipt.audio_accepted:
                            self._active_publicity_channels.discard("audio")
                        if not self._active_publicity_channels:
                            self._active_publicity_phase = None
                        if receipt.compensation_reset_ok is False:
                            compensation_failed = True
                            self._settle_stop_locked(
                                remaining_nav=[],
                                sw_ok=None,
                                escalate_to_fault=True,
                                motion_ok=False,
                            )
                        scene_after = self._scene
                if vision_preempted:
                    self._handle_preempted_late_stop(
                        epoch,
                        now_ms=now_ms,
                        category="vision_event",
                        late_trace_id=receipt.trace_id if receipt.audio_accepted else "",
                        late_motion_id=(
                            reminder_unit.motion_id
                            if (receipt.motion_accepted and receipt.compensation_reset_ok is not True)
                            else ""
                        ),
                    )
                trace_id = receipt.trace_id
                audio_triggered = receipt.audio_accepted
                motion_triggered = receipt.motion_accepted
                compensation_reset_ok = receipt.compensation_reset_ok

            reminder_delivered = audio_triggered or motion_triggered
            if compensation_failed:
                summary = (
                    f"识别模拟事件 {event.event_type.value}（区域 {event.zone_id}），"
                    "提醒动作已受理但音频失败且补偿复位未确认，已锁定转人工"
                )
            elif reminder_unit is None:
                summary = f"识别模拟事件 {event.event_type.value}（区域 {event.zone_id}），未配置专属提醒素材仅登记人工复核"
            elif reminder_delivered:
                summary = f"识别模拟事件 {event.event_type.value}（区域 {event.zone_id}）并输出对应安全提醒"
            else:
                summary = f"识别模拟事件 {event.event_type.value}（区域 {event.zone_id}），安全提醒动作与语音均未受理，需人工关注"
            self._log(
                now_ms=now_ms,
                category="vision_event",
                summary=summary,
                result="STOP_INCOMPLETE" if compensation_failed else "PENDING_HUMAN_REVIEW",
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
                    "compensation_reset_ok": compensation_reset_ok,
                },
                scene_override=scene_after,
            )
        return accepted

    def dispatch_patrol_waypoint(
        self, map_id: int, target_id: int, operator_id: str, now_ms: int
    ) -> tuple[bool, str]:
        """下发单段自主巡逻导航目标点（A03/A05 + P0-03 + P0-06：登记在途提交、原子接管迟到撤销，杜绝双活跃任务）。"""
        with self._lock:
            self._assert_auto_ready_locked()
            if self._nav_dispatches_in_flight:
                raise RuntimeError("已有巡逻导航正在提交，旧任务归属未定前禁止并发派发第二笔导航")
            epoch = self._state_epoch
        self._assert_audit_writable()
        # P1-04 + P0-03：慢审计可写性检查返回后、派发导航前在锁内二次核验并原子登记在途提交
        with self._lock:
            self._assert_not_preempted_locked(epoch)
            if self._nav_dispatches_in_flight:
                raise RuntimeError("已有巡逻导航正在提交，旧任务归属未定前禁止并发派发第二笔导航")
            self._nav_dispatch_seq += 1
            dispatch_seq = self._nav_dispatch_seq
            self._nav_dispatches_in_flight[dispatch_seq] = epoch

        try:
            ok, task_id = self._nav.navigate_to_goal(map_id=map_id, target_id=target_id, task_id=0)
        except Exception:
            with self._lock:
                self._nav_dispatches_in_flight.pop(dispatch_seq, None)
            raise

        valid_task_id = isinstance(task_id, str) and bool(task_id.strip())
        normalized_id = task_id.strip() if valid_task_id else ""

        # P0-03：单临界区原子完成“退出在途提交 + 校验抢占 + 登记任务或登记迟到撤销在途”，绝不出现空窗与双活跃任务
        need_cancel = False
        stale_preempted = False
        cancel_op_seq: int | None = None
        with self._lock:
            self._nav_dispatches_in_flight.pop(dispatch_seq, None)
            if self._is_preempted_locked(epoch):
                stale_preempted = True
                if ok and normalized_id:
                    need_cancel = True
                    self._stop_in_flight += 1
                    cancel_op_seq = self._next_stop_seq_locked()
                elif ok and not valid_task_id:
                    unknown_seq = self._next_stop_seq_locked()
                    self._settle_stop_locked(
                        remaining_nav=[],
                        sw_ok=None,
                        escalate_to_fault=True,
                        unknown_nav_added_seq=unknown_seq,
                    )
            elif ok and valid_task_id:
                self._active_publicity_phase = None
                self._active_publicity_channels.clear()
                self._scene = SceneMode.PATROL
                if normalized_id not in self._active_nav_tasks:
                    self._active_nav_tasks.append(normalized_id)
            elif ok and not valid_task_id:
                # A05 + P0-06：底层已受理但缺少有效 task_id，带单调序号锁定未知导航，防止早先 sw_ok 误清
                unknown_seq = self._next_stop_seq_locked()
                self._settle_stop_locked(
                    remaining_nav=[],
                    sw_ok=None,
                    escalate_to_fault=True,
                    unknown_nav_added_seq=unknown_seq,
                )
            scene_after = self._scene
            unconfirmed_reason = self._stop_unconfirmed_reason

        if stale_preempted:
            if need_cancel:
                assert cancel_op_seq is not None
                cancelled = False
                try:
                    cancelled = self._nav.cancel_task(normalized_id) is True
                except Exception:
                    cancelled = False
                finally:
                    with self._lock:
                        self._stop_in_flight = max(0, self._stop_in_flight - 1)
                        if cancelled:
                            self._active_nav_tasks = [
                                t for t in self._active_nav_tasks if t != normalized_id
                            ]
                            self._settle_stop_locked(
                                remaining_nav=[],
                                cancelled_nav=[normalized_id],
                                nav_checked=True,
                                sw_ok=None,
                                escalate_to_fault=False,
                                op_seq=cancel_op_seq,
                            )
                        else:
                            if normalized_id not in self._active_nav_tasks:
                                self._active_nav_tasks.append(normalized_id)
                            self._settle_stop_locked(
                                remaining_nav=[normalized_id],
                                cancelled_nav=[],
                                nav_checked=True,
                                sw_ok=None,
                                escalate_to_fault=True,
                                op_seq=cancel_op_seq,
                            )
            with self._lock:
                self._assert_not_preempted_locked(epoch)
            raise RuntimeError("执行期间发生控制状态切换或停机，迟到的导航回执已中止")

        if ok and not valid_task_id:
            self._log(
                now_ms=now_ms,
                category="patrol_nav",
                summary=f"巡逻导航回执缺少有效 task_id（map={map_id}, target={target_id}），已锁定故障待核清",
                result="UNCONFIRMED",
                human_review_required=True,
                human_annotation=f"操作员 {operator_id} 启动巡逻点位未确认",
                metadata={"task_id": "", "stop_unconfirmed_reason": unconfirmed_reason},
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
        # P2-04 / 协作 P1-09 / #34：严格要求快照携带采集绑定 source_site_id，并分别核对预期站点、快照来源、标定来源
        expected_site_id = self.config.site_id
        snapshot_source_site_id = (getattr(snapshot, "source_site_id", "") or "").strip()
        calibration_site_id = (
            getattr(perception, "bound_site_id", "")
            or getattr(getattr(perception, "scene", None), "source_site_id", "")
            or getattr(getattr(perception, "scene", None), "scene_id", "")
            or getattr(perception, "site_id", "")
            or ""
        ).strip()

        missing_snapshot_source = not snapshot_source_site_id
        calibration_conflict = bool(calibration_site_id) and (
            snapshot_source_site_id != calibration_site_id
        )
        snapshot_site_mismatch = (not missing_snapshot_source) and (
            snapshot_source_site_id != expected_site_id
        )
        calibration_site_mismatch = bool(calibration_site_id) and (
            calibration_site_id != expected_site_id
        )
        source_invalid = (
            missing_snapshot_source
            or calibration_conflict
            or snapshot_site_mismatch
            or calibration_site_mismatch
        )

        safe_expected_site = redact_audit_text(expected_site_id)
        safe_snapshot_site = redact_audit_text(snapshot_source_site_id)
        safe_calibration_site = redact_audit_text(calibration_site_id)

        matched_plans = [
            p
            for p in plans
            if (not p.intersection_id.strip()) or (p.intersection_id.strip() == req_intersection)
        ]
        # V03 + P2-04 + #34：来源缺失、快照与标定冲突、跨站错配或路口错配时绝不输出正常方案，直接降级转人工
        if (
            source_invalid
            or (not req_intersection)
            or (snap_intersection != req_intersection)
            or (not matched_plans)
        ):
            if missing_snapshot_source:
                plan_name = "车流快照缺少来源站点，暂不推荐"
                rationale = (
                    f"车流快照未携带采集绑定 source_site_id（预期站点={safe_expected_site}，"
                    f"已知标定站点={safe_calibration_site or '空'}），"
                    "已拒绝输出模拟配时建议与效果估计，请人工复核感知采集来源绑定；"
                    "仅用于本地模拟验证，禁止接入真实信号控制系统。"
                )
                audit_summary = (
                    f"车流快照来源站点为空，降级转人工"
                    f"（expected={safe_expected_site}, snapshot=空, calibration={safe_calibration_site or '空'}）"
                )
                audit_result = "SNAPSHOT_SOURCE_MISSING"
            elif calibration_conflict and not snapshot_site_mismatch:
                plan_name = "快照来源与感知标定站点冲突，暂不推荐"
                rationale = (
                    f"车流快照来源（{safe_snapshot_site}）与感知已知标定站点（{safe_calibration_site}）冲突"
                    f"（当前编排站点={safe_expected_site}），"
                    "已拒绝输出模拟配时建议与效果估计，请人工复核感知标定绑定后重试；"
                    "仅用于本地模拟验证，禁止接入真实信号控制系统。"
                )
                audit_summary = (
                    f"快照来源与标定站点冲突，降级转人工"
                    f"（expected={safe_expected_site}, snapshot={safe_snapshot_site}, calibration={safe_calibration_site}）"
                )
                audit_result = "SOURCE_CALIBRATION_CONFLICT"
            elif source_invalid:
                plan_name = "感知来源站点与当前编排站点不一致，暂不推荐"
                rationale = (
                    f"感知来源站点与当前编排站点冲突（当前站点={safe_expected_site}，"
                    f"快照来源={safe_snapshot_site or '空'}，标定来源={safe_calibration_site or '空'}），"
                    "已拒绝输出模拟配时建议与效果估计，请人工复核感知标定与帧源绑定后重试；"
                    "仅用于本地模拟验证，禁止接入真实信号控制系统。"
                )
                audit_summary = (
                    f"感知来源站点不匹配，降级转人工"
                    f"（expected={safe_expected_site}, snapshot={safe_snapshot_site or '空'}, calibration={safe_calibration_site or '空'}）"
                )
                audit_result = "SITE_SOURCE_MISMATCH"
            else:
                plan_name = "路口与离线方案库不匹配，暂不推荐"
                rationale = (
                    f"请求或车流快照路口（{req_intersection or '空'}/{snap_intersection or '空'}）"
                    "与已加载离线配时方案库归属不一致，未生成配时建议与效果估计，请人工复核；"
                    "仅用于本地模拟验证，禁止接入真实信号控制系统。"
                )
                audit_summary = (
                    f"路口归属不匹配，降级转人工（request={req_intersection}, snapshot={snap_intersection}）"
                )
                audit_result = "INTERSECTION_MISMATCH"

            rec = TimingRecommendation(
                intersection_id=req_intersection or snap_intersection or "UNKNOWN",
                recommended_plan_id="NO_VALID_DATA",
                recommended_plan_name=plan_name,
                rationale=rationale,
                simulation_only=True,
                estimated_queue_reduction_pct=0.0,
            )
            verify_timing_recommendation(rec)
            with self._lock:
                self._assert_not_preempted_locked(epoch)
                self._active_publicity_phase = None
                self._active_publicity_channels.clear()
                self._scene = SceneMode.TRAFFIC_TIMING
                scene_after = self._scene
            self._log(
                now_ms=now_ms,
                category="traffic_timing_recommendation",
                summary=audit_summary,
                result=audit_result,
                human_review_required=True,
                metadata={
                    "intersection_id": redact_audit_text(req_intersection),
                    "snapshot_intersection_id": redact_audit_text(snap_intersection),
                    "expected_site_id": safe_expected_site,
                    "snapshot_source_site_id": safe_snapshot_site,
                    "calibration_site_id": safe_calibration_site,
                    "source_site_id": safe_snapshot_site or safe_calibration_site,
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
            self._active_publicity_channels.clear()
            self._scene = SceneMode.TRAFFIC_TIMING
            scene_after = self._scene

        self._log(
            now_ms=now_ms,
            category="traffic_timing_recommendation",
            summary=f"推荐模拟配时方案：{rec.recommended_plan_name}（{rec.recommended_plan_id}）",
            result="SIMULATION_ONLY",
            human_review_required=True,
            metadata={
                "intersection_id": redact_audit_text(req_intersection),
                "expected_site_id": safe_expected_site,
                "snapshot_source_site_id": safe_snapshot_site,
                "calibration_site_id": safe_calibration_site,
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

        - 若安全端口自身具备单调时钟限频（如 A3USafetyAdapter 或 SafetySnapshotPort）或由监督器完成探活（force_consume=True），
          直接消费底层受控快照，绝不因墙钟抖动或墙钟回拨漏掉已读到的瞬时告警（P0-01 / #31）。
        - 纯内存无自限频端口在墙钟正常前进时保留 5 s 门控，遇墙钟回拨时重置基准避免永久跳过。
        """
        min_gap_ms = int(self.config.polling_guard.alert_poll_interval_sec * 1000)
        has_port_gate = bool(
            getattr(self._safety, "has_internal_rate_limit", False)
            or callable(getattr(self._safety, "get_safety_snapshot", None))
            or hasattr(self._safety, "_hds_gate")
        )
        with self._lock:
            if not force_consume and not has_port_gate and self._last_safety_poll_ms is not None:
                delta_ms = now_ms - self._last_safety_poll_ms
                if 0 <= delta_ms < min_gap_ms:
                    return self._scene == SceneMode.ESTOP
            self._last_safety_poll_ms = now_ms

        estop_clear, alerts_clear, reason, risk_kind, alert_sig, need_sw, snap_seq, sw_evt, hw_evt = (
            self._inspect_safety_state()
        )
        if not (estop_clear and alerts_clear):
            return self._lock_on_safety_risk(
                risk_kind=risk_kind,
                reason=reason,
                alert_signature=alert_sig,
                need_software_estop=need_sw,
                now_ms=now_ms,
                snapshot_seq=snap_seq,
                sw_event_id=sw_evt,
                hw_event_id=hw_evt,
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
        """最高优先级急停（P0-06）：立即锁定状态并按 op_seq 分通道独立停止软件急停、语音、动作与活跃导航。"""
        with self._lock:
            self._scene = SceneMode.ESTOP
            self._owner = ControlOwner.HUMAN
            self._active_publicity_phase = None
            self._active_publicity_channels.clear()
            active_worken = self._pop_active_worken_locked()
            self._state_epoch += 1
            self._stop_in_flight += 1
            op_seq = self._next_stop_seq_locked()
            sw_seq = op_seq
            has_nav = bool(self._active_nav_tasks)
            if safety_signature is not None:
                self._latched_safety_signature = safety_signature
            if trigger_software:
                self._latched_sw_estop_sent = True

        sw_ok = not trigger_software
        stop_info: dict[str, bool] = {}
        nav_all_cancelled = False
        remaining_nav: list[str] = []
        cancelled_nav: list[str] = []
        try:
            if trigger_software:
                try:
                    sw_ok = self._safety.trigger_software_estop() is True
                except Exception:
                    sw_ok = False
            stop_info = self.executor.stop_immediately()
            nav_all_cancelled, remaining_nav, cancelled_nav = self._cancel_tracked_nav_tasks()
        finally:
            motion_audio_ok = self._stop_info_confirmed(stop_info)
            self._finalize_worken_settlement(active_worken, now_ms, stop_confirmed=motion_audio_ok)
            tts_ok, hal_ok, motion_ok = self._extract_channel_results(
                stop_info, mark_missing_failed=not motion_audio_ok
            )
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                self._settle_stop_locked(
                    remaining_nav=remaining_nav,
                    cancelled_nav=cancelled_nav,
                    nav_checked=True,
                    sw_ok=sw_ok if trigger_software else None,
                    escalate_to_fault=False,
                    op_seq=op_seq,
                    sw_seq=sw_seq,
                    tts_ok=tts_ok,
                    hal_ok=hal_ok,
                    motion_ok=motion_ok,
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
        """人工接管控制权（P0-06）：立即停止自动执行并按 op_seq 分通道独立结算。"""
        with self._lock:
            if self._scene == SceneMode.ESTOP:
                return
            self._owner = ControlOwner.HUMAN
            self._scene = SceneMode.MANUAL_OVERRIDE
            self._active_publicity_phase = None
            self._active_publicity_channels.clear()
            active_worken = self._pop_active_worken_locked()
            self._state_epoch += 1
            self._stop_in_flight += 1
            op_seq = self._next_stop_seq_locked()
            has_nav = bool(self._active_nav_tasks)

        stop_info: dict[str, bool] = {}
        nav_all_cancelled = False
        remaining_nav: list[str] = []
        cancelled_nav: list[str] = []
        try:
            stop_info = self.executor.stop_immediately()
            nav_all_cancelled, remaining_nav, cancelled_nav = self._cancel_tracked_nav_tasks()
        finally:
            motion_audio_ok = self._stop_info_confirmed(stop_info)
            self._finalize_worken_settlement(active_worken, now_ms, stop_confirmed=motion_audio_ok)
            tts_ok, hal_ok, motion_ok = self._extract_channel_results(
                stop_info, mark_missing_failed=not motion_audio_ok
            )
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                self._settle_stop_locked(
                    remaining_nav=remaining_nav,
                    cancelled_nav=cancelled_nav,
                    nav_checked=True,
                    sw_ok=None,
                    escalate_to_fault=False,
                    op_seq=op_seq,
                    tts_ok=tts_ok,
                    hal_ok=hal_ok,
                    motion_ok=motion_ok,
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

    def _recheck_ports_for_recovery(self, failed_ports: set[str]) -> tuple[bool, set[str], dict[str, str]]:
        """P1-04：恢复前逐项复检自检失败端口及 hardware 模式硬条件，任一仍故障不得仅凭告警清空恢复。"""
        def _safe_health(fn: Callable[[], Any]) -> bool:
            try:
                return bool(fn())
            except Exception:
                return False

        port_checks: dict[str, Callable[[], bool]] = {
            "motion": lambda: _safe_health(self._motion.health_check),
            "audio": lambda: _safe_health(self._audio.health_check),
            "nav": lambda: _safe_health(self._nav.health_check),
            "audit_log": lambda: _safe_health(self._audit.health_check),
            "perception": lambda: _safe_health(self._perception.health_check) if self._perception else True,
        }
        if self._offline_speech is not None:
            port_checks["offline_speech"] = lambda: _safe_health(self._offline_speech.health_check)

        keys_to_check = (
            set(port_checks.keys())
            if self.config.mode == "hardware"
            else (set(failed_ports) & set(port_checks.keys()))
        )
        still_failed: set[str] = set()
        details: dict[str, str] = {}
        for key in sorted(keys_to_check):
            if not port_checks[key]():
                still_failed.add(key)
                details[key] = f"端口 {key} 健康检查仍未恢复"

        if self.config.mode == "hardware":
            with self._lock:
                hw_issues = self._evaluate_hardware_readiness(allow_attached_prestart=False)
            for hw_key, hw_reason in hw_issues.items():
                still_failed.add(hw_key)
                details[hw_key] = hw_reason

        return (len(still_failed) == 0), still_failed, details

    def confirm_recovery(self, operator_id: str, note: str, now_ms: int) -> bool:
        """人工确认恢复（P0-02 / P0-03 / P1-03 / P1-04）：全程封锁恢复窗口、危险即刻锁定发软急停、必重验故障端口。"""
        if not operator_id.strip():
            raise ValueError("恢复自动作业必须提供授权操作员编号")

        with self._lock:
            epoch_before = self._state_epoch
            stop_block_reason = ""
            if self._stop_in_flight > 0:
                stop_block_reason = "停机操作仍在执行中"
            elif self._self_check_in_flight > 0:
                stop_block_reason = "启动自检仍在执行中"
            elif self._nav_dispatches_in_flight:
                stop_block_reason = "存在归属未定的在途导航提交，等待确认或撤销结算"
            elif self._stop_unconfirmed_reason:
                stop_block_reason = f"停机未完全确认（{self._stop_unconfirmed_reason}）"
            scene_now = self._scene
            if not stop_block_reason:
                # 进入恢复核查即原子封锁业务派发窗口（防止读到告警前/锁定前抢派任务）
                self._recovery_in_flight += 1
                failed_ports_snapshot = set(self._failed_self_check_ports)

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

        try:
            estop_clear, alerts_clear, safety_reason, risk_kind, alert_sig, need_sw, snap_seq, sw_evt, hw_evt = (
                self._inspect_safety_state()
            )
            if not (estop_clear and alerts_clear):
                # P0-02：无论当前处于何种状态（含 IDLE/PAUSED/FAULT/MANUAL_OVERRIDE），一旦检出危险立即锁定 ESTOP 并按需请求软件急停、取消旧任务
                self._lock_on_safety_risk(
                    risk_kind=risk_kind,
                    reason=safety_reason,
                    alert_signature=alert_sig,
                    need_software_estop=need_sw,
                    now_ms=now_ms,
                    operator_id=operator_id,
                    snapshot_seq=snap_seq,
                    sw_event_id=sw_evt,
                    hw_event_id=hw_evt,
                )
                self._safe_log(
                    now_ms=now_ms,
                    category="recovery_blocked",
                    summary=f"恢复被拒绝：{safety_reason}",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {operator_id} 尝试恢复失败",
                    scene_override=SceneMode.ESTOP,
                )
                return False

            # P1-04：音频等自检失败端口或 hardware 硬条件未恢复时，单凭告警清空绝不放行
            if failed_ports_snapshot or self.config.mode == "hardware":
                ports_ok, still_failed, fail_details = self._recheck_ports_for_recovery(
                    failed_ports_snapshot
                )
                if not ports_ok:
                    with self._lock:
                        self._failed_self_check_ports = set(still_failed)
                        self._self_check_passed = False
                        scene_now = self._scene
                    summary_detail = "；".join(fail_details.values())
                    self._safe_log(
                        now_ms=now_ms,
                        category="recovery_blocked",
                        summary=f"恢复被拒绝：依赖端口或硬件启动条件仍未恢复（{summary_detail}）",
                        result="REJECTED",
                        human_review_required=True,
                        human_annotation=f"操作员 {operator_id} 尝试恢复被端口复检拦截",
                        metadata={"failed_ports": sorted(still_failed), "details": fail_details},
                        scene_override=scene_now,
                    )
                    return False

            with self._lock:
                # 严格比较完整控制版本、停机确认态、自检与在途导航：核查期间发生任何新切换均拒绝恢复
                if (
                    self._state_epoch != epoch_before
                    or self._stop_in_flight > 0
                    or self._self_check_in_flight > 0
                    or bool(self._nav_dispatches_in_flight)
                    or bool(self._stop_unconfirmed_reason)
                ):
                    blocked = True
                    scene_after = self._scene
                else:
                    self._scene = SceneMode.IDLE
                    self._owner = ControlOwner.AUTO
                    self._active_publicity_phase = None
                    self._active_publicity_channels.clear()
                    self._failed_self_check_ports.clear()
                    self._self_check_passed = True
                    self._latched_safety_signature = None
                    self._latched_sw_estop_sent = False
                    self._latched_sw_event_id = None
                    self._latched_hw_event_id = None
                    self._state_epoch += 1
                    blocked = False
                    scene_after = SceneMode.IDLE
        finally:
            with self._lock:
                self._recovery_in_flight = max(0, self._recovery_in_flight - 1)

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
