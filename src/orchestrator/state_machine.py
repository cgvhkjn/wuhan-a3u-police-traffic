"""队长核心模块：多场景任务状态机与安全仲裁引擎（MissionOrchestrator）。"""

from __future__ import annotations

from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
import inspect
import threading
import time
import uuid
import weakref
from dataclasses import dataclass
from typing import Any, Callable, Iterator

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
    NavTaskState,
    QueueCallRecord,
    QueueSource,
    SafetySnapshot,
    SceneMode,
    SelfCheckReport,
    SignalLampState,
    SiteConfig,
    TimingPlanOption,
    TimingRecommendation,
    UnknownNavClearanceEvidence,
    VisionEvent,
)
from contracts.ports import (
    AuditLogPort,
    HallKnowledgePort,
    HallKnowledgeSitePort,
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
    redact_audit_value,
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

# P0-R01 / P1-R17：禁止以匿名/占位默认身份绕过人工恢复确认
_UNTRUSTED_DEFAULT_OPERATORS: frozenset[str] = frozenset(
    {
        "",
        "default",
        "operator",
        "anonymous",
        "guest",
        "unknown",
        "unknown_operator",
        "dashboard",
        "dashboard_operator",
        "web",
        "auto",
        "system",
        "admin",
    }
)

# C08：拒绝无核查实质内容的敷衍短语或仅称“超时/已发停止/空闲”的无效核销依据
_INSUFFICIENT_NAV_EVIDENCE_PHRASES: frozenset[str] = frozenset(
    {
        "",
        "ok",
        "done",
        "cleared",
        "timeout",
        "idle",
        "note",
        "超时",
        "导航超时",
        "已发停止",
        "停止指令已发出",
        "已发送停止指令",
        "空闲",
        "一次空闲状态",
        "备注",
        "确认",
        "核清",
        "已核清",
        "人工确认",
    }
)
_NAV_EVIDENCE_KEYWORDS: tuple[str, ...] = (
    "核实",
    "确认",
    "核查",
    "查验",
    "查询",
    "已停",
    "停稳",
    "停止",
    "未受理",
    "未执行",
    "终止",
    "取消",
    "无活动",
    "verified",
    "confirmed",
    "stopped",
    "terminated",
    "cancelled",
    "not accepted",
)


def _is_valid_unknown_nav_evidence(evidence: str) -> bool:
    """C08：校验未知导航核销依据须具可追溯核查结论，拒绝空白、短敷衍词或仅称超时/已发停止。"""
    cleaned = (evidence or "").strip()
    if len(cleaned) < 6:
        return False
    lowered = cleaned.lower()
    if lowered in _INSUFFICIENT_NAV_EVIDENCE_PHRASES:
        return False
    if cleaned in ("停止指令已发出", "仅超时", "仅空闲状态", "已发停止指令"):
        return False
    if ("停止指令已发出" in cleaned or "已发停止" in cleaned) and not any(
        k in cleaned for k in ("核实", "确认", "核查", "查验", "已停", "停稳", "未受理", "终止")
    ):
        return False
    return any(k in lowered or k in cleaned for k in _NAV_EVIDENCE_KEYWORDS)

_SafetyInspectionTuple = tuple[
    bool,
    bool,
    str,
    str,
    tuple[str, ...],
    bool,
    int | None,
    str | None,
    str | None,
]


class _SafetyPortRateState:
    """P1-R20：按安全端口实例共享的单调时钟限频门控与最近一次已观察安全缓存。"""

    __slots__ = (
        "lock",
        "in_flight",
        "last_poll_mono_s",
        "last_poll_now_ms",
        "last_result",
        "last_result_mono_s",
        "__weakref__",
    )

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.in_flight: bool = False
        self.last_poll_mono_s: float | None = None
        self.last_poll_now_ms: int | None = None
        self.last_result: _SafetyInspectionTuple | None = None
        self.last_result_mono_s: float | None = None


_SAFETY_PORT_RATE_STATES_LOCK = threading.Lock()
_SAFETY_PORT_RATE_STATES: weakref.WeakKeyDictionary[Any, _SafetyPortRateState] = (
    weakref.WeakKeyDictionary()
)


def _get_safety_port_rate_state(port: Any, fallback: _SafetyPortRateState) -> _SafetyPortRateState:
    with _SAFETY_PORT_RATE_STATES_LOCK:
        try:
            state = _SAFETY_PORT_RATE_STATES.get(port)
            if state is None:
                state = _SafetyPortRateState()
                _SAFETY_PORT_RATE_STATES[port] = state
            return state
        except TypeError:
            return fallback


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
        recovery_authenticator: Callable[..., bool] | None = None,
        monotonic_fn: Callable[[], float] | None = None,
        max_vision_event_age_ms: int = 10_000,
        max_vision_event_future_skew_ms: int = 1_000,
        signal_recheck_threshold_ms: float = 5.0,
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
        self._recovery_authenticator = recovery_authenticator
        self._monotonic = monotonic_fn or time.monotonic
        self._max_vision_event_age_ms = max(0, int(max_vision_event_age_ms))
        self._max_vision_event_future_skew_ms = max(0, int(max_vision_event_future_skew_ms))
        self._signal_recheck_threshold_ms = max(0.0, float(signal_recheck_threshold_ms))
        self._fallback_rate_state = _SafetyPortRateState()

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
            admission_guard=self._assert_executor_allowed,
            allow_online_tts=(
                lambda: not (
                    (self.config.mode == "hardware" and self.config.network_mode != "online_lan")
                    or (self._offline_speech is not None and self.config.network_mode != "online_lan")
                )
            ),
        )

        self._lock = threading.RLock()
        self._hds_rate_lock = threading.Lock()
        self._state_epoch: int = 0
        self._stop_in_flight: int = 0
        self._self_check_in_flight: int = 0
        self._recovery_in_flight: int = 0
        self._nav_clearance_in_flight: int = 0
        self._self_check_passed: bool = config.mode != "hardware"
        self._failed_self_check_ports: set[str] = set()
        self._supervisor_ref: weakref.ref | None = None
        self._prestart_supervisor_var: ContextVar[Any] = ContextVar(
            "orch_prestart_supervisor", default=None
        )
        self._nav_dispatch_seq: int = 0
        self._nav_dispatches_in_flight: dict[int, int] = {}
        self._exec_dispatch_seq: int = 0
        self._exec_in_flight: dict[int, int] = {}
        self._stop_op_seq: int = 0
        self._stop_unconfirmed_reason: str = ""
        self._unconfirmed_sw_estop: bool = False
        self._sw_estop_fail_seq: int = 0
        self._unconfirmed_tts: bool = False
        self._tts_fail_seq: int = 0
        self._unconfirmed_tts_targets: dict[str, int] = {}
        self._unconfirmed_hal_audio: bool = False
        self._hal_audio_fail_seq: int = 0
        self._unconfirmed_motion_reset: bool = False
        self._motion_reset_fail_seq: int = 0
        self._unconfirmed_motion_targets: dict[str, int] = {}
        self._unconfirmed_extra_channels: dict[str, int] = {}
        self._unconfirmed_channels: bool = False
        self._unconfirmed_nav_tasks: set[str] = set()
        self._unconfirmed_nav_task_seqs: dict[str, int] = {}
        self._unconfirmed_unknown_nav: bool = False
        self._unknown_nav_seq: int = 0
        self._unknown_nav_event_id: str | None = None
        self._unknown_nav_adapter_event_id: str | None = None
        self._unknown_nav_adapter_snapshot: dict[str, Any] | None = None
        self._unknown_nav_target: dict[str, Any] | None = None
        self._scene: SceneMode = SceneMode.IDLE
        self._owner: ControlOwner = ControlOwner.AUTO
        self._active_nav_tasks: list[str] = []
        self._nav_task_states: dict[str, str] = {}
        self._nav_task_meta: dict[str, dict[str, Any]] = {}
        self._nav_running_logging: set[str] = set()
        self._last_nav_state_poll_mono_s: float | None = None
        self._has_explicit_monotonic: bool = monotonic_fn is not None
        self._active_publicity_phase: LampPhase | None = None
        self._active_publicity_channels: set[str] = set()
        self._active_worken_call_ms: int | None = None
        self._active_worken_start_ms: int | None = None
        self._active_worken_planned_ms: int = 0
        self._active_worken_start_unknown: bool = False
        self._last_safety_poll_ms: int | None = None
        self._last_hds_poll_mono_s: float | None = None
        self._last_hds_poll_now_ms: int | None = None
        self._last_safety_lock_mono_s: float | None = None
        self._latched_safety_signature: tuple[str, tuple[str, ...]] | None = None
        self._active_risk_tokens: set[tuple[str, str]] = set()
        self._risk_active_currently: bool = False
        self._latched_sw_estop_sent: bool = False
        self._latched_sw_event_id: str | None = None
        self._latched_hw_event_id: str | None = None
        self._safety_lock_in_progress: int = 0
        self._sw_estop_retry_in_flight: bool = False
        self._pending_hw_ack_ids: set[str] = set()
        self._pending_snap_ack_seqs: set[int] = set()
        self._active_recovery_event_id: str | None = None
        self._active_recovery_risk_version: int | None = None
        self._recovery_event_seq: int = 0
        self._require_explicit_recovery_event: bool = False
        self._sw_release_failed_events: set[str] = set()
        self._sw_release_issued_events: set[str] = set()
        self._max_seen_snapshot_seq: int = 0
        self._last_snapshot_fingerprint: tuple[Any, ...] | None = None
        self._seen_safety_event_ids: list[str] = []
        self._recent_vision_keys: dict[tuple[str, str, str], int] = {}
        self._max_vision_dedup_keys: int = 2048
        self._dispatched_queue_attempts: dict[int, weakref.ref] = {}
        self._windows = {w.window_id: w for w in config.windows}
        self.metrics = WorkenMetricsTracker()

        # P1-R13：核验队列既有站点与恢复存储绑定（异站或异库直接拒绝；未绑定时首次合法绑定）
        self._verify_or_bind_queue_store()

    def _verify_or_bind_queue_store(self) -> None:
        """P1-R13：核验队列绑定站点与恢复存储身份，防止已绑定异站队列被装入当前编排器错站取票。"""
        if self._queue is None:
            return
        existing_site_raw = (
            getattr(self._queue, "recovery_site_id", None)
            or getattr(self._queue, "bound_site_id", None)
            or getattr(self._queue, "site_id", None)
            or getattr(self._queue, "_site_id", None)
        )
        existing_site = (
            existing_site_raw.strip()
            if isinstance(existing_site_raw, str) and existing_site_raw.strip()
            else ""
        )
        existing_store = getattr(self._queue, "recovery_store", None)
        if existing_store is None:
            existing_store = getattr(self._queue, "_recovery_store", None)

        if existing_site and existing_site != self.config.site_id:
            raise ValueError(
                f"队列服务已绑定站点（{existing_site}），与当前编排站点（{self.config.site_id}）冲突，拒绝装配"
            )
        if existing_store is not None and existing_store is not self._audit:
            raise ValueError("队列服务已绑定其他恢复存储实例，与当前编排审计存储不一致，拒绝装配")

        if (
            existing_store is None
            and callable(getattr(self._queue, "bind_recovery_store", None))
            and callable(getattr(self._audit, "load_queue_recovery", None))
        ):
            self._queue.bind_recovery_store(self.config.site_id, self._audit)

    @contextmanager
    def _supervisor_prestart_scope(self, supervisor: Any) -> Iterator[None]:
        """P0-R09：将预启动主管豁免严格限定在绑定的 OrchestratorSupervisor.start() 启动自检期间。"""
        token = self._prestart_supervisor_var.set(supervisor)
        try:
            yield
        finally:
            self._prestart_supervisor_var.reset(token)

    def attach_supervisor(self, supervisor: Any) -> None:
        """P0-R09：绑定后台安全监控器引用，校验主管必须归属本实例且禁止重复挂接其他存活主管。"""
        owner_orch = getattr(supervisor, "orchestrator", None)
        if owner_orch is None:
            owner_orch = getattr(supervisor, "_orch", None)
        if owner_orch is not self:
            raise ValueError("拒绝挂接非本编排器实例归属的 OrchestratorSupervisor")
        with self._lock:
            existing = self._supervisor_ref() if self._supervisor_ref is not None else None
            if (
                existing is not None
                and existing is not supervisor
                and self._supervisor_instance_running(existing)
            ):
                raise RuntimeError("当前编排器已有其他存活监控器运行，禁止重复挂接")
            self._supervisor_ref = weakref.ref(supervisor)

    def detach_supervisor(self, supervisor: Any) -> None:
        with self._lock:
            if self._supervisor_ref is not None and self._supervisor_ref() is supervisor:
                self._supervisor_ref = None

    @staticmethod
    def _supervisor_instance_running(sup: Any) -> bool:
        """P0-R09：严格读取主管运行态；若 is_running 为方法则先调用，且仅承认字面布尔 True。"""
        attr = getattr(sup, "is_running", False)
        if callable(attr):
            try:
                attr = attr()
            except Exception:
                return False
        return attr is True

    def _is_supervisor_ready_locked(self, *, allow_attached_prestart: bool = False) -> bool:
        sup = self._supervisor_ref() if self._supervisor_ref is not None else None
        if sup is None:
            return False
        owner_orch = getattr(sup, "orchestrator", None)
        if owner_orch is None:
            owner_orch = getattr(sup, "_orch", None)
        if owner_orch is not self:
            return False
        if self._supervisor_instance_running(sup):
            return True
        if allow_attached_prestart and self._prestart_supervisor_var.get() is sup:
            return True
        return False

    def _evaluate_hardware_readiness_local_locked(
        self, *, allow_attached_prestart: bool = False
    ) -> dict[str, str]:
        """P0-R09 / P0-R11：锁内仅校验内存态硬件硬条件（不调用任何慢外部 I/O）。"""
        if self.config.mode != "hardware":
            return {}
        issues: dict[str, str] = {}
        if not self._actions:
            issues["approved_actions"] = "hardware 模式缺少审核动作表"
        else:
            bad_approvals = find_placeholder_action_approvals(self._actions)
            if bad_approvals:
                issues["approved_actions"] = (
                    f"hardware 模式禁止使用待确认审批占位动作：{', '.join(bad_approvals)}"
                )
        if self._hall_kb is None:
            issues["formal_hall_kb"] = "hardware 模式缺少正式审核知识库端口（HallKnowledgePort）"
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
        if not callable(getattr(self._safety, "health_check", None)) and not callable(
            getattr(self._safety, "get_safety_snapshot", None)
        ):
            issues["safety_monitor"] = "hardware 模式要求安全端口提供 health_check 或 get_safety_snapshot"
        elif not self._is_supervisor_ready_locked(allow_attached_prestart=allow_attached_prestart):
            issues["safety_monitor"] = (
                "hardware 模式要求归属本实例的 OrchestratorSupervisor 已启动运行持续安全监控"
            )
        return issues

    def _evaluate_hardware_kb_external(self) -> dict[str, str]:
        """P0-R09 / P0-R11：锁外核验正式审核知识库（绝不持 self._lock 调慢外部检查，且缺证明一律拒）。"""
        if self.config.mode != "hardware":
            return {}
        kb = self._hall_kb
        if kb is None:
            return {"formal_hall_kb": "hardware 模式缺少正式审核知识库端口（HallKnowledgePort）"}

        raw_demo = getattr(kb, "is_demo_only", False)
        if callable(raw_demo):
            try:
                raw_demo = raw_demo()
            except Exception:
                return {"formal_hall_kb": "hardware 模式知识库演示标记读取异常"}
        if raw_demo is True or getattr(kb, "_allow_unscoped", False) is True:
            return {"formal_hall_kb": "hardware 模式禁止使用 demo_only 演示知识库"}

        proof_attr = getattr(kb, "has_formal_review_proof", None)
        if proof_attr is not None:
            try:
                proof_ok = (proof_attr() if callable(proof_attr) else proof_attr) is True
            except Exception:
                proof_ok = False
            if not proof_ok:
                return {"formal_hall_kb": "hardware 模式知识库缺少有效正式审核证明"}

        kb_site_raw = getattr(kb, "site_id", None)
        if kb_site_raw is None:
            kb_site_raw = getattr(kb, "_site_id", None)
        kb_site = kb_site_raw.strip() if isinstance(kb_site_raw, str) else ""

        kb_supports_fn = getattr(kb, "supports_site", None)
        kb_supports_site: bool | None = None
        if callable(kb_supports_fn):
            try:
                kb_supports_site = kb_supports_fn(self.config.site_id) is True
            except Exception:
                kb_supports_site = False

        if kb_supports_site is False:
            return {
                "formal_hall_kb": (
                    f"hardware 模式知识库不支持当前站点（{self.config.site_id}）或缺少本站已审核条目"
                )
            }
        if kb_site and kb_site != "*" and kb_site != self.config.site_id:
            return {
                "formal_hall_kb": (
                    f"hardware 模式知识库绑定站点（{kb_site}）与当前站点（{self.config.site_id}）不一致"
                )
            }

        site_count_fn = getattr(kb, "site_doc_count", None)
        used_site_count = False
        doc_count: Any = None
        if callable(site_count_fn):
            used_site_count = True
            try:
                doc_count = site_count_fn(self.config.site_id)
            except Exception:
                doc_count = 0
        else:
            raw_dc = getattr(kb, "doc_count", None)
            if callable(raw_dc):
                try:
                    doc_count = raw_dc()
                except Exception:
                    doc_count = 0
            else:
                doc_count = raw_dc

        has_positive_count = (type(doc_count) is int and doc_count > 0)
        has_site_proof = (kb_supports_site is True) or (kb_site == self.config.site_id)

        # C01：优先按当前站点作用域核验健康状态，禁止对未预绑定多站点正式库（site_id=None）在无作用域下误杀
        site_health_fn = getattr(kb, "site_health_check", None)
        kb_health_fn = getattr(kb, "health_check", None)
        kb_healthy: bool | None = None
        if callable(site_health_fn):
            try:
                kb_healthy = site_health_fn(self.config.site_id) is True
            except Exception:
                kb_healthy = False
        elif callable(kb_health_fn):
            accepts_site_kw = False
            try:
                hc_sig = inspect.signature(kb_health_fn)
                accepts_site_kw = (
                    "site_id" in hc_sig.parameters
                    or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in hc_sig.parameters.values())
                )
            except (TypeError, ValueError):
                accepts_site_kw = False
            try:
                if accepts_site_kw:
                    kb_healthy = kb_health_fn(site_id=self.config.site_id) is True
                elif kb_site == "" and kb_supports_site is True and isinstance(kb, HallKnowledgeSitePort):
                    if used_site_count:
                        kb_healthy = has_positive_count
                    else:
                        raw_healthy = kb_health_fn() is True
                        if has_positive_count and not raw_healthy:
                            # 裸 doc_count > 0 但 health_check=False 表明是真实不健康而非无作用域过滤
                            kb_healthy = False
                        elif (not has_positive_count) and (not raw_healthy):
                            # 兼容 #42 未预绑定多站点正式库（supports_site 内部已按站点作用域执行 health_check）
                            kb_healthy = True
                            has_positive_count = True
                        else:
                            kb_healthy = raw_healthy
                else:
                    kb_healthy = kb_health_fn() is True
            except Exception:
                kb_healthy = False

        if kb_healthy is False:
            return {"formal_hall_kb": "hardware 模式知识库健康检查失败"}
        if not has_site_proof or not has_positive_count:
            return {
                "formal_hall_kb": (
                    "hardware 模式要求知识库提供可证实的本站支持与 >0 条已审核正式条目证明"
                )
            }
        return {}

    def _evaluate_hardware_readiness(self, *, allow_attached_prestart: bool = False) -> dict[str, str]:
        """P0-R09 / P0-R11：锁外完成慢 KB 证明校验，锁内完成轻量内存态检查，不持状态锁阻塞急停。"""
        if self.config.mode != "hardware":
            return {}
        kb_issues = self._evaluate_hardware_kb_external()
        with self._lock:
            issues = self._evaluate_hardware_readiness_local_locked(
                allow_attached_prestart=allow_attached_prestart
            )
        issues.update(kb_issues)
        return issues

    def _next_stop_seq_locked(self) -> int:
        self._stop_op_seq += 1
        return self._stop_op_seq

    def _has_stale_nav_dispatch_locked(self) -> bool:
        return any(ep != self._state_epoch for ep in self._nav_dispatches_in_flight.values())

    def _has_stale_exec_in_flight_locked(self) -> bool:
        return any(ep != self._state_epoch for ep in self._exec_in_flight.values())

    def _sync_unconfirmed_channels_locked(self) -> None:
        self._unconfirmed_channels = (
            self._unconfirmed_tts
            or bool(self._unconfirmed_tts_targets)
            or self._unconfirmed_hal_audio
            or self._unconfirmed_motion_reset
            or bool(self._unconfirmed_motion_targets)
            or bool(self._unconfirmed_extra_channels)
        )

    def _peek_adapter_risk_version(self) -> tuple[int | None, str | None, str | None]:
        """C07 V2.4：零网络 I/O 读取安全适配器的单调风险代次与待处理事件编号。"""
        peek_fn = getattr(self._safety, "peek_safety_snapshot", None)
        if callable(peek_fn):
            try:
                snap = peek_fn()
            except Exception:
                snap = None
            if snap is not None:
                raw_rv = getattr(snap, "risk_version", None)
                rv = raw_rv if type(raw_rv) is int and raw_rv >= 0 else None
                raw_sw = getattr(snap, "sw_event_id", None)
                raw_hw = getattr(snap, "hw_event_id", None)
                sw_id = raw_sw.strip() if isinstance(raw_sw, str) and raw_sw.strip() else None
                hw_id = raw_hw.strip() if isinstance(raw_hw, str) and raw_hw.strip() else None
                return rv, sw_id, hw_id
        raw_rv = getattr(self._safety, "risk_version", None)
        rv = raw_rv if type(raw_rv) is int and raw_rv >= 0 else None
        sw_id, hw_id = self._read_pending_safety_event_ids()
        return rv, sw_id, hw_id

    def _sync_recovery_event_with_adapter_risk(self) -> bool:
        """C07 V2.4：同步底层安全适配器风险代次；若出现新一轮急停/风险上升沿则立即作废旧恢复授权并换发新事件。"""
        with self._lock:
            need_check = (
                self._active_recovery_event_id is not None
                or self._scene == SceneMode.ESTOP
            )
        if not need_check:
            return False
        rv, sw_evt, hw_evt = self._peek_adapter_risk_version()
        if rv is None:
            return False
        with self._lock:
            if self._active_recovery_event_id is None and self._scene != SceneMode.ESTOP:
                return False
            if self._active_recovery_risk_version is None:
                self._active_recovery_risk_version = rv
                return False
            if rv > self._active_recovery_risk_version:
                self._active_recovery_risk_version = rv
                preferred: str | None = None
                for cand in (hw_evt, sw_evt):
                    if (
                        cand
                        and cand != self._active_recovery_event_id
                        and cand not in self._seen_safety_event_ids
                    ):
                        preferred = cand
                        break
                self._issue_recovery_event_id_locked(
                    preferred_id=preferred,
                    require_explicit=True,
                    force_rotate=True,
                )
                self._state_epoch += 1
                return True
        return False

    @property
    def pending_recovery_event_id(self) -> str | None:
        """P0-R01 / P1-R17 / C07：当前锁定态等待人工确认恢复的绑定事件凭据（实时同步底层风险代次）。"""
        self._sync_recovery_event_with_adapter_risk()
        with self._lock:
            return self._active_recovery_event_id

    def _issue_recovery_event_id_locked(
        self,
        preferred_id: str | None = None,
        *,
        require_explicit: bool = False,
        force_rotate: bool = False,
    ) -> str:
        cleaned_pref = (
            preferred_id.strip() if isinstance(preferred_id, str) and preferred_id.strip() else None
        )
        if cleaned_pref and (not force_rotate or cleaned_pref != self._active_recovery_event_id):
            self._active_recovery_event_id = cleaned_pref
        elif force_rotate or not self._active_recovery_event_id:
            self._recovery_event_seq += 1
            self._active_recovery_event_id = f"rec_evt_{self._recovery_event_seq}"
        if require_explicit:
            self._require_explicit_recovery_event = True
        return self._active_recovery_event_id

    def get_business_readiness(self) -> tuple[bool, dict[str, str]]:
        """P0-R11 / P1-R17 / P2-08：离锁核验外部 KB 证明，提供与运行快照严格一致的权威业务就绪态。"""
        kb_issues = self._evaluate_hardware_kb_external() if self.config.mode == "hardware" else {}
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
            if self._nav_clearance_in_flight > 0:
                issues["nav_clearance_in_flight"] = "未知导航核销正在执行中"
            if self._has_stale_nav_dispatch_locked():
                issues["stale_nav_dispatch"] = "存在归属未定的旧在途导航"
            if self._has_stale_exec_in_flight_locked():
                issues["stale_exec_in_flight"] = "存在尚未结算的旧在途动作或语音"
            if self._stop_unconfirmed_reason:
                issues["stop_unconfirmed"] = self._stop_unconfirmed_reason
            if self.config.mode == "hardware":
                issues.update(
                    self._evaluate_hardware_readiness_local_locked(allow_attached_prestart=False)
                )
                issues.update(kb_issues)
                if not self._self_check_passed:
                    issues["self_check"] = "hardware 模式尚未完成有效启动自检"
            return (len(issues) == 0), issues

    def get_runtime_snapshot(self) -> dict:
        """向看板（src/dashboard/）与 8 小时压测脚本提供统一运行态与 worken 指标快照。"""
        self._sync_recovery_event_with_adapter_risk()
        business_ready, readiness_issues = self.get_business_readiness()
        with self._lock:
            scene_val = self._scene.value
            owner_val = self._owner.value
            nav_task_id = self._active_nav_tasks[-1] if self._active_nav_tasks else None
            nav_tasks = list(self._active_nav_tasks)
            nav_task_states = {
                tid: self._nav_task_states.get(tid, "ACCEPTED") for tid in nav_tasks
            }
            nav_task_state = nav_task_states.get(nav_task_id) if nav_task_id else None
            nav_running_confirmed = bool(nav_task_id is not None and nav_task_state == "RUNNING")
            stop_in_flight = self._stop_in_flight
            stop_unconfirmed = self._stop_unconfirmed_reason
            pending_rec_evt = self._active_recovery_event_id
            pending_unknown_nav_evt = self._unknown_nav_event_id
            pending_unknown_nav = dict(self._unknown_nav_target) if self._unknown_nav_target else None
            rec_auth_req = bool(
                self._require_explicit_recovery_event
                or self.config.mode == "hardware"
                or self._recovery_authenticator is not None
            )
        pending_logs = self._audit.pending_count()
        snap: WorkenMetricsSnapshot = self.metrics.snapshot()
        return {
            "site_id": self.config.site_id,
            "robot_model": self.config.robot_model,
            "service_alive": True,
            "scene": scene_val,
            "control_owner": owner_val,
            "business_ready": business_ready,
            "readiness_issues": readiness_issues,
            "pending_recovery_event_id": pending_rec_evt,
            "pending_unknown_nav_event_id": pending_unknown_nav_evt,
            "pending_unknown_nav": pending_unknown_nav,
            "recovery_auth_required": rec_auth_req,
            "active_trace_id": self.executor.active_trace_id,
            "active_nav_task_id": nav_task_id,
            "active_nav_task_ids": nav_tasks,
            "active_nav_task_state": nav_task_state,
            "active_nav_task_states": nav_task_states,
            "active_nav_running_confirmed": nav_running_confirmed,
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

    @property
    def active_nav_task_state(self) -> str | None:
        """返回当前最新活跃巡逻任务的确认态（ACCEPTED / RUNNING / PAUSED / None）。"""
        with self._lock:
            if not self._active_nav_tasks:
                return None
            tid = self._active_nav_tasks[-1]
            return self._nav_task_states.get(tid, "ACCEPTED")

    @property
    def active_nav_running_confirmed(self) -> bool:
        """仅当当前最新活跃巡逻任务已收到同号 ActionGetState=RUNNING 回执时为 True。"""
        return self.active_nav_task_state == "RUNNING"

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
        # P2-R04：首次输出前对摘要、备注、快照引用与全部嵌套 metadata 统一脱敏，明文命中数为 0
        safe_summary = redact_audit_text(summary)
        safe_annotation = redact_audit_text(human_annotation)
        safe_snapshot_ref = redact_audit_text(snapshot_ref)
        safe_metadata = redact_audit_value(metadata or {})
        entry = AuditLogEntry(
            event_id=f"evt_{uuid.uuid4().hex[:12]}",
            timestamp_ms=now_ms,
            site_id=self.config.site_id,
            scene=log_scene,
            category=category,
            summary=safe_summary,
            result=result,
            trace_id=trace_id,
            snapshot_ref=safe_snapshot_ref,
            human_review_required=human_review_required,
            human_annotation=safe_annotation,
            metadata=safe_metadata if isinstance(safe_metadata, dict) else {},
        )
        appended = self._audit.append_event(entry)
        if human_review_required and appended is not False:
            self.metrics.record_human_review_item()
        return entry

    def _has_persisted_patrol_running_record(self, target_tid: str, event_id: str) -> bool:
        """核实审计存储中是否已存在同站、同事件号、同任务且 running_confirmed=True 的持久化 RUNNING 记录。"""
        query_recent = getattr(self._audit, "query_recent", None)
        if callable(query_recent):
            try:
                rows = query_recent(limit=200, category="patrol_nav")
            except Exception:
                return False
            if not isinstance(rows, list):
                return False
            for row in rows:
                if not isinstance(row, dict) or row.get("event_id") != event_id:
                    continue
                meta = row.get("metadata")
                if (
                    row.get("site_id") == self.config.site_id
                    and row.get("category") == "patrol_nav"
                    and row.get("result") == "RUNNING"
                    and isinstance(meta, dict)
                    and meta.get("task_id") == target_tid
                    and meta.get("running_confirmed") is True
                ):
                    return True
            return False
        entries = getattr(self._audit, "entries", None)
        if isinstance(entries, dict):
            existing = entries.get(event_id)
            if isinstance(existing, AuditLogEntry):
                meta = existing.metadata if isinstance(existing.metadata, dict) else {}
                return (
                    existing.site_id == self.config.site_id
                    and existing.category == "patrol_nav"
                    and existing.result == "RUNNING"
                    and meta.get("task_id") == target_tid
                    and meta.get("running_confirmed") is True
                )
        return False

    def _persist_patrol_running_audit(
        self,
        *,
        now_ms: int,
        target_tid: str,
        summary: str,
        human_annotation: str,
        metadata: dict[str, Any],
        scene_override: SceneMode,
    ) -> bool:
        """V2.8：仅当 append_event 返回字面 True 或已核实存储存在同任务等价 RUNNING 持久化记录时返回 True。"""
        safe_metadata = redact_audit_value(metadata)
        entry = AuditLogEntry(
            event_id=f"evt_{uuid.uuid4().hex[:12]}",
            timestamp_ms=now_ms,
            site_id=self.config.site_id,
            scene=scene_override,
            category="patrol_nav",
            summary=redact_audit_text(summary),
            result="RUNNING",
            trace_id="",
            snapshot_ref="",
            human_review_required=False,
            human_annotation=redact_audit_text(human_annotation),
            metadata=safe_metadata if isinstance(safe_metadata, dict) else {},
        )
        try:
            appended = self._audit.append_event(entry)
        except Exception:
            return False
        if appended is True:
            return True
        return self._has_persisted_patrol_running_record(target_tid, entry.event_id)

    def _assert_hardware_external_ready(self) -> None:
        """P0-R11：锁外校验硬件模式外部 KB 证明，严禁持 self._lock 等待慢 I/O。"""
        if self.config.mode != "hardware":
            return
        kb_issues = self._evaluate_hardware_kb_external()
        if kb_issues:
            summary = "；".join(f"{k}: {v}" for k, v in kb_issues.items())
            raise RuntimeError(f"hardware 模式启动门禁未通过（{summary}）")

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
        if self._nav_clearance_in_flight > 0:
            raise RuntimeError("系统正在执行未知导航核销，禁止并发下发自动任务")
        if self._stop_in_flight > 0:
            raise RuntimeError("停机指令仍在执行中，禁止下发新的自动任务")
        if self._has_stale_nav_dispatch_locked():
            raise RuntimeError("存在尚未返回归属的旧导航提交，禁止下发新的自动任务")
        if self._has_stale_exec_in_flight_locked():
            raise RuntimeError("存在尚未结算的旧在途动作或语音，禁止下发新的自动任务")
        if self._stop_unconfirmed_reason:
            raise RuntimeError(
                f"上次停机未完全确认（{self._stop_unconfirmed_reason}），须重新确认停机清除后方可继续"
            )
        if self.config.mode == "hardware":
            hw_issues = self._evaluate_hardware_readiness_local_locked(allow_attached_prestart=False)
            if hw_issues:
                summary = "；".join(f"{k}: {v}" for k, v in hw_issues.items())
                raise RuntimeError(f"hardware 模式启动门禁未通过（{summary}）")
            if not self._self_check_passed:
                raise RuntimeError("hardware 模式尚未完成有效启动自检，禁止下发自动业务任务")

    def _assert_auto_ready(self) -> None:
        self._assert_hardware_external_ready()
        with self._lock:
            self._assert_auto_ready_locked()

    def _assert_executor_allowed(self) -> None:
        """P0-R09：执行器入口准入守卫，防止绕过编排直调 executor.execute_unit/speak_only 突破门禁。"""
        if self.executor._orchestrator_owned_var.get():
            # 编排受控调用内仅在 hardware 模式复核主管与内存状态仍在运行（避免预检期间主管被停）
            if self.config.mode == "hardware":
                with self._lock:
                    if not self._is_supervisor_ready_locked(allow_attached_prestart=False):
                        raise RuntimeError("hardware 模式后台安全监控器已停止，拒绝继续派发动作或语音")
            return
        # 外部直接调用 orch.executor.execute_unit / speak_only 时须通过完整准入门禁
        self._assert_auto_ready()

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
            or self._has_stale_exec_in_flight_locked()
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
    def _stop_info_confirmed(stop_info: Any) -> bool:
        """严格校验停机通道字典：必须为 dict、含全部三个核心停机通道且所有值均为字面布尔 True。"""
        if not isinstance(stop_info, dict) or not stop_info:
            return False
        required = ("tts_stopped", "hal_audio_stopped", "motion_reset")
        return all(stop_info.get(k) is True for k in required) and all(
            v is True for v in stop_info.values()
        )

    @staticmethod
    def _parse_stop_info(
        raw: Any,
        *,
        mark_missing_failed: bool = False,
    ) -> tuple[dict[str, Any], bool, bool | None, bool | None, bool | None, list[str]]:
        """P1-R08：统一解析任意形态停机回执（含 None/list/缺键/非布尔/额外失败键），杜绝假就绪与泄漏。

        返回 (safe_meta_dict, confirmed, tts_ok, hal_ok, motion_ok, failed_extra_keys)。
        """
        required = ("tts_stopped", "hal_audio_stopped", "motion_reset")
        if not isinstance(raw, dict):
            safe_meta = {"raw_stop_info": repr(raw)} if raw is not None else {}
            if mark_missing_failed:
                return safe_meta, False, False, False, False, ["malformed_stop_info"]
            return safe_meta, False, False, False, False, ["malformed_stop_info"]

        safe_meta = {str(k): v for k, v in raw.items()}
        if not raw:
            if mark_missing_failed:
                return safe_meta, False, False, False, False, ["empty_stop_info"]
            return safe_meta, False, None, None, None, []

        def _val(key: str) -> bool | None:
            if key not in raw:
                return False if mark_missing_failed else None
            return raw[key] is True

        tts_ok = _val("tts_stopped")
        hal_ok = _val("hal_audio_stopped")
        motion_ok = _val("motion_reset")
        extra_failed = sorted(
            str(k) for k, v in raw.items() if k not in required and (v is not True)
        )
        confirmed = (
            tts_ok is True
            and hal_ok is True
            and motion_ok is True
            and not extra_failed
        )
        return safe_meta, confirmed, tts_ok, hal_ok, motion_ok, extra_failed

    @staticmethod
    def _extract_channel_results(
        stop_info: Any,
        *,
        mark_missing_failed: bool = False,
    ) -> tuple[bool | None, bool | None, bool | None]:
        """兼容方法：拆分三路独立回执，异常/畸形回执一律保守判 False。"""
        _, _, tts_ok, hal_ok, motion_ok, _ = MissionOrchestrator._parse_stop_info(
            stop_info, mark_missing_failed=mark_missing_failed
        )
        return tts_ok, hal_ok, motion_ok

    def _invoke_executor_stop(
        self,
        *,
        extra_trace_id: str = "",
        extra_motion_id: str = "",
        extra_trace_ids: list[str] | None = None,
        extra_motion_ids: list[str] | None = None,
        include_active: bool = True,
        stop_hal: bool = True,
    ) -> tuple[Any, dict[str, list[str]]]:
        """P0-R06 / P0-R07：安全调用 executor.stop_immediately，兼容测试桩不同签名并返回逐目标结果。"""
        fn = self.executor.stop_immediately
        kwargs: dict[str, Any] = {}
        try:
            sig = inspect.signature(fn)
            params = sig.parameters
            accepts_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
            if accepts_varkw or "extra_trace_id" in params:
                if extra_trace_id:
                    kwargs["extra_trace_id"] = extra_trace_id
            if accepts_varkw or "extra_motion_id" in params:
                if extra_motion_id:
                    kwargs["extra_motion_id"] = extra_motion_id
            if accepts_varkw or "extra_trace_ids" in params:
                if extra_trace_ids:
                    kwargs["extra_trace_ids"] = list(extra_trace_ids)
            if accepts_varkw or "extra_motion_ids" in params:
                if extra_motion_ids:
                    kwargs["extra_motion_ids"] = list(extra_motion_ids)
            if accepts_varkw or "include_active" in params:
                if not include_active:
                    kwargs["include_active"] = False
            if accepts_varkw or "stop_hal" in params:
                if not stop_hal:
                    kwargs["stop_hal"] = False
        except (TypeError, ValueError):
            kwargs = {}
        raw = fn(**kwargs)
        targets = getattr(self.executor, "last_stop_targets", None)
        if not isinstance(targets, dict):
            targets = {
                "tts_succeeded": [],
                "tts_failed": [],
                "motion_succeeded": [],
                "motion_failed": [],
            }
        return raw, targets

    def _collect_pending_stop_targets_locked(self) -> tuple[list[str], list[str]]:
        """P0-R06：取出所有尚未核清的 TTS 与动作复位目标，确保后续停机真实重试原目标。"""
        traces = [tid for tid in self._unconfirmed_tts_targets if tid]
        motions = [mid for mid in self._unconfirmed_motion_targets if mid]
        return traces, motions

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
        tts_succeeded: list[str] | None = None,
        tts_failed: list[str] | None = None,
        motion_succeeded: list[str] | None = None,
        motion_failed: list[str] | None = None,
        extra_failed_keys: list[str] | None = None,
        extra_checked_ok: bool = False,
    ) -> None:
        """P0-06 / P0-R06 / P1-R08：按单调 op_seq 与具体目标独立结算软件急停、TTS、HAL、复位、额外键、已知与缺号导航。

        - 旧操作（op_seq <= fail_seq）迟到成功绝不抹掉新操作失败；
        - 按具体 trace_id / motion_id / nav_task_id 核销：空目标扫描或别的目标成功绝不核销既有失败目标；
        - 缺号导航须有明确设备已停证据或人工确认（clear_unknown_nav=True）才可核销。
        """
        seq = op_seq if op_seq is not None else self._next_stop_seq_locked()
        eff_sw_seq = sw_seq if sw_seq is not None else seq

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
            # P0-R06：软件急停能否核清既有缺号任务须设备明确证据，缺证据则保留人工核对
            nav_evidence_fn = getattr(self._safety, "nav_stopped_by_software_estop", None)
            has_nav_stop_evidence = False
            if callable(nav_evidence_fn):
                try:
                    has_nav_stop_evidence = nav_evidence_fn() is True
                except Exception:
                    has_nav_stop_evidence = False
            elif nav_evidence_fn is True:
                has_nav_stop_evidence = True
            if (
                has_nav_stop_evidence
                and self._unconfirmed_unknown_nav
                and eff_sw_seq > self._unknown_nav_seq
            ):
                self._unconfirmed_unknown_nav = False
                self._unknown_nav_event_id = None
                self._unknown_nav_adapter_event_id = None
                self._unknown_nav_adapter_snapshot = None
                self._unknown_nav_target = None

        if clear_unknown_nav:
            self._unconfirmed_unknown_nav = False
            self._unknown_nav_event_id = None
            self._unknown_nav_adapter_event_id = None
            self._unknown_nav_adapter_snapshot = None
            self._unknown_nav_target = None

        # 按目标结算 TTS
        if tts_failed:
            for tid in tts_failed:
                key = tid.strip()
                self._unconfirmed_tts_targets[key] = max(
                    self._unconfirmed_tts_targets.get(key, 0), seq
                )
        if tts_succeeded:
            for tid in tts_succeeded:
                key = tid.strip()
                if key in self._unconfirmed_tts_targets and seq > self._unconfirmed_tts_targets[key]:
                    del self._unconfirmed_tts_targets[key]
        if tts_ok is False:
            self._unconfirmed_tts = True
            self._tts_fail_seq = max(self._tts_fail_seq, seq)
        elif tts_ok is True and seq > self._tts_fail_seq:
            # 仅当不存在未核销具体 TTS 目标时才清除通用 TTS 失败标志
            if not self._unconfirmed_tts_targets:
                self._unconfirmed_tts = False

        # 结算 HAL 全局停音
        if hal_ok is False:
            self._unconfirmed_hal_audio = True
            self._hal_audio_fail_seq = max(self._hal_audio_fail_seq, seq)
        elif hal_ok is True and seq > self._hal_audio_fail_seq:
            self._unconfirmed_hal_audio = False

        # 按目标结算动作复位
        if motion_failed:
            for mid in motion_failed:
                key = mid.strip()
                self._unconfirmed_motion_targets[key] = max(
                    self._unconfirmed_motion_targets.get(key, 0), seq
                )
        if motion_succeeded:
            for mid in motion_succeeded:
                key = mid.strip()
                if key in self._unconfirmed_motion_targets and seq > self._unconfirmed_motion_targets[key]:
                    del self._unconfirmed_motion_targets[key]
                # 通用空 ID 复位成功不得核销具名失败动作；仅当未有具体失败目标时才清理空键
                if "" in self._unconfirmed_motion_targets and key == "" and seq > self._unconfirmed_motion_targets[""]:
                    del self._unconfirmed_motion_targets[""]
        if motion_ok is False:
            self._unconfirmed_motion_reset = True
            self._motion_reset_fail_seq = max(self._motion_reset_fail_seq, seq)
        elif motion_ok is True and seq > self._motion_reset_fail_seq:
            if not self._unconfirmed_motion_targets:
                self._unconfirmed_motion_reset = False

        # P1-R08：结算额外失败通道或畸形回执键
        if extra_failed_keys:
            for ek in extra_failed_keys:
                self._unconfirmed_extra_channels[ek] = max(
                    self._unconfirmed_extra_channels.get(ek, 0), seq
                )
        elif extra_checked_ok:
            for ek in list(self._unconfirmed_extra_channels):
                if seq > self._unconfirmed_extra_channels[ek]:
                    del self._unconfirmed_extra_channels[ek]

        self._sync_unconfirmed_channels_locked()

        # P0-R06：仅真正调用 cancel_task 成功且 op_seq > fail_seq 时核销对应 nav_task_id；禁止空扫描核销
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

        reasons: list[str] = []
        if self._unconfirmed_sw_estop:
            reasons.append("软件急停未确认")
        if self._unconfirmed_channels:
            failed_ch: list[str] = []
            if self._unconfirmed_tts or self._unconfirmed_tts_targets:
                t_labels = sorted(t for t in self._unconfirmed_tts_targets if t)
                failed_ch.append(f"tts:{','.join(t_labels)}" if t_labels else "tts")
            if self._unconfirmed_hal_audio:
                failed_ch.append("hal_audio")
            if self._unconfirmed_motion_reset or self._unconfirmed_motion_targets:
                m_labels = sorted(m for m in self._unconfirmed_motion_targets if m)
                failed_ch.append(f"motion_reset:{','.join(m_labels)}" if m_labels else "motion_reset")
            for ek in sorted(self._unconfirmed_extra_channels):
                failed_ch.append(ek)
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
            self._issue_recovery_event_id_locked()

    def _handle_preempted_late_stop(
        self,
        expected_epoch: int,
        *,
        now_ms: int = 0,
        category: str = "late_stop_cleanup",
        late_trace_id: str = "",
        late_motion_id: str = "",
    ) -> None:
        """P0-04 / P0-R07 / P1-01：按任务归属隔离补停迟到回执，绝不误停新任务。"""
        with self._lock:
            self._stop_in_flight += 1
            op_seq = self._next_stop_seq_locked()
            cur_active_trace = self.executor.active_trace_id
            cur_active_motion = self.executor.active_motion_id
        # 若测试或新流程已有不同的活跃任务，仅定向补停旧目标、不发 HAL 全局停音误杀新任务
        has_distinct_new_task = bool(
            (cur_active_trace and cur_active_trace != late_trace_id)
            or (cur_active_motion and cur_active_motion != late_motion_id)
        )
        safe_meta: dict[str, Any] = {}
        channels_ok = False
        tts_ok: bool | None = None
        hal_ok: bool | None = None
        motion_ok: bool | None = None
        extra_failed: list[str] = []
        targets: dict[str, list[str]] = {
            "tts_succeeded": [],
            "tts_failed": [],
            "motion_succeeded": [],
            "motion_failed": [],
        }
        try:
            raw_stop, targets = self._invoke_executor_stop(
                extra_trace_id=late_trace_id,
                extra_motion_id=late_motion_id,
                include_active=not has_distinct_new_task,
                stop_hal=not has_distinct_new_task,
            )
            safe_meta, channels_ok, tts_ok, hal_ok, motion_ok, extra_failed = self._parse_stop_info(
                raw_stop, mark_missing_failed=True
            )
        except Exception as exc:
            channels_ok = False
            tts_ok = False if late_trace_id else None
            hal_ok = False if not has_distinct_new_task else None
            motion_ok = False if late_motion_id else None
            extra_failed = [f"stop_exc:{type(exc).__name__}"]
            if late_trace_id:
                targets["tts_failed"].append(late_trace_id)
            if late_motion_id:
                targets["motion_failed"].append(late_motion_id)
        finally:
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
                        tts_succeeded=targets.get("tts_succeeded"),
                        tts_failed=targets.get("tts_failed") or ([late_trace_id] if (tts_ok is False and late_trace_id) else []),
                        motion_succeeded=targets.get("motion_succeeded"),
                        motion_failed=targets.get("motion_failed") or ([late_motion_id] if (motion_ok is False and late_motion_id) else []),
                        extra_failed_keys=extra_failed,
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
                metadata={**safe_meta, "stop_unconfirmed_reason": unconfirmed_reason},
                scene_override=scene_after,
            )
        with self._lock:
            self._assert_not_preempted_locked(expected_epoch)
        raise RuntimeError("执行期间发生控制状态切换或停机，迟到回执已中止并补停")

    def _validate_recovery_authority(
        self,
        *,
        operator_id: str,
        note: str,
        now_ms: int,
        event_id: str | None,
        authorized: bool,
        auth_token: str | None,
        category: str,
        action_label: str,
        empty_op_error: str,
    ) -> str | None:
        """C02 / C08 / A03：统一校验人工恢复与未知导航核销的操作员身份、授权标记及服务端鉴权器。"""
        cleaned_op = (operator_id or "").strip()
        if not cleaned_op:
            raise ValueError(empty_op_error)

        if cleaned_op.lower() in _UNTRUSTED_DEFAULT_OPERATORS or authorized is not True:
            self._safe_log(
                now_ms=now_ms,
                category=category,
                summary=f"{action_label}被拒绝：操作员身份为默认占位值或未通过授权校验",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"拒绝未授权身份 {cleaned_op} 的{action_label}请求",
                metadata={"reason_code": "untrusted_or_unauthorized_operator"},
            )
            return None

        if self.config.mode == "hardware" and self._recovery_authenticator is None:
            self._safe_log(
                now_ms=now_ms,
                category=category,
                summary=f"{action_label}被拒绝：hardware 模式缺少可信服务端恢复鉴权提供方（recovery_authenticator）",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {cleaned_op} 的{action_label}请求因缺少可信身份源被拦截",
                metadata={"reason_code": "recovery_auth_provider_missing"},
            )
            return None

        if self._recovery_authenticator is not None:
            try:
                auth_ok = self._recovery_authenticator(
                    operator_id=cleaned_op,
                    event_id=event_id,
                    auth_token=auth_token,
                    note=note,
                ) is True
            except Exception:
                auth_ok = False
            if not auth_ok:
                self._safe_log(
                    now_ms=now_ms,
                    category=category,
                    summary=f"{action_label}被拒绝：服务端恢复鉴权未通过",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 的{action_label}服务端鉴权失败",
                    metadata={"reason_code": "recovery_auth_failed"},
                )
                return None

        return cleaned_op

    def _read_nav_pending_snapshot(self) -> dict[str, Any] | None:
        """C08 V2.4：锁外读取导航适配器当前待核清未知提交的独立副本。"""
        get_pending_fn = getattr(self._nav, "get_pending_unknown_nav", None)
        if not callable(get_pending_fn):
            return None
        try:
            raw_pending = get_pending_fn()
        except Exception:
            return None
        if isinstance(raw_pending, dict) and raw_pending:
            return dict(raw_pending)
        return None

    def _bind_unknown_nav_locked(
        self,
        *,
        map_id: int,
        target_id: int,
        now_ms: int,
        unknown_seq: int,
        adapter_pending: dict[str, Any] | None,
    ) -> tuple[str, str | None]:
        """持 self._lock 首次进入未知提交状态时固化绑定编排事件号、适配器原始事件号与目标快照。"""
        orch_evt_id = f"nav_unk_{unknown_seq}"
        self._unknown_nav_event_id = orch_evt_id
        self._unknown_nav_target = {
            "map_id": map_id,
            "target_id": target_id,
            "timestamp_ms": now_ms,
        }
        bound_adapter_id: str | None = None
        bound_snapshot: dict[str, Any] | None = None
        if isinstance(adapter_pending, dict):
            raw_eid = adapter_pending.get("event_id")
            p_map = adapter_pending.get("map_id")
            p_target = adapter_pending.get("target_id")
            if (
                isinstance(raw_eid, str)
                and raw_eid.strip()
                and p_map == map_id
                and p_target == target_id
            ):
                bound_adapter_id = raw_eid.strip()
                bound_snapshot = dict(adapter_pending)
        self._unknown_nav_adapter_event_id = bound_adapter_id
        self._unknown_nav_adapter_snapshot = bound_snapshot
        return orch_evt_id, bound_adapter_id

    def acknowledge_unknown_nav_cleared(
        self,
        operator_id: str,
        note: str,
        now_ms: int,
        *,
        event_id: str | None = None,
        evidence: str | UnknownNavClearanceEvidence | None = None,
        authorized: bool = True,
        auth_token: str | None = None,
    ) -> bool:
        """C08 V2.4：现场人工核实未知/缺号导航任务已停止后的受控跨层核销入口。

        校验与提交顺序：
        1. 具名操作员、授权标志及服务端鉴权器（hardware 模式缺鉴权器一律拒）；
        2. 核查依据校验（支持字符串或结构化 UnknownNavClearanceEvidence，拒绝空白、敷衍短词或仅称超时/已发停止/空闲）；
        3. 单飞互斥与原始绑定核验：严格比对首次锁定时的 `(orchestrator_event_id, bound_adapter_event_id, map_id, target_id)`，
           严禁用核销当下新查到的陌生适配器事件号替代原绑定；
        4. 先锁外调用适配器 `acknowledge_unknown_submission_cleared(...)` 并收到字面 True；
        5. 复核核销期间未发生新的停止或安全风险（epoch 与待核事件未变）；若冲突则不写 CLEARED、立即调用可选回滚接口恢复适配器记录；
        6. 锁外严格写入 `CLEARED` 审计并校验 `append_event(entry) is True`；若抛异常或返回非 True，立即回滚适配器并保留编排待核记录，绝不放行恢复或二发；
        7. 仅在 `CLEARED` 持久化确认成功后，持锁结算清除编排侧未知导航锁定。
        """
        cleaned_op = self._validate_recovery_authority(
            operator_id=operator_id,
            note=note,
            now_ms=now_ms,
            event_id=event_id,
            authorized=authorized,
            auth_token=auth_token,
            category="unknown_nav_clear_rejected",
            action_label="未知导航核销",
            empty_op_error="核清未知导航状态必须提供授权操作员编号",
        )
        if cleaned_op is None:
            return False

        structured_evidence: UnknownNavClearanceEvidence | None = None
        if isinstance(evidence, UnknownNavClearanceEvidence):
            structured_evidence = evidence
            if structured_evidence.operator_id != cleaned_op:
                self._safe_log(
                    now_ms=now_ms,
                    category="unknown_nav_clear_rejected",
                    summary="未知导航核销被拒绝：结构化核查证据操作员与授权操作员不一致",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 提交的结构化证据身份不一致",
                    metadata={"reason_code": "structured_evidence_operator_mismatch"},
                )
                return False
            if event_id is not None and event_id.strip() and event_id.strip() != structured_evidence.event_id:
                self._safe_log(
                    now_ms=now_ms,
                    category="unknown_nav_clear_rejected",
                    summary="未知导航核销被拒绝：结构化核查证据事件号与提交事件号不一致",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 提交的结构化证据事件号不一致",
                    metadata={"reason_code": "structured_evidence_event_mismatch"},
                )
                return False
            if event_id is None:
                event_id = structured_evidence.event_id
            eff_evidence = structured_evidence.to_statement()
        else:
            eff_evidence = (evidence if evidence is not None else (note or "")).strip()
            if not _is_valid_unknown_nav_evidence(eff_evidence):
                self._safe_log(
                    now_ms=now_ms,
                    category="unknown_nav_clear_rejected",
                    summary="未知导航核销被拒绝：缺少有效的核查依据与已停止/未受理结论",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 提交的核销依据不足",
                    metadata={"reason_code": "insufficient_clearance_evidence"},
                )
                return False

        with self._lock:
            if self._nav_clearance_in_flight > 0:
                scene_busy = self._scene
                clearance_busy = True
            else:
                self._nav_clearance_in_flight += 1
                clearance_busy = False
                orch_has_unknown = self._unconfirmed_unknown_nav
                orch_evt_id = self._unknown_nav_event_id
                bound_adapter_evt_id = self._unknown_nav_adapter_event_id
                orch_target = dict(self._unknown_nav_target) if self._unknown_nav_target else None
                epoch_before = self._state_epoch
                scene_now = self._scene

        if clearance_busy:
            self._safe_log(
                now_ms=now_ms,
                category="unknown_nav_clear_rejected",
                summary="未知导航核销被拒绝：已有核销操作正在执行中，禁止并发重入",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {cleaned_op} 并发核销被拒",
                metadata={"reason_code": "clearance_in_flight"},
                scene_override=scene_busy,
            )
            return False

        try:
            adapter_pending: dict[str, Any] | None = None
            get_pending_fn = getattr(self._nav, "get_pending_unknown_nav", None)
            if callable(get_pending_fn):
                try:
                    raw_pending = get_pending_fn()
                    if isinstance(raw_pending, dict) and raw_pending:
                        adapter_pending = dict(raw_pending)
                except Exception as exc:
                    self._safe_log(
                        now_ms=now_ms,
                        category="unknown_nav_clear_rejected",
                        summary=f"未知导航核销被拒绝：读取导航适配器待核清记录异常（{type(exc).__name__}）",
                        result="REJECTED",
                        human_review_required=True,
                        human_annotation=f"操作员 {cleaned_op} 读取底层未知导航记录失败",
                        metadata={"reason_code": "adapter_pending_query_error", "error": redact_audit_text(str(exc))},
                        scene_override=scene_now,
                    )
                    return False

            if not orch_has_unknown and adapter_pending is None:
                self._safe_log(
                    now_ms=now_ms,
                    category="unknown_nav_clear_rejected",
                    summary="未知导航核销被拒绝：当前不存在待核清的未知导航提交记录",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 在无待核清任务时发起核销",
                    metadata={"reason_code": "no_pending_unknown_nav"},
                    scene_override=scene_now,
                )
                return False

            cur_adapter_evt_raw = adapter_pending.get("event_id") if adapter_pending else None
            cur_adapter_evt_id = (
                cur_adapter_evt_raw.strip()
                if isinstance(cur_adapter_evt_raw, str) and cur_adapter_evt_raw.strip()
                else None
            )

            # C08 V2.4：严格核对编排首次锁定绑定的原始适配器事件号与目标，禁止用新提交覆盖或误清其他提交
            if orch_has_unknown and bound_adapter_evt_id is not None:
                binding_ok = (
                    adapter_pending is not None
                    and cur_adapter_evt_id == bound_adapter_evt_id
                    and (
                        orch_target is None
                        or (
                            adapter_pending.get("map_id") == orch_target.get("map_id")
                            and adapter_pending.get("target_id") == orch_target.get("target_id")
                        )
                    )
                )
                if not binding_ok:
                    self._safe_log(
                        now_ms=now_ms,
                        category="unknown_nav_clear_rejected",
                        summary="未知导航核销被拒绝：导航适配器当前待核记录与编排首次绑定的原始提交不一致，禁止误清",
                        result="REJECTED",
                        human_review_required=True,
                        human_annotation=f"操作员 {cleaned_op} 核销因跨层原始提交错配被拦截",
                        metadata={
                            "reason_code": "unknown_nav_binding_mismatch",
                            "orchestrator_event_id": orch_evt_id or "",
                            "bound_adapter_event_id": bound_adapter_evt_id,
                            "current_adapter_event_id": cur_adapter_evt_id or "",
                        },
                        scene_override=scene_now,
                    )
                    return False
            elif orch_has_unknown and adapter_pending is not None and orch_target is not None:
                if (
                    adapter_pending.get("map_id") != orch_target.get("map_id")
                    or adapter_pending.get("target_id") != orch_target.get("target_id")
                ):
                    self._safe_log(
                        now_ms=now_ms,
                        category="unknown_nav_clear_rejected",
                        summary="未知导航核销被拒绝：导航适配器待核目标与编排记录目标不一致",
                        result="REJECTED",
                        human_review_required=True,
                        human_annotation=f"操作员 {cleaned_op} 核销目标错配被拦截",
                        metadata={"reason_code": "unknown_nav_target_mismatch"},
                        scene_override=scene_now,
                    )
                    return False

            effective_adapter_evt_id = (
                bound_adapter_evt_id
                if bound_adapter_evt_id is not None
                else cur_adapter_evt_id
            )
            valid_evt_ids = {
                eid
                for eid in (
                    orch_evt_id,
                    bound_adapter_evt_id if bound_adapter_evt_id is not None else cur_adapter_evt_id,
                )
                if eid
            }
            cleaned_evt = event_id.strip() if isinstance(event_id, str) and event_id.strip() else None
            if event_id is not None and cleaned_evt is None:
                self._safe_log(
                    now_ms=now_ms,
                    category="unknown_nav_clear_rejected",
                    summary="未知导航核销被拒绝：提交的事件凭据为空",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 提交空未知导航事件凭据",
                    metadata={"reason_code": "empty_unknown_nav_event_id"},
                    scene_override=scene_now,
                )
                return False
            if self.config.mode == "hardware" and valid_evt_ids and cleaned_evt is None:
                self._safe_log(
                    now_ms=now_ms,
                    category="unknown_nav_clear_rejected",
                    summary="未知导航核销被拒绝：hardware 模式必须显式绑定当前待核清事件编号",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 缺少待核清事件编号",
                    metadata={"reason_code": "missing_unknown_nav_event_id"},
                    scene_override=scene_now,
                )
                return False
            if cleaned_evt is not None and valid_evt_ids and cleaned_evt not in valid_evt_ids:
                self._safe_log(
                    now_ms=now_ms,
                    category="unknown_nav_clear_rejected",
                    summary=f"未知导航核销被拒绝：事件凭据不匹配（提交={cleaned_evt}），拒绝错配或旧事件重放",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 提交错误未知导航事件凭据",
                    metadata={
                        "reason_code": "unknown_nav_event_id_mismatch",
                        "submitted_event_id": cleaned_evt,
                        "orchestrator_event_id": orch_evt_id or "",
                        "adapter_event_id": effective_adapter_evt_id or "",
                    },
                    scene_override=scene_now,
                )
                return False

            if structured_evidence is not None:
                expected_ref = orch_target or adapter_pending or {}
                if (
                    expected_ref.get("map_id") is not None
                    and structured_evidence.map_id != expected_ref.get("map_id")
                ) or (
                    structured_evidence.target_id is not None
                    and expected_ref.get("target_id") is not None
                    and structured_evidence.target_id != expected_ref.get("target_id")
                ):
                    self._safe_log(
                        now_ms=now_ms,
                        category="unknown_nav_clear_rejected",
                        summary="未知导航核销被拒绝：结构化核查证据目标与待核清提交不一致",
                        result="REJECTED",
                        human_review_required=True,
                        human_annotation=f"操作员 {cleaned_op} 结构化证据目标不匹配",
                        metadata={"reason_code": "structured_evidence_target_mismatch"},
                        scene_override=scene_now,
                    )
                    return False

            # 若适配器实现 NavUnknownClearancePort，严格使用绑定的原始适配器事件号发起核销
            adapter_clear_fn = getattr(self._nav, "acknowledge_unknown_submission_cleared", None)
            adapter_cleared: bool | None = None
            target_adapter_evt = (
                bound_adapter_evt_id or cur_adapter_evt_id or cleaned_evt or orch_evt_id or ""
            )

            def _rollback_adapter_clearance(reason_tag: str) -> bool:
                if adapter_cleared is not True or not target_adapter_evt:
                    return False
                rollback_fn = getattr(self._nav, "rollback_unknown_submission_clearance", None)
                if not callable(rollback_fn):
                    return False
                try:
                    return rollback_fn(event_id=target_adapter_evt, reason=reason_tag) is True
                except Exception:
                    return False

            if callable(adapter_clear_fn):
                try:
                    adapter_cleared = (
                        adapter_clear_fn(
                            event_id=target_adapter_evt,
                            operator_id=cleaned_op,
                            evidence=eff_evidence,
                            now_ms=now_ms,
                        )
                        is True
                    )
                except Exception as exc:
                    self._safe_log(
                        now_ms=now_ms,
                        category="unknown_nav_clear_rejected",
                        summary=f"未知导航核销被拒绝：导航适配器核销异常（{type(exc).__name__}），保留锁定",
                        result="REJECTED",
                        human_review_required=True,
                        human_annotation=f"操作员 {cleaned_op} 底层导航核销异常",
                        metadata={
                            "reason_code": "adapter_clearance_exception",
                            "adapter_cleared": False,
                            "error": redact_audit_text(str(exc)),
                        },
                        scene_override=scene_now,
                    )
                    return False
                if adapter_cleared is not True:
                    self._safe_log(
                        now_ms=now_ms,
                        category="unknown_nav_clear_rejected",
                        summary="未知导航核销被拒绝：导航适配器未确认核销，保留编排未知导航锁定",
                        result="REJECTED",
                        human_review_required=True,
                        human_annotation=f"操作员 {cleaned_op} 底层导航适配器拒绝核销",
                        metadata={
                            "reason_code": "adapter_clearance_rejected",
                            "adapter_cleared": False,
                            "adapter_event_id": effective_adapter_evt_id or "",
                        },
                        scene_override=scene_now,
                    )
                    return False

            # C08 V2.4 检查点 1：核销返回后先核验期间未发生并发停止/新安全风险；若冲突则回滚适配器且绝不写 CLEARED
            with self._lock:
                if self._state_epoch != epoch_before or self._unknown_nav_event_id != orch_evt_id:
                    scene_after = self._scene
                    race_blocked = True
                else:
                    scene_after = self._scene
                    race_blocked = False

            if race_blocked:
                rolled_back = _rollback_adapter_clearance("new_risk_during_clearance")
                self._safe_log(
                    now_ms=now_ms,
                    category="unknown_nav_clear_rejected",
                    summary="未知导航核销被拒绝：核销期间出现新的安全风险或状态切换，旧核销已作废",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 核销因新安全风险被作废",
                    metadata={
                        "reason_code": "new_risk_during_clearance",
                        "adapter_rolled_back": rolled_back,
                    },
                    scene_override=scene_after,
                )
                return False

            # C08 V2.4 检查点 2：严格确认 CLEARED 审计持久化返回字面 True 后方可清除编排锁定；失败则回滚适配器并保留待核记录
            clear_meta: dict[str, Any] = {
                "operator_id": cleaned_op,
                "orchestrator_event_id": orch_evt_id or "",
                "adapter_event_id": effective_adapter_evt_id or "",
                "target": orch_target or adapter_pending or {},
                "evidence": eff_evidence,
                "adapter_cleared": adapter_cleared,
            }
            if structured_evidence is not None:
                clear_meta["structured_evidence"] = structured_evidence.model_dump(mode="json")
            safe_meta = redact_audit_value(clear_meta)
            cleared_entry = AuditLogEntry(
                event_id=f"evt_{uuid.uuid4().hex[:12]}",
                timestamp_ms=now_ms,
                site_id=self.config.site_id,
                scene=scene_after,
                category="unknown_nav_cleared",
                summary=redact_audit_text(f"人工核清缺号/未知导航状态：{eff_evidence}"),
                result="CLEARED",
                human_review_required=False,
                human_annotation=redact_audit_text(f"操作员 {cleaned_op} 现场确认未知导航任务已停止"),
                metadata=safe_meta if isinstance(safe_meta, dict) else {},
            )
            audit_persisted = False
            audit_err = ""
            try:
                audit_persisted = self._audit.append_event(cleared_entry) is True
            except Exception as exc:
                audit_persisted = False
                audit_err = type(exc).__name__

            if not audit_persisted:
                rolled_back = _rollback_adapter_clearance("audit_persist_failed")
                self._safe_log(
                    now_ms=now_ms,
                    category="unknown_nav_clear_rejected",
                    summary="未知导航核销被拒绝：CLEARED 审计记录未确认持久化，已保留待核清锁定",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 核销审计落库失败",
                    metadata={
                        "reason_code": "clearance_audit_persist_failed",
                        "audit_error": audit_err,
                        "adapter_rolled_back": rolled_back,
                    },
                    scene_override=scene_after,
                )
                return False

            # C08 V2.5 检查点 3：CLEARED 审计已确认落库，拿锁后须再次核验写盘期间未出现新风险或新未知导航，否则回滚并保留新锁定
            race_after_audit = False
            scene_final = scene_after
            with self._lock:
                if self._state_epoch != epoch_before or self._unknown_nav_event_id != orch_evt_id:
                    race_after_audit = True
                    scene_final = self._scene
                else:
                    self._settle_stop_locked(
                        channels_ok=None,
                        remaining_nav=list(self._unconfirmed_nav_tasks),
                        sw_ok=None,
                        clear_unknown_nav=True,
                        escalate_to_fault=False,
                    )
            if race_after_audit:
                rolled_back = _rollback_adapter_clearance("new_risk_during_clearance_audit")
                self._safe_log(
                    now_ms=now_ms,
                    category="unknown_nav_clear_rejected",
                    summary="未知导航核销被拒绝：审计落库期间出现新的安全风险或未知导航，旧核销已作废并保留新锁定",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 核销在审计落库并发竞态中被作废",
                    metadata={
                        "reason_code": "new_risk_during_clearance_audit",
                        "adapter_rolled_back": rolled_back,
                        "superseded_cleared_event_id": cleared_entry.event_id,
                    },
                    scene_override=scene_final,
                )
                return False
            return True
        finally:
            with self._lock:
                self._nav_clearance_in_flight = max(0, self._nav_clearance_in_flight - 1)

    def _assert_audit_writable(self) -> None:
        """需审计留痕的业务动作前校验审计存储可写（S01）；绝不在急停/停机路径调用。"""
        try:
            ok = self._audit.health_check() is True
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

    def _recheck_local_safety_before_commit(self) -> tuple[bool, str, str, tuple[str, ...], bool, str | None, str | None]:
        """P0-R02：提交 IDLE 前执行零 HDS 网络开销的本地实时安全态复核（读本地急停态与待处理事件）。"""
        try:
            estop_state = self._safety.get_emergency_state()
            if not isinstance(estop_state, EmergencyState):
                raise TypeError("无效 EmergencyState")
        except Exception as exc:
            sw_id, hw_id = self._read_pending_safety_event_ids()
            return (
                False,
                f"提交前本地安全状态读取异常：{exc}",
                "safety_unavailable",
                ("emergency_state_error",),
                True,
                sw_id,
                hw_id,
            )
        sw_id, hw_id = self._read_pending_safety_event_ids()
        if estop_state.reason == "Reason_SAFETY_MONITOR_UNAVAILABLE":
            return (
                False,
                f"提交前检测到安全监控不可用（{estop_state.reason}）",
                "safety_unavailable",
                ("Reason_SAFETY_MONITOR_UNAVAILABLE",),
                True,
                sw_id,
                hw_id,
            )
        if estop_state.wired_emergency_stop or estop_state.wireless_emergency_stop:
            return (
                False,
                f"提交前检测到物理急停触发（{estop_state.reason}）",
                "hardware_estop",
                (estop_state.reason,),
                False,
                sw_id,
                hw_id,
            )
        if estop_state.software_emergency_stop:
            return (
                False,
                f"提交前检测到软件急停仍处于触发状态（{estop_state.reason}）",
                "software_estop",
                (estop_state.reason,),
                False,
                sw_id,
                hw_id,
            )
        if hw_id is not None:
            return (
                False,
                "提交前检测到未消费的硬件急停事件（A2000003）",
                "hardware_estop",
                ("A2000003",),
                False,
                sw_id,
                hw_id,
            )
        if sw_id is not None:
            return (
                False,
                "提交前检测到未消费的软件急停安全事件",
                "h1_fatal",
                ("pending_software_estop",),
                True,
                sw_id,
                hw_id,
            )
        return True, "", "clear", (), False, None, None

    def _inspect_safety_state(
        self,
    ) -> tuple[bool, bool, str, str, tuple[str, ...], bool, int | None, str | None, str | None]:
        """统一核验安全通道健康、底层急停与 HDS 致命告警（P0-R01/03、P1-R06/07/19）。

        严格拒绝空/非法/倒序/同序异内容 SafetySnapshot；健康检查失败仍保留 pending_*_estop_id。
        返回 (estop_clear, alerts_clear, reason, risk_kind, alert_signature, need_software_estop, snapshot_seq, sw_event_id, hw_event_id)。
        """
        snapshot_seq: int | None = None
        snap_sw_id: str | None = None
        snap_hw_id: str | None = None
        snap_fn = getattr(self._safety, "get_safety_snapshot", None)
        if callable(snap_fn):
            try:
                snap = snap_fn()
                if not isinstance(snap, SafetySnapshot):
                    raise TypeError(f"无效的 SafetySnapshot 类型：{type(snap).__name__}")
                if type(snap.healthy) is not bool or type(snap.snapshot_seq) is not int or snap.snapshot_seq < 1:
                    raise ValueError("SafetySnapshot 缺少合法 healthy/snapshot_seq")
            except Exception as exc:
                sw_id, hw_id = self._read_pending_safety_event_ids()
                return (
                    False,
                    False,
                    f"安全快照获取或校验异常：{exc}",
                    "safety_unavailable",
                    ("safety_snapshot_error",),
                    True,
                    None,
                    sw_id,
                    hw_id,
                )
            snapshot_seq = snap.snapshot_seq
            snap_sw_id = snap.sw_event_id.strip() if isinstance(snap.sw_event_id, str) and snap.sw_event_id.strip() else None
            snap_hw_id = snap.hw_event_id.strip() if isinstance(snap.hw_event_id, str) and snap.hw_event_id.strip() else None
            # P1-R19：拒绝倒序快照与同序异内容快照
            fp = (
                snap.healthy,
                snap.emergency_state.wired_emergency_stop,
                snap.emergency_state.wireless_emergency_stop,
                snap.emergency_state.software_emergency_stop,
                snap.emergency_state.reason,
                tuple(sorted((a.alert_id, a.alert_code, a.level.value) for a in snap.active_alerts)),
                tuple(sorted((a.alert_id, a.alert_code, a.level.value) for a in snap.pending_critical_alerts)),
                snap_sw_id,
                snap_hw_id,
            )
            with self._lock:
                if snapshot_seq < self._max_seen_snapshot_seq:
                    sw_id, hw_id = self._read_pending_safety_event_ids()
                    return (
                        False,
                        False,
                        f"安全快照序号倒序（收到 {snapshot_seq} < 已见 {self._max_seen_snapshot_seq}），已拒绝采信",
                        "safety_unavailable",
                        ("safety_snapshot_reordered",),
                        False,
                        None,
                        snap_sw_id or sw_id,
                        snap_hw_id or hw_id,
                    )
                if snapshot_seq == self._max_seen_snapshot_seq and self._last_snapshot_fingerprint is not None and fp != self._last_snapshot_fingerprint:
                    sw_id, hw_id = self._read_pending_safety_event_ids()
                    return (
                        False,
                        False,
                        f"安全快照同序号（{snapshot_seq}）内容矛盾，已拒绝采信",
                        "safety_unavailable",
                        ("safety_snapshot_conflict",),
                        True,
                        None,
                        snap_sw_id or sw_id,
                        snap_hw_id or hw_id,
                    )
                self._max_seen_snapshot_seq = snapshot_seq
                self._last_snapshot_fingerprint = fp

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
                    snap_sw_id or sw_id,
                    snap_hw_id or hw_id,
                )
            estop_state = snap.emergency_state
            alerts: list[HDSAlert] = list(snap.active_alerts) + list(snap.pending_critical_alerts)
        else:
            health_fn = getattr(self._safety, "health_check", None)
            if callable(health_fn):
                try:
                    safety_healthy = health_fn() is True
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

        attr_sw_id, attr_hw_id = self._read_pending_safety_event_ids()
        sw_id = snap_sw_id or attr_sw_id
        hw_id = snap_hw_id or attr_hw_id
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
            codes = tuple(
                sorted({f"{a.alert_code}:{a.alert_id}" if a.alert_id else a.alert_code for a in h1_alerts + estop_alerts})
            )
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
                codes = tuple(
                    sorted({f"{a.alert_code}:{a.alert_id}" if a.alert_id else a.alert_code for a in estop_alerts})
                )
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

    @staticmethod
    def _build_risk_tokens(
        risk_kind: str,
        alert_signature: tuple[str, ...],
        sw_event_id: str | None,
        hw_event_id: str | None,
    ) -> set[tuple[str, str]]:
        """P1-R07：构建结构化风险要素集，用于精确区分上升沿升级、子集收缩与复发。"""
        tokens: set[tuple[str, str]] = set()
        if risk_kind == "software_estop":
            tokens.add(("sw_echo", alert_signature[0] if alert_signature else "sw"))
            return tokens
        for item in alert_signature:
            tokens.add((risk_kind if risk_kind == "safety_unavailable" else "alert", item))
        if risk_kind == "hardware_estop" and not alert_signature:
            tokens.add(("hw_estop", "triggered"))
        if hw_event_id:
            tokens.add(("hw_event", hw_event_id))
        if sw_event_id:
            tokens.add(("sw_event", sw_event_id))
        return tokens

    def _record_seen_event_id_locked(self, event_id: str | None) -> None:
        if not event_id:
            return
        if event_id not in self._seen_safety_event_ids:
            self._seen_safety_event_ids.append(event_id)
            if len(self._seen_safety_event_ids) > 256:
                self._seen_safety_event_ids.pop(0)

    def _acknowledge_safety_snapshot_if_supported(
        self,
        snapshot_seq: int | None,
        hw_event_id: str | None = None,
        *,
        now_ms: int = 0,
    ) -> None:
        """P0-R01：仅允许本轮处置者在全部本地停机与在途任务完全核清后消费对应事件；ACK 失败可观测并仅重试欠项。"""
        with self._lock:
            fully_settled = (
                self._scene == SceneMode.ESTOP
                and self._owner == ControlOwner.HUMAN
                and self._stop_in_flight == 0
                and not self._nav_dispatches_in_flight
                and not self._exec_in_flight
                and not self._stop_unconfirmed_reason
                and not self._active_nav_tasks
            )
            if not fully_settled:
                if hw_event_id:
                    self._pending_hw_ack_ids.add(hw_event_id)
                if snapshot_seq is not None:
                    self._pending_snap_ack_seqs.add(snapshot_seq)
                return
            snaps_to_ack = sorted(
                self._pending_snap_ack_seqs | ({snapshot_seq} if snapshot_seq is not None else set())
            )
            hw_to_ack = sorted(
                self._pending_hw_ack_ids | ({hw_event_id} if hw_event_id else set())
            )

        if snaps_to_ack:
            ack_fn = getattr(self._safety, "acknowledge_critical_alerts", None)
            if callable(ack_fn):
                target_seq = snaps_to_ack[-1]
                ack_ok = False
                ack_err = ""
                try:
                    res = ack_fn(target_seq)
                    ack_ok = res is not False
                except Exception as exc:
                    ack_ok = False
                    ack_err = str(exc)
                with self._lock:
                    if ack_ok:
                        self._pending_snap_ack_seqs = {
                            s for s in self._pending_snap_ack_seqs if s > target_seq
                        }
                    else:
                        self._pending_snap_ack_seqs.add(target_seq)
                if not ack_ok:
                    self._safe_log(
                        now_ms=now_ms,
                        category="safety_ack_failed",
                        summary=f"安全快照关键告警确认消费失败（snapshot_seq={target_seq}）",
                        result="ACK_FAILED",
                        human_review_required=True,
                        metadata={"snapshot_seq": target_seq, "error": ack_err},
                        scene_override=SceneMode.ESTOP,
                    )

        if hw_to_ack:
            ack_hw_fn = getattr(self._safety, "acknowledge_hardware_estop", None)
            if callable(ack_hw_fn):
                for hid in hw_to_ack:
                    ack_ok = False
                    ack_err = ""
                    try:
                        ack_ok = ack_hw_fn(hid) is True
                    except Exception as exc:
                        ack_ok = False
                        ack_err = str(exc)
                    with self._lock:
                        if ack_ok:
                            self._pending_hw_ack_ids.discard(hid)
                        else:
                            self._pending_hw_ack_ids.add(hid)
                    if not ack_ok:
                        self._safe_log(
                            now_ms=now_ms,
                            category="safety_ack_failed",
                            summary=f"底层硬急停事件消费确认失败（event_id={hid}），将保留欠项重试",
                            result="ACK_FAILED",
                            human_review_required=True,
                            metadata={"hw_event_id": hid, "error": ack_err},
                            scene_override=SceneMode.ESTOP,
                        )

    def _inspect_safety_state_guarded(
        self,
        *,
        now_ms: int | None = None,
        require_fresh_after_mono_s: float | None = None,
    ) -> tuple[bool, bool, str, str, tuple[str, ...], bool, int | None, str | None, str | None, bool]:
        """P1-R20：统一管住无内置限频快照端口的全部读入口（轮询/自检/恢复/force_consume）。

        - 仅当端口显式声明 `has_internal_rate_limit is True` 时免除编排限频；
        - 对实现 `get_safety_snapshot` 但未声明 `has_internal_rate_limit is True` 的端口，
          按设备实例与单调时钟严格执行 >= alert_poll_interval_sec（至少 5.0s）限频与并发单飞：
          4.999s 不发、5.000s 可发、失败预占位不突破、墙钟回拨/前跳绝不穿透；
          限频窗内仅消费已观察缓存及零 RPC 的待处理事件，恢复时不采信锁定前拍的旧正常缓存。
        返回 (*_inspect_safety_state_tuple, performed_live_read)。
        """
        if getattr(self._safety, "has_internal_rate_limit", None) is True:
            return (*self._inspect_safety_state(), True)

        if not callable(getattr(self._safety, "get_safety_snapshot", None)):
            return (*self._inspect_safety_state(), True)

        min_gap_sec = max(5.0, float(self.config.polling_guard.alert_poll_interval_sec))
        rate_state = _get_safety_port_rate_state(self._safety, self._fallback_rate_state)
        mono_now = float(self._monotonic())
        cached_result: _SafetyInspectionTuple | None = None
        cached_mono_s: float | None = None
        acquired = False
        with rate_state.lock:
            can_poll = (not rate_state.in_flight) and (
                rate_state.last_poll_mono_s is None
                or (mono_now - rate_state.last_poll_mono_s) >= min_gap_sec
            )
            if can_poll:
                rate_state.in_flight = True
                # 先占位单调时间戳：即使本次查询抛错或慢阻塞，并发与失败均不突破 5s 红线
                rate_state.last_poll_mono_s = mono_now
                if now_ms is not None:
                    rate_state.last_poll_now_ms = now_ms
                self._last_hds_poll_mono_s = mono_now
                if now_ms is not None:
                    self._last_hds_poll_now_ms = now_ms
                acquired = True
            else:
                cached_result = rate_state.last_result
                cached_mono_s = rate_state.last_result_mono_s

        if acquired:
            res: _SafetyInspectionTuple | None = None
            try:
                res = self._inspect_safety_state()
                return (*res, True)
            finally:
                with rate_state.lock:
                    rate_state.in_flight = False
                    if res is not None:
                        rate_state.last_result = res
                        rate_state.last_result_mono_s = mono_now

        # 限频窗口内绝不发新 RPC：先消费零 HDS 开销的待处理事件，保证急停与待办处置不被限频
        sw_id, hw_id = self._read_pending_safety_event_ids()
        if sw_id is not None or hw_id is not None:
            return (
                False,
                False,
                "限频窗口内消费已有待处理安全事件",
                "h1_fatal" if sw_id is not None else "hardware_estop",
                ("pending_software_estop",) if sw_id is not None else ("A2000003",),
                sw_id is not None,
                cached_result[6] if cached_result is not None else None,
                sw_id,
                hw_id,
                False,
            )

        if cached_result is None:
            return (
                False,
                False,
                "安全快照查询正在进行中且尚无已验证快照（限频保护）",
                "safety_rate_limited",
                ("safety_poll_in_flight",),
                False,
                None,
                None,
                None,
                False,
            )

        if (
            require_fresh_after_mono_s is not None
            and cached_result[0]
            and cached_result[1]
            and (cached_mono_s is None or cached_mono_s <= require_fresh_after_mono_s)
        ):
            return (
                False,
                False,
                "安全快照拍于本次安全锁定之前，须满最小轮询间隔取得解除后的新鲜安全快照",
                "safety_rate_limited",
                ("stale_cached_snapshot",),
                False,
                cached_result[6],
                None,
                None,
                False,
            )

        return (*cached_result, False)

    def _evaluate_safety_clear(self) -> tuple[bool, bool, str]:
        """兼容既有 3 元组签名：返回 (estop_clear, alerts_clear, reason)。"""
        estop_clear, alerts_clear, reason, _, _, _, _, _, _, _ = self._inspect_safety_state_guarded()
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
        """P0-R01/03 & P1-R05/06/07 & C07：延迟 ACK、上升沿去重、子集收缩不双计、同事件软急停单飞重试、风险代次轮换恢复事件。"""
        full_sig = (risk_kind, alert_signature)
        incoming_tokens = self._build_risk_tokens(risk_kind, alert_signature, sw_event_id, hw_event_id)
        peek_rv, _, _ = self._peek_adapter_risk_version()
        is_ack_only = False
        with self._lock:
            already_estop = self._scene == SceneMode.ESTOP and self._owner == ControlOwner.HUMAN
            # P1-R06：忽略已处置过的历史旧事件重放（非当前未核清欠项）
            sw_is_old_replay = bool(
                sw_event_id
                and sw_event_id in self._seen_safety_event_ids
                and sw_event_id != self._latched_sw_event_id
            )
            hw_is_old_replay = bool(
                hw_event_id
                and hw_event_id in self._seen_safety_event_ids
                and hw_event_id != self._latched_hw_event_id
                and hw_event_id not in self._pending_hw_ack_ids
            )
            if already_estop and (sw_is_old_replay or hw_is_old_replay) and not (
                (sw_event_id and not sw_is_old_replay) or (hw_event_id and not hw_is_old_replay)
            ):
                return True

            new_sw_event = bool(sw_event_id) and (sw_event_id != self._latched_sw_event_id)
            new_hw_event = bool(hw_event_id) and (hw_event_id != self._latched_hw_event_id)
            new_risk_version = bool(
                peek_rv is not None
                and self._active_recovery_risk_version is not None
                and peek_rv > self._active_recovery_risk_version
            )
            reappeared_after_clear = already_estop and (not self._risk_active_currently) and (
                risk_kind != "software_estop"
            )
            # P1-R07：子集收缩不视作新风险；仅当出现新要素（上升沿）或清除后复发才视作新事件
            subset_of_latched = (
                already_estop
                and self._risk_active_currently
                and bool(incoming_tokens)
                and incoming_tokens.issubset(self._active_risk_tokens)
            )
            # 特例：先同时报 H1+A2000003 后缩减为仅硬件急停（不含 H1），也属于子集收缩
            hw_subset_after_h1 = (
                already_estop
                and self._risk_active_currently
                and risk_kind == "hardware_estop"
                and not new_hw_event
                and (
                    any(k == "hw_event" or (k == "alert" and v.startswith("A2000003")) for k, v in self._active_risk_tokens)
                    or self._latched_safety_signature is not None
                    and self._latched_safety_signature[0] in ("h1_fatal", "hardware_estop")
                )
            )
            sw_echo = (
                risk_kind == "software_estop"
                and self._latched_sw_estop_sent
                and already_estop
                and (not new_risk_version)
            )

            same_risk = (
                already_estop
                and (not reappeared_after_clear)
                and (not new_sw_event)
                and (not new_hw_event)
                and (not new_risk_version)
                and (
                    self._latched_safety_signature == full_sig
                    or subset_of_latched
                    or hw_subset_after_h1
                    or sw_echo
                )
            )
            need_retry_sw = need_software_estop and (
                (not self._latched_sw_estop_sent)
                or self._unconfirmed_sw_estop
                or new_sw_event
                or reappeared_after_clear
            )
            # P1-R05：同事件软急停正在单飞重试中时，并行读者不得重复发第二笔软件急停
            if need_retry_sw and same_risk and self._sw_estop_retry_in_flight:
                return True

            has_residual = (
                bool(self._active_nav_tasks)
                or self._unconfirmed_channels
                or self._unconfirmed_unknown_nav
                or bool(self._unconfirmed_nav_tasks)
                or (self._active_worken_start_ms is not None)
            )
            has_pending_ack = bool(
                (hw_event_id and hw_event_id in self._pending_hw_ack_ids)
                or (snapshot_seq is not None and snapshot_seq in self._pending_snap_ack_seqs)
            )
            if self._safety_lock_in_progress > 0 and same_risk and not need_retry_sw:
                # P0-R01：并行读者在线程 A 仍在处置期间严禁提前 ACK！
                return True
            if same_risk and not need_retry_sw and not has_residual:
                if has_pending_ack and self._safety_lock_in_progress == 0:
                    # 仅重试欠项 ACK，不重发已成功的软件急停与停音
                    self._safety_lock_in_progress += 1
                    is_ack_only = True
                else:
                    return True
            else:
                self._safety_lock_in_progress += 1
                if need_retry_sw:
                    self._sw_estop_retry_in_flight = True
                self._scene = SceneMode.ESTOP
                self._owner = ControlOwner.HUMAN
                self._last_safety_lock_mono_s = float(self._monotonic())
                self._risk_active_currently = True
                if reappeared_after_clear or not already_estop:
                    self._active_risk_tokens = set(incoming_tokens)
                else:
                    self._active_risk_tokens.update(incoming_tokens)
                self._latched_safety_signature = full_sig
                if sw_event_id:
                    self._latched_sw_event_id = sw_event_id
                    self._record_seen_event_id_locked(sw_event_id)
                if hw_event_id:
                    self._latched_hw_event_id = hw_event_id
                    self._record_seen_event_id_locked(hw_event_id)
                preferred_rec_evt = hw_event_id or sw_event_id
                self._issue_recovery_event_id_locked(
                    preferred_id=preferred_rec_evt,
                    require_explicit=bool(hw_event_id or sw_event_id or new_risk_version),
                    force_rotate=(not already_estop) or (not same_risk),
                )
                if peek_rv is not None:
                    self._active_recovery_risk_version = max(
                        self._active_recovery_risk_version or 0, peek_rv
                    )
                if need_software_estop:
                    self._latched_sw_estop_sent = True
                self._state_epoch += 1
                should_count = (not already_estop) or (not same_risk)

        try:
            if is_ack_only:
                self._acknowledge_safety_snapshot_if_supported(
                    snapshot_seq, hw_event_id, now_ms=now_ms
                )
                return True
            self.trigger_estop(
                reason=reason,
                now_ms=now_ms,
                operator_id=operator_id,
                trigger_software=need_retry_sw,
                safety_signature=full_sig,
                count_metric=should_count,
                rotate_recovery_event=False,
            )
            self._acknowledge_safety_snapshot_if_supported(
                snapshot_seq, hw_event_id, now_ms=now_ms
            )
        finally:
            with self._lock:
                self._safety_lock_in_progress = max(0, self._safety_lock_in_progress - 1)
                if need_retry_sw and not is_ack_only:
                    self._sw_estop_retry_in_flight = False
        return True

    def _cancel_tracked_nav_tasks(self) -> tuple[bool, list[str], list[str]]:
        """逐个取消全部已登记活跃及未核清导航（P0-R06：包含 _unconfirmed_nav_tasks 重试，禁止空扫描）。"""
        with self._lock:
            seen: set[str] = set()
            candidates: list[str] = []
            for tid in (*self._active_nav_tasks, *sorted(self._unconfirmed_nav_tasks)):
                if tid and tid not in seen:
                    seen.add(tid)
                    candidates.append(tid)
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
            for tid in cancelled_set:
                self._nav_task_states.pop(tid, None)
                self._nav_task_meta.pop(tid, None)
                self._nav_running_logging.discard(tid)
            for tid in remaining:
                if tid not in self._active_nav_tasks:
                    self._active_nav_tasks.append(tid)
                self._nav_task_states.setdefault(tid, "ACCEPTED")
        return all_cancelled, remaining, cancelled_ids

    def _stop_tasks_on_self_check_failure(self, now_ms: int) -> None:
        """P1-R04：普通依赖自检失败进入 FAULT 时，必须停止已有旧导航与旧在途动作并记录未确认责任。"""
        with self._lock:
            has_old = bool(
                self._active_nav_tasks
                or self._unconfirmed_nav_tasks
                or self.executor.active_trace_id
                or self.executor.active_motion_id
                or self._active_publicity_channels
            )
            if not has_old:
                return
            self._stop_in_flight += 1
            op_seq = self._next_stop_seq_locked()
            extra_traces, extra_motions = self._collect_pending_stop_targets_locked()
            active_worken = self._pop_active_worken_locked()
            self._active_publicity_phase = None
            self._active_publicity_channels.clear()

        raw_stop: Any = {}
        targets: dict[str, list[str]] = {"tts_succeeded": [], "tts_failed": [], "motion_succeeded": [], "motion_failed": []}
        remaining_nav: list[str] = []
        cancelled_nav: list[str] = []
        try:
            raw_stop, targets = self._invoke_executor_stop(
                extra_trace_ids=extra_traces,
                extra_motion_ids=extra_motions,
            )
            _, remaining_nav, cancelled_nav = self._cancel_tracked_nav_tasks()
        finally:
            _, motion_audio_ok, tts_ok, hal_ok, motion_ok, extra_failed = self._parse_stop_info(
                raw_stop, mark_missing_failed=True
            )
            self._finalize_worken_settlement(active_worken, now_ms, stop_confirmed=motion_audio_ok)
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                self._settle_stop_locked(
                    remaining_nav=remaining_nav,
                    cancelled_nav=cancelled_nav,
                    sw_ok=None,
                    escalate_to_fault=True,
                    op_seq=op_seq,
                    tts_ok=tts_ok,
                    hal_ok=hal_ok,
                    motion_ok=motion_ok,
                    tts_succeeded=targets.get("tts_succeeded"),
                    tts_failed=targets.get("tts_failed"),
                    motion_succeeded=targets.get("motion_succeeded"),
                    motion_failed=targets.get("motion_failed"),
                    extra_failed_keys=extra_failed,
                    extra_checked_ok=motion_audio_ok,
                )

    def run_self_check(self, now_ms: int, operator_id: str) -> SelfCheckReport:
        """启动前自检（P0-R02 / P0-R11 / P1-R02 / P1-R04）：单次互斥、离锁外检、提交前新鲜安全复核、失败撤销旧任务。"""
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
            if self._self_check_in_flight > 0:
                return SelfCheckReport(
                    passed=False,
                    checks={"self_check_exclusive": False},
                    details={"self_check_exclusive": "已有启动自检正在执行中，拒绝并发重入"},
                )
            if (
                self._scene in (SceneMode.FAULT, SceneMode.MANUAL_OVERRIDE)
                or self._owner == ControlOwner.HUMAN
                or self._stop_in_flight > 0
                or self._recovery_in_flight > 0
                or self._has_stale_nav_dispatch_locked()
                or self._has_stale_exec_in_flight_locked()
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
                return fn() is True
            except Exception:
                return False

        need_stop_old_tasks = False
        try:
            estop_clear, alerts_clear, safety_reason, risk_kind, alert_sig, need_sw, snap_seq, sw_evt, hw_evt, _ = (
                self._inspect_safety_state_guarded(now_ms=now_ms)
            )
            if not (estop_clear and alerts_clear):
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
                if risk_kind == "safety_rate_limited":
                    with self._lock:
                        if self._state_epoch == epoch and self._scene == SceneMode.SELF_CHECK:
                            self._scene = SceneMode.FAULT
                            self._self_check_passed = False
                            self._state_epoch += 1
                            self._issue_recovery_event_id_locked()
                        scene_on_rl = self._scene
                    self._safe_log(
                        now_ms=now_ms,
                        category="self_check",
                        summary=f"系统启动自检暂未取得已验证安全快照（限频保护）：{safety_reason}",
                        result="FAIL",
                        human_review_required=True,
                        human_annotation=f"操作员 {operator_id} 触发启动自检",
                        metadata={"checks": checks},
                        scene_override=scene_on_rl,
                    )
                    return SelfCheckReport(passed=False, checks=checks, details=details)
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
                    category="self_check",
                    summary=f"系统启动自检检出安全危险并立即锁定急停：{safety_reason}",
                    result="FAIL",
                    human_review_required=True,
                    human_annotation=f"操作员 {operator_id} 触发启动自检",
                    metadata={"checks": checks},
                    scene_override=SceneMode.ESTOP,
                )
                return SelfCheckReport(passed=False, checks=checks, details=details)

            # P0-R11：离锁执行外部硬件准入检查，严禁持 self._lock 等待慢 KB 健康检查
            hw_issues = self._evaluate_hardware_readiness(allow_attached_prestart=True)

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
            for hw_key, hw_reason in hw_issues.items():
                checks[hw_key] = False
                details[hw_key] = hw_reason

            # P0-R02：所有慢端口检查结束后、提交 IDLE 前，复核本地最新安全态（不额外猛轮询 HDS）
            local_ok, local_reason, local_kind, local_sig, local_sw, local_sw_evt, local_hw_evt = (
                self._recheck_local_safety_before_commit()
            )
            if not local_ok:
                self._lock_on_safety_risk(
                    risk_kind=local_kind,
                    reason=local_reason,
                    alert_signature=local_sig,
                    need_software_estop=local_sw,
                    now_ms=now_ms,
                    operator_id=operator_id,
                    sw_event_id=local_sw_evt,
                    hw_event_id=local_hw_evt,
                )
                checks["estop_clear"] = False
                details["estop_clear"] = local_reason
                self._safe_log(
                    now_ms=now_ms,
                    category="self_check",
                    summary=f"自检提交前复核发现安全状态变化并锁定急停：{local_reason}",
                    result="FAIL",
                    human_review_required=True,
                    human_annotation=f"操作员 {operator_id} 触发启动自检",
                    metadata={"checks": checks},
                    scene_override=SceneMode.ESTOP,
                )
                return SelfCheckReport(passed=False, checks=checks, details=details)

            passed = all(checks.values())
            failed_ports = {
                k for k, ok in checks.items()
                if not ok and k not in ("compliance", "estop_clear", "safety_alerts_clear")
            }
            with self._lock:
                # P1-R04：即使自检期间发生接管/急停，也要保留已发现的失败端口记录避免带病恢复
                if failed_ports:
                    self._failed_self_check_ports.update(failed_ports)
                if self._state_epoch != epoch or self._scene == SceneMode.ESTOP:
                    checks["estop_clear"] = False
                    details["estop_clear"] = "自检期间触发急停或状态变更"
                    passed = False
                    self._self_check_passed = False
                else:
                    self._scene = SceneMode.IDLE if passed else SceneMode.FAULT
                    self._self_check_passed = passed
                    self._failed_self_check_ports = set() if passed else set(failed_ports)
                    if not passed:
                        self._state_epoch += 1
                        self._issue_recovery_event_id_locked()
                        need_stop_old_tasks = True
                scene_after = self._scene
        finally:
            with self._lock:
                self._self_check_in_flight = max(0, self._self_check_in_flight - 1)

        if need_stop_old_tasks:
            self._stop_tasks_on_self_check_failure(now_ms)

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
        self._assert_hardware_external_ready()
        with self._lock:
            self._assert_auto_ready_locked()
            if target_scene in (SceneMode.ESTOP, SceneMode.FAULT, SceneMode.MANUAL_OVERRIDE):
                raise ValueError("请通过专用安全/接管接口进入安全状态")
            epoch = self._state_epoch
        self._assert_audit_writable()
        with self._lock:
            self._assert_not_preempted_locked(epoch)
            # P1-R11：仅在底层通道真正停止或被替换后才清相位/通道归属，切场景不凭空丢弃追踪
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
                extra_traces, extra_motions = self._collect_pending_stop_targets_locked()
        else:
            with self._lock:
                extra_traces, extra_motions = self._collect_pending_stop_targets_locked()
        assert cleanup_epoch is not None and op_seq is not None

        raw_stop: Any = {}
        targets: dict[str, list[str]] = {
            "tts_succeeded": [],
            "tts_failed": [],
            "motion_succeeded": [],
            "motion_failed": [],
        }
        safe_meta: dict[str, Any] = {}
        channels_ok = False
        tts_ok: bool | None = None
        hal_ok: bool | None = None
        motion_ok: bool | None = None
        extra_failed: list[str] = []
        cleanup_exc: BaseException | None = None
        try:
            raw_stop, targets = self._invoke_executor_stop(
                extra_trace_ids=extra_traces,
                extra_motion_ids=extra_motions,
            )
            safe_meta, channels_ok, tts_ok, hal_ok, motion_ok, extra_failed = self._parse_stop_info(
                raw_stop, mark_missing_failed=True
            )
        except BaseException as exc:
            cleanup_exc = exc
            channels_ok = False
            tts_ok = hal_ok = motion_ok = False
            extra_failed = [f"stop_exc:{type(exc).__name__}"]
        finally:
            self._finalize_worken_settlement(
                active_worken,
                now_ms,
                stop_confirmed=channels_ok,
            )
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                preempted = (
                    self._state_epoch != cleanup_epoch
                    or self._scene in (SceneMode.ESTOP, SceneMode.MANUAL_OVERRIDE)
                    or self._owner == ControlOwner.HUMAN
                )
                if not channels_ok:
                    self._settle_stop_locked(
                        remaining_nav=[],
                        sw_ok=None,
                        escalate_to_fault=True,
                        op_seq=op_seq,
                        tts_ok=tts_ok if tts_ok is False else None,
                        hal_ok=hal_ok if hal_ok is False else None,
                        motion_ok=motion_ok if motion_ok is False else None,
                        tts_succeeded=targets.get("tts_succeeded"),
                        tts_failed=targets.get("tts_failed"),
                        motion_succeeded=targets.get("motion_succeeded"),
                        motion_failed=targets.get("motion_failed"),
                        extra_failed_keys=extra_failed,
                    )
                else:
                    self._settle_stop_locked(
                        remaining_nav=[],
                        sw_ok=None,
                        escalate_to_fault=False,
                        op_seq=op_seq,
                        tts_ok=tts_ok,
                        hal_ok=hal_ok,
                        motion_ok=motion_ok,
                        tts_succeeded=targets.get("tts_succeeded"),
                        tts_failed=targets.get("tts_failed"),
                        motion_succeeded=targets.get("motion_succeeded"),
                        motion_failed=targets.get("motion_failed"),
                        extra_checked_ok=True,
                    )
                    if not preempted:
                        self._scene = success_scene
                        self._state_epoch += 1
                scene_after = self._scene
                unconfirmed_reason = self._stop_unconfirmed_reason

        if cleanup_exc is not None:
            self._safe_log(
                now_ms=now_ms,
                category=category,
                summary=f"{failure_summary}（停机调用异常：{type(cleanup_exc).__name__}）",
                result="STOP_INCOMPLETE",
                human_review_required=True,
                human_annotation=human_annotation,
                metadata={**safe_meta, "stop_unconfirmed_reason": unconfirmed_reason},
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
                    metadata={**safe_meta, "stop_unconfirmed_reason": unconfirmed_reason},
                    scene_override=scene_after,
                )
            with self._lock:
                self._assert_not_preempted_locked(cleanup_epoch)
            raise RuntimeError("宣传清理期间发生控制状态切换，当前旧请求已中止")

        return safe_meta, channels_ok, scene_after, False

    def stop_current_execution(self, operator_id: str, now_ms: int, reason: str = "手动停止") -> None:
        """随时停止当前动作、语音与活跃导航（A01 + P0-R06 + P1-R08：按目标重试与核销，绝不泄漏在途计数）。"""
        with self._lock:
            self._state_epoch += 1
            self._stop_in_flight += 1
            op_seq = self._next_stop_seq_locked()
            self._active_publicity_phase = None
            self._active_publicity_channels.clear()
            active_worken = self._pop_active_worken_locked()
            has_nav = bool(self._active_nav_tasks or self._unconfirmed_nav_tasks)
            extra_traces, extra_motions = self._collect_pending_stop_targets_locked()
            if self._scene not in (SceneMode.ESTOP, SceneMode.MANUAL_OVERRIDE, SceneMode.FAULT):
                self._scene = SceneMode.PAUSED

        raw_stop: Any = {}
        targets: dict[str, list[str]] = {
            "tts_succeeded": [],
            "tts_failed": [],
            "motion_succeeded": [],
            "motion_failed": [],
        }
        safe_meta: dict[str, Any] = {}
        motion_audio_ok = False
        tts_ok: bool | None = None
        hal_ok: bool | None = None
        motion_ok: bool | None = None
        extra_failed: list[str] = []
        nav_all_cancelled = False
        remaining_nav: list[str] = []
        cancelled_nav: list[str] = []
        try:
            try:
                raw_stop, targets = self._invoke_executor_stop(
                    extra_trace_ids=extra_traces,
                    extra_motion_ids=extra_motions,
                )
                safe_meta, motion_audio_ok, tts_ok, hal_ok, motion_ok, extra_failed = self._parse_stop_info(
                    raw_stop, mark_missing_failed=True
                )
            except Exception as exc:
                safe_meta = {"stop_error": type(exc).__name__}
                motion_audio_ok = False
                tts_ok = hal_ok = motion_ok = False
                extra_failed = [f"stop_exc:{type(exc).__name__}"]
            nav_all_cancelled, remaining_nav, cancelled_nav = self._cancel_tracked_nav_tasks()
        finally:
            channels_ok = motion_audio_ok and (nav_all_cancelled if has_nav else True)
            self._finalize_worken_settlement(active_worken, now_ms, stop_confirmed=motion_audio_ok)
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
                    tts_succeeded=targets.get("tts_succeeded"),
                    tts_failed=targets.get("tts_failed"),
                    motion_succeeded=targets.get("motion_succeeded"),
                    motion_failed=targets.get("motion_failed"),
                    extra_failed_keys=extra_failed,
                    extra_checked_ok=motion_audio_ok,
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
                **safe_meta,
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
        """隔离区标准动作与文明劝导仲裁（P0-R05/07、P1-R09/12：在途屏障 + 预检期灯态复核 + 三态未知锁定）。"""
        self._assert_hardware_external_ready()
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

        # 2. 锁外读取并校验测试灯态新鲜度（P1-R12 / C11 方案 A：保存不可变副本、零 I/O 本地版本基线与入口单调时基）
        def _read_signal_version() -> int | None:
            getter = getattr(self._signal, "get_signal_state_version", None)
            if callable(getter):
                val = getter()
                return val if type(val) is int else None
            attr = getattr(self._signal, "signal_state_version", None)
            return attr if type(attr) is int else None

        def _peek_signal_cached() -> SignalLampState | None:
            peeker = getattr(self._signal, "peek_cached_lamp_state", None)
            if callable(peeker):
                val = peeker()
                return val if isinstance(val, SignalLampState) else None
            return None

        raw_lamp = self._signal.get_latest_lamp_state()
        lamp = raw_lamp.model_copy(deep=True) if hasattr(raw_lamp, "model_copy") else raw_lamp
        initial_lamp_phase = lamp.phase
        try:
            initial_signal_version = _read_signal_version()
        except Exception:
            initial_signal_version = None
        try:
            initial_cached_lamp = _peek_signal_cached()
        except Exception:
            initial_cached_lamp = None
        has_peek_cached_lamp = initial_cached_lamp is not None
        has_local_signal_observer = (initial_signal_version is not None) or has_peek_cached_lamp
        entry_mono_ms = float(self._monotonic()) * 1000.0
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
                    self._exec_in_flight
                    or self.executor.active_trace_id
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
            self._exec_dispatch_seq += 1
            exec_seq = self._exec_dispatch_seq
            self._exec_in_flight[exec_seq] = epoch

        def _resolve_cur_now_ms() -> int | None:
            if self._clock_ms_fn is not None:
                try:
                    return max(now_ms, int(self._clock_ms_fn()))
                except Exception:
                    return None
            elapsed_ms = max(0, int(round(float(self._monotonic()) * 1000.0 - entry_mono_ms)))
            return now_ms + elapsed_ms

        def _local_signal_still_valid() -> bool:
            """C11 方案 A / P1-R12：零外部网络拉灯的本地版本号、缓存灯态与时钟有效期校验（预检后/动作后/音频最终提交前通用）。"""
            cur_now = _resolve_cur_now_ms()
            if cur_now is None:
                return False
            if not lamp.is_fresh(cur_now, self.config.signal_ttl_sec):
                return False
            if initial_signal_version is not None:
                try:
                    cur_ver = _read_signal_version()
                except Exception:
                    return False
                if cur_ver != initial_signal_version:
                    return False
            if has_peek_cached_lamp:
                try:
                    cached_lamp = _peek_signal_cached()
                except Exception:
                    return False
                if cached_lamp is None:
                    return False
                if cached_lamp.phase != initial_lamp_phase:
                    return False
                if not cached_lamp.is_fresh(cur_now, self.config.signal_ttl_sec):
                    return False
            if command is not None:
                if not command.authorized or not command.operator_id.strip():
                    return False
                if (
                    command.target_phase is not None
                    and command.target_phase != LampPhase.ANY
                    and command.target_phase != lamp.phase
                ):
                    return False
                if cur_now - command.issued_at_ms > int(self.config.signal_ttl_sec * 1000):
                    return False
            return True

        def _pre_dispatch_signal_still_valid() -> bool:
            """P1-R12：仅对无本地变化观测接口的纯拉取灯源在媒体预检阻塞或时钟推进时重拉最新灯态。"""
            try:
                latest_lamp = self._signal.get_latest_lamp_state()
            except Exception:
                return False
            cur_now = _resolve_cur_now_ms()
            if cur_now is None:
                return False
            if not latest_lamp.is_fresh(cur_now, self.config.signal_ttl_sec):
                return False
            if latest_lamp.phase != initial_lamp_phase:
                return False
            if command is not None:
                if not command.authorized or not command.operator_id.strip():
                    return False
                if (
                    command.target_phase is not None
                    and command.target_phase != LampPhase.ANY
                    and command.target_phase != latest_lamp.phase
                ):
                    return False
                if cur_now - command.issued_at_ms > int(self.config.signal_ttl_sec * 1000):
                    return False
            return True

        def _should_recheck_external_signal(elapsed_ms: float) -> bool:
            """C11 方案 A：已实现本地零 I/O 变化观测的灯源永不追加外部读灯；纯拉取灯源仅在预检阻塞或时钟前进时复读。"""
            if has_local_signal_observer:
                return False
            if elapsed_ms >= self._signal_recheck_threshold_ms:
                return True
            if self._clock_ms_fn is not None:
                try:
                    return int(self._clock_ms_fn()) != now_ms
                except Exception:
                    return True
            return False

        network_online = self.config.network_mode == "online_lan"
        try:
            with self.executor._orchestrator_dispatch_scope(), self.executor.cancel_scope(
                lambda: self._is_preempted(epoch) or (not _local_signal_still_valid())
            ):
                receipt = self.executor.execute_unit(
                    unit,
                    network_online=network_online,
                    pre_dispatch_check=_pre_dispatch_signal_still_valid,
                    local_validity_check=_local_signal_still_valid,
                    recheck_signal_predicate=_should_recheck_external_signal,
                    is_preempted=lambda: self._is_preempted(epoch),
                )
        except BaseException:
            with self._lock:
                self._exec_in_flight.pop(exec_seq, None)
            raise

        preempted = False
        need_phase_switch_cleanup = False
        phase_cleanup_epoch: int | None = None
        phase_op_seq: int | None = None
        phase_switch_worken: tuple[int, int, bool, int] | None = None
        compensation_failed = False
        unknown_outcome = receipt.motion_unknown or receipt.audio_unknown
        with self._lock:
            self._exec_in_flight.pop(exec_seq, None)
            if self._is_preempted_locked(epoch):
                preempted = True
            else:
                both_ok = receipt.motion_accepted and receipt.audio_accepted and (not unknown_outcome)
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
                elif receipt.motion_unknown:
                    # P1-R09：动作派发超时或返回非布尔（如整数 1），锁定 motion_reset 未知责任待核清
                    self._settle_stop_locked(
                        remaining_nav=[],
                        sw_ok=None,
                        escalate_to_fault=True,
                        motion_ok=False,
                        motion_failed=[unit.motion_id],
                    )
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
                elif any_accepted or receipt.audio_unknown:
                    if any_accepted:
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
                            motion_failed=[unit.motion_id],
                        )
                    elif receipt.audio_unknown:
                        # P1-R09：音频结果未知（(False,'UNCONFIRMED') / 缺号 / 超时），禁止报普通失败放行，锁定未知责任
                        self._settle_stop_locked(
                            remaining_nav=[],
                            sw_ok=None,
                            escalate_to_fault=True,
                            tts_ok=False,
                            extra_failed_keys=["audio_dispatch_unconfirmed"],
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
                late_motion_id=(
                    unit.motion_id
                    if (receipt.motion_accepted and receipt.compensation_reset_ok is not True)
                    else ""
                ),
            )

        phase_cleanup_info: dict[str, Any] = {}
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

        # A04 / P1-05 / P1-R09：动作或语音未知一律 UNCONFIRMED；补偿复位失败或清理失败记 STOP_INCOMPLETE
        if not both_ok:
            if (need_phase_switch_cleanup and not phase_cleanup_ok) or compensation_failed:
                result_code = "STOP_INCOMPLETE"
                reason = (
                    "动作已受理而音频失败，补偿复位动作未确认，已锁定转人工"
                    if compensation_failed
                    else "跨相位切换新指令被拒，且旧相位残留动作或语音停机未确认，已锁定转人工"
                )
            elif unknown_outcome:
                result_code = "UNCONFIRMED"
                reason = (
                    "动作派发超时或回执类型非法，结果未知，已锁定待人工核清"
                    if receipt.motion_unknown
                    else "语音派发结果未确认（缺号/超时/UNCONFIRMED），禁止重播并已锁定待核清"
                )
            elif receipt.audio_mode == "cancelled":
                result_code = "CANCELLED"
                reason = "预检或派发前灯态/指令失效或已被抢占，已中止旧宣传"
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
        """P1-R15：调用前解析兼容签名，绝不捕获业务 TypeError/ValueError 后降参二次调用。"""
        kwargs: dict[str, Any] = {"retry_reason": retry_reason}
        try:
            sig = inspect.signature(finish_fn)
            params = sig.parameters
            accepts_varkw = any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
            )
            if accepts_varkw or "receipt_confirmed" in params:
                kwargs["receipt_confirmed"] = receipt_confirmed
            if accepts_varkw or "audit_event_id" in params:
                kwargs["audit_event_id"] = audit_event_id
        except (TypeError, ValueError):
            pass
        return finish_fn(attempt, **kwargs)

    def _verify_hall_site_only(
        self, res: HallQueryResult, kb_site_id: str
    ) -> tuple[bool, str]:
        """P1-R16：无论是否转人工或静音，均先独立校验知识库与结果站点归属。"""
        if kb_site_id and kb_site_id != "*" and kb_site_id != self.config.site_id:
            return (
                False,
                f"知识库绑定站点（{kb_site_id}）与当前编排站点（{self.config.site_id}）不一致",
            )
        res_site = (getattr(res, "site_id", "") or "").strip()
        if res_site and res_site != "*" and res_site != self.config.site_id:
            return (
                False,
                f"问答结果站点（{res_site}）与当前编排站点（{self.config.site_id}）不一致",
            )
        return True, ""

    def _verify_hall_result_source(
        self, res: HallQueryResult, kb_site_id: str
    ) -> tuple[bool, str, str]:
        """协作 P1-06 / P1-R16 / P2-R03：核验大厅问答站点归属与文档来源；无法核验时必须拒播并转人工。"""
        site_ok, site_reason = self._verify_hall_site_only(res, kb_site_id)
        if not site_ok:
            return False, "", site_reason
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
        """车管大厅窗口业务辅助办理（WH-B1 + P1-R11/16 + P2-R03）：先核验站点再转人工，防外站泄出清单，分列模式与拒播原因。"""
        self._assert_hardware_external_ready()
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
        block_reason = ""
        resolved_selected_doc = ""

        supports_site_fn = getattr(hall_kb, "supports_site", None)
        site_supported = True
        if callable(supports_site_fn):
            try:
                site_supported = supports_site_fn(self.config.site_id) is True
            except Exception:
                site_supported = False
        site_conflict = bool(kb_site_id and kb_site_id != "*" and kb_site_id != self.config.site_id)

        if site_conflict or not site_supported:
            source_verified = False
            block_reason = "source_unverified_blocked"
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
                block_reason=block_reason,
            )
        else:
            query_for_site_fn = getattr(hall_kb, "query_approved_kb_for_site", None)
            if callable(query_for_site_fn):
                res = query_for_site_fn(
                    req, self.config.fallback_threshold, site_id=self.config.site_id
                )
            else:
                res = hall_kb.query_approved_kb(req, threshold=self.config.fallback_threshold)

            # P1-R16：先于 needs_human_review / 低置信度校验站点归属，禁止任何路径越站泄出清单或文档号
            site_ok, site_err = self._verify_hall_site_only(res, kb_site_id)
            if not site_ok:
                source_verified = False
                block_reason = "source_unverified_blocked"
                res = HallQueryResult(
                    answer_text=fallback_text,
                    confidence=0.0,
                    matched_doc_ids=[],
                    selected_doc_id="",
                    checklist_items=[],
                    needs_human_review=True,
                    fallback_reason=site_err,
                    offline_audio_file="",
                    site_id=self.config.site_id,
                    block_reason=block_reason,
                )
            else:
                need_fallback = res.needs_human_review or res.confidence < self.config.fallback_threshold
                fallback_reason = res.fallback_reason or "置信度低于阈值或涉及人工审核边界"
                if not need_fallback:
                    verified, src_doc, verify_reason = self._verify_hall_result_source(res, kb_site_id)
                    if not verified:
                        source_verified = False
                        need_fallback = True
                        block_reason = "source_unverified_blocked"
                        fallback_reason = verify_reason
                    else:
                        resolved_selected_doc = src_doc
                        if (res.selected_doc_id or "").strip() != src_doc or res.block_reason:
                            # P2-R03：保留 KB 返回的 result.site_id 原样，禁止编排补造站点
                            res = res.model_copy(
                                update={
                                    "selected_doc_id": src_doc,
                                    "block_reason": "",
                                }
                            )
                if need_fallback:
                    res = HallQueryResult(
                        answer_text=fallback_text,
                        confidence=0.0 if not source_verified else res.confidence,
                        matched_doc_ids=[] if not source_verified else list(res.matched_doc_ids),
                        selected_doc_id="",
                        checklist_items=[] if not source_verified else list(res.checklist_items),
                        needs_human_review=True,
                        fallback_reason=fallback_reason,
                        offline_audio_file=("" if not source_verified else fallback_audio),
                        site_id=self.config.site_id,
                        block_reason=block_reason,
                    )

        offline_file = (
            ""
            if (self.config.hall_audio_muted or not source_verified)
            else self._resolve_hall_offline_audio(res)
        )

        with self._lock:
            self._assert_not_preempted_locked(epoch)
            self._scene = SceneMode.HALL_SERVICE
            self._exec_dispatch_seq += 1
            exec_seq = self._exec_dispatch_seq
            self._exec_in_flight[exec_seq] = epoch

        try:
            if not source_verified:
                # P1-06 / P2-R03：来源或站点无法核验时严格零播报；静音时分列 audio_mode 与 block_reason
                ok, trace_id = False, ""
                audio_mode = "muted_display_only" if self.config.hall_audio_muted else "source_unverified_blocked"
            elif self.config.hall_audio_muted:
                ok, trace_id, audio_mode = True, "", "muted_display_only"
            else:
                with self.executor._orchestrator_dispatch_scope(), self.executor.cancel_scope(
                    lambda: self._is_preempted(epoch)
                ):
                    ok, trace_id, audio_mode = self.executor.speak_only(
                        text=res.answer_text,
                        offline_file=offline_file,
                        network_online=(self.config.network_mode == "online_lan"),
                        trace_prefix="hall_qa",
                    )
        except BaseException:
            with self._lock:
                self._exec_in_flight.pop(exec_seq, None)
            raise

        preempted = False
        with self._lock:
            self._exec_in_flight.pop(exec_seq, None)
            if self._is_preempted_locked(epoch):
                preempted = True
            else:
                # P1-R11：仅当非静音实际播报替换了底层音频时移除 audio 通道，绝不误清未停掉的宣传 motion 通道
                if (not self.config.hall_audio_muted) and ok:
                    self._active_publicity_channels.discard("audio")
                    if not self._active_publicity_channels:
                        self._active_publicity_phase = None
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
            "block_reason": block_reason,
            "audio_accepted": audio_accepted_meta,
            "docs": res.matched_doc_ids,
            "selected_doc_id": resolved_selected_doc if source_verified and not res.needs_human_review else "",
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
                res.needs_human_review
                or hall_result in ("AUDIO_FAIL", "AUDIO_TOO_LONG", "UNCONFIRMED")
            ),
            metadata=hall_meta,
            scene_override=scene_after,
        )
        # V2.6：可信命中且非静音下语音播报失败/超长/未知时，保留原命中文档与 AUDIO_FAIL 审计事实，
        # 同时将返回结果的 needs_human_review 置 True，使直调、HTTP 双复核字段与持久化待办严格一致。
        if (not res.needs_human_review) and hall_result in (
            "AUDIO_FAIL",
            "AUDIO_TOO_LONG",
            "UNCONFIRMED",
        ):
            res = res.model_copy(
                update={
                    "needs_human_review": True,
                    "fallback_reason": (
                        res.fallback_reason
                        or f"离线语音播报未完成（{hall_result}），需工作人员人工复核处理"
                    ),
                }
            )
        return res

    def _verify_persisted_queue_receipt(
        self, entry: AuditLogEntry, record: QueueCallRecord
    ) -> bool:
        """P1-R14：直调作为最外层结算者时，若审计存储支持查询则核实事件确已落库且票/窗口/站点一致。"""
        query_fn = getattr(self._audit, "query_recent", None)
        if not callable(query_fn):
            return True
        try:
            recent = query_fn(limit=5, category="queue_call")
        except TypeError:
            try:
                recent = query_fn(limit=5)
            except Exception:
                return False
        except Exception:
            return False
        for item in recent or []:
            if isinstance(item, dict):
                ev_id = item.get("event_id")
                ev_site = item.get("site_id")
                ev_res = item.get("result")
                meta = item.get("metadata") or {}
                ev_win = meta.get("window_id")
            else:
                ev_id = getattr(item, "event_id", None)
                ev_site = getattr(item, "site_id", None)
                ev_res = getattr(item, "result", None)
                meta = getattr(item, "metadata", {}) or {}
                ev_win = meta.get("window_id")
            if (
                ev_id == entry.event_id
                and ev_site == self.config.site_id
                and ev_res == entry.result
                and ev_win == record.window_id
            ):
                return True
        return False

    def handle_queue_call(
        self, now_ms: int, manual_call: QueueCallRecord | None = None
    ) -> QueueCallRecord | None:
        """车管所双源叫号服务（WH-B2 + P1-R13/14/15）：核验队列站点归属、最外层唯一结算、防重复结算与未落库误结案。"""
        self._assert_hardware_external_ready()
        self._verify_or_bind_queue_store()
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

            require_receipt = bool(use_tracking and attempt is not None and getattr(attempt, "require_receipt", False))
            already_claimed = (
                use_tracking
                and attempt is not None
                and getattr(attempt, "record", None) is not None
            )
            outer_managed = bool(require_receipt or already_claimed)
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
                assert queue_port is not None
                record = queue_port.fetch_next_call()
            if record is None:
                return None

            win = self._windows.get(record.window_id)
            hint = win.direction_hint if win else f"请前往 {record.window_id} 号窗口等候办理"
            win_label = win.label if win else f"{record.window_id}号窗口"
            speech = f"请 {record.ticket_no} 号办理人前往 {win_label}，{hint}。"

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
                    self._scene = SceneMode.HALL_SERVICE
                    self._exec_dispatch_seq += 1
                    exec_seq = self._exec_dispatch_seq
                    self._exec_in_flight[exec_seq] = epoch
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

            try:
                if self.config.hall_audio_muted:
                    ok, trace_id, audio_mode = True, "", "muted_display_only"
                else:
                    with self.executor._orchestrator_dispatch_scope(), self.executor.cancel_scope(
                        lambda: self._is_preempted(epoch)
                    ):
                        ok, trace_id, audio_mode = self.executor.speak_only(
                            text=speech,
                            offline_file=offline_file,
                            network_online=(self.config.network_mode == "online_lan"),
                            trace_prefix=f"queue_{record.ticket_no}",
                        )
            except BaseException:
                with self._lock:
                    self._exec_in_flight.pop(exec_seq, None)
                raise

            audio_unconfirmed = (not ok) and (audio_mode == "unconfirmed")
            preempted = False
            try:
                with self._lock:
                    self._exec_in_flight.pop(exec_seq, None)
                    if self._is_preempted_locked(epoch):
                        preempted = True
                    else:
                        if (not self.config.hall_audio_muted) and ok:
                            self._active_publicity_channels.discard("audio")
                            if not self._active_publicity_channels:
                                self._active_publicity_phase = None
                        scene_after = self._scene
                if preempted:
                    self._handle_preempted_late_stop(
                        epoch,
                        now_ms=now_ms,
                        category="queue_call",
                        late_trace_id=trace_id if ok else "",
                    )
            except Exception:
                if use_tracking and attempt is not None and (require_receipt or not outer_managed):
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
                "ticket_no": record.ticket_no,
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
                summary=redact_audit_text(f"叫号 {record.ticket_no} -> {win_label}"),
                result=result_code,
                trace_id=trace_id,
                human_review_required=audio_unconfirmed,
                human_annotation=redact_audit_text(annotation),
                metadata=redact_audit_value(queue_meta),  # type: ignore[arg-type]
            )
            persisted = self._audit.append_event(entry) is True
            if persisted and entry.human_review_required:
                self.metrics.record_human_review_item()
            if use_tracking and attempt is not None:
                if outer_managed:
                    # P1-R14 / G24-G26：外层管控结算（require_receipt=True 或外层已认领 already_claimed=True）。
                    # 仅 require_receipt=True 时在写失败或音频未知下标记 settled_retry_reason="UNCONFIRMED"（不立即暴露待重试票）；
                    # 外层直调已认领且未开启 require_receipt 时完全交最外层唯一结算，防止提前暴露待重试票或重复结算。
                    if require_receipt and ((not persisted) or audio_unconfirmed):
                        self._call_queue_finish(
                            finish_fn,
                            attempt,
                            retry_reason="UNCONFIRMED",
                            receipt_confirmed=False,
                            audit_event_id=None,
                        )
                else:
                    verified_persisted = persisted and self._verify_persisted_queue_receipt(entry, record)
                    if verified_persisted:
                        retry_reason = None if ok else ("UNCONFIRMED" if audio_unconfirmed else "AUDIO_FAIL")
                        self._call_queue_finish(
                            finish_fn,
                            attempt,
                            retry_reason=retry_reason,
                            receipt_confirmed=ok,
                            audit_event_id=entry.event_id,
                        )
                    else:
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
        self._assert_hardware_external_ready()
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
            # 视觉事件时效与未来时间容差兜底校验（最大年龄默认 10,000 ms，未来容差 <= 1,000 ms）
            if event.timestamp_ms <= 0:
                self._log(
                    now_ms=now_ms,
                    category="vision_event_rejected",
                    summary=f"拒绝非法时间戳视觉事件 {event.event_type.value}（timestamp_ms={event.timestamp_ms}）",
                    result="INVALID_TIMESTAMP",
                    human_review_required=True,
                    metadata={"event_type": event.event_type.value, "event_timestamp_ms": event.timestamp_ms},
                )
                continue
            event_age_ms = now_ms - event.timestamp_ms
            if event_age_ms < -self._max_vision_event_future_skew_ms:
                self._log(
                    now_ms=now_ms,
                    category="vision_event_rejected",
                    summary=(
                        f"拒绝未来时间戳视觉事件 {event.event_type.value}（超前 {-event_age_ms} ms，"
                        f"超过容差 {self._max_vision_event_future_skew_ms} ms）"
                    ),
                    result="FUTURE_EVENT_REJECTED",
                    human_review_required=True,
                    metadata={
                        "event_type": event.event_type.value,
                        "event_timestamp_ms": event.timestamp_ms,
                        "future_skew_ms": -event_age_ms,
                    },
                )
                continue
            if event_age_ms > self._max_vision_event_age_ms:
                self._log(
                    now_ms=now_ms,
                    category="vision_event_rejected",
                    summary=(
                        f"拒绝陈旧视觉事件 {event.event_type.value}（滞后 {event_age_ms} ms，"
                        f"超过上限 {self._max_vision_event_age_ms} ms）"
                    ),
                    result="STALE_EVENT_REJECTED",
                    human_review_required=True,
                    metadata={
                        "event_type": event.event_type.value,
                        "event_timestamp_ms": event.timestamp_ms,
                        "age_ms": event_age_ms,
                    },
                )
                continue
            dedup_key = (event.event_type.value, event.zone_id, event.track_id)
            with self._lock:
                self._assert_not_preempted_locked(epoch)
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
            unknown_outcome = False
            compensation_reset_ok: bool | None = None
            if reminder_unit is not None:
                with self._lock:
                    self._assert_not_preempted_locked(epoch)
                    self._exec_dispatch_seq += 1
                    exec_seq = self._exec_dispatch_seq
                    self._exec_in_flight[exec_seq] = epoch
                try:
                    with self.executor._orchestrator_dispatch_scope(), self.executor.cancel_scope(
                        lambda: self._is_preempted(epoch)
                    ):
                        receipt = self.executor.execute_unit(
                            reminder_unit,
                            network_online=(self.config.network_mode == "online_lan"),
                        )
                except BaseException:
                    with self._lock:
                        self._exec_in_flight.pop(exec_seq, None)
                    raise
                vision_preempted = False
                unknown_outcome = receipt.motion_unknown or receipt.audio_unknown
                with self._lock:
                    self._exec_in_flight.pop(exec_seq, None)
                    if self._is_preempted_locked(epoch):
                        vision_preempted = True
                    elif receipt.motion_unknown:
                        self._settle_stop_locked(
                            remaining_nav=[],
                            sw_ok=None,
                            escalate_to_fault=True,
                            motion_ok=False,
                            motion_failed=[reminder_unit.motion_id],
                        )
                        scene_after = self._scene
                    elif receipt.motion_accepted or receipt.audio_accepted or receipt.audio_unknown:
                        if receipt.motion_accepted or receipt.audio_accepted:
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
                                motion_failed=[reminder_unit.motion_id],
                            )
                        elif receipt.audio_unknown:
                            self._settle_stop_locked(
                                remaining_nav=[],
                                sw_ok=None,
                                escalate_to_fault=True,
                                tts_ok=False,
                                extra_failed_keys=["audio_dispatch_unconfirmed"],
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
            elif unknown_outcome:
                summary = (
                    f"识别模拟事件 {event.event_type.value}（区域 {event.zone_id}），"
                    "安全提醒动作或音频派发结果未知，已锁定待人工核清"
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
                result=(
                    "STOP_INCOMPLETE"
                    if compensation_failed
                    else ("UNCONFIRMED" if unknown_outcome else "PENDING_HUMAN_REVIEW")
                ),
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

    def _verify_hardware_patrol_readiness(
        self,
        *,
        map_id: int,
        target_id: int,
        now_ms: int,
    ) -> None:
        """S01–S08：hardware 模式下派发自主巡逻导航前核验实时运控模式、本站地图/航点白名单及可信重定位同图证明。"""
        if self.config.mode != "hardware":
            return

        # 1. 派发前强制实时回读运控动作模式（AimDK 7.1.2 / 7.9.1）：缺失、异常、空值或非 MOTION 一律零规划请求拦截
        get_mc_action = getattr(self._motion, "get_motion_control_action", None)
        if not callable(get_mc_action):
            raise RuntimeError(
                "动作端口未提供实时运控模式查询接口（get_motion_control_action），禁止在 hardware 模式派发巡逻导航"
            )
        try:
            current_mc = get_mc_action()
        except Exception as exc:
            raise RuntimeError(f"派发前读取运控模式失败，禁止巡逻导航（{type(exc).__name__}）") from exc
        if not isinstance(current_mc, str) or current_mc.strip() != "MotionControlAction_MOTION":
            raise RuntimeError(
                f"当前运控模式非 MotionControlAction_MOTION（实测={current_mc!r}），禁止派发巡逻导航"
            )

        # 2. 核验本站声明式巡逻地图与允许航点白名单（严禁派发异图或异站航点）
        patrol_cfg = getattr(self.config, "patrol", None)
        if patrol_cfg is None or patrol_cfg.map_id is None or not patrol_cfg.waypoints:
            raise ValueError("hardware 模式缺少本站巡逻地图或允许航点白名单配置，禁止派发导航")
        if type(map_id) is not int or map_id != patrol_cfg.map_id:
            raise ValueError(
                f"请求导航地图 map_id={map_id!r} 与当前站点允许地图 {patrol_cfg.map_id} 不一致，已拒绝派发"
            )
        allowed_targets = {w.target_id for w in patrol_cfg.waypoints}
        if type(target_id) is not int or target_id not in allowed_targets:
            raise ValueError(
                f"请求目标航点 target_id={target_id!r} 不在当前站点允许航点白名单内，已拒绝派发"
            )

        # 3. 核验可信重定位成功与同图同站新鲜证明（未接入定位源、未定位、异图、异站或过期均零派发拦截）
        get_proof = getattr(self._nav, "get_localization_proof", None)
        if not callable(get_proof):
            raise RuntimeError("导航端口未提供可信重定位证明接口，禁止在 hardware 模式派发巡逻导航")
        try:
            proof = get_proof()
        except Exception as exc:
            raise RuntimeError(f"读取重定位证明异常，禁止派发巡逻导航（{type(exc).__name__}）") from exc
        if proof is None:
            raise RuntimeError("缺少有效重定位成功证明，禁止派发巡逻导航")
        localized = getattr(proof, "localized", None)
        proof_map_id = getattr(proof, "map_id", None)
        proof_site_id = (getattr(proof, "site_id", "") or "").strip()
        observed_at_ms = getattr(proof, "observed_at_ms", None)
        max_age_ms = getattr(proof, "max_age_ms", 10_000)
        if localized is not True:
            raise RuntimeError("重定位未确认成功，禁止派发巡逻导航")
        if type(proof_map_id) is not int or proof_map_id != map_id:
            raise RuntimeError(
                f"重定位地图（{proof_map_id!r}）与目标导航地图（{map_id}）不一致，禁止派发巡逻导航"
            )
        if proof_site_id and proof_site_id != self.config.site_id:
            raise RuntimeError(
                f"重定位站点（{proof_site_id}）与当前站点（{self.config.site_id}）不一致，禁止派发巡逻导航"
            )
        if type(observed_at_ms) is not int or type(max_age_ms) is not int or max_age_ms <= 0:
            raise RuntimeError("重定位证明时间戳或有效期非法，禁止派发巡逻导航")
        age_ms = int(now_ms) - observed_at_ms
        if age_ms > max_age_ms or age_ms < -1_000:
            raise RuntimeError(f"重定位证明已过期或时间戳异常（age_ms={age_ms}），禁止派发巡逻导航")

    def dispatch_patrol_waypoint(
        self, map_id: int, target_id: int, operator_id: str, now_ms: int
    ) -> tuple[bool, str]:
        """下发单段自主巡逻导航目标点（S01–S08 准入 + P0-R04 严格三态：超时/异常/缺号一律锁未知阻断二发）。"""
        self._assert_hardware_external_ready()
        with self._lock:
            self._assert_auto_ready_locked()
            if self._nav_dispatches_in_flight:
                raise RuntimeError("已有巡逻导航正在提交，旧任务归属未定前禁止并发派发第二笔导航")
            epoch = self._state_epoch
        self._assert_audit_writable()
        self._verify_hardware_patrol_readiness(map_id=map_id, target_id=target_id, now_ms=now_ms)
        with self._lock:
            self._assert_not_preempted_locked(epoch)
            if self._nav_dispatches_in_flight:
                raise RuntimeError("已有巡逻导航正在提交，旧任务归属未定前禁止并发派发第二笔导航")
            self._nav_dispatch_seq += 1
            dispatch_seq = self._nav_dispatch_seq
            self._nav_dispatches_in_flight[dispatch_seq] = epoch

        try:
            raw_ok, raw_task_id = self._nav.navigate_to_goal(map_id=map_id, target_id=target_id, task_id=0)
        except Exception as exc:
            # P0-R04 / C08 V2.4：底层导航抛超时/传输异常时任务可能已在设备侧排队，锁外先抓取适配器原始事件绑定，
            # 同一临界区内锁定未知导航并固化绑定 (orchestrator_event_id, adapter_event_id, target)
            adapter_pending_now = self._read_nav_pending_snapshot()
            with self._lock:
                self._nav_dispatches_in_flight.pop(dispatch_seq, None)
                unknown_seq = self._next_stop_seq_locked()
                unk_evt_id, bound_adapter_evt_id = self._bind_unknown_nav_locked(
                    map_id=map_id,
                    target_id=target_id,
                    now_ms=now_ms,
                    unknown_seq=unknown_seq,
                    adapter_pending=adapter_pending_now,
                )
                self._settle_stop_locked(
                    remaining_nav=[],
                    sw_ok=None,
                    escalate_to_fault=True,
                    unknown_nav_added_seq=unknown_seq,
                )
                scene_after = self._scene
                unconfirmed_reason = self._stop_unconfirmed_reason
            self._safe_log(
                now_ms=now_ms,
                category="patrol_nav",
                summary=f"巡逻导航提交异常，结果未知已锁定故障待核清（{type(exc).__name__}）",
                result="UNCONFIRMED",
                human_review_required=True,
                human_annotation=f"操作员 {operator_id} 启动巡逻点位结果未知",
                metadata={
                    "task_id": "",
                    "unknown_nav_event_id": unk_evt_id or "",
                    "adapter_event_id": bound_adapter_evt_id or "",
                    "map_id": map_id,
                    "target_id": target_id,
                    "error": redact_audit_text(str(exc)),
                    "stop_unconfirmed_reason": unconfirmed_reason,
                },
                scene_override=scene_after,
            )
            raise

        normalized_id = raw_task_id.strip() if isinstance(raw_task_id, str) else ""
        is_explicit_unconfirmed = normalized_id.upper() == "UNCONFIRMED"
        is_accepted = (raw_ok is True) and bool(normalized_id) and (not is_explicit_unconfirmed)
        is_explicit_rejected = (raw_ok is False) and (not is_explicit_unconfirmed)
        is_unknown_outcome = not (is_accepted or is_explicit_rejected)

        adapter_pending_now = self._read_nav_pending_snapshot() if is_unknown_outcome else None
        need_cancel = False
        stale_preempted = False
        cancel_op_seq: int | None = None
        unk_evt_id: str | None = None
        bound_adapter_evt_id: str | None = None
        with self._lock:
            self._nav_dispatches_in_flight.pop(dispatch_seq, None)
            if self._is_preempted_locked(epoch):
                stale_preempted = True
                if is_accepted:
                    need_cancel = True
                    self._stop_in_flight += 1
                    cancel_op_seq = self._next_stop_seq_locked()
                elif is_unknown_outcome:
                    unknown_seq = self._next_stop_seq_locked()
                    unk_evt_id, bound_adapter_evt_id = self._bind_unknown_nav_locked(
                        map_id=map_id,
                        target_id=target_id,
                        now_ms=now_ms,
                        unknown_seq=unknown_seq,
                        adapter_pending=adapter_pending_now,
                    )
                    self._settle_stop_locked(
                        remaining_nav=[],
                        sw_ok=None,
                        escalate_to_fault=True,
                        unknown_nav_added_seq=unknown_seq,
                    )
            elif is_accepted:
                self._scene = SceneMode.PATROL
                if normalized_id not in self._active_nav_tasks:
                    self._active_nav_tasks.append(normalized_id)
                self._nav_task_states[normalized_id] = "ACCEPTED"
                self._nav_task_meta[normalized_id] = {
                    "map_id": map_id,
                    "target_id": target_id,
                    "operator_id": operator_id,
                }
            elif is_unknown_outcome:
                unknown_seq = self._next_stop_seq_locked()
                unk_evt_id, bound_adapter_evt_id = self._bind_unknown_nav_locked(
                    map_id=map_id,
                    target_id=target_id,
                    now_ms=now_ms,
                    unknown_seq=unknown_seq,
                    adapter_pending=adapter_pending_now,
                )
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
                except BaseException:
                    cancelled = False
                    raise
                finally:
                    with self._lock:
                        self._stop_in_flight = max(0, self._stop_in_flight - 1)
                        if cancelled:
                            self._active_nav_tasks = [
                                t for t in self._active_nav_tasks if t != normalized_id
                            ]
                            self._nav_task_states.pop(normalized_id, None)
                            self._nav_task_meta.pop(normalized_id, None)
                            self._nav_running_logging.discard(normalized_id)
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
                            self._nav_task_states.setdefault(normalized_id, "ACCEPTED")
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

        if is_unknown_outcome:
            self._log(
                now_ms=now_ms,
                category="patrol_nav",
                summary=f"巡逻导航回执结果未知或缺少有效 task_id（map={map_id}, target={target_id}），已锁定故障待核清",
                result="UNCONFIRMED",
                human_review_required=True,
                human_annotation=f"操作员 {operator_id} 启动巡逻点位未确认",
                metadata={
                    "task_id": "",
                    "unknown_nav_event_id": unk_evt_id or "",
                    "adapter_event_id": bound_adapter_evt_id or "",
                    "stop_unconfirmed_reason": unconfirmed_reason,
                },
                scene_override=scene_after,
            )
            return False, ""

        self._log(
            now_ms=now_ms,
            category="patrol_nav",
            summary=(
                f"巡逻导航请求已受理待运行确认 map={map_id}, target={target_id}"
                if is_accepted
                else f"下发巡逻导航被拒绝 map={map_id}, target={target_id}"
            ),
            result="ACCEPTED" if is_accepted else "FAILED",
            human_review_required=not is_accepted,
            human_annotation=f"操作员 {operator_id} 启动巡逻点位",
            metadata={
                "task_id": normalized_id,
                "map_id": map_id,
                "target_id": target_id,
                "dispatch_state": "ACCEPTED" if is_accepted else "REJECTED",
                "running_confirmed": False,
            },
            scene_override=scene_after,
        )
        return is_accepted, normalized_id

    def poll_patrol_task_state(
        self,
        task_id: str | None = None,
        *,
        now_ms: int,
        operator_id: str = "",
    ) -> NavTaskState:
        """AimDK 7.9 两阶段导航确认（V2.8）：仅采信本次实查同号回执并核实持久化证据后才确认 RUNNING。"""
        get_fresh_state = getattr(self._nav, "get_fresh_task_state", None)
        use_fresh_api = callable(get_fresh_state)
        with self._lock:
            if (
                self._owner != ControlOwner.AUTO
                or self._scene in (SceneMode.ESTOP, SceneMode.FAULT, SceneMode.MANUAL_OVERRIDE)
                or self._stop_in_flight > 0
                or bool(self._stop_unconfirmed_reason)
            ):
                return NavTaskState.UNDEFINED
            if task_id is None:
                if not self._active_nav_tasks:
                    return NavTaskState.UNDEFINED
                target_tid = self._active_nav_tasks[-1]
            else:
                if not isinstance(task_id, str) or not task_id.strip():
                    return NavTaskState.UNDEFINED
                target_tid = task_id.strip()
                if target_tid not in self._active_nav_tasks:
                    return NavTaskState.UNDEFINED
            if not use_fresh_api and (self.config.mode == "hardware" or self._has_explicit_monotonic):
                now_mono = self._monotonic()
                interval_s = float(self.config.polling_guard.nav_poll_interval_sec)
                if (
                    self._last_nav_state_poll_mono_s is not None
                    and (now_mono - self._last_nav_state_poll_mono_s) < interval_s
                ):
                    return NavTaskState.UNDEFINED
                self._last_nav_state_poll_mono_s = now_mono
            epoch = self._state_epoch
            meta_snapshot = dict(self._nav_task_meta.get(target_tid, {}))

        try:
            raw_state = (
                get_fresh_state(target_tid)
                if use_fresh_api
                else self._nav.get_task_state(target_tid)
            )
        except Exception:
            return NavTaskState.UNDEFINED
        if not isinstance(raw_state, NavTaskState):
            return NavTaskState.UNDEFINED
        if raw_state is NavTaskState.UNDEFINED:
            return NavTaskState.UNDEFINED

        base_meta: dict[str, Any] = {
            "task_id": target_tid,
            "nav_state": raw_state.value,
        }
        if "map_id" in meta_snapshot:
            base_meta["map_id"] = meta_snapshot["map_id"]
        if "target_id" in meta_snapshot:
            base_meta["target_id"] = meta_snapshot["target_id"]
        annot_op = operator_id or str(meta_snapshot.get("operator_id") or "")
        annotation = f"操作员 {annot_op} 巡逻状态确认" if annot_op else "巡逻导航状态回执确认"

        if raw_state is NavTaskState.RUNNING:
            with self._lock:
                if (
                    self._is_preempted_locked(epoch)
                    or target_tid not in self._active_nav_tasks
                    or self._stop_in_flight > 0
                    or bool(self._stop_unconfirmed_reason)
                ):
                    return NavTaskState.UNDEFINED
                prev_state = self._nav_task_states.get(target_tid, "ACCEPTED")
                if prev_state == "RUNNING" or target_tid in self._nav_running_logging:
                    return NavTaskState.RUNNING
            # 锁外检查审计可写，防止持锁阻塞急停或在审计不可写时提前标 RUNNING
            try:
                self._assert_audit_writable()
            except Exception:
                return NavTaskState.UNDEFINED
            with self._lock:
                if (
                    self._is_preempted_locked(epoch)
                    or target_tid not in self._active_nav_tasks
                    or self._stop_in_flight > 0
                    or bool(self._stop_unconfirmed_reason)
                ):
                    return NavTaskState.UNDEFINED
                prev_state = self._nav_task_states.get(target_tid, "ACCEPTED")
                if prev_state == "RUNNING" or target_tid in self._nav_running_logging:
                    return NavTaskState.RUNNING
                self._nav_running_logging.add(target_tid)
                scene_for_log = self._scene
            persisted = False
            try:
                persisted = self._persist_patrol_running_audit(
                    now_ms=now_ms,
                    target_tid=target_tid,
                    summary=f"巡逻导航任务 {target_tid} 已收到同号 RUNNING 回执",
                    human_annotation=annotation,
                    metadata={
                        **base_meta,
                        "dispatch_state": "RUNNING",
                        "running_confirmed": True,
                    },
                    scene_override=scene_for_log,
                )
            finally:
                with self._lock:
                    self._nav_running_logging.discard(target_tid)
                    committed = (
                        persisted
                        and not self._is_preempted_locked(epoch)
                        and target_tid in self._active_nav_tasks
                        and self._stop_in_flight == 0
                        and not self._stop_unconfirmed_reason
                    )
                    if committed:
                        self._nav_task_states[target_tid] = "RUNNING"
            return NavTaskState.RUNNING if committed else NavTaskState.UNDEFINED

        audit_payload: dict[str, Any] | None = None
        with self._lock:
            if (
                self._is_preempted_locked(epoch)
                or target_tid not in self._active_nav_tasks
                or self._stop_in_flight > 0
                or bool(self._stop_unconfirmed_reason)
            ):
                return NavTaskState.UNDEFINED
            prev_state = self._nav_task_states.get(target_tid, "ACCEPTED")
            was_running = prev_state == "RUNNING"
            if raw_state is NavTaskState.PAUSED:
                if prev_state != "PAUSED":
                    self._nav_task_states[target_tid] = "PAUSED"
                    audit_payload = {
                        "summary": f"巡逻导航任务 {target_tid} 回执已暂停",
                        "result": "PAUSED",
                        "human_review_required": False,
                        "metadata": {
                            **base_meta,
                            "dispatch_state": "PAUSED",
                            "running_confirmed": was_running,
                        },
                        "scene_override": self._scene,
                    }
            elif raw_state in (NavTaskState.SUCCESS, NavTaskState.FAILED, NavTaskState.IDLE):
                self._active_nav_tasks = [t for t in self._active_nav_tasks if t != target_tid]
                self._nav_task_states.pop(target_tid, None)
                self._nav_task_meta.pop(target_tid, None)
                self._nav_running_logging.discard(target_tid)
                if not self._active_nav_tasks and self._scene == SceneMode.PATROL:
                    self._scene = SceneMode.IDLE
                if raw_state is NavTaskState.SUCCESS:
                    res_code = "COMPLETED"
                    need_review = False
                    summary_txt = f"巡逻导航任务 {target_tid} 回执完成"
                elif raw_state is NavTaskState.FAILED:
                    res_code = "FAILED"
                    need_review = True
                    summary_txt = f"巡逻导航任务 {target_tid} 回执失败"
                else:
                    res_code = "IDLE" if was_running else "IDLE_UNCONFIRMED"
                    need_review = not was_running
                    summary_txt = (
                        f"巡逻导航任务 {target_tid} 回执已回空闲"
                        if was_running
                        else f"巡逻导航任务 {target_tid} 尚未确认运行即回执 IDLE，请人工核查"
                    )
                audit_payload = {
                    "summary": summary_txt,
                    "result": res_code,
                    "human_review_required": need_review,
                    "metadata": {
                        **base_meta,
                        "dispatch_state": res_code,
                        "running_confirmed": was_running,
                    },
                    "scene_override": self._scene,
                }
        if audit_payload is not None:
            self._safe_log(
                now_ms=now_ms,
                category="patrol_nav",
                summary=audit_payload["summary"],
                result=audit_payload["result"],
                human_review_required=audit_payload["human_review_required"],
                human_annotation=annotation,
                metadata=audit_payload["metadata"],
                scene_override=audit_payload["scene_override"],
            )
        return raw_state

    def handle_traffic_timing_step(
        self, intersection_id: str, period_label: str, now_ms: int
    ) -> TimingRecommendation:
        """武汉加分项 WH-P1（P2-R01/02/04 + P1-R11）：去 scene_id 回退、全标定字段逐一冲突比对、出口脱敏、不清宣传通道。"""
        self._assert_hardware_external_ready()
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
        try:
            snapshot = perception.get_flow_snapshot(intersection_id, period_label)
        except (RuntimeError, ValueError) as exc:
            # P2-R04：编排层出口对外部端口异常文本执行纵深脱敏，保留诊断码并切断明文泄露
            raise type(exc)(redact_audit_text(str(exc))) from None
        snap_intersection = (snapshot.intersection_id or "").strip()

        # P2-R01 / P2-R02：禁止使用仅供展示的 scene.scene_id 充当标定来源；
        # 对全部可信来源声明去空白后逐一比对，绝不因 or 短路遮蔽多来源冲突。
        expected_site_id = self.config.site_id
        snapshot_source_site_id = (getattr(snapshot, "source_site_id", "") or "").strip()
        raw_cal_candidates = (
            getattr(perception, "bound_site_id", None),
            getattr(getattr(perception, "scene", None), "source_site_id", None),
            getattr(perception, "site_id", None),
        )
        cal_sites_ordered: list[str] = []
        for raw_val in raw_cal_candidates:
            if isinstance(raw_val, str):
                cleaned = raw_val.strip()
                if cleaned and cleaned not in cal_sites_ordered:
                    cal_sites_ordered.append(cleaned)
        cal_internal_conflict = len(cal_sites_ordered) > 1
        calibration_site_id = ",".join(cal_sites_ordered) if cal_internal_conflict else (
            cal_sites_ordered[0] if cal_sites_ordered else ""
        )

        missing_snapshot_source = not snapshot_source_site_id
        calibration_conflict = cal_internal_conflict or (
            bool(cal_sites_ordered)
            and (not missing_snapshot_source)
            and any(c != snapshot_source_site_id for c in cal_sites_ordered)
        )
        snapshot_site_mismatch = (not missing_snapshot_source) and (
            snapshot_source_site_id != expected_site_id
        )
        calibration_site_mismatch = bool(cal_sites_ordered) and any(
            c != expected_site_id for c in cal_sites_ordered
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
        safe_req_intersection = redact_audit_text(req_intersection)
        safe_snap_intersection = redact_audit_text(snap_intersection)

        matched_plans = [
            p
            for p in plans
            if (not p.intersection_id.strip()) or (p.intersection_id.strip() == req_intersection)
        ]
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
            elif calibration_conflict:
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
                    f"请求或车流快照路口（{safe_req_intersection or '空'}/{safe_snap_intersection or '空'}）"
                    "与已加载离线配时方案库归属不一致，未生成配时建议与效果估计，请人工复核；"
                    "仅用于本地模拟验证，禁止接入真实信号控制系统。"
                )
                audit_summary = (
                    f"路口归属不匹配，降级转人工（request={safe_req_intersection}, snapshot={safe_snap_intersection}）"
                )
                audit_result = "INTERSECTION_MISMATCH"

            rec = TimingRecommendation(
                intersection_id=safe_req_intersection or safe_snap_intersection or "UNKNOWN",
                recommended_plan_id="NO_VALID_DATA",
                recommended_plan_name=plan_name,
                rationale=rationale,
                simulation_only=True,
                estimated_queue_reduction_pct=0.0,
            )
            verify_timing_recommendation(rec)
            with self._lock:
                self._assert_not_preempted_locked(epoch)
                # P1-R11：配时不改动宣传手势或播报通道，绝不清 _active_publicity_phase / _active_publicity_channels
                self._scene = SceneMode.TRAFFIC_TIMING
                scene_after = self._scene
            self._log(
                now_ms=now_ms,
                category="traffic_timing_recommendation",
                summary=audit_summary,
                result=audit_result,
                human_review_required=True,
                metadata={
                    "intersection_id": safe_req_intersection,
                    "snapshot_intersection_id": safe_snap_intersection,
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

        # C13：若配时器 recommend_plan 签名支持 now_ms 参数，自动透传编排参考时间（不捕获业务 TypeError 降参）
        accepts_now_ms = False
        try:
            rec_sig = inspect.signature(timing_advisor.recommend_plan)
            accepts_now_ms = (
                "now_ms" in rec_sig.parameters
                or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in rec_sig.parameters.values())
            )
        except (TypeError, ValueError):
            accepts_now_ms = False
        try:
            if accepts_now_ms:
                rec = timing_advisor.recommend_plan(snapshot, matched_plans, now_ms=now_ms)  # type: ignore[call-arg]
            else:
                rec = timing_advisor.recommend_plan(snapshot, matched_plans)
        except (RuntimeError, ValueError) as exc:
            raise type(exc)(redact_audit_text(str(exc))) from None
        verify_timing_recommendation(rec)

        with self._lock:
            self._assert_not_preempted_locked(epoch)
            # P1-R11：正常配时同样不改动底层宣传通道归属
            self._scene = SceneMode.TRAFFIC_TIMING
            scene_after = self._scene

        self._log(
            now_ms=now_ms,
            category="traffic_timing_recommendation",
            summary=f"推荐模拟配时方案：{rec.recommended_plan_name}（{rec.recommended_plan_id}）",
            result="SIMULATION_ONLY",
            human_review_required=True,
            metadata={
                "intersection_id": safe_req_intersection,
                "expected_site_id": safe_expected_site,
                "snapshot_source_site_id": safe_snapshot_site,
                "calibration_site_id": safe_calibration_site,
                "plan_id": rec.recommended_plan_id,
                "rationale": redact_audit_text(rec.rationale),
                "simulation_only": rec.simulation_only,
                "main_queue_len": snapshot.main_queue_len,
                "pedestrian_count": snapshot.pedestrian_count,
            },
            scene_override=scene_after,
        )
        return rec

    def _acquire_hds_poll_slot(self, now_ms: int, *, force_consume: bool) -> bool:
        """P1-R20：仅显式声明 has_internal_rate_limit is True 的端口免除编排限频；
        否则按设备实例与单调时钟统一强制 >= alert_poll_interval_sec（至少 5.0s），
        严禁墙钟回拨（delta_now_ms < 0）穿透限频，并发与失败均不突破。
        """
        if getattr(self._safety, "has_internal_rate_limit", None) is True:
            return True
        # 快照端口的设备级单调时钟与缓存消费统一由 _inspect_safety_state_guarded 管理
        if callable(getattr(self._safety, "get_safety_snapshot", None)):
            return True
        min_gap_sec = max(5.0, float(self.config.polling_guard.alert_poll_interval_sec))
        min_gap_ms = int(round(min_gap_sec * 1000.0))
        rate_state = _get_safety_port_rate_state(self._safety, self._fallback_rate_state)
        mono_now = float(self._monotonic())
        with rate_state.lock:
            if rate_state.last_poll_mono_s is not None:
                delta_mono_s = mono_now - rate_state.last_poll_mono_s
                if self.config.mode == "hardware":
                    # 硬件模式仅认单调时钟，彻底免疫墙钟回拨与墙钟前跳
                    if delta_mono_s < min_gap_sec:
                        return False
                else:
                    delta_now_ms = (
                        now_ms - rate_state.last_poll_now_ms
                        if rate_state.last_poll_now_ms is not None
                        else -1
                    )
                    # 仿真加速允许虚拟时钟严格正向推进 >= min_gap_ms，但墙钟回拨（< 0）绝不放行
                    if delta_mono_s < min_gap_sec and delta_now_ms < min_gap_ms:
                        return False
            rate_state.last_poll_mono_s = mono_now
            rate_state.last_poll_now_ms = now_ms
            self._last_hds_poll_mono_s = mono_now
            self._last_hds_poll_now_ms = now_ms
            return True

    def _consume_pending_safety_without_poll(self, now_ms: int) -> bool:
        """限频窗口内零 HDS RPC 消费本地已锁存的待处理事件及未核清停机欠项。"""
        sw_evt, hw_evt = self._read_pending_safety_event_ids()
        if sw_evt is not None or hw_evt is not None:
            return self._lock_on_safety_risk(
                risk_kind="h1_fatal" if sw_evt is not None else "hardware_estop",
                reason="限频窗口内消费已有待处理安全事件",
                alert_signature=("pending_software_estop",) if sw_evt is not None else ("A2000003",),
                need_software_estop=sw_evt is not None,
                now_ms=now_ms,
                sw_event_id=sw_evt,
                hw_event_id=hw_evt,
            )
        with self._lock:
            is_estop = self._scene == SceneMode.ESTOP
            has_unsettled = is_estop and (
                bool(self._active_nav_tasks)
                or bool(self._unconfirmed_nav_tasks)
                or self._unconfirmed_channels
                or self._unconfirmed_unknown_nav
                or self._unconfirmed_sw_estop
                or bool(self._pending_hw_ack_ids)
                or bool(self._pending_snap_ack_seqs)
            )
            latched_sig = self._latched_safety_signature
            need_sw = self._unconfirmed_sw_estop
        if has_unsettled:
            rk = latched_sig[0] if latched_sig is not None else "hardware_estop"
            sig = latched_sig[1] if latched_sig is not None else ("residual_estop_retry",)
            return self._lock_on_safety_risk(
                risk_kind=rk,
                reason="限频窗口内重试未核清急停停机欠项",
                alert_signature=sig,
                need_software_estop=need_sw,
                now_ms=now_ms,
            )
        return is_estop

    def poll_safety_monitors(self, now_ms: int, *, force_consume: bool = False) -> bool:
        """遵守 AimDK ≤ 0.2 Hz 轮询红线监控急停与 HDS 致命告警（P0-R03 / P1-R07 / P1-R20）。"""
        if not self._acquire_hds_poll_slot(now_ms, force_consume=force_consume):
            return self._consume_pending_safety_without_poll(now_ms)

        estop_clear, alerts_clear, reason, risk_kind, alert_sig, need_sw, snap_seq, sw_evt, hw_evt, performed_live = (
            self._inspect_safety_state_guarded(now_ms=now_ms)
        )
        if performed_live:
            with self._lock:
                self._last_safety_poll_ms = now_ms

        if not performed_live and risk_kind == "safety_rate_limited":
            return self._consume_pending_safety_without_poll(now_ms)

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

        if not performed_live:
            # 限频窗内复用缓存正常快照时，不清除本地活跃风险状态，仅处理未决欠项
            return self._consume_pending_safety_without_poll(now_ms)

        # P0-R03 / P1-R07：安全通道观测到完全正常时绝不自动解除 ESTOP/HUMAN，但清除“持续活跃风险”标记，
        # 以便下一次独立失联或复发作为上升沿被完整处置；若尚有本地未核清软件急停则仍允许重试。
        with self._lock:
            self._risk_active_currently = False
            self._active_risk_tokens.clear()
            need_pending_ack = bool(self._pending_hw_ack_ids or self._pending_snap_ack_seqs)
            is_estop = self._scene == SceneMode.ESTOP
        if need_pending_ack:
            self._acknowledge_safety_snapshot_if_supported(snap_seq, None, now_ms=now_ms)
        return is_estop

    def trigger_estop(
        self,
        reason: str,
        now_ms: int,
        operator_id: str = "",
        trigger_software: bool = True,
        *,
        safety_signature: tuple[str, tuple[str, ...]] | None = None,
        count_metric: bool = True,
        rotate_recovery_event: bool = True,
    ) -> None:
        """最高优先级急停（P0-R01/06 + P1-R08 + C07）：立即锁定并按目标与 op_seq 独立停止软件急停、语音、动作与导航。"""
        rv_before, _, _ = self._peek_adapter_risk_version()
        with self._lock:
            self._scene = SceneMode.ESTOP
            self._owner = ControlOwner.HUMAN
            self._last_safety_lock_mono_s = float(self._monotonic())
            self._active_publicity_phase = None
            self._active_publicity_channels.clear()
            active_worken = self._pop_active_worken_locked()
            self._state_epoch += 1
            self._stop_in_flight += 1
            op_seq = self._next_stop_seq_locked()
            sw_seq = op_seq
            has_nav = bool(self._active_nav_tasks or self._unconfirmed_nav_tasks)
            extra_traces, extra_motions = self._collect_pending_stop_targets_locked()
            issued_rec_evt = self._issue_recovery_event_id_locked(force_rotate=rotate_recovery_event)
            if safety_signature is not None:
                self._latched_safety_signature = safety_signature
            if trigger_software:
                self._latched_sw_estop_sent = True

        sw_ok = not trigger_software
        raw_stop: Any = {}
        targets: dict[str, list[str]] = {
            "tts_succeeded": [],
            "tts_failed": [],
            "motion_succeeded": [],
            "motion_failed": [],
        }
        safe_meta: dict[str, Any] = {}
        motion_audio_ok = False
        tts_ok: bool | None = None
        hal_ok: bool | None = None
        motion_ok: bool | None = None
        extra_failed: list[str] = []
        nav_all_cancelled = False
        remaining_nav: list[str] = []
        cancelled_nav: list[str] = []
        try:
            if trigger_software:
                try:
                    sw_ok = self._safety.trigger_software_estop() is True
                except Exception:
                    sw_ok = False
            try:
                raw_stop, targets = self._invoke_executor_stop(
                    extra_trace_ids=extra_traces,
                    extra_motion_ids=extra_motions,
                )
                safe_meta, motion_audio_ok, tts_ok, hal_ok, motion_ok, extra_failed = self._parse_stop_info(
                    raw_stop, mark_missing_failed=True
                )
            except Exception as exc:
                safe_meta = {"stop_error": type(exc).__name__}
                motion_audio_ok = False
                tts_ok = hal_ok = motion_ok = False
                extra_failed = [f"stop_exc:{type(exc).__name__}"]
            nav_all_cancelled, remaining_nav, cancelled_nav = self._cancel_tracked_nav_tasks()
        finally:
            self._finalize_worken_settlement(active_worken, now_ms, stop_confirmed=motion_audio_ok)
            rv_after, sw_after, hw_after = self._peek_adapter_risk_version()
            with self._lock:
                self._stop_in_flight = max(0, self._stop_in_flight - 1)
                if rv_after is not None and self._active_recovery_event_id == issued_rec_evt:
                    expected_max = (
                        rv_before + (1 if trigger_software else 0)
                        if rv_before is not None
                        else rv_after
                    )
                    if rv_after > expected_max:
                        self._active_recovery_risk_version = rv_after
                        preferred_after: str | None = None
                        for cand in (hw_after, sw_after):
                            if cand and cand != self._active_recovery_event_id:
                                preferred_after = cand
                                break
                        self._issue_recovery_event_id_locked(
                            preferred_id=preferred_after,
                            require_explicit=True,
                            force_rotate=True,
                        )
                    else:
                        self._active_recovery_risk_version = max(
                            self._active_recovery_risk_version or 0, rv_after
                        )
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
                    tts_succeeded=targets.get("tts_succeeded"),
                    tts_failed=targets.get("tts_failed"),
                    motion_succeeded=targets.get("motion_succeeded"),
                    motion_failed=targets.get("motion_failed"),
                    extra_failed_keys=extra_failed,
                    extra_checked_ok=motion_audio_ok,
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
                **safe_meta,
            },
            scene_override=SceneMode.ESTOP,
        )

    def takeover_manual(self, operator_id: str, reason: str, now_ms: int) -> None:
        """人工接管控制权（P0-R06 + P1-R08）：立即停止自动执行并按目标与 op_seq 独立结算。"""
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
            has_nav = bool(self._active_nav_tasks or self._unconfirmed_nav_tasks)
            extra_traces, extra_motions = self._collect_pending_stop_targets_locked()
            self._issue_recovery_event_id_locked(force_rotate=True)

        raw_stop: Any = {}
        targets: dict[str, list[str]] = {
            "tts_succeeded": [],
            "tts_failed": [],
            "motion_succeeded": [],
            "motion_failed": [],
        }
        safe_meta: dict[str, Any] = {}
        motion_audio_ok = False
        tts_ok: bool | None = None
        hal_ok: bool | None = None
        motion_ok: bool | None = None
        extra_failed: list[str] = []
        nav_all_cancelled = False
        remaining_nav: list[str] = []
        cancelled_nav: list[str] = []
        try:
            try:
                raw_stop, targets = self._invoke_executor_stop(
                    extra_trace_ids=extra_traces,
                    extra_motion_ids=extra_motions,
                )
                safe_meta, motion_audio_ok, tts_ok, hal_ok, motion_ok, extra_failed = self._parse_stop_info(
                    raw_stop, mark_missing_failed=True
                )
            except Exception as exc:
                safe_meta = {"stop_error": type(exc).__name__}
                motion_audio_ok = False
                tts_ok = hal_ok = motion_ok = False
                extra_failed = [f"stop_exc:{type(exc).__name__}"]
            nav_all_cancelled, remaining_nav, cancelled_nav = self._cancel_tracked_nav_tasks()
        finally:
            self._finalize_worken_settlement(active_worken, now_ms, stop_confirmed=motion_audio_ok)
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
                    tts_succeeded=targets.get("tts_succeeded"),
                    tts_failed=targets.get("tts_failed"),
                    motion_succeeded=targets.get("motion_succeeded"),
                    motion_failed=targets.get("motion_failed"),
                    extra_failed_keys=extra_failed,
                    extra_checked_ok=motion_audio_ok,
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
                **safe_meta,
            },
            scene_override=SceneMode.MANUAL_OVERRIDE,
        )

    def _recheck_ports_for_recovery(self, failed_ports: set[str]) -> tuple[bool, set[str], dict[str, str]]:
        """P1-R01 / P0-R11：无论仿真或硬件模式，每次恢复均完整复检当前全部必需端口，离锁校验硬件条件。"""
        def _safe_health(fn: Callable[[], Any]) -> bool:
            try:
                return fn() is True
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

        still_failed: set[str] = set()
        details: dict[str, str] = {}
        for key in sorted(port_checks.keys()):
            if not port_checks[key]():
                still_failed.add(key)
                details[key] = f"端口 {key} 健康检查仍未恢复"

        if self.config.mode == "hardware":
            # P0-R11：离锁执行硬件准入外部检查，绝不持 self._lock 等待慢 KB
            hw_issues = self._evaluate_hardware_readiness(allow_attached_prestart=False)
            for hw_key, hw_reason in hw_issues.items():
                still_failed.add(hw_key)
                details[hw_key] = hw_reason

        return (len(still_failed) == 0), still_failed, details

    def request_software_estop_release(
        self,
        operator_id: str,
        note: str,
        now_ms: int,
        *,
        event_id: str | None = None,
        authorized: bool = True,
        auth_token: str | None = None,
    ) -> bool:
        """C07：经操作员授权、事件凭据与停机核清校验后，向底层安全适配器发送软件急停解除请求。

        返回 True 仅表示解除指令已被设备受理（或已在等待设备确认），绝不自动恢复至 IDLE；
        后续须待设备回报解除后的新鲜正常状态并经 `confirm_recovery()` 完整复检后方可恢复。
        """
        cleaned_op = self._validate_recovery_authority(
            operator_id=operator_id,
            note=note,
            now_ms=now_ms,
            event_id=event_id,
            authorized=authorized,
            auth_token=auth_token,
            category="recovery_blocked",
            action_label="软件急停解除",
            empty_op_error="请求解除软件急停必须提供授权操作员编号",
        )
        if cleaned_op is None:
            return False

        self._sync_recovery_event_with_adapter_risk()
        with self._lock:
            epoch_before = self._state_epoch
            stop_block_reason = self._check_recovery_preconditions_locked(event_id=event_id)
            scene_now = self._scene
            lock_mono = self._last_safety_lock_mono_s
        if stop_block_reason:
            self._safe_log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary=f"软件急停解除被拒绝：{stop_block_reason}",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {cleaned_op} 请求解除软件急停被拦截",
                scene_override=scene_now,
            )
            return False

        estop_clear, alerts_clear, safety_reason, risk_kind, _, _, _, sw_evt, hw_evt, _ = (
            self._inspect_safety_state_guarded(now_ms=now_ms, require_fresh_after_mono_s=lock_mono)
        )
        if estop_clear and alerts_clear:
            return True
        if risk_kind != "software_estop" or sw_evt is not None or hw_evt is not None:
            self._safe_log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary=f"软件急停解除被拒绝：底层仍存在硬急停、阻断告警或安全监控异常（{safety_reason}）",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {cleaned_op} 解除软急停前置安全检查未通过",
                metadata={"risk_kind": risk_kind},
                scene_override=scene_now,
            )
            return False

        release_fn = getattr(self._safety, "release_software_estop", None)
        if not callable(release_fn):
            return False

        # C07 V2.5：发解除前同步底层最新风险代次，并与 confirm_recovery 共享单事件防重放状态
        self._sync_recovery_event_with_adapter_risk()
        cleaned_evt = event_id.strip() if isinstance(event_id, str) and event_id.strip() else None
        with self._lock:
            active_evt_now = self._active_recovery_event_id
            epoch_valid = self._state_epoch == epoch_before
            release_previously_failed = bool(
                cleaned_evt and cleaned_evt in self._sw_release_failed_events
            )
            release_previously_issued = bool(
                cleaned_evt and cleaned_evt in self._sw_release_issued_events
            )
        if not epoch_valid or (
            cleaned_evt is not None and active_evt_now is not None and cleaned_evt != active_evt_now
        ):
            self._safe_log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary="软件急停解除被拒绝：核查期间底层出现新急停或安全风险，旧授权事件已作废",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {cleaned_op} 的旧软件急停解除事件已被新风险作废",
                metadata={"reason_code": "recovery_event_rotated_by_new_risk"},
                scene_override=SceneMode.ESTOP,
            )
            return False

        adapter_release_failed = getattr(self._safety, "software_estop_release_failed", False) is True
        if release_previously_failed or adapter_release_failed:
            self._safe_log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary="软件急停解除被拒绝：当前恢复事件此前解除失败或已被底层拒绝，禁止重发旧授权",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {cleaned_op} 重复请求已失败的软件急停解除",
                metadata={"reason_code": "software_estop_release_failed"},
                scene_override=SceneMode.ESTOP,
            )
            return False

        already_pending = (
            getattr(self._safety, "software_estop_release_pending", None) is True
            or getattr(self._safety, "_release_pending", False) is True
        )
        if already_pending:
            return True
        if release_previously_issued:
            with self._lock:
                self._issue_recovery_event_id_locked(require_explicit=True, force_rotate=True)
                self._state_epoch += 1
            self._safe_log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary="软件急停解除被拒绝：原解除待确认状态已失效，已换发新恢复事件，禁止旧授权重发解除",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {cleaned_op} 旧恢复事件禁止重复解除",
                metadata={"reason_code": "software_estop_release_revoked"},
                scene_override=SceneMode.ESTOP,
            )
            return False

        try:
            released = release_fn() is True
        except Exception as exc:
            with self._lock:
                if cleaned_evt:
                    self._sw_release_failed_events.add(cleaned_evt)
            self._safe_log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary=f"软件急停解除请求异常：{redact_audit_text(str(exc))}",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {cleaned_op} 下发软件急停解除异常",
                metadata={"reason_code": "software_estop_release_failed"},
                scene_override=scene_now,
            )
            return False

        if not released:
            with self._lock:
                if cleaned_evt:
                    self._sw_release_failed_events.add(cleaned_evt)
            self._safe_log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary="软件急停解除请求被底层安全适配器拒绝，继续保持急停锁定",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {cleaned_op} 下发软件急停解除未获受理",
                metadata={"reason_code": "software_estop_release_failed"},
                scene_override=scene_now,
            )
            return False

        with self._lock:
            if cleaned_evt:
                self._sw_release_issued_events.add(cleaned_evt)
        self._safe_log(
            now_ms=now_ms,
            category="software_estop_release_requested",
            summary=f"已下发授权软件急停解除请求，等待设备回报最新安全状态确认：{note}",
            result="RELEASE_REQUESTED",
            human_review_required=True,
            human_annotation=f"操作员 {cleaned_op} 授权请求解除软件急停",
            metadata={"operator_id": cleaned_op, "event_id": event_id or ""},
            scene_override=SceneMode.ESTOP,
        )
        return True

    def _check_recovery_preconditions_locked(self, *, event_id: str | None) -> str:
        """持 self._lock 校验恢复/软急停解除前的在途停机、未确认锁与当前事件凭据绑定。"""
        if self._recovery_in_flight > 0:
            return "已有恢复核查正在执行中，禁止并发重入"
        if self._nav_clearance_in_flight > 0:
            return "未知导航核销正在执行中，等待结算完成"
        if self._stop_in_flight > 0:
            return "停机操作仍在执行中"
        if self._self_check_in_flight > 0:
            return "启动自检仍在执行中"
        if self._nav_dispatches_in_flight:
            return "存在归属未定的在途导航提交，等待确认或撤销结算"
        if self._exec_in_flight:
            return "存在尚未结算的在途动作或语音回执，等待补停与结算"
        if self._stop_unconfirmed_reason:
            return f"停机未完全确认（{self._stop_unconfirmed_reason}）"
        active_evt = self._active_recovery_event_id
        cleaned_evt = event_id.strip() if isinstance(event_id, str) and event_id.strip() else None
        require_evt = self._require_explicit_recovery_event or (self.config.mode == "hardware")
        if event_id is not None and cleaned_evt is None:
            return "恢复事件凭据为空，拒绝放行"
        if cleaned_evt is not None and active_evt is not None and cleaned_evt != active_evt:
            return f"恢复事件凭据不匹配（提交={cleaned_evt}，当前={active_evt}），拒绝旧事件重放"
        if require_evt and active_evt is not None and cleaned_evt != active_evt:
            return f"当前安全锁定（{active_evt}）要求显式绑定当前事件凭据确认恢复"
        return ""

    def confirm_recovery(
        self,
        operator_id: str,
        note: str,
        now_ms: int,
        *,
        event_id: str | None = None,
        authorized: bool = True,
        auth_token: str | None = None,
        release_software_estop: bool = True,
    ) -> bool:
        """人工确认恢复（A03/C02/C07、P0-R01/02/07/10、P1-R01/03/17）：单次互斥、鉴权绑定事件、受控解除软急停、全量复检与提交前新鲜安全复核。"""
        cleaned_op = self._validate_recovery_authority(
            operator_id=operator_id,
            note=note,
            now_ms=now_ms,
            event_id=event_id,
            authorized=authorized,
            auth_token=auth_token,
            category="recovery_blocked",
            action_label="恢复",
            empty_op_error="恢复自动作业必须提供授权操作员编号",
        )
        if cleaned_op is None:
            return False

        self._sync_recovery_event_with_adapter_risk()
        with self._lock:
            epoch_before = self._state_epoch
            stop_block_reason = self._check_recovery_preconditions_locked(event_id=event_id)
            scene_now = self._scene
            lock_mono = self._last_safety_lock_mono_s
            if not stop_block_reason:
                self._recovery_in_flight += 1
                failed_ports_snapshot = set(self._failed_self_check_ports)

        if stop_block_reason:
            self._safe_log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary=f"恢复被拒绝：{stop_block_reason}",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {cleaned_op} 尝试恢复被停机/凭据门禁拦截",
                scene_override=scene_now,
            )
            return False

        try:
            estop_clear, alerts_clear, safety_reason, risk_kind, alert_sig, need_sw, snap_seq, sw_evt, hw_evt, _ = (
                self._inspect_safety_state_guarded(
                    now_ms=now_ms,
                    require_fresh_after_mono_s=lock_mono,
                )
            )
            # C07 V2.4：同步检查读取安全快照期间底层是否出现新风险代次；
            # 若期间出现新风险，严禁继续代发解除或恢复 IDLE，但若本次检查刚发现新危险（如 H1/HDS 失联）仍须先交由 _lock_on_safety_risk 立即急停锁定。
            self._sync_recovery_event_with_adapter_risk()
            cleaned_evt_for_release = (
                event_id.strip() if isinstance(event_id, str) and event_id.strip() else None
            )
            with self._lock:
                active_evt_now = self._active_recovery_event_id
                epoch_still_valid = self._state_epoch == epoch_before
                release_previously_failed = bool(
                    cleaned_evt_for_release and cleaned_evt_for_release in self._sw_release_failed_events
                )
                release_previously_issued = bool(
                    cleaned_evt_for_release and cleaned_evt_for_release in self._sw_release_issued_events
                )
            event_still_current = epoch_still_valid and not (
                cleaned_evt_for_release is not None
                and active_evt_now is not None
                and cleaned_evt_for_release != active_evt_now
            )

            explicit_event_bound = (
                event_still_current
                and cleaned_evt_for_release is not None
                and active_evt_now is not None
                and cleaned_evt_for_release == active_evt_now
            )
            adapter_release_failed = getattr(self._safety, "software_estop_release_failed", False) is True
            if (
                not (estop_clear and alerts_clear)
                and release_software_estop is True
                and explicit_event_bound
                and not release_previously_failed
                and not adapter_release_failed
                and risk_kind == "software_estop"
                and sw_evt is None
                and hw_evt is None
                and callable(getattr(self._safety, "release_software_estop", None))
            ):
                already_pending = (
                    getattr(self._safety, "software_estop_release_pending", None) is True
                    or getattr(self._safety, "_release_pending", False) is True
                )
                if not already_pending and release_previously_issued:
                    # 同一事件此前已发出解除但底层待确认状态已被撤销，说明旧授权已被新风险覆盖，禁止重发第二次解除
                    with self._lock:
                        self._issue_recovery_event_id_locked(require_explicit=True, force_rotate=True)
                        self._state_epoch += 1
                    self._safe_log(
                        now_ms=now_ms,
                        category="recovery_blocked",
                        summary="恢复被拒绝：原解除待确认状态已失效，已换发新恢复事件，禁止旧授权重发解除",
                        result="REJECTED",
                        human_review_required=True,
                        human_annotation=f"操作员 {cleaned_op} 旧恢复事件禁止重复解除",
                        metadata={"reason_code": "software_estop_release_revoked"},
                        scene_override=SceneMode.ESTOP,
                    )
                    return False
                if not already_pending:
                    try:
                        release_ok = self._safety.release_software_estop() is True  # type: ignore[attr-defined]
                    except Exception as exc:
                        with self._lock:
                            if cleaned_evt_for_release:
                                self._sw_release_failed_events.add(cleaned_evt_for_release)
                        self._safe_log(
                            now_ms=now_ms,
                            category="recovery_blocked",
                            summary=f"恢复被拒绝：软件急停解除请求异常（{redact_audit_text(str(exc))}）",
                            result="REJECTED",
                            human_review_required=True,
                            human_annotation=f"操作员 {cleaned_op} 解除软件急停失败",
                            metadata={"reason_code": "software_estop_release_failed"},
                            scene_override=SceneMode.ESTOP,
                        )
                        return False
                    if not release_ok:
                        with self._lock:
                            if cleaned_evt_for_release:
                                self._sw_release_failed_events.add(cleaned_evt_for_release)
                        self._safe_log(
                            now_ms=now_ms,
                            category="recovery_blocked",
                            summary="恢复被拒绝：底层安全适配器拒绝软件急停解除请求，保持急停锁定",
                            result="REJECTED",
                            human_review_required=True,
                            human_annotation=f"操作员 {cleaned_op} 解除软件急停被底层拒绝",
                            metadata={"reason_code": "software_estop_release_failed"},
                            scene_override=SceneMode.ESTOP,
                        )
                        return False
                    with self._lock:
                        if cleaned_evt_for_release:
                            self._sw_release_issued_events.add(cleaned_evt_for_release)
                    self._safe_log(
                        now_ms=now_ms,
                        category="software_estop_release_requested",
                        summary=f"已下发授权软件急停解除请求，正在核验解除后的最新设备状态：{note}",
                        result="RELEASE_REQUESTED",
                        human_review_required=True,
                        human_annotation=f"操作员 {cleaned_op} 授权解除软件急停",
                        metadata={"operator_id": cleaned_op, "event_id": event_id or ""},
                        scene_override=SceneMode.ESTOP,
                    )

                # 解除受理后必须再次读取最新设备状态，禁止仅凭 release_software_estop()==True 放行
                estop_clear, alerts_clear, safety_reason, risk_kind, alert_sig, need_sw, snap_seq, sw_evt, hw_evt, _ = (
                    self._inspect_safety_state_guarded(
                        now_ms=now_ms,
                        require_fresh_after_mono_s=lock_mono,
                    )
                )
                if not (estop_clear and alerts_clear) and risk_kind == "software_estop" and sw_evt is None and hw_evt is None:
                    self._safe_log(
                        now_ms=now_ms,
                        category="recovery_blocked",
                        summary=f"恢复被拒绝：软件急停解除已受理，但设备尚未回报解除确认状态（{safety_reason}）",
                        result="REJECTED",
                        human_review_required=True,
                        human_annotation=f"操作员 {cleaned_op} 等待设备回报解除后的新鲜安全状态",
                        metadata={"reason_code": "software_estop_release_pending"},
                        scene_override=SceneMode.ESTOP,
                    )
                    return False

            if not (estop_clear and alerts_clear):
                if risk_kind == "safety_rate_limited":
                    self._safe_log(
                        now_ms=now_ms,
                        category="recovery_blocked",
                        summary=f"恢复被拒绝：{safety_reason}",
                        result="REJECTED",
                        human_review_required=True,
                        human_annotation=f"操作员 {cleaned_op} 恢复需等待限频窗后的新鲜安全快照",
                        scene_override=scene_now,
                    )
                    return False
                self._lock_on_safety_risk(
                    risk_kind=risk_kind,
                    reason=safety_reason,
                    alert_signature=alert_sig,
                    need_software_estop=need_sw,
                    now_ms=now_ms,
                    operator_id=cleaned_op,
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
                    human_annotation=f"操作员 {cleaned_op} 尝试恢复失败",
                    scene_override=SceneMode.ESTOP,
                )
                return False

            if not event_still_current:
                self._safe_log(
                    now_ms=now_ms,
                    category="recovery_blocked",
                    summary="恢复被拒绝：核查期间底层发生新的急停或安全风险，旧恢复授权已作废",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 的旧恢复事件已被新风险作废",
                    metadata={"reason_code": "recovery_event_rotated_by_new_risk"},
                    scene_override=SceneMode.ESTOP,
                )
                return False

            # P1-R01：每次恢复均对全部当前必需端口执行完整复检，不靠上次失败集合缩减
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
                    human_annotation=f"操作员 {cleaned_op} 尝试恢复被端口复检拦截",
                    metadata={"failed_ports": sorted(still_failed), "details": fail_details},
                    scene_override=scene_now,
                )
                return False

            # P0-R02 / C07：提交 IDLE 前同步底层风险代次并复核本地最新安全态
            self._sync_recovery_event_with_adapter_risk()
            local_ok, local_reason, local_kind, local_sig, local_sw, local_sw_evt, local_hw_evt = (
                self._recheck_local_safety_before_commit()
            )
            if not local_ok:
                self._lock_on_safety_risk(
                    risk_kind=local_kind,
                    reason=local_reason,
                    alert_signature=local_sig,
                    need_software_estop=local_sw,
                    now_ms=now_ms,
                    operator_id=cleaned_op,
                    sw_event_id=local_sw_evt,
                    hw_event_id=local_hw_evt,
                )
                self._safe_log(
                    now_ms=now_ms,
                    category="recovery_blocked",
                    summary=f"恢复提交前复核发现安全状态变化并重新锁定：{local_reason}",
                    result="REJECTED",
                    human_review_required=True,
                    human_annotation=f"操作员 {cleaned_op} 恢复被最新安全态拦截",
                    scene_override=SceneMode.ESTOP,
                )
                return False

            with self._lock:
                if (
                    self._state_epoch != epoch_before
                    or self._stop_in_flight > 0
                    or self._self_check_in_flight > 0
                    or bool(self._nav_dispatches_in_flight)
                    or bool(self._exec_in_flight)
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
                    self._active_risk_tokens.clear()
                    self._risk_active_currently = False
                    self._latched_sw_estop_sent = False
                    self._latched_sw_event_id = None
                    self._latched_hw_event_id = None
                    self._active_recovery_event_id = None
                    self._active_recovery_risk_version = None
                    self._require_explicit_recovery_event = False
                    self._sw_release_failed_events.clear()
                    self._sw_release_issued_events.clear()
                    self._last_safety_lock_mono_s = None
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
                human_annotation=f"操作员 {cleaned_op} 的旧恢复请求被控制版本/停机门禁拦截",
                scene_override=scene_after,
            )
            return False

        self._safe_log(
            now_ms=now_ms,
            category="manual_recovery",
            summary=f"人工确认清除异常并恢复待机：{note}",
            result="RECOVERED",
            human_annotation=f"操作员 {cleaned_op} 现场确认恢复",
            scene_override=SceneMode.IDLE,
        )
        return True
