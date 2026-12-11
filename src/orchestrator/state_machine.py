"""队长核心模块：多场景任务状态机与安全仲裁引擎（MissionOrchestrator）。"""

from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass

from contracts.models import (
    AlertLevel,
    ApprovedActionUnit,
    AuditLogEntry,
    AuthorizedCommand,
    ControlOwner,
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
        offline_timing_plans: list[TimingPlanOption] | None = None,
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
        self._timing_plans = list(offline_timing_plans or [])

        self.executor = SyncActionAudioExecutor(
            motion_port=motion_port,
            audio_port=audio_port,
            polling_guard=config.polling_guard,
            prefer_offline_audio=config.prefer_offline_audio,
        )

        self._lock = threading.RLock()
        self._state_epoch: int = 0
        self._scene: SceneMode = SceneMode.IDLE
        self._owner: ControlOwner = ControlOwner.AUTO
        self._active_nav_task_id: str | None = None
        self._last_safety_poll_ms: int | None = None
        self._recent_vision_keys: dict[tuple[str, str, str], int] = {}
        self._windows = {w.window_id: w for w in config.windows}
        self.metrics = WorkenMetricsTracker()

    def get_runtime_snapshot(self) -> dict:
        """向看板（src/dashboard/）与 8 小时压测脚本提供统一运行态与 worken 指标快照。"""
        with self._lock:
            scene_val = self._scene.value
            owner_val = self._owner.value
            nav_task_id = self._active_nav_task_id
        snap: WorkenMetricsSnapshot = self.metrics.snapshot()
        return {
            "site_id": self.config.site_id,
            "robot_model": self.config.robot_model,
            "scene": scene_val,
            "control_owner": owner_val,
            "active_trace_id": self.executor.active_trace_id,
            "active_nav_task_id": nav_task_id,
            "pending_audit_logs": self._audit.pending_count(),
            "metrics": {
                "total_executions": snap.total_executions,
                "successful_executions": snap.successful_executions,
                "sync_skew_samples": snap.sync_skew_samples,
                "sync_skew_p95_ms": snap.sync_skew_p95_ms,
                "worken_active_ms": snap.worken_active_ms,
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
            return self._active_nav_task_id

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

    def _assert_auto_ready(self) -> None:
        with self._lock:
            self._assert_auto_ready_locked()

    def _assert_not_preempted_locked(self, expected_epoch: int) -> None:
        """在慢外部 IO 返回后二次校验状态，防止并发急停、人工接管或手动停止被覆写。"""
        self._assert_auto_ready_locked()
        if self._state_epoch != expected_epoch and self._scene == SceneMode.PAUSED:
            raise RuntimeError("执行期间收到手动停止指令，当前操作已中止")

    def run_self_check(self, now_ms: int, operator_id: str) -> SelfCheckReport:
        """启动前自检：核验硬件端口、感知、本地日志与急停状态。"""
        with self._lock:
            if self._scene == SceneMode.ESTOP:
                return SelfCheckReport(
                    passed=False,
                    checks={"estop_clear": False},
                    details={"estop_clear": "急停未解除"},
                )
            self._scene = SceneMode.SELF_CHECK
            epoch = self._state_epoch

        estop_state = self._safety.get_emergency_state()
        checks = {
            "compliance": True,
            "estop_clear": not estop_state.is_triggered,
            "motion": self._motion.health_check(),
            "audio": self._audio.health_check(),
            "nav": self._nav.health_check(),
            "audit_log": self._audit.health_check(),
            "perception": self._perception.health_check() if self._perception else True,
        }
        details = {k: ("OK" if v else "FAILED") for k, v in checks.items()}
        passed = all(checks.values())
        with self._lock:
            if self._state_epoch != epoch or self._scene == SceneMode.ESTOP:
                checks["estop_clear"] = False
                details["estop_clear"] = "自检期间触发急停或状态变更"
                passed = False
            else:
                self._scene = SceneMode.IDLE if passed else SceneMode.FAULT
        self._log(
            now_ms=now_ms,
            category="self_check",
            summary="系统启动自检",
            result="PASS" if passed else "FAIL",
            human_review_required=not passed,
            human_annotation=f"操作员 {operator_id} 触发启动自检",
            metadata={"checks": checks},
        )
        return SelfCheckReport(passed=passed, checks=checks, details=details)

    def start_scene(self, target_scene: SceneMode, operator_id: str, now_ms: int) -> SceneMode:
        """由授权工作人员下发进入指定业务场景。"""
        with self._lock:
            self._assert_auto_ready_locked()
            if target_scene in (SceneMode.ESTOP, SceneMode.FAULT, SceneMode.MANUAL_OVERRIDE):
                raise ValueError("请通过专用安全/接管接口进入安全状态")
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

    def stop_current_execution(self, operator_id: str, now_ms: int, reason: str = "手动停止") -> None:
        """随时停止当前动作、语音与活跃导航（对应 04-01 与 04-03）。"""
        with self._lock:
            self._state_epoch += 1
            nav_task_id = self._active_nav_task_id
            self._active_nav_task_id = None
            if self._scene not in (SceneMode.ESTOP, SceneMode.MANUAL_OVERRIDE):
                self._scene = SceneMode.PAUSED
            scene_after = self._scene

        stop_info = self.executor.stop_immediately()
        nav_cancelled = False
        if nav_task_id:
            nav_cancelled = self._nav.cancel_task(nav_task_id)
        self._log(
            now_ms=now_ms,
            category="manual_stop",
            summary=reason,
            result="STOPPED",
            human_annotation=f"操作员 {operator_id} 执行随时停止",
            metadata={**stop_info, "nav_cancelled": nav_cancelled},
            scene_override=scene_after,
        )

    def handle_traffic_publicity_step(
        self,
        now_ms: int,
        command: AuthorizedCommand | None = None,
    ) -> ArbitrationDecision:
        """隔离区标准动作与文明劝导仲裁（灯态新鲜度校验 + 指令冲突检测）。"""
        with self._lock:
            self._assert_auto_ready_locked()
            epoch = self._state_epoch

        # 1. 校验人工指令合法性
        if command is not None:
            try:
                verify_authorized_command(command)
            except ComplianceViolationError as exc:
                self.executor.stop_immediately()
                with self._lock:
                    if self._scene not in (SceneMode.ESTOP, SceneMode.MANUAL_OVERRIDE):
                        self._scene = SceneMode.PAUSED
                        self._state_epoch += 1
                    scene_after = self._scene
                self._log(
                    now_ms=now_ms,
                    category="command_rejected",
                    summary=str(exc),
                    result="BLOCKED",
                    human_review_required=True,
                    scene_override=scene_after,
                )
                return ArbitrationDecision(False, str(exc), scene_after)

        # 2. 锁外读取并校验测试灯态新鲜度
        lamp = self._signal.get_latest_lamp_state()
        if not lamp.is_fresh(now_ms, self.config.signal_ttl_sec):
            self.executor.stop_immediately()
            with self._lock:
                self._assert_not_preempted_locked(epoch)
                self._scene = SceneMode.FAULT
                self._state_epoch += 1
                scene_after = self._scene
            self.metrics.record_fault()
            reason = f"测试信号灯态失效或超时（phase={lamp.phase.value}, age_ms={now_ms - lamp.timestamp_ms}）"
            self._log(
                now_ms=now_ms,
                category="signal_stale",
                summary=reason,
                result="STOPPED_AND_REPORTED",
                human_review_required=True,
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
            self.executor.stop_immediately()
            with self._lock:
                self._assert_not_preempted_locked(epoch)
                self._scene = SceneMode.PAUSED
                self._state_epoch += 1
                scene_after = self._scene
            reason = (
                f"灯态与人工指令冲突：测试灯态={lamp.phase.value}，指令目标={command.target_phase.value}，已停止错误引导"
            )
            self._log(
                now_ms=now_ms,
                category="command_conflict",
                summary=reason,
                result="STOPPED_AND_REPORTED",
                human_review_required=True,
                human_annotation=f"指令来源：{command.operator_id}",
                scene_override=scene_after,
            )
            return ArbitrationDecision(False, reason, scene_after)

        # 4. 匹配交警审核通过的动作话术单元并在锁内二次校验后同步执行
        unit = self._resolve_action_unit(lamp.phase, command.action_id if command else None)
        if unit is None:
            with self._lock:
                self._assert_not_preempted_locked(epoch)
                scene_after = self._scene
            reason = f"未找到与灯态 {lamp.phase.value} 匹配的审核动作单元"
            self._log(
                now_ms=now_ms,
                category="action_missing",
                summary=reason,
                result="SKIPPED",
                human_review_required=True,
                scene_override=scene_after,
            )
            return ArbitrationDecision(False, reason, scene_after)

        with self._lock:
            self._assert_not_preempted_locked(epoch)
            self._scene = SceneMode.TRAFFIC_PUBLICITY

        network_online = self.config.network_mode == "online_lan"
        receipt = self.executor.execute_unit(unit, network_online=network_online)

        with self._lock:
            if self._state_epoch != epoch:
                self.executor.stop_immediately()
                self._assert_not_preempted_locked(epoch)
            scene_after = self._scene

        self.metrics.record_execution(
            success=(receipt.motion_accepted and receipt.audio_accepted),
            duration_ms=unit.duration_ms,
            skew_ms=receipt.start_skew_ms,
        )
        self._log(
            now_ms=now_ms,
            category="traffic_publicity",
            summary=f"隔离区同步执行 {unit.name}（灯态 {lamp.phase.value}）",
            result="EXECUTED" if (receipt.motion_accepted and receipt.audio_accepted) else "PARTIAL",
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

    def handle_hall_query(self, req: HallQueryRequest) -> HallQueryResult:
        """车管大厅窗口业务辅助办理（WH-B1）：仅依据审核知识库答复，越界必转人工。"""
        with self._lock:
            self._assert_auto_ready_locked()
            if self._hall_kb is None:
                raise RuntimeError("未注入 HallKnowledgePort（由汪佩琦 src/hall_service/ 实现）")
            hall_kb = self._hall_kb
            epoch = self._state_epoch

        # 慢检索/BGE 推理放在锁外，确保急停零阻塞
        res = hall_kb.query_approved_kb(req, threshold=self.config.fallback_threshold)
        if res.needs_human_review or res.confidence < self.config.fallback_threshold:
            fallback_text = "该事项涉及人工审核或超出当前审核知识库范围，请前往咨询台由工作人员为您办理确认。"
            res = HallQueryResult(
                answer_text=fallback_text,
                confidence=res.confidence,
                matched_doc_ids=res.matched_doc_ids,
                checklist_items=res.checklist_items,
                needs_human_review=True,
                fallback_reason=res.fallback_reason or "置信度低于阈值或涉及人工审核边界",
            )

        with self._lock:
            self._assert_not_preempted_locked(epoch)
            self._scene = SceneMode.HALL_SERVICE

        ok, trace_id, audio_mode = self.executor.speak_only(
            text=res.answer_text,
            network_online=(self.config.network_mode == "online_lan"),
            trace_prefix="hall_qa",
        )
        with self._lock:
            if self._state_epoch != epoch:
                self.executor.stop_immediately()
                self._assert_not_preempted_locked(epoch)
            scene_after = self._scene

        self._log(
            now_ms=req.timestamp_ms,
            category="hall_query",
            summary=f"大厅咨询：{req.query_text[:60]}",
            result="FALLBACK_HUMAN" if res.needs_human_review else ("ANSWERED" if ok else "AUDIO_FAIL"),
            trace_id=trace_id,
            human_review_required=res.needs_human_review,
            metadata={"confidence": res.confidence, "audio_mode": audio_mode, "docs": res.matched_doc_ids},
            scene_override=scene_after,
        )
        return res

    def handle_queue_call(
        self, now_ms: int, manual_call: QueueCallRecord | None = None
    ) -> QueueCallRecord | None:
        """车管所双源叫号服务（WH-B2）：支持授权接口或工作人员后台录入。"""
        with self._lock:
            self._assert_auto_ready_locked()
            epoch = self._state_epoch
            queue_port = self._queue
            if manual_call is None and queue_port is None:
                raise RuntimeError("未注入 QueueCallPort（由汪佩琦 src/hall_service/ 实现）")

        record = manual_call
        if record is None:
            # 外部叫号 HTTP 拉取放在锁外，避免阻塞急停
            assert queue_port is not None
            record = queue_port.fetch_next_call()
        if record is None:
            return None

        with self._lock:
            self._assert_not_preempted_locked(epoch)
            self._scene = SceneMode.HALL_SERVICE

        win = self._windows.get(record.window_id)
        hint = win.direction_hint if win else f"请前往 {record.window_id} 号窗口等候办理"
        win_label = win.label if win else f"{record.window_id}号窗口"
        speech = f"请 {record.ticket_no} 号办理人前往 {win_label}，{hint}。"

        ok, trace_id, audio_mode = self.executor.speak_only(
            text=speech,
            network_online=(self.config.network_mode == "online_lan"),
            trace_prefix=f"queue_{record.ticket_no}",
        )
        with self._lock:
            if self._state_epoch != epoch:
                self.executor.stop_immediately()
                self._assert_not_preempted_locked(epoch)
            scene_after = self._scene

        annotation = (
            f"工作人员 {record.operator_id} 后台录入测试叫号"
            if record.source == QueueSource.MANUAL
            else "授权测试叫号接口推送"
        )
        self._log(
            now_ms=now_ms,
            category="queue_call",
            summary=f"叫号 {record.ticket_no} -> {win_label}",
            result="CALLED" if ok else "AUDIO_FAIL",
            trace_id=trace_id,
            human_annotation=annotation,
            metadata={"source": record.source.value, "window_id": record.window_id, "audio_mode": audio_mode},
            scene_override=scene_after,
        )
        return record

    def handle_vision_events(self, now_ms: int) -> list[VisionEvent]:
        """处理隔离路口违规与巡逻感知事件（去重 + 合规校验 + 推人工复核）。"""
        with self._lock:
            self._assert_auto_ready_locked()
            perception = self._perception
            epoch = self._state_epoch
        if perception is None:
            return []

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
                prev_ts = self._recent_vision_keys.get(dedup_key)
                if prev_ts is not None and (now_ms - prev_ts) < dedup_ms:
                    continue
                self._recent_vision_keys[dedup_key] = now_ms
                scene_after = self._scene
            accepted.append(event)

            reminder_unit = self._actions.get("helmet_reminder")
            trace_id = ""
            if reminder_unit is not None:
                receipt = self.executor.execute_unit(
                    reminder_unit,
                    network_online=(self.config.network_mode == "online_lan"),
                )
                with self._lock:
                    if self._state_epoch != epoch:
                        self.executor.stop_immediately()
                        self._assert_not_preempted_locked(epoch)
                trace_id = receipt.trace_id

            self._log(
                now_ms=now_ms,
                category="vision_event",
                summary=f"识别模拟事件 {event.event_type.value}（区域 {event.zone_id}）并输出安全提醒",
                result="PENDING_HUMAN_REVIEW",
                trace_id=trace_id,
                snapshot_ref=event.snapshot_ref,
                human_review_required=True,
                metadata={
                    "event_type": event.event_type.value,
                    "zone_id": event.zone_id,
                    "track_id": event.track_id,
                    "confidence": event.confidence,
                },
                scene_override=scene_after,
            )
        return accepted

    def dispatch_patrol_waypoint(
        self, map_id: int, target_id: int, operator_id: str, now_ms: int
    ) -> tuple[bool, str]:
        """下发单段自主巡逻导航目标点（保存 task_id 以便暂停/急停取消）。"""
        with self._lock:
            self._assert_auto_ready_locked()
            epoch = self._state_epoch

        ok, task_id = self._nav.navigate_to_goal(map_id=map_id, target_id=target_id, task_id=0)

        with self._lock:
            if self._state_epoch != epoch:
                if ok and task_id:
                    self._nav.cancel_task(task_id)
                self._assert_not_preempted_locked(epoch)
            if ok:
                self._scene = SceneMode.PATROL
                self._active_nav_task_id = task_id
            scene_after = self._scene

        self._log(
            now_ms=now_ms,
            category="patrol_nav",
            summary=f"下发巡逻导航 map={map_id}, target={target_id}",
            result="RUNNING" if ok else "FAILED",
            human_annotation=f"操作员 {operator_id} 启动巡逻点位",
            metadata={"task_id": task_id},
            scene_override=scene_after,
        )
        return ok, task_id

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

        snapshot = perception.get_flow_snapshot(intersection_id, period_label)
        rec = timing_advisor.recommend_plan(snapshot, plans)
        verify_timing_recommendation(rec)

        with self._lock:
            self._assert_not_preempted_locked(epoch)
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

    def poll_safety_monitors(self, now_ms: int) -> bool:
        """遵守 AimDK ≤ 0.2 Hz 轮询红线监控急停与 HDS 致命告警。返回 True 表示触发急停。"""
        min_gap_ms = int(self.config.polling_guard.alert_poll_interval_sec * 1000)
        with self._lock:
            if self._last_safety_poll_ms is not None and (now_ms - self._last_safety_poll_ms) < min_gap_ms:
                return self._scene == SceneMode.ESTOP
            self._last_safety_poll_ms = now_ms

        estop_state = self._safety.get_emergency_state()
        if estop_state.is_triggered:
            self.trigger_estop(
                reason=f"检测到本体急停状态：{estop_state.reason}",
                now_ms=now_ms,
                trigger_software=False,
            )
            return True

        for alert in self._safety.get_active_alerts():
            if alert.level == AlertLevel.H1_FATAL or alert.alert_code == "A2000003":
                self.trigger_estop(
                    reason=f"HDS 致命/急停告警：{alert.alert_code} - {alert.description}",
                    now_ms=now_ms,
                    trigger_software=(alert.alert_code != "A2000003"),
                )
                return True
        return False

    def trigger_estop(
        self,
        reason: str,
        now_ms: int,
        operator_id: str = "",
        trigger_software: bool = True,
    ) -> None:
        """最高优先级急停：立即锁定状态并停止动作、语音、导航至人工确认恢复。"""
        with self._lock:
            self._scene = SceneMode.ESTOP
            self._owner = ControlOwner.HUMAN
            self._state_epoch += 1
            nav_task_id = self._active_nav_task_id
            self._active_nav_task_id = None

        sw_ok = self._safety.trigger_software_estop() if trigger_software else True
        stop_info = self.executor.stop_immediately()
        nav_cancelled = False
        if nav_task_id:
            nav_cancelled = self._nav.cancel_task(nav_task_id)

        self.metrics.record_estop()
        self._log(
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
            self._state_epoch += 1
            nav_task_id = self._active_nav_task_id
            self._active_nav_task_id = None

        stop_info = self.executor.stop_immediately()
        nav_cancelled = False
        if nav_task_id:
            nav_cancelled = self._nav.cancel_task(nav_task_id)

        self.metrics.record_manual_takeover()
        self._log(
            now_ms=now_ms,
            category="manual_takeover",
            summary=f"人工接管控制权：{reason}",
            result="HUMAN_IN_CONTROL",
            human_review_required=True,
            human_annotation=f"操作员 {operator_id} 接管控制权",
            metadata={"nav_cancelled": nav_cancelled, **stop_info},
            scene_override=SceneMode.MANUAL_OVERRIDE,
        )

    def confirm_recovery(self, operator_id: str, note: str, now_ms: int) -> bool:
        """人工确认恢复：核查底层急停已解除后，方可将控制权归还自动状态机。"""
        if not operator_id.strip():
            raise ValueError("恢复自动作业必须提供授权操作员编号")

        with self._lock:
            epoch_before = self._state_epoch

        estop_state = self._safety.get_emergency_state()
        if estop_state.is_triggered:
            self._log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary=f"恢复被拒绝：底层急停仍处于触发状态（{estop_state.reason}）",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {operator_id} 尝试恢复失败",
            )
            return False

        with self._lock:
            if self._state_epoch != epoch_before and self._scene == SceneMode.ESTOP:
                # 核查期间并发触发了新的急停，拒绝误恢复
                blocked = True
            else:
                self._scene = SceneMode.IDLE
                self._owner = ControlOwner.AUTO
                self._state_epoch += 1
                blocked = False

        if blocked:
            self._log(
                now_ms=now_ms,
                category="recovery_blocked",
                summary="恢复被拒绝：核查期间触发了新的急停锁定",
                result="REJECTED",
                human_review_required=True,
                human_annotation=f"操作员 {operator_id} 尝试恢复被新急停拦截",
                scene_override=SceneMode.ESTOP,
            )
            return False

        self._log(
            now_ms=now_ms,
            category="manual_recovery",
            summary=f"人工确认清除异常并恢复待机：{note}",
            result="RECOVERED",
            human_annotation=f"操作员 {operator_id} 现场确认恢复",
            scene_override=SceneMode.IDLE,
        )
        return True
