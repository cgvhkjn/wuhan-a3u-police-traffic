"""队长模块单元测试专用内存 Fake 实现（不替代队友在 src/ 各模块中的真实实现）。"""

from __future__ import annotations

from contracts.models import (
    AuditLogEntry,
    EmergencyState,
    HallQueryRequest,
    HallQueryResult,
    HDSAlert,
    LampPhase,
    NavTaskState,
    QueueCallRecord,
    QueueSource,
    SignalLampState,
    TimingPlanOption,
    TimingRecommendation,
    TrafficFlowSnapshot,
    TTSStatus,
    VisionEvent,
)


class FakeMotionPort:
    def __init__(self, healthy: bool = True) -> None:
        self.healthy = healthy
        self.played: list[tuple[str, int]] = []
        self.resets: list[str] = []

    def play_motion(self, motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
        if not self.healthy:
            return False
        self.played.append((motion_id, duration_ms))
        return True

    def pause_motion(self, motion_id: str) -> bool:
        return self.healthy

    def reset_motion(self, motion_id: str = "") -> bool:
        self.resets.append(motion_id)
        return True

    def health_check(self) -> bool:
        return self.healthy


class FakeAudioPort:
    def __init__(self, healthy: bool = True, tts_available: bool = True) -> None:
        self.healthy = healthy
        self.tts_available = tts_available
        self.tts_calls: list[tuple[str, str]] = []
        self.media_calls: list[tuple[str, str]] = []
        self.stopped_traces: list[str] = []
        self.hal_stops: int = 0
        self.status_queries: int = 0
        self.current_status: TTSStatus = TTSStatus.PLAYING

    def play_tts(self, text: str, trace_id: str, domain: str = "wuhan_traffic") -> tuple[bool, str]:
        self.tts_calls.append((text, trace_id))
        if not (self.healthy and self.tts_available):
            return False, trace_id
        # 模拟 AimDK V3.3 返回带随机后缀的 trace_id
        return True, f"{trace_id}_srv01"

    def play_media_file(
        self, file_name: str, trace_id: str, domain: str = "wuhan_traffic"
    ) -> tuple[bool, str]:
        self.media_calls.append((file_name, trace_id))
        if not self.healthy:
            return False, trace_id
        return True, f"{trace_id}_pcm01"

    def get_audio_status(self, trace_id: str) -> TTSStatus:
        self.status_queries += 1
        return self.current_status

    def stop_tts(self, trace_id: str) -> bool:
        self.stopped_traces.append(trace_id)
        self.current_status = TTSStatus.STOP
        return True

    def stop_hal_audio(self) -> bool:
        self.hal_stops += 1
        return True

    def health_check(self) -> bool:
        return self.healthy


class FakeNavPort:
    def __init__(self, healthy: bool = True) -> None:
        self.healthy = healthy
        self.counter = 100
        self.cancelled_tasks: list[str] = []
        self.active_tasks: dict[str, NavTaskState] = {}

    def navigate_to_goal(self, map_id: int, target_id: int, task_id: int = 0) -> tuple[bool, str]:
        if not self.healthy:
            return False, ""
        self.counter += 1
        tid = str(task_id or self.counter)
        self.active_tasks[tid] = NavTaskState.RUNNING
        return True, tid

    def navigate_to_pose2d(
        self, map_id: int, x: float, y: float, angle: float, task_id: int = 0
    ) -> tuple[bool, str]:
        return self.navigate_to_goal(map_id, 0, task_id)

    def get_task_state(self, task_id: str) -> NavTaskState:
        return self.active_tasks.get(task_id, NavTaskState.IDLE)

    def pause_task(self, task_id: str) -> bool:
        if task_id in self.active_tasks:
            self.active_tasks[task_id] = NavTaskState.PAUSED
            return True
        return False

    def resume_task(self, task_id: str) -> bool:
        if task_id in self.active_tasks:
            self.active_tasks[task_id] = NavTaskState.RUNNING
            return True
        return False

    def cancel_task(self, task_id: str) -> bool:
        self.cancelled_tasks.append(task_id)
        self.active_tasks.pop(task_id, None)
        return True

    def health_check(self) -> bool:
        return self.healthy


class FakeSafetyPort:
    def __init__(self) -> None:
        self.emergency = EmergencyState()
        self.alerts: list[HDSAlert] = []
        self.sw_estop_calls: int = 0
        self.poll_calls: int = 0

    def trigger_software_estop(self) -> bool:
        self.sw_estop_calls += 1
        self.emergency.software_emergency_stop = True
        self.emergency.reason = "Reason_SOFTWARE_ESTOP"
        return True

    def get_emergency_state(self) -> EmergencyState:
        self.poll_calls += 1
        return self.emergency

    def get_active_alerts(self) -> list[HDSAlert]:
        return list(self.alerts)


class FakeSignalSourcePort:
    def __init__(self, lamp: SignalLampState | None = None) -> None:
        self.lamp = lamp or SignalLampState(phase=LampPhase.RED, timestamp_ms=1000)

    def get_latest_lamp_state(self) -> SignalLampState:
        return self.lamp


class FakeAuditLogPort:
    def __init__(self, healthy: bool = True, online: bool = False) -> None:
        self.healthy = healthy
        self.online = online
        self.entries: dict[str, AuditLogEntry] = {}
        self.order: list[AuditLogEntry] = []

    def append_event(self, entry: AuditLogEntry) -> bool:
        if entry.event_id in self.entries:
            return False
        entry.synced = self.online
        self.entries[entry.event_id] = entry
        self.order.append(entry)
        return True

    def pending_count(self) -> int:
        return sum(1 for e in self.order if not e.synced)

    def sync_pending(self) -> int:
        if not self.online:
            return 0
        count = 0
        for e in self.order:
            if not e.synced:
                e.synced = True
                count += 1
        return count

    def health_check(self) -> bool:
        return self.healthy


class FakeHallKnowledgePort:
    def query_approved_kb(self, req: HallQueryRequest, threshold: float) -> HallQueryResult:
        if "换证" in req.query_text:
            return HallQueryResult(
                answer_text="期满换证请携带身份证、体检证明及白底证件照前往2号窗口办理。",
                confidence=0.92,
                matched_doc_ids=["KB_DL_RENEW_01"],
                checklist_items=["身份证", "体检证明", "白底照片"],
                needs_human_review=False,
            )
        return HallQueryResult(
            answer_text="",
            confidence=0.30,
            needs_human_review=True,
            fallback_reason="涉及特殊审批或未命中审核知识库",
        )


class FakeQueueCallPort:
    def __init__(self) -> None:
        self.queue: list[QueueCallRecord] = []

    def fetch_next_call(self) -> QueueCallRecord | None:
        return self.queue.pop(0) if self.queue else None

    def submit_manual_call(
        self, ticket_no: str, window_id: str, operator_id: str, timestamp_ms: int
    ) -> QueueCallRecord:
        rec = QueueCallRecord(
            ticket_no=ticket_no,
            window_id=window_id,
            source=QueueSource.MANUAL,
            operator_id=operator_id,
            timestamp_ms=timestamp_ms,
        )
        self.queue.append(rec)
        return rec


class FakePerceptionPort:
    def __init__(self, healthy: bool = True) -> None:
        self.healthy = healthy
        self.events: list[VisionEvent] = []
        self.snapshot = TrafficFlowSnapshot(
            intersection_id="jiangan_sim_t_junction_01",
            period_label="08:00-09:00",
            main_queue_len=12,
            branch_queue_len=4,
            pedestrian_count=5,
            obstruction_detected=False,
            timestamp_ms=1000,
        )

    def poll_events(self) -> list[VisionEvent]:
        out = list(self.events)
        self.events.clear()
        return out

    def get_flow_snapshot(self, intersection_id: str, period_label: str) -> TrafficFlowSnapshot:
        return self.snapshot.model_copy(
            update={"intersection_id": intersection_id, "period_label": period_label}
        )

    def health_check(self) -> bool:
        return self.healthy


class FakeTimingAdvisorPort:
    def recommend_plan(
        self, snapshot: TrafficFlowSnapshot, plans: list[TimingPlanOption]
    ) -> TimingRecommendation:
        chosen = plans[0]
        for plan in plans:
            if snapshot.pedestrian_count >= 11 and "PEDESTRIAN" in plan.plan_id:
                chosen = plan
                break
            if snapshot.main_queue_len >= 9 and "MAIN_PEAK" in plan.plan_id:
                chosen = plan
        return TimingRecommendation(
            intersection_id=snapshot.intersection_id,
            recommended_plan_id=chosen.plan_id,
            recommended_plan_name=chosen.name,
            rationale=chosen.rationale or "基于匿名车流排队长度匹配离线方案",
            simulation_only=True,
            estimated_queue_reduction_pct=18.5,
        )
