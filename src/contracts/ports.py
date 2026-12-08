"""模块间依赖倒置抽象接口（Protocol）。

任务隔离边界：
- 吴鑫（src/adapters/）实现：RobotMotionPort, RobotAudioPort, RobotNavPort, RobotSafetyPort, SignalSourcePort
- 汪佩琦（src/hall_service/, src/dashboard/）实现：HallKnowledgePort, QueueCallPort, AuditLogPort
- 尹文卓（src/perception/）实现：PerceptionPort, TrafficTimingAdvisorPort
- 任玉印（src/orchestrator/）仅依赖本文件的 Protocol 编排全流程，不直接耦合具体实现。
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from .models import (
    AuditLogEntry,
    EmergencyState,
    HallQueryRequest,
    HallQueryResult,
    HDSAlert,
    NavTaskState,
    QueueCallRecord,
    SignalLampState,
    TimingPlanOption,
    TimingRecommendation,
    TrafficFlowSnapshot,
    TTSStatus,
    VisionEvent,
)


@runtime_checkable
class RobotMotionPort(Protocol):
    """吴鑫（src/adapters/）：对应 AimDK MotionCommandService/SendMotionCommand。"""

    def play_motion(self, motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool: ...
    def pause_motion(self, motion_id: str) -> bool: ...
    def reset_motion(self, motion_id: str = "") -> bool: ...
    def health_check(self) -> bool: ...


@runtime_checkable
class RobotAudioPort(Protocol):
    """吴鑫（src/adapters/）：对应 AimDK TTSService & HalAudioService。"""

    def play_tts(self, text: str, trace_id: str, domain: str = "wuhan_traffic") -> tuple[bool, str]:
        """联网 TTS 播报，返回 (is_accepted, actual_trace_id)。"""
        ...

    def play_media_file(
        self, file_name: str, trace_id: str, domain: str = "wuhan_traffic"
    ) -> tuple[bool, str]:
        """离线音频文件播报（无 Wi-Fi 首选），返回 (is_accepted, actual_trace_id)。"""
        ...

    def get_audio_status(self, trace_id: str) -> TTSStatus: ...
    def stop_tts(self, trace_id: str) -> bool: ...
    def stop_hal_audio(self) -> bool: ...
    def health_check(self) -> bool: ...


@runtime_checkable
class RobotNavPort(Protocol):
    """吴鑫（src/adapters/）：对应 AimDK PncService 规划导航与任务控制。"""

    def navigate_to_goal(self, map_id: int, target_id: int, task_id: int = 0) -> tuple[bool, str]: ...
    def navigate_to_pose2d(
        self, map_id: int, x: float, y: float, angle: float, task_id: int = 0
    ) -> tuple[bool, str]: ...
    def get_task_state(self, task_id: str) -> NavTaskState: ...
    def pause_task(self, task_id: str) -> bool: ...
    def resume_task(self, task_id: str) -> bool: ...
    def cancel_task(self, task_id: str) -> bool: ...
    def health_check(self) -> bool: ...


@runtime_checkable
class RobotSafetyPort(Protocol):
    """吴鑫（src/adapters/）：对应 AimDK HalEmergencyService & HDSService。"""

    def trigger_software_estop(self) -> bool: ...
    def get_emergency_state(self) -> EmergencyState: ...
    def get_active_alerts(self) -> list[HDSAlert]: ...


@runtime_checkable
class SignalSourcePort(Protocol):
    """吴鑫（src/adapters/）：隔离测试/模拟信号灯状态源。"""

    def get_latest_lamp_state(self) -> SignalLampState: ...


@runtime_checkable
class HallKnowledgePort(Protocol):
    """汪佩琦（src/hall_service/）：基于审核业务知识库的纯本地受控检索问答。"""

    def query_approved_kb(self, req: HallQueryRequest, threshold: float) -> HallQueryResult: ...


@runtime_checkable
class QueueCallPort(Protocol):
    """汪佩琦（src/hall_service/）：车管所双源叫号适配器（授权接口 + 人工录入兜底）。"""

    def fetch_next_call(self) -> QueueCallRecord | None: ...
    def submit_manual_call(
        self, ticket_no: str, window_id: str, operator_id: str, timestamp_ms: int
    ) -> QueueCallRecord: ...


@runtime_checkable
class AuditLogPort(Protocol):
    """汪佩琦（src/dashboard/）：本地 SQLite 任务与事件日志持久化及断网去重补传。"""

    def append_event(self, entry: AuditLogEntry) -> bool:
        """按 event_id 幂等写入，返回是否为新写入记录。"""
        ...

    def pending_count(self) -> int: ...
    def sync_pending(self) -> int: ...
    def health_check(self) -> bool: ...


@runtime_checkable
class PerceptionPort(Protocol):
    """尹文卓（src/perception/）：视觉违规与巡逻异常感知（严禁输出身份识别信息）。"""

    def poll_events(self) -> list[VisionEvent]: ...
    def get_flow_snapshot(self, intersection_id: str, period_label: str) -> TrafficFlowSnapshot: ...
    def health_check(self) -> bool: ...


@runtime_checkable
class TrafficTimingAdvisorPort(Protocol):
    """尹文卓（src/perception/）：基于交警离线红绿灯方案库的态势研判与模拟配时建议。"""

    def recommend_plan(
        self, snapshot: TrafficFlowSnapshot, plans: list[TimingPlanOption]
    ) -> TimingRecommendation: ...
