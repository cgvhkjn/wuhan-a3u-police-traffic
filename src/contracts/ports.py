"""模块间依赖倒置抽象接口（Protocol）。

任务隔离边界：
- 吴鑫（src/adapters/）实现：RobotMotionPort, RobotAudioPort, RobotNavPort, RobotSafetyPort, SignalSourcePort
- 汪佩琦（src/hall_service/, src/dashboard/）实现：HallKnowledgePort, QueueCallPort, AuditLogPort
- 尹文卓（src/perception/）实现：PerceptionPort, TrafficTimingAdvisorPort
- 任玉印（src/orchestrator/）仅依赖本文件的 Protocol 编排全流程，不直接耦合具体实现。
"""

from __future__ import annotations

from contextlib import AbstractContextManager
from typing import Any, Callable, Protocol, runtime_checkable

from .models import (
    AuditLogEntry,
    EmergencyState,
    HallQueryRequest,
    HallQueryResult,
    HDSAlert,
    NavTaskState,
    QueueCallRecord,
    SafetySnapshot,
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
class OfflineMediaCheckPort(Protocol):
    """吴鑫（src/adapters/）音频端口可选实时预检能力（hardware 离线/首选离线模式必选）。"""

    def media_ready(self, file_name: str) -> bool:
        """无副作用实时核验目标离线文件在 HDU 上就绪且属本站合法用途；异常或非布尔 True 视作未就绪。"""
        ...


@runtime_checkable
class AudioCancelScopePort(Protocol):
    """吴鑫（src/adapters/）音频端口可选取消域协议（P0-05）：将编排控制代次失效信号透传至提交点。

    实现方应在提交临界区检查当前绑定的 `is_cancelled()`：
    - 若在进入传输前已取消，应拒绝进入传输并返回 `(False, "CANCELLED")`（编排层不降级重发、叫号按未播报 INTERRUPTED 结算）；
    - 已进入传输后超时/异常/缺号仍返回 `(False, "UNCONFIRMED")`，由上层按已受理不明留票或补停。
    """

    def cancel_scope(self, is_cancelled: Callable[[], bool]) -> AbstractContextManager[None]: ...


@runtime_checkable
class OfflineSpeechAssetPort(Protocol):
    """吴鑫（src/adapters/）HDU 侧离线语音资产制备端口（问答 A1 预置映射 + 叫号 B2 拼接 / B1 轻量离线 TTS）。"""

    def resolve_hall_answer_audio(self, result: HallQueryResult) -> str:
        """解析并确认 HDU 本地可播放的大厅问答离线音频文件名；未就绪返回空串。"""
        ...

    def prepare_queue_call_audio(
        self,
        record: QueueCallRecord,
        window_label: str,
        direction_hint: str,
        speech_text: str,
    ) -> str:
        """为动态叫号制备单个 16kHz 单声道 .wav/.pcm 文件并确认落盘到 HDU 音频目录后返回文件名；失败返回空串。"""
        ...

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
class SafetySnapshotPort(Protocol):
    """吴鑫（src/adapters/）安全端口扩展协议（P0-01 / P0-R01 / P1-R19 / P1-R20）。

    等价边界：
    - 可与 PR #41 属性 `pending_software_estop_id`、`pending_hardware_estop_id`、
      `acknowledge_hardware_estop(event_id) -> bool` 共同使用或由快照字段等价承载；
    - 仅当端口显式暴露 `has_internal_rate_limit is True`（单调时钟 >= 5s 实测保证）时，
      编排层才免除本地 HDS 频控；禁止仅以方法存在或私有属性 `_hds_gate` 推定已限频。
    """

    def get_safety_snapshot(self) -> SafetySnapshot:
        """返回当次受控安全快照（必填 healthy / emergency_state / snapshot_seq>=1）。"""
        ...

    def acknowledge_critical_alerts(self, snapshot_seq: int) -> bool | None:
        """仅当本轮处置者核清全部本地停机责任后确认消费 <= snapshot_seq 的瞬时告警；返回 False 或抛异常视为 ACK 未确认。"""
        ...


@runtime_checkable
class SignalSourcePort(Protocol):
    """吴鑫（src/adapters/）：隔离测试/模拟信号灯状态源。"""

    def get_latest_lamp_state(self) -> SignalLampState: ...


@runtime_checkable
class HallKnowledgePort(Protocol):
    """汪佩琦（src/hall_service/）：基于审核业务知识库的纯本地受控检索问答。"""

    def query_approved_kb(self, req: HallQueryRequest, threshold: float) -> HallQueryResult: ...


@runtime_checkable
class HallKnowledgeSitePort(Protocol):
    """汪佩琦（src/hall_service/）可选站点隔离与正式准入扩展协议（P0-R09 / P1-10 / P1-R16）。"""

    def supports_site(self, site_id: str) -> bool: ...
    def query_approved_kb_for_site(
        self, req: HallQueryRequest, threshold: float, *, site_id: str
    ) -> HallQueryResult: ...
    def health_check(self) -> bool: ...


@runtime_checkable
class QueueCallPort(Protocol):
    """汪佩琦（src/hall_service/）：车管所双源叫号适配器（授权接口 + 人工录入兜底）。"""

    def fetch_next_call(self) -> QueueCallRecord | None: ...
    def submit_manual_call(
        self, ticket_no: str, window_id: str, operator_id: str, timestamp_ms: int
    ) -> QueueCallRecord: ...


@runtime_checkable
class QueueAttemptSettlementPort(Protocol):
    """汪佩琦（src/hall_service/）叫号唯一结算扩展协议（P1-10 / P1-13）：认领、播报与回执结算对齐。"""

    def track_attempt(self, *args: Any, **kwargs: Any) -> AbstractContextManager[Any]: ...
    def claim_manual_call(self, manual_call: QueueCallRecord) -> QueueCallRecord | None: ...
    def finish_attempt(
        self,
        attempt: Any,
        retry_reason: str | None = None,
        *,
        receipt_confirmed: bool = False,
        audit_event_id: str | None = None,
    ) -> None: ...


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
